import { CommandId, type EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  KeptThreadError,
  type KeptMachine,
  type KeptThread,
  type KeptThreadOpenResult,
} from "@t3tools/contracts/keptThread";
import type { OrchestratorMcpImportedMessage } from "@t3tools/contracts/orchestratorMcp";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { createPendingAttachmentId } from "../../attachmentStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import type { ImportedHistoryMessage } from "../../orchestration-v2/importedHistory.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import type * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import { forkParked } from "../../serverActivation.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as Cargo from "../cargo/Cargo.ts";
import * as Destination from "../cargo/Destination.ts";
import { Landing } from "../cargo/Landing.ts";
import * as Staging from "../cargo/Staging.ts";
import * as HandoffImport from "../handoff/HandoffImport.ts";
import { adopt, remoteTasks } from "./family.ts";
import { leaveNotice, placeOf, wentOnInBoth } from "./notice.ts";
import * as Shelf from "./Shelf.ts";
import * as Wire from "./Wire.ts";

export const Pauses = Context.Reference<{
  readonly beforeWaking: Duration.Input;
  readonly untilAway: Duration.Input;
}>("t3/peer/kept/Waking/Pauses", {
  defaultValue: () => ({ beforeWaking: "3 minutes", untilAway: "2 minutes" }),
});

const encodeManifest = Schema.encodeEffect(Schema.fromJsonString(Cargo.Manifest));
const NO_COMMIT = "0".repeat(40);

type Goodbye = NonNullable<Shelf.Machine["goodbye"]>;

interface Bringing {
  readonly family: ReadonlyArray<string>;
  readonly hasFiles: boolean;
  readonly how: Shelf.Landed["how"];
}

export class Waking extends Context.Service<
  Waking,
  {
    readonly welcome: (
      environmentId: EnvironmentId,
      sessionId: string,
      hello: Wire.Hello,
    ) => Effect.Effect<Wire.Welcome, Shelf.ShelfError>;
    readonly part: (
      environmentId: EnvironmentId,
      goodbye: Wire.Goodbye,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, Shelf.ShelfError>;
    readonly machines: Effect.Effect<ReadonlyArray<KeptMachine>, KeptThreadError>;
    readonly threads: (
      environmentId: EnvironmentId,
      threadId?: ThreadId,
    ) => Effect.Effect<ReadonlyArray<KeptThread>, KeptThreadError>;
    readonly open: (
      environmentId: EnvironmentId,
      threadId: ThreadId,
    ) => Effect.Effect<KeptThreadOpenResult, KeptThreadError>;
    readonly remove: (environmentId: EnvironmentId) => Effect.Effect<void, KeptThreadError>;
  }
>()("t3/peer/kept/Waking") {}

const isOwn = Schema.is(Schema.Union([Shelf.ShelfError, Destination.DestinationError]));
const isKeptThreadError = Schema.is(KeptThreadError);
const isThreadNotFound = Schema.is(ProjectionStore.ProjectionStoreThreadNotFoundError);
const failed = (cause: unknown) =>
  new KeptThreadError({
    message: isOwn(cause) ? cause.message : "The main server could not open its copies.",
    cause,
  });

const spoken = (at: string) =>
  `${DateTime.formatUtc(DateTime.makeUnsafe(at), { locale: "en-GB", dateStyle: "medium", timeStyle: "medium" })} UTC`;

const quotedIn = (
  messages: ReadonlyArray<OrchestratorMcpImportedMessage>,
  copied: number,
  waiting: number,
) => {
  const asked = messages
    .slice(0, copied)
    .flatMap(({ role }, index) => (role === "user" ? [index] : []))
    .at(-1 - waiting);
  return messages.slice(asked ?? copied);
};

const newest = (goodbye: Goodbye | null, { order, takenAt }: Shelf.Entry) => {
  const leaving = goodbye?.threads.find(({ threadId }) => threadId === order.source.threadId);
  const isBehind = leaving?.isBehind === true;
  const isWhole = goodbye !== null && leaving !== undefined && !isBehind;
  return {
    newer: leaving?.newer ?? null,
    isBehind,
    knownUntil: isWhole ? goodbye.at : takenAt,
  };
};

const make = Effect.gen(function* () {
  const scope = yield* Scope.Scope;
  const startedAt = yield* DateTime.now;
  const shelf = yield* Shelf.Shelf;
  const staging = yield* Staging.Staging;
  const destination = yield* Destination.Destination;
  const handoffs = yield* HandoffImport.HandoffImport;
  const imports = (yield* Landing)(yield* ThreadImportService.ThreadImportService);
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const settings = yield* ServerSettings.ServerSettingsService;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const config = yield* ServerConfig.ServerConfig;
  const random = yield* SecureRandom.SecureRandom;
  const pauses = yield* Pauses;
  const services = yield* Effect.context<
    | Digest.Digest
    | EventSink.EventSinkV2
    | FileSystem.FileSystem
    | Path.Path
    | ProjectionStore.ProjectionStoreV2
    | ThreadCommandExecutor.ThreadCommandExecutor
    | ThreadManagement.ThreadManagementService
  >();
  const locks = yield* KeyedLock.make<string>();
  const opening = yield* KeyedLock.make<string>();
  const own = yield* environment.getEnvironmentId;

  const isAway = Effect.fnUntraced(function* ({ goodbye, lastContactAt }: Shelf.Machine) {
    const quiet = yield* DateTime.now.pipe(
      Effect.map((now) => DateTime.subtractDuration(now, pauses.untilAway)),
    );
    const heardAt = DateTime.max(DateTime.makeUnsafe(lastContactAt), startedAt);
    return goodbye !== null || DateTime.isLessThan(heardAt, quiet);
  });

  const shellOf = ({ landed }: Shelf.Entry) =>
    landed === null ? Effect.succeed(null) : threads.getThreadShell(landed.threadId);

  const landingOf = Effect.fnUntraced(function* ({ landed }: Shelf.Entry) {
    if (landed === null) return null;
    return yield* threads.getThreadRecords(landed.threadId, ["runs"]).pipe(
      Effect.map(({ runs, thread }) => {
        const isDeleted = thread.deletedAt !== null;
        if (!isDeleted && runs.length > 0) return { isDeleted, state: "moved" as const };
        const wasDeleted = landed.how === "reopened" || (isDeleted && landed.how !== "opened");
        return { isDeleted, state: wasDeleted ? ("deleted" as const) : null };
      }),
      Effect.catchIf(
        (error) => "cause" in error && isThreadNotFound(error.cause),
        () =>
          Effect.succeed(
            landed.how === "reopened" ? { isDeleted: true, state: "deleted" as const } : null,
          ),
      ),
    );
  });

  const stage = Effect.fn("Waking.stage")(function* (
    entry: Shelf.Entry,
    sessionId: string,
    quoted: ReadonlyArray<OrchestratorMcpImportedMessage>,
    { isBehind, knownUntil }: ReturnType<typeof newest>,
    { family, hasFiles, how }: Bringing,
  ) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const begun = (yield* shellOf(entry)) === null ? null : entry.landed;
    const move = begun?.copy ?? (yield* random.uuidV4()).replaceAll("-", "");
    const { from } = entry;
    const order = hasFiles ? entry.order : { ...entry.order, kind: "scratch" as const };
    const { source } = order;
    const folder = hasFiles ? entry.folder : null;
    const kind = folder !== null || order.kind === "scratch" ? order.kind : ("folder" as const);
    const { projectId, instanceId, roots } = yield* destination.prepare(order, {
      isReading: how !== "woken",
    });
    yield* staging.discard(move);
    const at = yield* staging.record(move, {
      sessionId,
      source,
      kind,
      projectId,
      instanceId,
      roots,
    });
    const kept = yield* shelf.place(source.environmentId, source.threadId);
    yield* fileSystem.makeDirectory(at.opened, { mode: 0o700 });
    if (folder !== null && folder.bytes > 0) {
      const packed = yield* shelf.folderAt(source.environmentId, folder.stamp);
      yield* fileSystem.copyFile(packed, at.archive);
      yield* Cargo.open(at.archive, at.opened);
    }
    const nothing = { branch: null, tip: NO_COMMIT, snapshot: NO_COMMIT };
    const manifest: typeof Cargo.Manifest.Type = {
      packed: folder?.packed ?? { ...nothing, lfs: false, extras: [] },
      checkout: folder?.checkout ?? {
        ...nothing,
        path: from.cwd,
        attached: false,
        counterparts: {},
      },
      siblings: [],
      session: entry.session,
      title: entry.title,
      kept: {
        ...(folder === null ? {} : { bundle: folder.id }),
        conversation: knownUntil,
        folder: folder?.takenAt ?? null,
        session: entry.session?.takenAt ?? null,
        newer: quoted,
        isBehind,
        family,
      },
      from,
      stayed: [...(folder?.stayed ?? []), ...entry.stayed],
      stopped: entry.stopped,
      subagents: entry.subagents,
      waiting: entry.waiting,
      pullRequests: entry.pullRequests.map((one) =>
        how === "woken" ? one : { ...one, watch: null },
      ),
    };
    yield* fileSystem.writeFileString(
      path.join(at.opened, "manifest.json"),
      yield* encodeManifest(manifest),
    );
    yield* Cargo.pack(at.archive, "bundle", at.opened, ["manifest.json"]);
    if (entry.session !== null) {
      yield* Cargo.pack(at.archive, "session", kept.session, Object.keys(entry.session.files));
    }
    const files = entry.waiting.flatMap((message) => message.files.map(({ stored }) => stored));
    yield* Cargo.pack(at.archive, "attachments", kept.attachments, files);
    return { move, projectId, instanceId, kind, packed: manifest.packed, manifest };
  }, Effect.provideContext(services));

  const land = Effect.fn("Waking.land")(function* (
    machine: Shelf.Machine,
    entry: Shelf.Entry,
    staged: Effect.Success<ReturnType<typeof stage>>,
    messages: ReadonlyArray<ImportedHistoryMessage>,
    knownUntil: string,
    how: Shelf.Landed["how"],
  ) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { move, projectId, instanceId, kind, packed } = staged;
    const project = Option.getOrUndefined(yield* projects.getById(projectId));
    if (project === undefined) {
      return yield* new Shelf.ShelfError({ detail: "The project was not found." });
    }
    const { threadGroupsEnabled } = yield* settings.getSettings;
    const attachmentId = createPendingAttachmentId("bundle");
    if (kind === "repository") {
      yield* fileSystem.makeDirectory(config.attachmentsDir, { recursive: true });
      yield* fileSystem.writeFile(
        path.join(config.attachmentsDir, `${attachmentId}.bundle`),
        new Uint8Array(1),
      );
    }
    const { branch, tip, snapshot } = packed;
    const workspace = () =>
      handoffs
        .applyBundle({
          projectId,
          repoRoot: project.workspaceRoot,
          handoffId: move,
          fenced: false,
          bundle: { attachmentId, branch, tip, snapshot },
          subagentBranches: undefined,
          uploadOwner: `kept:${move}`,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new Shelf.ShelfError({ detail: "Its files could not be put in place here.", cause }),
          ),
        );
    const { source } = entry.order;
    const threadId = yield* Staging.threadIdOf(source, move);
    const landed = { copy: move, threadId, projectId, knownUntil, how };
    yield* shelf.noteEntry({ ...entry, problem: null, landed });
    yield* imports.importThread({
      source: { ...source, handoffId: move },
      projectId,
      title: entry.title,
      modelSelection: { ...entry.modelSelection, instanceId },
      runtimeMode: entry.runtimeMode,
      interactionMode: entry.interactionMode,
      messages,
      linkOrigin: { sessionId: machine.sessionId, label: machine.label, access: "full-access" },
      ...(threadGroupsEnabled && entry.group !== null ? { group: entry.group } : {}),
      ...(kind === "folder" ? {} : { workspace }),
      ...(how === "woken"
        ? {
            continuationPrompt:
              "This thread goes on here from a copy. Read the note above, check what is there, then continue.",
          }
        : {}),
    });
    return { threadId, projectId };
  }, Effect.provideContext(services));

  const saidIn = Effect.fnUntraced(function* (
    entry: Shelf.Entry,
    { newer }: ReturnType<typeof newest>,
  ) {
    const copied = yield* shelf.messages(entry);
    const position = newer?.position ?? copied.length;
    const messages = [...copied.slice(0, position), ...(newer?.messages ?? [])];
    const queued = entry.waiting.filter(({ kind }) => kind === "queued").length;
    const unheard = copied.slice(position).filter(({ role }) => role === "user").length;
    return { messages, quoted: quotedIn(messages, position, Math.max(0, queued - unheard)) };
  });

  const bring = Effect.fn("Waking.bring")(function* <E>(
    machine: Shelf.Machine,
    entry: Shelf.Entry,
    bringing: Bringing,
    isWanted: Effect.Effect<boolean, E>,
  ) {
    const { goodbye, label, environmentId } = machine;
    const said = newest(goodbye, entry);
    const { knownUntil } = said;
    const { messages, quoted } = yield* saidIn(entry, said);
    const staged = yield* stage(entry, machine.sessionId, quoted, said, bringing);
    const files = !bringing.hasFiles
      ? "Its files could not be put in place here."
      : entry.folder === null
        ? "Its files were not copied."
        : `Its files are from ${spoken(entry.folder.takenAt)}.`;
    const notice: ImportedHistoryMessage = {
      role: "assistant",
      delivery: "async",
      text:
        bringing.how === "woken"
          ? `This thread went on here from a copy of the one on ${label}, as it was on ${spoken(knownUntil)}. ${files} Newer changes are only on ${label}.`
          : `This is a copy of a thread from ${label}, as it was on ${spoken(knownUntil)}. ${files} Newer changes are only on ${label}. Send a message to continue here.`,
      createdAt: messages.at(-1)?.createdAt ?? entry.takenAt,
    };
    return yield* locks
      .withLock(
        environmentId,
        Effect.gen(function* () {
          if (!(yield* isWanted)) return null;
          const all = [...messages, notice];
          return yield* land(machine, entry, staged, all, knownUntil, bringing.how);
        }),
      )
      .pipe(Effect.onExit(() => staging.discard(staged.move)));
  });

  const wakeOne = Effect.fn("Waking.wakeOne")(function* (
    environmentId: EnvironmentId,
    goodbye: Goodbye,
    threadId: ThreadId,
    family: ReadonlyArray<string>,
  ) {
    const current = Effect.gen(function* () {
      const machine = yield* shelf.machine(environmentId);
      const entry = (yield* shelf.entries(environmentId)).get(threadId);
      const isStanding =
        machine?.goodbye?.boot === goodbye.boot && !(yield* shelf.isRevoked(machine.sessionId));
      return isStanding && machine !== null && entry !== undefined ? { machine, entry } : null;
    });
    const before = yield* current;
    if (before === null) return null;
    const { entry, machine } = before;
    const landing = yield* landingOf(entry);
    if (landing?.state === "moved") return entry.landed;
    if (landing?.state === "deleted" || entry.landed?.how === "opened") return null;
    if (entry.folder === null) {
      return yield* new Shelf.ShelfError({
        detail: `Its folder was never copied here, so it goes on when ${machine.label} is back.`,
      });
    }
    const bringing = { family, hasFiles: true, how: "woken" as const };
    return yield* bring(
      machine,
      entry,
      bringing,
      Effect.map(current, (standing) => standing !== null),
    );
  });

  const reportToGiver = Effect.fn("Waking.reportToGiver")(
    function* (environmentId: EnvironmentId, threadId: ThreadId, here: ThreadId) {
      const given = (yield* remoteTasks).find(
        ({ parent, task: { remoteChild } }) =>
          remoteChild?.environmentId === environmentId &&
          remoteChild.threadId === threadId &&
          parent.archivedAt === null &&
          parent.deletedAt === null,
      );
      if (given === undefined) return;
      yield* adopt(given.parent.id, here, { taskId: given.task.id });
    },
    Effect.provideContext(services),
    Effect.ignoreCause({ log: true }),
  );

  const wake = Effect.fn("Waking.wake")(function* (environmentId: EnvironmentId, goodbye: Goodbye) {
    const pending = new Set(goodbye.threads.map(({ threadId }) => threadId));
    const landed = new Map<ThreadId, ThreadId>();
    const visit: (threadId: ThreadId) => Effect.Effect<void> = Effect.fnUntraced(
      function* (threadId) {
        if (!pending.delete(threadId)) return;
        const children = goodbye.children.filter((child) => child.parentThreadId === threadId);
        for (const child of children) yield* visit(child.threadId);
        const hereOf = (child: (typeof children)[number]) =>
          landed.get(child.threadId) ?? (child.environmentId === own ? child.threadId : undefined);
        const family = children.map((child) => {
          const here = hereOf(child);
          if (here !== undefined) {
            return `Your task "${child.title}" goes on here as ${formatThreadLink({ environmentId: own, threadId: here }, child.title)} (thread ${here}). It reports to you when it ends.`;
          }
          const there = placeOf(child, child.title);
          return child.environmentId === environmentId
            ? `Your task "${child.title}" did not come along: ${there}. Its result does not come here. Read it there with t3_thread_read.`
            : `Your task "${child.title}" goes on where it was: ${there}. Its result does not come here. Wait for it with t3_thread_wait and that environmentId, then read it with t3_thread_read.`;
        });
        const found = yield* wakeOne(environmentId, goodbye, threadId, family).pipe(
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* Effect.logWarning("A kept thread could not go on here", { cause });
              const entry = (yield* shelf.entries(environmentId)).get(threadId);
              if (entry === undefined) return null;
              const problem = Option.match(Cause.findErrorOption(cause), {
                onNone: () => "It could not go on here.",
                onSome: (error) => (isOwn(error) ? error.message : "It could not go on here."),
              });
              yield* shelf.noteEntry({ ...entry, problem });
              return null;
            }).pipe(Effect.orElseSucceed(() => null)),
          ),
        );
        if (found === null) return;
        landed.set(threadId, found.threadId);
        for (const child of children) {
          const here = hereOf(child);
          if (here === undefined) continue;
          yield* adopt(found.threadId, here, { title: child.title }).pipe(
            Effect.provideContext(services),
            Effect.ignoreCause({ log: true }),
          );
        }
        yield* reportToGiver(environmentId, threadId, found.threadId);
      },
    );
    for (const { threadId } of goodbye.threads) yield* visit(threadId);
  });

  const wakeLater = (environmentId: EnvironmentId, goodbye: Goodbye) =>
    Effect.sleep(pauses.beforeWaking).pipe(
      Effect.andThen(wake(environmentId, goodbye)),
      Effect.ignoreCause({ log: true }),
    );

  const part: Waking["Service"]["part"] = Effect.fn("Waking.part")(
    function* (environmentId, goodbye) {
      const machine = yield* shelf.machine(environmentId);
      if (machine === null) return [];
      const known = yield* shelf.entries(environmentId);
      const named = goodbye.threads.filter(({ threadId }) => known.get(threadId)?.landed === null);
      const now = DateTime.formatIso(yield* DateTime.now);
      const kept = { ...goodbye, threads: named };
      yield* shelf.noteMachine({ ...machine, lastContactAt: now, goodbye: kept });
      yield* wakeLater(environmentId, kept).pipe(Effect.forkIn(scope));
      return named.map(({ threadId }) => threadId);
    },
    (effect, environmentId) => locks.withLock(environmentId, effect),
  );

  const settle = Effect.fn("Waking.settle")(function* (
    machine: Shelf.Machine,
    { threadId, copy, outcome }: Wire.Hello["settled"][number],
  ) {
    const { environmentId, label } = machine;
    const entry = (yield* shelf.entries(environmentId)).get(threadId);
    if (entry?.landed?.copy !== copy) return;
    if (outcome === "moved") return yield* shelf.remove(environmentId, [threadId]);
    if (outcome === "both") {
      yield* leaveNotice(
        entry.landed.threadId,
        `kept:${copy}`,
        wentOnInBoth(label, { environmentId, threadId }, entry.title),
      ).pipe(Effect.provideContext(services), Effect.ignoreCause({ log: true }));
    }
    yield* shelf.noteEntry({ ...entry, landed: null });
  });

  const fateOf = Effect.fn("Waking.fateOf")(function* (
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ) {
    const entry = yield* shelf.entry(environmentId, threadId);
    if (entry === null || entry.landed === null) return { state: "released" as const, threadId };
    const { landed } = entry;
    const landing = yield* landingOf(entry);
    if (landing?.isDeleted === false && landing.state !== "moved") {
      yield* threads.dispatch({
        type: "thread.archive",
        commandId: CommandId.make(`command:kept:${landed.copy}:archive`),
        threadId: landed.threadId,
      });
    }
    if (landing !== null && landing.state !== null) {
      return {
        state: landing.state,
        threadId,
        copy: landed.copy,
        movedTo: landed.threadId,
        knownUntil: landed.knownUntil,
      };
    }
    yield* shelf.noteEntry({ ...entry, landed: null });
    return { state: "released" as const, threadId };
  });

  const welcome: Waking["Service"]["welcome"] = Effect.fn("Waking.welcome")(
    function* (environmentId, sessionId, hello) {
      const later = {
        problem: null,
        threads: hello.held.map((threadId) => ({ state: "working" as const, threadId })),
      };
      const answered = Effect.gen(function* () {
        const known = yield* shelf.machine(environmentId);
        if (known?.goodbye?.boot === hello.boot) return later;
        const machine: Shelf.Machine = {
          environmentId,
          sessionId,
          label: hello.label,
          lastContactAt: DateTime.formatIso(yield* DateTime.now),
          goodbye: null,
        };
        yield* shelf.noteMachine(machine);
        for (const settled of hello.settled) yield* settle(machine, settled);
        const landed = [...(yield* shelf.entries(environmentId))].flatMap(([threadId, entry]) =>
          entry.landed === null ? [] : [threadId],
        );
        const fates = yield* Effect.forEach(new Set([...hello.held, ...landed]), (threadId) =>
          fateOf(environmentId, threadId).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Where a thread went on is not known", { threadId, cause }).pipe(
                Effect.as({ state: "working" as const, threadId }),
              ),
            ),
          ),
        );
        return { problem: yield* shelf.problem(environmentId), threads: fates };
      });
      return yield* locks
        .withLock(environmentId, answered)
        .pipe(
          Effect.timeoutOrElse({ duration: "20 seconds", orElse: () => Effect.succeed(later) }),
        );
    },
  );

  const open: Waking["Service"]["open"] = Effect.fn("Waking.open")(
    function* (environmentId, threadId) {
      const machine = yield* shelf.machine(environmentId).pipe(Effect.mapError(failed));
      const entry = (yield* shelf.entries(environmentId).pipe(Effect.mapError(failed))).get(
        threadId,
      );
      if (machine === null || entry === undefined) {
        return yield* new KeptThreadError({
          message: "There is no copy of this thread here.",
        });
      }
      const shell = yield* shellOf(entry).pipe(Effect.mapError(failed));
      if (shell !== null) {
        if (shell.archivedAt !== null) {
          const again = (yield* random.uuidV4()).replaceAll("-", "");
          yield* threads
            .dispatch({
              type: "thread.unarchive",
              commandId: CommandId.make(`command:kept:${again}:unarchive`),
              threadId: shell.id,
            })
            .pipe(Effect.mapError(failed));
        }
        return { threadId: shell.id, projectId: shell.projectId };
      }
      const refusal = Effect.gen(function* () {
        const latest =
          (yield* shelf.machine(environmentId).pipe(Effect.mapError(failed))) ?? machine;
        if (!(yield* isAway(latest))) {
          return yield* new KeptThreadError({
            message: `${machine.label} may still be running. This thread opens here once it has been silent for two minutes.`,
          });
        }
        const isLeaving = latest.goodbye?.threads.some((one) => one.threadId === threadId);
        const isOpened = entry.landed !== null && entry.landed.how !== "woken";
        const isWaking = isLeaving === true && !(yield* shelf.isRevoked(latest.sessionId));
        const isComing = isWaking && entry.problem === null && !isOpened;
        if (isComing && (yield* landingOf(entry).pipe(Effect.mapError(failed))) === null) {
          return yield* new KeptThreadError({
            message: `${machine.label} shut down while this thread was working. It goes on here by itself within a few minutes.`,
          });
        }
      });
      yield* refusal;
      const bringing = Effect.fnUntraced(function* (hasFiles: boolean) {
        const latest = (yield* shelf.entry(environmentId, threadId)) ?? entry;
        const isDeleted = (yield* landingOf(latest))?.state === "deleted";
        const how = isDeleted ? ("reopened" as const) : ("opened" as const);
        return yield* bring(
          machine,
          latest,
          { family: [], hasFiles, how },
          Effect.as(refusal, true),
        );
      });
      const opened = yield* bringing(true).pipe(
        Effect.catchIf(
          (error) => !isKeptThreadError(error),
          (cause) =>
            Effect.logWarning("A kept thread opens without its files", { cause }).pipe(
              Effect.andThen(bringing(false)),
            ),
        ),
        Effect.mapError((error) => (isKeptThreadError(error) ? error : failed(error))),
      );
      return opened ?? (yield* failed(undefined));
    },
    (effect, environmentId, threadId) =>
      opening
        .withLock(`${environmentId}\n${threadId}`, effect)
        .pipe(Effect.forkIn(scope), Effect.flatMap(Fiber.join)),
  );

  const machines: Waking["Service"]["machines"] = Effect.gen(function* () {
    const found = [];
    for (const machine of yield* shelf.machines) {
      const { environmentId, label, lastContactAt } = machine;
      const entries = yield* shelf.entries(environmentId);
      const { size } = entries;
      const problem = yield* shelf.problem(environmentId);
      if (size === 0 && problem === null) continue;
      const isRevoked = yield* shelf.isRevoked(machine.sessionId);
      const away = yield* isAway(machine);
      found.push({
        environmentId,
        label,
        lastContactAt: DateTime.makeUnsafe(lastContactAt),
        away,
        threadCount: size,
        problem: isRevoked
          ? "The access of this machine was revoked. Its copies stay until you delete them."
          : problem,
        canDelete:
          isRevoked || (away && [...entries.values()].some(({ landed }) => landed === null)),
      });
    }
    return found;
  }).pipe(Effect.mapError(failed));

  const listed: Waking["Service"]["threads"] = Effect.fn("Waking.threads")(function* (
    environmentId,
    threadId,
  ) {
    const known = yield* shelf.entries(environmentId);
    const landed = [...known.values()].flatMap((entry) => entry.landed?.threadId ?? []);
    const present = new Set(
      landed.length === 0
        ? []
        : (yield* threads.getShellSnapshot({ threadIds: landed })).threads.map(({ id }) => id),
    );
    return [...known.values()]
      .filter(({ order }) => threadId === undefined || order.source.threadId === threadId)
      .map((entry) => ({
        threadId: entry.order.source.threadId,
        title: entry.title,
        projectTitle: entry.order.title,
        lastActivityAt: DateTime.makeUnsafe(entry.lastActivityAt),
        copiedAt: DateTime.makeUnsafe(entry.takenAt),
        folderCopiedAt: entry.folder === null ? null : DateTime.makeUnsafe(entry.folder.takenAt),
        openedAs:
          entry.landed !== null && present.has(entry.landed.threadId)
            ? entry.landed.threadId
            : null,
        problem: entry.problem,
      }))
      .toSorted(
        (left, right) =>
          right.lastActivityAt.epochMilliseconds - left.lastActivityAt.epochMilliseconds,
      );
  }, Effect.mapError(failed));

  const remove: Waking["Service"]["remove"] = Effect.fn("Waking.remove")(
    function* (environmentId) {
      const machine = yield* shelf.machine(environmentId);
      if (machine === null) return;
      if (yield* shelf.isRevoked(machine.sessionId)) {
        return yield* shelf.remove(environmentId, "all");
      }
      if (!(yield* isAway(machine))) {
        return yield* new KeptThreadError({
          message: `${machine.label} still copies its threads here. Stop using this machine as its main server first.`,
        });
      }
      const waiting = [...(yield* shelf.entries(environmentId))].flatMap(([threadId, entry]) =>
        entry.landed === null ? [threadId] : [],
      );
      yield* shelf.remove(environmentId, waiting);
    },
    (effect, environmentId) => locks.withLock(environmentId, effect),
    Effect.mapError((error) => (isKeptThreadError(error) ? error : failed(error))),
  );

  const noteWork = Effect.fn("Waking.noteWork")(
    function* (worked: ThreadId) {
      for (const { environmentId } of yield* shelf.machines) {
        const opened = Effect.map(shelf.entries(environmentId), (entries) =>
          [...entries.values()].find(
            ({ landed }) => landed?.threadId === worked && landed.how !== "woken",
          ),
        );
        if ((yield* opened) === undefined) continue;
        yield* locks.withLock(
          environmentId,
          Effect.gen(function* () {
            const entry = yield* opened;
            if (entry === undefined || entry.landed === null) return;
            yield* shelf.noteEntry({ ...entry, landed: { ...entry.landed, how: "woken" } });
            for (const { host, number, repository, watch } of entry.pullRequests) {
              if (watch === null) continue;
              yield* threads.dispatch({
                type: "thread.pull-request.watch",
                commandId: CommandId.make(
                  `command:kept:${worked}:watch:${host}/${repository}#${number}`,
                ),
                threadId: worked,
                host,
                repository,
                number,
                watching: true,
                ...watch,
              });
            }
          }),
        );
      }
    },
    Effect.ignoreCause({ log: true }),
  );

  yield* forkParked(
    threads.streamReactorEvents("lifecycle").pipe(
      Stream.filter(({ type }) => type === "run.created"),
      Stream.runForEach(({ threadId }) => noteWork(threadId)),
      Effect.ignoreCause({ log: true }),
    ),
  );
  yield* forkParked(
    Effect.gen(function* () {
      for (const machine of yield* shelf.machines) {
        if (machine.goodbye === null) continue;
        yield* wakeLater(machine.environmentId, machine.goodbye).pipe(Effect.forkIn(scope));
      }
    }).pipe(Effect.ignoreCause({ log: true })),
  );

  return Waking.of({ welcome, part, machines, threads: listed, open, remove });
});

export const layer = Layer.effect(Waking, make);
