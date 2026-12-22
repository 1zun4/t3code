import {
  EventId,
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadShell,
  ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import * as PendingUploadOwners from "../../assets/PendingUploadOwners.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { resolveWorktreesDirectory } from "../../worktreesDirectory.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as HandoffImport from "../handoff/HandoffImport.ts";
import { Allowance } from "./Allowance.ts";
import * as Cargo from "./Cargo.ts";
import { git } from "./git.ts";
import { Landing } from "./Landing.ts";
import * as Staging from "./Staging.ts";
import * as Transcript from "./Transcript.ts";

const Placed = Schema.Record(
  Schema.String,
  Schema.Struct({
    path: Schema.NullOr(Schema.String),
    branch: Schema.NullOr(Schema.String),
    reason: Schema.NullOr(Schema.String),
  }),
);
const encodePlaced = Schema.encodeEffect(Schema.fromJsonString(Placed));
const decodePlaced = Schema.decodeUnknownEffect(Schema.fromJsonString(Placed));

const refused = (message: string) =>
  Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message }));

export const applying = Effect.gen(function* () {
  const stock = yield* HandoffGit.HandoffGit;
  const staging = yield* Staging.Staging;
  const path = yield* Path.Path;
  const processes = yield* VcsProcess.VcsProcess;
  const run = (cwd: string, args: ReadonlyArray<string>) =>
    git(cwd, args).pipe(Effect.provideService(VcsProcess.VcsProcess, processes));

  const apply: HandoffGit.HandoffGit["Service"]["apply"] = Effect.fn("Arrival.apply")(
    function* (input) {
      const cargo = yield* staging.staged(input.handoffId.slice(0, 32));
      if (cargo === null) return yield* stock.apply(input);
      const empty = yield* run(input.repoRoot, ["rev-parse", "--verify", "--quiet", "HEAD"]).pipe(
        Effect.as(false),
        Effect.orElseSucceed(() => true),
      );
      const sent = {
        ...input,
        bundlePath: path.join(cargo.folder, `${input.handoffId}.bundle`),
      };
      const applied = yield* stock.apply(sent).pipe(
        Effect.catchTags({
          HandoffBranchDivergedError: () => stock.apply({ ...sent, branch: null }),
        }),
        Effect.provideService(Allowance, {
          exclude: () => Effect.succeed([]),
          timeoutMs: 30 * 60 * 1000,
        }),
      );
      if (empty) {
        yield* run(input.repoRoot, ["symbolic-ref", "--short", "HEAD"]).pipe(
          Effect.flatMap((branch) =>
            run(input.repoRoot, ["checkout", "--quiet", "-B", branch.trim(), input.tip]),
          ),
          Effect.ignore,
        );
      }
      return applied;
    },
  );
  return { apply };
});

const layerImport = Layer.effect(
  HandoffImport.HandoffImport,
  Effect.gen(function* () {
    const stock = yield* HandoffImport.HandoffImport;
    const staging = yield* Staging.Staging;
    const uploadOwners = yield* PendingUploadOwners.PendingUploadOwners;
    const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
    const fileSystem = yield* FileSystem.FileSystem;

    const destination: HandoffImport.HandoffImport["Service"]["destination"] = Effect.fn(
      "Arrival.destination",
    )(function* (input, uploadOwner) {
      if (!Cargo.isThere(input.projectId)) return yield* stock.destination(input, uploadOwner);
      const { handoffId } = input.source;
      const thread = yield* staging
        .landed(input.source, handoffId)
        .pipe(
          Effect.mapError(
            ({ message }) => new OrchestratorMcpFailure({ code: "orchestration_error", message }),
          ),
        );
      if (thread !== null) return { projectId: thread.projectId };
      const cargo = yield* staging.staged(handoffId);
      return cargo === null
        ? yield* refused("The files sent with this move are no longer here. Move the thread again.")
        : { projectId: cargo.move.projectId };
    });

    const applyBundle: HandoffImport.HandoffImport["Service"]["applyBundle"] = Effect.fn(
      "Arrival.applyBundle",
    )(function* (input) {
      const cargo = yield* staging.staged(input.handoffId);
      if (cargo !== null) {
        yield* uploadOwners.record(input.bundle.attachmentId, input.uploadOwner);
      }
      if (cargo?.move.kind !== "scratch") return yield* stock.applyBundle(input);
      const folder = yield* folders
        .folderForThread({
          projectId: input.projectId,
          threadId: ThreadId.make(input.handoffId),
          text: cargo.manifest.title,
        })
        .pipe(Effect.catch((error) => refused(error.message)));
      if (Option.isNone(folder)) {
        return yield* refused("Could not create a No project folder.");
      }
      const undo = fileSystem.remove(folder.value, { recursive: true }).pipe(Effect.ignore);
      yield* Effect.gen(function* () {
        const sent = yield* Cargo.unpack(cargo.archive, "folder", folder.value);
        const written = new Set(yield* Cargo.walk(folder.value));
        if (sent.every((entry) => written.has(entry))) return;
        return yield* refused(
          "The destination cannot preserve all file names in this folder. Check for names that differ only by case.",
        );
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.catchTags({
          CargoArchiveError: ({ message }) => refused(message),
          PlatformError: ({ message }) => refused(message),
        }),
        Effect.onError(() => undo),
      );
      return { worktreePath: folder.value, branch: null, undo };
    });

    return HandoffImport.HandoffImport.of({ destination, applyBundle });
  }),
).pipe(Layer.provide(PendingUploadOwners.layer));

const layerLanding = Layer.effect(
  Landing,
  Effect.gen(function* () {
    const scope = yield* Scope.Scope;
    const staging = yield* Staging.Staging;
    const checkouts = yield* HandoffGit.HandoffGit;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
    const sink = yield* EventSink.EventSinkV2;
    const projects = yield* ProjectService.ProjectService;
    const registry = yield* ProviderRegistry.ProviderRegistry;
    const settings = yield* ServerSettings.ServerSettingsService;
    const config = yield* ServerConfig.ServerConfig;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const processes = yield* VcsProcess.VcsProcess;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const locks = yield* KeyedLock.make<string>();

    const quietly = <A, E, R>(step: string, effect: Effect.Effect<A, E, R>, otherwise: A) =>
      effect.pipe(
        Effect.catchCause(() =>
          Effect.logWarning("peer-cargo.arrival-step-failed", { step }).pipe(Effect.as(otherwise)),
        ),
      );

    const placeEnv = (cargo: Staging.Staged, index: number, cwd: string) =>
      quietly(
        "env",
        Cargo.unpack(cargo.archive, `env/${index}`, cwd, { keep: true }).pipe(Effect.as(true)),
        false,
      );

    const placeSiblings = Effect.fn("Arrival.placeSiblings")(function* (
      cargo: Staging.Staged,
      move: string,
    ) {
      const record = path.join(cargo.folder, "placed.json");
      const placed = {
        ...(yield* fileSystem.readFileString(record).pipe(
          Effect.flatMap(decodePlaced),
          Effect.orElseSucceed(() => ({})),
        )),
      } as { -readonly [id in keyof typeof Placed.Type]: (typeof Placed.Type)[id] };
      const { worktreesDirectory } = yield* settings.getSettings;
      const home = yield* HostProcess.HomeDirectory;
      const parent =
        resolveWorktreesDirectory(worktreesDirectory, config.worktreesDir, path, home) ??
        config.worktreesDir;
      for (const [position, sibling] of cargo.manifest.siblings.entries()) {
        const root = cargo.move.roots[sibling.id];
        if (placed[sibling.id] !== undefined || root === undefined) continue;
        const index = position + 1;
        const folder = `moved-${move.slice(0, 8)}${index === 1 ? "" : `-${index}`}`;
        const worktreePath = path.join(parent, path.basename(root), folder);
        if (yield* fileSystem.exists(worktreePath)) {
          yield* git(root, ["worktree", "remove", "--force", worktreePath]).pipe(
            Effect.provideService(VcsProcess.VcsProcess, processes),
            Effect.ignore,
          );
        }
        placed[sibling.id] = yield* checkouts
          .apply({
            repoRoot: root,
            worktreePath,
            handoffId: `${move}-${index}`,
            bundlePath: "",
            branch: sibling.branch,
            tip: sibling.tip,
            snapshot: sibling.snapshot,
          })
          .pipe(
            Effect.tap(() => placeEnv(cargo, index, worktreePath)),
            Effect.match({
              onSuccess: ({ branch }) => ({ path: worktreePath, branch, reason: null }),
              onFailure: (error) => ({ path: null, branch: null, reason: error.message }),
            }),
          );
        yield* fileSystem.writeFileString(record, yield* encodePlaced(placed), { mode: 0o600 });
      }
      return placed;
    });

    const placeLooseFiles = Effect.fn("Arrival.placeLooseFiles")(function* (
      cargo: Staging.Staged,
      root: string,
      move: string,
    ) {
      const aside = path.join(root, `.moved-${move.slice(0, 8)}`);
      yield* fileSystem.makeDirectory(aside, { recursive: true });
      yield* Cargo.unpack(cargo.archive, "folder", aside);
      let leftAside = false;
      for (const entry of yield* Cargo.walk(aside)) {
        const incoming = path.join(aside, entry);
        const present = path.join(root, entry);
        if ((yield* fileSystem.lstat(incoming)).type === "Directory") continue;
        const settled = Effect.gen(function* () {
          if (Option.isNone(yield* Effect.option(fileSystem.lstat(present)))) {
            yield* fileSystem.makeDirectory(path.dirname(present), { recursive: true });
            yield* fileSystem.rename(incoming, present);
            return true;
          }
          const mine = yield* fileSystem.readFile(present);
          const theirs = yield* fileSystem.readFile(incoming);
          return Buffer.compare(mine, theirs) === 0;
        });
        if (!(yield* settled.pipe(Effect.orElseSucceed(() => false)))) leftAside = true;
        else yield* fileSystem.remove(incoming, { force: true });
      }
      if (leftAside) return aside;
      yield* fileSystem.remove(aside, { recursive: true });
      return null;
    });

    const adoptSession = Effect.fn("Arrival.adoptSession")(function* (
      cargo: Staging.Staged,
      threadId: ThreadId,
      cwd: string,
    ) {
      const { session } = cargo.manifest;
      if (session === null) return;
      const { instanceId } = cargo.move;
      const provider = (yield* registry.getProviders).find((one) => one.instanceId === instanceId);
      if (provider === undefined) return;
      const arrived = path.join(cargo.folder, "session");
      yield* fileSystem.makeDirectory(arrived, { recursive: true, mode: 0o700 });
      yield* Cargo.unpack(cargo.archive, "session", arrived, { secret: true });
      const key = provider.continuation?.groupKey;
      if (!(yield* Transcript.place(key, session.nativeId, cwd, arrived))) return;
      const { driver } = provider;
      yield* threadCommands.withLock(
        threadId,
        Effect.gen(function* () {
          const { thread, providerThreads, runs } = yield* threads.getThreadRecords(threadId, [
            "providerThreads",
            "runs",
          ]);
          if (providerThreads.length > 0 || runs.length > 0) return;
          const now = yield* DateTime.now;
          const id = ProviderThreadId.make(`provider-thread:moved:${threadId}`);
          const strong = (nativeId: string) => ({ driver, nativeId, strength: "strong" as const });
          yield* sink.write({
            events: [
              {
                id: EventId.make(`peer-cargo:provider-thread:${threadId}`),
                type: "provider-thread.updated",
                threadId,
                driver,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: {
                  id,
                  driver,
                  providerInstanceId: instanceId,
                  providerSessionId: null,
                  appThreadId: threadId,
                  ownerNodeId: null,
                  nativeThreadRef: strong(session.nativeId),
                  nativeConversationHeadRef:
                    session.headId === null ? null : strong(session.headId),
                  nativeMetadata: session.metadata,
                  status: "idle",
                  firstRunOrdinal: null,
                  lastRunOrdinal: null,
                  handoffIds: [],
                  forkedFrom: null,
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`peer-cargo:thread:${threadId}:session`),
                type: "thread.metadata-updated",
                threadId,
                providerInstanceId: thread.providerInstanceId,
                occurredAt: now,
                payload: { ...thread, activeProviderThreadId: id, updatedAt: now },
              },
            ],
          });
        }),
      );
    });

    const settleIn = Effect.fn("Arrival.settleIn")(function* (
      cargo: Staging.Staged,
      move: string,
      shell: OrchestrationV2ThreadShell,
    ) {
      const { kind, projectId } = cargo.move;
      const { from, packed, siblings, stayed, queued } = cargo.manifest;
      const { workspaceRoot } = yield* projects
        .getById(projectId)
        .pipe(Effect.flatMap(Effect.fromOption));
      const cwd = shell.worktreePath ?? workspaceRoot;
      const placed = yield* quietly("siblings", placeSiblings(cargo, move), {});
      const failed = siblings.flatMap(({ id, name }) =>
        placed[id]?.path == null ? [`${name} (${placed[id]?.reason ?? "not applied"})`] : [],
      );
      let aside: string | null = null;
      if (kind === "folder") {
        const lost = "loose files (they could not be written here)";
        aside = yield* placeLooseFiles(cargo, workspaceRoot, move).pipe(
          Effect.catchCause(() => Effect.sync(() => (failed.push(lost), null))),
        );
      }
      if (kind === "repository" && !(yield* placeEnv(cargo, 0, cwd))) {
        failed.push("env files (they could not be written here)");
      }
      yield* quietly("session", adoptSession(cargo, shell.id, cwd), undefined);

      const { label, platform } = yield* environment.getDescriptor;
      const behind = [...stayed, ...failed];
      const listed = behind.slice(0, 40).join(", ");
      return [
        `This thread moved from ${from.label} (${from.platform}) to ${label} (${platform.os}).`,
        cwd === from.cwd
          ? `Its folder is still ${cwd}.`
          : `Its folder was ${from.cwd} and is now ${cwd}. Earlier messages name the old paths.`,
        ...(packed.branch !== null && shell.branch === null
          ? [
              `The checkout sits on commit ${packed.tip.slice(0, 12)} without a branch, because ${packed.branch} is checked out elsewhere here or has other commits.`,
            ]
          : []),
        ...siblings.flatMap(({ id, name }) => {
          const one = placed[id];
          return one?.path == null
            ? []
            : [`The work from ${name} is in ${one.path}${one.branch ? ` on ${one.branch}` : ""}.`];
        }),
        ...(aside === null
          ? []
          : [`Files that exist here with other contents were put in ${aside} instead.`]),
        ...(listed === ""
          ? []
          : [
              `Stayed on ${from.label}: ${listed}${behind.length > 40 ? ` and ${behind.length - 40} more` : ""}.`,
            ]),
        "Processes that were running there did not move.",
        ...(queued.length === 0
          ? []
          : [`The user had already queued this:\n\n${queued.join("\n\n")}`]),
      ].join("\n");
    });

    const landingOn =
      (
        stock: ThreadImportService.ThreadImportService["Service"],
      ): ThreadImportService.ThreadImportService["Service"]["importThread"] =>
      (input) => {
        const move = input.source.handoffId;
        const landing = Effect.gen(function* () {
          const cargo = yield* staging.staged(move);
          if (cargo === null) return yield* stock.importThread(input);
          if (input.linkOrigin?.sessionId !== cargo.move.sessionId) {
            return yield* new ThreadImportService.ThreadImportOtherLinkError({
              threadId: input.source.threadId,
            });
          }
          const { continuationPrompt, workspace, ...thread } = input;
          const arriving = {
            ...thread,
            modelSelection: { ...input.modelSelection, instanceId: cargo.move.instanceId },
            ...(workspace === undefined || cargo.move.kind === "folder" ? {} : { workspace }),
          };
          const imported = yield* stock.importThread(arriving);
          const note = yield* quietly(
            "settle-in",
            threads.getThreadShell(imported.threadId).pipe(
              Effect.flatMap((shell) =>
                shell === null ? Effect.succeed("") : settleIn(cargo, move, shell),
              ),
              Effect.provideService(FileSystem.FileSystem, fileSystem),
              Effect.provideService(Path.Path, path),
            ),
            "",
          );
          const continued =
            continuationPrompt === undefined
              ? imported
              : yield* stock.importThread({
                  ...arriving,
                  continuationPrompt: [note, continuationPrompt].filter(Boolean).join("\n\n"),
                });
          yield* staging.discard(move);
          return { ...continued, created: imported.created };
        });
        return locks
          .withLock(move, landing)
          .pipe(
            Effect.forkIn(scope),
            Effect.flatMap(Fiber.join),
            Effect.withSpan("Arrival.importThread"),
          );
      };

    return (stock: ThreadImportService.ThreadImportService["Service"]) =>
      ThreadImportService.ThreadImportService.of({ importThread: landingOn(stock) });
  }),
).pipe(Layer.provide(ThreadCommandExecutor.layer));

export const layer = Layer.merge(layerImport, layerLanding);
