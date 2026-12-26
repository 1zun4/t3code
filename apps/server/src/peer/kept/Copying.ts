import { EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { KeptThreadsOverview } from "@t3tools/contracts/keptThread";
import {
  isProviderNativeSubagentThread,
  linkOriginIsFenced,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import { backgroundWorkHoldsCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { restartExpected } from "../../cloud/updateHandoff.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import type * as EventSink from "../../orchestration-v2/EventSink.ts";
import type * as ProviderRuntimeRecovery from "../../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import type * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import type * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import type * as ProjectService from "../../project/ProjectService.ts";
import type * as RepositoryIdentityResolver from "../../project/RepositoryIdentityResolver.ts";
import type * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import type * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import { forkParked } from "../../serverActivation.ts";
import type * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as ServerSettings from "../../serverSettings.ts";
import type * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as Cargo from "../cargo/Cargo.ts";
import type * as Logbook from "../cargo/Logbook.ts";
import { isNotice } from "../cargo/pause.ts";
import { movesDirectory } from "../cargo/Staging.ts";
import type * as HandoffGit from "../handoff/HandoffGit.ts";
import type * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import type * as PeerLinks from "../PeerLinks.ts";
import * as Contents from "./contents.ts";
import * as MainServer from "./MainServer.ts";
import * as Parting from "./Parting.ts";
import * as Wire from "./Wire.ts";

export const Rhythm = Context.Reference<{
  readonly afterRun: Duration.Input;
  readonly whileRunning: Duration.Input;
  readonly beat: Duration.Input;
  readonly untilGone: Duration.Input;
}>("t3/peer/kept/Copying/Rhythm", {
  defaultValue: () => ({
    afterRun: "10 seconds",
    whileRunning: "5 minutes",
    beat: "45 seconds",
    untilGone: "10 minutes",
  }),
});

const Servers = Schema.fromJsonString(Schema.Array(EnvironmentId));
const decodeServers = Schema.decodeEffect(Servers);
const encodeServers = Schema.encodeEffect(Servers);
const encodeHello = Schema.encodeEffect(Schema.fromJsonString(Wire.Hello));
const decodeWelcome = Schema.decodeEffect(Schema.fromJsonString(Wire.Welcome));
const decodeInventory = Schema.decodeEffect(Schema.fromJsonString(Wire.Inventory));
const decodeKept = Schema.decodeEffect(Schema.fromJsonString(Wire.Kept));
const encodeSeal = Schema.encodeEffect(Schema.fromJsonString(Wire.Seal));
const encodeForget = Schema.encodeEffect(Schema.fromJsonString(Wire.Forget));
const decodeReceived = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ received: Schema.Number })),
);

type Copied = NonNullable<KeptThreadsOverview["copying"]>;

export class Copying extends Context.Service<
  Copying,
  { readonly status: Effect.Effect<Copied | null> }
>()("t3/peer/kept/Copying") {}

const isRunning = ({ activityRunStatus, pendingBackgroundTasks }: OrchestrationV2ThreadShell) =>
  activityRunStatus != null || backgroundWorkHoldsCompletion(pendingBackgroundTasks ?? []);

const isCopied = (shell: OrchestrationV2ThreadShell) =>
  (shell.handoff === undefined || shell.handoff.state === "failed") &&
  shell.lineage.sideChat !== true &&
  !isProviderNativeSubagentThread(shell) &&
  (shell.linkOrigin === undefined || !linkOriginIsFenced(shell.linkOrigin));

const isLatelyUsed = (shell: OrchestrationV2ThreadShell, now: number) =>
  shell.archivedAt === null &&
  shell.settledAt === null &&
  shell.settledOverride !== "settled" &&
  shell.latestRunRequestedAt != null &&
  now - shell.latestRunRequestedAt.epochMilliseconds < Duration.toMillis("14 days");

const make = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const random = yield* SecureRandom.SecureRandom;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const rhythm = yield* Rhythm;
  const services = yield* Effect.context<
    | EventSink.EventSinkV2
    | FileSystem.FileSystem
    | HandoffGit.HandoffGit
    | HttpClient.HttpClient
    | Logbook.Logbook
    | ManagedPolicy.ManagedPolicy
    | ManagedProjectFolders.ManagedProjectFolders
    | Path.Path
    | PeerLinks.PeerLinks
    | ProjectService.ProjectService
    | ProviderRegistry.ProviderRegistry
    | ProviderRuntimeRecovery.ProviderRuntimeRecoveryService
    | ProviderSessionManager.ProviderSessionManagerV2
    | RepositoryIdentityResolver.RepositoryIdentityResolver
    | ScheduledTaskService.ScheduledTaskService
    | SecureRandom.SecureRandom
    | ServerConfig.ServerConfig
    | ServerEnvironment.ServerEnvironment
    | ThreadHandoff.ThreadHandoff
    | ThreadManagement.ThreadManagementService
    | VcsProcess.VcsProcess
  >();
  const boot = yield* random.uuidV4();
  const startedAt = yield* Clock.currentTimeMillis;
  let awakeSince = startedAt;
  let seenAt = startedAt;
  const poked = yield* Queue.sliding<void>(1);
  const changed = yield* Queue.sliding<void>(1);

  let copies = new Map<ThreadId, Wire.Kept>();
  const sent = new Map<ThreadId, ReadonlyArray<string>>();
  const rests = new Map<ThreadId, { readonly from: number; readonly pause: number }>();
  const askedAt = new Map<ThreadId, number>();
  const unanswered = new Set<ThreadId>();
  const refusedAt = new Map<EnvironmentId, number>();
  const memory = path.join(config.stateDir, "main-servers.json");
  const left = new Set<EnvironmentId>(
    yield* fileSystem.readFileString(memory).pipe(
      Effect.flatMap(decodeServers),
      Effect.orElseSucceed(() => []),
    ),
  );
  let remembered = [...left].join();
  let greetedOn: EnvironmentId | null = null;
  let listedOn: EnvironmentId | null = null;
  let sendingTo: EnvironmentId | null = null;
  const stuck = new Map<ThreadId, string>();
  const refused: Contents.Refused = new Map();
  let copiedAt: Copied["copiedAt"] = null;
  let remaining = 0;
  let unreached: string | null = null;
  let warned: string | null = null;

  const mainServer = Effect.gen(function* () {
    const { mainServer: main } = yield* settings.getSettings;
    return main === (yield* environment.getEnvironmentId) ? null : main;
  }).pipe(Effect.orElseSucceed(() => null));

  const isDropped = (target: EnvironmentId) =>
    ServerSettings.readServerSettingsFile.pipe(
      Effect.map((saved) => saved.mainServer !== target),
      Effect.orElseSucceed(() => false),
    );

  const noteSleep = Effect.map(Clock.currentTimeMillis, (now) => {
    if (now - seenAt > 60_000) {
      awakeSince = now;
      listedOn = null;
    }
    seenAt = now;
  });

  const greet = Effect.fn("Copying.greet")(function* (server: MainServer.MainServer) {
    const { label } = yield* environment.getDescriptor;
    let settled: Wire.Hello["settled"] = [];
    while (true) {
      const held = (yield* Parting.held).filter(({ environmentId }) => environmentId === server.id);
      const hello = yield* encodeHello({
        protocol: Wire.PROTOCOL,
        boot,
        label,
        held: held.map(({ threadId }) => threadId),
        settled,
      });
      const welcome = yield* server.post("hello", hello).pipe(Effect.flatMap(decodeWelcome));
      yield* noteSleep;
      const presence = { startedAt, awakeSince };
      settled = yield* Parting.settle(server.id, server.label, presence, welcome);
      if (settled.length === 0) return welcome;
    }
  });

  const inventoryOf = Effect.fn("Copying.inventoryOf")(function* (server: MainServer.MainServer) {
    const body = yield* server.ask((route) => HttpClientRequest.get(`${route}/threads`));
    return (yield* decodeInventory(body)).threads;
  });

  const remember = Effect.fnUntraced(
    function* () {
      const servers = [...left].join();
      if (servers === remembered) return;
      const contents = yield* encodeServers([...left]);
      yield* writeFileStringAtomically({ filePath: memory, contents });
      remembered = servers;
    },
    Effect.ignoreCause({ log: true }),
  );

  const forget = Effect.fn("Copying.forget")(function* (
    server: MainServer.MainServer,
    gone: ReadonlyArray<ThreadId>,
  ) {
    yield* server.post("forget", yield* encodeForget({ threads: gone }));
  });

  const visit = Effect.fn("Copying.visit")(
    function* (target: EnvironmentId, isChosen: boolean) {
      const server = yield* MainServer.connect(target);
      const welcome = yield* greet(server);
      refusedAt.delete(target);
      const isWorking = welcome.threads.some(({ state }) => state === "working");
      if (isChosen) {
        warned = welcome.problem;
        unreached = null;
        if (listedOn !== target) yield* Queue.offer(poked, undefined);
        greetedOn = target;
      } else if (!isWorking && sendingTo !== target && (yield* isDropped(target))) {
        const copies = yield* inventoryOf(server);
        yield* forget(
          server,
          copies.map(({ threadId }) => threadId),
        );
        if (listedOn === target) listedOn = null;
        left.delete(target);
        yield* remember();
      }
      return isWorking;
    },
    (effect, target, isChosen) =>
      effect.pipe(
        Effect.tapError((error) =>
          Effect.gen(function* () {
            if (isChosen) unreached = error.message;
            if (listedOn === target) listedOn = null;
            const status = MainServer.isMainServerError(error) ? error.status : null;
            const now = yield* Clock.currentTimeMillis;
            if (status === 401 || status === 403) {
              refusedAt.set(target, refusedAt.get(target) ?? now);
            }
            const since = refusedAt.get(target) ?? now;
            const isGivenUp = now - since >= Duration.toMillis(rhythm.untilGone);
            if (status === 410 || isGivenUp) yield* Parting.releaseAll(target);
          }),
        ),
        Effect.catchCause((cause) =>
          Effect.logDebug("The main server was not greeted", { cause }).pipe(Effect.as(false)),
        ),
      ),
  );

  const beat = Effect.gen(function* () {
    const main = yield* mainServer;
    const holders = (yield* Parting.held).map(({ environmentId }) => environmentId);
    if (main !== null) left.add(main);
    yield* remember();
    if (greetedOn !== main) greetedOn = null;
    const targets = new Set([main, ...left, ...holders]);
    let isWorking = false;
    for (const target of targets) {
      if (target !== null) isWorking = (yield* visit(target, target === main)) || isWorking;
    }
    return isWorking ? "5 seconds" : rhythm.beat;
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Held threads could not be read", { cause }).pipe(Effect.as(rhythm.beat)),
    ),
  );

  const stampOf = ({ updatedAt }: OrchestrationV2ThreadShell) => DateTime.formatIso(updatedAt);

  const look = Effect.fn("Copying.look")(function* () {
    const now = yield* Clock.currentTimeMillis;
    const { threads: active, archivedThreads } = yield* threads.getShellSnapshot();
    const shells = [...active, ...archivedThreads];
    const copied = shells.filter(isCopied);
    const isStale = (shell: OrchestrationV2ThreadShell) => {
      const kept = copies.get(shell.id);
      if (kept?.stamp !== stampOf(shell)) return true;
      const isHeavy = kept.folder !== null || Object.keys(kept.session).length > 0;
      return isHeavy && !isLatelyUsed(shell, now);
    };
    const stale = copied
      .filter(isStale)
      .toSorted(
        (left, right) => right.updatedAt.epochMilliseconds - left.updatedAt.epochMilliseconds,
      );
    const afterRun = Duration.toMillis(rhythm.afterRun);
    const whileRunning = Duration.toMillis(rhythm.whileRunning);
    const dueAt = (shell: OrchestrationV2ThreadShell) => {
      const at = askedAt.get(shell.id);
      if (at !== undefined) return at + afterRun;
      const { from, pause } = rests.get(shell.id) ?? { from: 0, pause: 0 };
      if (isRunning(shell) && copies.has(shell.id)) return from + Math.max(pause, whileRunning);
      const { latestRunCompletedAt, latestRunRequestedAt, updatedAt } = shell;
      const ended = latestRunCompletedAt ?? latestRunRequestedAt ?? updatedAt;
      return Math.max(from + pause, ended.epochMilliseconds + afterRun);
    };
    const seen = new Set(shells.map(({ id }) => id));
    for (const id of stuck.keys()) if (!copied.some((shell) => shell.id === id)) stuck.delete(id);
    const gone = yield* Effect.filter(
      [...copies.keys()].filter((threadId) => !seen.has(threadId)),
      (threadId) =>
        threads.getThreadRecords(threadId, []).pipe(
          Effect.map(({ thread }) => thread.deletedAt !== null),
          Effect.orElseSucceed(() => false),
        ),
    );
    const moved = shells.flatMap(({ handoff, id }) =>
      handoff?.state === "departed" && copies.has(id) ? [id] : [],
    );
    return {
      now,
      gone: [...gone, ...moved],
      left: stale.filter(
        (shell) => !copies.get(shell.id)?.stamp || stuck.has(shell.id) || dueAt(shell) <= now,
      ).length,
      due: stale.filter((shell) => dueAt(shell) <= now).slice(0, 20),
      next: Math.min(...stale.map(dueAt)),
    };
  });

  const send = Effect.fn("Copying.send")(function* (
    server: MainServer.MainServer,
    id: string,
    archive: string,
  ) {
    const total = Number((yield* fileSystem.stat(archive)).size);
    for (let offset = 0; offset < total;) {
      const chunks = yield* fileSystem
        .stream(archive, { offset, bytesToRead: 4 * 1024 ** 2 })
        .pipe(Stream.runCollect);
      const part = yield* Cargo.compress(Buffer.concat(chunks));
      const answer = yield* server
        .ask((route) =>
          HttpClientRequest.put(`${route}/copies/${id}`, { urlParams: { offset, total } }).pipe(
            HttpClientRequest.bodyUint8Array(part, "application/zstd"),
          ),
        )
        .pipe(MainServer.persistently, Effect.flatMap(decodeReceived));
      offset = answer.received;
    }
    const sha256 = yield* Cargo.digest(archive);
    return yield* server
      .post(`copies/${id}/seal`, yield* encodeSeal({ sha256 }))
      .pipe(MainServer.persistently, Effect.flatMap(decodeKept));
  });

  const copy = Effect.fn("Copying.copy")(function* (
    server: MainServer.MainServer,
    shell: OrchestrationV2ThreadShell,
  ) {
    const before = yield* Clock.currentTimeMillis;
    askedAt.delete(shell.id);
    const directory = movesDirectory(config, path);
    yield* fileSystem.makeDirectory(directory, { recursive: true, mode: 0o700 });
    const staging = yield* fileSystem.makeTempDirectoryScoped({ directory, prefix: "out-" });
    const id = (yield* random.uuidV4()).replaceAll("-", "");
    const { archive, messages, problem } = yield* Contents.take(shell.id, {
      id,
      stamp: stampOf(shell),
      isWhole: isLatelyUsed(shell, before),
      known: copies.get(shell.id),
      stored: new Set([...copies.values()].flatMap(({ folder }) => folder ?? [])),
      refused,
      staging,
    });
    copies.set(shell.id, yield* send(server, id, archive));
    if (isLatelyUsed(shell, before)) sent.set(shell.id, messages.map(Parting.markOf));
    else sent.delete(shell.id);
    const after = yield* Clock.currentTimeMillis;
    rests.set(shell.id, { from: after, pause: 4 * (after - before) });
    if (problem === null) stuck.delete(shell.id);
    else stuck.set(shell.id, problem);
  }, Effect.scoped);

  const round = Effect.fn("Copying.round")(function* () {
    const main = yield* mainServer;
    if (main === null || greetedOn !== main) {
      listedOn = null;
      return Duration.infinity;
    }
    const server = yield* MainServer.connect(main);
    if (listedOn !== main) {
      const listed = new Map((yield* inventoryOf(server)).map((kept) => [kept.threadId, kept]));
      for (const [threadId, { stamp }] of copies) {
        if (listed.get(threadId)?.stamp === stamp) continue;
        sent.delete(threadId);
        rests.delete(threadId);
      }
      copies = listed;
      listedOn = main;
    }
    const { now, gone, left, due, next } = yield* look();
    if (gone.length > 0) {
      yield* forget(server, gone);
      for (const threadId of gone) {
        copies.delete(threadId);
        sent.delete(threadId);
      }
    }
    remaining = left;
    if (left === 0) copiedAt = yield* DateTime.now;
    if (due.length === 0) return Duration.millis(Math.min(60_000, Math.max(250, next - now)));
    for (const shell of due) {
      if ((yield* mainServer) !== main) return Duration.zero;
      sendingTo = main;
      yield* copy(server, shell).pipe(
        Effect.ensuring(Effect.sync(() => (sendingTo = null))),
        Effect.tapError((error) =>
          Effect.sync(() => {
            stuck.set(shell.id, `"${shell.title}" could not be copied: ${error.message}`);
            rests.set(shell.id, { from: now, pause: Duration.toMillis("5 minutes") });
          }),
        ),
        Effect.catchIf(
          (error) => !MainServer.refusesAll(error),
          () => Effect.void,
        ),
      );
    }
    return Duration.zero;
  });

  const copying = Effect.gen(function* () {
    let failures = 0;
    while (true) {
      const pause = yield* round().pipe(
        Effect.tap(() => Effect.sync(() => (failures = 0))),
        Effect.tapError(({ message }) => Effect.sync(() => (unreached = message))),
        Effect.catchCause((cause) =>
          Effect.logInfo("Copying threads to the main server paused", { cause }).pipe(
            Effect.as(Duration.seconds(Math.min(300, 2 ** ++failures))),
          ),
        ),
      );
      if (failures > 0) yield* Effect.sleep(pause);
      else yield* Queue.take(poked).pipe(Effect.timeoutOption(pause));
    }
  });

  yield* beat.pipe(Effect.provideContext(services), Effect.timeoutOption("3 seconds"));
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const main = yield* mainServer;
      if (main === null || (yield* restartExpected)) return;
      const accepted = yield* Parting.goodbye(main, boot, (threadId) => {
        const copy = copies.get(threadId);
        return copy && { stamp: copy.stamp, sent: sent.get(threadId) ?? null };
      });
      yield* Effect.logInfo("Said goodbye to the main server", { threads: accepted.length });
    }).pipe(
      Effect.withSpan("server.shutdown.goodbye"),
      Effect.provideContext(services),
      Effect.ignoreCause({ log: true }),
    ),
  );

  yield* forkParked(
    beat.pipe(
      Effect.flatMap((pause) => Queue.take(changed).pipe(Effect.timeoutOption(pause))),
      Effect.forever,
      Effect.provideContext(services),
    ),
  );
  yield* forkParked(
    Parting.clearQueues.pipe(Effect.provideContext(services), Effect.ignoreCause({ log: true })),
  );
  yield* forkParked(noteSleep.pipe(Effect.andThen(Effect.sleep("10 seconds")), Effect.forever));
  yield* forkParked(copying.pipe(Effect.provideContext(services)));
  yield* forkParked(
    threads.streamDomainEvents.pipe(
      Stream.runForEach((event) => {
        const { threadId, type } = event;
        const message = type === "message.updated" ? event.payload : null;
        const isAsked = message?.role === "user" && !isNotice(message);
        if (isAsked) unanswered.add(threadId);
        const isAnswer = message?.role === "assistant" && message.createdBy === "agent";
        const isAnswered = isAnswer && unanswered.delete(threadId) && !askedAt.has(threadId);
        if (isAsked || isAnswered) askedAt.set(threadId, event.occurredAt.epochMilliseconds);
        return isAsked ||
          isAnswered ||
          [
            "run.created",
            "run.updated",
            "thread.archived",
            "thread.unarchived",
            "thread.deleted",
          ].includes(type)
          ? Queue.offer(poked, undefined)
          : Effect.void;
      }),
      Effect.ignoreCause({ log: true }),
    ),
  );
  yield* forkParked(
    settings.streamChanges.pipe(
      Stream.runForEach(() => Queue.offer(changed, undefined)),
      Effect.ignoreCause({ log: true }),
    ),
  );

  return Copying.of({
    status: Effect.map(mainServer, (main) =>
      main === null
        ? null
        : {
            copiedAt,
            remaining,
            problem: unreached ?? warned ?? stuck.values().next().value ?? null,
          },
    ),
  });
});

export const layer = Layer.effect(Copying, make);
