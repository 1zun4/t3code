import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { repositoryGroupingKeyOf } from "@t3tools/contracts/environment";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import { ThreadHandoffError } from "@t3tools/contracts/peerLink";
import type { Project } from "@t3tools/contracts/project";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { attachmentRelativePath } from "../../attachmentStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../../project/RepositoryIdentityResolver.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import { forkParked } from "../../serverActivation.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  makeFindRemovedWorktree,
  ThreadWorktreeRestore,
} from "../../workspace/restoreMissingWorktree.ts";
import { makeIsManagedWorktreePath } from "../../worktreesDirectory.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import * as PeerForwarding from "../PeerForwarding.ts";
import * as PeerLinks from "../PeerLinks.ts";
import { Allowance } from "./Allowance.ts";
import * as Cargo from "./Cargo.ts";
import { entries, git, gitLine, gitOutput, lines } from "./git.ts";
import * as Leftovers from "./leftovers.ts";
import * as Logbook from "./Logbook.ts";
import { leave } from "./neighbours.ts";
import { nestedRepositories, withoutNested } from "./nestedRepositories.ts";
import * as Pause from "./pause.ts";
import { movesDirectory } from "./Staging.ts";
import * as Transcript from "./Transcript.ts";
import * as Unconfirmed from "./unconfirmed.ts";
import { branchOf, checkoutOf, repositoryOf, unfinishedIn } from "./workingTree.ts";

type Order = typeof Cargo.Order.Type;
type Answer = typeof Cargo.Answer.Type;
type Manifest = typeof Cargo.Manifest.Type;

const tooLarge = (bytes: number) =>
  `The thread's files take ${(bytes / 1024 ** 3).toFixed(1)} GiB, over the ${Cargo.MAX_BYTES / 1024 ** 3} GiB a move carries. Push the branch or delete what is not needed, then move again.`;

const NO_COMMIT = "0".repeat(40);
export const LOOSE_FILES_BYTES = 50 * 1024 * 1024;
const ENV_FILE_BYTES = 1024 * 1024;
const KEYS = [".ssh", ".gnupg", ".aws", ".kube"];
const OCCUPIED = /running a turn|subagents are still working/;

const isHandoffGitError = Schema.is(
  Schema.Union([
    HandoffGit.HandoffNotARepositoryError,
    HandoffGit.HandoffTooLargeError,
    HandoffGit.HandoffMissingBaseError,
    HandoffGit.HandoffBranchCheckedOutError,
    HandoffGit.HandoffBranchDivergedError,
    HandoffGit.HandoffGitStepError,
  ]),
);
const encodeOrder = Schema.encodeEffect(Schema.fromJsonString(Cargo.Order));
const encodeManifest = Schema.encodeEffect(Schema.fromJsonString(Cargo.Manifest));
const decodeAnswer = Schema.decodeUnknownEffect(Schema.fromJsonString(Cargo.Answer));
const decodeArrived = Schema.decodeUnknownEffect(Schema.fromJsonString(Cargo.Arrived));
const decodeReceived = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ received: Schema.Number })),
);
const decodeRefusal = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.String })),
);

const Moving = Context.Reference<boolean>("t3/peer/cargo/Departure/Moving", {
  defaultValue: () => false,
});

export const Bundling = Context.Reference<{
  readonly maxBytes: number;
  readonly bundleArgs?: ReadonlyArray<string>;
}>("t3/peer/cargo/Departure/Bundling", {
  defaultValue: () => ({
    maxBytes: Cargo.MAX_BYTES,
    bundleArgs: ["-c", "core.bigFileThreshold=1m"],
  }),
});

class DepartureError extends Schema.TaggedError<DepartureError>()("DepartureError", {
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

class UnansweredError extends Schema.TaggedError<UnansweredError>()("UnansweredError", {
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return "The other machine stopped answering while the thread's files were on their way.";
  }
}

const call = Effect.fn("Departure.call")(
  function* (
    environmentId: EnvironmentId,
    build: (url: string) => HttpClientRequest.HttpClientRequest,
  ) {
    const links = yield* PeerLinks.PeerLinks;
    const client = yield* HttpClient.HttpClient;
    const link = yield* links.resolve(environmentId);
    const { status, text } = yield* client
      .execute(build(`${link.url}${Cargo.ROUTE}`).pipe(HttpClientRequest.bearerToken(link.token)))
      .pipe(
        Effect.flatMap((response) =>
          Effect.map(response.text, (body) => ({ status: response.status, text: body })),
        ),
        Effect.timeout("5 minutes"),
        // oxlint-disable-next-line t3code/require-error-cause -- the request error names the link's address
        Effect.mapError(() => new UnansweredError({})),
      );
    if (status >= 500 && status !== 507) return yield* new UnansweredError({});
    return { status, text };
  },
  Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
);

const persistently = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.retry({ times: 6, schedule: Schedule.exponential("500 millis") }));

const refusalOf = ({ status, text }: { readonly status: number; readonly text: string }) => {
  const reason = Option.getOrUndefined(decodeRefusal(text))?.error;
  if (reason?.includes(" ")) return reason;
  return status === 401 || status === 403
    ? "The link to the other machine ended or no longer has full access. Link it again, then move."
    : `The other machine answered HTTP ${status}.`;
};

export const providerOf = Effect.fnUntraced(function* (instanceId: ModelSelection["instanceId"]) {
  const registry = yield* ProviderRegistry.ProviderRegistry;
  return (yield* registry.getProviders).find((provider) => provider.instanceId === instanceId);
});

const probe = Effect.fn("Departure.probe")(function* (
  environmentId: EnvironmentId,
  instanceId: ModelSelection["instanceId"],
) {
  const links = yield* PeerLinks.PeerLinks;
  const link = yield* links.get(environmentId);
  if (Option.isNone(link) || link.value.access !== "full-access") return null;
  const driver = (yield* providerOf(instanceId))?.driver ?? instanceId;
  const silent = () =>
    Effect.fail(
      new DepartureError({ detail: "The other machine is not answering right now. Try again." }),
    );
  const response = yield* call(environmentId, (url) =>
    HttpClientRequest.get(url, { urlParams: { driver, instance: instanceId } }),
  ).pipe(
    Effect.timeoutOrElse({ duration: "30 seconds", orElse: silent }),
    Effect.catchTags({ UnansweredError: silent }),
  );
  if (response.status === 204) return { reason: null };
  return response.status === 409 ? { reason: refusalOf(response) } : null;
});

const arrivedOf = Effect.fn("Departure.arrivedOf")(
  function* (environmentId: EnvironmentId, move: string, source: Order["source"]) {
    const response = yield* persistently(
      call(environmentId, (url) => HttpClientRequest.get(`${url}/${move}`, { urlParams: source })),
    );
    return (yield* decodeArrived(response.text)).arrived;
  },
  Effect.orElseSucceed((): typeof Cargo.Arrived.Type.arrived => ({})),
);

const isOccupied = (error: ThreadHandoffError) => OCCUPIED.test(error.message);

const requireUnawaited = Effect.fn("Departure.requireUnawaited")(function* ({
  id,
  lineage,
}: OrchestrationV2AppThread) {
  const { parentThreadId, relationshipToParent } = lineage;
  if (parentThreadId === null || relationshipToParent !== "subagent") return;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { subagents } = yield* threads.getThreadRecords(parentThreadId, ["subagents"], {
    subagentChildThreadIds: [id],
  });
  if (subagents.some(({ status }) => status !== "idle" && isOrchestrationV2WorkActive(status))) {
    return yield* new DepartureError({
      detail: "The thread that started this task still waits for it. Move that thread instead.",
    });
  }
});

const requireMovable = Effect.fn("Departure.requireMovable")(function* (cwd: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const step = yield* unfinishedIn(cwd);
  if (step !== null) {
    return yield* new DepartureError({
      detail: `Finish or abort the ${step} in ${cwd}, then move again.`,
    });
  }
  const topLevel = yield* gitLine(cwd, ["rev-parse", "--show-toplevel"]);
  const changed = entries(
    yield* git(topLevel, ["ls-files", "-z", "--others", "--modified", "--exclude-standard"]),
  );
  let bytes = 0;
  for (const entry of new Set(changed)) {
    const info = yield* Effect.option(fileSystem.lstat(path.join(topLevel, entry)));
    if (Option.isSome(info) && info.value.type === "File") bytes += Number(info.value.size);
  }
  if (bytes > 4 * Cargo.MAX_BYTES) return yield* new DepartureError({ detail: tooLarge(bytes) });
});

const makeOutbox = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const directory = movesDirectory(config, yield* Path.Path);
  yield* fileSystem.makeDirectory(directory, { recursive: true, mode: 0o700 });
  return yield* fileSystem.makeTempDirectoryScoped({ directory, prefix: "out-" });
});

const rehearse = Effect.fn("Departure.rehearse")(
  function* (cwd: string, pack: HandoffGit.HandoffGit["Service"]["pack"]) {
    const random = yield* SecureRandom.SecureRandom;
    const input = { cwd, handoffId: yield* random.uuidV4(), outDir: yield* makeOutbox };
    const allowance = { ...(yield* Bundling), exclude: yield* withoutNested };
    yield* pack(input).pipe(Effect.provideService(Allowance, allowance));
  },
  Effect.scoped,
  Effect.catchTags({
    HandoffTooLargeError: ({ bundleBytes }) =>
      Effect.fail(new DepartureError({ detail: tooLarge(bundleBytes) })),
    HandoffGitStepError: ({ detail }) =>
      detail === undefined ? Effect.void : Effect.fail(new DepartureError({ detail })),
  }),
  Effect.catchIf(
    (error) => error._tag !== "DepartureError",
    () => Effect.void,
  ),
);

export const layer = Layer.effect(
  ThreadHandoff.ThreadHandoff,
  Effect.gen(function* () {
    const stock = yield* ThreadHandoff.ThreadHandoff;
    const checkouts = yield* HandoffGit.HandoffGit;
    const scope = yield* Scope.Scope;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const links = yield* PeerLinks.PeerLinks;
    const logbook = yield* Logbook.Logbook;
    const projects = yield* ProjectService.ProjectService;
    const worktrees = yield* ThreadWorktreeRestore;
    const removedFrom = yield* makeFindRemovedWorktree();
    const isManaged = yield* makeIsManagedWorktreePath;
    const services = yield* Effect.context<
      | Digest.Digest
      | FileSystem.FileSystem
      | HttpClient.HttpClient
      | Logbook.Logbook
      | ManagedProjectFolders.ManagedProjectFolders
      | Path.Path
      | PeerForwarding.PeerForwarding
      | PeerLinks.PeerLinks
      | ProjectionStore.ProjectionStoreV2
      | ProjectService.ProjectService
      | ProviderRegistry.ProviderRegistry
      | RepositoryIdentityResolver.RepositoryIdentityResolver
      | SecureRandom.SecureRandom
      | ServerConfig.ServerConfig
      | ServerEnvironment.ServerEnvironment
      | ThreadManagement.ThreadManagementService
      | VcsProcess.VcsProcess
    >();
    const locks = yield* KeyedLock.make<ThreadId>();
    const starting = new Set<{ readonly threadId: ThreadId }>();
    const giveBack = (threadId: ThreadId) =>
      locks.withLock(
        threadId,
        Effect.suspend(() => {
          const isStarting = [...starting].some((one) => one.threadId === threadId);
          return Pause.giveBack(threadId, isStarting);
        }),
      );
    const threadOf = (threadId: ThreadId) =>
      threads.getThreadRecords(threadId, []).pipe(Effect.map(({ thread }) => thread));
    const refuse = (message: string) =>
      Effect.fail(new ThreadHandoffError({ reason: "refused", message }));

    const requireAllowed = Effect.fn("Departure.requireAllowed")(function* (
      thread: OrchestrationV2AppThread,
    ) {
      const project = Option.getOrUndefined(yield* projects.getById(thread.projectId));
      const cwd = thread.worktreePath ?? project?.workspaceRoot;
      if (cwd === undefined) return null;
      const { order } = yield* orderFor(thread, null, cwd, checkouts.canPack).pipe(
        Effect.catchTags({
          HandoffNotARepositoryError: ({ message }) =>
            Effect.fail(new DepartureError({ detail: message })),
        }),
      );
      if (order.kind !== "repository") return null;
      yield* requireMovable(cwd);
      return cwd;
    });

    const reasonToStay = Effect.fn("Departure.reasonToStay")(
      function* (thread: OrchestrationV2AppThread) {
        yield* requireUnawaited(thread);
        const removed = yield* removedFrom(thread);
        const isRestored = Option.isSome(removed) && (yield* isManaged(removed.value));
        if (!isRestored) yield* requireAllowed(thread);
        return null;
      },
      Effect.catchTags({ DepartureError: ({ message }) => Effect.succeed(message) }),
      Effect.timeout("3 seconds"),
      Effect.orElseSucceed(() => null),
    );

    const options: ThreadHandoff.ThreadHandoff["Service"]["options"] = Effect.fn(
      "Departure.options",
    )(function* (threadId) {
      const probed = Effect.gen(function* () {
        const thread = yield* threadOf(threadId);
        const project = Option.getOrUndefined(yield* projects.getById(thread.projectId));
        const answering = Effect.forEach(
          yield* links.names,
          ({ environmentId }) =>
            probe(environmentId, thread.modelSelection.instanceId).pipe(
              Effect.timeout("3 seconds"),
              Effect.orElseSucceed(() => null),
              Effect.map((answer) => [environmentId, answer] as const),
            ),
          { concurrency: "unbounded" },
        );
        const [reason, answers] = yield* Effect.all([reasonToStay(thread), answering], {
          concurrency: 2,
        });
        return { title: project?.title, reason, answers: new Map(answers) };
      }).pipe(
        Effect.provideContext(services),
        Effect.orElseSucceed(() => ({
          title: undefined,
          reason: null,
          answers: new Map<EnvironmentId, null>(),
        })),
      );
      const [offered, { title, reason, answers }] = yield* Effect.all(
        [stock.options(threadId), probed],
        { concurrency: 2 },
      );
      return {
        ...offered,
        options: offered.options.map((option) => {
          const { environmentId, label, projectChoices = [] } = option;
          const answer = answers.get(environmentId) ?? null;
          const isUnclear =
            projectChoices.length > 0 &&
            projectChoices.filter((choice) => choice.title === title).length !== 1;
          const refusal = answer?.reason ?? reason;
          return answer === null || (refusal === null && isUnclear)
            ? option
            : { environmentId, label, projectId: null, reason: refusal };
        }),
      };
    });

    const requireStoppable = Effect.fn("Departure.requireStoppable")(
      function* (thread: OrchestrationV2AppThread, isAsked: boolean) {
        yield* requireUnawaited(thread);
        yield* worktrees
          .restore(thread)
          .pipe(Effect.mapError(({ message }) => new DepartureError({ detail: message })));
        const cwd = yield* requireAllowed(thread);
        if (cwd === null || isAsked || !(yield* Pause.isBusy(thread.id))) return;
        yield* rehearse(cwd, checkouts.pack);
      },
      Effect.catchIf(
        (error) => error._tag !== "DepartureError",
        () => Effect.void,
      ),
      Effect.catch(({ message }) => refuse(message)),
    );

    const start: ThreadHandoff.ThreadHandoff["Service"]["start"] = Effect.fn("Departure.start")(
      function* (input) {
        const { threadId, environmentId } = input;
        const thread = Option.getOrUndefined(yield* Effect.option(threadOf(threadId)));
        if (thread === undefined) return yield* stock.start(input);
        const answer = yield* probe(environmentId, thread.modelSelection.instanceId).pipe(
          Effect.provideContext(services),
          Effect.catch(({ message }) => refuse(message)),
        );
        if (answer === null) return yield* stock.start(input);
        if (answer.reason !== null) return yield* refuse(answer.reason);
        yield* requireStoppable(thread, input.turnItemId !== undefined).pipe(
          Effect.provideContext(services),
        );
        const stop = Pause.stop(threadId).pipe(
          Effect.provideContext(services),
          Effect.mapError(
            (cause) =>
              new ThreadHandoffError({
                reason: "failed",
                message: "The thread could not be stopped.",
                cause,
              }),
          ),
        );
        const own = { threadId };
        const begin = locks.withLock(
          threadId,
          Effect.sync(() => starting.add(own)),
        );
        return yield* begin.pipe(
          Effect.andThen(stock.start({ ...input, projectId: Cargo.there(input.projectId) })),
          Effect.provideService(Moving, true),
          Effect.tapError((error) => (isOccupied(error) ? stop : Effect.void)),
          Effect.retry({
            while: isOccupied,
            times: 60,
            schedule: Schedule.spaced("1 second"),
          }),
          Effect.ensuring(Effect.sync(() => starting.delete(own))),
          Effect.tapError(() => giveBack(threadId).pipe(Effect.provideContext(services))),
          Effect.forkIn(scope),
          Effect.flatMap(Fiber.join),
        );
      },
    );

    const start_: ThreadHandoff.ThreadHandoff["Service"]["start_"] = () =>
      forkParked(
        threads.streamReactorEvents("lifecycle").pipe(
          Stream.filter(
            (event) =>
              event.type === "thread.metadata-updated" &&
              (event.payload.handoff?.state === "failed" ||
                event.payload.handoff?.state === "departed"),
          ),
          Stream.map(({ threadId }) => threadId),
          Stream.merge(
            Stream.fromIterableEffect(
              Effect.map(logbook.threads, (voyages) => Object.keys(voyages) as Array<ThreadId>),
            ),
          ),
          Stream.mapEffect(
            (threadId) => Effect.andThen(leave(threadId, arrivedOf), giveBack(threadId)),
            { concurrency: 8, unordered: true },
          ),
          Stream.runDrain,
          Effect.provideContext(services),
          Effect.ignoreCause({ log: true }),
        ),
      ).pipe(
        Effect.andThen(
          forkParked(Unconfirmed.follow(giveBack).pipe(Effect.provideContext(services))),
        ),
        Effect.andThen(stock.start_()),
      );

    return ThreadHandoff.ThreadHandoff.of({ ...stock, options, start, start_ });
  }),
);

const departing = Effect.fn("Departure.departing")(function* (handoffId: string) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { threadIds } = yield* projections.getPendingHandoffSnapshot();
  for (const threadId of threadIds) {
    const { thread, providerThreads } = yield* threads.getThreadRecords(threadId, [
      "providerThreads",
    ]);
    const { handoff } = thread;
    if (
      handoff?.state === "departing" &&
      handoff.handoffId === handoffId &&
      Cargo.isThere(handoff.projectId)
    ) {
      return { thread, providerThreads, handoff };
    }
  }
  return null;
});

const originOf = Effect.fn("Departure.originOf")(function* (root: string, cwd: string) {
  const path = yield* Path.Path;
  const identities = yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
  const identity = yield* identities.resolve(root);
  const recent = yield* git(cwd, ["rev-list", "--max-count=100", "HEAD"]);
  const pushed = yield* git(cwd, [
    "for-each-ref",
    "--count=300",
    "--sort=-committerdate",
    "--format=%(objectname)",
    "refs/remotes",
  ]);
  return {
    name: identity?.name ?? path.basename(root),
    key: identity === null ? null : repositoryGroupingKeyOf(identity),
    url: identity === null ? null : (identity.origin?.remoteUrl ?? identity.locator.remoteUrl),
    commits: [...new Set(lines(`${recent}${pushed}`))],
  };
});

const surround = Effect.fn("Departure.surround")(function* (
  thread: OrchestrationV2AppThread,
  project: Project,
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  kind: Order["kind"],
  canPack: HandoffGit.HandoffGit["Service"]["canPack"],
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const logbook = yield* Logbook.Logbook;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const within = (folder: string) =>
    Cargo.innerPath(project.workspaceRoot, folder) ?? Cargo.innerPath(input.cwd, folder);
  const { neighbours } = yield* logbook.thread(thread.id);
  const candidates = [
    ...Object.values(neighbours).flatMap(({ path: folder, ...one }) =>
      folder === null ? [] : [{ ...one, folder, isBrought: true }],
    ),
    ...(input.trackedFolders ?? []).map(({ path: folder }) => ({
      folder,
      title: path.basename(folder),
      within: within(folder),
      isBrought: false,
    })),
  ];

  const real = (folder: string) =>
    fileSystem.realPath(folder).pipe(Effect.orElseSucceed(() => folder));
  const { threads: active, archivedThreads } = yield* threads.getShellSnapshot();
  const others = [...active, ...archivedThreads].filter(({ id }) => id !== thread.id);
  const taken = [
    ...others.map(({ worktreePath }) => worktreePath),
    ...(input.extras ?? []).map(({ cwd }) => cwd),
  ];

  const repositories: Array<Order["repositories"][number]> = [];
  const stayed: Array<string> = [];
  const seen = new Set<string>();
  const owners = new Map<string, { readonly id: string; readonly title: string }>();
  let sent: ReadonlyArray<string> = [];
  if (kind === "repository") {
    for (const cwd of [input.cwd, project.workspaceRoot]) {
      seen.add(yield* real(yield* checkoutOf(cwd)));
    }
    owners.set(yield* repositoryOf(input.cwd), { id: ".", title: "" });
    sent = [yield* gitLine(input.cwd, ["rev-parse", "HEAD"])];
  }
  for (const { folder, title, within: inner, isBrought } of candidates) {
    const at = yield* real(folder);
    if (seen.has(at) || !(yield* fileSystem.exists(folder))) continue;
    seen.add(at);
    if (!(yield* fileSystem.exists(path.join(folder, ".git")))) {
      stayed.push(`${title} (not a repository)`);
      continue;
    }
    if (!(yield* canPack(folder))) {
      stayed.push(`${title} (a repository without commits)`);
      continue;
    }
    const repository = yield* repositoryOf(folder);
    const owner = owners.get(repository);
    const isClean = !isBrought && !(yield* Leftovers.hasWork(folder, owner ? sent : []));
    const branch = isClean ? yield* branchOf(folder) : null;
    if (owner === undefined) owners.set(repository, { id: folder, title });
    if (isClean && owner !== undefined) continue;
    if (isClean && kind === "repository") {
      stayed.push(`${title} (nothing unsent${branch === null ? "" : `, on ${branch}`})`);
      continue;
    }
    repositories.push({
      ...(yield* originOf(folder, folder)),
      id: folder,
      name: path.basename(folder),
      title,
      within: inner,
      worktreeOf: owner?.id ?? null,
      branch,
    });
  }

  for (const folder of taken) if (folder != null) seen.add(yield* real(folder));
  const home = yield* HostProcess.HomeDirectory;
  let spoken: string | undefined;
  for (const { id, title } of owners.values()) {
    const cwd = id === "." ? input.cwd : id;
    const trees = yield* Leftovers.worktreesOf(cwd);
    const unused: Array<string> = [];
    for (const tree of trees) {
      if (seen.has(tree) || !(yield* fileSystem.exists(tree))) continue;
      seen.add(tree);
      spoken ??= yield* Leftovers.spokenIn(thread.id);
      const isUsed = yield* Leftovers.mentions(spoken, tree, { cwd: input.cwd, home });
      const hasWork = Leftovers.hasWork(tree, id === "." ? sent : []);
      if ((isUsed || tree === trees[0]) && !(yield* hasWork)) continue;
      if (!isUsed) {
        unused.push(within(tree) ?? path.basename(tree));
        continue;
      }
      repositories.push({
        ...(yield* originOf(tree, tree)),
        id: tree,
        name: path.basename(trees[0] ?? tree),
        title: path.basename(tree),
        within: null,
        worktreeOf: id === "." || repositories.some((one) => one.id === id) ? id : null,
        branch: null,
      });
    }
    const left = [
      ...(unused.length === 0 ? [] : [`worktrees ${Leftovers.some(unused)}`]),
      ...(yield* Leftovers.unsentIn(cwd, [
        ...(id === "." ? sent : []),
        ...repositories.flatMap(({ id: one, worktreeOf, commits }) =>
          one === id || worktreeOf === id ? commits.slice(0, 1) : [],
        ),
      ])),
    ];
    stayed.push(...left.map((one) => (title === "" ? one : `${one} in ${title}`)));
  }
  return { repositories, stayed, seen };
});

export const orderFor = Effect.fn("Departure.orderFor")(function* (
  thread: OrchestrationV2AppThread,
  chosen: Order["chosen"],
  cwd: string,
  canPack: HandoffGit.HandoffGit["Service"]["canPack"],
) {
  const projects = yield* ProjectService.ProjectService;
  const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const project = Option.getOrUndefined(yield* projects.getById(thread.projectId));
  if (project === undefined) {
    return yield* new DepartureError({ detail: "The thread's project was not found." });
  }
  const base = {
    source: { environmentId: yield* environment.getEnvironmentId, threadId: thread.id },
    driver:
      (yield* providerOf(thread.modelSelection.instanceId))?.driver ??
      ProviderDriverKind.make(thread.modelSelection.instanceId),
    instanceId: thread.modelSelection.instanceId,
    title: project.title,
    chosen,
  };
  const nowhere = { key: null, url: null, commits: [], subdirectory: null, repositories: [] };
  if (yield* folders.isScratchProject(thread.projectId)) {
    const folder = thread.worktreePath;
    if (
      folder !== null &&
      (path.dirname(path.resolve(folder)) !== path.resolve(project.workspaceRoot) ||
        (yield* fileSystem.lstat(folder)).type !== "Directory")
    ) {
      return yield* new DepartureError({
        detail: "This thread needs its own No project folder to move.",
      });
    }
    const name = path.basename(folder ?? project.workspaceRoot);
    const order: Order = { ...base, ...nowhere, kind: "scratch", name };
    return { order, project };
  }

  const inRepository = yield* canPack(project.workspaceRoot);
  if (!(yield* canPack(cwd))) {
    if (inRepository) return yield* new HandoffGit.HandoffNotARepositoryError({ cwd });
    const home = yield* fileSystem.realPath(yield* HostProcess.HomeDirectory);
    const root = yield* fileSystem.realPath(cwd);
    if (root === home || Cargo.innerPath(root, home) !== null) {
      return yield* new DepartureError({
        detail: "The home folder does not move. Open a project folder inside it.",
      });
    }
    const name = path.basename(project.workspaceRoot);
    const order: Order = { ...base, ...nowhere, kind: "folder", name };
    return { order, project };
  }
  const home = inRepository ? project.workspaceRoot : cwd;
  const root = yield* gitLine(home, ["rev-parse", "--show-toplevel"]);
  const order: Order = {
    ...base,
    ...(yield* originOf(root, cwd)),
    kind: "repository",
    subdirectory: Cargo.innerPath(root, yield* fileSystem.realPath(home)),
    repositories: [],
  };
  return { order, project };
});

const looseIn = Effect.fn("Departure.looseIn")(function* (root: string) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { threads: active, archivedThreads } = yield* threads.getShellSnapshot();
  const owned = new Set([...active, ...archivedThreads].map(({ worktreePath }) => worktreePath));
  const names = yield* fileSystem.readDirectory(root);
  return names.filter((name) => !owned.has(path.join(root, name)));
});

export const describe = Effect.fn("Departure.describe")(function* (
  thread: OrchestrationV2AppThread,
  { order, project }: Effect.Success<ReturnType<typeof orderFor>>,
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  canPack: HandoffGit.HandoffGit["Service"]["canPack"],
) {
  if (order.kind === "scratch") {
    const isShared = thread.worktreePath === null;
    const stayed = isShared ? yield* looseIn(input.cwd) : [];
    return { order, stayed, seen: new Set<string>(), isShared };
  }
  if (order.kind === "repository") yield* requireMovable(input.cwd);
  const { repositories, ...around } = yield* surround(thread, project, input, order.kind, canPack);
  return { order: { ...order, repositories }, ...around, isShared: false };
});

const prepare = Effect.fn("Departure.prepare")(function* (
  environmentId: EnvironmentId,
  move: string,
  order: Order,
) {
  const body = yield* encodeOrder(order);
  const ask = Effect.gen(function* () {
    const response = yield* persistently(
      call(environmentId, (url) =>
        HttpClientRequest.post(`${url}/${move}/prepare`).pipe(
          HttpClientRequest.bodyText(body, "application/json"),
        ),
      ),
    );
    if (response.status !== 200) {
      return yield* new DepartureError({ detail: refusalOf(response) });
    }
    return yield* decodeAnswer(response.text);
  });
  return yield* Effect.repeat(ask, { while: ({ state }) => state === "working" }).pipe(
    Effect.timeoutOrElse({
      duration: "30 minutes",
      orElse: () =>
        Effect.fail(
          new DepartureError({
            detail: "The other machine took too long to get ready for the thread.",
          }),
        ),
    }),
  );
});

const send = Effect.fn("Departure.send")(function* (
  environmentId: EnvironmentId,
  move: string,
  archive: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const total = Number((yield* fileSystem.stat(archive)).size);
  if (total > Cargo.MAX_BYTES) {
    return yield* new DepartureError({ detail: tooLarge(total) });
  }
  let left = Math.ceil(total / Cargo.PART_BYTES) * 2 + 8;
  for (let offset = 0; offset < total;) {
    if (left-- === 0) return yield* new UnansweredError({});
    const chunks = yield* fileSystem
      .stream(archive, { offset, bytesToRead: Cargo.PART_BYTES })
      .pipe(Stream.runCollect);
    const part = yield* Cargo.compress(Buffer.concat(chunks));
    const response = yield* call(environmentId, (url) =>
      HttpClientRequest.put(`${url}/${move}`, { urlParams: { offset, total } }).pipe(
        HttpClientRequest.bodyUint8Array(part, "application/zstd"),
      ),
    ).pipe(persistently);
    const answered = decodeReceived(response.text);
    if (Option.isNone(answered)) {
      return yield* new DepartureError({ detail: refusalOf(response) });
    }
    offset = answered.value.received;
  }
  const sha256 = yield* Cargo.digest(archive);
  const sealed = yield* call(environmentId, (url) =>
    HttpClientRequest.post(`${url}/${move}/seal`).pipe(
      HttpClientRequest.bodyText(JSON.stringify({ sha256 }), "application/json"),
    ),
  ).pipe(persistently);
  if (sealed.status !== 204) return yield* new DepartureError({ detail: refusalOf(sealed) });
});

export const envFiles = Effect.fn("Departure.envFiles")(function* (
  cwd: string,
  repository: ReadonlyArray<string> = [],
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  return yield* Effect.filter(
    (yield* Leftovers.ignoredIn(cwd, repository)).filter((entry) =>
      Cargo.ENV_FILE.test(entry.split("/").at(-1) ?? ""),
    ),
    (entry) =>
      fileSystem.stat(path.join(cwd, entry)).pipe(
        Effect.map((info) => info.type === "File" && info.size <= ENV_FILE_BYTES),
        Effect.orElseSucceed(() => false),
      ),
  );
});

export const folderFiles = Effect.fn("Departure.folderFiles")(function* (
  root: string,
  empty: string,
  kind: Order["kind"],
  canPack: HandoffGit.HandoffGit["Service"]["canPack"],
  seen: ReadonlySet<string> = new Set(),
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* git(path.dirname(empty), ["init", "--quiet", "--bare", empty]);
  const files = new Set<string>();
  const stayed: Array<string> = [];
  const pending = [""];
  for (const prefix of pending) {
    const cwd = path.join(root, prefix);
    const repository = [`--git-dir=${empty}`, `--work-tree=${cwd}`];
    const { stdout, stderr } = yield* gitOutput(cwd, [
      ...repository,
      "ls-files",
      "-z",
      "--others",
      "--exclude-standard",
      ...[...Leftovers.REBUILT, ...KEYS].flatMap((name) => ["-x", name]),
    ]);
    const closed = [...stderr.matchAll(/could not open directory '(.+?)'/g)].map(
      ([, folder = ""]) => folder,
    );
    const keys = entries(
      yield* git(cwd, [
        ...repository,
        "ls-files",
        "-z",
        "--others",
        "--ignored",
        "--directory",
        ...KEYS.flatMap((name) => ["-x", name]),
      ]),
    );
    const history = path.join(cwd, ".git");
    const hasHistory = kind === "scratch" && (yield* fileSystem.exists(history));
    const tracked = hasHistory
      ? entries(yield* git(cwd, ["ls-files", "-z"]).pipe(Effect.orElseSucceed(() => "")))
      : [];
    const rules = tracked.length === 0 ? repository : [];
    const env = yield* envFiles(cwd, rules);
    const ignored = Leftovers.withoutRebuilt(yield* Leftovers.ignoredIn(cwd, rules), env);
    stayed.push(...[...closed, ...keys, ...ignored].map((entry) => `${prefix}${entry}`));

    const listed = entries(stdout);
    const caches = listed.flatMap((entry) =>
      /(?:^|\/)CACHEDIR\.TAG$/.test(entry) ? [entry.slice(0, -"CACHEDIR.TAG".length)] : [],
    );
    for (const entry of [...listed, ...env]) {
      if (caches.some((cache) => cache !== "" && entry.startsWith(cache))) continue;
      if (prefix === "" && entry.startsWith(Cargo.ASIDE)) continue;
      const nested = path.join(cwd, entry.replace(/\/$/, ""));
      if (!entry.endsWith("/")) files.add(`${prefix}${entry}`);
      else if (kind === "scratch" || !(yield* canPack(nested))) pending.push(`${prefix}${entry}`);
      else if (!seen.has(yield* fileSystem.realPath(nested))) stayed.push(`${prefix}${entry}`);
    }
    if (!hasHistory) continue;
    if ((yield* fileSystem.lstat(history)).type === "Directory") {
      const inside = yield* Cargo.walk(history);
      for (const entry of [".git", ...inside.map((one) => `.git/${one}`)]) {
        files.add(`${prefix}${entry}`);
      }
    } else {
      const link = /^gitdir: (.+)$/m.exec(yield* fileSystem.readFileString(history))?.[1] ?? "";
      if (path.isAbsolute(link) || Cargo.innerPath(root, path.join(cwd, link)) === null) {
        stayed.push(`${prefix}.git (the repository it belongs to is outside the folder)`);
        continue;
      }
      files.add(`${prefix}.git`);
    }
    for (const entry of tracked) {
      const info = yield* Effect.option(fileSystem.lstat(path.join(cwd, entry)));
      if (Option.isSome(info) && info.value.type !== "Directory") files.add(`${prefix}${entry}`);
    }
  }
  return { files: [...files], stayed: stayed.filter((entry) => !files.has(entry)) };
});

export const load = Effect.fn("Departure.load")(function* (
  stock: HandoffGit.HandoffGit["Service"],
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  { isShared, order, seen, stayed: around }: Effect.Success<ReturnType<typeof describe>>,
  answer: Extract<Answer, { readonly state: "ready" }> | null,
  allowance: Context.Service.Shape<typeof Allowance>,
  staging: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const logbook = yield* Logbook.Logbook;
  const archive = path.join(staging, "cargo.tar");
  const folders = yield* logbook.folders;
  const stayed = [...around];
  const checkout = Effect.fn("Departure.checkout")(function* (
    index: number,
    id: string,
    cwd: string,
    extras: NonNullable<typeof input.extras>,
  ) {
    const known = answer === null ? undefined : (answer.commits[id] ?? []);
    const isShallow = yield* gitLine(cwd, ["rev-parse", "--is-shallow-repository"]);
    if (known?.length === 0 && isShallow === "true") {
      return yield* new HandoffGit.HandoffGitStepError({
        step: "bundle",
        detail: `The history of ${cwd} is cut off. Run git fetch --unshallow there, then move again.`,
      });
    }
    return yield* stock
      .pack({
        cwd,
        handoffId: index === 0 ? input.handoffId : `${input.handoffId}-${index}`,
        outDir: staging,
        trackedFolders: [],
        extras,
      })
      .pipe(
        Effect.provideService(Allowance, {
          ...allowance,
          ...(known === undefined ? {} : { known }),
        }),
        Effect.catchTags({
          HandoffTooLargeError: ({ bundleBytes }) =>
            Effect.fail(
              new HandoffGit.HandoffGitStepError({ step: "bundle", detail: tooLarge(bundleBytes) }),
            ),
        }),
      );
  });
  const store = Effect.fn("Departure.store")(function* (
    index: number,
    cwd: string,
    title: string,
    packed: HandoffGit.HandoffPackage,
  ) {
    const topLevel = yield* gitLine(cwd, ["rev-parse", "--show-toplevel"]);
    const env = yield* envFiles(topLevel);
    const ignored = Leftovers.withoutRebuilt(yield* Leftovers.ignoredIn(topLevel), env);
    const nested = (yield* nestedRepositories(topLevel)).filter(
      (entry) => !seen.has(path.join(topLevel, entry)),
    );
    const left = [
      ...nested.map((entry) => (title === "" ? entry : `${title}/${entry}`)),
      ...(ignored.length === 0
        ? []
        : [`ignored files${title === "" ? "" : ` of ${title}`}: ${Leftovers.some(ignored)}`]),
    ];
    stayed.push(...left, ...(yield* Cargo.pack(archive, `env/${index}`, topLevel, env)));
    yield* Cargo.pack(archive, "bundle", staging, [path.basename(packed.bundlePath)]);
    yield* fileSystem.remove(packed.bundlePath);
    const folder = yield* checkoutOf(cwd);
    return {
      path: folder,
      branch: packed.branch ?? folders[folder]?.branch ?? null,
      attached: packed.branch !== null,
      tip: packed.tip,
      snapshot: packed.snapshot,
      counterparts: folders[folder]?.counterparts ?? {},
    };
  });

  let packed: Manifest["packed"];
  let main: Manifest["checkout"];
  if (order.kind === "repository") {
    const one = yield* checkout(0, ".", input.cwd, input.extras ?? []);
    main = yield* store(0, input.cwd, "", one);
    const { tip, snapshot, lfs, extras } = one;
    packed = { branch: main.branch, tip, snapshot, lfs, extras };
  } else {
    const empty = path.join(staging, "empty.git");
    const found = isShared
      ? { files: [], stayed: [] }
      : yield* folderFiles(input.cwd, empty, order.kind, stock.canPack, seen);
    const room = order.kind === "scratch" ? Cargo.MAX_BYTES : LOOSE_FILES_BYTES;
    stayed.push(
      ...found.stayed,
      ...(yield* Cargo.pack(
        archive,
        "folder",
        input.cwd,
        found.files,
        Math.min(room, allowance.maxBytes ?? room),
      )),
    );
    const extras = (input.extras ?? []).map((extra) => ({
      ...extra,
      commit: null,
      uncommitted: false,
      left: "Only the thread's own folder moved.",
    }));
    const nothing = { branch: null, tip: NO_COMMIT, snapshot: NO_COMMIT };
    packed = { ...nothing, lfs: false, extras };
    const { counterparts = {} } = folders[input.cwd] ?? {};
    main = { ...nothing, path: input.cwd, attached: false, counterparts };
  }

  const siblings: Array<Manifest["siblings"][number]> = [];
  for (const { id, title, within, branch } of order.repositories) {
    const reason = answer === null ? "a repository of its own" : answer.missing[id];
    if (reason !== undefined) {
      stayed.push(`${title} (${reason})`);
      continue;
    }
    if (branch !== null && (answer?.commits[id] ?? []).length > 0) continue;
    const index = siblings.length + 1;
    const one = yield* Effect.result(checkout(index, id, id, []));
    if (Result.isFailure(one)) {
      stayed.push(`${title} (${one.failure.message})`);
      continue;
    }
    const { size } = yield* fileSystem.stat(archive);
    if (Number(size) + one.success.bundleBytes > Cargo.MAX_BYTES) {
      stayed.push(`${title} (too large beside the rest)`);
      yield* fileSystem.remove(one.success.bundlePath);
      continue;
    }
    const sibling = yield* store(index, id, title, one.success);
    siblings.push({ ...sibling, title, within, lfs: one.success.lfs });
  }
  return { archive, main, packed, siblings, stayed };
});

export const leftBehind = Effect.fn("Departure.leftBehind")(
  function* (threadId: ThreadId) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const scheduled = yield* ScheduledTaskService.ScheduledTaskService;
    const { threads: shells } = yield* threads.getShellSnapshot();
    const chats = shells.filter(
      ({ lineage }) => lineage.sideChat === true && lineage.parentThreadId === threadId,
    );
    const { tasks } = yield* scheduled.list();
    const timers = tasks.filter((task) => task.threadId === threadId);
    return [
      ...(chats.length === 0 ? [] : [`${chats.length} side chat${chats.length === 1 ? "" : "s"}`]),
      ...timers.map(({ title }) => `the scheduled task "${title}"`),
    ];
  },
  Effect.orElseSucceed((): ReadonlyArray<string> => []),
);

export const subagentsOf = Effect.fn("Departure.subagentsOf")(
  function* (
    threadId: ThreadId,
    extras: Manifest["packed"]["extras"],
    isListed: (subagent: OrchestrationV2Subagent) => boolean = () => true,
  ) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const { subagents } = yield* threads.getThreadRecords(threadId, ["subagents"]);
    const told = yield* Effect.forEach(subagents.filter(isListed).slice(-100), (subagent) =>
      Effect.gen(function* () {
        const { childThreadId, prompt, status, title } = subagent;
        const child = childThreadId === null ? null : yield* threads.getThreadShell(childThreadId);
        const work = extras.find(
          ({ commit, cwd }) => commit !== null && cwd !== undefined && cwd === child?.worktreePath,
        );
        if (status === "completed" && work === undefined) return [];
        const where = work === undefined ? "" : `, its work is on the branch ${work.branch}`;
        return [`${title ?? prompt.trim().slice(0, 120)} (${status}${where})`];
      }),
    );
    return told.flat().slice(-20);
  },
  Effect.orElseSucceed((): ReadonlyArray<string> => []),
);

export const packMessages = Effect.fn("Departure.packMessages")(function* (
  archive: string,
  messages: ReadonlyArray<{
    readonly message: OrchestrationV2ConversationMessage;
    readonly kind: Manifest["waiting"][number]["kind"];
  }>,
) {
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  return yield* Effect.forEach(messages, ({ message, kind }) =>
    Effect.gen(function* () {
      const files = message.attachments.flatMap((attachment) => {
        const stored = attachmentRelativePath(attachment);
        return stored === null ? [] : [{ name: attachment.name, stored }];
      });
      const paths = files.map(({ stored }) => stored);
      yield* Cargo.pack(archive, "attachments", attachmentsDir, paths);
      return { kind, text: message.text, files };
    }),
  );
});

const waitingFor = Effect.fn("Departure.waitingFor")(function* (
  threadId: ThreadId,
  archive: string,
  sessionFiles: ReadonlyArray<string>,
) {
  const unread =
    sessionFiles.length === 0
      ? []
      : yield* Effect.filter(yield* Pause.interruptedMessages(threadId), (message) =>
          Effect.map(Transcript.holds(sessionFiles, message), (isHeld) => !isHeld),
        );
  const held = yield* Pause.heldMessages(threadId);
  const messages = [
    ...unread.map((message) => ({ message, kind: "unread" as const })),
    ...held.map((message) => ({
      message,
      kind: Pause.isNotice(message) ? ("notice" as const) : ("queued" as const),
    })),
  ];
  return yield* packMessages(archive, messages);
});

export const pullRequestsOf = (thread: OrchestrationV2AppThread): Manifest["pullRequests"] =>
  (thread.pullRequests ?? []).flatMap(({ host, repository, number, url, source, watch }) =>
    source === "stack" || source === "stack-dismissed"
      ? []
      : [
          {
            host,
            repository,
            number,
            url,
            source,
            watch:
              watch === undefined
                ? null
                : {
                    until: watch.until ?? "checks",
                    ...(watch.checksPending === undefined
                      ? {}
                      : { checksPending: watch.checksPending }),
                  },
          },
        ],
  );

const attachedTo = Effect.fn("Departure.attachedTo")(function* (
  threadId: ThreadId,
  archive: string,
) {
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
    messageRoles: ["user"],
    recentMessageLimit: 2_000,
  });
  const attached = messages.flatMap(({ attachments, context, createdAt }) =>
    attachments.length === 0
      ? []
      : [{ createdAt, attachments, ...(context === undefined ? {} : { context }) }],
  );
  const newestFirst = attached
    .toReversed()
    .flatMap(({ attachments }) => attachments.flatMap((one) => attachmentRelativePath(one) ?? []));
  const packed = yield* Effect.option(fileSystem.stat(archive));
  const taken = Option.isSome(packed) ? Number(packed.value.size) : 0;
  const room = Math.min(100 * 1024 ** 2, (Cargo.MAX_BYTES - taken) / 2);
  const left = yield* Cargo.pack(archive, "attachments", attachmentsDir, newestFirst, room);
  const files = left.length === 1 ? "1 file" : `${left.length} files`;
  return { attached, stayed: left.length === 0 ? [] : [`${files} attached to older messages`] };
});

const carry = Effect.fn("Departure.carry")(function* (
  stock: HandoffGit.HandoffGit["Service"],
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  moving: NonNullable<Effect.Success<ReturnType<typeof departing>>>,
  allowance: Context.Service.Shape<typeof Allowance>,
) {
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const logbook = yield* Logbook.Logbook;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { handoff, providerThreads } = moving;
  const isSent = handoff.confirmingImport === true;
  const thread = yield* Pause.withWatches(moving.thread);
  const chosen = Cargo.chosenProject(handoff.projectId);
  const ordered = yield* orderFor(thread, chosen, input.cwd, stock.canPack);
  if (!isSent) {
    if (ordered.order.kind === "repository" && (yield* Pause.isBusy(thread.id))) {
      yield* rehearse(input.cwd, stock.pack);
    }
    yield* Pause.goQuiet(thread.id);
  }
  const described = yield* describe(thread, ordered, input, stock.canPack);
  const answer = yield* prepare(handoff.environmentId, input.handoffId, described.order);
  const bundlePath = path.join(input.outDir, "placeholder.bundle");
  yield* fileSystem.writeFile(bundlePath, new Uint8Array(1024));
  const placeholder = { bundlePath, bundleBytes: 1024, baseRemoteUrl: null };
  if (answer.state === "sealed") return { ...answer.packed, ...placeholder };
  if (answer.state === "failed") return yield* new DepartureError({ detail: answer.message });
  if (answer.state !== "ready" || isSent) {
    return yield* new DepartureError({
      detail: "The files sent with this move are no longer on the other machine.",
    });
  }

  const staging = yield* makeOutbox;
  const { archive, main, packed, siblings, stayed } = yield* load(
    stock,
    input,
    described,
    answer,
    allowance,
    staging,
  );

  const active = providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
  const nativeId = active?.nativeThreadRef?.nativeId ?? null;
  let session: Manifest["session"] = null;
  let sessionFiles: ReadonlyArray<string> = [];
  if (active?.providerInstanceId === thread.modelSelection.instanceId && nativeId !== null) {
    const provider = yield* providerOf(active.providerInstanceId);
    const found = yield* Transcript.collect(provider?.continuation?.groupKey, nativeId).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (found !== null) {
      yield* Cargo.pack(archive, "session", found.cwd, found.paths);
      const headId = active.nativeConversationHeadRef?.nativeId ?? null;
      session = { nativeId, headId, metadata: active.nativeMetadata ?? null };
      sessionFiles = found.paths.flatMap((entry) =>
        entry.endsWith(".jsonl") && !entry.startsWith(`${nativeId}/`)
          ? [path.join(found.cwd, entry)]
          : [],
      );
    }
  }

  const { attached, stayed: older } = yield* attachedTo(thread.id, archive);
  const { label, platform } = yield* environment.getDescriptor;
  const manifest = yield* encodeManifest({
    attached,
    packed,
    checkout: main,
    siblings,
    session,
    title: thread.title,
    from: {
      label,
      platform: platform.os,
      cwd: input.cwd,
      agent: { driver: described.order.driver, model: thread.modelSelection.model },
    },
    stayed: [...stayed, ...older, ...(yield* leftBehind(thread.id))],
    stopped: (yield* logbook.thread(thread.id)).stopped,
    subagents: yield* subagentsOf(thread.id, packed.extras),
    waiting: yield* waitingFor(thread.id, archive, sessionFiles),
    pullRequests: pullRequestsOf(thread),
  });
  yield* fileSystem.writeFileString(path.join(staging, "manifest.json"), manifest);
  yield* Cargo.pack(archive, "bundle", staging, ["manifest.json"]);
  yield* send(handoff.environmentId, input.handoffId, archive);
  const sent = yield* Effect.forEach(siblings, ({ path: folder, snapshot, tip }) =>
    Effect.map(
      gitLine(folder, ["rev-parse", `${snapshot}^{tree}`]),
      (tree) => [folder, { tip, tree }] as const,
    ),
  );
  yield* logbook.noteThread(thread.id, (entry) => ({ ...entry, sent: Object.fromEntries(sent) }));
  return { ...packed, ...placeholder };
}, Effect.scoped);

export const packing = Effect.gen(function* () {
  const stock = yield* HandoffGit.HandoffGit;
  const services = yield* Effect.context<
    | FileSystem.FileSystem
    | HttpClient.HttpClient
    | Logbook.Logbook
    | ManagedProjectFolders.ManagedProjectFolders
    | Path.Path
    | PeerLinks.PeerLinks
    | ProjectionStore.ProjectionStoreV2
    | ProjectService.ProjectService
    | ProviderRegistry.ProviderRegistry
    | ProviderSessionManager.ProviderSessionManagerV2
    | RepositoryIdentityResolver.RepositoryIdentityResolver
    | ScheduledTaskService.ScheduledTaskService
    | SecureRandom.SecureRandom
    | ServerConfig.ServerConfig
    | ServerEnvironment.ServerEnvironment
    | ThreadManagement.ThreadManagementService
    | VcsProcess.VcsProcess
  >();
  const exclude = yield* withoutNested;
  const bundling = yield* Bundling;

  const canPack: HandoffGit.HandoffGit["Service"]["canPack"] = (cwd) =>
    Effect.flatMap(Moving, (moving) => (moving ? Effect.succeed(true) : stock.canPack(cwd)));

  const pack: HandoffGit.HandoffGit["Service"]["pack"] = Effect.fn("Departure.pack")(
    function* (input) {
      const moving = yield* departing(input.handoffId);
      if (moving === null) return yield* stock.pack(input);
      return yield* carry(stock, input, moving, {
        ...bundling,
        exclude,
        timeoutMs: 30 * 60 * 1000,
      });
    },
    Effect.provideContext(services),
    Effect.mapError((error) =>
      isHandoffGitError(error)
        ? error
        : new HandoffGit.HandoffGitStepError({
            step: "cargo",
            detail:
              error._tag === "DepartureError" ||
              error._tag === "UnansweredError" ||
              error._tag === "CargoArchiveError"
                ? error.message
                : "The thread's files could not be sent.",
            cause: error,
          }),
    ),
  );

  return { canPack, pack };
});
