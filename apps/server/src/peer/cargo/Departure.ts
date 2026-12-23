import {
  CommandId,
  type EnvironmentId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ThreadHandoff,
  ProviderDriverKind,
  repositoryGroupingKeyOf,
  ThreadHandoffError,
  type ThreadId,
} from "@t3tools/contracts";
import { withoutRemoteUrlCredentials } from "@t3tools/shared/cloneUrl";
import * as Context from "effect/Context";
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

import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import { queuedRunsInDeliveryOrder } from "../../orchestration-v2/QueuedRunOrder.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../../project/RepositoryIdentityResolver.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import * as PeerLinks from "../PeerLinks.ts";
import { Allowance } from "./Allowance.ts";
import * as Cargo from "./Cargo.ts";
import { git } from "./git.ts";
import { nestedRepositories } from "./nestedRepositories.ts";
import { movesDirectory } from "./Staging.ts";
import * as Transcript from "./Transcript.ts";

type Order = typeof Cargo.Order.Type;
type Answer = typeof Cargo.Answer.Type;
type Manifest = typeof Cargo.Manifest.Type;

const tooLarge = (bytes: number) =>
  `The thread's files take ${(bytes / 1024 ** 3).toFixed(1)} GiB, over the ${Cargo.MAX_BYTES / 1024 ** 3} GiB a move carries. Push the branch or delete what is not needed, then move again.`;

const NO_COMMIT = "0".repeat(40);
const LOOSE_FILES_BYTES = 50 * 1024 * 1024;
const ENV_FILE_BYTES = 1024 * 1024;
const REBUILT = ["node_modules", ".venv", "venv", "__pycache__"];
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
const decodeReceived = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ received: Schema.Number })),
);
const decodeRefusal = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.String })),
);

const Moving = Context.Reference<ReadonlyArray<OrchestrationV2ConversationMessage> | null>(
  "t3/peer/cargo/Departure/Moving",
  { defaultValue: () => null },
);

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

const refusalOf = ({ status, text }: { readonly status: number; readonly text: string }) =>
  Option.match(decodeRefusal(text), {
    onNone: () => `The other machine answered HTTP ${status}.`,
    onSome: ({ error }) => error,
  });

const providerOf = Effect.fnUntraced(function* (instanceId: ModelSelection["instanceId"]) {
  const registry = yield* ProviderRegistry.ProviderRegistry;
  return (yield* registry.getProviders).find((provider) => provider.instanceId === instanceId);
});

const probe = Effect.fn("Departure.probe")(
  function* (environmentId: EnvironmentId, instanceId: ModelSelection["instanceId"]) {
    const links = yield* PeerLinks.PeerLinks;
    const link = yield* links.get(environmentId);
    if (Option.isNone(link) || link.value.access !== "full-access") return null;
    const driver = (yield* providerOf(instanceId))?.driver ?? instanceId;
    const response = yield* call(environmentId, (url) =>
      HttpClientRequest.get(url, { urlParams: { driver, instance: instanceId } }),
    );
    if (response.status === 204) return { reason: null };
    return response.status === 409 ? { reason: refusalOf(response) } : null;
  },
  Effect.timeout("30 seconds"),
  Effect.orElseSucceed(() => null),
);

const stop = Effect.fn("Departure.stop")(
  function* (threadId: ThreadId) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const random = yield* SecureRandom.SecureRandom;
    const id = yield* random.uuidV4();
    const commandId = (step: string) => CommandId.make(`command:peer-cargo:${id}:${step}`);
    yield* threads.dispatch({ type: "thread.stop", commandId: commandId("stop"), threadId });
    const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], {
      runStatuses: ["queued"],
    });
    if (runs.length === 0) return [];
    const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
      messageIds: runs.map((run) => run.userMessageId),
    });
    yield* Effect.forEach(
      runs,
      (run) =>
        threads.dispatch({
          type: "queued-run.cancel",
          commandId: commandId(run.id),
          threadId,
          runId: run.id,
        }),
      { discard: true },
    );
    return queuedRunsInDeliveryOrder({ runs, messages }).flatMap(({ userMessageId }) =>
      messages.filter(
        (message) =>
          message.id === userMessageId &&
          message.notification === undefined &&
          message.delegatedCompletion === undefined,
      ),
    );
  },
  Effect.mapError(
    (cause) =>
      new ThreadHandoffError({
        reason: "failed",
        message: "The thread could not be stopped.",
        cause,
      }),
  ),
);

const sendAgain = Effect.fn("Departure.sendAgain")(
  function* (threadId: ThreadId, messages: ReadonlyArray<OrchestrationV2ConversationMessage>) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const random = yield* SecureRandom.SecureRandom;
    const { thread } = yield* threads.getThreadRecords(threadId, []);
    if (thread.handoff?.state === "departing") return;
    for (const { createdBy, creationSource, text, attachments, context } of messages) {
      const id = yield* random.uuidV4();
      yield* threads.dispatch({
        type: "message.dispatch",
        createdBy,
        creationSource,
        commandId: CommandId.make(`command:peer-cargo:${id}:send-again`),
        threadId,
        messageId: MessageId.make(`message:peer-cargo:${id}`),
        text,
        attachments,
        ...(context === undefined ? {} : { context }),
        dispatchMode: { type: "queue_after_active" },
      });
    }
  },
  Effect.ignoreCause({ log: true }),
);

const isOccupied = (error: ThreadHandoffError) => OCCUPIED.test(error.message);

export const layer = Layer.effect(
  ThreadHandoff.ThreadHandoff,
  Effect.gen(function* () {
    const stock = yield* ThreadHandoff.ThreadHandoff;
    const scope = yield* Scope.Scope;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const links = yield* PeerLinks.PeerLinks;
    const projects = yield* ProjectService.ProjectService;
    const services = yield* Effect.context<
      | HttpClient.HttpClient
      | PeerLinks.PeerLinks
      | ProviderRegistry.ProviderRegistry
      | SecureRandom.SecureRandom
      | ThreadManagement.ThreadManagementService
    >();
    const threadOf = (threadId: ThreadId) =>
      threads.getThreadRecords(threadId, []).pipe(Effect.map(({ thread }) => thread));

    const options: ThreadHandoff.ThreadHandoff["Service"]["options"] = Effect.fn(
      "Departure.options",
    )(function* (threadId) {
      const probed = Effect.gen(function* () {
        const { projectId, modelSelection } = yield* threadOf(threadId);
        const project = Option.getOrUndefined(yield* projects.getById(projectId));
        const answers = yield* Effect.forEach(
          yield* links.names,
          ({ environmentId }) =>
            probe(environmentId, modelSelection.instanceId).pipe(
              Effect.timeoutOption("3 seconds"),
              Effect.map((answer) => [environmentId, Option.getOrNull(answer)] as const),
            ),
          { concurrency: "unbounded" },
        );
        return { title: project?.title, answers: new Map(answers) };
      }).pipe(
        Effect.provideContext(services),
        Effect.orElseSucceed(() => ({
          title: undefined,
          answers: new Map<EnvironmentId, null>(),
        })),
      );
      const [offered, { title, answers }] = yield* Effect.all([stock.options(threadId), probed], {
        concurrency: 2,
      });
      return {
        ...offered,
        options: offered.options.map((option) => {
          const { environmentId, label, projectChoices = [] } = option;
          const answer = answers.get(environmentId) ?? null;
          const isUnclear =
            projectChoices.length > 0 &&
            projectChoices.filter((choice) => choice.title === title).length !== 1;
          return answer === null || (answer.reason === null && isUnclear)
            ? option
            : { environmentId, label, projectId: null, reason: answer.reason };
        }),
      };
    });

    const start: ThreadHandoff.ThreadHandoff["Service"]["start"] = Effect.fn("Departure.start")(
      function* (input) {
        const answer = yield* threadOf(input.threadId).pipe(
          Effect.flatMap(({ modelSelection }) =>
            probe(input.environmentId, modelSelection.instanceId),
          ),
          Effect.provideContext(services),
          Effect.orElseSucceed(() => null),
        );
        if (answer === null) return yield* stock.start(input);
        if (answer.reason !== null) {
          return yield* new ThreadHandoffError({ reason: "refused", message: answer.reason });
        }
        const queued: Array<OrchestrationV2ConversationMessage> = [];
        const depart = Effect.suspend(() =>
          stock.start({ ...input, projectId: Cargo.there(input.projectId) }),
        ).pipe(Effect.provideService(Moving, queued));
        return yield* depart.pipe(
          Effect.tapError((error) =>
            isOccupied(error)
              ? stop(input.threadId).pipe(
                  Effect.provideContext(services),
                  Effect.tap((messages) => Effect.sync(() => queued.push(...messages))),
                )
              : Effect.void,
          ),
          Effect.retry({
            while: isOccupied,
            times: 60,
            schedule: Schedule.spaced("1 second"),
          }),
          Effect.tapError(() =>
            sendAgain(input.threadId, queued).pipe(Effect.provideContext(services)),
          ),
          Effect.forkIn(scope),
          Effect.flatMap(Fiber.join),
        );
      },
    );

    return ThreadHandoff.ThreadHandoff.of({ ...stock, options, start });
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

const topLevelOf = (cwd: string) =>
  git(cwd, ["rev-parse", "--show-toplevel"]).pipe(
    Effect.map((output) => output.replace(/\r?\n$/, "")),
  );

const originOf = Effect.fnUntraced(function* (root: string, cwd: string) {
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
    url:
      identity === null
        ? null
        : withoutRemoteUrlCredentials(identity.origin?.remoteUrl ?? identity.locator.remoteUrl),
    commits: [...new Set(`${recent}${pushed}`.split("\n").filter(Boolean))],
  };
});

const hasWork = Effect.fn("Departure.hasWork")(
  function* (cwd: string) {
    const changed = yield* git(cwd, [
      "-c",
      "status.showStash=false",
      "status",
      "--porcelain",
      "-z",
      "--ignore-submodules=none",
      "--untracked-files=normal",
    ]);
    return (
      changed !== "" ||
      (yield* git(cwd, ["rev-list", "-n", "1", "HEAD", "--not", "--remotes"])) !== ""
    );
  },
  Effect.orElseSucceed(() => true),
);

const describe = Effect.fn("Departure.describe")(function* (
  thread: OrchestrationV2AppThread,
  handoff: Extract<OrchestrationV2ThreadHandoff, { readonly state: "departing" }>,
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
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
    chosen: Cargo.chosenProject(handoff.projectId),
  };
  const nowhere = { key: null, url: null, commits: [], subdirectory: null, repositories: [] };
  if (yield* folders.isScratchProject(thread.projectId)) {
    const folder = thread.worktreePath;
    if (
      folder === null ||
      path.dirname(path.resolve(folder)) !== path.resolve(project.workspaceRoot) ||
      (yield* fileSystem.lstat(folder)).type !== "Directory"
    ) {
      return yield* new DepartureError({
        detail: "This thread needs its own No project folder to move.",
      });
    }
    const order: Order = { ...base, ...nowhere, kind: "scratch", name: path.basename(folder) };
    return order;
  }

  const kind = (yield* canPack(input.cwd)) ? "repository" : "folder";
  const inRepository = yield* canPack(project.workspaceRoot);
  if (kind === "folder" && inRepository) {
    return yield* new HandoffGit.HandoffNotARepositoryError({ cwd: input.cwd });
  }
  const commonDir = (cwd: string) =>
    git(cwd, ["rev-parse", "--path-format=absolute", "--git-common-dir"]);
  const own = kind === "repository" ? yield* commonDir(input.cwd) : null;
  const repositories = yield* Effect.filter(input.trackedFolders ?? [], (folder) =>
    Effect.gen(function* () {
      if (!(yield* fileSystem.exists(path.join(folder.path, ".git")))) return false;
      if (!(yield* canPack(folder.path))) return false;
      if ((yield* commonDir(folder.path)) === own) return false;
      return kind === "folder" || (yield* hasWork(folder.path));
    }),
  ).pipe(
    Effect.flatMap(
      Effect.forEach((folder) =>
        Effect.map(originOf(folder.path, folder.path), (origin) => ({
          ...origin,
          id: folder.path,
          name: path.basename(folder.path),
          within:
            Cargo.innerPath(project.workspaceRoot, folder.path) ??
            Cargo.innerPath(input.cwd, folder.path),
        })),
      ),
    ),
  );
  if (kind === "folder") {
    const order: Order = {
      ...base,
      ...nowhere,
      kind,
      name: path.basename(project.workspaceRoot),
      repositories,
    };
    return order;
  }
  const home = inRepository ? project.workspaceRoot : input.cwd;
  const root = yield* topLevelOf(home);
  const order: Order = {
    ...base,
    ...(yield* originOf(root, input.cwd)),
    kind,
    subdirectory: Cargo.innerPath(root, yield* fileSystem.realPath(home)),
    repositories,
  };
  return order;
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

const lines = (output: string) => output.split("\0").filter((entry) => entry !== "");

const envFiles = Effect.fn("Departure.envFiles")(function* (
  cwd: string,
  repository: ReadonlyArray<string> = [],
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const ignored = yield* git(cwd, [
    ...repository,
    "ls-files",
    "-z",
    "--others",
    "--ignored",
    "--exclude-standard",
    "--directory",
    "--no-empty-directory",
  ]);
  return yield* Effect.filter(
    lines(ignored).filter((entry) => Cargo.ENV_FILE.test(entry.split("/").at(-1) ?? "")),
    (entry) =>
      fileSystem.lstat(path.join(cwd, entry)).pipe(
        Effect.map((info) => info.type === "File" && info.size <= ENV_FILE_BYTES),
        Effect.orElseSucceed(() => false),
      ),
  );
});

const folderFiles = Effect.fn("Departure.folderFiles")(function* (
  root: string,
  empty: string,
  { kind, repositories }: Order,
  canPack: HandoffGit.HandoffGit["Service"]["canPack"],
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* git(path.dirname(empty), ["init", "--quiet", "--bare", empty]);
  const files: Array<string> = [];
  const stayed: Array<string> = [];
  const pending = [""];
  for (const prefix of pending) {
    const cwd = path.join(root, prefix);
    const repository = [`--git-dir=${empty}`, `--work-tree=${cwd}`];
    const listed = lines(
      yield* git(cwd, [
        ...repository,
        "ls-files",
        "-z",
        "--others",
        "--exclude-standard",
        ...REBUILT.flatMap((name) => ["-x", name]),
      ]),
    );
    const caches = listed.flatMap((entry) =>
      /(?:^|\/)CACHEDIR\.TAG$/.test(entry) ? [entry.slice(0, -"CACHEDIR.TAG".length)] : [],
    );
    for (const entry of [...listed, ...(yield* envFiles(cwd, repository))]) {
      if (caches.some((cache) => cache !== "" && entry.startsWith(cache))) continue;
      const nested = path.join(cwd, entry.replace(/\/$/, ""));
      if (!entry.endsWith("/")) files.push(`${prefix}${entry}`);
      else if (kind === "scratch" || !(yield* canPack(nested))) pending.push(`${prefix}${entry}`);
      else if (!repositories.some(({ id }) => id === nested)) stayed.push(`${prefix}${entry}`);
    }
    const history = path.join(cwd, ".git");
    if (kind !== "scratch" || !(yield* fileSystem.exists(history))) continue;
    if ((yield* fileSystem.lstat(history)).type === "Directory") {
      const inside = yield* Cargo.walk(history);
      files.push(`${prefix}.git`, ...inside.map((entry) => `${prefix}.git/${entry}`));
    } else stayed.push(`${prefix}.git (the repository it belongs to is outside the folder)`);
  }
  return { files, stayed };
});

const load = Effect.fn("Departure.load")(function* (
  stock: HandoffGit.HandoffGit["Service"],
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  order: Order,
  answer: Extract<Answer, { readonly state: "ready" }>,
  allowance: Context.Service.Shape<typeof Allowance>,
  staging: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const archive = path.join(staging, "cargo.tar");
  const stayed: Array<string> = [];
  const checkout = Effect.fn("Departure.checkout")(function* (
    index: number,
    id: string,
    cwd: string,
    extras: NonNullable<typeof input.extras>,
  ) {
    return yield* stock
      .pack({
        cwd,
        handoffId: index === 0 ? input.handoffId : `${input.handoffId}-${index}`,
        outDir: staging,
        trackedFolders: [],
        extras,
      })
      .pipe(
        Effect.provideService(Allowance, { ...allowance, known: answer.commits[id] ?? [] }),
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
    packed: HandoffGit.HandoffPackage,
  ) {
    const topLevel = yield* topLevelOf(cwd);
    yield* Cargo.pack(archive, `env/${index}`, topLevel, yield* envFiles(topLevel));
    yield* Cargo.pack(archive, "bundle", staging, [path.basename(packed.bundlePath)]);
    yield* fileSystem.remove(packed.bundlePath);
    return topLevel;
  });

  let packed: Manifest["packed"];
  if (order.kind === "repository") {
    const main = yield* checkout(0, ".", input.cwd, input.extras ?? []);
    const topLevel = yield* store(0, input.cwd, main);
    const { branch, tip, snapshot, lfs, extras } = main;
    packed = { branch, tip, snapshot, lfs, extras };
    const siblings = order.repositories.map(({ id }) => Cargo.innerPath(topLevel, id));
    const nested = yield* nestedRepositories(topLevel);
    stayed.push(...nested.filter((entry) => !siblings.includes(entry)));
  } else {
    const empty = path.join(staging, "empty.git");
    const found = yield* folderFiles(input.cwd, empty, order, stock.canPack);
    const room = order.kind === "scratch" ? Cargo.MAX_BYTES : LOOSE_FILES_BYTES;
    stayed.push(
      ...found.stayed,
      ...(yield* Cargo.pack(archive, "folder", input.cwd, found.files, room)),
    );
    const extras = (input.extras ?? []).map((extra) => ({
      ...extra,
      commit: null,
      uncommitted: false,
      left: "Only the thread's own folder moved.",
    }));
    packed = { branch: null, tip: NO_COMMIT, snapshot: NO_COMMIT, lfs: false, extras };
  }

  const siblings: Array<Manifest["siblings"][number]> = [];
  for (const { id, name } of order.repositories) {
    const reason = answer.missing[id];
    if (reason !== undefined) {
      stayed.push(`${name} (${reason})`);
      continue;
    }
    const isThere = (answer.commits[id] ?? []).length > 0;
    if (order.kind === "folder" && isThere && !(yield* hasWork(id))) continue;
    const index = siblings.length + 1;
    const one = yield* Effect.result(checkout(index, id, id, []));
    if (Result.isFailure(one)) {
      stayed.push(`${name} (${one.failure.message})`);
      continue;
    }
    const nested = yield* nestedRepositories(yield* store(index, id, one.success));
    stayed.push(...nested.map((entry) => `${name}/${entry}`));
    const { branch, tip, snapshot } = one.success;
    siblings.push({ id, name, branch, tip, snapshot });
  }
  return { archive, packed, siblings, stayed };
});

const carry = Effect.fn("Departure.carry")(function* (
  stock: HandoffGit.HandoffGit["Service"],
  input: Parameters<HandoffGit.HandoffGit["Service"]["pack"]>[0],
  moving: NonNullable<Effect.Success<ReturnType<typeof departing>>>,
  allowance: Context.Service.Shape<typeof Allowance>,
) {
  const config = yield* ServerConfig.ServerConfig;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { thread, handoff, providerThreads } = moving;
  const order = yield* describe(thread, handoff, input, stock.canPack);
  const answer = yield* prepare(handoff.environmentId, input.handoffId, order);
  const bundlePath = path.join(input.outDir, "placeholder.bundle");
  yield* fileSystem.writeFile(bundlePath, new Uint8Array(1024));
  const placeholder = { bundlePath, bundleBytes: 1024, baseRemoteUrl: null };
  if (answer.state === "sealed") return { ...answer.packed, ...placeholder };
  if (answer.state === "failed") return yield* new DepartureError({ detail: answer.message });
  if (answer.state !== "ready" || handoff.confirmingImport === true) {
    return yield* new DepartureError({
      detail: "The files sent with this move are no longer on the other machine.",
    });
  }

  const directory = movesDirectory(config, path);
  yield* fileSystem.makeDirectory(directory, { recursive: true, mode: 0o700 });
  const staging = yield* fileSystem.makeTempDirectoryScoped({ directory, prefix: "out-" });
  const { archive, packed, siblings, stayed } = yield* load(
    stock,
    input,
    order,
    answer,
    allowance,
    staging,
  );

  const active = providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
  const nativeId = active?.nativeThreadRef?.nativeId ?? null;
  let session: Manifest["session"] = null;
  if (active?.providerInstanceId === thread.modelSelection.instanceId && nativeId !== null) {
    const provider = yield* providerOf(active.providerInstanceId);
    const found = yield* Transcript.collect(provider?.continuation?.groupKey, nativeId).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (found !== null) {
      yield* Cargo.pack(archive, "session", found.cwd, found.paths);
      const headId = active.nativeConversationHeadRef?.nativeId ?? null;
      session = { nativeId, headId, metadata: active.nativeMetadata ?? null };
    }
  }

  const { label, platform } = yield* environment.getDescriptor;
  const manifest = yield* encodeManifest({
    packed,
    siblings,
    session,
    title: thread.title,
    from: { label, platform: platform.os, cwd: input.cwd },
    stayed,
    queued: ((yield* Moving) ?? []).map(({ text }) => text),
  });
  yield* fileSystem.writeFileString(path.join(staging, "manifest.json"), manifest);
  yield* Cargo.pack(archive, "bundle", staging, ["manifest.json"]);
  yield* send(handoff.environmentId, input.handoffId, archive);
  return { ...packed, ...placeholder };
}, Effect.scoped);

export const packing = Effect.gen(function* () {
  const stock = yield* HandoffGit.HandoffGit;
  const services = yield* Effect.context<
    | FileSystem.FileSystem
    | HttpClient.HttpClient
    | ManagedProjectFolders.ManagedProjectFolders
    | Path.Path
    | PeerLinks.PeerLinks
    | ProjectionStore.ProjectionStoreV2
    | ProjectService.ProjectService
    | ProviderRegistry.ProviderRegistry
    | RepositoryIdentityResolver.RepositoryIdentityResolver
    | ServerConfig.ServerConfig
    | ServerEnvironment.ServerEnvironment
    | ThreadManagement.ThreadManagementService
    | VcsProcess.VcsProcess
  >();
  const exclude = (topLevel: string) =>
    nestedRepositories(topLevel).pipe(
      Effect.map((nested) => nested.map((entry) => `:(top,literal,exclude)${entry}`)),
      Effect.orElseSucceed(() => []),
      Effect.provideContext(services),
    );

  const canPack: HandoffGit.HandoffGit["Service"]["canPack"] = (cwd) =>
    Effect.flatMap(Moving, (moving) =>
      moving === null ? stock.canPack(cwd) : Effect.succeed(true),
    );

  const pack: HandoffGit.HandoffGit["Service"]["pack"] = Effect.fn("Departure.pack")(
    function* (input) {
      const moving = yield* departing(input.handoffId);
      if (moving === null) {
        return yield* stock.pack(input).pipe(Effect.provideService(Allowance, { exclude }));
      }
      return yield* carry(stock, input, moving, {
        exclude,
        maxBytes: Cargo.MAX_BYTES,
        timeoutMs: 30 * 60 * 1000,
        bundleArgs: ["-c", "core.bigFileThreshold=1m"],
      });
    },
    Effect.provideContext(services),
    Effect.mapError((error) =>
      isHandoffGitError(error)
        ? error
        : new HandoffGit.HandoffGitStepError({
            step: "cargo",
            detail:
              error._tag === "DepartureError" || error._tag === "UnansweredError"
                ? error.message
                : "The thread's files could not be sent.",
            cause: error,
          }),
    ),
  );

  return { canPack, pack };
});
