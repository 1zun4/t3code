// oxlint-disable-next-line effecttsgo/node-builtin-import -- a restarted machine answers on the port it had.
import * as NodeHttp from "node:http";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  type AuthMcpClientAccess,
  CommandId,
  EnvironmentHttpApi,
  EventId,
  MessageId,
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadProjection,
  type Project,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import { vi } from "@effect/vitest";
import * as Context from "effect/Context";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../../testkit/CapturingCodexAdapter.ts";
import * as McpToolkitSupport from "../../../testkit/McpToolkitSupport.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import * as AssetSigner from "../../assets/AssetSigner.ts";
import { FreeDiskBytes } from "../../assets/AttachmentUpload.ts";
import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as AuthHttp from "../../auth/http.ts";
import * as McpOAuth from "../../auth/McpOAuth.ts";
import * as McpOAuthHttp from "../../auth/mcpOAuthHttp.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ServerHttp from "../../http.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpSessionRegistryTestkit from "../../mcp/McpSessionRegistry.testkit.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as HandoffImport from "../handoff/HandoffImport.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import * as PeerHttp from "../http.ts";
import * as PeerClientPairing from "../PeerClientPairing.ts";
import * as PeerForwarding from "../PeerForwarding.ts";
import * as PeerLinks from "../PeerLinks.ts";
import {
  descriptorOf,
  layerEnvironmentAuth,
  layerLinkingEnvironment,
} from "../PeerLinks.testkit.ts";
import * as Cargo from "./layer.ts";
import * as Staging from "./Staging.ts";

class MachineApi extends HttpApi.make("environment")
  .add(EnvironmentHttpApi.groups.metadata)
  .add(EnvironmentHttpApi.groups.mcpOAuth)
  .add(EnvironmentHttpApi.groups.peerLink) {}

export const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
};

export const layerTestHost = VcsProcess.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

export const git = (cwd: string, ...args: ReadonlyArray<string>) =>
  VcsProcess.VcsProcess.pipe(
    Effect.flatMap((processes) =>
      processes.run({
        operation: "Cargo.testkit",
        command: "git",
        cwd,
        args,
        env: {
          GIT_AUTHOR_NAME: "Test",
          GIT_AUTHOR_EMAIL: "test@example.com",
          GIT_COMMITTER_NAME: "Test",
          GIT_COMMITTER_EMAIL: "test@example.com",
        },
      }),
    ),
    Effect.map((result) => result.stdout.trim()),
    Effect.orDie,
  );

export const write = Effect.fnUntraced(function* (file: string, text: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* fileSystem.makeDirectory(path.dirname(file), { recursive: true });
  yield* fileSystem.writeFileString(file, text);
});

export const read = (file: string) =>
  FileSystem.FileSystem.pipe(
    Effect.flatMap((fileSystem) => fileSystem.readFileString(file)),
    Effect.orElseSucceed(() => null),
  );

const forge = (name: string) => `https://github.com/acme/${name}.git`;

export const makeWorld = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fileSystem.realPath(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" }),
  );
  const config = path.join(root, "gitconfig");
  yield* write(config, "[init]\n\tdefaultBranch = main\n");
  yield* Effect.acquireRelease(
    Effect.sync(() => vi.stubEnv("GIT_CONFIG_GLOBAL", config)),
    () => Effect.sync(() => vi.unstubAllEnvs()),
  );
  const publish = Effect.fnUntraced(function* (name: string) {
    const bare = path.join(root, "forge", `${name}.git`);
    const seed = path.join(root, "seed", name);
    yield* write(path.join(seed, "app.ts"), `export const name = "${name}";\n`);
    yield* write(path.join(seed, ".gitignore"), ".env\n.env.*\nbuild/\n");
    yield* git(seed, "init", "--quiet");
    yield* git(seed, "add", ".");
    yield* git(seed, "commit", "--quiet", "-m", "start");
    yield* git(root, "init", "--quiet", "--bare", bare);
    yield* git(seed, "push", "--quiet", bare, "main");
    yield* git(root, "config", "--file", config, `url.${bare}.insteadOf`, forge(name));
    return forge(name);
  });
  const clone = Effect.fnUntraced(function* (name: string, folder: string) {
    yield* fileSystem.makeDirectory(path.dirname(folder), { recursive: true });
    yield* git(root, "clone", "--quiet", forge(name), folder);
    return folder;
  });
  return { root, publish, clone };
});

export const projectAt = (
  id: string,
  workspaceRoot: string,
  options: Partial<Pick<Project, "title" | "trackedFolders">> = {},
): Project => ({
  id: ProjectId.make(id),
  title: options.title ?? "app",
  workspaceRoot,
  repositoryIdentity: null,
  defaultModelSelection: null,
  scripts: [],
  ...(options.trackedFolders === undefined ? {} : { trackedFolders: options.trackedFolders }),
  createdAt: "2026-10-01T00:00:00.000Z",
  updatedAt: "2026-10-01T00:00:00.000Z",
  deletedAt: null,
});

const seedProjects = Effect.fnUntraced(function* (projects: ReadonlyArray<Project>) {
  const store = yield* ProjectStore.ProjectStoreV2;
  yield* Effect.forEach(projects, (project, index) =>
    store.apply({
      sequence: index + 1,
      eventId: EventId.make(`seed-project:${project.id}`),
      aggregateKind: "project",
      aggregateId: project.id,
      occurredAt: project.createdAt,
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId: project.id,
        title: project.title,
        workspaceRoot: project.workspaceRoot,
        defaultModelSelection: project.defaultModelSelection,
        scripts: project.scripts,
        ...(project.trackedFolders === undefined ? {} : { trackedFolders: project.trackedFolders }),
        createdAt: project.createdAt,
        updatedAt: project.updatedAt,
      },
    }),
  );
});

const codexSignedIn = (home: string, signedIn = true): ServerProvider => ({
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  continuation: { groupKey: `codex:home:${home}` },
  enabled: true,
  installed: true,
  version: null,
  status: signedIn ? "ready" : "error",
  auth: { status: signedIn ? "authenticated" : "unauthenticated" },
  checkedAt: "2026-10-01T00:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
});

const layerProviders = (providers: ReadonlyArray<ServerProvider>) =>
  Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
      ProviderRegistry.ProviderRegistry.of({
        ...empty,
        getProviders: Effect.succeed(providers),
        refresh: () => Effect.succeed(providers),
      }),
    ),
  ).pipe(Layer.provide(ProviderRegistry.layerEmpty));

const layerOrchestration = (
  name: string,
  workspace: string,
  projects: string,
  captured: Ref.Ref<ReadonlyArray<CapturedTurn>>,
  holdTurn: Effect.Effect<void> | undefined,
) => {
  const layerDatabase = SqlitePersistence.layerMemory;
  const layerStores = Layer.mergeAll(
    layerDatabase,
    EventStore.layer.pipe(Layer.provideMerge(layerDatabase)),
    ProjectionStore.layer.pipe(Layer.provideMerge(layerDatabase)),
    ProjectStore.layer.pipe(Layer.provideMerge(layerDatabase)),
  );
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    {
      name,
      runtimePolicyOverride: {
        cwd: workspace,
        approvalPolicy: "never",
        sandboxPolicy: { type: "readOnly", access: { type: "fullAccess" }, networkAccess: false },
      },
    },
    ProviderAdapterRegistry.layerSingle(
      makeCapturingCodexAdapter(captured, {
        response: `${name} replied.`,
        modelSelection,
        ...(holdTurn === undefined ? {} : { holdTurn }),
      }),
    ),
    { databaseLayer: layerDatabase },
  );
  return ThreadManagement.layer.pipe(
    Layer.provideMerge(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
    Layer.provideMerge(
      Layer.merge(
        layerOrchestrator,
        ServerSettings.layerTest({ addProjectBaseDirectory: projects }),
      ),
    ),
    Layer.provideMerge(EventSink.layer.pipe(Layer.provide(layerStores))),
    Layer.provideMerge(layerStores),
  );
};

export const makeMachine = Effect.fn("makeMachine")(function* (
  label: string,
  root: string,
  options: {
    readonly projects?: ReadonlyArray<Project>;
    readonly turns?: Ref.Ref<ReadonlyArray<CapturedTurn>>;
    readonly holdTurn?: Effect.Effect<void>;
    readonly signedIn?: boolean;
    readonly cargo?: boolean;
    readonly freeDiskBytes?: number;
    readonly answerWithin?: Duration.Input;
    readonly lostImportReplies?: Ref.Ref<number>;
    readonly onImport?: Effect.Effect<void>;
    readonly onRequest?: (request: HttpClientRequest.HttpClientRequest) => Effect.Effect<void>;
  } = {},
) {
  const path = yield* Path.Path;
  const home = path.join(root, label.toLowerCase());
  const projects = path.join(home, "projects");
  const codexHome = path.join(home, "codex");
  const descriptor = descriptorOf(`environment-${label.toLowerCase()}`, label);
  const turns = options.turns ?? (yield* Ref.make<ReadonlyArray<CapturedTurn>>([]));
  const layerState = ServerSecretStore.layer.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), path.join(home, "t3"))),
  );
  const core = yield* Layer.mergeAll(
    ThreadImportService.layer.pipe(
      Layer.provideMerge(layerOrchestration(label, home, projects, turns, options.holdTurn)),
    ),
    VcsProcess.layer,
  ).pipe(
    Layer.provideMerge(layerState),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    Layer.fresh,
    Layer.build,
  );
  yield* seedProjects(options.projects ?? []).pipe(Effect.provideContext(core), Effect.orDie);
  const layerCore = Layer.succeedContext(core);
  const auth = yield* Layer.build(layerEnvironmentAuth("t3-peer-cargo-auth-"));
  const linking = yield* Layer.build(layerLinkingEnvironment(descriptor));
  const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
    getEnvironmentId: Effect.succeed(descriptor.environmentId),
    getDescriptor: Effect.succeed(descriptor),
  });

  const layerForwarding = Layer.effect(
    PeerForwarding.PeerForwarding,
    Effect.map(PeerForwarding.PeerForwarding, (peer) =>
      PeerForwarding.PeerForwarding.of({
        ...peer,
        call: (scope, tool, environmentId, input) => {
          const forwarded = peer.call(scope, tool, environmentId, input);
          if (tool.name !== "t3_thread_import") return forwarded;
          return (options.onImport ?? Effect.void).pipe(
            Effect.andThen(forwarded),
            Effect.tap(() =>
              options.lostImportReplies === undefined
                ? Effect.void
                : Ref.getAndUpdate(options.lostImportReplies, (count) =>
                    Math.max(0, count - 1),
                  ).pipe(
                    Effect.filterOrFail(
                      (count) => count === 0,
                      () =>
                        new OrchestratorMcpFailure({
                          code: "orchestration_error",
                          message: "The linked environment stopped answering.",
                        }),
                    ),
                  ),
            ),
          );
        },
      }),
    ),
  ).pipe(Layer.provide(PeerForwarding.layer));

  const layerClient = Layer.effect(
    HttpClient.HttpClient,
    Effect.map(
      HttpClient.HttpClient,
      HttpClient.tapRequest((request) => options.onRequest?.(request) ?? Effect.void),
    ),
  ).pipe(Layer.provide(FetchHttpClient.layer));
  const layerSupport = Layer.mergeAll(
    McpToolkitSupport.layerMcpToolkitSupport,
    layerProviders([codexSignedIn(codexHome, options.signedIn)]),
    options.freeDiskBytes === undefined
      ? Layer.empty
      : Layer.succeed(FreeDiskBytes, () => Effect.succeed(options.freeDiskBytes ?? 0)),
    options.answerWithin === undefined
      ? Layer.empty
      : Layer.succeed(Staging.AnswerWithin, options.answerWithin),
  );
  const layerHandoff = Cargo.wrap(Layer.merge(ThreadHandoff.layer, HandoffImport.layer)).pipe(
    Layer.provide(HandoffGit.layer),
    Layer.provideMerge(layerForwarding),
  );
  const provideMachine = <A, E, R>(layer: Layer.Layer<A, E, R>) =>
    layer.pipe(
      Layer.provide(layerHandoff),
      Layer.provide(layerSupport),
      Layer.provide(layerEnvironment),
      Layer.provide(layerCore),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(layerClient),
    );

  const boot = Effect.fnUntraced(function* (port: number) {
    const running = yield* Scope.make();
    const layerUploads = Layer.mergeAll(AssetSigner.layer, DocumentText.layer).pipe(
      Layer.provide(layerCore),
    );
    const layerRoutes = Layer.mergeAll(
      HttpApiBuilder.layer(MachineApi).pipe(
        Layer.provide(
          McpOAuthHttp.layerWithLinkState(() => Effect.succeed({ linked: false })).pipe(
            Layer.provide(McpOAuth.layer),
          ),
        ),
        Layer.provide(PeerHttp.layer.pipe(Layer.provide(PeerClientPairing.layerIssuer))),
        Layer.provide(ServerHttp.layerServerEnvironmentHttpApi),
        Layer.provide(AuthHttp.layerAuthenticatedAuth),
      ),
      McpHttpServer.layerMcpTransport(
        Layer.mergeAll(
          McpHttpServer.layerOrchestratorToolkit,
          McpHttpServer.layerProjectRegistration,
          McpHttpServer.layerAttachmentToolkit,
        ).pipe(provideMachine),
      ).pipe(
        Layer.provide(McpSessionRegistryTestkit.layer),
        Layer.provide(McpOAuth.layerMcpClientAuthenticator),
      ),
      ServerHttp.layerAttachmentUploadRoute.pipe(
        HttpRouter.provideRequest(Layer.merge(layerUploads, layerCore)),
      ),
      options.cargo === false ? Layer.empty : Cargo.layerHttp.pipe(provideMachine),
    ).pipe(
      Layer.provide(layerUploads),
      Layer.provide(layerEnvironment),
      Layer.provide(Layer.succeedContext(auth)),
    );
    const served = yield* HttpRouter.serve(layerRoutes, {
      disableListenLog: true,
      disableLogger: true,
    }).pipe(
      Layer.provideMerge(NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port })),
      Layer.provide(Layer.succeedContext(auth)),
      Layer.provide(layerCore),
      Layer.fresh,
      Layer.build,
      Scope.provide(running),
    );
    const { address } = Context.get(served, HttpServer.HttpServer);
    if (address._tag === "UnixPathAddress") return yield* Effect.die("expected a TCP address");
    const here = yield* layerHandoff.pipe(
      Layer.provide(layerSupport),
      Layer.provide(layerEnvironment),
      Layer.provide(layerCore),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(layerClient),
      Layer.fresh,
      Layer.build,
      Scope.provide(running),
    );
    return {
      port: address.port,
      handoff: Context.get(here, ThreadHandoff.ThreadHandoff),
      stop: Scope.close(running, Exit.void),
    };
  });

  let current = yield* boot(0);
  yield* Effect.addFinalizer(() => Effect.suspend(() => current.stop));
  const url = `http://127.0.0.1:${current.port}`;
  const links = Context.get(linking, PeerLinks.PeerLinks);
  const pairing = Context.get(auth, EnvironmentAuth.EnvironmentAuth);
  return {
    label,
    environmentId: descriptor.environmentId,
    home,
    projects,
    codexHome,
    state: path.join(home, "t3", "userdata"),
    worktrees: path.join(home, "t3", "worktrees"),
    scratch: path.join(home, "t3", "scratch"),
    turns,
    url,
    links,
    auth: pairing,
    orchestrator: Context.get(core, Orchestrator.OrchestratorV2),
    sink: Context.get(core, EventSink.EventSinkV2),
    handoff: Effect.sync(() => current.handoff),
    restart: Effect.gen(function* () {
      yield* current.stop;
      current = yield* boot(current.port);
    }),
    linkTo: Effect.fnUntraced(function* (
      peer: { readonly url: string; readonly auth: EnvironmentAuth.EnvironmentAuth["Service"] },
      access: AuthMcpClientAccess = "full-access",
    ) {
      const { credential } = yield* peer.auth.issuePairingCredential();
      return yield* links.link({ url: peer.url, pairingCode: credential, access });
    }),
  };
});

export type Machine = Effect.Success<ReturnType<typeof makeMachine>>;

export const until = (
  machine: Machine,
  id: ThreadId,
  done: (projection: OrchestrationV2ThreadProjection) => boolean,
) =>
  machine.orchestrator.streamStoredEvents.pipe(
    Stream.filter((stored) => stored.event.threadId === id),
    Stream.mapEffect(() => machine.orchestrator.getThreadProjection(id)),
    Stream.filter(done),
    Stream.runHead,
    Effect.flatMap(Effect.fromOption),
    Effect.orDie,
  );

export const idle = (machine: Machine, id: ThreadId) =>
  until(
    machine,
    id,
    ({ runs }) =>
      runs.length > 0 &&
      runs.every(
        ({ status }) => !["queued", "starting", "running", "waiting", "preparing"].includes(status),
      ),
  );

export const threadId = ThreadId.make("thread:login");

export const send = (machine: Machine, text: string, queued = false) =>
  machine.orchestrator.dispatch({
    type: "message.dispatch",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`command:send:${text}`),
    threadId,
    messageId: MessageId.make(`message:${text}`),
    text,
    attachments: [],
    dispatchMode: { type: queued ? "queue_after_active" : "start_immediately" },
  });

export const createThread = (
  machine: Machine,
  projectId: string,
  worktreePath: string | null = null,
) =>
  machine.orchestrator.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`command:create:${threadId}`),
    threadId,
    projectId: ProjectId.make(projectId),
    title: "Flaky login test",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath,
  });

export const move = Effect.fnUntraced(function* (from: Machine, to: Machine, id = threadId) {
  const handoff = yield* from.handoff;
  const moved = yield* handoff.start({ threadId: id, environmentId: to.environmentId });
  if (moved.state !== "departed") return yield* Effect.die(`the move is ${moved.state}`);
  const there = yield* idle(to, moved.threadId);
  return { there, id: moved.threadId };
});
