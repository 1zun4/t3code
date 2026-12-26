// oxlint-disable-next-line effecttsgo/node-builtin-import -- a restarted machine answers on the port it had.
import * as NodeHttp from "node:http";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { AuthMcpClientAccess } from "@t3tools/contracts/auth";
import {
  CommandId,
  type EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderSessionId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import type { ManagedPolicySummary } from "@t3tools/contracts/managedPolicy";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { Project } from "@t3tools/contracts/project";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { vi } from "@effect/vitest";
import type { ProviderAdapter } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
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
import type { McpInvocationScope } from "../../mcp/McpInvocationContext.ts";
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
import * as AuthSessions from "../../persistence/AuthSessions.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import { layerThreadWorktreeRestore } from "../../workspace/restoreMissingWorktree.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as HandoffImport from "../handoff/HandoffImport.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import * as PeerHttp from "../http.ts";
import * as Contents from "../kept/contents.ts";
import * as Copying from "../kept/Copying.ts";
import * as KeptHttp from "../kept/http.ts";
import * as Kept from "../kept/layer.ts";
import * as Shelf from "../kept/Shelf.ts";
import * as Waking from "../kept/Waking.ts";
import * as PeerClientPairing from "../PeerClientPairing.ts";
import * as PeerForwarding from "../PeerForwarding.ts";
import * as PeerLinks from "../PeerLinks.ts";
import {
  descriptorOf,
  layerEnvironmentAuth,
  layerLinkingEnvironment,
} from "../PeerLinks.testkit.ts";
import { Bundling } from "./Departure.ts";
import { CloneSilence } from "./Destination.ts";
import * as Cargo from "./layer.ts";
import { Neighbours } from "./neighbours.ts";
import * as Staging from "./Staging.ts";
import { ConfirmEvery } from "./unconfirmed.ts";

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

const codexSignedIn = (
  home: string,
  signedIn = true,
  account: string = modelSelection.instanceId,
  driver = "codex",
): ServerProvider => ({
  instanceId: ProviderInstanceId.make(account),
  driver: ProviderDriverKind.make(driver),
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

const layerProviders = (
  providers: Effect.Effect<ReadonlyArray<ServerProvider>>,
  checked: Effect.Effect<ReadonlyArray<ServerProvider>>,
) =>
  Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
      ProviderRegistry.ProviderRegistry.of({
        ...empty,
        getProviders: providers,
        refresh: () => checked,
      }),
    ),
  ).pipe(Layer.provide(ProviderRegistry.layerEmpty));

type Agents = (own: ServerProvider) => ReadonlyArray<ServerProvider>;

export const agent = (
  own: ServerProvider,
  driver: string,
  models: ServerProvider["models"] = [],
): ServerProvider => ({
  ...own,
  instanceId: ProviderInstanceId.make(`own-${driver}`),
  driver: ProviderDriverKind.make(driver),
  continuation: { groupKey: `${driver}:instance` },
  models,
});

export const model = (
  slug: string,
  optionDescriptors: NonNullable<
    ServerProvider["models"][number]["capabilities"]
  >["optionDescriptors"] = [],
): ServerProvider["models"][number] => ({
  slug,
  name: slug,
  isCustom: false,
  capabilities: { optionDescriptors },
});

const layerAgents = (agents: Agents = (own) => [own]) =>
  Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (registry) => {
      const all = Effect.map((own: ReadonlyArray<ServerProvider>) => own.flatMap(agents));
      const known = all(registry.getProviders);
      return ProviderRegistry.ProviderRegistry.of({
        ...registry,
        getProviders: known,
        refresh: (driver) =>
          Effect.flatMap(known, (present) =>
            present.some((one) => one.driver === driver) ? all(registry.refresh(driver)) : known,
          ),
        refreshInstance: () => all(registry.refresh()),
      });
    }),
  );

const layerOrchestration = (
  name: string,
  workspace: string,
  projects: string,
  captured: Ref.Ref<ReadonlyArray<CapturedTurn>>,
  holdTurn: Effect.Effect<void> | undefined,
  settings: Parameters<typeof ServerSettings.layerTest>[0],
  { wrapAdapter = (adapter) => adapter, wrapProjectionStore }: Seams,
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
      wrapAdapter(
        makeCapturingCodexAdapter(captured, {
          response: `${name} replied.`,
          modelSelection,
          ...(holdTurn === undefined ? {} : { holdTurn }),
        }),
      ),
    ),
    {
      databaseLayer: layerDatabase,
      ...(wrapProjectionStore === undefined ? {} : { wrapProjectionStore }),
    },
  );
  return ThreadManagement.layer.pipe(
    Layer.provideMerge(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
    Layer.provideMerge(
      Layer.merge(
        layerOrchestrator,
        ServerSettings.layerTest({ addProjectBaseDirectory: projects, ...settings }),
      ),
    ),
    Layer.provideMerge(EventSink.layer.pipe(Layer.provide(layerStores))),
    Layer.provideMerge(layerStores),
  );
};

interface Seams extends Pick<
  ProviderReplayHarness.ProviderReplayLayerOptions,
  "wrapProjectionStore"
> {
  readonly wrapAdapter?: (adapter: ProviderAdapter["Service"]) => ProviderAdapter["Service"];
}

export const makeMachine = Effect.fn("makeMachine")(function* (
  label: string,
  root: string,
  options: Seams & {
    readonly projects?: ReadonlyArray<Project>;
    readonly turns?: Ref.Ref<ReadonlyArray<CapturedTurn>>;
    readonly holdTurn?: Effect.Effect<void>;
    readonly signedIn?: boolean;
    readonly signedInUntilChecked?: boolean;
    readonly onProviderCheck?: Effect.Effect<void>;
    readonly crashes?: Ref.Ref<boolean>;
    readonly account?: string;
    readonly driver?: string;
    readonly agents?: Agents;
    readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
    readonly policy?: Ref.Ref<ManagedPolicySummary | undefined>;
    readonly cloneSilence?: Duration.Input;
    readonly cargo?: boolean;
    readonly pauses?: Context.Service.Shape<typeof Waking.Pauses>;
    readonly rhythm?: Partial<Context.Service.Shape<typeof Copying.Rhythm>>;
    readonly room?: number;
    readonly freeDiskBytes?: number;
    readonly maxBundleBytes?: number;
    readonly answerWithin?: Duration.Input;
    readonly confirmEvery?: Duration.Input;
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
      Layer.provideMerge(
        layerOrchestration(
          label,
          home,
          projects,
          turns,
          options.holdTurn,
          options.settings,
          options,
        ),
      ),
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
    layerProviders(
      Effect.gen(function* () {
        if (options.crashes !== undefined && (yield* Ref.get(options.crashes))) {
          return yield* Effect.die("the machine is in trouble");
        }
        return [codexSignedIn(codexHome, options.signedIn, options.account, options.driver)];
      }),
      Effect.as(options.onProviderCheck ?? Effect.void, [
        codexSignedIn(
          codexHome,
          options.signedInUntilChecked === true ? false : options.signedIn,
          options.account,
          options.driver,
        ),
      ]),
    ),
    options.freeDiskBytes === undefined
      ? Layer.empty
      : Layer.succeed(FreeDiskBytes, () => Effect.succeed(options.freeDiskBytes ?? 0)),
    options.maxBundleBytes === undefined
      ? Layer.empty
      : Layer.succeed(Bundling, { maxBytes: options.maxBundleBytes }),
    options.answerWithin === undefined
      ? Layer.empty
      : Layer.succeed(Staging.AnswerWithin, options.answerWithin),
    options.confirmEvery === undefined
      ? Layer.empty
      : Layer.succeed(ConfirmEvery, options.confirmEvery),
    options.cloneSilence === undefined
      ? Layer.empty
      : Layer.succeed(CloneSilence, options.cloneSilence),
    options.pauses === undefined ? Layer.empty : Layer.succeed(Waking.Pauses, options.pauses),
    options.room === undefined ? Layer.empty : Layer.succeed(Contents.Room, options.room),
    Layer.effect(
      Copying.Rhythm,
      Effect.map(Copying.Rhythm, (usual) => ({ ...usual, ...options.rhythm })),
    ),
  );
  const layerHandoff = Cargo.wrap(Layer.merge(ThreadHandoff.layer, HandoffImport.layer)).pipe(
    Layer.provide(layerThreadWorktreeRestore),
    Layer.provide(HandoffGit.layer),
    Layer.provideMerge(layerForwarding),
    Layer.provide(layerAgents(options.agents)),
  );
  const provideMachine = <A, E, R>(layer: Layer.Layer<A, E, R>) =>
    layer.pipe(
      Layer.provide(layerAgents(options.agents)),
      Layer.provide(layerHandoff),
      Layer.provide(layerSupport),
      Layer.provide(layerEnvironment),
      Layer.provide(layerCore),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(layerClient),
    );

  const boot = Effect.fnUntraced(function* (port: number) {
    const running = yield* Scope.make();
    const here = yield* Kept.layer.pipe(
      Layer.provide(
        Layer.succeed(
          AuthSessions.AuthSessionRepository,
          Context.get(auth, AuthSessions.AuthSessionRepository),
        ),
      ),
      Layer.provideMerge(Layer.merge(layerHandoff, Cargo.layerNeighbours)),
      Layer.provide(layerAgents(options.agents)),
      Layer.provide(layerSupport),
      Layer.provide(Layer.merge(layerEnvironment, ManagedPolicy.layerTest())),
      Layer.provide(layerCore),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(layerClient),
      Layer.fresh,
      Layer.build,
      Scope.provide(running),
    );
    const layerAdmission = Layer.succeedContext(
      Context.add(auth, ServerSettings.ServerSettingsService, {
        ...Context.get(core, ServerSettings.ServerSettingsService),
        managedPolicy: options.policy === undefined ? undefined : yield* Ref.get(options.policy),
      }),
    );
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
          McpHttpServer.layerThreadToolkit,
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
      KeptHttp.layer.pipe(HttpRouter.provideRequest(Layer.succeedContext(here))),
    ).pipe(
      Layer.provide(layerUploads),
      Layer.provide(layerEnvironment),
      Layer.provide(layerAdmission),
    );
    const served = yield* HttpRouter.serve(layerRoutes, {
      disableListenLog: true,
      disableLogger: true,
    }).pipe(
      Layer.provideMerge(NodeHttpServer.layer(NodeHttp.createServer, { host: "127.0.0.1", port })),
      Layer.provide(layerAdmission),
      Layer.provide(layerCore),
      Layer.fresh,
      Layer.build,
      Scope.provide(running),
    );
    const { address } = Context.get(served, HttpServer.HttpServer);
    if (address._tag === "UnixPathAddress") return yield* Effect.die("expected a TCP address");
    return {
      port: address.port,
      handoff: Context.get(here, ThreadHandoff.ThreadHandoff),
      forwarding: Context.get(here, PeerForwarding.PeerForwarding),
      copying: Context.get(here, Copying.Copying),
      waking: Context.get(here, Waking.Waking),
      shelf: Context.get(here, Shelf.Shelf),
      neighbours: Context.get(here, Neighbours),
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
    projectFolders: Context.get(core, ProjectStore.ProjectStoreV2)
      .list()
      .pipe(Effect.map((projects) => projects.map(({ workspaceRoot }) => workspaceRoot))),
    handoff: Effect.sync(() => current.handoff),
    forwarding: Effect.sync(() => current.forwarding),
    copying: Effect.suspend(() => current.copying.status),
    choose: (mainServer: EnvironmentId | null, file = JSON.stringify({ mainServer })) =>
      write(path.join(home, "t3", "userdata", "settings.json"), file).pipe(
        Effect.andThen(
          Context.get(core, ServerSettings.ServerSettingsService).updateSettings({ mainServer }),
        ),
      ),
    waking: Effect.sync(() => current.waking),
    shelf: Effect.sync(() => current.shelf),
    neighbours: current.neighbours,
    stop: Effect.suspend(() => current.stop),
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

export const callerOn = ({ environmentId }: Machine): McpInvocationScope => ({
  environmentId,
  requestNamespace: "test",
  thread: {
    threadId,
    providerSessionId: ProviderSessionId.make("test"),
    providerInstanceId: modelSelection.instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
});

export const send = (
  machine: Machine,
  text: string,
  queued = false,
  id = threadId,
  attachments: ReadonlyArray<string> = [],
) =>
  machine.orchestrator.dispatch({
    type: "message.dispatch",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`command:send:${id}:${text}`),
    threadId: id,
    messageId: MessageId.make(`message:${id}:${text}`),
    text,
    attachments: attachments.map((name) => ({
      type: "image" as const,
      id: `thread-login-11111111-1111-4111-8111-${name.padStart(12, "0")}`,
      name: `${name}.png`,
      mimeType: "image/png",
      sizeBytes: 6,
    })),
    dispatchMode: { type: queued ? "queue_after_active" : "start_immediately" },
  });

export const createThread = (
  machine: Machine,
  projectId: string,
  worktreePath: string | null = null,
  id = threadId,
) =>
  machine.orchestrator.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`command:create:${id}`),
    threadId: id,
    projectId: ProjectId.make(projectId),
    title: "Flaky login test",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath,
  });

export const pick = Effect.fnUntraced(function* (
  machine: Machine,
  selection: ModelSelection,
  id = threadId,
) {
  const { thread } = yield* machine.orchestrator.getThreadProjection(id);
  yield* machine.sink.write({
    events: [
      {
        id: EventId.make(`event:pick:${id}:${selection.instanceId}:${selection.model}`),
        type: "thread.metadata-updated",
        threadId: id,
        providerInstanceId: selection.instanceId,
        occurredAt: thread.updatedAt,
        payload: {
          ...thread,
          providerInstanceId: selection.instanceId,
          modelSelection: selection,
        },
      },
    ],
  });
});

export const move = Effect.fnUntraced(function* (from: Machine, to: Machine, id = threadId) {
  const handoff = yield* from.handoff;
  const moved = yield* handoff.start({ threadId: id, environmentId: to.environmentId });
  if (moved.state !== "departed") return yield* Effect.die(`the move is ${moved.state}`);
  const there = yield* idle(to, moved.threadId);
  return { there, id: moved.threadId };
});

export const refusal = Effect.fnUntraced(function* (from: Machine, to: Machine, id = threadId) {
  const handoff = yield* from.handoff;
  const target = { threadId: id, environmentId: to.environmentId };
  return (yield* Effect.flip(handoff.start(target))).message;
});

export const asked = Effect.fnUntraced(function* (
  machine: Machine,
  project: string,
  folder: string | null = null,
  id = threadId,
) {
  yield* createThread(machine, project, folder, id);
  yield* send(machine, "LAPTOP_QUESTION: why does the login test flake?", false, id);
  yield* idle(machine, id);
});

export const heldTurns = Effect.map(Queue.unbounded<void>(), (started) => ({
  holdTurn: Queue.offer(started, undefined).pipe(Effect.andThen(Effect.never)),
  started: Queue.take(started),
}));

export const running = Effect.fnUntraced(function* (
  machine: Machine,
  project: string,
  started: Effect.Effect<void>,
) {
  yield* createThread(machine, project);
  yield* send(machine, "LAPTOP_QUESTION: why does the login test flake?");
  yield* started;
  yield* until(machine, threadId, ({ runs }) => runs.some(({ status }) => status === "running"));
});

export const promptTo = (machine: Machine) =>
  Effect.map(Ref.get(machine.turns), (turns) => turns.map(({ text }) => text).join("\n---\n"));

export const noteOn = (machine: Machine) =>
  Effect.map(Ref.get(machine.turns), (turns) => {
    const text = turns.at(-1)?.text ?? "";
    return text.slice(Math.max(0, text.lastIndexOf("This thread moved from")));
  });

export const treeOf = (note: string, name: string) =>
  new RegExp(`The work from ${name} is in (\\S+?)(?: on (\\S+?))?\\.(?:\\s|$)`).exec(note)?.[1] ??
  "";

export const threadsOn = (machine: Machine) =>
  Effect.map(machine.orchestrator.getShellSnapshot(), ({ threads }) => threads);

export const stagedOn = (machine: Machine) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    return yield* fileSystem
      .readDirectory(path.join(machine.state, "moves"))
      .pipe(Effect.orElseSucceed(() => []));
  });

export const rolloutOf = (id = threadId) =>
  `sessions/2026/12/01/rollout-2026-12-01T00-00-00-codex:${id}.jsonl`;
export const said = (...texts: ReadonlyArray<string>) =>
  texts
    .map((text) => {
      const payload = { type: "message", role: "user", content: [{ type: "input_text", text }] };
      const timestamp = "2100-01-01T00:00:00.000Z";
      return `${JSON.stringify({ timestamp, type: "response_item", payload })}\n`;
    })
    .join("");
