import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  SecretProviderId,
  SecretProviderKind,
  type SecretReference,
  SettingsSecretValue,
  type ServerProvider,
} from "@t3tools/contracts";
import type { AnyProviderDriver, ProviderInstance } from "@t3tools/provider-core/server/driver";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { defineSecretProviderDriver } from "@t3tools/secret-provider-core/server/driver";
import { defineSecretProvider } from "@t3tools/secret-provider-core/shared/definition";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderInstanceRegistryMutator from "../provider/ProviderInstanceRegistryMutator.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SecretCheck from "./SecretCheck.ts";
import { secretProviderFolder } from "./secretProviderDefinitions.ts";

const FAKE_KIND = SecretProviderKind.make("fake");
const secretProvider = SecretProviderId.make("personal");
const wanted: SecretReference = { provider: secretProvider, reference: "fake://wanted" };
const other: SecretReference = { provider: secretProvider, reference: "fake://other" };
const driverKind = ProviderDriverKind.make("fake-provider");
const dependent = ProviderInstanceId.make("dependent");
const unrelated = ProviderInstanceId.make("unrelated");

const providerSnapshot = (instanceId: ProviderInstanceId): ServerProvider => ({
  instanceId,
  driver: driverKind,
  status: "ready",
  enabled: true,
  installed: true,
  auth: { status: "authenticated" },
  checkedAt: "2026-10-03T00:00:00.000Z",
  version: "1.0.0",
  models: [],
  slashCommands: [],
  skills: [],
});

/**
 * A server whose `dependent` instance reads `dependentReads` and `unrelated` reads `other`, all
 * through the real resolver, instance registry and provider registry. `vault` answers each read of
 * a reference with the next queued value, repeating the last one, after `beforeRead`.
 */
const setup = Effect.fn("SecretCheckTest.setup")(function* (
  vault: Map<string, Array<string | undefined>>,
  dependentReads: ReadonlyArray<SecretReference> = [wanted],
  options: {
    readonly dependentConfig?: unknown;
    readonly beforeRead?: (reference: string) => Effect.Effect<void>;
  } = {},
) {
  const reads: Array<string> = [];
  const created: Array<{ instanceId: ProviderInstanceId; secrets: ReadonlyArray<unknown> }> = [];
  const createdConfigs: Array<unknown> = [];
  const refreshed: Array<ProviderInstanceId> = [];

  const secretDriver = defineSecretProviderDriver({
    kind: FAKE_KIND,
    definition: defineSecretProvider({
      kind: FAKE_KIND,
      label: "Fake",
      configSchema: Schema.Struct({}),
      isReference: (value) => value.startsWith("fake://"),
      referencePlaceholder: "fake://item",
      invalidReferenceMessage: "Use fake://item.",
    }),
    read: (_config, references) =>
      Effect.forEach(references, (reference) =>
        (options.beforeRead?.(reference) ?? Effect.void).pipe(
          Effect.andThen(
            Effect.sync(() => {
              reads.push(reference);
              const answers = vault.get(reference) ?? [];
              return answers.length > 1 ? answers.shift() : answers[0];
            }),
          ),
        ),
      ),
  });

  const driver: AnyProviderDriver = {
    driverKind,
    metadata: { displayName: "Fake" },
    configSchema: Schema.Struct({
      keys: Schema.Record(Schema.String, SettingsSecretValue).pipe(
        Schema.withDecodingDefault(Effect.succeed({})),
      ),
    }),
    defaultConfig: () => ({}),
    create: (input) =>
      Effect.sync(() => {
        created.push({
          instanceId: input.instanceId,
          secrets: input.environment.map((variable) => variable.value),
        });
        createdConfigs.push(input.config);
        const snapshot = providerSnapshot(input.instanceId);
        return {
          instanceId: input.instanceId,
          driverKind,
          continuationIdentity: { driverKind, continuationKey: `fake:${input.instanceId}` },
          displayName: undefined,
          enabled: input.enabled,
          snapshot: {
            resolveMaintenance: () =>
              Effect.succeed(
                makeManualOnlyProviderMaintenanceCapabilities({
                  provider: driverKind,
                  packageName: null,
                }),
              ),
            getSnapshot: Effect.succeed(snapshot),
            refresh: Effect.sync(() => {
              refreshed.push(input.instanceId);
              return snapshot;
            }),
            streamChanges: Stream.empty,
            applyUsageLimits: () => Effect.void,
          },
          orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
          textGeneration: {} as ProviderInstance["textGeneration"],
        } satisfies ProviderInstance;
      }),
  };
  const instanceConfig = (secrets: ReadonlyArray<SecretReference>, config: unknown = {}) => ({
    driver: driverKind,
    config,
    environment: secrets.map((secret, index) => ({
      name: `API_KEY_${index}`,
      value: secret,
      sensitive: true,
    })),
  });

  const resolverContext = yield* Layer.build(
    SecretResolver.layer({
      drivers: [secretDriver],
      secretProviders: Effect.succeed({
        [secretProvider]: { kind: FAKE_KIND, label: "Personal", config: {} },
      }),
    }),
  );
  const { registry, mutator } = yield* ProviderInstanceRegistry.makeProviderInstanceRegistry({
    drivers: [driver],
    configMap: {
      [dependent]: instanceConfig(dependentReads, options.dependentConfig),
      [unrelated]: instanceConfig([other]),
    },
  }).pipe(Effect.provide(resolverContext));
  // Secrets are read after startup, so wait for the change that applies them.
  const changes = yield* registry.subscribeChanges;
  yield* PubSub.take(changes);

  const services = yield* Layer.build(
    SecretCheck.layer.pipe(
      Layer.provideMerge(ProviderRegistry.layer),
      Layer.provide(
        Layer.mergeAll(
          Layer.succeedContext(resolverContext),
          Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, registry),
          Layer.succeed(ProviderInstanceRegistryMutator.ProviderInstanceRegistryMutator, mutator),
        ),
      ),
    ),
  );
  const secretCheck = yield* SecretCheck.SecretCheck.pipe(Effect.provide(services));
  const resolver = yield* SecretResolver.SecretResolver.pipe(Effect.provide(resolverContext));
  return { secretCheck, registry, mutator, resolver, reads, created, createdConfigs, refreshed };
});

const layerTest = Layer.mergeAll(
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-secret-check-" }),
  ModelManifest.layerTest,
  ProviderLatestVersions.layer,
  ServerSettings.layerTest(),
  Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request) =>
      Effect.succeed(HttpClientResponse.fromWeb(request, Response.json({ version: "0.0.0" }))),
    ),
  ),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

it.layer(layerTest)("SecretCheck", (it) => {
  it.effect(
    "a readable secret rebuilds and refreshes only the instances that read it, from that one read",
    () =>
      Effect.gen(function* () {
        const vault = new Map<string, Array<string | undefined>>([
          [wanted.reference, [undefined]],
          [other.reference, ["other-key"]],
        ]);
        const server = yield* setup(vault);
        assert.deepStrictEqual(
          (yield* server.registry.listUnavailable).map((entry) => entry.instanceId),
          [dependent],
        );
        const createdBefore = server.created.length;
        const readsBefore = server.reads.length;

        // Unlocked for the check's own read only: any second read would fail again.
        vault.set(wanted.reference, ["wanted-key", undefined]);
        const result = yield* server.secretCheck.check(wanted);

        assert.deepStrictEqual(result, { _tag: "Resolved" });
        assert.notInclude(JSON.stringify(result), "wanted-key");
        assert.deepStrictEqual(server.reads.slice(readsBefore), [wanted.reference]);
        assert.deepStrictEqual(server.created.slice(createdBefore), [
          { instanceId: dependent, secrets: ["wanted-key"] },
        ]);
        assert.deepStrictEqual(server.refreshed, [dependent]);
        assert.deepStrictEqual(yield* server.registry.listUnavailable, []);
      }),
  );

  it.effect("an unreadable secret fails naming its provider and leaves instances alone", () =>
    Effect.gen(function* () {
      const vault = new Map<string, Array<string | undefined>>([
        [wanted.reference, [undefined]],
        [other.reference, ["other-key"]],
      ]);
      const server = yield* setup(vault);
      const createdBefore = server.created.length;

      const result = yield* server.secretCheck.check(wanted);

      assert.strictEqual(result._tag, "Failed");
      if (result._tag === "Failed") assert.include(result.detail, "Personal");
      assert.deepStrictEqual(server.created.slice(createdBefore), []);
      assert.deepStrictEqual(server.refreshed, []);
      assert.deepStrictEqual(
        (yield* server.registry.listUnavailable).map((entry) => entry.instanceId),
        [dependent],
      );
    }),
  );

  it.effect("says what keeps a provider closed, with or without a reference", () =>
    Effect.gen(function* () {
      const server = yield* setup(new Map([[wanted.reference, [undefined]]]));

      assert.deepStrictEqual(yield* server.secretCheck.checkProvider(secretProvider, false), {
        _tag: "Failed",
        detail: "Install the Bitwarden CLI (bw) on the T3 Code server.",
      });
      assert.deepStrictEqual(yield* server.secretCheck.check(wanted), {
        _tag: "Failed",
        detail:
          'Could not read this secret from "Personal". Install the Bitwarden CLI (bw) on the T3 Code server.',
      });
    }).pipe(
      Effect.provide(
        Layer.merge(
          ServerSettings.layerTest({
            secretProviders: {
              [secretProvider]: {
                kind: SecretProviderKind.make("bitwarden"),
                label: "Personal",
                config: {},
              },
            },
          }),
          Layer.succeed(
            ChildProcessSpawner.ChildProcessSpawner,
            ChildProcessSpawner.make(() =>
              PlatformError.systemError({
                _tag: "NotFound",
                module: "ChildProcess",
                method: "spawn",
              }),
            ),
          ),
        ),
      ),
    ),
  );

  it.effect("a ready provider is asked again for what it could not give before", () =>
    Effect.gen(function* () {
      const vault = new Map<string, Array<string | undefined>>([
        [wanted.reference, [undefined]],
        [other.reference, ["other-key"]],
      ]);
      const server = yield* setup(vault);
      const changes = yield* server.registry.subscribeChanges;
      const readsBefore = server.reads.length;
      vault.set(wanted.reference, ["wanted-key"]);

      assert.deepStrictEqual(yield* server.secretCheck.checkProvider(secretProvider, false), {
        _tag: "Resolved",
      });
      yield* PubSub.take(changes);

      assert.deepStrictEqual(yield* server.registry.listUnavailable, []);
      assert.deepStrictEqual(server.reads.slice(readsBefore), [wanted.reference]);
    }).pipe(
      Effect.provide(
        Layer.merge(
          ServerSettings.layerTest({
            secretProviders: {
              [secretProvider]: {
                kind: SecretProviderKind.make("bitwarden_secrets_manager"),
                label: "Personal",
                config: {},
              },
            },
            providerInstances: {
              [dependent]: {
                driver: driverKind,
                environment: [{ name: "API_KEY_0", value: wanted, sensitive: true }],
              },
            },
          }),
          Layer.succeed(
            ChildProcessSpawner.ChildProcessSpawner,
            ChildProcessSpawner.make(() => {
              const exitCode = ChildProcessSpawner.ExitCode(0);
              return Effect.succeed(
                ChildProcessSpawner.makeHandle({
                  pid: ChildProcessSpawner.ProcessId(1),
                  exitCode: Effect.succeed(exitCode),
                  exitStatus: Effect.succeed({ _tag: "Exited", code: exitCode }),
                  isRunning: Effect.succeed(false),
                  kill: () => Effect.void,
                  unref: Effect.succeed(Effect.void),
                  stdin: Sink.drain,
                  stdout: Stream.make(new TextEncoder().encode("[]")),
                  stderr: Stream.empty,
                  all: Stream.empty,
                  getInputFd: () => Sink.drain,
                  getOutputFd: () => Stream.empty,
                }),
              );
            }),
          ),
        ),
      ),
    ),
  );

  it.effect("a check that outlives its provider leaves nothing of it on disk", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const settings = yield* ServerSettings.ServerSettingsService;
      const { secretProvidersDir } = yield* ServerConfig.ServerConfig;
      const spawner = ChildProcessSpawner.make(() =>
        fileSystem
          .makeDirectory(
            `${secretProvidersDir}/${secretProviderFolder(secretProvider, "bitwarden")}`,
            { recursive: true },
          )
          .pipe(
            Effect.andThen(
              settings.updateSettings({ secretProviders: { [secretProvider]: null } }),
            ),
            Effect.orDie,
            Effect.andThen(
              PlatformError.systemError({
                _tag: "NotFound",
                module: "ChildProcess",
                method: "spawn",
              }),
            ),
          ),
      );
      const { secretCheck } = yield* setup(new Map()).pipe(
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      );

      yield* secretCheck.checkProvider(secretProvider, false);

      assert.deepStrictEqual((yield* settings.getSettings).secretProviders, {});
      assert.deepStrictEqual(yield* fileSystem.readDirectory(secretProvidersDir), []);
    }).pipe(
      Effect.provide(
        ServerSettings.layerTest({
          secretProviders: {
            [secretProvider]: {
              kind: SecretProviderKind.make("bitwarden"),
              label: "Personal",
              config: { serverUrl: "https://vault.test" },
            },
          },
        }),
      ),
    ),
  );
});
