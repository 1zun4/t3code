import type { SecretProviderId, SecretReference } from "@t3tools/contracts/secretReference";
import {
  isSecretReference,
  type SecretSourceCheckResult,
} from "@t3tools/contracts/settingsSecretValue";
import type { SecretProviderDriverServices } from "@t3tools/secret-provider-core/server/driver";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ServerConfig from "../config.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { BUILT_IN_SECRET_PROVIDER_DRIVER_LIST } from "./secretProviderDefinitions.ts";
import { makeDirectoryOf } from "./SecretResolver.ts";

export class SecretCheck extends Context.Service<
  SecretCheck,
  {
    /**
     * Reads one secret fresh for the Settings "check" button and never returns the value. A
     * readable secret also rebuilds the provider instances that read it, from that same read.
     */
    readonly check: (reference: SecretReference) => Effect.Effect<SecretSourceCheckResult>;
    readonly checkProvider: (
      provider: SecretProviderId,
      prompt: boolean,
    ) => Effect.Effect<SecretSourceCheckResult>;
  }
>()("t3/secrets/SecretCheck") {}

const referencesTo = (provider: SecretProviderId, value: unknown): ReadonlyArray<SecretReference> =>
  isSecretReference(value)
    ? [value].filter((reference) => reference.provider === provider)
    : value !== null && typeof value === "object"
      ? Object.values(value).flatMap((entry) => referencesTo(provider, entry))
      : [];

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const resolver = yield* SecretResolver.SecretResolver;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const directoryOf = yield* makeDirectoryOf(yield* ServerConfig.ServerConfig);
  const driverServices = yield* Effect.context<SecretProviderDriverServices>();

  const findProblem = Effect.fn("SecretCheck.findProblem")(
    function* (
      id: SecretProviderId,
      options: { readonly prompt: boolean; readonly unreadable?: string },
    ) {
      const provider = (yield* serverSettings.getSettings).secretProviders[id];
      const driver = BUILT_IN_SECRET_PROVIDER_DRIVER_LIST.find(
        ({ kind }) => kind === provider?.kind,
      );
      if (driver?.check === undefined) return Option.none<string | undefined>();
      const directory = yield* directoryOf(id, driver.kind);
      return Option.some(yield* driver.check(provider?.config, { directory, ...options }));
    },
    Effect.scoped,
    Effect.orElseSucceed(Option.none<string | undefined>),
    Effect.provideContext(driverServices),
  );

  const readAgain = Effect.fn("SecretCheck.readAgain")(
    function* (provider: SecretProviderId) {
      const settings = yield* serverSettings.getSettings;
      yield* resolver.invalidate(referencesTo(provider, settings), { unreadableOnly: true });
      const closed = (yield* providerRegistry.getProviders).filter(
        ({ instanceId, availability }) =>
          availability === "unavailable" &&
          referencesTo(provider, settings.providerInstances[instanceId]).length > 0,
      );
      yield* Effect.forEach(
        closed,
        ({ instanceId }) => providerRegistry.reloadSecretsAndRefresh(instanceId),
        { discard: true },
      ).pipe(Effect.forkIn(scope));
    },
    Effect.ignore({ log: "Warn" }),
  );

  const check = Effect.fn("SecretCheck.check")(function* (reference: SecretReference) {
    const [value] = yield* resolver.read([reference], { fresh: true });
    if (value === undefined || value.trim() === "") {
      const found = yield* findProblem(reference.provider, {
        prompt: false,
        unreadable: reference.reference,
      });
      const advice = Option.match(found, {
        onNone: () => "Check the provider's settings and that its store is unlocked.",
        onSome: (problem) =>
          problem ??
          "It has no single secret for this reference. Check the spelling, or use the ID.",
      });
      return {
        _tag: "Failed",
        detail: `Could not read this secret from "${yield* resolver.label(reference.provider)}". ${advice}`,
      } as const;
    }
    yield* providerRegistry.applySecretAndRefresh(reference, value);
    const detail = Option.getOrUndefined(yield* findProblem(reference.provider, { prompt: false }));
    return detail === undefined
      ? ({ _tag: "Resolved" } as const)
      : ({ _tag: "Failed", detail } as const);
  });

  const checkProvider = Effect.fn("SecretCheck.checkProvider")(function* (
    provider: SecretProviderId,
    prompt: boolean,
  ) {
    const detail = Option.getOrUndefined(yield* findProblem(provider, { prompt }));
    if (detail !== undefined) return { _tag: "Failed", detail } as const;
    yield* readAgain(provider);
    return { _tag: "Resolved" } as const;
  });

  return SecretCheck.of({ check, checkProvider });
});

export const layer = Layer.effect(SecretCheck, make);
