import * as SecretResolverCore from "@t3tools/secret-provider-core/server/SecretResolver";
import type { ServerSettings } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import {
  BUILT_IN_SECRET_PROVIDER_DRIVER_LIST,
  secretProviderFolder,
} from "./secretProviderDefinitions.ts";
import * as Settings from "../serverSettings.ts";

export const makeDirectoryOf = Effect.fn("SecretResolver.makeDirectoryOf")(function* ({
  secretProvidersDir,
}: ServerConfig.ServerConfig["Service"]) {
  const serverSettings = yield* Settings.ServerSettingsService;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  return (provider: string, kind: string) =>
    Effect.acquireRelease(
      Effect.succeed(path.join(secretProvidersDir, secretProviderFolder(provider, kind))),
      (directory) =>
        serverSettings.getSettings.pipe(
          Effect.flatMap(({ secretProviders }) =>
            Object.entries(secretProviders).some(
              ([id, configured]) => id === provider && configured.kind === kind,
            )
              ? Effect.void
              : fileSystem.remove(directory, { recursive: true, force: true }),
          ),
          Effect.ignore({ log: "Warn" }),
        ),
    );
});

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const serverSettings = yield* Settings.ServerSettingsService;
    const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    return SecretResolverCore.layer({
      drivers: BUILT_IN_SECRET_PROVIDER_DRIVER_LIST,
      secretProviders: serverSettings.getSettings.pipe(
        Effect.map((settings) => settings.secretProviders),
        Effect.orElseSucceed((): ServerSettings["secretProviders"] => ({})),
      ),
      ...(Option.isSome(serverConfig)
        ? { directoryOf: yield* makeDirectoryOf(serverConfig.value) }
        : {}),
    });
  }),
);
