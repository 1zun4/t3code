import type { SecretProviderKind } from "@t3tools/contracts/settings";
import * as Digest from "effect/crypto/Digest";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { SecretProviderDefinition } from "../shared/definition.ts";

/** What the server gives every driver. A driver builds anything else it needs itself. */
export type SecretProviderDriverServices =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | SecureRandom.SecureRandom;

interface SecretProviderCheckOptions {
  readonly directory: string;
  readonly prompt: boolean;
  readonly unreadable?: string;
}

export interface SecretProviderDriver {
  readonly kind: SecretProviderKind;
  readonly definition: SecretProviderDefinition;
  /**
   * Values in input order; `undefined` marks a reference that could not be read. `config` has
   * decoded with the definition's `configSchema` and every reference passed its `isReference`.
   */
  readonly read: (
    config: unknown,
    references: ReadonlyArray<string>,
    directory?: string,
  ) => Effect.Effect<ReadonlyArray<string | undefined>, never, SecretProviderDriverServices>;
  readonly check?: (
    config: unknown,
    options: SecretProviderCheckOptions,
  ) => Effect.Effect<string | undefined, never, SecretProviderDriverServices>;
}

export const digestOf = (value: unknown) =>
  Effect.flatMap(Digest.Digest, (digest) =>
    digest.digestHex(Digest.sha256, new TextEncoder().encode(JSON.stringify(value))),
  ).pipe(Effect.provide(Digest.layerWebCrypto));

export const defineSecretProviderDriver = <Config>(driver: {
  readonly kind: SecretProviderKind;
  readonly definition: SecretProviderDefinition<Config>;
  readonly read: (
    config: Config,
    references: ReadonlyArray<string>,
    directory?: string,
  ) => Effect.Effect<ReadonlyArray<string | undefined>, never, SecretProviderDriverServices>;
  readonly check?: (
    config: Config,
    options: SecretProviderCheckOptions,
  ) => Effect.Effect<string | undefined, never, SecretProviderDriverServices>;
}): SecretProviderDriver => {
  const isConfig = Schema.is(driver.definition.configSchema);
  const decodeConfig = Schema.decodeUnknownOption(driver.definition.configSchema);
  const { check } = driver;
  return {
    kind: driver.kind,
    definition: driver.definition,
    read: (config, references, directory) =>
      isConfig(config)
        ? driver.read(config, references, directory)
        : Effect.succeed(references.map(() => undefined)),
    ...(check === undefined
      ? {}
      : {
          check: (config, options) =>
            Option.match(decodeConfig(config), {
              onNone: () => Effect.undefined,
              onSome: (decoded) => check(decoded, options),
            }),
        }),
  };
};
