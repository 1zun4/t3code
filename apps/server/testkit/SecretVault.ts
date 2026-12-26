import { SecretProviderId, type SecretReference } from "@t3tools/contracts/secretReference";
import { SecretProviderKind } from "@t3tools/contracts/settings";
import { defineSecretProviderDriver } from "@t3tools/secret-provider-core/server/driver";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { defineSecretProvider } from "@t3tools/secret-provider-core/shared/definition";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

const provider = SecretProviderId.make("work");
const kind = SecretProviderKind.make("fake");

export const vaultReference = (reference: string): SecretReference => ({ provider, reference });

export const layerVault = (secrets: ReadonlyMap<string, string>) =>
  SecretResolver.layer({
    drivers: [
      defineSecretProviderDriver({
        kind,
        definition: defineSecretProvider({
          kind,
          label: "Fake",
          configSchema: Schema.Struct({}),
          isReference: () => true,
          referencePlaceholder: "",
          invalidReferenceMessage: "",
        }),
        read: (_config, references) =>
          Effect.sync(() => references.map((reference) => secrets.get(reference))),
      }),
    ],
    secretProviders: Effect.succeed({ [provider]: { kind, label: "Work", config: {} } }),
  });
