import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import { SecretProviderKind, secretSetting } from "@t3tools/contracts/settings";
import { defineSecretProvider } from "@t3tools/secret-provider-core/shared/definition";
import { OptionalServerUrl } from "@t3tools/secret-provider-core/shared/serverUrl";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const BitwardenSecretsManagerConfig = Schema.Struct({
  accessToken: TrimmedString.pipe(
    secretSetting,
    Schema.withDecodingDefault(Effect.succeed("")),
    Schema.annotateKey({
      title: "Access token",
      description:
        "From a machine account. Stored separately on the host. Leave empty to use BWS_ACCESS_TOKEN from that server's environment, which then goes to the server URL below.",
    }),
  ),
  serverUrl: OptionalServerUrl.pipe(
    Schema.annotateKey({
      title: "Server URL",
      description: "Leave empty for bitwarden.com. EU accounts use https://vault.bitwarden.eu.",
      providerSettingsForm: { placeholder: "https://vault.bitwarden.com" },
    }),
  ),
});
export type BitwardenSecretsManagerConfig = typeof BitwardenSecretsManagerConfig.Type;

const ID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const REFERENCE = /^bws:\/\/(?:([^/]+)\/)?(.+)$/;

export const isSecretsManagerId = (value: string) => ID.test(value);

export function parseSecretsManagerReference(reference: string) {
  const match = REFERENCE.exec(reference);
  if (match === null) return undefined;
  const [, project, secret] = match;
  if (project === undefined && !isSecretsManagerId(secret!)) return undefined;
  return { project, secret: secret! };
}

export const definition = defineSecretProvider({
  kind: SecretProviderKind.make("bitwarden_secrets_manager"),
  label: "Bitwarden Secrets Manager",
  configSchema: BitwardenSecretsManagerConfig,
  isReference: (reference) => parseSecretsManagerReference(reference) !== undefined,
  referencePlaceholder: "bws://project/KEY",
  invalidReferenceMessage: "Use a Bitwarden Secrets Manager reference like bws://project/KEY.",
});
