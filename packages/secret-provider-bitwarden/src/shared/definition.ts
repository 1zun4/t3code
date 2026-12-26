import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import { SecretProviderKind, secretSetting } from "@t3tools/contracts/settings";
import { defineSecretProvider } from "@t3tools/secret-provider-core/shared/definition";
import { OptionalServerUrl } from "@t3tools/secret-provider-core/shared/serverUrl";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

const USER_CLIENT_ID = /^user\.[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

export const BitwardenSecretProviderConfig = Schema.Struct({
  serverUrl: OptionalServerUrl.pipe(
    Schema.annotateKey({
      title: "Server URL",
      description: "Leave empty for bitwarden.com. EU accounts use https://vault.bitwarden.eu.",
      providerSettingsForm: { placeholder: "https://vault.bitwarden.com" },
    }),
  ),
  clientId: TrimmedString.check(
    Schema.makeFilter((value: string) =>
      value === "" || USER_CLIENT_ID.test(value)
        ? true
        : "Enter the client_id of a personal API key. It starts with user.",
    ),
  ).pipe(
    Schema.withDecodingDefault(Effect.succeed("")),
    Schema.annotateKey({
      title: "Client ID",
      description:
        "From your personal API key. Leave the key and the server URL empty to use the account bw is signed in to on that server.",
      providerSettingsForm: { placeholder: "user.00000000-0000-0000-0000-000000000000" },
    }),
  ),
  clientSecret: TrimmedString.pipe(
    secretSetting,
    Schema.withDecodingDefault(Effect.succeed("")),
    Schema.annotateKey({ title: "Client secret", description: "Stored separately on the host." }),
  ),
  masterPassword: Schema.String.pipe(
    secretSetting,
    Schema.withDecodingDefault(Effect.succeed("")),
    Schema.annotateKey({
      title: "Master password",
      description:
        "Stored separately on the host. Agents on that server can open everything in this vault, so use an account that holds only what they may see. Leave empty to unlock with BW_SESSION or the Bitwarden desktop app on that server.",
    }),
  ),
});
export type BitwardenSecretProviderConfig = typeof BitwardenSecretProviderConfig.Type;

const REFERENCE = /^bw:\/\/([^/]+)\/(.+)$/;

export function parseBitwardenReference(reference: string) {
  const match = REFERENCE.exec(reference);
  return match === null ? undefined : { item: match[1]!, field: match[2]! };
}

export const definition = defineSecretProvider({
  kind: SecretProviderKind.make("bitwarden"),
  label: "Bitwarden",
  configSchema: BitwardenSecretProviderConfig,
  isReference: (reference) => parseBitwardenReference(reference) !== undefined,
  referencePlaceholder: "bw://item/password",
  invalidReferenceMessage: "Use a Bitwarden reference like bw://item/password.",
});
