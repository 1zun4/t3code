import { SecretProviderId } from "@t3tools/contracts/secretReference";
import {
  isSecretSetting,
  SecretProviderLabel,
  type SecretProviderConfig,
  type SecretProviderKind,
} from "@t3tools/contracts/settings";
import { packageFieldText } from "@t3tools/client-runtime/provider-settings-form";
import { builtInSecretProviderDefinitions } from "@t3tools/secret-provider-definitions/registry";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { mSource, msg } from "gt-react";

import type { MessageResolver } from "../../i18n/messages";

const decodeSecretProviderId = Schema.decodeOption(SecretProviderId);

const kinds = new Map(
  builtInSecretProviderDefinitions.definitions.map((definition) => [
    definition.kind,
    { definition, decodeConfig: Schema.decodeUnknownOption(definition.configSchema) },
  ]),
);

/** Unknown kinds and configs that no longer decode are shown read-only; removal stays available. */
export function supportedSecretProvider({ kind, config }: SecretProviderConfig) {
  const supported = kinds.get(kind);
  const values = supported?.decodeConfig(config);
  return supported === undefined || values === undefined || Option.isNone(values)
    ? undefined
    : {
        definition: supported.definition,
        values: values.value as Readonly<Record<string, string>>,
      };
}

/** Stable and readable in settings.json, so re-adding a provider under the same name restores its variables. */
function secretProviderIdFromName(name: string): SecretProviderId | null {
  const slug = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "")
    .slice(0, 64)
    .replace(/-$/, "");
  return Option.getOrNull(decodeSecretProviderId(slug));
}

/** Names with no Latin letter or digit (Cyrillic, CJK) have no slug, so they take the first free generic id. */
function fallbackSecretProviderId(
  kind: SecretProviderKind,
  existingIds: ReadonlySet<string>,
): SecretProviderId {
  const base = kind.replaceAll("_", "-");
  for (let n = 1; ; n += 1) {
    const id = SecretProviderId.make(n === 1 ? base : `${base}-${n}`);
    if (!existingIds.has(id)) return id;
  }
}

export interface SecretProviderDraft {
  readonly kind: SecretProviderKind;
  readonly name: string;
  readonly values: Readonly<Record<string, string | undefined>>;
}

export type SecretProviderTarget =
  | { readonly mode: "add" }
  | {
      readonly mode: "edit";
      readonly id: SecretProviderId;
      readonly config: SecretProviderConfig;
    };

const decodeField = (schema: Schema.Top, value: string) =>
  Schema.decodeResult(schema as Schema.Codec<unknown, string>)(
    isSecretSetting(schema) ? value : value.trim(),
  );

export function draftFromSecretProvider(provider: SecretProviderConfig): SecretProviderDraft {
  const supported = supportedSecretProvider(provider);
  return {
    kind: provider.kind,
    name: provider.label,
    values: Object.fromEntries(
      Object.entries(supported?.values ?? {}).filter(
        ([field]) => !isSecretSetting(supported!.definition.configSchema.fields[field]!),
      ),
    ),
  };
}

export function keptSecrets(
  draft: SecretProviderDraft,
  target: SecretProviderTarget,
): ReadonlyMap<string, string> {
  const saved = target.mode === "edit" ? supportedSecretProvider(target.config) : undefined;
  if (saved === undefined) return new Map();
  const entries = Object.entries(saved.definition.configSchema.fields).map(
    ([field, schema]) => [field, schema, saved.values[field] ?? ""] as const,
  );
  const sameAccount = entries.every(
    ([field, schema, value]) =>
      isSecretSetting(schema) ||
      Option.contains(Result.getSuccess(decodeField(schema, draft.values[field] ?? "")), value),
  );
  return new Map(
    entries.flatMap(([field, schema, value]) =>
      sameAccount && isSecretSetting(schema) && value !== "" && draft.values[field] === undefined
        ? [[field, value]]
        : [],
    ),
  );
}

export type SecretProviderDraftIssues = Readonly<Record<string, string>>;

/** The settings entry a draft adds or replaces, or every field that blocks it, one message each. */
export function secretProviderFromDraft(
  draft: SecretProviderDraft,
  existingIds: ReadonlySet<string>,
  target: SecretProviderTarget,
  resolve: MessageResolver = mSource,
): Result.Result<
  { readonly id: SecretProviderId; readonly config: SecretProviderConfig },
  SecretProviderDraftIssues
> {
  const issues: Record<string, string> = {};
  const read = (field: string, schema: Schema.Top, value: string, emptyMessage: string) => {
    const decoded = decodeField(schema, value);
    if (Result.isSuccess(decoded)) return decoded.success;
    issues[field] =
      value.trim() === "" ? emptyMessage : packageFieldText(decoded.failure.message, resolve);
    return undefined;
  };

  const label = read("name", SecretProviderLabel, draft.name, resolve(msg("Enter a name.")));
  const id =
    target.mode === "edit"
      ? target.id
      : (secretProviderIdFromName(draft.name) ?? fallbackSecretProviderId(draft.kind, existingIds));
  if (target.mode === "add" && label !== undefined && existingIds.has(id)) {
    issues.name = resolve(msg("A secret provider with this name exists."));
  }

  const kept = keptSecrets(draft, target);
  const fields = builtInSecretProviderDefinitions.find(draft.kind)?.configSchema.fields ?? {};
  const config = Object.fromEntries(
    Object.entries(fields).map(([field, schema]) => [
      field,
      kept.get(field) ??
        read(field, schema, draft.values[field] ?? "", resolve(msg("This field is required."))),
    ]),
  );
  return Object.keys(issues).length > 0
    ? Result.fail(issues)
    : Result.succeed({ id, config: { kind: draft.kind, label: label as string, config } });
}
