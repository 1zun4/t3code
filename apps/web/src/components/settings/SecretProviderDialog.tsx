import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { SecretProviderId } from "@t3tools/contracts/secretReference";
import type { SecretProviderConfig } from "@t3tools/contracts/settings";
import { builtInSecretProviderDefinitions } from "@t3tools/secret-provider-definitions/registry";
import * as Result from "effect/Result";
import { XIcon } from "lucide-react";
import { useState, type ReactNode } from "react";
import { T, useGT, useMessages, Var } from "gt-react";

import { useUpdateEnvironmentSettings } from "../../hooks/useSettings";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { Label } from "../ui/label";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { deriveProviderSettingsFields } from "@t3tools/client-runtime/provider-settings-form";
import { SecretInput } from "./SecretInput";
import {
  draftFromSecretProvider,
  keptSecrets,
  secretProviderFromDraft,
  type SecretProviderDraft,
  type SecretProviderTarget,
} from "./SecretProviderDialog.logic";
import { secretProviderIcon } from "./secretProviderIcon";
import { SourceLabel } from "./SecretSourceInput";

/** Mounted per open, so each open starts from a fresh draft. */
export function SecretProviderDialog({
  onClose,
  onSaved,
  environmentId,
  environmentLabel,
  definitions,
  existingIds,
  existing,
}: {
  readonly onClose: () => void;
  readonly onSaved: (id: SecretProviderId) => void;
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
  readonly definitions: typeof builtInSecretProviderDefinitions.definitions;
  readonly existingIds: ReadonlySet<string>;
  readonly existing?: { readonly id: SecretProviderId; readonly config: SecretProviderConfig };
}) {
  const messages = useMessages();
  const gt = useGT();
  const updateSettings = useUpdateEnvironmentSettings(environmentId);
  const [draft, setDraft] = useState<SecretProviderDraft>(() =>
    existing
      ? draftFromSecretProvider(existing.config)
      : { kind: definitions[0]!.kind, name: "", values: {} },
  );
  const [submitted, setSubmitted] = useState(false);
  const target: SecretProviderTarget = existing ? { mode: "edit", ...existing } : { mode: "add" };
  const result = secretProviderFromDraft(draft, existingIds, target, messages);
  const issues = submitted && Result.isFailure(result) ? result.failure : {};
  const kept = keptSecrets(draft, target);
  const definition = builtInSecretProviderDefinitions.find(draft.kind)!;
  const kindLabel = definition.label;

  const setValue = (field: string, value: string | undefined) =>
    setDraft({ ...draft, values: { ...draft.values, [field]: value } });
  const save = () => {
    setSubmitted(true);
    if (Result.isFailure(result)) return;
    const { id, config } = result.success;
    updateSettings({ secretProviders: { [id]: config } }, { onSaved: () => onSaved(id) });
    onClose();
  };

  return (
    <Dialog
      open
      onOpenChange={(next) => {
        if (!next) onClose();
      }}
    >
      <DialogPopup className="max-w-md">
        <DialogHeader>
          <DialogTitle>
            {existing ? gt`Edit ${{ label: existing.config.label }}` : gt`Add secret provider`}
          </DialogTitle>
          <DialogDescription>
            <T>
              Credentials on <Var>{environmentLabel}</Var> can read values from it by name. Values
              are read with the <Var>{kindLabel}</Var> CLI on that server.
            </T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <form
            id="secret-provider-form"
            className="grid gap-4"
            onSubmit={(event) => {
              event.preventDefault();
              save();
            }}
          >
            {existing === undefined && definitions.length > 1 ? (
              <div className="grid gap-1.5">
                <Label htmlFor="secret-provider-kind">
                  <T>Provider</T>
                </Label>
                <Select
                  value={draft.kind}
                  onValueChange={(kind) => {
                    if (kind !== null) setDraft({ ...draft, kind, values: {} });
                  }}
                >
                  <SelectTrigger id="secret-provider-kind">
                    <SelectValue>
                      <SourceLabel icon={secretProviderIcon(draft.kind)} label={kindLabel} />
                    </SelectValue>
                  </SelectTrigger>
                  <SelectPopup>
                    {definitions.map((option) => (
                      <SelectItem key={option.kind} value={option.kind}>
                        <SourceLabel icon={secretProviderIcon(option.kind)} label={option.label} />
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ) : null}
            <Field id="secret-provider-name" label={gt`Name`} error={issues.name}>
              {(props) => (
                <Input
                  {...props}
                  placeholder={gt`Personal`}
                  value={draft.name}
                  onChange={(event) => setDraft({ ...draft, name: event.target.value })}
                  maxLength={64}
                  autoFocus
                />
              )}
            </Field>
            {deriveProviderSettingsFields(
              { settingsSchema: definition.configSchema },
              undefined,
              messages,
            ).map((field) => (
              <Field
                key={field.key}
                id={`secret-provider-${field.key}`}
                label={field.label}
                description={field.description}
                error={issues[field.key]}
              >
                {(props) =>
                  field.secret ? (
                    <div className="flex items-center gap-2">
                      <SecretInput
                        {...props}
                        configured={kept.has(field.key)}
                        value={draft.values[field.key] ?? ""}
                        onChange={(event) => setValue(field.key, event.target.value || undefined)}
                      />
                      {kept.has(field.key) ? (
                        <Button
                          type="button"
                          size="icon-sm"
                          variant="ghost-destructive"
                          onClick={() => setValue(field.key, "")}
                          aria-label={gt`Clear ${{ field: field.label }}`}
                        >
                          <XIcon className="size-3.5" />
                        </Button>
                      ) : null}
                    </div>
                  ) : (
                    <Input
                      {...props}
                      placeholder={field.placeholder}
                      value={draft.values[field.key] ?? ""}
                      onChange={(event) => setValue(field.key, event.target.value)}
                      spellCheck={false}
                    />
                  )
                }
              </Field>
            ))}
          </form>
        </DialogPanel>
        <DialogFooter variant="bare">
          <Button variant="outline" onClick={onClose}>
            <T>Cancel</T>
          </Button>
          <Button
            type="submit"
            form="secret-provider-form"
            disabled={submitted && Result.isFailure(result)}
          >
            {existing ? gt`Save changes` : gt`Add provider`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function Field({
  id,
  label,
  description,
  error,
  children,
}: {
  readonly id: string;
  readonly label: string;
  readonly description?: string | undefined;
  readonly error: string | undefined;
  readonly children: (props: {
    readonly id: string;
    readonly "aria-invalid": boolean;
    readonly "aria-describedby": string | undefined;
  }) => ReactNode;
}) {
  const errorId = `${id}-error`;
  const descriptionId = `${id}-description`;
  const describedBy = [error && errorId, description && descriptionId].filter(Boolean).join(" ");
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      {children({
        id,
        "aria-invalid": error !== undefined,
        "aria-describedby": describedBy || undefined,
      })}
      {error !== undefined ? (
        <p id={errorId} role="alert" className="text-xs text-destructive">
          {error}
        </p>
      ) : null}
      {description !== undefined ? (
        <p id={descriptionId} className="text-xs text-muted-foreground">
          {description}
        </p>
      ) : null}
    </div>
  );
}
