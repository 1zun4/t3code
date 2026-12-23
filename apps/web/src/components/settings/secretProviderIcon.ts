import { KeyRoundIcon } from "lucide-react";
import type { ComponentType } from "react";

import { BitwardenIcon, OnePasswordIcon } from "../Icons";

type SecretProviderIcon = ComponentType<{
  readonly className?: string;
  readonly "aria-hidden"?: boolean;
}>;

const SECRET_PROVIDER_ICONS = new Map<string | undefined, SecretProviderIcon>([
  ["one_password", OnePasswordIcon],
  ["bitwarden", BitwardenIcon],
  ["bitwarden_secrets_manager", BitwardenIcon],
]);

export const secretProviderIcon = (kind: string | undefined) =>
  SECRET_PROVIDER_ICONS.get(kind) ?? KeyRoundIcon;
