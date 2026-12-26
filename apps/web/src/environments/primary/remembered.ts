import type { AuthSessionState } from "@t3tools/contracts/auth";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { readLocalStorageValue, writeLocalStorageValue } from "../../hooks/useLocalStorage";

const ENVIRONMENT_STORAGE_KEY = "t3code:primary-environment:v1";
const SIGNED_IN_UNTIL_STORAGE_KEY = "t3code:signed-in-until:v1";

const RememberedEnvironment = Schema.NullOr(
  Schema.Struct({ environmentId: EnvironmentId, label: Schema.String }),
);
const SignedInUntil = Schema.NullOr(Schema.DateTimeUtcFromString);

export function rememberPrimaryEnvironment({
  environmentId,
  label,
}: NonNullable<typeof RememberedEnvironment.Type>): void {
  if (!("serviceWorker" in navigator)) return;
  writeLocalStorageValue(
    ENVIRONMENT_STORAGE_KEY,
    { environmentId, label },
    null,
    RememberedEnvironment,
  );
}

export function rememberSignIn(session: AuthSessionState): void {
  if (!("serviceWorker" in navigator)) return;
  writeLocalStorageValue(
    SIGNED_IN_UNTIL_STORAGE_KEY,
    session.authenticated ? (session.expiresAt ?? null) : null,
    null,
    SignedInUntil,
  );
  if (session.authenticated) return;
  writeLocalStorageValue(ENVIRONMENT_STORAGE_KEY, null, null, RememberedEnvironment);
}

export function readRememberedPrimaryEnvironment(): typeof RememberedEnvironment.Type {
  if (!navigator.serviceWorker?.controller) return null;
  const signedInUntil = readLocalStorageValue(SIGNED_IN_UNTIL_STORAGE_KEY, null, SignedInUntil);
  return signedInUntil !== null && DateTime.toEpochMillis(signedInUntil) > Date.now()
    ? readLocalStorageValue(ENVIRONMENT_STORAGE_KEY, null, RememberedEnvironment)
    : null;
}
