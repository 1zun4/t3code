import {
  resolveProviderInstanceInitials,
  shouldShowInstanceBadge,
} from "@t3tools/client-runtime/state/provider-instance-display";
import { defaultInstanceIdForDriver } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import {
  collectLimitAccounts,
  collectLimitPools,
  displayLimitWindows,
  type LimitAccount,
  type LimitPoolWindow,
  type LimitPresentations,
  planUsageWindows,
  providersWithLimits,
  windowLimitsModel,
} from "@t3tools/shared/usageLimits";
import { limitsNotice } from "@t3tools/shared/usageLimitsCopy";
import * as Arr from "effect/Array";

import { providerClients } from "../../settings/providerDriverMeta";

const STALE_AFTER_MS = 30 * 60_000;

const LIMITED_DRIVERS: ReadonlySet<string> = new Set([
  "antigravity",
  "claudeAgent",
  "codex",
  "cursor",
  "muse",
  "opencode",
]);

const isUnread = (provider: ServerProvider) =>
  provider.enabled &&
  provider.installed &&
  isProviderAvailable(provider) &&
  LIMITED_DRIVERS.has(provider.driver) &&
  (provider.auth.status === "unauthenticated" ||
    provider.usageLimits?.unavailable?.reason === "probeFailed");

const instanceKey = ({ driver, instanceId }: ServerProvider) => `${driver}:${instanceId}`;

const emailKey = (driver: LimitAccount["driver"], email: string | undefined) =>
  email ? `${driver}:${email.trim().toLowerCase()}` : undefined;

export interface UnreadAccount extends Pick<
  LimitAccount,
  "key" | "driver" | "displayName" | "accentColor" | "environments"
> {
  readonly signedOut: boolean;
  readonly usageLimits: ServerProvider["usageLimits"];
}

export function collectUsageAccounts(presentations: LimitPresentations): {
  readonly accounts: readonly LimitAccount[];
  readonly unread: readonly UnreadAccount[];
} {
  const accounts = collectLimitAccounts(presentations);
  const machines = [...presentations].map(([environmentId, { entry, serverConfig }]) => ({
    environment: { environmentId, label: entry.target.label },
    providers: serverConfig?.providers ?? [],
  }));
  const shown = new Set([
    ...accounts.map(({ driver, email }) => emailKey(driver, email)),
    ...machines
      .flatMap(({ providers }) => providersWithLimits(providers))
      .filter(
        ({ driver, instanceId, usageLimits }) =>
          instanceId !== defaultInstanceIdForDriver(driver) &&
          usageLimits &&
          limitsNotice(usageLimits) === null,
      )
      .map(instanceKey),
  ]);
  const unread = new Map<string, UnreadAccount>();
  for (const { environment, providers } of machines) {
    for (const provider of providers.filter(isUnread)) {
      const { driver, displayName, accentColor, auth, usageLimits } = provider;
      const email = emailKey(driver, auth.email);
      if (shown.has(instanceKey(provider)) || (email && shown.has(email))) continue;
      const key = email ?? instanceKey(provider);
      const account = unread.get(key) ?? {
        key,
        driver,
        displayName: displayName?.trim() || null,
        accentColor,
        signedOut: auth.status === "unauthenticated",
        usageLimits,
        environments: [],
      };
      unread.set(key, { ...account, environments: [...account.environments, environment] });
    }
  }
  return { accounts, unread: [...unread.values()] };
}

const labelOf = (driver: LimitAccount["driver"]) =>
  providerClients.get(driver)?.label ?? String(driver);

const withoutProvider = (driver: LimitAccount["driver"], name: string) => {
  const provider = `${labelOf(driver)} (`;
  return name.startsWith(provider) && name.endsWith(")") ? name.slice(provider.length, -1) : name;
};

const cutAlike = (left: string, right: string) => left.slice(0, 16) === right.slice(0, 16);

export interface AccountIdentity {
  readonly driver: LimitAccount["driver"];
  readonly name: string;
  readonly shortName: string;
  readonly sharesName: boolean;
  readonly badge: string | undefined;
  readonly accentColor: string | undefined;
}

export function identifyAccounts(
  accounts: readonly Pick<LimitAccount, "key" | "driver" | "displayName" | "accentColor">[],
): readonly AccountIdentity[] {
  const instances = accounts.map(({ key, driver, displayName, accentColor }) => {
    const name = displayName ?? labelOf(driver);
    return {
      instanceId: key,
      driverKind: driver,
      displayName: name,
      shortName: withoutProvider(driver, name),
      accentColor,
      enabled: true,
    };
  });
  return instances.map((instance) => {
    const { driverKind: driver, displayName: name, shortName, accentColor } = instance;
    const siblings = instances.filter((other) => cutAlike(other.shortName, shortName));
    const sharesName = siblings.some(
      (other) => other !== instance && other.driverKind === driver && other.displayName === name,
    );
    return {
      driver,
      name,
      shortName,
      sharesName,
      badge:
        !sharesName && shouldShowInstanceBadge(instance, siblings)
          ? resolveProviderInstanceInitials(instance, instances)
          : undefined,
      accentColor,
    };
  });
}

const afterReset = (window: ServerProviderUsageWindow, now: number) =>
  window.resetsAt && Date.parse(window.resetsAt) <= now
    ? { ...window, usedPercent: 0, resetsAt: undefined }
    : window;

const quotaOf = (driver: LimitAccount["driver"], { id }: LimitPoolWindow) =>
  driver === "antigravity" ? id.replace(/-[^-]+$/, "") : driver === "cursor" ? id : "";

const resetOf = (window: LimitPoolWindow) => window.resets[0]?.at ?? 0;

const fuller = (left: LimitPoolWindow, right: LimitPoolWindow) =>
  left.remainingPercent - right.remainingPercent || resetOf(right) - resetOf(left);

export function usageWindows(account: LimitAccount, now: number) {
  const windows = planUsageWindows(account.driver, account.limits.windows).map((window) =>
    afterReset(window, now),
  );
  const [pool] = collectLimitPools([{ ...account, limits: { ...account.limits, windows } }], now);
  const all = pool ? displayLimitWindows(pool) : [];
  const general = all.filter(({ id, members }) => {
    const window = members[0]?.window;
    return (
      id !== "monthly_spend" &&
      windowLimitsModel({ id }, null) &&
      window?.modelIds === undefined &&
      window?.providerIds === undefined
    );
  });
  const quotas = Arr.groupBy(general.length > 0 ? general : all, (window) =>
    quotaOf(account.driver, window),
  );
  return {
    all,
    quotas: Object.values(quotas).map((quota) => {
      const ranked = quota.toSorted(fuller);
      return {
        session: ranked.find(({ kind }) => kind === "session") ?? null,
        period: ranked.find(({ kind }) => kind !== "session") ?? null,
        fullest: ranked[0]!,
      };
    }),
  };
}

const KIND_MINUTES: Partial<Record<LimitPoolWindow["kind"], number>> = {
  weekly: 7 * 24 * 60,
  monthly: 30 * 24 * 60,
};

export const windowMinutes = (account: LimitAccount, { kind, members }: LimitPoolWindow) => {
  const window = members[0]?.window;
  return (
    window?.windowDurationMins ??
    account.limits.windows.find(({ id }) => id === window?.id)?.windowDurationMins ??
    KIND_MINUTES[kind]
  );
};

export const isStale = (account: LimitAccount, now: number) =>
  now - Date.parse(account.limits.checkedAt) > STALE_AFTER_MS;
