import { useAtomValue } from "@effect/atom-react";
import {
  formatRelativeElapsed,
  formatRelativeTimeLabel,
} from "@t3tools/client-runtime/relative-time";
import type { LimitAccount, LimitPoolWindow } from "@t3tools/shared/usageLimits";
import { formatResetsIn, limitsNotice } from "@t3tools/shared/usageLimitsCopy";
import { Link } from "@tanstack/react-router";
import { useGT, useMessages } from "gt-react";
import { ClockAlertIcon } from "lucide-react";
import { Fragment, type ReactElement, type ReactNode } from "react";

import { useNowMinute } from "../../../hooks/useNowMinute";
import { environmentPresentations } from "../../../state/presentation";
import { ProviderInstanceIcon } from "../../chat/ProviderInstanceIcon";
import { openUsageLimits } from "../../chat/ThreadDetailsUsage";
import { SharedTooltipTrigger } from "../../ui/shared-tooltip";
import { SidebarMenuItem, useSidebarMobile } from "../../ui/sidebar";
import { AccountChip, accountInitials } from "../../usage/UsageLimitsPooled";
import { Meter, MeterLine, MeterPercent, MeterRow, MeterSection } from "./MeterSection";
import {
  type AccountIdentity,
  collectUsageAccounts,
  identifyAccounts,
  isStale,
  type UnreadAccount,
  usageWindows,
  windowMinutes,
} from "./usageAccounts.logic";

const MINUTE = 60_000;

export function UsageAccounts() {
  const gt = useGT();
  const { accounts, unread } = collectUsageAccounts(
    useAtomValue(environmentPresentations.presentationsWithProvidersAtom),
  );
  const identities = identifyAccounts([...accounts, ...unread]);
  if (identities.length === 0) return null;
  return (
    <MeterSection id="usage" title={gt`Usage`}>
      {accounts.map((account, index) => (
        <LimitedAccountRow key={account.key} account={account} identity={identities[index]!} />
      ))}
      {unread.map((account, index) => (
        <UnreadAccountRow
          key={account.key}
          account={account}
          identity={identities[accounts.length + index]!}
        />
      ))}
    </MeterSection>
  );
}

function LimitedAccountRow({
  account,
  identity,
}: {
  readonly account: LimitAccount;
  readonly identity: AccountIdentity;
}) {
  const gt = useGT();
  const m = useMessages();
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const { all, quotas } = usageWindows(account, now);
  const { name, sharesName } = identity;
  const stale = isStale(account, now);
  const windows = all.map(({ id, label, members, usedPercent: used }) => {
    const resetsIn = formatResetsIn(members[0]!.window, now, m);
    return {
      id,
      label,
      used,
      resetsIn,
      text: resetsIn
        ? gt`${{ label }}: ${{ used }}% used, ${{ resetsIn }}`
        : gt`${{ label }}: ${{ used }}% used`,
    };
  });
  const fullest = quotas
    .map((quota) => quota.fullest)
    .toSorted((left, right) => right.usedPercent - left.usedPercent)[0];
  const slots = (["session", "period"] as const).filter((slot) =>
    quotas.some((quota) => quota[slot] !== null),
  );
  const shortLabel = (window: LimitPoolWindow) => {
    const minutes = windowMinutes(account, window);
    return minutes === undefined ? window.label : formatRelativeElapsed(minutes * MINUTE, m).value;
  };
  return (
    <AccountRow
      identity={identity}
      email={account.email}
      heading={account.plan ? `${name} · ${account.plan}` : name}
      limits={windows.map(({ text }) => text)}
      meters={
        <span className="grid grid-cols-[1fr_auto_auto] gap-x-3 gap-y-0.5 whitespace-nowrap">
          {windows.map(({ id, label, used, resetsIn }) => (
            <Fragment key={id}>
              <span>{label}</span>
              <MeterPercent percent={used} />
              <span>{resetsIn}</span>
            </Fragment>
          ))}
        </span>
      }
      details={[
        ...(sharesName && account.email
          ? [gt`Account ${{ initials: accountInitials(account.email) }}`]
          : []),
        ...(sharesName || account.environments.length > 1
          ? [
              gt`${{ label: gt`Signed in` }}: ${{ value: account.environments.map(({ label }) => label).join(", ") }}`,
            ]
          : []),
        ...(stale
          ? [gt`Checked ${{ time: formatRelativeTimeLabel(account.limits.checkedAt, m, now) }}`]
          : []),
      ]}
      action={gt`Open usage`}
      link={<Link to="/usage" onClick={openUsageLimits} />}
      muted={stale}
      aside={fullest && formatResetsIn(fullest.members[0]!.window, now, m, "refill")}
      alert={stale ? <ClockAlertIcon className="size-3" /> : null}
    >
      {quotas.map((quota) => (
        <MeterLine key={quota.fullest.id} muted={stale}>
          {slots.map((slot) => {
            const window = quota[slot];
            return (
              <Meter
                key={slot}
                label={window ? shortLabel(window) : ""}
                percent={window && window.usedPercent}
              />
            );
          })}
        </MeterLine>
      ))}
    </AccountRow>
  );
}

function UnreadAccountRow({
  account: { signedOut, usageLimits, environments },
  identity,
}: {
  readonly account: UnreadAccount;
  readonly identity: AccountIdentity;
}) {
  const gt = useGT();
  const m = useMessages();
  const { name } = identity;
  const notice = usageLimits && limitsNotice(usageLimits, m);
  return (
    <AccountRow
      identity={identity}
      heading={name}
      details={
        signedOut
          ? environments.map(
              ({ label }) => gt`${{ provider: name }} is not signed in on ${{ computer: label }}`,
            )
          : notice
            ? [notice]
            : []
      }
      action={signedOut ? gt`Sign in` : gt`Open usage`}
      link={
        signedOut ? (
          <Link to="/settings/providers" search={{ machine: environments[0]!.environmentId }} />
        ) : (
          <Link to="/usage" onClick={openUsageLimits} />
        )
      }
      muted
      aside={signedOut ? gt`Sign in` : gt`Unavailable`}
    />
  );
}

function AccountRow({
  identity: { driver, name, shortName, sharesName, badge, accentColor },
  email,
  heading,
  limits = [],
  meters,
  details,
  action,
  link,
  ...row
}: {
  readonly identity: AccountIdentity;
  readonly email?: string | undefined;
  readonly heading: string;
  readonly limits?: readonly string[];
  readonly meters?: ReactNode;
  readonly details: readonly string[];
  readonly action: string;
  readonly link: ReactElement;
  readonly muted: boolean;
  readonly aside?: string | null | undefined;
  readonly alert?: ReactNode;
  readonly children?: ReactNode;
}) {
  const { isMobile, setOpenMobile } = useSidebarMobile();
  return (
    <SidebarMenuItem>
      <SharedTooltipTrigger
        side="right"
        label={
          <div className="flex flex-col gap-0.5 text-muted-foreground">
            <span className="text-foreground">{heading}</span>
            {meters}
            {details.map((detail) => (
              <span key={detail}>{detail}</span>
            ))}
            <span>{action}</span>
          </div>
        }
        render={
          <MeterRow
            {...row}
            icon={
              <ProviderInstanceIcon
                driverKind={driver}
                displayName={name}
                accentColor={accentColor}
                size="compact"
                showBadge={badge !== undefined}
                badgeText={badge}
                indicatorBackground="var(--sidebar)"
              />
            }
            name={
              sharesName && email ? (
                <span className="flex items-center gap-1.5">
                  <span className="truncate">{shortName}</span>
                  <AccountChip email={email} />
                </span>
              ) : (
                shortName
              )
            }
            aria-label={[heading, ...limits, ...details].join(". ")}
            render={link}
            onClick={() => {
              if (isMobile) setOpenMobile(false);
            }}
          />
        }
      />
    </SidebarMenuItem>
  );
}
