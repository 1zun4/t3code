import { useAtomValue } from "@effect/atom-react";
import type { LimitAccount, LimitPoolWindow } from "@t3tools/shared/usageLimits";
import { formatResetsIn, limitsNotice } from "@t3tools/shared/usageLimitsCopy";
import { Link } from "@tanstack/react-router";
import { useGT, useMessages } from "gt-react";
import { CalendarIcon, ClockAlertIcon, ClockIcon, TimerResetIcon } from "lucide-react";
import type { ReactElement, ReactNode } from "react";

import { useNowMinute } from "../../../hooks/useNowMinute";
import { environmentPresentations } from "../../../state/presentation";
import { formatRelativeElapsed, formatRelativeTimeLabel } from "../../../timestampFormat";
import { ProviderInstanceIcon } from "../../chat/ProviderInstanceIcon";
import { limitTone, openUsageLimits } from "../../chat/ThreadDetailsUsage";
import { SharedTooltipTrigger } from "../../ui/shared-tooltip";
import { SidebarMenuItem, useSidebarMobile } from "../../ui/sidebar";
import { AccountChip, accountInitials } from "../../usage/UsageLimitsPooled";
import { Cells, Meter, MeterRow, MeterSection, TextCell } from "./MeterSection";
import {
  type AccountIdentity,
  collectUsageAccounts,
  identifyAccounts,
  isStale,
  type UnreadAccount,
  usageWindows,
} from "./usageAccounts.logic";

const MINUTE = 60_000;

const COLUMNS = { reset: TimerResetIcon, session: ClockIcon, period: CalendarIcon };

export function UsageAccounts() {
  const gt = useGT();
  const { accounts, unread } = collectUsageAccounts(
    useAtomValue(environmentPresentations.presentationsWithProvidersAtom),
  );
  const identities = identifyAccounts([...accounts, ...unread]);
  if (identities.length === 0) return null;
  return (
    <MeterSection id="usage" title={gt`Usage`} columns={COLUMNS}>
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
  const describe = ({ label, members, usedPercent: used }: LimitPoolWindow) => {
    const resetsIn = formatResetsIn(members[0]!.window, now, m);
    return resetsIn
      ? gt`${{ label }}: ${{ used }}% used, ${{ resetsIn }}`
      : gt`${{ label }}: ${{ used }}% used`;
  };
  return (
    <AccountRow
      identity={identity}
      email={account.email}
      heading={account.plan ? `${name} · ${account.plan}` : name}
      details={[
        ...(sharesName && account.email
          ? [gt`Account ${{ initials: accountInitials(account.email) }}`]
          : []),
        ...all.map(describe),
        ...(sharesName || account.environments.length > 1
          ? [
              gt`${{ label: gt`Signed in` }}: ${{ value: account.environments.map(({ label }) => label).join(", ") }}`,
            ]
          : []),
        ...(stale
          ? [gt`Checked ${{ time: formatRelativeTimeLabel(account.limits.checkedAt, now, m) }}`]
          : []),
      ]}
      action={gt`Open usage`}
      link={<Link to="/usage" onClick={openUsageLimits} />}
      muted={stale}
      alert={stale ? <ClockAlertIcon className="size-3" /> : null}
    >
      {quotas.map(({ session, period, fullest }) => {
        const resetsAt = fullest.resets[0]?.at ?? 0;
        return (
          <Cells key={fullest.id}>
            <TextCell>
              {resetsAt > now
                ? formatRelativeElapsed(Math.max(MINUTE, resetsAt - now), m).value
                : null}
            </TextCell>
            {Object.entries({ session, period }).map(([column, window]) => (
              <Meter
                key={column}
                percent={window && window.usedPercent}
                tone={window && limitTone(window.remainingPercent, false)}
                strong={!stale && window === fullest}
              />
            ))}
          </Cells>
        );
      })}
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
      status={signedOut ? gt`Sign in` : gt`Unavailable`}
    />
  );
}

function AccountRow({
  identity: { driver, name, shortName, sharesName, badge, accentColor },
  email,
  heading,
  details,
  action,
  link,
  ...row
}: {
  readonly identity: AccountIdentity;
  readonly email?: string | undefined;
  readonly heading: string;
  readonly details: readonly string[];
  readonly action: string;
  readonly link: ReactElement;
  readonly muted: boolean;
  readonly status?: string;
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
            aria-label={[heading, ...details].join(". ")}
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
