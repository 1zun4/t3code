import { formatRelativeTimeLabel } from "@t3tools/client-runtime/relative-time";
import { AuthAccessWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { KeptThreadsOverview } from "@t3tools/contracts/keptThread";
import type { PeerLinkSummary } from "@t3tools/contracts/peerLink";
import * as DateTime from "effect/DateTime";
import { part, plural, useGT, useMessages } from "gt-react";
import { EllipsisIcon } from "lucide-react";

import { requestConfirmDialog } from "~/confirmDialog";
import { useNowMinute } from "~/hooks/useNowMinute";
import { useUpdateEnvironmentSettings } from "~/hooks/useSettings";
import type { MessageResolver } from "~/i18n/messages";
import { useEnvironment } from "~/state/environments";
import { keepsThreads, keptThreadEnvironment } from "~/state/keptThreads";
import { useEnvironmentQuery } from "~/state/query";
import { useEnvironmentScope } from "~/state/session";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { SettingsRow } from "./settingsLayout";

function useMainServer(environmentId: EnvironmentId) {
  const environment = useEnvironment(environmentId);
  const supported = environment !== null && keepsThreads(environment);
  const mayChange = useEnvironmentScope(environmentId, AuthAccessWriteScope);
  const update = useUpdateEnvironmentSettings(environmentId);
  return {
    machine: environment?.label ?? "",
    mainServer: (supported && environment.serverConfig?.settings.mainServer) || null,
    canChange: supported && mayChange,
    change: (mainServer: EnvironmentId | null) => update({ mainServer }),
  };
}

function copyingText(
  copying: NonNullable<KeptThreadsOverview["copying"]>,
  nowMs: number,
  gt: ReturnType<typeof useGT>,
  m: MessageResolver,
): string {
  if (copying.problem !== null) return copying.problem;
  if (copying.remaining > 0) {
    return gt`${plural(
      { count: copying.remaining },
      {
        one: part`${{ count: copying.remaining }} thread left to copy`,
        other: part`${{ count: copying.remaining }} threads left to copy`,
      },
    )}`;
  }
  return copying.copiedAt === null
    ? gt`Nothing copied yet`
    : gt`Everything copied ${{
        time: formatRelativeTimeLabel(DateTime.formatIso(copying.copiedAt), m, nowMs),
      }}`;
}

export function useCopying(environmentId: EnvironmentId, link: PeerLinkSummary) {
  const gt = useGT();
  const m = useMessages();
  const nowMinute = useNowMinute();
  const { mainServer } = useMainServer(environmentId);
  const current = mainServer === link.environmentId;
  const overview = useEnvironmentQuery(
    current ? keptThreadEnvironment.overview({ environmentId, input: {} }) : null,
  );
  if (!current) return null;
  const copying = overview.data?.copying ?? null;
  return {
    failed: overview.error !== null || (copying !== null && copying.problem !== null),
    text:
      overview.error ??
      (copying === null ? null : copyingText(copying, Date.parse(nowMinute), gt, m)),
  };
}

export function MainServerMenu({
  environmentId,
  link,
}: {
  readonly environmentId: EnvironmentId;
  readonly link: PeerLinkSummary;
}) {
  const gt = useGT();
  const { machine, mainServer, canChange, change } = useMainServer(environmentId);
  const current = mainServer === link.environmentId;
  const server = link.label;
  const choose = async () => {
    const confirmed = await requestConfirmDialog(
      current
        ? gt`Stop using ${{ server }} as main server? ${{ server }} deletes its copies of the threads on ${{ machine }}.`
        : gt`Use ${{ server }} as main server? It keeps a copy of all threads on ${{ machine }}, with the files of recent ones, including uncommitted changes and .env files. When ${{ machine }} shuts down, running threads continue on ${{ server }} after three minutes.`,
      { variant: current ? "destructive" : "default" },
    );
    if (confirmed) change(current ? null : link.environmentId);
  };
  if (!canChange || (!current && link.access !== "full-access")) return null;
  return (
    <Menu>
      <MenuTrigger
        render={
          <Button
            type="button"
            variant="ghost-muted"
            size="icon-xs"
            aria-label={gt`More actions for ${{ label: link.label }}`}
          />
        }
      >
        <EllipsisIcon className="size-3.5" />
      </MenuTrigger>
      <MenuPopup align="end">
        <MenuItem onClick={() => void choose()}>
          {current ? gt`Stop using as main server` : gt`Use as main server`}
        </MenuItem>
      </MenuPopup>
    </Menu>
  );
}

export function UnlinkedMainServer({
  environmentId,
  linkedIds,
}: {
  readonly environmentId: EnvironmentId;
  readonly linkedIds: ReadonlyArray<EnvironmentId>;
}) {
  const gt = useGT();
  const { mainServer, canChange, change } = useMainServer(environmentId);
  const label = useEnvironment(mainServer)?.label;
  if (mainServer === null || mainServer === environmentId || linkedIds.includes(mainServer)) {
    return null;
  }
  return (
    <SettingsRow
      title={label === undefined ? gt`Main server` : gt`Main server: ${{ machine: label }}`}
      description={gt`Not linked, so nothing is copied there.`}
      control={
        canChange ? (
          <Button size="xs" variant="outline" onClick={() => change(null)}>
            {gt`Stop using as main server`}
          </Button>
        ) : null
      }
    />
  );
}
