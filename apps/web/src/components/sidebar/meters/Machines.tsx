import { useAtomValue } from "@effect/atom-react";
import {
  connectionStatusTitle,
  type EnvironmentServerConfig,
} from "@t3tools/client-runtime/connection";
import type { EnvironmentConnectionSummary } from "@t3tools/client-runtime/state/presentation";
import type { EnvironmentMachineKind, HostResourcesSnapshot } from "@t3tools/contracts";
import { formatDuration } from "@t3tools/shared/usageLimitsCopy";
import { Link } from "@tanstack/react-router";
import type { AsyncResult } from "effect/reactivity";
import { part, plural, T, useGT, useMessages } from "gt-react";
import { ClockAlertIcon, TriangleAlertIcon } from "lucide-react";
import { useRef, useState } from "react";

import { formatBytes, formatFixed } from "../../../lib/formatBytes";
import { useEnvironmentMachines } from "../../../state/environments";
import {
  environmentHidesHostResourcesAtom,
  environmentHostPressureAtom,
  environmentSummaries,
  useEnvironmentPresentation,
} from "../../../state/presentation";
import { serverEnvironment } from "../../../state/server";
import { IDLE_HOST_RESOURCES_ATOM } from "../../chat/ThreadDetailsMachineLoad";
import { UsageRow } from "../../chat/ThreadDetailsUsage";
import { EnvironmentMachineIcon } from "../../EnvironmentMachineIcon";
import { Button } from "../../ui/button";
import { Popover, PopoverPopup, PopoverTitle, PopoverTrigger } from "../../ui/popover";
import { SidebarMenuItem, useSidebarMobile } from "../../ui/sidebar";
import { machineLoad, percentUsed } from "./machineLoad.logic";
import { Meter, MeterLine, MeterRow, MeterSection, meterTone } from "./MeterSection";

const readSample = (result: AsyncResult.AsyncResult<HostResourcesSnapshot, unknown>) =>
  result._tag === "Success" ? result.value : null;

const OS_NAMES = { darwin: "macOS", linux: "Linux", windows: "Windows", unknown: null };

type Load = ReturnType<typeof machineLoad>;

export function Machines({ live }: { readonly live: boolean }) {
  const gt = useGT();
  const machines = useAtomValue(environmentSummaries.environmentsAtom).filter(
    ({ isEnabled }) => isEnabled,
  );
  const kinds = useEnvironmentMachines();
  const strained = useAtomValue(environmentHostPressureAtom, (pressures) =>
    machines.some(({ environmentId, connectionState }) => {
      const pressure = pressures.get(environmentId);
      return (
        connectionState === "connected" &&
        pressure !== undefined &&
        (pressure.memory !== "none" || pressure.disk !== "none")
      );
    }),
  );
  if (machines.length === 0) return null;
  return (
    <MeterSection
      id="machines"
      title={gt`Machines`}
      foldedAlert={
        strained ? (
          <TriangleAlertIcon
            role="img"
            aria-label={gt`Warning`}
            className="size-3 text-warning-foreground"
          />
        ) : null
      }
      className="max-h-[calc(25svh-3.25rem)] shrink-0"
    >
      {machines.map((machine) => (
        <MachineRow
          key={machine.environmentId}
          machine={machine}
          kind={kinds.get(machine.environmentId) ?? "server"}
          live={live}
        />
      ))}
    </MeterSection>
  );
}

function useMachineStatus({
  connectionState,
  connectionError,
  awaitingApproval,
}: EnvironmentConnectionSummary) {
  const gt = useGT();
  if (awaitingApproval) return gt`Waiting for approval`;
  switch (connectionState) {
    case "connected":
      return null;
    case "connecting":
      return gt`Connecting`;
    case "reconnecting":
      return connectionError === null ? gt`Reconnecting` : gt`Offline`;
    case "unsupported":
      return gt`Client not supported`;
    case "error":
      return gt`Connection failed`;
    case "available":
    case "offline":
      return gt`Offline`;
  }
}

function MachineRow({
  machine,
  kind,
  live,
}: {
  readonly machine: EnvironmentConnectionSummary;
  readonly kind: EnvironmentMachineKind;
  readonly live: boolean;
}) {
  const gt = useGT();
  const cardRef = useRef<HTMLDivElement>(null);
  const connectionStatus = useMachineStatus(machine);
  const { environmentId, environmentLabel: label } = machine;
  const connected = machine.connectionState === "connected";
  const hidesLoad = useAtomValue(environmentHidesHostResourcesAtom(environmentId));
  const resources =
    live && connected && !hidesLoad
      ? serverEnvironment.liveHostResources({ environmentId, input: {} })
      : IDLE_HOST_RESOURCES_ATOM;
  const sample = useAtomValue(resources, readSample);
  const failed = useAtomValue(resources, ({ _tag }) => _tag === "Failure");
  const pressure = useAtomValue(environmentHostPressureAtom, (pressures) =>
    pressures.get(environmentId),
  );
  const [lastSample, setLastSample] = useState(sample);
  if (sample !== null && sample !== lastSample) setLastSample(sample);
  const load = connected && lastSample && !hidesLoad ? machineLoad(lastSample, pressure) : null;
  const status = failed ? gt`Unavailable` : connectionStatus;
  const readings = load
    ? [
        {
          name: gt({ context: "machine load row label" })`CPU`,
          label: gt({ context: "machine load row label" })`CPU`,
          percent: load.cpuPercent,
        },
        {
          name: gt({ context: "machine load row label" })`Memory`,
          label: gt({ context: "machine load, five letters at most" })`RAM`,
          percent: load.memoryPercent,
        },
        {
          name: gt({ context: "machine load row label" })`Disk`,
          label: gt({ context: "machine load, five letters at most" })`Disk`,
          percent: load.diskPercent,
        },
      ]
    : [];
  return (
    <SidebarMenuItem>
      <Popover<Load | null>>
        {({ payload }) => (
          <>
            <PopoverTrigger
              payload={load}
              render={
                <MeterRow
                  type="button"
                  icon={<EnvironmentMachineIcon kind={kind} className="size-3.5" />}
                  name={label}
                  muted={!connected || failed}
                  aside={load ? null : status}
                  alert={
                    load && failed ? (
                      <ClockAlertIcon className="size-3" />
                    ) : load?.short ? (
                      <TriangleAlertIcon className="size-3 text-warning-foreground" />
                    ) : null
                  }
                  aria-label={[
                    label,
                    ...readings.flatMap(({ name, percent }) =>
                      percent === null ? [] : [gt`${{ label: name }}: ${{ value: `${percent}%` }}`],
                    ),
                    ...(status ? [status] : []),
                  ].join(". ")}
                >
                  {load ? (
                    <MeterLine muted={failed}>
                      {readings.map(({ name, label, percent }) => (
                        <Meter key={name} stacked label={label} percent={percent} />
                      ))}
                    </MeterLine>
                  ) : null}
                </MeterRow>
              }
            />
            <PopoverPopup
              ref={cardRef}
              initialFocus={cardRef}
              side="right"
              align="end"
              sideOffset={12}
              width="md"
              padding="compact"
            >
              <MachineDetails environmentId={environmentId} label={label} load={payload ?? null} />
            </PopoverPopup>
          </>
        )}
      </Popover>
    </SidebarMenuItem>
  );
}

function MachineDetails({
  environmentId,
  label,
  load,
}: {
  readonly environmentId: EnvironmentConnectionSummary["environmentId"];
  readonly label: string;
  readonly load: Load | null;
}) {
  const m = useMessages();
  const { isMobile, setOpenMobile } = useSidebarMobile();
  const { presentation } = useEnvironmentPresentation(environmentId);
  const connected = presentation?.connection.phase === "connected";
  return (
    <>
      <PopoverTitle>
        <span className="wrap-anywhere">{label}</span>
      </PopoverTitle>
      {load ? (
        <LoadDetails label={label} config={presentation?.serverConfig ?? null} load={load} />
      ) : presentation && !connected ? (
        <p className="mt-1.5 text-xs text-muted-foreground">
          {connectionStatusTitle(presentation.connection, m)}
        </p>
      ) : null}
      <div className="-mx-2 mt-1.5">
        <Button
          variant="ghost-muted"
          size="xs"
          render={
            connected ? (
              <Link to="/settings/diagnostics" search={{ machine: environmentId }} />
            ) : (
              <Link to="/settings/connections" />
            )
          }
          onClick={() => {
            if (isMobile) setOpenMobile(false);
          }}
        >
          {connected ? <T>View diagnostics</T> : <T>Open Environments</T>}
        </Button>
      </div>
    </>
  );
}

function LoadDetails({
  label,
  config,
  load,
}: {
  readonly label: string;
  readonly config: EnvironmentServerConfig | null;
  readonly load: Load;
}) {
  const gt = useGT();
  const m = useMessages();
  const { snapshot } = load;
  const { cpuCount, loadAverage, swapFreeBytes, swapTotalBytes, uptimeSeconds } = snapshot;
  const { hostAvailableMemoryBytes, hostTotalMemoryBytes } = snapshot;
  const hostname = config?.hostname;
  const platform = config?.environment.platform;
  const os = platform && OS_NAMES[platform.os];
  const cpus = gt`${plural(
    { count: cpuCount },
    { one: part`${{ count: cpuCount }} CPU`, other: part`${{ count: cpuCount }} CPUs` },
  )}`;
  return (
    <div className="-mx-2.5 mt-1.5 grid grid-cols-[auto_minmax(1.5rem,1fr)_auto] gap-x-3 text-xs">
      <UsageRow
        label={gt({ context: "machine load row label" })`CPU`}
        fill={load.cpuPercent}
        tone={load.cpuPercent === null ? null : meterTone(load.cpuPercent)}
        muted
        value={load.cpuPercent === null ? cpus : `${load.cpuPercent}% · ${cpus}`}
        tooltip={cpus}
      />
      {loadAverage ? (
        <TextRow
          label={gt({ context: "machine load row label" })`Load average`}
          value={loadAverage.map((average) => formatFixed(average, 2)).join("  ")}
        />
      ) : null}
      <FillRow
        label={gt({ context: "machine load row label" })`Memory`}
        free={snapshot.availableMemoryBytes}
        total={snapshot.totalMemoryBytes}
      />
      {hostAvailableMemoryBytes !== undefined && hostTotalMemoryBytes ? (
        <FillRow
          label={gt({ context: "machine load row label" })`Host memory`}
          free={hostAvailableMemoryBytes}
          total={hostTotalMemoryBytes}
        />
      ) : null}
      {swapFreeBytes !== undefined && swapTotalBytes ? (
        <FillRow
          label={gt({ context: "machine load row label" })`Swap`}
          free={swapFreeBytes}
          total={swapTotalBytes}
        />
      ) : null}
      {load.disks.map((disk, index) => (
        <FillRow
          key={disk.mount}
          label={index === 0 ? gt({ context: "machine load row label" })`Disk` : disk.displayName}
          free={disk.freeBytes}
          total={disk.totalBytes}
        />
      ))}
      {hostname && hostname !== label ? (
        <TextRow label={gt({ context: "machine load row label" })`Host name`} value={hostname} />
      ) : null}
      {os ? (
        <TextRow
          label={gt({ context: "machine load row label" })`System`}
          value={platform.arch === "other" ? os : `${os} ${platform.arch}`}
        />
      ) : null}
      {uptimeSeconds === undefined ? null : (
        <TextRow
          label={gt({ context: "machine load row label" })`Uptime`}
          value={formatDuration(uptimeSeconds * 1_000, m)}
        />
      )}
    </div>
  );
}

function FillRow({
  label,
  free,
  total,
}: {
  readonly label: string;
  readonly free: number;
  readonly total: number;
}) {
  const gt = useGT();
  const used = total - free;
  const percent = percentUsed(used, total);
  return (
    <UsageRow
      label={label}
      fill={percent}
      tone={meterTone(percent)}
      muted
      value={`${percent}% · ${formatBytes(used)} / ${formatBytes(total)}`}
      tooltip={gt`${{ free: formatBytes(free) }} free of ${{ total: formatBytes(total) }}`}
    />
  );
}

function TextRow({ label, value }: { readonly label: string; readonly value: string }) {
  return (
    <div className="col-span-3 grid h-6 grid-cols-subgrid items-center px-2.5">
      <span className="truncate text-muted-foreground">{label}</span>
      <span className="col-span-2 overflow-hidden text-end font-medium text-ellipsis whitespace-pre text-foreground/80 tabular-nums">
        {value}
      </span>
    </div>
  );
}
