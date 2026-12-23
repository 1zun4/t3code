import type { HostPressure, HostPressureLevel, HostResourcesSnapshot } from "@t3tools/contracts";

import { percentOf, summarizeHostStorage } from "../../chat/ThreadDetailsMachineLoad.logic";
import type { UsageTone } from "../../chat/ThreadDetailsUsage";

const NEARLY_FULL_PERCENT = 90;

const pressureTone = (level: HostPressureLevel | undefined): UsageTone =>
  level === "severe" ? "error" : level === "elevated" ? "warning" : null;

export const fillTone = (percent: number, level?: HostPressureLevel) =>
  pressureTone(level) ?? (percent >= NEARLY_FULL_PERCENT ? "warning" : null);

export const percentUsed = (used: number, total: number) =>
  total > 0 ? percentOf(used / total) : 0;

export function machineLoad(snapshot: HostResourcesSnapshot, pressure: HostPressure | undefined) {
  const { cpuUtilization, availableMemoryBytes, totalMemoryBytes } = snapshot;
  const memoryPercent = percentUsed(totalMemoryBytes - availableMemoryBytes, totalMemoryBytes);
  const storage = summarizeHostStorage(snapshot);
  const listsPrimary =
    storage?.primarySource === "disks" || storage?.disks.some(({ isT3Storage }) => isT3Storage);
  const disks = (
    storage === null
      ? []
      : listsPrimary
        ? storage.disks
        : [{ ...storage.primary, mount: "", displayName: "", isT3Storage: true }, ...storage.disks]
  ).map((disk) => ({
    ...disk,
    tone: fillTone(disk.usedPercent, disk.isT3Storage ? pressure?.disk : undefined),
  }));
  const diskPercent = disks.length > 0 ? Math.max(...disks.map((disk) => disk.usedPercent)) : null;
  return {
    snapshot,
    cpuPercent: cpuUtilization === null ? null : percentOf(cpuUtilization),
    cpuTone: pressureTone(pressure?.cpu),
    memoryPercent,
    memoryTone: fillTone(memoryPercent, pressure?.memory),
    disks,
    diskPercent,
    diskTone: diskPercent === null ? null : fillTone(diskPercent, pressure?.disk),
  } as const;
}
