import { percentOf, summarizeHostStorage } from "@t3tools/client-runtime/host-storage";
import type {
  HostPressure,
  HostPressureLevel,
  HostResourcesSnapshot,
} from "@t3tools/contracts/resourceTelemetry";

const NEARLY_FULL_PERCENT = 90;

const isShort = (percent: number, level: HostPressureLevel = "none") =>
  level !== "none" || percent >= NEARLY_FULL_PERCENT;

export const percentUsed = (used: number, total: number) =>
  total > 0 ? percentOf(used / total) : 0;

export function machineLoad(snapshot: HostResourcesSnapshot, pressure: HostPressure | undefined) {
  const { cpuUtilization, availableMemoryBytes, totalMemoryBytes } = snapshot;
  const memoryPercent = percentUsed(totalMemoryBytes - availableMemoryBytes, totalMemoryBytes);
  const storage = summarizeHostStorage(snapshot);
  const listsPrimary =
    storage?.primarySource === "disks" || storage?.disks.some(({ isT3Storage }) => isT3Storage);
  const disks =
    storage === null
      ? []
      : listsPrimary
        ? storage.disks
        : [{ ...storage.primary, mount: "", displayName: "", isT3Storage: true }, ...storage.disks];
  const diskPercent = disks.length > 0 ? Math.max(...disks.map((disk) => disk.usedPercent)) : null;
  return {
    snapshot,
    cpuPercent: cpuUtilization === null ? null : percentOf(cpuUtilization),
    memoryPercent,
    disks,
    diskPercent,
    short:
      isShort(memoryPercent, pressure?.memory) ||
      (diskPercent !== null && isShort(diskPercent, pressure?.disk)),
  } as const;
}
