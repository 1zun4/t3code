import { CALM_HOST_PRESSURE, type HostResourcesSnapshot } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { machineLoad } from "./machineLoad.logic";

const GB = 1024 ** 3;

const snapshot = (overrides: Partial<HostResourcesSnapshot> = {}): HostResourcesSnapshot => ({
  sampledAt: 0,
  cpuUtilization: 0.12,
  cpuCount: 16,
  availableMemoryBytes: 16 * GB,
  totalMemoryBytes: 32 * GB,
  diskFreeBytes: 600 * GB,
  diskTotalBytes: 1000 * GB,
  disks: [{ mount: "/", freeBytes: 600 * GB, totalBytes: 1000 * GB, isT3Storage: true }],
  ...overrides,
});

describe("machineLoad", () => {
  it("is calm while nothing is nearly full", () => {
    expect(machineLoad(snapshot(), CALM_HOST_PRESSURE)).toMatchObject({
      cpuPercent: 12,
      memoryPercent: 50,
      memoryTone: null,
      diskPercent: 40,
      diskTone: null,
    });
  });

  it("warns about memory and about any disk from 90 percent", () => {
    const load = machineLoad(
      snapshot({
        availableMemoryBytes: 3 * GB,
        disks: [
          { mount: "/", freeBytes: 600 * GB, totalBytes: 1000 * GB, isT3Storage: true },
          { mount: "/data", freeBytes: 50 * GB, totalBytes: 1000 * GB },
        ],
      }),
      undefined,
    );
    expect(load).toMatchObject({ memoryTone: "warning", diskPercent: 95, diskTone: "warning" });
  });

  it("follows the pressure the server reports before anything is full", () => {
    const load = machineLoad(snapshot(), {
      ...CALM_HOST_PRESSURE,
      memory: "severe",
      disk: "elevated",
    });
    expect(load).toMatchObject({ cpuTone: null, memoryTone: "error", diskTone: "warning" });
    expect(load.disks.map(({ tone }) => tone)).toEqual(["warning"]);
  });

  it("keeps the volume of T3's data when no listed disk is that volume", () => {
    const load = machineLoad(
      snapshot({ disks: [{ mount: "/data", freeBytes: 900 * GB, totalBytes: 1000 * GB }] }),
      undefined,
    );
    expect(load.disks.map(({ usedPercent }) => usedPercent)).toEqual([40, 10]);
  });
});
