import {
  CALM_HOST_PRESSURE,
  type HostResourcesSnapshot,
} from "@t3tools/contracts/resourceTelemetry";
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
      diskPercent: 40,
      short: false,
    });
  });

  it("runs short when memory or any disk is 90 percent full", () => {
    expect(machineLoad(snapshot({ availableMemoryBytes: 3 * GB }), undefined).short).toBe(true);
    const disks = [
      { mount: "/", freeBytes: 600 * GB, totalBytes: 1000 * GB, isT3Storage: true },
      { mount: "/data", freeBytes: 50 * GB, totalBytes: 1000 * GB },
    ];
    expect(machineLoad(snapshot({ disks }), undefined)).toMatchObject({
      diskPercent: 95,
      short: true,
    });
  });

  it("runs short when the server reports pressure before anything is full", () => {
    const load = (pressure: object) =>
      machineLoad(snapshot(), { ...CALM_HOST_PRESSURE, ...pressure });
    expect(load({ memory: "severe" }).short).toBe(true);
    expect(load({ disk: "elevated" }).short).toBe(true);
    expect(load({ cpu: "severe" }).short).toBe(false);
  });

  it("keeps the volume of T3's data when no listed disk is that volume", () => {
    const load = machineLoad(
      snapshot({ disks: [{ mount: "/data", freeBytes: 900 * GB, totalBytes: 1000 * GB }] }),
      undefined,
    );
    expect(load.disks.map(({ usedPercent }) => usedPercent)).toEqual([40, 10]);
  });
});
