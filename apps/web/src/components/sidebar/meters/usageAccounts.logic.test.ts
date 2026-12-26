import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";

import {
  collectUsageAccounts,
  identifyAccounts,
  isStale,
  usageWindows,
  windowMinutes,
} from "./usageAccounts.logic";

const NOW = Date.parse("2026-09-03T12:00:00.000Z");
const at = (minutes: number) => new Date(NOW + minutes * 60_000).toISOString();

const session = (usedPercent: number): ServerProviderUsageWindow => ({
  id: "five_hour",
  kind: "session",
  label: "Session",
  usedPercent,
  resetsAt: at(120),
});
const weekly = (usedPercent: number): ServerProviderUsageWindow => ({
  id: "seven_day",
  kind: "weekly",
  label: "Weekly",
  usedPercent,
  resetsAt: at(3_000),
});

function provider(
  driver: string,
  instanceId: string,
  overrides: Partial<ServerProvider> = {},
): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make(instanceId),
    driver: ProviderDriverKind.make(driver),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: at(0),
    models: [],
    slashCommands: [],
    skills: [],
    ...overrides,
  };
}

const limits = (...windows: ServerProviderUsageWindow[]) => ({ checkedAt: at(0), windows });

const machines = (providers: Record<string, ServerProvider[]>) =>
  new Map(
    Object.entries(providers).map(([label, list]) => [
      EnvironmentId.make(label),
      { entry: { target: { label } }, serverConfig: { providers: list } },
    ]),
  );

const read = (driver: string, ...windows: ServerProviderUsageWindow[]) => {
  const { accounts } = collectUsageAccounts(
    machines({ studio: [provider(driver, driver, { usageLimits: limits(...windows) })] }),
  );
  return usageWindows(accounts[0]!, NOW);
};

describe("collectUsageAccounts", () => {
  const signedIn = provider("claudeAgent", "work", {
    auth: { status: "authenticated", email: "nova@example.com" },
    usageLimits: limits(session(40)),
  });
  const signedOut = provider("claudeAgent", "work", { auth: { status: "unauthenticated" } });
  const unreadable = provider("claudeAgent", "claudeAgent", {
    auth: { status: "authenticated", email: "nova@example.com" },
    usageLimits: { ...limits(), unavailable: { reason: "probeFailed" } },
  });
  const byDefault = (account: ServerProvider) => ({
    ...account,
    instanceId: ProviderInstanceId.make("claudeAgent"),
  });

  it("lists an account signed in on several machines once", () => {
    const { accounts } = collectUsageAccounts(
      machines({ studio: [signedIn], server: [byDefault(signedIn)] }),
    );
    expect(accounts.map(({ environments }) => environments.map(({ label }) => label))).toEqual([
      ["studio", "server"],
    ]);
  });

  it.each<[string, Record<string, ServerProvider[]>, [string, string[]][]]>([
    ["shown from another machine", { studio: [signedIn], laptop: [signedOut, unreadable] }, []],
    [
      "signed out on every machine",
      { studio: [signedOut, { ...signedOut, enabled: false }], server: [signedOut] },
      [["claudeAgent:work", ["studio", "server"]]],
    ],
    [
      "in a default instance, which can hold another account on every machine",
      { studio: [byDefault(signedIn)], server: [byDefault(signedOut)] },
      [["claudeAgent:claudeAgent", ["server"]]],
    ],
    [
      "of an agent without limits",
      { studio: [provider("pi", "pi", { auth: { status: "unauthenticated" } })] },
      [],
    ],
  ])("lists what it cannot read once: %s", (_name, providers, expected) => {
    const { unread } = collectUsageAccounts(machines(providers));
    expect(
      unread.map(({ key, environments }) => [key, environments.map(({ label }) => label)]),
    ).toEqual(expected);
  });

  it("leaves out an unreadable account that a hub reads", () => {
    const [[studio, presentation] = []] = machines({ studio: [unreadable] });
    const hub = {
      id: UsageLimitSourceId.make("hub"),
      kind: "cliproxy" as const,
      label: "hub",
      checkedAt: at(0),
      accounts: [
        {
          id: "nova",
          driver: unreadable.driver,
          email: "Nova@example.com",
          usageLimits: limits(session(40)),
        },
      ],
    };
    const { accounts, unread } = collectUsageAccounts(
      new Map([
        [
          studio!,
          {
            ...presentation!,
            serverConfig: { ...presentation!.serverConfig, usageLimitSources: [hub] },
          },
        ],
      ]),
    );
    expect([accounts.length, unread]).toEqual([1, []]);
  });
});

it("tells accounts of one provider apart where their names are cut", () => {
  const names = [
    ["claudeAgent", "Claude (nova@example.com)"],
    ["claudeAgent", "Claude (admin@atlas.example)"],
    ["antigravity", "Antigravity (nova.lane.atlas.me@example.com)"],
    ["antigravity", "Antigravity (nova.lane.atlas.business@example.com)"],
    ["codex", "Codex"],
    ["codex", "Codex"],
  ] as const;
  const identities = identifyAccounts(
    names.map(([driver, displayName], index) => ({
      key: String(index),
      driver: ProviderDriverKind.make(driver),
      displayName,
      accentColor: undefined,
    })),
  );
  expect(
    identities.map(({ shortName, badge, sharesName }) => [shortName, badge, sharesName]),
  ).toEqual([
    ["nova@example.com", undefined, false],
    ["admin@atlas.example", undefined, false],
    ["nova.lane.atlas.me@example.com", "ME", false],
    ["nova.lane.atlas.business@example.com", "BE", false],
    ["Codex", undefined, true],
    ["Codex", undefined, true],
  ]);
});

describe("usageWindows", () => {
  it("names the fullest window", () => {
    const [quota] = read("claudeAgent", session(30), weekly(80)).quotas;
    expect([quota?.session?.id, quota?.period?.id]).toEqual(["five_hour", "seven_day"]);
    expect(quota?.fullest).toBe(quota?.period);
  });

  it.each([
    [
      "a limit of one model",
      { id: "seven_day_opus", kind: "weekly", label: "Opus", usedPercent: 100 },
    ],
    [
      "extra spending",
      { id: "monthly_spend", kind: "monthly", label: "Monthly spend", usedPercent: 100 },
    ],
  ] as const)("does not let %s stand for the account", (_name, extra) => {
    const { all, quotas } = read("claudeAgent", session(30), weekly(20), extra);
    expect(all).toHaveLength(3);
    expect(quotas.map(({ period, fullest }) => [period?.id, fullest.id])).toEqual([
      ["seven_day", "five_hour"],
    ]);
  });

  it("keeps quotas that are metered apart in lines of their own", () => {
    const { quotas } = read(
      "antigravity",
      { ...session(0), id: "gemini-5h" },
      { ...weekly(5), id: "gemini-weekly" },
      { ...session(100), id: "3p-5h", label: "Claude and GPT session" },
      { ...weekly(41), id: "3p-weekly", label: "Claude and GPT weekly" },
    );
    expect(quotas.map((quota) => [quota.session?.usedPercent, quota.period?.usedPercent])).toEqual([
      [0, 5],
      [100, 41],
    ]);
  });

  it("counts a window as unused once its reset has passed", () => {
    const [quota] = read(
      "codex",
      { ...session(100), id: "primary", resetsAt: at(-60) },
      { ...weekly(40), id: "secondary" },
    ).quotas;
    expect([quota?.session?.usedPercent, quota?.period?.usedPercent]).toEqual([0, 40]);
  });
});

it.each<[string, string, ServerProviderUsageWindow[], number[]]>([
  [
    "the provider does not say so",
    "opencode",
    [
      { ...session(0), windowDurationMins: 300 },
      { id: "go_monthly", kind: "monthly", label: "Go monthly", usedPercent: 92 },
    ],
    [300, 43_200],
  ],
  [
    "the window is a numbered slot",
    "codex",
    [
      { ...session(40), id: "primary", windowDurationMins: 300 },
      { ...weekly(20), id: "secondary", windowDurationMins: 10_080 },
    ],
    [300, 10_080],
  ],
  [
    "another window blocks it",
    "codex",
    [
      { ...session(40), id: "primary", windowDurationMins: 300 },
      { ...weekly(100), id: "secondary", windowDurationMins: 10_080 },
    ],
    [300, 10_080],
  ],
])("knows how long a window is when %s", (_name, driver, windows, expected) => {
  const { accounts } = collectUsageAccounts(
    machines({ studio: [provider(driver, driver, { usageLimits: limits(...windows) })] }),
  );
  const { all } = usageWindows(accounts[0]!, NOW);
  expect(all.map((window) => windowMinutes(accounts[0]!, window))).toEqual(expected);
});

it("calls limits stale once two checks in a row were missed", () => {
  const { accounts } = collectUsageAccounts(
    machines({ studio: [provider("codex", "codex", { usageLimits: limits(session(10)) })] }),
  );
  expect(isStale(accounts[0]!, NOW + 20 * 60_000)).toBe(false);
  expect(isStale(accounts[0]!, NOW + 31 * 60_000)).toBe(true);
});
