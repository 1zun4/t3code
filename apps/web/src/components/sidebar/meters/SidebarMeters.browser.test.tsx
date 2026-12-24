import { RegistryContext } from "@effect/atom-react";
import { BearerConnectionTarget } from "@t3tools/client-runtime/connection";
import type {
  EnvironmentConnectionSummary,
  EnvironmentPresentationWithProviders,
} from "@t3tools/client-runtime/state/presentation";
import {
  CALM_HOST_PRESSURE,
  EnvironmentId,
  type HostResourcesSnapshot,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { fakeTimers, render } from "../../../../test/render";
import {
  environmentHidesHostResourcesAtom,
  environmentHostPressureAtom,
  environmentPresentations,
  environmentSummaries,
} from "../../../state/presentation";
import { serverEnvironment } from "../../../state/server";
import { SidebarProvider, SidebarTrigger } from "../../ui/sidebar";
import { SidebarMeters } from "./SidebarMeters";

const GB = 1024 ** 3;
const NOW = Date.parse("2026-09-03T12:00:00.000Z");

const account = (
  displayName: string,
  email: string,
  session: number,
  weekly: number,
): ServerProvider => ({
  instanceId: ProviderInstanceId.make(displayName),
  driver: ProviderDriverKind.make("claudeAgent"),
  displayName,
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated", email },
  checkedAt: "2026-09-03T11:59:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
  usageLimits: {
    checkedAt: "2026-09-03T11:59:00.000Z",
    windows: [
      {
        id: "five_hour",
        kind: "session",
        label: "Session",
        usedPercent: session,
        resetsAt: "2026-09-03T14:30:00.000Z",
        windowDurationMins: 300,
      },
      { id: "seven_day", kind: "weekly", label: "Weekly", usedPercent: weekly },
    ],
  },
});

const load = (cpu: number, memory: number, disk: number): HostResourcesSnapshot => ({
  sampledAt: NOW,
  cpuUtilization: cpu / 100,
  cpuCount: 8,
  availableMemoryBytes: 32 * GB * (1 - memory / 100),
  totalMemoryBytes: 32 * GB,
  disks: [{ mount: "/", freeBytes: 100 * GB * (1 - disk / 100), totalBytes: 100 * GB }],
});

async function setup({ hidesServerLoad = false } = {}) {
  const stack = new AsyncDisposableStack();
  const { innerWidth, innerHeight } = window;
  stack.defer(() => page.viewport(innerWidth, innerHeight));
  await page.viewport(1280, 800);
  stack.defer(() => localStorage.clear());
  stack.use(fakeTimers({ now: NOW, shouldAdvanceTime: true }));
  const connections = Atom.make<
    Record<
      string,
      Pick<EnvironmentConnectionSummary, "connectionState" | "connectionError" | "awaitingApproval">
    >
  >({
    studio: { connectionState: "connected", connectionError: null },
    server: { connectionState: "connected", connectionError: null },
    laptop: { connectionState: "reconnecting", connectionError: "Code 42", awaitingApproval: true },
  }).pipe(Atom.keepAlive);
  const providers: readonly ServerProvider[] = [
    account("Personal", "nova@example.com", 58, 39),
    account("Work", "nova@atlas.example", 100, 62),
  ];
  stack.use(vi.spyOn(environmentSummaries, "environmentsAtom", "get")).mockReturnValue(
    Atom.make((get) =>
      Object.entries(get(connections)).map(([label, connection]) => ({
        environmentId: EnvironmentId.make(label),
        environmentLabel: label,
        displayUrl: "",
        isRelayManaged: false,
        isEnabled: true,
        isPinned: false,
        connectionErrorTraceId: null,
        ...connection,
      })),
    ),
  );
  stack
    .use(vi.spyOn(environmentPresentations, "presentationsWithProvidersAtom", "get"))
    .mockReturnValue(
      Atom.make(
        new Map(
          ["studio", "server", "laptop"].map((label) => {
            const environmentId = EnvironmentId.make(label);
            const target = new BearerConnectionTarget({
              environmentId,
              label,
              connectionId: label,
            });
            const presentation = { entry: { target }, serverConfig: { providers } };
            return [environmentId, presentation as EnvironmentPresentationWithProviders];
          }),
        ),
      ),
    );
  const registry = AtomRegistry.make({
    initialValues: [
      Atom.initialValue(
        environmentHidesHostResourcesAtom(EnvironmentId.make("server")),
        hidesServerLoad,
      ),
      Atom.initialValue(
        environmentHostPressureAtom,
        new Map([[EnvironmentId.make("server"), { ...CALM_HOST_PRESSURE, memory: "elevated" }]]),
      ),
    ],
  });
  stack.defer(() => registry.dispose());
  const serverLoad = Atom.make<AsyncResult.AsyncResult<HostResourcesSnapshot, Error>>(
    AsyncResult.success(load(78, 92, 40)),
  ).pipe(Atom.keepAlive);
  const watched = new Set<string>();
  const loads = Atom.family((label: string) =>
    Atom.make((get) => {
      watched.add(label);
      get.addFinalizer(() => watched.delete(label));
      return label === "server" ? get(serverLoad) : AsyncResult.success(load(23, 36, 71));
    }),
  );
  stack
    .use(vi.spyOn(serverEnvironment, "liveHostResources"))
    .mockImplementation(({ environmentId }) => loads(environmentId));
  return {
    watched,
    setServerLoad: (next: Atom.Type<typeof serverLoad>) => registry.set(serverLoad, next),
    dropServer: () =>
      registry.set(connections, {
        ...registry.get(connections),
        server: { connectionState: "reconnecting", connectionError: "Connection refused" },
      }),
    meters: (
      <RegistryContext value={registry}>
        <SidebarProvider>
          <SidebarTrigger />
          <div className="fixed bottom-0 w-64">
            <SidebarMeters />
          </div>
        </SidebarProvider>
      </RegistryContext>
    ),
    [Symbol.asyncDispose]: () => stack.disposeAsync(),
  };
}

describe("SidebarMeters", () => {
  it("lists each account and machine once and opens the limits", async () => {
    await using test = await setup();
    await using screen = await render(test.meters);
    await expect.element(screen.getByText("92%")).toBeVisible();
    const rows = screen.getByRole("listitem").elements();
    expect(rows.map((row) => row.firstElementChild?.getAttribute("aria-label"))).toEqual([
      "Personal. Session: 58% used, resets in 2h 30m. Weekly: 39% used. Signed in: studio, server, laptop",
      "Work. Session: 100% used, resets in 2h 30m. Weekly: 62% used. Signed in: studio, server, laptop",
      "studio. CPU: 23%. Memory: 36%. Disk: 71%",
      "server. CPU: 78%. Memory: 92%. Disk: 40%",
      "laptop. Waiting for approval",
    ]);
    expect(rows.map((row) => row.textContent)).toEqual([
      "Personal↻ 2h 30m5h58%7d39%",
      "Work↻ 2h 30m5h100%7d62%",
      "studioCPU23%RAM36%Disk71%",
      "serverCPU78%RAM92%Disk40%",
      "laptopWaiting for approval",
    ]);
    await screen.getByRole("link", { name: /^Work/ }).click();
    expect(screen.router!.state.location.pathname).toBe("/usage");
  });

  it("reads the load of machines only while their rows can be seen", async () => {
    await using test = await setup();
    await using screen = await render(test.meters);
    await expect.element(screen.getByText("92%")).toBeVisible();
    expect([...test.watched]).toEqual(["studio", "server"]);

    const sidebar = screen.getByRole("button", { name: "Toggle Sidebar" });
    await sidebar.click();
    await vi.waitFor(() => expect(test.watched.size).toBe(0));
    await expect.element(screen.getByText("92%")).toBeInTheDocument();
    await sidebar.click();
    await vi.waitFor(() => expect(test.watched.size).toBe(2));

    let visibility: DocumentVisibilityState = "hidden";
    using _visibility = vi
      .spyOn(document, "visibilityState", "get")
      .mockImplementation(() => visibility);
    document.dispatchEvent(new Event("visibilitychange"));
    await vi.waitFor(() => expect(test.watched.size).toBe(0));
    visibility = "visible";
    document.dispatchEvent(new Event("visibilitychange"));
    await vi.waitFor(() => expect(test.watched.size).toBe(2));

    const header = screen.getByRole("button", { name: /^Machines/ });
    await header.click();
    await vi.waitFor(() => expect(test.watched.size).toBe(0));
    await expect.element(header).toHaveAccessibleName("Machines Warning");
    await screen.rerender(<div key="reload">{test.meters}</div>);
    await expect.element(header).toHaveAttribute("aria-expanded", "false");
  });

  it("keeps the last load while an answer is missing, but not once the machine is gone", async () => {
    await using test = await setup();
    await using screen = await render(test.meters);
    const server = screen.getByRole("button", { name: /^server/ });
    const memory = screen.getByText("92%");
    await expect.element(memory).toBeVisible();
    test.setServerLoad(AsyncResult.fail(new Error("Timed out")));
    await expect.element(server).toHaveAccessibleName(/Memory: 92%.*Unavailable$/);
    await expect.element(memory).toBeVisible();
    test.dropServer();
    await expect.element(server).toHaveAccessibleName("server. Offline");
    await expect.element(memory).not.toBeInTheDocument();
  });

  it("shows no load for a machine whose agents run elsewhere", async () => {
    await using test = await setup({ hidesServerLoad: true });
    await using screen = await render(test.meters);
    await expect.element(screen.getByText("23%")).toBeVisible();
    await expect
      .element(screen.getByRole("button", { name: /^server/ }))
      .toHaveAccessibleName("server");
    expect([...test.watched]).toEqual(["studio"]);
  });

  it("keeps open details inside the window when the first load arrives", async () => {
    await using test = await setup();
    test.setServerLoad(AsyncResult.initial());
    await using screen = await render(test.meters);
    await screen.getByRole("button", { name: /^server/ }).click();
    const details = page.getByRole("dialog");
    await expect.element(details).toBeVisible();
    test.setServerLoad(AsyncResult.success(load(78, 92, 40)));
    await expect.element(details.getByText("92% · 29.4 GB / 32.0 GB")).toBeVisible();
    await expect
      .poll(() => details.element().getBoundingClientRect().bottom)
      .toBeLessThanOrEqual(window.innerHeight);
  });

  it("leaves out a part that is turned off", async () => {
    await using test = await setup();
    localStorage.setItem("t3code:sidebar:hidden-meters", JSON.stringify(["usage"]));
    await using screen = await render(test.meters);
    await expect.element(screen.getByRole("region", { name: "Machines" })).toBeVisible();
    await expect.element(screen.getByRole("region", { name: "Usage" })).not.toBeInTheDocument();
    localStorage.setItem("t3code:sidebar:hidden-meters", JSON.stringify(["machines"]));
    await screen.rerender(<div key="reload">{test.meters}</div>);
    await expect.element(screen.getByRole("region", { name: "Usage" })).toBeVisible();
    await expect.element(screen.getByRole("region", { name: "Machines" })).not.toBeInTheDocument();
  });
});
