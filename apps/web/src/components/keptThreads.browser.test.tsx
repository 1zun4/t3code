import { RegistryContext } from "@effect/atom-react";
import { AuthAccessWriteScope, AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  KeptThreadError,
  type KeptMachine,
  type KeptThread,
  type KeptThreadsOverview,
} from "@t3tools/contracts/keptThread";
import type { PeerLinkSummary } from "@t3tools/contracts/peerLink";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { environmentCatalog } from "~/connection/catalog";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { keptThreadEnvironment } from "~/state/keptThreads";
import { peerLinkEnvironment } from "~/state/peerLinks";
import { environmentPresentations, environmentSummaries } from "~/state/presentation";
import { serverEnvironment } from "~/state/server";
import { environmentSession } from "~/state/session";
import { environmentThreadShells } from "~/state/threads";
import { render } from "../../test/render";
import { OpenKeptThreadButton } from "./chat/OpenKeptThreadButton";
import {
  threadHandoffSendBlockReason,
  useThreadHandoffBannerItem,
} from "./chat/ThreadHandoffBanner";
import { ConfirmDialogHost } from "./ConfirmDialogHost";
import { KeptThreadsSettings } from "./settings/KeptThreadsSettings";
import { LinkedEnvironmentsSettings } from "./settings/LinkedEnvironmentsSettings";
import { MainServerMenu, UnlinkedMainServer, useCopying } from "./settings/MainServerSettings";
import { toastManager } from "./ui/toast";

const desktop = EnvironmentId.make("desktop");
const server = EnvironmentId.make("server");
const threadId = ThreadId.make("notes");
const opened = { threadId: ThreadId.make("opened"), projectId: ProjectId.make("project") };
const noon = DateTime.makeUnsafe("2026-12-20T12:00:00.000Z");
const ago = (minutes: number) => DateTime.subtract(noon, { minutes });

const machine: KeptMachine = {
  environmentId: desktop,
  label: "desktop",
  lastContactAt: ago(14),
  away: true,
  threadCount: 3,
  problem: null,
};
const kept: KeptThread = {
  threadId,
  title: "Sort notes by season",
  projectTitle: "field-notes",
  lastActivityAt: ago(12),
  copiedAt: ago(11),
  folderCopiedAt: null,
  openedAs: null,
  problem: null,
};

interface State {
  readonly copying?: KeptThreadsOverview["copying"];
  readonly machines?: ReadonlyArray<KeptMachine>;
  readonly threads?: ReadonlyArray<KeptThread>;
  readonly keptThreads?: boolean;
  readonly mainServer?: EnvironmentId;
  readonly permitted?: boolean;
  readonly links?: ReadonlyArray<PeerLinkSummary>;
}

const linkTo = (access: PeerLinkSummary["access"]): PeerLinkSummary => ({
  environmentId: server,
  label: "server",
  urls: [],
  access,
  linkedAt: ago(60),
  expiresAt: ago(-60),
  lastReachedAt: null,
  lastError: null,
  status: "reachable",
});

async function show(ui: ReactNode, state: State) {
  await using stack = new AsyncDisposableStack();
  const presentation = (label: EnvironmentId) => ({
    entry: { target: { _tag: "PrimaryConnectionTarget", label }, enabled: true },
    connection: { phase: "connected", error: null, traceId: null },
    serverConfig: {
      environment: { capabilities: { keptThreads: state.keptThreads ?? true } },
      settings: { mainServer: state.mainServer ?? null },
    },
  });
  const presentations = new Map([[server, presentation(server)]]);
  const seeded = { skipInitialRun: true };
  const answer = { environmentId: server, input: {} };
  const list = AsyncResult.success({ threads: state.threads ?? [] });
  const overview = AsyncResult.success({
    copying: state.copying ?? null,
    machines: state.machines ?? [],
  });
  const session = AsyncResult.success({
    authenticated: true,
    scopes: (state.permitted ?? true) ? [AuthAccessWriteScope, AuthOrchestrationOperateScope] : [],
  });
  const openedShell = environmentThreadShells.threadShellAtom({
    environmentId: server,
    threadId: opened.threadId,
  });
  const links = peerLinkEnvironment.list({ environmentId: desktop, input: {} });
  const registry = AtomRegistry.make({
    initialValues: [
      [
        environmentCatalog.catalogAtom,
        AsyncResult.success({ isReady: true, entries: new Map() }),
        seeded,
      ],
      [environmentCatalog.networkStatusAtom, AsyncResult.success("online"), seeded],
      [environmentPresentations.presentationsAtom, presentations, seeded],
      [environmentPresentations.presentationAtom(desktop), presentation(desktop), seeded],
      [environmentSummaries.machineByIdAtom, new Map(), seeded],
      [environmentSummaries.connectedEnvironmentIdsAtom, [server], seeded],
      [environmentSession.sessionStateAtom(desktop), session, seeded],
      [environmentSession.sessionStateAtom(server), session, seeded],
      [keptThreadEnvironment.overview(answer), overview, seeded],
      [keptThreadEnvironment.overview({ ...answer, environmentId: desktop }), overview, seeded],
      ...[{ environmentId: desktop }, { environmentId: desktop, threadId }].map(
        (input) =>
          [keptThreadEnvironment.list({ environmentId: server, input }), list, seeded] as const,
      ),
      [openedShell, {}, seeded],
      [links, AsyncResult.success({ links: state.links ?? [] }), seeded],
    ],
  });
  stack.defer(() => registry.dispose());
  registry.mount(openedShell);
  stack.use(vi.spyOn(appAtomRegistry, "get").mockImplementation((atom) => registry.get(atom)));
  stack.use(vi.spyOn(registry, "refresh").mockReturnValue());
  const open = stack.use(
    vi.spyOn(keptThreadEnvironment.open, "run").mockReturnValue(Effect.succeed(opened)),
  );
  const remove = stack.use(
    vi.spyOn(keptThreadEnvironment.remove, "run").mockReturnValue(Effect.succeed({})),
  );
  const save = stack.use(
    vi.spyOn(serverEnvironment.updateSettings, "run").mockReturnValue(Effect.never),
  );
  const screen = stack.use(
    await render(<RegistryContext.Provider value={registry}>{ui}</RegistryContext.Provider>),
  );
  const screens = stack.move();
  return {
    screen,
    open,
    remove,
    path: () => screen.router?.latestLocation.pathname,
    saved: () => save.mock.calls.map(([, request]) => request.input.patch),
    [Symbol.asyncDispose]: () => screens.disposeAsync(),
  };
}

describe("threads kept on the main server", () => {
  it("opens the chosen copy once and goes to the thread it became", async () => {
    await using app = await show(<KeptThreadsSettings />, { machines: [machine], threads: [kept] });
    const reply = Promise.withResolvers<typeof opened>();
    app.open.mockReturnValue(Effect.promise(() => reply.promise));
    await expect.element(page.getByText(/^Away since/)).toBeVisible();
    await page.getByRole("button", { name: "Open its threads (3)" }).click();

    await userEvent.dblClick(page.getByRole("button", { name: /Sort notes by season/ }));
    await expect.element(page.getByText("Opening…").first()).toBeVisible();
    expect(app.open.mock.calls.map(([, request]) => request)).toEqual([
      { environmentId: server, input: { environmentId: desktop, threadId } },
    ]);

    reply.resolve(opened);
    await vi.waitFor(() => expect(app.path()).toBe("/server/opened"));
  });

  it("goes straight to a copy that is open", async () => {
    await using app = await show(<KeptThreadsSettings />, {
      machines: [machine],
      threads: [
        {
          ...kept,
          threadId: ThreadId.make("profile"),
          title: "Elevation profile",
        },
        {
          ...kept,
          threadId: ThreadId.make("import"),
          title: "Import notes",
          openedAs: ThreadId.make("imported"),
        },
        { ...kept, folderCopiedAt: ago(300) },
      ],
    });
    await page.getByRole("button", { name: "Open its threads (3)" }).click();
    await expect.element(page.getByText(/^Copied \d+d ago, its files \d+d ago$/)).toBeVisible();
    await page.getByRole("button", { name: /Import notes/ }).click();

    await vi.waitFor(() => expect(app.path()).toBe("/server/imported"));
    expect(app.open).not.toHaveBeenCalled();
  });

  it("opens a copy that could not go on by itself, and says why it could not", async () => {
    await using app = await show(<KeptThreadsSettings />, {
      machines: [machine],
      threads: [{ ...kept, problem: "Its provider is not set up on server." }],
    });
    await page.getByRole("button", { name: "Open its threads (3)" }).click();
    await page.getByRole("button", { name: /Its provider is not set up on server\./ }).click();
    await vi.waitFor(() => expect(app.path()).toBe("/server/opened"));
  });

  it("finds a thread among hundreds by its title or project", async () => {
    await using app = await show(<KeptThreadsSettings />, {
      machines: [machine],
      threads: [
        ...Array.from({ length: 800 }, (_, index) => ({
          ...kept,
          threadId: ThreadId.make(`review-${index}`),
          title: `Weekly review ${index}`,
        })),
        {
          ...kept,
          threadId: ThreadId.make("tiles"),
          title: "Offline tiles",
          projectTitle: "trail-map",
          lastActivityAt: ago(9_000),
          openedAs: ThreadId.make("tiles"),
        },
      ],
    });
    await page.getByRole("button", { name: "Open its threads (3)" }).click();
    const search = page.getByRole("searchbox", { name: "Search threads" });
    await expect.element(search).toHaveFocus();
    const rows = page.getByRole("dialog").getByRole("button", { name: /Copied|Already opened/ });
    await expect.element(rows.first()).toBeVisible();
    expect(rows.elements().length).toBeLessThan(50);

    await userEvent.keyboard("nothing like it");
    await expect.element(page.getByText("No threads found")).toBeVisible();
    await userEvent.keyboard("{Escape}");
    await expect.element(search).toHaveValue("");

    await userEvent.keyboard("trail");
    await expect.element(rows).toHaveLength(1);
    await rows.click();
    await vi.waitFor(() => expect(app.path()).toBe("/server/tiles"));
  });

  it("deletes the copies of a lost machine once that is confirmed, or says why not", async () => {
    await using app = await show(
      <>
        <KeptThreadsSettings />
        <ConfirmDialogHost />
      </>,
      { machines: [{ ...machine, canDelete: true, problem: "Its access was revoked." }] },
    );
    app.remove.mockReturnValueOnce(Effect.fail(new KeptThreadError({ message: "Disk error." })));
    for (const says of ["Disk error.", "Its access was revoked."]) {
      await page.getByRole("button", { name: "More actions for desktop" }).click();
      await page.getByRole("menuitem", { name: "Delete its copies" }).click();
      const question = page.getByRole("alertdialog");
      await expect.element(question.getByText(/they are gone for good/)).toBeVisible();
      await question.getByRole("button", { name: "Confirm" }).click();
      await expect.element(page.getByText(says)).toBeVisible();
    }
    expect(app.remove.mock.calls.map(([, request]) => request)).toEqual(
      Array.from({ length: 2 }, () => ({
        environmentId: server,
        input: { environmentId: desktop },
      })),
    );
  });

  it("shows nothing from a server that keeps no threads", async () => {
    await using app = await show(<KeptThreadsSettings />, {
      machines: [machine],
      keptThreads: false,
    });
    expect(app.screen.container.textContent).toBe("");
  });
});

describe("main server", () => {
  function Linked({ access }: { readonly access: PeerLinkSummary["access"] }) {
    const link = linkTo(access);
    const copying = useCopying(desktop, link);
    return (
      <>
        <p>{copying === null ? "not the main server" : copying.text}</p>
        <MainServerMenu environmentId={desktop} link={link} />
        <UnlinkedMainServer environmentId={desktop} linkedIds={[server]} />
        <ConfirmDialogHost />
      </>
    );
  }

  it.each([
    {
      choice: "Use as main server",
      access: "full-access" as const,
      saves: server,
      warns: /including uncommitted changes and \.env files/,
    },
    {
      choice: "Stop using as main server",
      access: "read-only" as const,
      mainServer: server,
      saves: null,
      warns: "server deletes its copies of the threads on desktop.",
    },
  ])("$choice from the menu of a link", async ({ choice, access, saves, warns, ...state }) => {
    await using app = await show(<Linked access={access} />, state);
    await page.getByRole("button", { name: "More actions for server" }).click();
    await page.getByRole("menuitem", { name: choice }).click();
    const question = page.getByRole("alertdialog");
    await expect.element(question.getByText(warns)).toBeVisible();
    expect(app.saved()).toEqual([]);
    await question.getByRole("button", { name: "Confirm" }).click();
    await vi.waitFor(() => expect(app.saved()).toEqual([{ mainServer: saves }]));
  });

  it.each([
    { name: "a limited link", access: "approval-required" as const },
    { name: "a session that may not change it", access: "full-access" as const, permitted: false },
    { name: "an older T3 Code", access: "full-access" as const, keptThreads: false },
  ])("is not offered for $name", async ({ name: _, access, ...state }) => {
    await using app = await show(<Linked access={access} />, state);
    await expect.element(app.screen.getByText("not the main server")).toBeVisible();
    expect(app.screen.getByRole("button").elements()).toHaveLength(0);
  });

  it.each([
    { copiedAt: ago(2), remaining: 0, problem: null, says: /Everything copied \d+d ago/ },
    { copiedAt: ago(2), remaining: 1, problem: null, says: /1 thread left to copy/ },
    { copiedAt: ago(2), remaining: 3, problem: "server is full.", says: /server is full\./ },
    { copiedAt: null, remaining: 0, problem: null, says: /Nothing copied yet/ },
  ])("says how copying stands: $says", async ({ says, ...copying }) => {
    await using app = await show(<Linked access="full-access" />, { mainServer: server, copying });
    await expect.element(app.screen.getByText(says)).toBeVisible();
  });

  it.each([
    { problem: null, says: "Full access · Reachable" },
    { problem: "server did not answer.", says: "Full access · No answer" },
  ])("shows a link last seen away as it is, when copying says $problem", async (row) => {
    const link = { ...linkTo("full-access"), expiresAt: DateTime.add(noon, { years: 10 }) };
    await using app = await show(
      <LinkedEnvironmentsSettings
        environmentId={desktop}
        environmentLabel={null}
        isSearchTarget={false}
      />,
      {
        mainServer: server,
        permitted: false,
        links: [{ ...link, status: "unreachable", lastError: "No answer" }],
        copying: { copiedAt: ago(2), remaining: 0, problem: row.problem },
      },
    );
    await expect.element(app.screen.getByText(row.says)).toBeVisible();
  });

  it("can still be dropped once its link is gone", async () => {
    await using app = await show(<Linked access="full-access" />, {
      mainServer: EnvironmentId.make("gone"),
    });
    await expect
      .element(app.screen.getByText("Not linked, so nothing is copied there."))
      .toBeVisible();
    await app.screen.getByRole("button", { name: "Stop using as main server" }).click();
    await vi.waitFor(() => expect(app.saved()).toEqual([{ mainServer: null }]));
  });
});

describe("a thread whose machine is away", () => {
  const button = <OpenKeptThreadButton threadRef={{ environmentId: desktop, threadId }} />;

  it("says why its copy did not open, and can try again", async () => {
    await using app = await show(button, {
      threads: [{ ...kept, problem: "Its provider is not set up on server." }],
    });
    using toast = vi.spyOn(toastManager, "add");
    app.open.mockReturnValueOnce(Effect.fail(new KeptThreadError({ message: "desktop answers." })));
    const openIt = app.screen.getByRole("button", { name: "Open on server" });
    await openIt.click();
    await vi.waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ type: "error", description: "desktop answers." }),
      ),
    );
    await openIt.click();
    await vi.waitFor(() => expect(app.path()).toBe("/server/opened"));
  });

  it.each([
    { name: "without a copy", threads: [] },
    { name: "for the copy of another thread", threads: [{ ...kept, threadId: opened.threadId }] },
    { name: "to a session that may not open it", threads: [kept], permitted: false },
    { name: "on an older T3 Code", threads: [kept], keptThreads: false },
  ])("offers nothing $name", async ({ name: _, ...state }) => {
    await using app = await show(button, state);
    expect(app.screen.container.textContent).toBe("");
  });
});

describe("a held thread", () => {
  const shell = {
    environmentId: desktop,
    id: threadId,
    handoff: {
      state: "departing" as const,
      held: true as const,
      handoffId: "hold",
      environmentId: server,
      label: "server",
    },
  };
  const moving = {
    ...shell,
    handoff: { ...shell.handoff, confirmingImport: true as const },
  };
  function Notice(props: { readonly shell: typeof shell }) {
    const item = useThreadHandoffBannerItem(props.shell);
    return (
      <p>
        {item?.title}: {item?.description}
      </p>
    );
  }

  it.each([
    {
      name: "says where it may go on",
      held: shell,
      notice:
        "May be running on server: server may have continued this thread after this machine shut down. This clears up when server answers; send a message to continue here instead.",
    },
    {
      name: "is still on its way when a move waits for its answer",
      held: moving,
      notice: "Moving to server…: Sending a message keeps it here instead.",
    },
  ])("keeps the composer open and $name", async ({ held, notice }) => {
    await using app = await show(<Notice shell={held} />, {});
    await expect.element(app.screen.getByText(notice)).toBeVisible();
    expect(threadHandoffSendBlockReason(held)).toBeNull();
  });
});
