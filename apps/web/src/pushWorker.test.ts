import * as NodeVM from "node:vm";

import { afterEach, expect, it, vi } from "vite-plus/test";

import script from "../public/push-worker.js?raw";

const alert = {
  kind: "completed",
  title: "Port the cart totals",
  tag: "tag",
  at: 1_000,
  environmentId: "laptop",
  threadId: "thread:1",
};
const thread = { environmentId: "laptop", threadId: "thread:1" };

function startWorker(
  windows: ReadonlyArray<{ readonly url?: string; readonly showing?: boolean }>,
  parameters = "",
) {
  const listeners = new Map<string, (event: unknown) => void>();
  const clients = windows.map(({ url = "https://t3.example/", showing }) => ({
    url,
    focus: vi.fn(),
    postMessage: vi.fn((_message: unknown, [port]: ReadonlyArray<MessagePort>) => {
      if (showing !== undefined) port?.postMessage(showing);
    }),
  }));
  const openWindow = vi.fn();
  const showNotification = vi.fn();
  const self = {
    location: { href: `https://t3.example/push-worker.js?completed=Fertig&silent=${parameters}` },
    clients: { matchAll: async () => clients, openWindow },
    registration: { showNotification },
    addEventListener: (type: string, listener: (event: unknown) => void) =>
      listeners.set(type, listener),
  };
  NodeVM.runInNewContext(script, { self, MessageChannel, setTimeout, URL });
  const dispatch = async (type: string, event: Record<string, unknown>) => {
    let work: unknown;
    listeners.get(type)?.({ ...event, waitUntil: (promise: unknown) => (work = promise) });
    await work;
  };
  return {
    clients,
    openWindow,
    showNotification,
    push: (message: object) => dispatch("push", { data: { json: () => message } }),
    tap: () => dispatch("notificationclick", { notification: { close: vi.fn(), data: thread } }),
  };
}

afterEach(() => {
  vi.useRealTimers();
});

it("shows a pushed alert in the app's language and replaces the thread's earlier one", async () => {
  const worker = startWorker([]);
  await worker.push(alert);
  expect(worker.showNotification).toHaveBeenCalledExactlyOnceWith(
    "Fertig",
    expect.objectContaining({
      body: "Port the cart totals",
      tag: "tag",
      renotify: true,
      silent: true,
      timestamp: 1_000,
      data: { ...thread, at: 1_000 },
    }),
  );
});

it("leaves an alert to a window that shows the machine, except for a test", async () => {
  const worker = startWorker([{ showing: false }, { showing: true }]);
  await worker.push(alert);
  expect(worker.clients[0]!.postMessage).toHaveBeenCalledWith(
    { type: "is-showing", environmentId: "laptop" },
    [expect.anything()],
  );
  expect(worker.showNotification).not.toHaveBeenCalled();
  await worker.push({ ...alert, kind: "test" });
  expect(worker.showNotification).toHaveBeenCalledOnce();
});

it("shows an alert no open window can show", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout"] });
  const worker = startWorker([{ showing: false }, { url: "https://t3.example/report.pdf" }]);
  const shown = worker.push(alert);
  await vi.advanceTimersByTimeAsync(1_000);
  await shown;
  expect(worker.showNotification).toHaveBeenCalledOnce();
});

it("shows every alert where the browser drops subscriptions that stay silent", async () => {
  const worker = startWorker([{ showing: true }], "&always-show=");
  await worker.push(alert);
  expect(worker.showNotification).toHaveBeenCalledOnce();
});

it("opens the tapped thread in the window that has it, any open window, or a new one", async () => {
  const other = { url: "https://t3.example/settings/general" };
  const showing = { url: "https://t3.example/laptop/thread%3A1" };

  const both = startWorker([other, showing]);
  await both.tap();
  expect(both.clients[1]!.focus).toHaveBeenCalledOnce();
  expect(both.clients[0]!.focus).not.toHaveBeenCalled();

  const elsewhere = startWorker([other]);
  await elsewhere.tap();
  expect(elsewhere.clients[0]!.postMessage).toHaveBeenCalledWith(
    { type: "open-thread", ...thread },
    [],
  );
  expect(elsewhere.openWindow).not.toHaveBeenCalled();

  const closed = startWorker([]);
  await closed.tap();
  expect(closed.openWindow).toHaveBeenCalledWith("/laptop/thread%3A1");
});
