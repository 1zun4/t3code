import type { AnyRouter } from "@tanstack/react-router";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { WebPushError } from "@t3tools/contracts/webPush";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { expect, it, vi } from "vite-plus/test";

import { stubGlobal } from "../test/render";
import { environmentCatalog } from "./connection/catalog";
import { persistClientSettingsPatch } from "./hooks/useSettings";
import { environmentPresentations } from "./state/presentation";
import { environmentShell } from "./state/shell";
import { webPushEnvironment } from "./state/webPush";
import { startWebPush, webPushStatesAtom } from "./webPush";

const server = EnvironmentId.make("server");
const laptop = EnvironmentId.make("laptop");
const older = EnvironmentId.make("older");
const applicationServerKey = "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIg";

it("keeps every machine's subscription in step with the setting and with what was seen", async () => {
  await using stack = new AsyncDisposableStack();
  stack.use(stubGlobal("Notification", { permission: "granted" }));
  stack.use(vi.spyOn(document, "hasFocus").mockReturnValue(true));
  const removed = await navigator.serviceWorker.register("/push-worker.js", {
    scope: "/push/removed/",
  });

  const subscription = {
    unsubscribe: vi.fn(async () => true),
    toJSON: () => ({
      endpoint: "https://push.example.com/1",
      keys: { p256dh: "key", auth: "auth" },
    }),
  };
  const subscribe = stack.use(
    vi.spyOn(PushManager.prototype, "subscribe").mockResolvedValue(subscription as never),
  );
  stack.use(
    vi.spyOn(PushManager.prototype, "getSubscription").mockResolvedValue(subscription as never),
  );
  stack.use(
    vi
      .spyOn(webPushEnvironment.publicKey, "run")
      .mockImplementation((_registry, { environmentId }) =>
        environmentId === server
          ? Effect.succeed({ publicKey: applicationServerKey })
          : (Effect.fail(new WebPushError({ reason: "storage" })) as never),
      ),
  );
  const save = stack.use(
    vi.spyOn(webPushEnvironment.setSubscription, "run").mockReturnValue(Effect.void as never),
  );
  const saved = () => save.mock.calls.map(([, input]) => input);
  const update = stack.use(vi.spyOn(ServiceWorkerRegistration.prototype, "update"));

  const config = (webPush?: boolean) => ({ environment: { capabilities: { webPush } } });
  const threads = [
    { id: "answered-elsewhere", lastVisitedAt: DateTime.makeUnsafe(2_000) },
    { id: "waiting", lastVisitedAt: DateTime.makeUnsafe(500) },
    { id: "open", lastVisitedAt: null },
  ];
  const registry = AtomRegistry.make({
    initialValues: [
      [
        environmentPresentations.serverConfigsAtom,
        new Map([
          [server, config(true)],
          [laptop, config(true)],
          [older, config()],
        ]),
      ],
      [environmentCatalog.sessionGenerationAtom(server), 1],
      [environmentCatalog.sessionGenerationAtom(laptop), 1],
      [environmentCatalog.sessionGenerationAtom(older), 1],
      [
        environmentCatalog.catalogAtom,
        AsyncResult.success({
          isReady: true,
          entries: new Map(
            [server, laptop, older].map((environmentId) => [
              environmentId,
              { enabled: true, target: { _tag: "PrimaryConnectionTarget", label: environmentId } },
            ]),
          ),
        }),
        { skipInitialRun: true },
      ],
      [
        environmentShell.stateAtom(server),
        AsyncResult.success({ status: "live", snapshot: Option.some({ threads }) }),
        { skipInitialRun: true },
      ],
    ],
  });
  stack.defer(() => registry.dispose());
  registry.mount(environmentShell.stateAtom(server));
  const router = {
    state: { matches: [{ params: { environmentId: server, threadId: "open" } }] },
    subscribe: () => () => undefined,
  } as unknown as AnyRouter;

  await persistClientSettingsPatch({
    pushNotificationsEnabled: true,
    notificationMode: "notifications",
  });
  stack.defer(() => persistClientSettingsPatch(DEFAULT_CLIENT_SETTINGS));
  startWebPush(registry, router);

  await vi.waitFor(() =>
    expect(registry.get(webPushStatesAtom)).toEqual(
      new Map([
        [server, "subscribed"],
        [laptop, "server-refused"],
        [older, "unsupported"],
      ]),
    ),
  );
  expect(subscribe).toHaveBeenCalledExactlyOnceWith({
    userVisibleOnly: true,
    applicationServerKey,
  });
  expect(saved()).toEqual([
    {
      environmentId: server,
      input: {
        subscription: {
          endpoint: "https://push.example.com/1",
          p256dh: "key",
          auth: "auth",
          notifyOnCompletion: true,
        },
      },
    },
  ]);
  const worker = await navigator.serviceWorker.getRegistration("/push/server/");
  expect(new URL(worker!.scope).pathname).toBe("/push/server/");
  expect(update.mock.contexts).toEqual([worker]);
  expect(await navigator.serviceWorker.getRegistrations()).not.toContain(removed);

  const { port1, port2 } = new MessageChannel();
  const answer = new Promise((resolve) => {
    port1.onmessage = ({ data }) => resolve(data);
  });
  navigator.serviceWorker.dispatchEvent(
    new MessageEvent("message", {
      data: { type: "is-showing", environmentId: server },
      ports: [port2],
    }),
  );
  expect(await answer).toBe(true);

  const shown = ["answered-elsewhere", "waiting", "open", "deleted"].map((threadId) => ({
    data: { environmentId: server, threadId, at: 1_000 },
    close: vi.fn(),
  }));
  stack.use(
    vi
      .spyOn(ServiceWorkerRegistration.prototype, "getNotifications")
      .mockResolvedValue(shown as never),
  );
  window.dispatchEvent(new Event("focus"));
  await vi.waitFor(() => expect(shown[3]!.close).toHaveBeenCalled());
  expect(shown.map(({ close }) => close.mock.calls.length)).toEqual([1, 0, 1, 1]);

  subscription.unsubscribe.mockClear();
  await persistClientSettingsPatch({ pushNotificationsEnabled: false });
  await vi.waitFor(() => expect(registry.get(webPushStatesAtom)).toEqual(new Map()));
  await vi.waitFor(() =>
    expect(saved().at(-1)).toEqual({ environmentId: server, input: { subscription: null } }),
  );
  expect(subscription.unsubscribe).toHaveBeenCalledOnce();
  await worker!.unregister();
});
