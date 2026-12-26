import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { resolveThreadAlertKinds } from "@t3tools/client-runtime/state/thread-alert-kinds";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { WebPushSubscription } from "@t3tools/contracts/webPush";
import type { AnyRouter } from "@tanstack/react-router";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { getMessages, msg, onLocaleChange } from "gt-react";

import { environmentCatalog } from "./connection/catalog";
import {
  getClientSettings,
  getClientSettingsHydratedSnapshot,
  subscribeClientSettings,
  subscribeClientSettingsHydration,
} from "./hooks/useSettings";
import {
  environmentPresentations,
  environmentSummaries,
  environmentUnreachableAtom,
} from "./state/presentation";
import { environmentShell } from "./state/shell";
import { webPushEnvironment } from "./state/webPush";
import { hasDesktopNotifications, hasNotificationSound } from "./threadNotifications";

type WebPushState = "subscribed" | "unsupported" | "browser-refused" | "server-refused";

export const webPushStatesAtom = Atom.make<ReadonlyMap<EnvironmentId, WebPushState>>(
  new Map(),
).pipe(Atom.keepAlive, Atom.withLabel("web-push-states"));

const connectedEnvironmentsAtom = Atom.make((get) => {
  const connected = new Map<EnvironmentId, { generation: number; supported: boolean }>();
  for (const [environmentId, config] of get(environmentPresentations.serverConfigsAtom)) {
    const generation = get(environmentCatalog.sessionGenerationAtom(environmentId));
    if (generation === 0) continue;
    const supported = config.environment.capabilities.webPush === true;
    connected.set(environmentId, { generation, supported });
  }
  return connected;
}).pipe(Atom.withLabel("web-push-connected-environments"));

const liveEnvironmentsAtom = Atom.make((get) =>
  get(environmentSummaries.environmentIdsAtom)
    .filter((environmentId) => get(environmentShell.statusAtom(environmentId)) === "live")
    .join(" "),
).pipe(Atom.withLabel("web-push-live-environments"));

export const isWebPushSupported = () =>
  window.desktopBridge === undefined &&
  window.isSecureContext &&
  "serviceWorker" in navigator &&
  "PushManager" in window;

export const webPushAllowedAtom = Atom.make((get) => {
  if (!isWebPushSupported()) return false;
  void navigator.permissions
    .query({ name: "notifications" })
    .then((status) => {
      const read = () => get.setSelf(Notification.permission === "granted");
      status.addEventListener("change", read);
      get.addFinalizer(() => status.removeEventListener("change", read));
    })
    .catch(() => undefined);
  return Notification.permission === "granted";
}).pipe(Atom.keepAlive, Atom.withLabel("web-push-allowed"));

const isAppInUse = () => document.visibilityState === "visible" && document.hasFocus();

export const leavesAlertToPush = (
  registry: AtomRegistry.AtomRegistry,
  environmentId: EnvironmentId,
) => !isAppInUse() && registry.get(webPushStatesAtom).get(environmentId) === "subscribed";

const workerScope = (environmentId: EnvironmentId) =>
  new URL(`/push/${encodeURIComponent(environmentId)}/`, window.location.origin).href;

async function pushWorkerUrl(): Promise<string> {
  const m = await getMessages();
  const parameters = new URLSearchParams({
    waiting_for_approval: m(msg("Approval needed")),
    waiting_for_input: m(msg("Input needed")),
    completed: m(msg("Thread completed")),
    failed: m(msg("Thread failed")),
    limited: m(msg("Usage limit reached")),
    test: m(msg("Push notification")),
  });
  if (!hasNotificationSound(getClientSettings().notificationMode)) parameters.set("silent", "");
  if (navigator.vendor === "Apple Computer, Inc.") parameters.set("always-show", "");
  return `/push-worker.js?${parameters}`;
}

async function registerPushWorker(
  environmentId: EnvironmentId,
): Promise<ServiceWorkerRegistration> {
  const registration = await navigator.serviceWorker.register(await pushWorkerUrl(), {
    scope: workerScope(environmentId),
  });
  const worker = registration.installing ?? registration.waiting;
  if (registration.active === null && worker !== null) {
    await new Promise<void>((activated) => {
      worker.addEventListener("statechange", () => {
        if (worker.state === "activated" || worker.state === "redundant") activated();
      });
    });
  }
  return registration;
}

async function pushWorkers(): Promise<ReadonlyMap<EnvironmentId, ServiceWorkerRegistration>> {
  const registrations = await navigator.serviceWorker.getRegistrations();
  return new Map(
    registrations.flatMap((registration) => {
      const [, folder, environment] = new URL(registration.scope).pathname.split("/");
      return folder === "push" && environment
        ? [[EnvironmentId.make(decodeURIComponent(environment)), registration] as const]
        : [];
    }),
  );
}

async function subscribeBrowser(
  environmentId: EnvironmentId,
  applicationServerKey: string,
): Promise<PushSubscription> {
  const registration = await registerPushWorker(environmentId);
  void registration.update().catch(() => undefined);
  const { pushManager } = registration;
  const options = { userVisibleOnly: true, applicationServerKey };
  try {
    return await pushManager.subscribe(options);
  } catch (error) {
    const subscribedWithOtherKey = await pushManager.getSubscription();
    if (subscribedWithOtherKey === null) throw error;
    await subscribedWithOtherKey.unsubscribe();
    return pushManager.subscribe(options);
  }
}

export async function showThreadNotification(
  { environmentId, threadId }: ScopedThreadRef,
  title: string,
  options: NotificationOptions & { readonly tag: string },
): Promise<Notification | undefined> {
  const registration = await registerPushWorker(environmentId);
  await registration.showNotification(title, {
    icon: "/icon-192x192.png",
    badge: "/notification-badge.png",
    data: { environmentId, threadId },
    ...options,
  });
  return (await registration.getNotifications({ tag: options.tag }))[0];
}

export function startWebPush(registry: AtomRegistry.AtomRegistry, router: AnyRouter): void {
  if (!isWebPushSupported()) return;
  const synced = new Map<EnvironmentId, string>();

  const setState = (environmentId: EnvironmentId, state: WebPushState | null) =>
    registry.update(webPushStatesAtom, (current) => {
      const next = new Map(current);
      if (state === null) next.delete(environmentId);
      else next.set(environmentId, state);
      return next;
    });

  const saveSubscription = async (
    environmentId: EnvironmentId,
    subscription: WebPushSubscription | null,
  ) => {
    const saved = await runAtomCommand(
      registry,
      webPushEnvironment.setSubscription,
      { environmentId, input: { subscription } },
      { reportFailure: false },
    );
    return saved._tag === "Success";
  };

  const subscribe = async (environmentId: EnvironmentId): Promise<WebPushState> => {
    const key = await runAtomCommand(
      registry,
      webPushEnvironment.publicKey,
      { environmentId, input: {} },
      { reportFailure: false },
    );
    if (key._tag === "Failure") return "server-refused";
    const subscription = await subscribeBrowser(environmentId, key.value.publicKey).catch(
      () => null,
    );
    if (subscription === null) return "browser-refused";
    const { endpoint, keys } = subscription.toJSON();
    const saved = await saveSubscription(environmentId, {
      endpoint: endpoint ?? "",
      p256dh: keys?.p256dh ?? "",
      auth: keys?.auth ?? "",
      notifyOnCompletion: resolveThreadAlertKinds(getClientSettings().notificationsOnlyWhenNeeded)
        .notifyOnCompletion,
    });
    return saved ? "subscribed" : "server-refused";
  };

  const syncEnvironments = async () => {
    if (!getClientSettingsHydratedSnapshot()) return;
    const settings = getClientSettings();
    const enabled =
      settings.pushNotificationsEnabled &&
      hasDesktopNotifications(settings.notificationMode) &&
      Notification.permission === "granted";
    const connected = registry.get(connectedEnvironmentsAtom);
    for (const [environmentId, worker] of await pushWorkers()) {
      const unreachable = registry.get(environmentUnreachableAtom(environmentId));
      if (enabled && !unreachable) continue;
      synced.delete(environmentId);
      setState(environmentId, null);
      const subscription = await worker.pushManager.getSubscription();
      await subscription?.unsubscribe();
      if (subscription && connected.has(environmentId)) {
        await saveSubscription(environmentId, null);
      }
      if (unreachable) await worker.unregister();
    }
    if (!enabled) return registry.set(webPushStatesAtom, new Map());
    const workerUrl = await pushWorkerUrl();
    await Promise.all(
      Array.from(connected, async ([environmentId, { generation, supported }]) => {
        const wanted = `${generation} ${settings.notificationsOnlyWhenNeeded} ${workerUrl}`;
        if (synced.get(environmentId) === wanted) return;
        const state = supported ? await subscribe(environmentId) : "unsupported";
        setState(environmentId, state);
        if (state === "subscribed") synced.set(environmentId, wanted);
      }),
    );
  };

  let syncing = Promise.resolve();
  const sync = () => {
    syncing = syncing.then(syncEnvironments).catch(() => undefined);
  };
  registry.subscribe(webPushAllowedAtom, sync, { immediate: true });
  registry.subscribe(connectedEnvironmentsAtom, sync, { immediate: true });
  registry.subscribe(environmentCatalog.catalogValueAtom, sync);
  subscribeClientSettings(sync);
  subscribeClientSettingsHydration(sync);
  onLocaleChange(sync);

  const closeSeenNotifications = async () => {
    const open = (isAppInUse() ? router.state.matches.at(-1)?.params : undefined) as
      | Partial<ScopedThreadRef>
      | undefined;
    for (const [environmentId, worker] of await pushWorkers()) {
      const { snapshot, status } = registry.get(environmentShell.stateValueAtom(environmentId));
      if (status !== "live" || Option.isNone(snapshot)) continue;
      const lastVisits = new Map(
        snapshot.value.threads.map((thread) => [thread.id, thread.lastVisitedAt] as const),
      );
      for (const notification of await worker.getNotifications()) {
        const { threadId, at } = notification.data ?? {};
        if (threadId === null) continue;
        const lastVisit = lastVisits.get(threadId);
        if (
          !lastVisits.has(threadId) ||
          (open?.environmentId === environmentId && open.threadId === threadId) ||
          (lastVisit != null && DateTime.toEpochMillis(lastVisit) > at)
        ) {
          notification.close();
        }
      }
    }
  };
  const closeSeen = () => void closeSeenNotifications().catch(() => undefined);
  registry.subscribe(liveEnvironmentsAtom, closeSeen, { immediate: true });
  router.subscribe("onResolved", closeSeen);
  window.addEventListener("focus", closeSeen);

  navigator.serviceWorker.addEventListener("message", ({ data, ports }) => {
    if (data?.type === "is-showing") {
      const { status } = registry.get(environmentShell.stateValueAtom(data.environmentId));
      ports[0]?.postMessage(isAppInUse() && status === "live");
    }
    if (data?.type === "open-thread" && data.threadId !== null) {
      void router.navigate({
        to: "/$environmentId/$threadId",
        params: { environmentId: data.environmentId, threadId: data.threadId },
      });
    }
  });
}
