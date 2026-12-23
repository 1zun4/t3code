const { searchParams } = new URL(self.location.href);

const openWindows = () => self.clients.matchAll({ type: "window", includeUncontrolled: true });

const threadPath = ({ environmentId, threadId }) =>
  threadId === null ? "/" : `/${encodeURIComponent(environmentId)}/${encodeURIComponent(threadId)}`;

const isShowing = (client, environmentId) =>
  new Promise((answer) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = ({ data }) => answer(data);
    setTimeout(answer, 1_000, false);
    client.postMessage({ type: "is-showing", environmentId }, [port2]);
  });

async function showAlert({ kind, title, tag, at, environmentId, threadId }) {
  if (kind !== "test" && !searchParams.has("always-show")) {
    const windows = await openWindows();
    const showing = await Promise.all(windows.map((client) => isShowing(client, environmentId)));
    if (showing.includes(true)) return;
  }
  const heading = searchParams.get(kind);
  await self.registration.showNotification(heading ?? title, {
    ...(heading === null ? {} : { body: title }),
    tag,
    renotify: true,
    silent: searchParams.has("silent"),
    timestamp: at,
    icon: "/icon-192x192.png",
    badge: "/notification-badge.png",
    data: { environmentId, threadId, at },
  });
}

async function openThread(thread) {
  const path = threadPath(thread);
  const windows = await openWindows();
  const client = windows.find(({ url }) => new URL(url).pathname === path) ?? windows[0];
  if (client === undefined) return self.clients.openWindow(path);
  await client.focus();
  client.postMessage({ type: "open-thread", ...thread }, []);
}

self.addEventListener("push", (event) => event.waitUntil(showAlert(event.data.json())));

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  event.waitUntil(openThread(event.notification.data));
});
