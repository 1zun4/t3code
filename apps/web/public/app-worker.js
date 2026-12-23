const isAppFile = (pathname) =>
  pathname.startsWith("/assets/") || pathname === "/apple-touch-icon.png";

const nameOf = (file) => file.replace(/-[\w-]{8}\.\w+$/, "");

addEventListener("install", () => skipWaiting());

addEventListener("message", (event) => event.waitUntil(storeRelease(event.data)));

addEventListener("fetch", (event) => {
  const { request } = event;
  const { origin, pathname } = new URL(request.url);
  if (origin !== location.origin) return;
  if (pathname === "/share" && request.method === "POST") {
    event.respondWith(holdShare(event));
  } else if (pathname === "/share" && request.mode !== "navigate") {
    event.respondWith(takeShare(event.clientId));
  } else if (request.method !== "GET") {
    return;
  } else if (isAppFile(pathname)) {
    event.respondWith(
      caches.match(request, { ignoreVary: true }).then((file) => file ?? fetch(request)),
    );
  } else if (
    request.destination === "document" &&
    !/^\/(api|oauth|\.well-known|ws|mcp|__t3code)(\/|$)/.test(pathname)
  ) {
    event.respondWith(openPage(event));
  }
});

async function openPage(event) {
  const network = fetch(event.request);
  const answer = await Promise.race([
    network,
    new Promise((giveUp) => setTimeout(giveUp, 3_000)),
  ]).catch(() => undefined);
  if (answer?.status < 500) return answer;
  const page = await caches.match("/");
  if (!page) return network;
  event.waitUntil(network.then(storeLateRelease).catch(() => undefined));
  return page;
}

async function storeLateRelease(answer) {
  const entry = /<script type="module"[^>]* src="([^"]+)"/.exec(await answer.text())?.[1];
  if (entry) await storeRelease({ entry, files: [] });
}

async function storeRelease({ entry, files }) {
  const name = `t3code-shell:${entry}`;
  const stored = await filesIn(name);
  const others = (await caches.keys()).filter(
    (other) => other.startsWith("t3code-shell:") && other !== name,
  );
  const complete = stored.has("/");
  const wanted = files.filter(isAppFile);
  if (complete && others.length === 0 && wanted.every((file) => stored.has(file))) return;

  const page = await fetch("/");
  const html = await page.text();
  if (!html.includes(entry)) return;
  if (!complete) {
    const used = (await Promise.all(others.map(filesIn))).flatMap((other) => [...other]);
    wanted.push("/apple-touch-icon.png", ...(await filesOfRelease(new Set(used.map(nameOf)))));
  }
  const release = await caches.open(name);
  await Promise.all(
    [...new Set(wanted)]
      .filter((file) => !stored.has(file))
      .map(async (file) => {
        const answer = await fetch(file);
        if (!answer.ok || answer.headers.get("Content-Type")?.startsWith("text/html")) {
          throw new Error(`The server no longer has ${file}.`);
        }
        await release.put(file, answer);
      }),
  );
  await release.put("/", new Response(html.replace("<html", "<html data-stored"), page));
  for (const other of others) await caches.delete(other);
}

async function filesIn(name) {
  const requests = await (await caches.open(name)).keys();
  return new Set(requests.map(({ url }) => new URL(url).pathname));
}

async function filesOfRelease(usedNames) {
  const manifest = await (await fetch("/.vite/manifest.json")).json();
  const files = new Set();
  const add = (key) => {
    const { file, css = [], imports = [] } = manifest[key];
    if (files.has(`/${file}`)) return;
    for (const path of [file, ...css]) files.add(`/${path}`);
    imports.forEach(add);
  };
  for (const [key, { file, isDynamicEntry }] of Object.entries(manifest)) {
    const isOwnCode = isDynamicEntry && /^src\/(?!i18n\/)(?!.*Electron)/.test(key);
    if (key === "index.html" || isOwnCode || usedNames.has(nameOf(`/${file}`))) add(key);
  }
  return files;
}

async function holdShare({ request, resultingClientId }) {
  await caches.delete("t3code-share");
  const held = await caches.open("t3code-share");
  await held.put(
    `/share/${resultingClientId}`,
    new Response(await request.blob(), {
      headers: { "Content-Type": request.headers.get("Content-Type") },
    }),
  );
  return Response.redirect(location.origin, 303);
}

async function takeShare(clientId) {
  const content = await caches.match(`/share/${clientId}`);
  if (!content) return new Response();
  await caches.delete("t3code-share");
  return content;
}
