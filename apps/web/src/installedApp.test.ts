import { DEV_PROXIED_PATH_PREFIXES } from "@t3tools/shared/devProxy";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import appWorker from "../public/app-worker.js?raw";

const ORIGIN = "https://machine.example.com";

type Requested = string | { readonly url: string };

function serve(release: string) {
  const lazy = (name: string) => ({ file: `assets/${name}-${release}.js`, isDynamicEntry: true });
  const files: Record<string, string> = {
    "/": `<html lang="en"><script type="module" crossorigin src="/assets/index-${release}.js"></script></html>`,
    "/.vite/manifest.json": JSON.stringify({
      "index.html": { file: `assets/index-${release}.js`, dynamicImports: ["src/main.tsx"] },
      "_dialog.js": { file: `assets/dialog-${release}.js`, css: [`assets/dialog-${release}.css`] },
      "src/main.tsx": lazy("main"),
      "src/routes/settings.tsx": { ...lazy("settings"), imports: ["_dialog.js"] },
      "src/components/DiffPanel.tsx": lazy("DiffPanel"),
      "src/components/clerk/ElectronManagedAuthShell.tsx": lazy("ElectronManagedAuthShell"),
      "src/components/device/phone.glb": { file: `assets/phone-${release}.glb` },
      "src/i18n/translations/de.json": lazy("de"),
      "src/i18n/translations/fr.json": lazy("fr"),
    }),
  };
  return async (requested: Requested) => {
    const { pathname } = new URL(typeof requested === "string" ? requested : requested.url, ORIGIN);
    const file = files[pathname] ?? (pathname.includes(release) ? pathname : undefined);
    if (pathname.endsWith(".png")) return new Response("image");
    return file === undefined || pathname === "/"
      ? new Response(files["/"], { headers: { "Content-Type": "text/html" } })
      : new Response(file);
  };
}

function startWorker(
  initialNetwork: (requested: Requested) => Promise<Response>,
  stores = new Map<string, Map<string, Response>>(),
) {
  const server = { network: initialNetwork };
  const network = (requested: Requested) => server.network(requested);
  const keyOf = (requested: Requested) =>
    new URL(typeof requested === "string" ? requested : requested.url, ORIGIN).href;
  const caches = {
    open: async (name: string) => {
      const files = stores.get(name) ?? new Map<string, Response>();
      stores.set(name, files);
      return {
        keys: async () => [...files.keys()].map((url) => ({ url })),
        put: async (path: string, response: Response) => void files.set(keyOf(path), response),
      };
    },
    keys: async () => [...stores.keys()],
    delete: async (name: string) => stores.delete(name),
    match: async (requested: Requested) =>
      [...stores.values()]
        .map((files) => files.get(keyOf(requested)))
        .find(Boolean)
        ?.clone(),
  };
  const listeners = new Map<string, (event: unknown) => void>();
  new Function("addEventListener", "skipWaiting", "location", "caches", "fetch", appWorker)(
    (type: string, listener: (event: unknown) => void) => listeners.set(type, listener),
    () => {},
    { origin: ORIGIN },
    caches,
    network,
  );

  let work: Promise<unknown> = Promise.resolve();
  const waitUntil = (next: Promise<unknown>) => void (work = next);
  const request = (path: string, init: object = {}, client: object = {}) => {
    let answer: Promise<Response> | undefined;
    listeners.get("fetch")!({
      ...client,
      request: { url: new URL(path, ORIGIN).href, method: "GET", mode: "cors", ...init },
      respondWith: (response: Promise<Response>) => void (answer = Promise.resolve(response)),
      waitUntil,
    });
    return answer;
  };
  return {
    server,
    caches,
    request,
    settled: () => work,
    open: (path: string) => request(path, { mode: "navigate", destination: "document" }),
    store: async (release: string, files: ReadonlyArray<string>) => {
      listeners.get("message")!({
        data: { entry: `/assets/index-${release}.js`, files },
        waitUntil,
      });
      await work;
    },
    stored: () =>
      [...stores.values()].flatMap((files) =>
        [...files.keys()].map((url) => new URL(url).pathname),
      ),
  };
}

const unreachable = () => Promise.reject(new TypeError("Failed to fetch"));

describe("startInstalledApp", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  });

  it.each([
    { where: "an installed app", registrations: 1 },
    { where: "a browser tab", standalone: false, registrations: 0 },
    { where: "a tab next to the app", standalone: false, controller: {}, registrations: 1 },
    { where: "the dev server", production: false, registrations: 0 },
    { where: "a built dev server", channel: "dev", registrations: 0 },
    { where: "the desktop app", desktop: { desktopBridge: {} }, registrations: 0 },
  ])(
    "registers the service worker $registrations times in $where",
    async ({
      standalone = true,
      production = true,
      channel = "",
      desktop = {},
      controller = null,
      registrations,
    }) => {
      vi.resetModules();
      vi.stubEnv("PROD", production);
      vi.stubEnv("VITE_RELEASE_CHANNEL", channel);
      vi.stubGlobal("window", {
        ...desktop,
        matchMedia: () => ({ matches: standalone }),
        addEventListener: () => {},
      });
      vi.stubGlobal("document", { querySelector: () => null, addEventListener: () => {} });
      vi.stubGlobal(
        "PerformanceObserver",
        class {
          observe() {}
        },
      );
      const register = vi.fn(async () => {});
      vi.stubGlobal("navigator", {
        serviceWorker: { controller, register, ready: Promise.resolve({ active: null }) },
        storage: { persist: async () => true },
      });
      const { startInstalledApp } = await import("./installedApp");
      startInstalledApp();
      expect(register).toHaveBeenCalledTimes(registrations);
    },
  );
});

describe("app-worker.js", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("keeps the app's own code, the files a page used, and nothing the server answered", async () => {
    const worker = startWorker(serve("aaaaaaaa"));
    await worker.store("aaaaaaaa", [
      "/assets/index-aaaaaaaa.js",
      "/assets/de-aaaaaaaa.js",
      "/api/auth/session",
      "/.well-known/t3/environment",
      "/api/assets/signed-token/screenshot.png",
    ]);
    expect(worker.stored().toSorted()).toEqual([
      "/",
      "/apple-touch-icon.png",
      "/assets/DiffPanel-aaaaaaaa.js",
      "/assets/de-aaaaaaaa.js",
      "/assets/dialog-aaaaaaaa.css",
      "/assets/dialog-aaaaaaaa.js",
      "/assets/index-aaaaaaaa.js",
      "/assets/main-aaaaaaaa.js",
      "/assets/settings-aaaaaaaa.js",
    ]);
  });

  it("replaces the stored release only once the next one is complete", async () => {
    const worker = startWorker(serve("aaaaaaaa"));
    await worker.store("aaaaaaaa", ["/assets/de-aaaaaaaa.js"]);

    const replaced = serve("bbbbbbbb");
    const current = serve("cccccccc");
    worker.server.network = current;
    await worker.store("bbbbbbbb", []);
    worker.server.network = (requested) =>
      requested === "/.vite/manifest.json" ? unreachable() : replaced(requested);
    await expect(worker.store("bbbbbbbb", [])).rejects.toThrow("Failed to fetch");
    worker.server.network = (requested) => (requested === "/" ? replaced : current)(requested);
    await expect(worker.store("bbbbbbbb", ["/assets/index-bbbbbbbb.js"])).rejects.toThrow(
      "no longer has",
    );
    worker.server.network = unreachable;
    expect(await (await worker.open("/"))?.text()).toContain("aaaaaaaa");

    worker.server.network = current;
    vi.spyOn(worker.caches, "delete").mockRejectedValueOnce(new Error("The browser stopped it."));
    await expect(worker.store("cccccccc", [])).rejects.toThrow("stopped");
    await worker.store("cccccccc", []);
    expect(worker.stored()).toContain("/assets/de-cccccccc.js");
    expect(worker.stored().filter((path) => !path.includes("cccccccc"))).toEqual([
      "/apple-touch-icon.png",
      "/",
    ]);
    worker.server.network = unreachable;
    expect(await (await worker.open("/"))?.text()).toContain("cccccccc");
  });

  it("opens the stored app while the server does not answer, and stores a late answer", async () => {
    const worker = startWorker(serve("aaaaaaaa"));
    await worker.store("aaaaaaaa", []);

    worker.server.network = async () => new Response("next release");
    expect(await (await worker.open("/"))?.text()).toBe("next release");
    worker.server.network = async () => new Response("bad gateway", { status: 502 });
    expect(await (await worker.open("/environment/thread"))?.text()).toContain("aaaaaaaa");
    worker.server.network = unreachable;
    const offline = await (await worker.open("/environment/thread"))?.text();
    expect(offline).toContain("aaaaaaaa");
    expect(offline).toContain("<html data-stored ");

    const late = Promise.withResolvers<Response>();
    const next = serve("bbbbbbbb");
    worker.server.network = (requested) =>
      typeof requested === "string" ? next(requested) : late.promise;
    vi.useFakeTimers();
    const opened = worker.open("/");
    await vi.advanceTimersByTimeAsync(3_000);
    expect(await (await opened)?.text()).toContain("aaaaaaaa");
    late.resolve(await next("/"));
    await worker.settled();
    worker.server.network = unreachable;
    expect(await (await worker.open("/"))?.text()).toContain("bbbbbbbb");
  });

  it("leaves everything but pages and the app's own files to the browser", () => {
    const worker = startWorker(serve("aaaaaaaa"));
    for (const prefix of [...DEV_PROXIED_PATH_PREFIXES, "/__t3code"]) {
      expect(worker.request(`${prefix}/anything`)).toBeUndefined();
      expect(worker.open(`${prefix}/anything`)).toBeUndefined();
    }
    expect(worker.request("https://elsewhere.example.com/assets/index.js")).toBeUndefined();
    expect(worker.request("/", { method: "POST" })).toBeUndefined();
  });

  it("hands shared content once, to the page that sharing opened, even after an update", async () => {
    const stores = new Map<string, Map<string, Response>>();
    const worker = startWorker(serve("aaaaaaaa"), stores);
    const content = new FormData();
    content.set("text", "https://example.com");
    content.set("images", new File(["image"], "screenshot.png", { type: "image/png" }));
    const posted = new Request(`${ORIGIN}/share`, { method: "POST", body: content });
    const opened = await worker.request(
      "/share",
      { method: "POST", mode: "navigate", headers: posted.headers, blob: () => posted.blob() },
      { resultingClientId: "opened" },
    );
    expect(opened?.headers.get("location")).toBe(`${ORIGIN}/`);

    const updated = startWorker(serve("bbbbbbbb"), stores);
    const take = async (clientId: string) =>
      (await updated.request("/share", {}, { clientId }))!.formData();
    await expect(take("already open")).rejects.toThrow();
    const taken = await take("opened");
    expect(taken.get("text")).toBe("https://example.com");
    expect(taken.get("images")).toMatchObject({ name: "screenshot.png", size: 5 });
    await expect(take("opened")).rejects.toThrow();
  });
});
