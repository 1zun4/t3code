// oxlint-disable effecttsgo/node-builtin-import -- plain Node script CI runs against the built client.
// Boots the built web client in headless Chromium and fails if it reaches showBootError.
// Source-level browser tests never run the production chunk graph, where boot breaks hide.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import { type Browser, chromium } from "playwright";
import { preview } from "vite-plus";

const distDir = NodeURL.fileURLToPath(new URL("../dist/", import.meta.url));
const origin = "http://t3-boot.test";
// With no server, the client retries its session for about 15s before it renders.
const timeoutMs = 60_000;

if (!NodeFS.existsSync(NodePath.join(distDir, "index.html"))) {
  console.error(`No web build at ${distDir}. Run the web build first.`);
  process.exit(1);
}

const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.stack ?? error.message));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });

  // Serve dist with an SPA fallback; the client has no server here, so other requests fail fast.
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    const file = NodePath.join(distDir, decodeURIComponent(url.pathname));
    const isAsset =
      file.startsWith(distDir) && NodeFS.statSync(file, { throwIfNoEntry: false })?.isFile();
    if (isAsset) return route.fulfill({ path: file });
    if (url.pathname.startsWith("/api/") || url.pathname.startsWith("/.well-known/")) {
      return route.fulfill({ status: 503 });
    }
    return route.fulfill({ path: NodePath.join(distDir, "index.html") });
  });

  await page.goto(`${origin}/`);
  // React replaces the static #boot-shell splash when it mounts; showBootError fills it instead.
  const settled = await page.waitForSelector("#root > :not(#boot-shell), #boot-error-reload", {
    timeout: timeoutMs,
  });

  if (await settled.evaluate((node) => node.id === "boot-error-reload")) {
    console.error("The built web client failed to boot:");
    for (const error of errors) console.error(error);
    process.exitCode = 1;
  } else {
    console.log("The built web client booted and mounted React.");
    await verifyOfflineStart(browser);
    console.log("The installed web client started without its server.");
  }
} finally {
  await browser.close();
}

async function verifyOfflineStart(browser: Browser) {
  const answers = new Map<string, unknown>([
    [
      "/api/auth/session",
      {
        authenticated: true,
        auth: {
          policy: "loopback-browser",
          bootstrapMethods: ["one-time-token"],
          sessionMethods: ["browser-session-cookie"],
          sessionCookieName: "t3_session",
        },
        sessionMethod: "browser-session-cookie",
        expiresAt: new Date(Date.now() + 86_400_000).toISOString(),
      },
    ],
    [
      "/.well-known/t3/environment",
      {
        environmentId: "boot-check",
        label: "Boot check",
        platform: { os: "linux", arch: "x64" },
        serverVersion: "0.0.0",
        capabilities: { repositoryIdentity: true },
      },
    ],
  ]);
  const server = await preview({
    configFile: false,
    root: NodePath.dirname(distDir),
    logLevel: "error",
    preview: { host: "127.0.0.1", port: 0 },
    plugins: [
      {
        name: "boot-check-answers",
        configurePreviewServer: ({ middlewares }) => {
          middlewares.use((request, response, next) => {
            const answer = answers.get(request.url ?? "");
            if (answer === undefined) return next();
            response.setHeader("Content-Type", "application/json");
            response.end(JSON.stringify(answer));
          });
        },
      },
    ],
  });
  const page = await browser.newPage();
  await page.addInitScript(() => {
    const matchMedia = window.matchMedia.bind(window);
    window.matchMedia = (query) =>
      matchMedia(query === "(display-mode: standalone)" ? "(min-width: 0px)" : query);
    localStorage.setItem(
      "t3code:client-settings:v1",
      JSON.stringify({ onboardingCompletedAt: "2026-01-01T00:00:00.000Z" }),
    );
  });
  try {
    await page.goto(server.resolvedUrls!.local[0]!);
    await page.evaluate(async () => {
      const deadline = performance.now() + 30_000;
      while (!(await caches.match("/")) && performance.now() < deadline) {
        await new Promise((retry) => setTimeout(retry, 100));
      }
    });
  } finally {
    await server.close();
  }
  await page.reload();
  await page.waitForSelector("[data-slot=empty-title]", { timeout: timeoutMs });
}
