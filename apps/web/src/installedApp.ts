import { isElectron } from "./env";

export function startInstalledApp(): void {
  if (
    !import.meta.env.PROD ||
    import.meta.env.VITE_RELEASE_CHANNEL === "dev" ||
    isElectron ||
    !("serviceWorker" in navigator)
  ) {
    return;
  }
  const start = () =>
    void keepAppOnDevice().catch((error: unknown) =>
      console.warn("Could not keep the app on this device.", error),
    );
  if (
    navigator.serviceWorker.controller !== null ||
    window.matchMedia("(display-mode: standalone)").matches
  ) {
    start();
  } else {
    window.addEventListener("appinstalled", start, { once: true });
  }
}

async function keepAppOnDevice(): Promise<void> {
  void navigator.storage.persist();
  const files = new Set<string>();
  new PerformanceObserver((resources) => {
    for (const { name } of resources.getEntries()) {
      const { origin, pathname } = new URL(name);
      if (origin === window.location.origin && pathname.startsWith("/assets/")) files.add(pathname);
    }
  }).observe({ type: "resource", buffered: true });

  await navigator.serviceWorker.register("/app-worker.js");
  const registration = await navigator.serviceWorker.ready;
  const entry = document.querySelector('script[type="module"][src]')?.getAttribute("src");
  const storeFiles = () => registration.active?.postMessage({ entry, files: [...files] });
  storeFiles();
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "hidden") storeFiles();
  });
}
