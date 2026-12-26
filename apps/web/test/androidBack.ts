import { vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

export const androidBrowser = () =>
  vi.spyOn(navigator, "userAgent", "get").mockReturnValue("Mozilla/5.0 (Linux; Android 16)");

export async function pressBack() {
  const press = new AbortController();
  window.addEventListener("keydown", (event) => event.stopImmediatePropagation(), {
    capture: true,
    signal: press.signal,
  });
  await userEvent.keyboard("{Escape}");
  press.abort();
}
