/// <reference lib="dom" />
import { expect } from "e2e";

import { test, WEB } from "./t3.ts";

test(
  "Content shared into the installed app starts a thread with it",
  WEB,
  async ({ t3, app, browser, screen }) => {
    await t3.project("demo");
    await browser.addInitScript(() => {
      Object.defineProperty(navigator.serviceWorker, "controller", { value: {} });
      const nativeFetch = window.fetch.bind(window);
      window.fetch = async (input, init) => {
        if (input !== "/share") return nativeFetch(input, init);
        const canvas = Object.assign(document.createElement("canvas"), { width: 64, height: 64 });
        const image = await new Promise<Blob>((ready) => canvas.toBlob((blob) => ready(blob!)));
        const shared = new FormData();
        shared.set("title", "Cart badge shows an old count");
        shared.set("text", "Cart badge shows an old count https://example.com/issues/4821");
        shared.set("url", "");
        shared.set("images", new File([image], "screenshot.png", { type: "image/png" }));
        return new Response(shared);
      };
    });

    await t3.open();
    const composer = browser.locator('[contenteditable="true"]').first();
    await composer.waitFor();
    await screen.getByRole("button", "Remove screenshot.png").waitFor();
    await screen.getByText("Read it before you send.").waitFor();
    await app.screenshot("shared-content-in-composer");
    expect(await composer.textContent()).toBe(
      "screenshot.png Cart badge shows an old count https://example.com/issues/4821",
    );
  },
);
