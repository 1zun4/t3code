/// <reference lib="dom" />
import { expect } from "e2e";

import { test, WEB } from "./t3.ts";

test(
  "Android's Back closes the top layer first and then returns to the previous thread",
  WEB,
  async ({ t3, app, browser, screen }) => {
    const project = await t3.project("demo");
    const first = await t3.thread({ project, title: "First work", messages: ["First start"] });
    await t3.thread({ project, title: "Second work", messages: ["Second start"] });
    const firstStart = screen.getByText("First start", { exact: true });
    const secondStart = screen.getByText("Second start", { exact: true });
    const drawer = browser.locator("[data-slot=sidebar][data-mobile=true][data-open]");
    const panel = browser.locator("[data-slot=sheet-popup][data-open]");
    const menu = browser.locator("[data-slot=menu-popup][data-open]");
    const settings = browser.locator("[data-app-modal][data-open]");
    const suggestions = browser.locator("[data-composer-command-drawer]");
    const openDrawer = () => screen.getByRole("button", "Toggle main sidebar").tap();
    const historyLength = () => browser.evaluate(() => history.length);
    const sendCloseRequest = () => browser.keyboard.press("Escape");

    await browser.setViewport({ width: 412, height: 915 });
    await browser.addInitScript(() => {
      Object.defineProperty(navigator, "userAgent", {
        value: "Mozilla/5.0 (Linux; Android 16) Chrome/150.0.0.0 Mobile Safari/537.36",
      });
      const hideEscapeFromPage = (event: KeyboardEvent) => {
        if (event.key === "Escape") event.stopImmediatePropagation();
      };
      addEventListener("keydown", hideEscapeFromPage, { capture: true });
    });

    await t3.open(first);
    await firstStart.waitFor({ timeout: 30_000 });
    await openDrawer();
    await drawer.getByText("Second work", { exact: true }).tap();
    await secondStart.waitFor({ timeout: 30_000 });
    await expect(drawer).toHaveCount(0);
    const entries = await historyLength();

    await openDrawer();
    await drawer.waitFor();
    await sendCloseRequest();
    await app.screenshot("after-back-with-the-drawer-open");
    await expect(drawer).toHaveCount(0);

    await screen.getByRole("button", "Toggle right panel").tap();
    await panel.getByRole("button", "Add panel surface").tap();
    await menu.waitFor();
    await sendCloseRequest();
    await expect(menu).toHaveCount(0);
    await expect(panel).toBeVisible();
    expect(await historyLength()).toBe(entries);

    await browser.keyboard.press("Control+k");
    const palette = screen.getByRole("dialog", "Command palette");
    await palette.getByRole("combobox").fill("> Open settings");
    await palette.getByText("Open settings", { exact: true }).tap();
    await settings.waitFor();
    await sendCloseRequest();
    await expect(settings).toBeVisible();
    await browser.back();
    await expect(settings).toHaveCount(0);
    await expect(panel).toBeVisible();
    await sendCloseRequest();
    await expect(panel).toHaveCount(0);

    await screen.getByRole("button", "Expand composer").tap();
    await screen.getByRole("textbox").tap();
    await browser.keyboard.type("/");
    await suggestions.waitFor();
    await sendCloseRequest();
    await expect(suggestions).toHaveCount(0);

    await browser.back();
    await firstStart.waitFor({ timeout: 30_000 });
  },
);
