import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { requestConfirmDialog, resetConfirmDialogForTests } from "~/confirmDialog";
import { showContextMenuFallback } from "~/contextMenuFallback";
import { androidBrowser, pressBack } from "../../../test/androidBack";
import { act, render } from "../../../test/render";
import { ConfirmDialogHost } from "../ConfirmDialogHost";
import { Dialog, DialogPopup, DialogTitle } from "./dialog";
import {
  Menu,
  MenuItem,
  MenuPopup,
  MenuSub,
  MenuSubPopup,
  MenuSubTrigger,
  MenuTrigger,
} from "./menu";
import { Sheet, SheetPopup, SheetTitle } from "./sheet";

describe("dialog initial focus", () => {
  it.each([
    {
      label: "destructive opt-in",
      options: { variant: "destructive", initialFocus: "confirm" },
      focused: "Cancel",
      confirmed: false,
    },
    { label: "opt-in", options: { initialFocus: "confirm" }, focused: "Confirm", confirmed: true },
  ] as const)(
    "focuses $focused for a $label confirmation",
    async ({ options, focused, confirmed }) => {
      resetConfirmDialogForTests();
      await using _screen = await render(<ConfirmDialogHost />);
      let confirmation: Promise<boolean> | undefined;
      await act(() => {
        confirmation = requestConfirmDialog("Continue?", options);
      });

      await expect.element(page.getByRole("button", { name: focused, exact: true })).toHaveFocus();
      await userEvent.keyboard("{Enter}");
      await expect(confirmation).resolves.toBe(confirmed);
    },
  );
});

describe("Android's Back", () => {
  function Drawer() {
    const [open, setOpen] = useState(true);
    return (
      <>
        <Sheet open={open} onOpenChange={setOpen}>
          <SheetPopup keepMounted>
            <SheetTitle>Threads</SheetTitle>
            <Menu>
              <MenuTrigger>Sort</MenuTrigger>
              <MenuPopup>
                <MenuItem>Newest first</MenuItem>
                <MenuSub>
                  <MenuSubTrigger>Group by</MenuSubTrigger>
                  <MenuSubPopup>
                    <MenuItem>Project</MenuItem>
                  </MenuSubPopup>
                </MenuSub>
              </MenuPopup>
            </Menu>
          </SheetPopup>
        </Sheet>
        <ConfirmDialogHost />
      </>
    );
  }

  it("closes only the layer that opened last", async () => {
    using _android = androidBrowser();
    resetConfirmDialogForTests();
    await using _screen = await render(<Drawer />);
    const drawer = page.getByRole("dialog", { name: "Threads" });

    await userEvent.click(page.getByRole("button", { name: "Sort" }));
    await userEvent.click(page.getByRole("menuitem", { name: "Group by" }));
    await expect.element(page.getByRole("menuitem", { name: "Project" })).toBeVisible();
    await pressBack();
    await expect.element(page.getByRole("menuitem", { name: "Project" })).not.toBeInTheDocument();
    await expect.element(page.getByRole("menuitem", { name: "Newest first" })).toBeVisible();
    await pressBack();
    await expect.element(page.getByRole("menu")).not.toBeInTheDocument();
    await expect.element(drawer).toBeVisible();

    const choice = showContextMenuFallback([
      { id: "snooze", label: "Snooze", children: [{ id: "hour", label: "For one hour" }] },
    ]);
    await userEvent.click(page.getByRole("menuitem", { name: "Snooze" }));
    await expect.element(page.getByRole("menuitem", { name: "For one hour" })).toBeVisible();
    await pressBack();
    await expect
      .element(page.getByRole("menuitem", { name: "For one hour" }))
      .not.toBeInTheDocument();
    await expect.element(page.getByRole("menuitem", { name: "Snooze" })).toBeVisible();
    await pressBack();
    await expect(choice).resolves.toBeNull();
    await expect.element(drawer).toBeVisible();

    let confirmation: Promise<boolean> | undefined;
    await act(() => {
      confirmation = requestConfirmDialog("Delete the thread?");
    });
    await expect.element(page.getByRole("alertdialog")).toBeVisible();
    await pressBack();
    await expect(confirmation).resolves.toBe(false);
    await expect.element(drawer).toBeVisible();

    await pressBack();
    await expect.element(drawer).not.toBeInTheDocument();
  });

  it.each([
    ["asks a dialog that stays open every time", "Android", "Linux armv81", 2],
    ["asks it as often in desktop site mode", "X11; CrOS x86_64 14541.0.0", "Linux armv81", 2],
    ["means nothing to a dialog in a desktop browser", "Linux", "Linux x86_64", 0],
  ])("%s", async (_name, system, platform, requests) => {
    using _browser = vi
      .spyOn(navigator, "userAgent", "get")
      .mockReturnValue(`Mozilla/5.0 (${system})`);
    using _platform = vi.spyOn(navigator, "platform", "get").mockReturnValue(platform);
    using _touch = vi.spyOn(navigator, "maxTouchPoints", "get").mockReturnValue(5);
    const onOpenChange = vi.fn();
    await using _screen = await render(
      <Dialog open onOpenChange={onOpenChange}>
        <DialogPopup>
          <DialogTitle>Uploading</DialogTitle>
        </DialogPopup>
      </Dialog>,
    );
    await expect.element(page.getByRole("dialog", { name: "Uploading" })).toBeVisible();

    await pressBack();
    await pressBack();

    expect(onOpenChange).toHaveBeenCalledTimes(requests);
  });
});
