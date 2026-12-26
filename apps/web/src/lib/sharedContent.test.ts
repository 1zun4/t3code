import { describe, expect, it } from "vite-plus/test";

import { readSharedContent } from "./sharedContent";

const LOG = "2026-12-23 WARN cart badge read from cache\n".repeat(1_000).trim();

describe("readSharedContent", () => {
  it.each([
    {
      name: "a link that another app repeats",
      shared: {
        title: "Cart badge shows an old count",
        text: "Cart badge shows an old count https://example.com/issues/4821",
        url: "https://example.com/issues/4821",
      },
      prompt: {
        text: "Cart badge shows an old count https://example.com/issues/4821",
        hiddenCharacters: 0,
      },
      files: [],
    },
    {
      name: "a text with hidden characters",
      shared: { text: "Fix the\u200B cart badge" },
      prompt: { text: "Fix the cart badge", hiddenCharacters: 1 },
      files: [],
    },
    {
      name: "a log as a file",
      shared: { text: LOG },
      prompt: { text: "", hiddenCharacters: 0 },
      files: [["shared-text.txt", LOG]],
    },
  ])("reads $name", async ({ shared, prompt, files }) => {
    const content = new FormData();
    for (const [field, value] of Object.entries(shared)) content.set(field, value);

    const read = readSharedContent(content);

    expect(read.prompt).toEqual(prompt);
    expect(
      await Promise.all(read.files.map(async (file) => [file.name, await file.text()])),
    ).toEqual(files);
  });
});
