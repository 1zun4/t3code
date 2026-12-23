import { describe, expect, it } from "vite-plus/test";

import { usKeyOrText } from "./usKeyboard";

const typed = (
  key: string,
  code: string,
  modifiers: { shift?: true; ctrl?: true; altGraph?: true } = {},
) =>
  usKeyOrText({
    key,
    code,
    shiftKey: modifiers.shift ?? false,
    ctrlKey: modifiers.ctrl ?? false,
    altKey: false,
    metaKey: false,
    getModifierState: () => modifiers.altGraph ?? false,
  } as unknown as KeyboardEvent);

describe("usKeyOrText", () => {
  it("types what a German keyboard says", () => {
    expect([
      typed("z", "KeyY"),
      typed("Y", "KeyZ", { shift: true }),
      typed("-", "Slash"),
      typed('"', "Digit2", { shift: true }),
      typed("/", "Digit7", { shift: true }),
      typed("+", "BracketRight"),
      typed("@", "KeyQ", { altGraph: true }),
      typed("ß", "Minus"),
      typed("AltGraph", "AltRight", { altGraph: true }),
      typed("Dead", "Equal"),
    ]).toEqual([
      { code: "KeyZ" },
      { code: "KeyY" },
      { code: "Minus" },
      { code: "Quote" },
      { text: "/" },
      { text: "+" },
      { text: "@" },
      { text: "ß" },
      undefined,
      undefined,
    ]);
  });

  it("keeps shortcuts, the number pad and a US keyboard as they are", () => {
    expect([
      typed("z", "KeyY", { ctrl: true }),
      typed("-", "Slash", { ctrl: true }),
      typed("+", "BracketRight", { ctrl: true }),
      typed("7", "Numpad7"),
      typed(" ", "Space"),
      typed("Enter", "Enter"),
      typed("&", "Digit7", { shift: true }),
      typed("'", "Quote"),
    ]).toEqual([
      { code: "KeyZ" },
      { code: "Minus" },
      { code: "Equal" },
      { code: "Numpad7" },
      { code: "Space" },
      { code: "Enter" },
      { code: "Digit7" },
      { code: "Quote" },
    ]);
  });
});
