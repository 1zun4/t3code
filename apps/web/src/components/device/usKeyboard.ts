import { EVENT_CODE_SHORTCUT_KEYS } from "@t3tools/shared/keybindingMatching";
import { US_SHIFTED_TO_UNSHIFTED_KEYS } from "@t3tools/shared/keybindings";

export function usKeyOrText(
  event: KeyboardEvent,
): { readonly code: string } | { readonly text: string } | undefined {
  const { key, code } = event;
  if (key === "Dead" || key === "AltGraph") return;
  if (/^[a-z]$/i.test(key)) return { code: `Key${key.toUpperCase()}` };
  if (key.length > 1 || key === " " || code.startsWith("Numpad")) return { code };
  const chord =
    (event.ctrlKey || event.altKey || event.metaKey) && !event.getModifierState("AltGraph");
  if (!chord) return /^\d$/.test(key) && !event.shiftKey ? { code: `Digit${key}` } : { text: key };
  const unshifted = US_SHIFTED_TO_UNSHIFTED_KEYS.get(key) ?? key;
  const usCode = Object.keys(EVENT_CODE_SHORTCUT_KEYS).find(
    (candidate) => EVENT_CODE_SHORTCUT_KEYS[candidate] === unshifted,
  );
  return { code: usCode ?? code };
}
