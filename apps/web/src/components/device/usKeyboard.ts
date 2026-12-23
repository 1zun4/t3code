import { EVENT_CODE_SHORTCUT_KEYS } from "@t3tools/shared/keybindingMatching";
import { US_SHIFTED_TO_UNSHIFTED_KEYS } from "@t3tools/shared/keybindings";

export function usKeyOrText(
  event: KeyboardEvent,
): { readonly code: string } | { readonly text: string } | undefined {
  const { key, code, shiftKey } = event;
  if (key === "Dead" || key === "AltGraph") return;
  if (/^[a-z]$/i.test(key)) return { code: `Key${key.toUpperCase()}` };
  if (key.length > 1 || key === " " || code.startsWith("Numpad")) return { code };
  const unshifted = US_SHIFTED_TO_UNSHIFTED_KEYS.get(key) ?? key;
  const usCode = Object.keys(EVENT_CODE_SHORTCUT_KEYS).find(
    (candidate) => EVENT_CODE_SHORTCUT_KEYS[candidate] === unshifted,
  );
  const chord =
    (event.ctrlKey || event.altKey || event.metaKey) && !event.getModifierState("AltGraph");
  if (chord) return { code: usCode ?? code };
  return usCode && shiftKey === (unshifted !== key) ? { code: usCode } : { text: key };
}
