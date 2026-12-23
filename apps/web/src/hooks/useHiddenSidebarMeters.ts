import * as Schema from "effect/Schema";

import { useLocalStorage } from "./useLocalStorage";

export const SIDEBAR_METERS = ["usage", "machines"] as const;

const HiddenSidebarMeters = Schema.Array(Schema.Literals(SIDEBAR_METERS));
const DEFAULT_HIDDEN_METERS: typeof HiddenSidebarMeters.Type = [];

export function useHiddenSidebarMeters() {
  return useLocalStorage(
    "t3code:sidebar:hidden-meters",
    DEFAULT_HIDDEN_METERS,
    HiddenSidebarMeters,
  );
}
