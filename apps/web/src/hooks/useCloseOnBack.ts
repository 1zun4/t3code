import { useEffect, useEffectEvent } from "react";

import { closeOnBack } from "../lib/closeOnBack";

export function useCloseOnBack(open: boolean, close: () => void): void {
  const closeLayer = useEffectEvent(close);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Android's Back closes the layer for as long as it is open
  useEffect(() => (open ? closeOnBack(() => closeLayer()) : undefined), [open]);
}
