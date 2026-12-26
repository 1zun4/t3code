import { useSyncExternalStore } from "react";

import { useHiddenSidebarMeters } from "../../../hooks/useHiddenSidebarMeters";
import { useMediaQuery } from "../../../hooks/useMediaQuery";
import { getDocumentActivity, subscribeDocumentActivity } from "../../../lib/documentActivity";
import { useSidebarVisibility } from "../../ui/sidebar";
import { Machines } from "./Machines";
import { UsageAccounts } from "./UsageAccounts";

const readPageVisible = () => getDocumentActivity().visible;

export function SidebarMeters() {
  const [hidden] = useHiddenSidebarMeters();
  const sidebarVisible = useSidebarVisibility();
  const pageVisible = useSyncExternalStore(subscribeDocumentActivity, readPageVisible);
  const roomy = useMediaQuery("(min-height: 34rem)");
  if (!roomy) return null;
  return (
    <div className="flex max-h-[calc(55svh-6.5rem)] flex-col empty:hidden">
      {hidden.includes("usage") ? null : <UsageAccounts />}
      {hidden.includes("machines") ? null : <Machines live={sidebarVisible && pageVisible} />}
    </div>
  );
}
