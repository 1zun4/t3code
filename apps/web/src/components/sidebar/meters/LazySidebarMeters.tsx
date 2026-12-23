import { lazy, Suspense } from "react";

import { SIDEBAR_METERS, useHiddenSidebarMeters } from "../../../hooks/useHiddenSidebarMeters";
import { loadOptionalChunk } from "../../../lib/chunkReloadGuard";
import { RenderErrorBoundary } from "../../RenderErrorBoundary";

const SidebarMeters = lazy(() =>
  loadOptionalChunk(() => import("./SidebarMeters")).then((module) => ({
    default: module.SidebarMeters,
  })),
);

export function LazySidebarMeters() {
  const [hidden] = useHiddenSidebarMeters();
  if (hidden.length === SIDEBAR_METERS.length) return null;
  return (
    <RenderErrorBoundary fallback={null}>
      <Suspense fallback={null}>
        <SidebarMeters />
      </Suspense>
    </RenderErrorBoundary>
  );
}
