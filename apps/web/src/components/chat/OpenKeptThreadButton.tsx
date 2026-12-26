import { useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { KeptThread } from "@t3tools/contracts/keptThread";
import { useGT } from "gt-react";
import { ArrowUpRightIcon } from "lucide-react";

import { useOpenKeptThread } from "~/hooks/useOpenKeptThread";
import { keptCopyAtom } from "~/state/keptThreads";
import { Button } from "../ui/button";
import { Spinner } from "../ui/spinner";

export function OpenKeptThreadButton({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const copy = useAtomValue(keptCopyAtom(threadKey(threadRef)));
  return copy === null ? null : (
    <OpenCopyButton machineId={threadRef.environmentId} keeper={copy.keeper} thread={copy.thread} />
  );
}

function OpenCopyButton({
  machineId,
  keeper,
  thread,
}: {
  readonly machineId: EnvironmentId;
  readonly keeper: { readonly environmentId: EnvironmentId; readonly label: string };
  readonly thread: KeptThread;
}) {
  const gt = useGT();
  const { opening, openThread } = useOpenKeptThread(machineId, keeper);
  return (
    <Button
      size="xs"
      variant="ghost"
      aria-disabled={opening !== null}
      onClick={() => {
        if (opening === null) void openThread(thread);
      }}
    >
      {opening === null ? gt`Open on ${{ machine: keeper.label }}` : gt`Opening…`}
      {opening === null ? <ArrowUpRightIcon /> : <Spinner />}
    </Button>
  );
}
