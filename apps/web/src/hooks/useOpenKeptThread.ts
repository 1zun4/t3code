import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { KeptThread } from "@t3tools/contracts/keptThread";
import { useRouter } from "@tanstack/react-router";
import { useGT, useMessages } from "gt-react";
import { useState } from "react";

import { stackedThreadToast, toastManager } from "../components/ui/toast";
import { waitForThreadShell } from "../state/entities";
import { keptThreadEnvironment } from "../state/keptThreads";
import { useAtomCommand } from "../state/use-atom-command";
import { buildThreadRouteParams } from "../threadRoutes";

export function useOpenKeptThread(
  machineId: EnvironmentId,
  keeper: { readonly environmentId: EnvironmentId; readonly label: string },
) {
  const gt = useGT();
  const m = useMessages();
  const router = useRouter();
  const open = useAtomCommand(keptThreadEnvironment.open, { reportFailure: false });
  const [opening, setOpening] = useState<ThreadId | null>(null);

  const goTo = (threadId: ThreadId) =>
    void router.navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams(scopeThreadRef(keeper.environmentId, threadId)),
    });

  const openThread = async (thread: Pick<KeptThread, "threadId" | "title" | "openedAs">) => {
    if (thread.openedAs !== null) {
      goTo(thread.openedAs);
      return;
    }
    const { href } = router.latestLocation;
    setOpening(thread.threadId);
    const result = await open({
      environmentId: keeper.environmentId,
      input: { environmentId: machineId, threadId: thread.threadId },
    });
    if (result._tag === "Failure") {
      setOpening(null);
      if (isAtomCommandInterrupted(result)) return;
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Could not open the thread on ${{ machine: keeper.label }}`,
          description: thrownErrorMessage(squashAtomCommandFailure(result), m),
          data: { fullDescription: true },
        }),
      );
      return;
    }
    const { threadId } = result.value;
    await waitForThreadShell(scopeThreadRef(keeper.environmentId, threadId));
    setOpening(null);
    if (router.latestLocation.href === href) {
      goTo(threadId);
      return;
    }
    const toastId = toastManager.add(
      stackedThreadToast({
        type: "success",
        title: gt`Opened on ${{ machine: keeper.label }}`,
        description: thread.title,
        actionProps: {
          children: gt`Open thread`,
          onClick: () => {
            toastManager.close(toastId);
            goTo(threadId);
          },
        },
      }),
    );
  };

  return { opening, openThread };
}
