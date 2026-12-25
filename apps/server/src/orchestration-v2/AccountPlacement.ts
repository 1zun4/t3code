import type { OrchestrationV2Run, OrchestrationV2ThreadProjection } from "@t3tools/contracts";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";

import type * as Orchestrator from "./Orchestrator.ts";

export type DispatchCommand = Parameters<Orchestrator.OrchestratorV2Shape["dispatch"]>[0];

export const OwnAccountCommand = Context.Reference<DispatchCommand | undefined>(
  "t3/orchestration-v2/OwnAccountCommand",
  { defaultValue: () => undefined },
);

export const planOrKeepAccount = <A, E, R>(
  command: DispatchCommand,
  plan: (command: DispatchCommand) => Effect.Effect<A, E, R>,
) =>
  plan(command).pipe(
    Effect.catch((cause) =>
      Effect.flatMap(OwnAccountCommand, (own) =>
        own?.commandId === command.commandId
          ? plan(own).pipe(
              Effect.tap(() =>
                Effect.logWarning("Kept a thread's account; the chosen one could not take over", {
                  commandId: command.commandId,
                  cause,
                }),
              ),
            )
          : Effect.fail(cause),
      ),
    ),
  );

export function runsAcrossAccounts(
  run: OrchestrationV2Run,
  { providerThreads, runs }: Pick<OrchestrationV2ThreadProjection, "providerThreads" | "runs">,
): ReadonlyArray<OrchestrationV2Run> {
  const previous = latestExecutedRun(runs.filter((candidate) => candidate.id !== run.id));
  const driverOf = ({ providerThreadId }: OrchestrationV2Run) =>
    providerThreads.find((thread) => thread.id === providerThreadId)?.driver;
  if (
    previous === null ||
    previous.providerInstanceId === run.providerInstanceId ||
    driverOf(previous) !== driverOf(run) ||
    run.freshContext
  )
    return runs;
  return runs.map((candidate) =>
    candidate === previous ? { ...previous, providerThreadId: run.providerThreadId } : candidate,
  );
}
