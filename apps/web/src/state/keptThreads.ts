import type { EnvironmentPresentation } from "@t3tools/client-runtime/connection";
import { parseThreadKey } from "@t3tools/client-runtime/state/entities";
import { createKeptThreadEnvironmentAtoms } from "@t3tools/client-runtime/state/peerLinks";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import { connectionAtomRuntime } from "../connection/runtime";
import { environmentPresentations } from "./presentation";

export const keptThreadEnvironment = createKeptThreadEnvironmentAtoms(connectionAtomRuntime);

export const keepsThreads = ({
  connection,
  serverConfig,
}: Pick<EnvironmentPresentation, "connection" | "serverConfig">): boolean =>
  connection.phase === "connected" && serverConfig?.environment.capabilities.keptThreads === true;

export const keptCopyAtom = Atom.family((key: string) => {
  const { environmentId, threadId } = parseThreadKey(key);
  return Atom.make((get) => {
    for (const [keeperId, keeper] of get(environmentPresentations.presentationsAtom)) {
      if (keeperId === environmentId || !keepsThreads(keeper)) continue;
      const answer = get(
        keptThreadEnvironment.list({
          environmentId: keeperId,
          input: { environmentId, threadId },
        }),
      );
      const thread = Option.getOrUndefined(AsyncResult.value(answer))?.threads.find(
        (candidate) => candidate.threadId === threadId,
      );
      if (
        thread === undefined ||
        (thread.openedAs === null && !get(keptThreadEnvironment.open.permissionAtom(keeperId)))
      ) {
        continue;
      }
      return { keeper: { environmentId: keeperId, label: keeper.entry.target.label }, thread };
    }
    return null;
  }).pipe(Atom.withLabel(`kept-threads:copy:${key}`));
});
