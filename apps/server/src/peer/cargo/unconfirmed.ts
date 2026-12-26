import { CommandId, ThreadId, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import type { McpInvocationScope } from "../../mcp/McpInvocationContext.ts";
import { ThreadToolkit } from "../../mcp/toolkits/thread/tools.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../PeerForwarding.ts";
import * as PeerLinks from "../PeerLinks.ts";
import * as Logbook from "./Logbook.ts";
import { threadIdOf } from "./Staging.ts";

export const ConfirmEvery = Context.Reference<Duration.Input>(
  "t3/peer/cargo/unconfirmed/ConfirmEvery",
  { defaultValue: () => "30 seconds" },
);

export const follow = Effect.fnUntraced(function* <R>(
  giveBack: (threadId: ThreadId) => Effect.Effect<void, never, R>,
) {
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const forwarding = yield* PeerForwarding.PeerForwarding;
  const links = yield* PeerLinks.PeerLinks;
  const logbook = yield* Logbook.Logbook;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const random = yield* SecureRandom.SecureRandom;
  const own = yield* environment.getEnvironmentId;
  const misses = new Map<string, number>();
  const miss = (move: string) => {
    const count = (misses.get(move) ?? 0) + 1;
    misses.set(move, count);
    return count;
  };

  const hold = Effect.fn("unconfirmed.hold")(function* (threadId: ThreadId) {
    const { handoff } = (yield* threads.getThreadRecords(threadId, [])).thread;
    if (handoff?.state !== "departing" || handoff.confirmingImport !== true || handoff.held) return;
    const { environmentId, handoffId } = handoff;
    const isSilent = yield* links.resolve(environmentId).pipe(
      Effect.map(({ link }) => link.lastError !== null),
      Effect.orElseSucceed(() => true),
    );
    if (isSilent && miss(handoffId) < 3) return;
    misses.delete(handoffId);
    if (!isSilent) return;
    yield* logbook.noteThread(threadId, (entry) => ({
      ...entry,
      unconfirmed: { ...entry.unconfirmed, [handoffId]: environmentId },
    }));
    yield* threads.dispatch({
      type: "thread.handoff.update",
      commandId: CommandId.make(`command:peer-cargo:${handoffId}:hold:${yield* random.uuidV4()}`),
      threadId,
      expected: "departing",
      handoff: { ...handoff, held: true },
    });
  });

  const isCopyLeft = Effect.fn("unconfirmed.isCopyLeft")(function* (
    threadId: ThreadId,
    move: string,
    environmentId: EnvironmentId,
  ) {
    const name = `handoff:${threadId}`;
    const scope: McpInvocationScope = {
      environmentId: own,
      requestNamespace: name,
      thread: undefined,
      client: { sessionId: name, label: name, access: "full-access" },
      capabilities: new Set(["orchestration"]),
      issuedAt: 0,
    };
    const copy = yield* threadIdOf({ environmentId: own, threadId }, move);
    yield* forwarding
      .interruptThread(scope, environmentId, { threadId: copy, stop: true })
      .pipe(Effect.ignore);
    const failure = yield* forwarding
      .call(scope, ThreadToolkit.tools.t3_thread_organize, environmentId, {
        threadId: copy,
        action: "archive",
      })
      .pipe(Effect.as(null), Effect.catch(Effect.succeed));
    if (failure === null || failure.code === "thread_not_found") return miss(move) < 10;
    return failure.code === "orchestration_error" && !failure.message.includes("already archived");
  });

  const release = Effect.fn("unconfirmed.release")(function* (
    threadId: ThreadId,
    move: string,
    environmentId: EnvironmentId,
  ) {
    const { deletedAt, handoff } = (yield* threads.getThreadRecords(threadId, [])).thread;
    if (handoff?.handoffId === move) {
      if (handoff.state === "departing") return;
    } else {
      if (deletedAt === null && handoff?.state !== "departed") yield* giveBack(threadId);
      if (yield* isCopyLeft(threadId, move, environmentId)) return;
    }
    misses.delete(move);
    yield* logbook.noteThread(threadId, ({ unconfirmed = {}, ...entry }) => {
      const { [move]: _, ...others } = unconfirmed;
      return { ...entry, unconfirmed: others };
    });
  });

  yield* Effect.gen(function* () {
    const { threadIds } = yield* projections.getPendingHandoffSnapshot();
    yield* Effect.forEach(
      threadIds,
      (threadId) => hold(threadId).pipe(Effect.ignoreCause({ log: true })),
      { concurrency: "unbounded", discard: true },
    );
    for (const [threadId, { unconfirmed = {} }] of Object.entries(yield* logbook.threads)) {
      for (const [move, environmentId] of Object.entries(unconfirmed)) {
        yield* release(ThreadId.make(threadId), move, environmentId).pipe(
          Effect.ignoreCause({ log: true }),
        );
      }
    }
  }).pipe(Effect.ignoreCause({ log: true }), Effect.repeat(Schedule.spaced(yield* ConfirmEvery)));
});
