import { expect, it } from "@effect/vitest";
import { AuthSessionId, EventId, MessageId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import {
  type Machine,
  idle,
  layerTestHost,
  refusal,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import {
  agentThat,
  aheadBy,
  answered,
  copiedMachine,
  copiedTo,
  eventually,
  isHeld,
  landedOn,
  listed,
  makeCopied,
  makeRunning,
  noticesIn,
  recordOf,
  relayTo,
  turnEnded,
} from "./kept.testkit.ts";

it.live("a thread stays held while the main server cannot tell whether it went on there", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { laptop, box } = yield* makeRunning();
    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* until(box, there, ({ runs }) => runs.length > 0);
    const record = path.join((yield* recordOf(box, laptop)).root, "thread.json");
    const kept = yield* fileSystem.readFileString(record);
    yield* box.stop;
    yield* fileSystem.writeFileString(record, "{ half");
    yield* box.restart;
    yield* laptop.restart;
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found !== null && found.problem !== null,
    );
    expect(status.problem).toContain("cannot read some of the threads");
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* box.stop;
    yield* fileSystem.writeFileString(record, kept);
    yield* box.restart;
    const { thread } = yield* until(
      laptop,
      threadId,
      (found) => found.thread.handoff?.state === "departed",
    );
    expect(thread.handoff).toMatchObject({ threadId: there });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move the silent main server may have taken is confirmed, not given back", () =>
  Effect.gen(function* () {
    const lostImportReplies = yield* Ref.make(2);
    const { laptop, box } = yield* makeCopied({
      laptop: { lostImportReplies, confirmEvery: "50 millis" },
    });
    yield* refusal(laptop, box);
    yield* box.stop;
    const follow = Effect.flatMap(laptop.handoff, (handoff) => handoff.start_());
    yield* follow;
    yield* until(laptop, threadId, isHeld);
    yield* laptop.restart;
    const heard = (since: string) =>
      copiedMachine(box, laptop, ({ lastContactAt }) => lastContactAt > since);
    const back = DateTime.formatIso(yield* DateTime.now);
    yield* box.restart;
    yield* heard((yield* heard(back)).lastContactAt);
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* follow;
    const { thread } = yield* until(
      laptop,
      threadId,
      (found) => found.thread.handoff?.state === "departed",
    ).pipe(Effect.timeout("20 seconds"));
    const [there, ...others] = yield* threadsOn(box);
    expect(others).toEqual([]);
    expect(thread.handoff).toMatchObject({ threadId: there?.id });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a turn that ended after the opened copy was taken keeps the thread open", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied({
      laptop: { rhythm: { afterRun: "4 seconds", whileRunning: "1 minute" } },
    });
    yield* send(laptop, "and why only on Mondays?");
    yield* idle(laptop, threadId);
    const ended = DateTime.formatIso(yield* DateTime.now);
    yield* copiedMachine(box, laptop, ({ lastContactAt }) => lastContactAt > ended);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const { threadId: there } = yield* waking.open(laptop.environmentId, threadId);
    yield* send(box, "go on", false, there);
    const other = yield* idle(box, there);
    expect(other.messages.some(({ text }) => text.includes("Mondays"))).toBe(false);
    yield* laptop.restart;
    yield* copiedTo(box, laptop, ({ landed }) => landed === null);
    const here = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(here.thread.handoff).toBeUndefined();
    expect(noticesIn(here)).toHaveLength(1);
    expect(noticesIn(yield* box.orchestrator.getThreadProjection(there))).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const queuedHere = "This was still queued here when the thread went on on Box: ";
const saidBySystem = (messages: OrchestrationV2ThreadProjection["messages"]) =>
  messages.flatMap(({ createdBy, text }) => (createdBy === "system" ? [text] : []));

it.live("a thread that went on there keeps nothing queued here, but the words", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    yield* send(laptop, "then fix the logout", true);
    yield* copiedTo(box, laptop, ({ waiting }) => waiting.length > 0);
    yield* laptop.stop;
    yield* idle(box, yield* landedOn(box, laptop));
    yield* laptop.restart;
    const { messages, runs } = yield* until(
      laptop,
      threadId,
      ({ thread }) => thread.handoff?.state === "departed",
    );
    expect(runs[1]).toMatchObject({ status: "cancelled" });
    expect(saidBySystem(messages)).toEqual([`${queuedHere}then fix the logout`]);

    const run = { ...runs[1]!, id: RunId.make("run:left"), userMessageId: MessageId.make("left") };
    const message = messages.find(({ runId }) => runId === runs[1]?.id)!;
    const now = yield* DateTime.now;
    const scope = { threadId, runId: run.id, occurredAt: now };
    yield* laptop.sink.write({
      events: [
        {
          ...scope,
          id: EventId.make("event:left:message"),
          type: "message.updated",
          payload: { ...message, id: run.userMessageId, runId: run.id },
        },
        {
          ...scope,
          id: EventId.make("event:left:run"),
          type: "run.created",
          providerInstanceId: run.providerInstanceId,
          payload: { ...run, ordinal: 3, status: "queued", completedAt: null },
        },
      ],
    });
    yield* laptop.restart;
    yield* until(laptop, threadId, (found) => found.runs[2]?.status === "cancelled").pipe(
      Effect.timeout("20 seconds"),
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const unhurried = {
  box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
} as const;

it.live("a held thread is asked back where it is held, whatever the setting says now", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning(unhurried);
    yield* laptop.stop;
    yield* laptop.choose(null);
    yield* laptop.restart;
    yield* until(laptop, threadId, ({ thread }) => thread.handoff === undefined);
    const waking = yield* box.waking;
    const areGone = (found: ReadonlyArray<unknown>): found is [] => found.length === 0;
    yield* eventually(waking.machines, areGone);
    yield* laptop.choose(box.environmentId);
    yield* copiedTo(box, laptop);
    yield* laptop.choose(null);
    yield* eventually(waking.machines, areGone);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const wentOnHere = (laptop: Machine) =>
  Effect.gen(function* () {
    const { messages } = yield* until(
      laptop,
      threadId,
      ({ thread }) => thread.handoff === undefined,
    );
    expect(messages.map(({ text }) => text)).toContainEqual(
      expect.stringContaining("the link to Box is gone. It goes on here."),
    );
  });

it.live("a held thread goes on where it was when the link was removed, and says so", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning(unhurried);
    yield* laptop.stop;
    yield* laptop.links.unlink(box.environmentId);
    yield* laptop.restart;
    yield* wentOnHere(laptop);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a held thread goes on where it was only after its main server refused for long", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      ...unhurried,
      laptop: {
        rhythm: { untilGone: "3 seconds" },
      },
    });
    yield* laptop.stop;
    const { sessionId } = yield* copiedMachine(box, laptop);
    yield* box.auth.revokeSession(AuthSessionId.make(sessionId));
    yield* laptop.restart;
    yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.problem?.includes("ended") === true,
    );
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* wentOnHere(laptop);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that kept working while its main server heard nothing stays open", () =>
  Effect.gen(function* () {
    let isCut = false;
    const { laptop, box } = yield* makeRunning({
      laptop: {
        onRequest: ({ url }) =>
          isCut && url.includes("/peer/kept/") ? Effect.die("no network") : Effect.void,
      },
      box: { pauses: { beforeWaking: "1 minute", untilAway: "1 second" } },
    });
    isCut = true;
    const waking = yield* box.waking;
    const { threadId: there } = yield* eventually(
      waking.open(laptop.environmentId, threadId).pipe(Effect.orElseSucceed(() => null)),
      (found): found is NonNullable<typeof found> => found !== null,
    );
    yield* send(box, "go on", false, there);
    yield* idle(box, there);
    isCut = false;
    const here = yield* until(
      laptop,
      threadId,
      (found) => noticesIn(found).length > 0 || found.thread.handoff !== undefined,
    );
    expect(here.thread.handoff).toBeUndefined();
    expect(here.runs).toMatchObject([{ status: "running" }]);
    yield* until(box, there, (found) => noticesIn(found).length === 1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const wentOnThere = Effect.fnUntraced(function* (box: Machine, laptop: Machine) {
  const waking = yield* box.waking;
  const { threadId: there } = yield* eventually(
    waking.open(laptop.environmentId, threadId).pipe(Effect.orElseSucceed(() => null)),
    (found): found is NonNullable<typeof found> => found !== null,
  );
  yield* send(box, "go on", false, there);
  yield* idle(box, there);
  return there;
});

it.live("a machine that crashed waits in a thread that a person continued elsewhere", () =>
  Effect.gen(function* () {
    let isCut = false;
    const { laptop, box } = yield* makeRunning(
      { laptop: { rhythm: { whileRunning: "1 hour" } } },
      (main) =>
        relayTo(
          main,
          () => (isCut ? Effect.never : Effect.void),
          () => Effect.succeed(true),
        ),
    );
    yield* send(laptop, "then fix the logout", true);
    yield* copiedTo(box, laptop, ({ waiting }) => waiting.length > 0);
    yield* answered(laptop, "Half of it is done.");
    isCut = true;
    yield* laptop.stop;
    const there = yield* wentOnThere(box, laptop);
    isCut = false;
    yield* laptop.restart;
    yield* copiedTo(box, laptop, ({ landed }) => landed === null);
    const here = yield* until(
      laptop,
      threadId,
      ({ runs }) => runs[0]?.status === "interrupted",
    ).pipe(Effect.timeout("20 seconds"));
    expect(here.thread.handoff).toBeUndefined();
    expect(here.runs[1]?.status).toBe("cancelled");
    expect(saidBySystem(here.messages)).toEqual([
      `${queuedHere}then fix the logout`,
      expect.stringMatching(/^This thread went on on Box: .* Send a message to continue here\.$/),
    ]);
    yield* until(box, there, (found) => noticesIn(found).length === 1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each([
  {
    what: "a machine that slept stops",
    said: "Half of it is done.",
    isGreeting: false,
    isShared: false,
  },
  { what: "and so does one with no news", said: null, isGreeting: false, isShared: false },
  {
    what: "and one that fell asleep while it greeted",
    said: null,
    isGreeting: true,
    isShared: true,
  },
])("$what", ({ isGreeting, isShared, said }) =>
  Effect.gen(function* () {
    let isTold = false;
    let isCut = false;
    let isDozing = false;
    let slept = 0;
    const { laptop, box } = yield* makeRunning({
      laptop: {
        rhythm: { whileRunning: "1 hour" },
        wrapAdapter: agentThat({ isShared, onStop: () => void (isTold = true) }),
        onRequest: ({ url }) =>
          Effect.suspend(() => {
            if (isDozing && url.endsWith("/hello")) {
              isDozing = isCut = false;
              slept = 10;
            }
            return isCut && url.includes("/peer/kept/") ? Effect.die("no network") : Effect.void;
          }),
      },
      box: { pauses: { beforeWaking: "1 minute", untilAway: "1 second" } },
    }).pipe(aheadBy(() => slept));
    if (said !== null) yield* answered(laptop, said);
    isCut = true;
    yield* wentOnThere(box, laptop);
    if (isGreeting) isDozing = true;
    else {
      slept = 10;
      isCut = false;
    }
    const { runs } = yield* until(
      laptop,
      threadId,
      ({ runs, thread }) =>
        runs[0]?.status === "interrupted" &&
        (said !== null || thread.handoff?.state === "departed"),
    ).pipe(Effect.timeout("20 seconds"));
    yield* copiedTo(box, laptop, ({ landed }) => landed === null).pipe(
      Effect.when(Effect.succeed(said !== null)),
    );
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(runs).toHaveLength(1);
    expect(thread.handoff?.state).toBe(said === null ? "departed" : undefined);
    expect(isTold).toBe(isShared);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine that slept ends the subagents of a thread that went on elsewhere", () =>
  Effect.gen(function* () {
    let isCut = false;
    let slept = 0;
    const { laptop, box } = yield* makeRunning({
      laptop: {
        wrapAdapter: agentThat({ isShared: false, onStop: () => {} }),
        onRequest: ({ url }) =>
          isCut && url.includes("/peer/kept/") ? Effect.die("no network") : Effect.void,
      },
      box: { pauses: { beforeWaking: "1 minute", untilAway: "1 second" } },
    }).pipe(aheadBy(() => slept));
    yield* turnEnded(laptop);
    yield* listed(laptop, [
      { taskId: "review", description: "Review the change", kind: "background_task" },
    ]);
    isCut = true;
    yield* wentOnThere(box, laptop);
    slept = 10;
    isCut = false;
    const { providerThreads } = yield* until(
      laptop,
      threadId,
      ({ thread }) => thread.handoff?.state === "departed",
    );
    expect(providerThreads[0]?.pendingBackgroundTasks).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
