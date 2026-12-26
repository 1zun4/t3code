import { expect, it } from "@effect/vitest";
import { AuthSessionId, CommandId, ThreadId, type RunId } from "@t3tools/contracts/baseSchemas";
import { DESKTOP_UPDATE_RESTART_MARKER_FILE } from "@t3tools/contracts/desktopBootstrap";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

import {
  createThread,
  idle,
  layerTestHost,
  noteOn,
  send,
  threadId,
  threadsOn,
  until,
  write,
} from "../cargo/Cargo.testkit.ts";
import {
  aheadBy,
  copiedMachine,
  copiedTo,
  delegate,
  delegateTo,
  isHeld,
  keptOn,
  landedOn,
  letGo,
  listed,
  makeCopied,
  makeRunning,
  relayTo,
  settled,
  turnEnded,
  woken,
} from "./kept.testkit.ts";

it.live("a machine that restarts itself says no goodbye and holds nothing", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { laptop, box } = yield* makeRunning();
    const runtime = path.join(path.dirname(laptop.state), "runtime");
    yield* write(path.join(runtime, DESKTOP_UPDATE_RESTART_MARKER_FILE), "");
    yield* laptop.stop;
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.handoff).toBeUndefined();
    const machine = yield* Effect.flatMap(box.shelf, (shelf) =>
      shelf.machine(laptop.environmentId),
    );
    expect(machine?.goodbye).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine back while its thread is being woken gets it back", () =>
  Effect.gen(function* () {
    const checking = yield* Deferred.make<void>();
    const checked = yield* Deferred.make<void>();
    const { laptop, box } = yield* makeRunning({
      box: {
        pauses: { beforeWaking: "0 millis", untilAway: "0 millis" },
        onProviderCheck: Deferred.succeed(checking, undefined).pipe(
          Effect.andThen(Deferred.await(checked)),
        ),
      },
    });
    yield* laptop.stop;
    yield* Deferred.await(checking);
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* laptop.restart;
    yield* until(laptop, threadId, ({ thread }) => thread.handoff === undefined);
    yield* letGo(box, laptop);
    yield* Deferred.succeed(checked, undefined);
    const waking = yield* box.waking;
    expect(yield* waking.threads(laptop.environmentId)).toMatchObject([
      { openedAs: null, problem: null },
    ]);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a main server that refuses the goodbye leaves its thread free", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    const { sessionId } = yield* copiedMachine(box, laptop);
    yield* box.auth.revokeSession(AuthSessionId.make(sessionId));
    yield* laptop.stop;
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.handoff).toBeUndefined();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that cannot go on there says why, opens to be read and is given back", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({ box: { signedIn: false } });
    yield* laptop.stop;
    const { problem } = yield* copiedTo(box, laptop, (entry) => entry.problem !== null);
    expect(problem).toBe("Codex is not signed in on Box.");
    const waking = yield* box.waking;
    const { threadId: there } = yield* waking.open(laptop.environmentId, threadId);
    expect((yield* box.orchestrator.getThreadProjection(there)).runs).toEqual([]);
    yield* laptop.restart;
    yield* until(laptop, threadId, ({ thread }) => thread.handoff === undefined);
    yield* until(box, there, ({ thread }) => thread.archivedAt !== null);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a hello under way when the machine shuts down cannot undo the hold", () =>
  Effect.gen(function* () {
    const probing = yield* Deferred.make<void>();
    const parting = yield* Deferred.make<void>();
    const greeted = yield* Deferred.make<void>();
    let isArmed = false;
    const { laptop } = yield* makeRunning({}, (box) =>
      relayTo(
        box,
        (url) => {
          if (isArmed && !url.includes("/kept/")) {
            isArmed = false;
            return Effect.andThen(Deferred.succeed(probing, undefined), Deferred.await(parting));
          }
          return url.endsWith("/goodbye")
            ? Deferred.succeed(parting, undefined).pipe(
                Effect.andThen(Deferred.await(greeted)),
                Effect.timeoutOption("1 second"),
                Effect.asVoid,
              )
            : Effect.void;
        },
        (url) =>
          Deferred.isDone(parting).pipe(
            Effect.tap((isParting) =>
              isParting && url.endsWith("/hello")
                ? Deferred.succeed(greeted, undefined)
                : Effect.void,
            ),
            Effect.as(true),
          ),
      ),
    );
    isArmed = true;
    yield* Deferred.await(probing);
    yield* laptop.stop;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread whose copy arrived without the machine hearing of it still goes on", () =>
  Effect.gen(function* () {
    let isCut = false;
    const other = ThreadId.make("thread:other");
    const { laptop, box } = yield* makeRunning({}, (main) =>
      relayTo(
        main,
        () => Effect.void,
        (url) => Effect.sync(() => !isCut || !url.endsWith("/seal")),
      ),
    );
    isCut = true;
    yield* createThread(laptop, "project:shop", null, other);
    yield* send(laptop, "look at the logout too", false, other);
    yield* copiedTo(box, laptop, undefined, other);
    yield* laptop.stop;
    yield* idle(box, yield* landedOn(box, laptop, other));
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a parent that goes on there alone is told that its child stayed", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { afterRun: "3 seconds", whileRunning: "1 hour" } },
    });
    const child = yield* delegate(laptop, "Read the logs");
    yield* laptop.stop;
    expect(yield* keptOn(box, laptop, child)).toBeUndefined();
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(child))).toBe(false);
    yield* idle(box, yield* landedOn(box, laptop));
    const note = yield* noteOn(box);
    expect(note).toContain('Your task "Read the logs" did not come along: [Read the logs](');
    expect(note).toContain(`(thread ${child} in environment ${laptop.environmentId})`);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("threads go along although nobody has time to read what was said last", () =>
  Effect.gen(function* () {
    let isLeaving = false;
    const { laptop, box } = yield* makeRunning({
      laptop: {
        wrapProjectionStore: (store) => ({
          ...store,
          getThreadRecords: (id, fields, filter) =>
            isLeaving && filter?.recentMessageLimit === 2_000
              ? Effect.never
              : store.getThreadRecords(id, fields, filter),
        }),
      },
      box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
    });
    const waiting = ThreadId.make("thread:waiting");
    const running = [threadId, ThreadId.make("thread:logout"), ThreadId.make("thread:signup")];
    for (const id of [waiting, ...running.slice(1)]) {
      yield* createThread(laptop, "project:shop", null, id);
      yield* send(laptop, "look at this too", false, id);
      yield* until(laptop, id, ({ runs }) => runs[0]?.status === "running");
      yield* copiedTo(box, laptop, ({ folder }) => folder !== null, id);
    }
    yield* delegateTo(laptop, box, ThreadId.make("thread:task"), "Read the logs", waiting);
    yield* turnEnded(laptop, waiting);
    yield* settled(laptop, box, waiting);
    isLeaving = true;
    for (const id of running) {
      yield* laptop.orchestrator.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make(`command:rename:${id}`),
        threadId: id,
        title: "Renamed since the copy",
      });
    }
    yield* laptop.stop;
    const left = yield* Effect.forEach([waiting, ...running], (id) =>
      laptop.orchestrator.getThreadProjection(id),
    );
    expect(left.map(isHeld)).toEqual([true, true, true, true]);
    const { goodbye } = yield* copiedMachine(box, laptop, (machine) => machine.goodbye !== null);
    const behind = goodbye?.threads.flatMap((one) => (one.isBehind ? [one.threadId] : []));
    expect(new Set(behind)).toEqual(new Set(running));
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const awaited = (runId: RunId | undefined, description: string) => ({
  taskId: description,
  description,
  kind: "command" as const,
  awaited: true as const,
  ...(runId === undefined ? {} : { runId }),
});

it.live("a finished thread that still lists a command of an earlier request stays", () =>
  Effect.gen(function* () {
    const { laptop } = yield* makeCopied();
    yield* send(laptop, "and the logout?");
    const { runs } = yield* idle(laptop, threadId);
    yield* listed(laptop, [awaited(runs[0]?.id, "Deploy the first build")]);
    yield* laptop.stop;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a finished thread that still lists a command of its last request stays after hours", () =>
  Effect.gen(function* () {
    let minutes = 0;
    const { laptop } = yield* makeCopied().pipe(aheadBy(() => minutes));
    const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    yield* listed(laptop, [awaited(runs[0]?.id, "Follow the build")]);
    minutes = 121;
    yield* laptop.stop.pipe(aheadBy(() => minutes));
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that waits for a command goes on there and hears of no earlier one", () =>
  Effect.gen(function* () {
    let isListed = false;
    let duringCopy: Effect.Effect<void> = Effect.void;
    const { laptop, box } = yield* makeCopied({
      laptop: {
        rhythm: { whileRunning: "1 hour" },
        wrapProjectionStore: (store) => ({
          ...store,
          getThreadRecords: (id, fields, filter) => {
            const found = store.getThreadRecords(id, fields, filter);
            const isCopy = filter?.recentMessageLimit === 2_000;
            return isCopy
              ? Effect.andThen(
                  Effect.suspend(() => duringCopy),
                  found,
                )
              : found;
          },
        }),
      },
    });
    duringCopy = Effect.gen(function* () {
      const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
      if (isListed || runs[2]?.status !== "completed") return;
      isListed = true;
      yield* listed(laptop, [
        awaited(runs[0]?.id, "Deploy the first build"),
        awaited(runs[1]?.id, "Wait for the second check"),
      ]);
    }).pipe(Effect.orDie);
    yield* send(laptop, "and the logout?");
    yield* idle(laptop, threadId);
    yield* woken(laptop, "The first of two checks ended");
    const { stopped } = yield* copiedTo(box, laptop, (entry) => entry.stopped.length > 0);
    expect(stopped).toEqual(["Wait for the second check"]);
    yield* laptop.stop;
    yield* idle(box, yield* landedOn(box, laptop));
    expect(yield* noteOn(box)).toContain("The move stopped: Wait for the second check.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that was held starts what was queued in it once it is given back", () =>
  Effect.gen(function* () {
    const { laptop } = yield* makeRunning({
      box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
    });
    yield* send(laptop, "then fix the logout", true);
    yield* laptop.stop;
    const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    yield* laptop.orchestrator.dispatch({
      type: "run.interrupt",
      commandId: CommandId.make("command:interrupt"),
      threadId,
      runId: runs[0]!.id,
    });
    const held = yield* until(
      laptop,
      threadId,
      (found) => found.runs[0]?.status === "interrupted" || found.runs[0]?.status === "cancelled",
    );
    expect(isHeld(held)).toBe(true);
    expect(held.runs[1]?.status).toBe("queued");
    yield* laptop.restart;
    yield* until(laptop, threadId, (found) => found.runs[1]?.status === "running").pipe(
      Effect.timeout("10 seconds"),
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
