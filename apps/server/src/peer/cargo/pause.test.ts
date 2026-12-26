import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  RuntimeRequestId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId } from "@t3tools/contracts/chatAttachment";
import type {
  OrchestrationV2Notification,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as SecureRandom from "effect/crypto/SecureRandom";

import {
  asked,
  createThread,
  git,
  heldTurns,
  idle,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  modelSelection,
  move,
  noteOn,
  projectAt,
  promptTo,
  read,
  refusal,
  rolloutOf,
  running,
  said,
  send,
  threadId,
  threadsOn,
  until,
  write,
} from "./Cargo.testkit.ts";

type Options = NonNullable<Parameters<typeof makeMachine>[2]>;

const shopWith = Effect.fnUntraced(function* (here: Options = {}, there: Options = {}) {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  yield* world.publish("shop");
  const repo = yield* world.clone("shop", path.join(world.root, "laptop-shop"));
  const laptop = yield* makeMachine("Laptop", world.root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
    ...here,
  });
  const box = yield* makeMachine("Box", world.root, there);
  yield* laptop.linkTo(box);
  const session = write(path.join(laptop.codexHome, rolloutOf()), said("LAPTOP_QUESTION"));
  return { ...world, path, repo, laptop, box, session };
});

const say = (
  machine: Machine,
  text: string,
  extra: {
    readonly attachments?: ReadonlyArray<string>;
    readonly notification?: OrchestrationV2Notification;
  } = {},
) =>
  machine.orchestrator.dispatch({
    type: "message.dispatch",
    createdBy: extra.notification === undefined ? "user" : "agent",
    creationSource: extra.notification === undefined ? "web" : "server",
    commandId: CommandId.make(`command:say:${text}`),
    threadId,
    messageId: MessageId.make(`message:say:${text}`),
    text,
    attachments: (extra.attachments ?? []).map((id) => ({
      type: "image" as const,
      id: ChatAttachmentId.make(id),
      name: `${id.slice(-2)}-design.png`,
      mimeType: "image/png",
      sizeBytes: 6,
    })),
    notification: extra.notification,
    dispatchMode: { type: "queue_after_active" },
  });

const BUILD_FAILED: OrchestrationV2Notification = {
  source: { kind: "background_task" },
  outcome: "failed",
  summary: "Release build failed",
};

const PULL = "https://github.com/acme/shop/pull";
const link = (number: number) => ({
  threadId,
  host: "github.com",
  repository: "acme/shop",
  number,
  commandId: CommandId.make(`command:link:${number}`),
});
const watchPull = (machine: Machine, number: number) =>
  machine.orchestrator.dispatch({
    ...link(number),
    type: "thread.pull-request.watch",
    watching: true,
    until: "merged",
    link: { url: `${PULL}/${number}`, source: "agent" },
  });
const watchedOn = ({ thread }: OrchestrationV2ThreadProjection) =>
  (thread.pullRequests ?? []).flatMap(({ number, watch }) =>
    watch ? [[number, watch.until]] : [],
  );

const leaveCommand = Effect.fnUntraced(function* (machine: Machine, description: string) {
  const { thread, providerThreads, runs } =
    yield* machine.orchestrator.getThreadProjection(threadId);
  const provider = providerThreads.find(({ id }) => id === thread.activeProviderThreadId)!;
  const task = { taskId: "bash_1", kind: "command" as const, description };
  yield* machine.sink.write({
    events: [
      {
        id: EventId.make("event:background"),
        type: "provider-thread.updated",
        threadId,
        driver: provider.driver,
        providerInstanceId: provider.providerInstanceId,
        occurredAt: provider.updatedAt,
        payload: { ...provider, pendingBackgroundTasks: [{ ...task, runId: runs[0]!.id }] },
      },
    ],
  });
});

const FULL = { freeDiskBytes: 1024 ** 3 };

const departed = (machine: Machine) =>
  until(machine, threadId, ({ thread }) => thread.handoff?.state === "departed");

const landed = Effect.fnUntraced(function* (from: Machine, to: Machine) {
  const { thread } = yield* departed(from);
  if (thread.handoff?.state !== "departed") return yield* Effect.die("the move did not end");
  return yield* idle(to, thread.handoff.threadId);
});

it.live("queued messages keep their order, their pictures and their notices", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { path, laptop, box } = yield* shopWith({ holdTurn });
    yield* running(laptop, "project:shop", started);
    const uuid = "11111111-1111-4111-8111-1111111111";
    const [there, gone] = [`thread-login-${uuid}aa`, `thread-login-${uuid}bb`];
    yield* write(path.join(laptop.state, "attachments", `${there}.png`), "pixels");
    yield* say(laptop, "FIRST: look like this", { attachments: [there, gone] });
    yield* say(laptop, "NOTICE: 3 failures", { notification: BUILD_FAILED });
    yield* say(laptop, "SECOND: then the logout");

    yield* move(laptop, box);
    const note = yield* noteOn(box);
    expect(note).toContain("The user had already queued this:\n\nFIRST: look like this\n");
    expect(note.indexOf("FIRST")).toBeLessThan(note.indexOf("SECOND"));
    const picture = /\(Attached: (\S+)\)/.exec(note)?.[1] ?? "";
    expect(path.dirname(picture)).toBe(path.join(box.state, "attachments"));
    expect(yield* read(picture)).toBe("pixels");
    expect(note).toContain("(Attached there, but it did not come along: bb-design.png)");
    expect(note).toContain("These notices were waiting for you:\n\nNOTICE: 3 failures");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a restart in the middle of a move loses no queued message", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const reached = yield* Deferred.make<void>();
    const stuck = yield* Ref.make(true);
    const hang = Effect.gen(function* () {
      if (!(yield* Ref.get(stuck))) return;
      yield* Deferred.succeed(reached, undefined);
      return yield* Effect.never;
    });
    const { laptop, box, session } = yield* shopWith({
      holdTurn,
      onRequest: ({ method }) => (method === "PUT" ? hang : Effect.void),
    });
    yield* running(laptop, "project:shop", started);
    yield* session;
    yield* send(laptop, "NEXT: then fix the logout", true);
    const handoff = yield* laptop.handoff;
    yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
    yield* Deferred.await(reached);
    yield* Ref.set(stuck, false);
    yield* laptop.restart;
    yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());
    yield* landed(laptop, box);
    expect(yield* noteOn(box)).toContain("NEXT: then fix the logout");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move that fails after a restart gives everything back, notices too", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const reached = yield* Deferred.make<void>();
    const stuck = yield* Ref.make(true);
    const hang = Effect.gen(function* () {
      if (!(yield* Ref.get(stuck))) return;
      yield* Deferred.succeed(reached, undefined);
      return yield* Effect.never;
    });
    const { laptop, box } = yield* shopWith(
      { holdTurn, onRequest: ({ url }) => (url.endsWith("/prepare") ? hang : Effect.void) },
      { freeDiskBytes: 1024 ** 3 },
    );
    yield* running(laptop, "project:shop", started);
    yield* say(laptop, "NOTICE: 3 failures", { notification: BUILD_FAILED });
    yield* send(laptop, "NEXT: then fix the logout", true);
    const handoff = yield* laptop.handoff;
    yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
    yield* Deferred.await(reached);
    yield* Ref.set(stuck, false);
    yield* laptop.restart;
    yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());
    yield* started;
    const { runs, messages, thread } = yield* until(
      laptop,
      threadId,
      (left) => left.runs.filter(({ status }) => status === "queued").length === 2,
    );
    expect(thread.handoff?.state).toBe("failed");
    const texts = runs
      .filter(({ status }) => status === "queued")
      .map(({ userMessageId }) => messages.find(({ id }) => id === userMessageId)?.text);
    expect(texts).toEqual(["NOTICE: 3 failures", "NEXT: then fix the logout"]);
    expect(yield* promptTo(laptop)).toContain("Continue where you left off.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move that fails lets the stopped turn go on and watches again", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { laptop, box } = yield* shopWith({ holdTurn }, FULL);
    yield* Effect.flatMap(laptop.handoff, (one) => one.start_());
    yield* running(laptop, "project:shop", started);
    yield* watchPull(laptop, 7);
    yield* say(laptop, "NEXT: then fix the logout");
    for (const turns of [2, 3]) {
      expect(yield* refusal(laptop, box)).toContain("There is not enough disk space there");
      const left = yield* until(
        laptop,
        threadId,
        ({ runs }) =>
          runs.some(({ ordinal, status }) => ordinal > turns && status === "queued") &&
          runs.some(({ status }) => status === "running"),
      );
      expect(left.runs.filter(({ status }) => status === "running")).toHaveLength(1);
      expect(watchedOn(left)).toEqual([[7, "merged"]]);
      yield* started;
      const said = yield* Ref.get(laptop.turns);
      expect(said).toHaveLength(turns);
      expect(said.at(-1)?.text).toContain("the move failed, so it goes on here");
      expect(said.at(-1)?.text).toContain("Continue where you left off.");
    }
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("nothing is given back while the next move stops the thread", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { path, root, laptop, box } = yield* shopWith({ holdTurn }, FULL);
    const desk = yield* makeMachine("Desk", root);
    yield* laptop.linkTo(desk);
    yield* Effect.flatMap(laptop.handoff, (one) => one.start_());
    yield* running(laptop, "project:shop", started);
    const isPaused = (paused: boolean) =>
      read(path.join(laptop.state, "moves.json")).pipe(
        Effect.repeat({ while: (text) => text?.includes('"before"') !== paused }),
      );
    yield* refusal(laptop, box);
    yield* started;
    yield* isPaused(false);
    yield* say(laptop, "NEXT: then fix the logout");
    yield* isPaused(true).pipe(
      Effect.andThen(
        laptop.orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("command:branch"),
          threadId,
          branch: "fix/login",
        }),
      ),
      Effect.forkChild,
    );

    yield* move(laptop, desk);
    expect(yield* noteOn(desk)).toContain("NEXT: then fix the logout");
    expect(yield* Ref.get(laptop.turns)).toHaveLength(2);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a message the agent never took is sent again after a failed move", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { laptop, box } = yield* shopWith({ holdTurn }, FULL);
    yield* running(laptop, "project:shop", started);
    const { providerTurns } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const [turn] = providerTurns;
    yield* laptop.sink.write({
      events: [
        {
          id: EventId.make("event:dropped"),
          type: "provider-turn.updated",
          threadId,
          occurredAt: turn!.startedAt!,
          payload: { ...turn!, promptDropped: true },
        },
      ],
    });
    yield* refusal(laptop, box);
    yield* started;
    const said = (yield* Ref.get(laptop.turns)).map(({ text }) => text);
    expect(said).toHaveLength(2);
    expect(said[1]).toContain("LAPTOP_QUESTION: why does the login test flake?");
    expect(said[1]).not.toContain("the move failed");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("an agent that waited for a command learns that a failed move ended it", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith({}, FULL);
    yield* asked(laptop, "project:shop");
    yield* leaveCommand(laptop, "release build");
    yield* refusal(laptop, box);
    yield* until(laptop, threadId, ({ runs }) => runs.length === 2);
    yield* idle(laptop, threadId);
    const said = yield* promptTo(laptop);
    expect(said).toContain("The move stopped: release build.");
    expect(said).not.toContain("Continue where you left off.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that waits for its usage limit still resumes by itself after a failed move", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith({}, FULL);
    yield* asked(laptop, "project:shop");
    const { runs, turnItems } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const run = runs[0]!;
    const resetAt = "2100-01-01T00:00:00.000Z";
    const said = turnItems.find(({ type }) => type === "assistant_message")!;
    const common = { threadId, runId: run.id, occurredAt: run.requestedAt };
    yield* laptop.sink.write({
      events: [
        {
          ...common,
          id: EventId.make("event:limited:run"),
          type: "run.updated",
          providerInstanceId: run.providerInstanceId,
          payload: { ...run, status: "failed" },
        },
        {
          ...common,
          id: EventId.make("event:limited:item"),
          type: "turn-item.updated",
          payload: {
            id: TurnItemId.make("turn-item:limited"),
            threadId,
            runId: run.id,
            nodeId: run.rootNodeId,
            providerThreadId: run.providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: said.ordinal + 1,
            status: "failed",
            title: null,
            startedAt: said.startedAt,
            completedAt: said.completedAt,
            updatedAt: said.updatedAt,
            type: "error",
            failure: {
              class: "usage_limit",
              message: "Usage limit reached.",
              code: null,
              retryable: null,
              resetAt,
            },
          },
        },
      ],
    });
    yield* laptop.orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("command:recover"),
      threadId,
      limitRecovery: { runId: run.id, resetAt, autoResume: true },
    });
    yield* leaveCommand(laptop, "release build");
    yield* refusal(laptop, box);
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.limitRecovery).toMatchObject({ runId: run.id, resetAt, autoResume: true });
    expect(left.runs).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("work that cannot be packed is refused while its turn still runs", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { path, publish, repo, laptop, box } = yield* shopWith({
      holdTurn,
      maxBundleBytes: 32 * 1024,
    });
    const url = yield* publish("lib");
    yield* git(repo, "-c", "protocol.file.allow=always", "submodule", "--quiet", "add", url, "lib");
    yield* git(repo, "commit", "--quiet", "-m", "lib");
    yield* write(path.join(repo, "lib", "draft.ts"), "half\n");
    yield* running(laptop, "project:shop", started);
    expect(yield* refusal(laptop, box)).toContain("Submodule lib has uncommitted changes.");
    yield* git(path.join(repo, "lib"), "clean", "--quiet", "--force");
    const { randomBytes } = yield* SecureRandom.SecureRandom;
    const fileSystem = yield* FileSystem.FileSystem;
    yield* fileSystem.writeFile(path.join(repo, "model.bin"), yield* randomBytes(64 * 1024));
    yield* git(repo, "add", "model.bin");
    yield* git(repo, "commit", "--quiet", "-m", "model");
    expect(yield* refusal(laptop, box)).toContain("The thread's files take");
    const { runs, thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(runs.map(({ status }) => status)).toEqual(["running"]);
    expect(thread.handoff).toBeUndefined();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("pressing the button twice loses no queued message", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { laptop, box, session } = yield* shopWith({ holdTurn });
    yield* running(laptop, "project:shop", started);
    yield* session;
    yield* send(laptop, "NEXT: then fix the logout", true);
    const handoff = yield* laptop.handoff;
    const target = { threadId, environmentId: box.environmentId };
    yield* Effect.forkChild(Effect.result(handoff.start(target)));
    yield* until(laptop, threadId, ({ runs }) => runs.some(({ status }) => status === "cancelled"));
    yield* Effect.result(handoff.start(target));
    yield* landed(laptop, box);
    expect(yield* noteOn(box)).toContain("NEXT: then fix the logout");
    expect(yield* threadsOn(box)).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a message the session does not hold yet reaches the agent there", () =>
  Effect.gen(function* () {
    const held = yield* Ref.make(false);
    const { laptop, box, session } = yield* shopWith({
      holdTurn: Effect.flatMap(Ref.get(held), (hold) => (hold ? Effect.never : Effect.void)),
    });
    yield* asked(laptop, "project:shop");
    yield* session;
    yield* Ref.set(held, true);
    yield* send(laptop, "SECOND: also fix the logout");
    yield* until(laptop, threadId, ({ runs }) => runs.some(({ status }) => status === "running"));
    yield* move(laptop, box);
    expect(yield* noteOn(box)).toContain(
      "The user sent this just before the move, and it was not answered:\n\nSECOND: also fix the logout",
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("what the agent already read is not told again", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { path, laptop, box } = yield* shopWith({ holdTurn });
    yield* createThread(laptop, "project:shop");
    yield* send(laptop, "Check that it passes $unslop, then push");
    yield* started;
    const { runs, providerSessions } = yield* until(laptop, threadId, (left) =>
      left.runs.some(({ status }) => status === "running"),
    );
    const { id: runId, requestedAt, rootNodeId } = runs[0]!;
    const requestId = RuntimeRequestId.make("request:branch");
    const event = { threadId, runId, occurredAt: requestedAt };
    yield* laptop.sink.write({
      events: [
        {
          ...event,
          id: EventId.make("event:asked"),
          type: "runtime-request.updated",
          payload: {
            id: requestId,
            nodeId: rootNodeId!,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "resolved",
            responseCapability: { type: "live", providerSessionId: providerSessions[0]!.id },
            createdAt: requestedAt,
            resolvedAt: requestedAt,
          },
        },
        {
          ...event,
          id: EventId.make("event:answered"),
          type: "message.updated",
          payload: {
            id: MessageId.make(`async-answer:${requestId}`),
            threadId,
            runId,
            nodeId: rootNodeId,
            role: "user",
            text: "Which branch?\nThe release branch",
            attachments: [],
            streaming: false,
            createdBy: "user",
            creationSource: "web",
            createdAt: requestedAt,
            updatedAt: requestedAt,
          },
        },
      ],
    });
    yield* write(
      path.join(laptop.codexHome, rolloutOf()),
      said("Check that it passes /unslop, then push"),
    );
    yield* move(laptop, box);
    expect(yield* noteOn(box)).not.toContain("it was not answered");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("background work stops before the thread leaves, and the agent is told", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith();
    yield* asked(laptop, "project:shop");
    yield* leaveCommand(laptop, "release build");
    yield* move(laptop, box);
    expect(yield* noteOn(box)).toContain("The move stopped: release build.");
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.providerThreads.flatMap((one) => one.pendingBackgroundTasks ?? [])).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move that only waits for its answer leaves the thread alone", () =>
  Effect.gen(function* () {
    const lostImportReplies = yield* Ref.make(2);
    const { laptop, box } = yield* shopWith({ lostImportReplies });
    yield* asked(laptop, "project:shop");
    yield* refusal(laptop, box);
    yield* leaveCommand(laptop, "dev server");
    yield* Effect.flatMap(laptop.handoff, (one) => one.settle(threadId));
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.handoff?.state).toBe("departed");
    const tasks = left.providerThreads.flatMap((one) => one.pendingBackgroundTasks ?? []);
    expect(tasks).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project folder moves by its own rules while a command runs in it", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("lib");
    const scratch = path.join(root, "laptop", "t3", "scratch");
    const folder = path.join(scratch, "2026-12-01-tool");
    yield* clone("lib", path.join(folder, "lib"));
    yield* git(folder, "init", "--quiet");
    yield* git(folder, "add", ".");
    yield* git(folder, "commit", "--quiet", "-m", "first try");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:none", scratch, { title: "No project" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:none", folder);
    yield* leaveCommand(laptop, "dev server");

    const { there } = yield* move(laptop, box);
    const landed = path.join(there.thread.worktreePath ?? "", "lib");
    expect(yield* git(landed, "log", "-1", "--format=%s")).toBe("start");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a delegated task stays while the thread that started it waits", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { path, root, repo, laptop, box, session } = yield* shopWith({ holdTurn });
    yield* running(laptop, "project:shop", started);
    const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    yield* laptop.orchestrator.dispatch({
      type: "delegated_task.request",
      commandId: CommandId.make("command:delegate"),
      parentThreadId: threadId,
      parentRunId: runs[0]!.id,
      parentNodeId: runs[0]!.rootNodeId!,
      task: "SUBAGENT_TASK: bisect the flake",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      completionWake: "always",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* started;
    const { subagents } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const child = subagents[0]!.childThreadId!;
    expect(yield* refusal(laptop, box, child)).toContain("Move that thread instead.");
    const own = path.join(root, "laptop-subagent");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "sub/bisect", own);
    yield* write(path.join(own, "bisect.md"), "# first bad commit\n");
    const { thread } = yield* laptop.orchestrator.getThreadProjection(child);
    yield* laptop.sink.write({
      events: [
        {
          id: EventId.make("event:subagent:checkout"),
          type: "thread.metadata-updated",
          threadId: thread.id,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: thread.updatedAt,
          payload: { ...thread, branch: "sub/bisect", worktreePath: own },
        },
      ],
    });
    yield* session;

    const { there } = yield* move(laptop, box);
    const [branch = "none"] = there.thread.movedSubagentBranches ?? [];
    const note = yield* noteOn(box);
    expect(note).toContain("SUBAGENT_TASK: bisect the flake");
    expect(note).toContain(`its work is on the branch ${branch}`);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("linked pull requests go along, and a watched one is watched there", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith();
    yield* asked(laptop, "project:shop");
    yield* watchPull(laptop, 7);
    yield* laptop.orchestrator.dispatch({
      ...link(8),
      type: "thread.pull-request.link",
      url: `${PULL}/8`,
      source: "manual",
    });
    const { there } = yield* move(laptop, box);
    const links = (there.thread.pullRequests ?? []).map(({ number, source, watch }) => ({
      number,
      source,
      until: watch?.until,
    }));
    expect(links.toSorted((one, other) => one.number - other.number)).toEqual([
      { number: 7, source: "agent", until: "merged" },
      { number: 8, source: "manual", until: undefined },
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("what a running thread watched is watched there", () =>
  Effect.gen(function* () {
    const { holdTurn, started } = yield* heldTurns;
    const { laptop, box } = yield* shopWith({ holdTurn });
    yield* running(laptop, "project:shop", started);
    yield* watchPull(laptop, 7);
    const { there } = yield* move(laptop, box);
    expect(watchedOn(there)).toEqual([[7, "merged"]]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
