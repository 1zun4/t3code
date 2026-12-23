import { expect, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  CommandId,
  EventId,
  MessageId,
  type OrchestrationV2Notification,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import {
  asked,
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
    expect(yield* promptTo(laptop)).toContain("NOTICE: 3 failures");
    const { runs, messages, thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(thread.handoff?.state).toBe("failed");
    const waiting = runs.filter(({ status }) => status === "queued");
    const texts = waiting.map(
      ({ userMessageId }) => messages.find(({ id }) => id === userMessageId)?.text,
    );
    expect(texts).toEqual(["NEXT: then fix the logout"]);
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

it.live("background work stops before the thread leaves, and the agent is told", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith();
    yield* asked(laptop, "project:shop");
    const { thread, providerThreads, runs } =
      yield* laptop.orchestrator.getThreadProjection(threadId);
    const provider = providerThreads.find(({ id }) => id === thread.activeProviderThreadId)!;
    const task = { taskId: "bash_1", kind: "command" as const, description: "release build" };
    yield* laptop.sink.write({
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
    yield* move(laptop, box);
    expect(yield* noteOn(box)).toContain("The move stopped: release build.");
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.providerThreads.flatMap((one) => one.pendingBackgroundTasks ?? [])).toEqual([]);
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
    const link = (number: number) => ({
      threadId,
      host: "github.com",
      repository: "acme/shop",
      number,
      commandId: CommandId.make(`command:link:${number}`),
    });
    const url = "https://github.com/acme/shop/pull";
    yield* laptop.orchestrator.dispatch({
      ...link(7),
      type: "thread.pull-request.watch",
      watching: true,
      until: "merged",
      link: { url: `${url}/7`, source: "agent" },
    });
    yield* laptop.orchestrator.dispatch({
      ...link(8),
      type: "thread.pull-request.link",
      url: `${url}/8`,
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
