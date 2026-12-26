// oxlint-disable-next-line effecttsgo/node-builtin-import -- a plain relay in front of a real server.
import * as NodeHttp from "node:http";

import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2ProviderCapabilities,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import type * as Scope from "effect/Scope";

import {
  asked,
  heldTurns,
  idle,
  running,
  type Machine,
  makeMachine,
  makeWorld,
  modelSelection,
  projectAt,
  rolloutOf,
  said,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import type * as Shelf from "./Shelf.ts";

type Options = NonNullable<Parameters<typeof makeMachine>[2]>;

export const eventually = <A, E, R, B extends A>(
  looked: Effect.Effect<A, E, R>,
  isThere: (found: A) => found is B,
) =>
  looked.pipe(
    Effect.filterOrFail(isThere, () => "not yet" as const),
    Effect.retry(Schedule.spaced("50 millis")),
    Effect.timeout("30 seconds"),
    Effect.orDie,
  );

export const agentThat =
  ({
    isShared,
    onStop,
  }: {
    readonly isShared: boolean;
    readonly onStop: () => void;
  }): NonNullable<Options["wrapAdapter"]> =>
  (adapter) => {
    const adapted = (capabilities: OrchestrationV2ProviderCapabilities) => ({
      ...capabilities,
      sessions: { ...capabilities.sessions, supportsMultipleProviderThreadsPerSession: isShared },
    });
    return {
      ...adapter,
      getCapabilities: () => Effect.map(adapter.getCapabilities(), adapted),
      openSession: (input) =>
        Effect.map(adapter.openSession(input), (runtime) => ({
          ...runtime,
          providerSession: {
            ...runtime.providerSession,
            capabilities: adapted(runtime.providerSession.capabilities),
          },
          interruptTurn: (turn) => Effect.andThen(Effect.sync(onStop), runtime.interruptTurn(turn)),
        })),
    };
  };

export const aheadBy = (minutes: () => number) =>
  Effect.provideServiceEffect(
    Clock.Clock,
    Effect.map(Clock.Clock, (clock) => {
      const ahead = () => minutes() * 60_000;
      return Object.assign(Object.create(clock) as Clock.Clock, {
        currentTimeMillisUnsafe: () => clock.currentTimeMillisUnsafe() + ahead(),
        currentTimeMillis: Effect.map(clock.currentTimeMillis, (now) => now + ahead()),
      });
    }),
  );

export const minutesAhead = (minutes: number) => aheadBy(() => minutes);

export const keptOn = (box: Machine, laptop: Machine, id = threadId) =>
  Effect.flatMap(box.shelf, (shelf) =>
    Effect.map(shelf.entries(laptop.environmentId), (entries) => entries.get(id)),
  );

export const copiedTo = (
  box: Machine,
  laptop: Machine,
  isThere: (entry: Shelf.Entry) => boolean = () => true,
  id: ThreadId = threadId,
) =>
  eventually(
    keptOn(box, laptop, id),
    (entry): entry is Shelf.Entry => entry !== undefined && isThere(entry),
  );

export const settled = Effect.fnUntraced(function* (laptop: Machine, box: Machine, id = threadId) {
  const { thread } = yield* laptop.orchestrator.getThreadProjection(id);
  const stamp = DateTime.formatIso(thread.updatedAt);
  return yield* copiedTo(box, laptop, (entry) => entry.stamp >= stamp, id);
});

export const makePair = Effect.fnUntraced(function* (
  options: { readonly laptop?: Options; readonly box?: Options } = {},
) {
  const path = yield* Path.Path;
  const { root, publish, clone } = yield* makeWorld;
  yield* publish("shop");
  const repo = yield* clone("shop", path.join(root, "laptop-shop"));
  const rhythm = {
    afterRun: "50 millis",
    whileRunning: "300 millis",
    beat: "200 millis",
  } as const;
  const laptop = yield* makeMachine("Laptop", root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
    ...options.laptop,
    rhythm: { ...rhythm, ...options.laptop?.rhythm },
    settings: { mainServer: EnvironmentId.make("environment-box"), ...options.laptop?.settings },
  });
  const box = yield* makeMachine("Box", root, {
    pauses: { beforeWaking: "1 second", untilAway: "0 millis" },
    ...options.box,
  });
  const rollout = path.join(laptop.codexHome, rolloutOf());
  yield* write(rollout, said("why does the login test flake?", "Laptop replied."));
  return { root, repo, laptop, box, rollout };
});

export const makeCopied = Effect.fnUntraced(function* (options?: Parameters<typeof makePair>[0]) {
  const pair = yield* makePair(options);
  yield* pair.laptop.linkTo(pair.box);
  yield* asked(pair.laptop, "project:shop");
  yield* settled(pair.laptop, pair.box);
  return pair;
});

export const makeRunning = Effect.fnUntraced(function* (
  options: Parameters<typeof makePair>[0] = {},
  through: (
    box: Machine,
  ) => Effect.Effect<Parameters<Machine["linkTo"]>[0], never, Scope.Scope> = Effect.succeed,
) {
  const { holdTurn, started } = yield* heldTurns;
  const pair = yield* makePair({ ...options, laptop: { holdTurn, ...options.laptop } });
  yield* pair.laptop.linkTo(yield* through(pair.box));
  yield* write(`${pair.repo}/draft.ts`, "export {};\n");
  yield* running(pair.laptop, "project:shop", started);
  yield* copiedTo(pair.box, pair.laptop, ({ session }) => session !== null);
  yield* eventually(
    pair.laptop.copying,
    (found): found is NonNullable<typeof found> => found?.remaining === 0,
  );
  return pair;
});

export const delegate = Effect.fnUntraced(function* (
  laptop: Machine,
  title: string,
  parent = threadId,
) {
  const { runs } = yield* laptop.orchestrator.getThreadProjection(parent);
  yield* laptop.orchestrator.dispatch({
    type: "delegated_task.request",
    commandId: CommandId.make(`command:delegate:${title}`),
    parentThreadId: parent,
    parentRunId: runs[0]!.id,
    parentNodeId: runs[0]!.rootNodeId!,
    title,
    task: title,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    createdBy: "agent",
    creationSource: "mcp",
  });
  const { subagents } = yield* laptop.orchestrator.getThreadProjection(parent);
  return subagents[0]!.childThreadId!;
});

export const delegateTo = Effect.fnUntraced(function* (
  laptop: Machine,
  { environmentId, label }: Pick<Machine, "environmentId" | "label">,
  child: ThreadId,
  title: string,
  parent = threadId,
) {
  const { runs } = yield* laptop.orchestrator.getThreadProjection(parent);
  const { id, rootNodeId } = runs.at(-1)!;
  yield* laptop.orchestrator.dispatch({
    type: "delegated_task.remote.request",
    commandId: CommandId.make(`command:delegate:${child}`),
    parentThreadId: parent,
    parentRunId: id,
    parentNodeId: rootNodeId!,
    title,
    task: title,
    driver: ProviderDriverKind.make("remote"),
    modelSelection,
    remoteChild: { environmentId, threadId: child, label, title },
    completionWake: "always",
  });
});

export const turnEnded = Effect.fnUntraced(function* (laptop: Machine, id = threadId) {
  const { runs } = yield* laptop.orchestrator.getThreadProjection(id);
  const run = runs.at(-1)!;
  const now = yield* DateTime.now;
  yield* laptop.sink.write({
    events: [
      {
        id: EventId.make(`event:ended:${run.id}`),
        type: "run.updated",
        threadId: id,
        runId: run.id,
        providerInstanceId: run.providerInstanceId,
        occurredAt: now,
        payload: { ...run, status: "completed", completedAt: now },
      },
    ],
  });
});

export const listed = Effect.fnUntraced(function* (
  laptop: Machine,
  pendingBackgroundTasks: ReadonlyArray<OrchestrationV2PendingBackgroundTask>,
) {
  const { providerThreads } = yield* laptop.orchestrator.getThreadProjection(threadId);
  const own = providerThreads[0]!;
  const now = yield* DateTime.now;
  yield* laptop.sink.write({
    events: [
      {
        id: EventId.make(`event:listed:${DateTime.formatIso(now)}`),
        type: "provider-thread.updated",
        threadId,
        driver: own.driver,
        providerInstanceId: own.providerInstanceId,
        occurredAt: now,
        payload: { ...own, pendingBackgroundTasks, updatedAt: now },
      },
    ],
  });
});

export const woken = Effect.fnUntraced(function* (laptop: Machine, text: string) {
  yield* laptop.orchestrator.dispatch({
    type: "message.dispatch",
    createdBy: "agent",
    creationSource: "provider",
    commandId: CommandId.make(`command:woken:${text}`),
    threadId,
    messageId: MessageId.make(`message:woken:${text}`),
    text,
    attachments: [],
    notification: {
      source: { kind: "background_task" },
      outcome: "completed",
      summary: text,
    },
    dispatchMode: { type: "queue_after_active" },
  });
  return yield* idle(laptop, threadId);
});

export const answered = Effect.fnUntraced(function* (laptop: Machine, text: string) {
  const { messages, runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
  const now = yield* DateTime.now;
  yield* laptop.sink.write({
    events: [
      {
        id: EventId.make(`event:${text}`),
        type: "message.updated",
        threadId,
        occurredAt: now,
        payload: {
          ...messages.at(-1)!,
          id: MessageId.make(`message:${text}`),
          runId: runs.at(-1)!.id,
          createdBy: "agent",
          role: "assistant",
          text,
          createdAt: now,
          updatedAt: now,
        },
      },
    ],
  });
});

export const recordOf = Effect.fnUntraced(function* (box: Machine, laptop: Machine, id = threadId) {
  const path = yield* Path.Path;
  const shelf = yield* box.shelf;
  const place = yield* shelf.place(laptop.environmentId, id);
  const entry = (yield* shelf.entries(laptop.environmentId)).get(id);
  const folder = yield* shelf.folderAt(laptop.environmentId, entry?.folder?.stamp ?? "");
  const root = path.dirname(place.session);
  return { ...place, folder, root, messages: path.join(root, "messages.json") };
});

export const landedOn = (box: Machine, laptop: Machine, id = threadId) =>
  copiedTo(box, laptop, ({ landed }) => landed !== null, id).pipe(
    Effect.map(({ landed }) => landed?.threadId ?? id),
  );

export const noticesIn = ({
  messages,
}: {
  readonly messages: ReadonlyArray<{ readonly text: string }>;
}) => messages.filter(({ text }) => text.startsWith("This thread went on here and on "));

export const isHeld = (state: { readonly thread: { readonly handoff?: unknown } }) =>
  (state.thread.handoff as { held?: true } | undefined)?.held === true;

export const copiedMachine = (
  box: Machine,
  laptop: Machine,
  isThere: (machine: Shelf.Machine) => boolean = () => true,
) =>
  eventually(
    Effect.flatMap(box.shelf, (shelf) => shelf.machine(laptop.environmentId)),
    (found): found is Shelf.Machine => found !== null && isThere(found),
  );

export const letGo = (box: Machine, laptop: Machine) =>
  eventually(
    Effect.flatMap(box.shelf, (shelf) => shelf.machine(laptop.environmentId)),
    (found): found is typeof found => found?.goodbye === null,
  );

export const relayTo = Effect.fnUntraced(function* (
  box: Machine,
  asked: (url: string) => Effect.Effect<void>,
  answered: (url: string, status: number) => Effect.Effect<boolean>,
) {
  const { hostname, port } = new URL(box.url);
  const run = yield* FiberSet.makeRuntime();
  const relay = NodeHttp.createServer((request, response) => {
    const { headers, method, url: path = "" } = request;
    const forward = Effect.sync(() => {
      const onward = NodeHttp.request({ hostname, port, path, method, headers }, (answer) => {
        const status = answer.statusCode ?? 500;
        const chunks: Array<Buffer> = [];
        answer.on("data", (chunk: Buffer) => chunks.push(chunk));
        answer.on("end", () => {
          run(
            Effect.map(answered(path, status), (isPassed) => {
              if (!isPassed) return void request.socket.destroy();
              response.writeHead(status, answer.headers);
              response.end(Buffer.concat(chunks));
            }),
          );
        });
      });
      onward.on("error", () => request.socket.destroy());
      request.pipe(onward);
    });
    run(Effect.andThen(asked(path), forward));
  });
  yield* Effect.acquireRelease(
    Effect.callback<void>((resume) => {
      relay.listen(0, "127.0.0.1", () => resume(Effect.void));
    }),
    () => Effect.sync(() => (relay.closeAllConnections(), relay.close())),
  );
  const at = relay.address();
  return { url: `http://127.0.0.1:${typeof at === "string" ? "" : at?.port}`, auth: box.auth };
});
