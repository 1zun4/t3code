import { assert, describe, it } from "@effect/vitest";
import {
  type ModelSelection,
  type OrchestrationV2ProviderThread,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import { withClaudeCloud, withCloudToggle } from "./ClaudeCloud.ts";

const instanceId = ProviderInstanceId.make("claudeAgent");
const providerSessionId = ProviderSessionId.make("session");
const here: ModelSelection = { instanceId, model: "claude-opus-5-6" };
const cloud: ModelSelection = { ...here, options: [{ id: "cloud", value: true }] };

const thread = (nativeId: string, claudeLocalSession?: string) =>
  ({
    id: ProviderThreadId.make("provider-thread"),
    driver: ProviderDriverKind.make("claudeAgent"),
    nativeThreadRef: {
      driver: ProviderDriverKind.make("claudeAgent"),
      nativeId,
      strength: "strong",
    },
    nativeMetadata: claudeLocalSession === undefined ? null : { claudeLocalSession, title: "Kept" },
  }) as unknown as OrchestrationV2ProviderThread;

function fakeAdapter(name: string, calls: Array<string>, created: string) {
  return {
    instanceId,
    driver: ProviderDriverKind.make("claudeAgent"),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input: ProviderAdapter.ProviderAdapterOpenSessionInput) =>
      Effect.sync(() => {
        calls.push(`${name} opens ${input.initialNativeThreadId ?? "fresh"}`);
        return {
          events: Stream.make({
            type: "subagent.updated",
            subagent: { nativeTaskRef: { nativeId: "task", strength: "strong" } },
          }),
          resumeThread: ({
            providerThread,
          }: {
            readonly providerThread: OrchestrationV2ProviderThread;
          }) =>
            Effect.sync(() => {
              calls.push(`${name} resumes ${providerThread.nativeThreadRef?.nativeId}`);
              return providerThread;
            }),
          ensureThread: () => Effect.succeed(thread(created)),
          startTurn: ({ message }: ProviderAdapter.ProviderAdapterTurnInput) =>
            Effect.sync(() => calls.push(`${name} gets ${message.text}`)),
        };
      }),
  } as unknown as ProviderAdapter.ProviderAdapter["Service"];
}

const setup = () => {
  const calls: Array<string> = [];
  const adapter = withClaudeCloud(
    fakeAdapter("machine", calls, "fresh-local"),
    fakeAdapter("cloud", calls, "cloud-1"),
  );
  const open = (modelSelection: ModelSelection, initialNativeThreadId?: string) =>
    adapter.openSession({
      threadId: ThreadId.make("thread"),
      providerSessionId,
      modelSelection,
      ...(initialNativeThreadId === undefined ? {} : { initialNativeThreadId }),
    } as ProviderAdapter.ProviderAdapterOpenSessionInput);
  return { adapter, calls, open };
};

const say = (text: string) =>
  ({ message: { text } }) as unknown as ProviderAdapter.ProviderAdapterTurnInput;

describe("ClaudeCloud", () => {
  it("offers the switch behind a model's other options", () => {
    const [plain, effort] = withCloudToggle({
      models: [
        { slug: "a", name: "A", isCustom: false, capabilities: null },
        {
          slug: "b",
          name: "B",
          isCustom: false,
          capabilities: {
            optionDescriptors: [{ id: "ultracode", label: "Ultracode", type: "boolean" }],
          },
        },
      ],
    }).models;
    const ids = (model: typeof plain) =>
      model?.capabilities?.optionDescriptors?.map(({ id }) => id);
    assert.deepEqual(ids(plain), ["cloud"]);
    assert.deepEqual(ids(effort), ["ultracode", "cloud"]);
  });

  it.effect("offers no Stop for subagents that work in the cloud", () =>
    Effect.gen(function* () {
      const { open } = setup();
      const strength = (selection: ModelSelection) =>
        open(selection).pipe(
          Effect.flatMap(({ events }) => Stream.runHead(events)),
          Effect.map((event) => Option.getOrUndefined(event)),
          Effect.map((event) =>
            event?.type === "subagent.updated" ? event.subagent.nativeTaskRef?.strength : undefined,
          ),
        );
      assert.equal(yield* strength(here), "strong");
      assert.equal(yield* strength(cloud), "weak");
    }).pipe(Effect.scoped),
  );

  it.effect("the switch picks where a session runs, and flipping it replaces the session", () =>
    Effect.gen(function* () {
      const { adapter, calls, open } = setup();
      const local = yield* open(here, "local-1");
      const remote = yield* open(cloud, "local-1");
      yield* open(cloud, "cloud-1");
      assert.deepEqual(calls, [
        "machine opens local-1",
        "cloud opens fresh",
        "cloud opens cloud-1",
      ]);
      assert.isTrue(local.servesSelection?.(here));
      assert.isFalse(local.servesSelection?.(cloud));
      assert.isTrue(remote.servesSelection?.(cloud));
      assert.isFalse(remote.servesSelection?.(here));

      const plan = (current: ModelSelection, target: ModelSelection) =>
        adapter.planSelectionTransition({ current, target } as never);
      assert.equal((yield* plan(here, cloud)).type, "restart_session");
      assert.equal((yield* plan(cloud, here)).type, "restart_session");
      assert.equal((yield* plan(cloud, cloud)).type, "apply_on_next_turn");
    }).pipe(Effect.scoped),
  );

  it.effect("the cloud starts a conversation of its own and remembers the one left here", () =>
    Effect.gen(function* () {
      const { calls, open } = setup();
      const session = yield* open(cloud, "local-1");
      const refused = yield* Effect.flip(
        session.resumeThread({ providerThread: thread("local-1") }),
      );
      assert.equal(refused._tag, "ProviderAdapterResumeThreadError");
      const started = yield* session.ensureThread({} as never);
      assert.equal(started.nativeMetadata?.claudeLocalSession, "local-1");
      yield* session.resumeThread({ providerThread: started });
      assert.deepEqual(calls, ["cloud opens fresh", "cloud resumes cloud-1"]);
    }).pipe(Effect.scoped),
  );

  it.effect("back here Claude continues its own conversation and hears what it missed, once", () =>
    Effect.gen(function* () {
      const { calls, open } = setup();
      const session = yield* open(here, "cloud-1");
      const resumed = yield* session.resumeThread({
        providerThread: thread("cloud-1", "local-1"),
      });
      assert.equal(resumed.nativeThreadRef?.nativeId, "local-1");
      assert.deepEqual(resumed.nativeMetadata, { title: "Kept" });
      yield* session.startTurn(say("/compact"));
      yield* session.startTurn(say("Go on."));
      yield* session.startTurn(say("Next."));
      assert.deepEqual(calls.slice(0, 3), [
        "machine opens fresh",
        "machine resumes local-1",
        "machine gets /compact",
      ]);
      assert.match(calls[3]!, /ran in Claude Cloud[\s\S]*\n\nGo on\.$/u);
      assert.equal(calls[4], "machine gets Next.");
    }).pipe(Effect.scoped),
  );

  it.effect("a thread that only ever ran in the cloud starts fresh here", () =>
    Effect.gen(function* () {
      const { open } = setup();
      const session = yield* open(here, "cloud-1");
      const refused = yield* Effect.flip(
        session.resumeThread({ providerThread: thread("cloud-1") }),
      );
      assert.equal(refused._tag, "ProviderAdapterResumeThreadError");
    }).pipe(Effect.scoped),
  );
});
