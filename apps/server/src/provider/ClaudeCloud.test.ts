import { assert, describe, it } from "@effect/vitest";
import {
  MessageId,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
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
          events: Stream.make(
            {
              type: "subagent.updated",
              subagent: { nativeTaskRef: { nativeId: "task", strength: "strong" } },
            },
            {
              type: "turn_item.updated",
              turnItem: {
                type: "dynamic_tool",
                title: "Read /state/files/1f3a/page.png",
                viewedImagePath: "/state/files/1f3a/page.png",
              },
            },
          ),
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

  it.effect("offers no Stop for subagents of the cloud, and names its pictures by file", () =>
    Effect.gen(function* () {
      const { open } = setup();
      const shown = (selection: ModelSelection) =>
        open(selection).pipe(
          Effect.flatMap(({ events }) => Stream.runCollect(events)),
          Effect.map((events) =>
            events.map((event) =>
              event.type === "subagent.updated"
                ? event.subagent.nativeTaskRef?.strength
                : event.type === "turn_item.updated"
                  ? event.turnItem.title
                  : undefined,
            ),
          ),
        );
      assert.deepEqual(yield* shown(here), ["strong", "Read /state/files/1f3a/page.png"]);
      assert.deepEqual(yield* shown(cloud), ["weak", "Read page.png"]);
    }).pipe(Effect.scoped),
  );

  it.effect("a turn goes on in the cloud without a new message", () =>
    Effect.gen(function* () {
      const { calls, open } = setup();
      const remote = yield* open(cloud, "cloud-1");
      yield* remote.resumeTurn!({
        messageId: MessageId.make("message"),
      } as ProviderAdapter.ProviderAdapterResumeTurnInput);
      assert.deepEqual(calls.slice(1), ["cloud gets Continue where you left off."]);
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
