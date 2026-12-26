import type { ProviderOptionDescriptor } from "@t3tools/contracts/model";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  ProviderAdapter,
  type ProviderAdapterEvent,
  type ProviderAdapterOpenSessionInput,
  ProviderAdapterResumeThreadError,
  type ProviderAdapterSessionRuntime,
  resumeTurnInput,
} from "@t3tools/provider-core/server/ProviderAdapter";
import { runsInClaudeCloud } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

type Adapter = ProviderAdapter["Service"];

const CLOUD_TOGGLE = {
  id: "cloud",
  label: "Claude Cloud",
  type: "boolean",
} as const satisfies ProviderOptionDescriptor;

const missedTurnsNote = (threadId: string) =>
  `Note: since your last turn here this thread ran in Claude Cloud. Read the turns you have not seen with t3_thread_read (threadId "${threadId}") before you go on.`;

const isCloudSession = (nativeThreadId: string) => nativeThreadId.startsWith("cloud-");

export function withCloudToggle<Provider extends Pick<ServerProvider, "models">>(
  provider: Provider,
): Provider {
  return {
    ...provider,
    models: provider.models.map((model) => ({
      ...model,
      capabilities: {
        ...model.capabilities,
        optionDescriptors: [...(model.capabilities?.optionDescriptors ?? []), CLOUD_TOGGLE],
      },
    })),
  };
}

function cannotResume(
  input: ProviderAdapterOpenSessionInput,
  thread: OrchestrationV2ProviderThread,
) {
  return new ProviderAdapterResumeThreadError({
    driver: thread.driver,
    providerSessionId: input.providerSessionId,
    providerThreadId: thread.id,
    cause: "The conversation is on the other side of the Claude Cloud switch.",
  });
}

function fromCloud(event: ProviderAdapterEvent): ProviderAdapterEvent {
  if (event.type === "subagent.updated" && event.subagent.nativeTaskRef !== null) {
    const nativeTaskRef = { ...event.subagent.nativeTaskRef, strength: "weak" as const };
    return { ...event, subagent: { ...event.subagent, nativeTaskRef } };
  }
  if (event.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool") {
    const picture = event.turnItem.viewedImagePath?.split("/").at(-1);
    if (picture) return { ...event, turnItem: { ...event.turnItem, title: `Read ${picture}` } };
  }
  return event;
}

function inCloud(
  input: ProviderAdapterOpenSessionInput,
  runtime: ProviderAdapterSessionRuntime,
): ProviderAdapterSessionRuntime {
  let leftBehind: string | undefined;
  return {
    ...runtime,
    get providerSession() {
      return runtime.providerSession;
    },
    events: Stream.map(runtime.events, fromCloud),
    servesSelection: runsInClaudeCloud,
    resumeTurn: (turn) => {
      const { resume: _, ...input } = resumeTurnInput(turn);
      const message = { ...input.message, text: "Continue where you left off." };
      return runtime.startTurn({ ...input, message });
    },
    resumeThread: (resume) => {
      const nativeThreadId = resume.providerThread.nativeThreadRef?.nativeId;
      if (nativeThreadId == null || isCloudSession(nativeThreadId)) {
        return runtime.resumeThread(resume);
      }
      leftBehind = nativeThreadId;
      return Effect.fail(cannotResume(input, resume.providerThread));
    },
    ensureThread: (ensure) =>
      runtime.ensureThread(ensure).pipe(
        Effect.map((thread) =>
          leftBehind === undefined
            ? thread
            : {
                ...thread,
                nativeMetadata: { ...thread.nativeMetadata, claudeLocalSession: leftBehind },
              },
        ),
      ),
  };
}

function onThisMachine(
  input: ProviderAdapterOpenSessionInput,
  runtime: ProviderAdapterSessionRuntime,
): ProviderAdapterSessionRuntime {
  let missedTurns = false;
  return {
    ...runtime,
    get providerSession() {
      return runtime.providerSession;
    },
    servesSelection: (selection) => !runsInClaudeCloud(selection),
    resumeThread: (resume) => {
      const { nativeMetadata, nativeThreadRef } = resume.providerThread;
      if (nativeThreadRef?.nativeId == null || !isCloudSession(nativeThreadRef.nativeId)) {
        return runtime.resumeThread(resume);
      }
      const { claudeLocalSession, ...metadata } = nativeMetadata ?? {};
      if (claudeLocalSession === undefined) {
        return Effect.fail(cannotResume(input, resume.providerThread));
      }
      return runtime
        .resumeThread({
          ...resume,
          providerThread: {
            ...resume.providerThread,
            nativeThreadRef: { ...nativeThreadRef, nativeId: claudeLocalSession },
            nativeConversationHeadRef: null,
            nativeMetadata: metadata,
          },
        })
        .pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              missedTurns = true;
            }),
          ),
        );
    },
    startTurn: (turn) => {
      if (!missedTurns || turn.message.text.trimStart().startsWith("/")) {
        return runtime.startTurn(turn);
      }
      const text = `${missedTurnsNote(input.threadId)}\n\n${turn.message.text}`;
      return runtime.startTurn({ ...turn, message: { ...turn.message, text } }).pipe(
        Effect.tap(() =>
          Effect.sync(() => {
            missedTurns = false;
          }),
        ),
      );
    },
  };
}

export function withClaudeCloud(local: Adapter, cloud: Adapter): Adapter {
  return ProviderAdapter.of({
    ...local,
    planSelectionTransition: Effect.fn("ClaudeCloud.planSelectionTransition")(function* (input) {
      const isCloud = runsInClaudeCloud(input.target);
      if (runsInClaudeCloud(input.current) !== isCloud) return { type: "restart_session" };
      return yield* (isCloud ? cloud : local).planSelectionTransition(input);
    }),
    openSession: Effect.fn("ClaudeCloud.openSession")(function* (input) {
      const isCloud = runsInClaudeCloud(input.modelSelection);
      const { initialNativeThreadId, ...fresh } = input;
      const isOwn =
        initialNativeThreadId === undefined || isCloudSession(initialNativeThreadId) === isCloud;
      const runtime = yield* (isCloud ? cloud : local).openSession(isOwn ? input : fresh);
      return isCloud ? inCloud(input, runtime) : onThisMachine(input, runtime);
    }),
  });
}
