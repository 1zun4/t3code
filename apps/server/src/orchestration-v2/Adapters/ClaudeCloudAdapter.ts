import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  AcpProviderCapabilities,
  makeAcpAdapter,
  type AcpAdapterRuntimeInput,
} from "@t3tools/provider-acp/server/adapter";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAcpNativeLoggerFactory } from "@t3tools/provider-acp/server/nativeLogging";
import { extractAcpSubagentSessionEvent } from "@t3tools/provider-acp-registry/server/subagentSessions";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as EffectAcpErrors from "effect-acp/errors";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

const CLAUDE = ProviderDriverKind.make("claudeAgent");

const isAcpRequestError = Schema.is(EffectAcpErrors.AcpRequestError);
const isPlanLimit = Schema.is(
  Schema.Struct({
    limit: Schema.Literal(true),
    resetsAt: Schema.optionalKey(Schema.NullOr(Schema.String)),
  }),
);

export function claudeCloudFailure(cause: unknown) {
  if (!isAcpRequestError(cause)) return undefined;
  const failure = { cause, message: cause.errorMessage, code: String(cause.code) };
  return isPlanLimit(cause.data)
    ? makeProviderFailure({
        ...failure,
        class: "usage_limit",
        resetAt: cause.data.resetsAt ?? null,
      })
    : makeProviderFailure({ ...failure, class: "provider_error" });
}

export const createClaudeCloudAdapter = Effect.fn("ClaudeCloudAdapter.create")(function* (input: {
  readonly instanceId: ProviderInstanceId;
  readonly command: string;
  readonly environment: NodeJS.ProcessEnv;
}) {
  const environment = { ...input.environment, T3CODE_PROVIDER_INSTANCE_ID: input.instanceId };
  const loggers = yield* ProviderEventLoggers.ProviderEventLoggers;
  const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
  return yield* makeAcpAdapter({
    instanceId: input.instanceId,
    selfInvocation: yield* resolveSelfInvocation(),
    continuationRequests: yield* ProviderContinuationRequests.ProviderContinuationRequests,
    nativeLogging: (threadId) =>
      makeNativeLogger({ nativeEventLogger: loggers.native, provider: CLAUDE, threadId }),
    flavor: {
      driver: CLAUDE,
      capabilities: AcpProviderCapabilities,
      followAgentWorkState: true,
      extractSubagentSessionEvent: extractAcpSubagentSessionEvent,
      ownedModelOptionIds: ["cloud", "fastMode", "contextWindow", "thinking"],
      applyModelSelection: ({ runtime, modelSelection: { model } }) =>
        runtime
          .setConfigOption("model", model, { allowUnlistedValue: true })
          .pipe(Effect.as(model)),
      promptFailure: claudeCloudFailure,
      makeRuntime: ({ processEnvironment, ...runtime }: AcpAdapterRuntimeInput) =>
        Layer.build(
          AcpSessionRuntime.layer({
            ...runtime,
            clientCapabilities: { ...runtime.clientCapabilities, plan: {} },
            spawn: {
              command: input.command,
              args: [],
              cwd: runtime.cwd,
              env: { ...environment, ...processEnvironment },
              shell: false,
            },
          }),
        ).pipe(
          Effect.flatMap((context) =>
            Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(Effect.provide(context)),
          ),
        ),
    },
  });
});
