import { AuthSessionId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { WebPushError, WebPushMessage, WebPushSubscription } from "@t3tools/contracts/webPush";
import { truncate } from "@t3tools/shared/String";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import type * as Aead from "effect/crypto/Aead";
import * as Digest from "effect/crypto/Digest";
import type * as Kdf from "effect/crypto/Kdf";
import type * as KeyAgreement from "effect/crypto/KeyAgreement";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import type * as Signature from "effect/crypto/Signature";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as FiberMap from "effect/FiberMap";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as Jwk from "effect/jose/Jwk";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpWebhookTransport from "../mcp/McpWebhookTransport.ts";
import { makeForegroundWorkTracker } from "../orchestration-v2/foregroundWork.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import {
  type AgentAwarenessSource,
  shouldPublishAgentAwarenessEvent,
} from "../relay/AgentAwarenessRelay.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { encryptMessage, vapidAuthorization, vapidKeyOf } from "./encryption.ts";
import { makeThreadAlerts, type ThreadAlert } from "./ThreadAlerts.ts";

export class WebPush extends Context.Service<
  WebPush,
  {
    readonly publicKey: Effect.Effect<string, WebPushError>;
    readonly setSubscription: (
      sessionId: AuthSessionId,
      subscription: WebPushSubscription | null,
    ) => Effect.Effect<void, WebPushError>;
    readonly sendTest: (sessionId: AuthSessionId) => Effect.Effect<void, WebPushError>;
    readonly drain: Effect.Effect<void>;
  }
>()("t3/webPush/WebPush") {}

const SUBSCRIPTIONS_SECRET = "web-push-subscriptions";
const VAPID_KEY_SECRET = "web-push-vapid-key";

const StoredSubscriptions = Schema.fromJsonString(
  Schema.Struct({
    alertedUntil: Schema.Number,
    subscriptions: Schema.Array(
      Schema.Struct({ ...WebPushSubscription.fields, sessionId: AuthSessionId }),
    ),
  }),
);
const decodeSubscriptions = Schema.decodeUnknownEffect(StoredSubscriptions);
const encodeSubscriptions = Schema.encodeEffect(StoredSubscriptions);
const encodeMessage = Schema.encodeEffect(Schema.fromJsonString(WebPushMessage));

export const makeWithSource = Effect.fn("WebPush.makeWithSource")(function* (
  source: AgentAwarenessSource,
) {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const sessions = yield* SessionStore.SessionStore;
  const settings = yield* ServerSettings.ServerSettingsService;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const digest = yield* Digest.Digest;
  const crypto = yield* Effect.context<
    | Aead.Aead
    | Kdf.Kdf
    | KeyAgreement.KeyAgreement
    | SecureRandom.SecureRandom
    | Signature.Signature
  >();
  const transport = McpWebhookTransport.make(yield* McpWebhookTransport.allowedHosts);
  const client = HttpClient.withScope(
    Context.get(yield* Layer.build(transport.layerClient), HttpClient.HttpClient),
  );
  const environmentId = yield* environment.getEnvironmentId;

  const vapidKey = yield* Effect.gen(function* () {
    const stored = yield* secrets.get(VAPID_KEY_SECRET);
    if (Option.isSome(stored)) {
      return yield* Jwk.importPkcs8(Redacted.make(stored.value), "ES256");
    }
    const { privateKey } = yield* Jwk.generateKeyPair({ algorithm: "ES256" });
    const imported = yield* Jwk.importPrivate(privateKey, "ES256");
    yield* secrets.set(VAPID_KEY_SECRET, Redacted.value(yield* Jwk.exportPkcs8(imported)));
    return imported;
  }).pipe(
    Effect.flatMap(vapidKeyOf),
    Effect.tapError((cause) => Effect.logWarning("push key could not be read or saved", { cause })),
    Effect.mapError(() => new WebPushError({ reason: "storage" })),
    Effect.provide(crypto),
    Effect.cachedWithTTL((exit) => (Exit.isSuccess(exit) ? Duration.infinity : Duration.zero)),
  );

  const startedAt = yield* Clock.currentTimeMillis;
  const stored = yield* secrets.get(SUBSCRIPTIONS_SECRET).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.succeed({ alertedUntil: startedAt, subscriptions: [] }),
        onSome: (bytes) => decodeSubscriptions(new TextDecoder().decode(bytes)),
      }),
    ),
    Effect.catch((error) =>
      Effect.logWarning("push subscriptions could not be read", { errorTag: error._tag }).pipe(
        Effect.as({ alertedUntil: startedAt, subscriptions: [] }),
      ),
    ),
  );
  let alertedUntil = stored.alertedUntil;
  const subscriptions = new Map(
    stored.subscriptions.map(
      ({ sessionId, ...subscription }) => [sessionId, subscription] as const,
    ),
  );
  const saving = yield* Semaphore.make(1);
  const save = Effect.suspend(() =>
    encodeSubscriptions({
      alertedUntil,
      subscriptions: Array.from(subscriptions, ([sessionId, subscription]) => ({
        sessionId,
        ...subscription,
      })),
    }),
  ).pipe(
    Effect.flatMap((json) => secrets.set(SUBSCRIPTIONS_SECRET, new TextEncoder().encode(json))),
    Effect.tapError((cause) =>
      Effect.logWarning("push subscriptions could not be saved", { cause }),
    ),
    Effect.mapError(() => new WebPushError({ reason: "storage" })),
    saving.withPermits(1),
  );
  const drop = Effect.fn("WebPush.drop")(function* (sessionId: AuthSessionId) {
    if (subscriptions.delete(sessionId)) yield* Effect.ignore(save);
  });
  const signIns = yield* FiberMap.make<AuthSessionId, void>();
  const dropAtSignOut = (sessionId: AuthSessionId) =>
    FiberMap.run(
      signIns,
      sessionId,
      sessions
        .awaitInvalidation(sessionId)
        .pipe(
          Effect.retry({ schedule: Schedule.spaced("1 minute"), times: 60 }),
          Effect.ignore,
          Effect.andThen(drop(sessionId)),
        ),
      { onlyIfMissing: true },
    );

  const tagOf = (threadId: ThreadId | null) =>
    digest
      .digestHex(Digest.sha256, new TextEncoder().encode(`${environmentId}:${threadId ?? ""}`))
      .pipe(Effect.map((hex) => hex.slice(0, 32)));

  const send = Effect.fn("WebPush.send")(function* (
    sessionId: AuthSessionId,
    message: WebPushMessage,
  ) {
    const subscription = subscriptions.get(sessionId);
    if (subscription === undefined) return yield* new WebPushError({ reason: "not-subscribed" });
    const { status } = yield* Effect.gen(function* () {
      const body = yield* encryptMessage(subscription, yield* encodeMessage(message), 2_048);
      const authorization = yield* vapidAuthorization(subscription.endpoint, yield* vapidKey);
      return yield* client.post(subscription.endpoint, {
        headers: {
          authorization,
          "content-encoding": "aes128gcm",
          topic: message.tag,
          ttl: "86400",
          urgency: "high",
        },
        body: HttpBody.uint8Array(body, "application/octet-stream"),
      });
    }).pipe(
      Effect.map((response) => ({ status: response.status })),
      Effect.scoped,
      Effect.provide(crypto),
      Effect.withTracerEnabled(false),
      Effect.timeout("10 seconds"),
      Effect.tapError((error) =>
        Effect.logWarning("push service could not be reached", {
          cause: error._tag === "HttpClientError" ? error.reason.cause : error,
        }),
      ),
      Effect.mapError(() => new WebPushError({ reason: "not-delivered" })),
    );
    if (status === 404 || status === 410) {
      if (subscriptions.get(sessionId) === subscription) yield* drop(sessionId);
      return yield* new WebPushError({ reason: "not-subscribed" });
    }
    if (status < 200 || status >= 300) {
      return yield* new WebPushError({ reason: "not-delivered", status });
    }
  });

  const deliver = Effect.fn("WebPush.deliver")(
    function* ({ kind, at, thread }: ThreadAlert) {
      const { hiddenThreadTags, hideTaggedThreads } = yield* settings.getSettings;
      const hidden =
        hideTaggedThreads && hiddenThreadTags.some((tag) => thread.tags?.includes(tag.trim()));
      const message = {
        kind,
        title: truncate(thread.title, 200),
        tag: yield* tagOf(thread.id),
        at,
        environmentId,
        threadId: thread.id,
      } satisfies WebPushMessage;
      yield* Effect.forEach(
        hidden ? [] : Array.from(subscriptions),
        ([sessionId, { notifyOnCompletion }]) =>
          kind === "completed" && !notifyOnCompletion
            ? Effect.void
            : send(sessionId, message).pipe(
                Effect.tapError(({ reason, status }) =>
                  Effect.logWarning("push notification was not delivered", { reason, status }),
                ),
                Effect.retry({
                  schedule: Schedule.min([
                    Schedule.exponential("1 second"),
                    Schedule.spaced("1 minute"),
                  ]).pipe(Schedule.upTo({ duration: "1 day" })),
                  while: ({ reason, status }) =>
                    reason === "not-delivered" &&
                    (status === undefined || status === 429 || status >= 500),
                }),
                Effect.ignore,
              ),
        { concurrency: "unbounded", discard: true },
      );
      alertedUntil = Math.max(alertedUntil, at);
      yield* Effect.ignore(save);
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("push notification was not delivered", { cause }),
    ),
  );

  const alerts = yield* makeThreadAlerts(source, environmentId, deliver);

  const isForegroundItem = makeForegroundWorkTracker();
  yield* forkParked(
    Stream.runForEach(source.threads.streamReactorEvents("withTurnItems"), (event) => {
      const foreground = isForegroundItem(event);
      return subscriptions.size > 0 && shouldPublishAgentAwarenessEvent(event, foreground)
        ? alerts.observe(event.threadId)
        : Effect.void;
    }).pipe(
      Effect.catchCause((cause) => Effect.logWarning("push notifications stopped", { cause })),
      Effect.andThen(Effect.sleep("5 seconds")),
      Effect.forever,
    ),
  );
  if (subscriptions.size > 0) {
    const aDayAgo = startedAt - Duration.toMillis("1 day");
    const since = Math.min(startedAt, Math.max(alertedUntil, aDayAgo));
    yield* forkParked(
      Effect.forEach(subscriptions.keys(), dropAtSignOut, { discard: true }).pipe(
        Effect.andThen(alerts.watch(since)),
      ),
    );
  }

  return WebPush.of({
    publicKey: Effect.map(vapidKey, ({ publicKey }) => publicKey),
    setSubscription: Effect.fn("WebPush.setSubscription")(function* (sessionId, subscription) {
      if (Equal.equals(subscriptions.get(sessionId) ?? null, subscription)) return;
      if (subscription === null) {
        subscriptions.delete(sessionId);
        return yield* save;
      }
      yield* transport.check(new URL(subscription.endpoint)).pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("push service address was refused", { cause }),
        ),
        Effect.mapError(() => new WebPushError({ reason: "endpoint-refused" })),
      );
      if (subscriptions.size === 0) {
        alertedUntil = yield* Clock.currentTimeMillis;
        yield* alerts.watch(alertedUntil);
      }
      for (const [otherSessionId, { endpoint }] of subscriptions) {
        if (endpoint === subscription.endpoint) subscriptions.delete(otherSessionId);
      }
      subscriptions.set(sessionId, subscription);
      yield* save.pipe(Effect.onError(() => Effect.sync(() => subscriptions.delete(sessionId))));
      yield* dropAtSignOut(sessionId);
    }),
    sendTest: Effect.fn("WebPush.sendTest")(function* (sessionId) {
      const { label } = yield* environment.getDescriptor;
      yield* send(sessionId, {
        kind: "test",
        title: label,
        tag: yield* tagOf(null),
        at: yield* Clock.currentTimeMillis,
        environmentId,
        threadId: null,
      });
    }),
    drain: alerts.drain,
  });
});

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  return yield* makeWithSource({ threads, projects });
});

export const layer = Layer.effect(WebPush, make);
