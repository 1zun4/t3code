import * as Schema from "effect/Schema";

import { EnvironmentId, ThreadId } from "./baseSchemas.ts";

const isSecureUrl = (value: string) => URL.canParse(value) && new URL(value).protocol === "https:";

export const WebPushSubscription = Schema.Struct({
  endpoint: Schema.String.check(
    Schema.isMaxLength(2_048),
    Schema.makeFilter(isSecureUrl, { expected: "an https URL" }),
  ),
  p256dh: Schema.String.check(Schema.isPattern(/^[\w-]{87}$/)),
  auth: Schema.String.check(Schema.isPattern(/^[\w-]{22}$/)),
  notifyOnCompletion: Schema.Boolean,
});
export type WebPushSubscription = typeof WebPushSubscription.Type;

export const WebPushSetSubscriptionInput = Schema.Struct({
  subscription: Schema.NullOr(WebPushSubscription),
});
export type WebPushSetSubscriptionInput = typeof WebPushSetSubscriptionInput.Type;

export const WebPushPublicKeyResult = Schema.Struct({ publicKey: Schema.String });
export type WebPushPublicKeyResult = typeof WebPushPublicKeyResult.Type;

export const WebPushMessage = Schema.Struct({
  kind: Schema.Literals([
    "waiting_for_approval",
    "waiting_for_input",
    "completed",
    "failed",
    "limited",
    "test",
  ]),
  title: Schema.String,
  tag: Schema.String,
  at: Schema.Number,
  environmentId: EnvironmentId,
  threadId: Schema.NullOr(ThreadId),
});
export type WebPushMessage = typeof WebPushMessage.Type;

export class WebPushError extends Schema.TaggedError<WebPushError>()("WebPushError", {
  reason: Schema.Literals(["endpoint-refused", "not-subscribed", "not-delivered", "storage"]),
  status: Schema.optionalKey(Schema.Int),
}) {
  override get message(): string {
    switch (this.reason) {
      case "endpoint-refused":
        return "The push service has no public address.";
      case "not-subscribed":
        return "This device is not subscribed to push notifications.";
      case "not-delivered":
        return this.status === undefined
          ? "The push service could not be reached."
          : `The push service answered with status ${this.status}.`;
      case "storage":
        return "The push subscription could not be read or saved.";
    }
  }
}
