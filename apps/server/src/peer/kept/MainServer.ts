import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import { LINK_EXPIRES_AT_HEADER } from "../../mcp/McpInvocationContext.ts";
import * as Cargo from "../cargo/Cargo.ts";
import * as PeerLinks from "../PeerLinks.ts";
import * as Wire from "./Wire.ts";

export class MainServerError extends Schema.TaggedError<MainServerError>()("MainServerError", {
  status: Schema.NullOr(Schema.Number),
  detail: Schema.String,
}) {
  override get message(): string {
    return this.detail;
  }
}

const decodeRefusal = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.String })),
);

const refusalOf = (status: number, body: string) => {
  const reason = Option.getOrUndefined(decodeRefusal(body))?.error;
  if (reason?.includes(" ")) return reason;
  if (status === 401 || status === 403) {
    return "The link to the main server ended or no longer has full access. Link it again with full access.";
  }
  return status === 404
    ? "The main server runs a T3 Code version that cannot keep copies. Update it."
    : `The main server answered HTTP ${status}.`;
};

export const isMainServerError = Schema.is(MainServerError);

const isUnreached = (error: unknown) =>
  isMainServerError(error) &&
  (error.status === null || (error.status >= 502 && error.status <= 504));

export const refusesAll = (error: unknown) =>
  isMainServerError(error) &&
  (error.status === null || [401, 403, 410].includes(error.status) || error.status > 500);

export const persistently = <A, E, R>(asking: Effect.Effect<A, E, R>) =>
  asking.pipe(
    Effect.retry({
      while: isUnreached,
      times: 10,
      schedule: Schedule.exponential("500 millis").pipe(
        Schedule.modifyDelay(({ duration }) =>
          Effect.succeed(Duration.min(duration, Duration.seconds(30))),
        ),
      ),
    }),
  );

export const connect = Effect.fn("MainServer.connect")(function* (main: EnvironmentId) {
  const links = yield* PeerLinks.PeerLinks;
  const client = yield* HttpClient.HttpClient;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const own = yield* environment.getEnvironmentId;
  const { link, url, token } = yield* links.resolve(main).pipe(
    Effect.mapError(({ message, reason }) => {
      const isGone = reason === "unknown_link" || reason === "expired";
      return new MainServerError({
        status: isGone ? 410 : reason === "disabled" ? 403 : null,
        detail: message,
      });
    }),
  );
  if (link.access !== "full-access") {
    return yield* new MainServerError({
      status: 403,
      detail: `The link to ${link.label} needs full access to keep copies there. Link it again with full access.`,
    });
  }
  let until = link.expiresAt;

  const ask = Effect.fn("MainServer.ask")(
    function* (build: (route: string) => HttpClientRequest.HttpClientRequest) {
      const request = build(`${url}${Wire.ROUTE}/${own}`).pipe(
        HttpClientRequest.bearerToken(token),
      );
      const bytes = request.body._tag === "Uint8Array" ? request.body.contentLength : 0;
      const { status, body, expiresAt } = yield* client.execute(request).pipe(
        Effect.flatMap((response) =>
          Effect.map(response.text, (text) => ({
            status: response.status,
            body: text,
            expiresAt: response.headers[LINK_EXPIRES_AT_HEADER],
          })),
        ),
        Effect.timeout(Duration.seconds(60 + bytes / 10_000)),
        Effect.mapError(
          // oxlint-disable-next-line t3code/require-error-cause -- the request error names the link's address
          () => new MainServerError({ status: null, detail: `${link.label} did not answer.` }),
        ),
      );
      const renewed = Option.flatMap(Option.fromNullishOr(expiresAt), DateTime.make);
      if (Option.isSome(renewed) && DateTime.isGreaterThan(renewed.value, until)) {
        until = DateTime.toUtc(renewed.value);
        yield* links.recordExpiry(main, until);
      }
      if (status === 200 || status === 204 || (status === 409 && body.includes('"received"'))) {
        return body;
      }
      return yield* new MainServerError({ status, detail: refusalOf(status, body) });
    },
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
  );

  const post = Effect.fn("MainServer.post")(function* (step: string, json: string) {
    const body = yield* Cargo.compress(new TextEncoder().encode(json));
    return yield* ask((route) =>
      HttpClientRequest.post(`${route}/${step}`).pipe(
        HttpClientRequest.bodyUint8Array(body, "application/zstd"),
      ),
    );
  });

  return { id: main, label: link.label, ask, post };
});

export type MainServer = Effect.Success<ReturnType<typeof connect>>;
