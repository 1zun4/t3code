import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { EnvironmentId as EnvironmentIdSchema } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import type * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import { LINK_EXPIRES_AT_HEADER } from "../../mcp/McpInvocationContext.ts";
import * as Cargo from "../cargo/Cargo.ts";
import { admitLink, answer, decodePart, query, readBody, refusal } from "../cargo/http.ts";
import * as Staging from "../cargo/Staging.ts";
import * as Shelf from "./Shelf.ts";
import * as Waking from "./Waking.ts";
import * as Wire from "./Wire.ts";

const isEnvironmentId = Schema.is(EnvironmentIdSchema);
const isCopyId = Schema.is(Cargo.MoveId);
const isRefused = Schema.is(Staging.StagingRefusedError);
const isShelfError = Schema.is(Shelf.ShelfError);
const decodeProtocol = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ protocol: Schema.Int })),
);
const decodeHello = Schema.decodeUnknownEffect(Schema.fromJsonString(Wire.Hello));
const decodeGoodbye = Schema.decodeUnknownEffect(Schema.fromJsonString(Wire.Goodbye));
const decodeSeal = Schema.decodeUnknownEffect(Schema.fromJsonString(Wire.Seal));
const decodeForget = Schema.decodeUnknownEffect(Schema.fromJsonString(Wire.Forget));

const readText = readBody(Cargo.PART_BYTES).pipe(
  Effect.flatMap(Cargo.expand),
  Effect.map((bytes) => new TextDecoder().decode(bytes)),
);

type Client = Effect.Success<
  ReturnType<EnvironmentAuth.EnvironmentAuth["Service"]["authenticateMcpClient"]>
>;

const wordings: Readonly<Record<number, string>> = {
  413: "The files of this thread are too large to copy (over 2 GB).",
  422: "The copy arrived damaged and is sent again.",
};

const route = <E, R>(
  method: "GET" | "POST" | "PUT",
  step: `/${string}`,
  handle: (
    environmentId: EnvironmentId,
    client: Client,
    copy: string,
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
) =>
  HttpRouter.add(
    method,
    `${Wire.ROUTE}/:environment${step}`,
    Effect.gen(function* () {
      const client = yield* admitLink;
      if (HttpServerResponse.isHttpServerResponse(client)) return client;
      const { environment, copy = "" } = yield* HttpRouter.params;
      if (!isEnvironmentId(environment) || (step.includes(":copy") && !isCopyId(copy))) {
        return refusal(400, "invalid_request");
      }
      const shelf = yield* Shelf.Shelf;
      const handled = Effect.gen(function* () {
        return (yield* shelf.isOwn(environment, client.sessionId))
          ? yield* handle(environment, client, copy)
          : refusal(
              403,
              "Another link already keeps the copies of this machine here. Revoke the old one on the main server.",
            );
      });
      const response = yield* handled.pipe(
        Effect.catch((error) =>
          Effect.succeed(
            isRefused(error)
              ? refusal(error.status, wordings[error.status] ?? error.message)
              : isShelfError(error)
                ? refusal(500, error.message)
                : refusal(400, "invalid_request"),
          ),
        ),
      );
      return client.linkExpiresAt === undefined
        ? response
        : HttpServerResponse.setHeader(
            response,
            LINK_EXPIRES_AT_HEADER,
            DateTime.formatIso(client.linkExpiresAt),
          );
    }),
  );

const helloRoute = route("POST", "/hello", (environmentId, { sessionId }) =>
  Effect.gen(function* () {
    const text = yield* readText;
    const { protocol } = yield* decodeProtocol(text);
    if (protocol !== Wire.PROTOCOL) {
      return refusal(
        426,
        "The main server runs a T3 Code version that keeps copies another way. Update T3 Code on both machines.",
      );
    }
    const waking = yield* Waking.Waking;
    return answer(200, yield* waking.welcome(environmentId, sessionId, yield* decodeHello(text)));
  }),
);

const threadsRoute = route("GET", "/threads", (environmentId) =>
  Effect.gen(function* () {
    const shelf = yield* Shelf.Shelf;
    const entries = yield* shelf.entries(environmentId);
    return answer(200, { threads: [...entries.values()].map(Shelf.keptOf) });
  }),
);

const partRoute = route("PUT", "/copies/:copy", (environmentId, _client, copy) =>
  Effect.gen(function* () {
    const { offset, total } = yield* query.pipe(Effect.flatMap(decodePart));
    const bytes = yield* readBody(Cargo.PART_BYTES * 2).pipe(Effect.flatMap(Cargo.expand));
    const shelf = yield* Shelf.Shelf;
    const { received, accepted } = yield* shelf.receive(environmentId, copy, {
      offset,
      total,
      bytes,
    });
    return answer(accepted ? 200 : 409, { received });
  }),
);

const sealRoute = route("POST", "/copies/:copy/seal", (environmentId, _client, copy) =>
  Effect.gen(function* () {
    const { sha256 } = yield* readText.pipe(Effect.flatMap(decodeSeal));
    const shelf = yield* Shelf.Shelf;
    return answer(200, yield* shelf.seal(environmentId, copy, sha256));
  }),
);

const goodbyeRoute = route("POST", "/goodbye", (environmentId) =>
  Effect.gen(function* () {
    const goodbye = yield* readText.pipe(Effect.flatMap(decodeGoodbye));
    const waking = yield* Waking.Waking;
    return answer(200, { accepted: yield* waking.part(environmentId, goodbye) });
  }),
);

const forgetRoute = route("POST", "/forget", (environmentId) =>
  Effect.gen(function* () {
    const { threads } = yield* readText.pipe(Effect.flatMap(decodeForget));
    const shelf = yield* Shelf.Shelf;
    yield* shelf.remove(environmentId, threads);
    return answer(200, {});
  }),
);

export const layer = Layer.mergeAll(
  helloRoute,
  threadsRoute,
  partRoute,
  sealRoute,
  goodbyeRoute,
  forgetRoute,
);
