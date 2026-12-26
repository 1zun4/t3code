import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as Cargo from "./Cargo.ts";
import * as Destination from "./Destination.ts";
import * as Logbook from "./Logbook.ts";
import * as Staging from "./Staging.ts";

const NO_STORE = { "cache-control": "no-store" };

export const answer = (status: number, body: unknown) =>
  HttpServerResponse.jsonUnsafe(body, { status, headers: NO_STORE });
export const refusal = (status: number, error: string) => answer(status, { error });

const decodeOrder = Schema.decodeUnknownEffect(Schema.fromJsonString(Cargo.Order));
const decodeSource = Schema.decodeUnknownEffect(Cargo.Order.fields.source);
const encodeAnswer = Schema.encodeEffect(Schema.toCodecJson(Cargo.Answer));
const decodeSeal = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ sha256: Schema.String })),
);
export const decodePart = Schema.decodeUnknownEffect(
  Schema.Struct({
    offset: Schema.NumberFromString.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0)),
    total: Schema.NumberFromString.check(Schema.isInt(), Schema.isGreaterThan(0)),
  }),
);
const isMoveId = Schema.is(Cargo.MoveId);
const isRefused = Schema.is(Staging.StagingRefusedError);

export const admitLink = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (request.headers.origin !== undefined) return refusal(403, "origin_not_allowed");
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const client = yield* auth.authenticateMcpClient(request).pipe(Effect.option);
  if (client._tag === "None") return refusal(401, "unauthorized");
  const { managedPolicy } = yield* ServerSettings.ServerSettingsService;
  if (managedPolicy?.limits?.linkedEnvironments === false) {
    return refusal(403, "linked_environments_off");
  }
  return client.value.peerLink && client.value.access === "full-access"
    ? client.value
    : refusal(403, "full_access_link_required");
});

export const query = Effect.map(HttpServerRequest.HttpServerRequest, (request) =>
  Object.fromEntries(new URLSearchParams(request.url.split("?", 2)[1] ?? "")),
);

export const readBody = Effect.fnUntraced(function* (limit: number) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  return yield* request.arrayBuffer.pipe(
    Effect.map((body) => new Uint8Array(body)),
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(limit)),
  );
});
const readText = readBody(8 * 1024 * 1024).pipe(
  Effect.map((body) => new TextDecoder().decode(body)),
);

const probeRoute = HttpRouter.add(
  "GET",
  Cargo.ROUTE,
  Effect.gen(function* () {
    const client = yield* admitLink;
    if (HttpServerResponse.isHttpServerResponse(client)) return client;
    const { driver = "", instance = "" } = yield* query;
    const destination = yield* Destination.Destination;
    return yield* destination
      .provider(ProviderDriverKind.make(driver), ProviderInstanceId.make(instance))
      .pipe(
        Effect.match({
          onSuccess: () => HttpServerResponse.empty({ status: 204, headers: NO_STORE }),
          onFailure: (error) => refusal(409, error.message),
        }),
      );
  }),
);

const moveRoute = <E, R>(
  method: "GET" | "POST" | "PUT",
  step: string,
  handle: (
    move: string,
    sessionId: string,
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E | Staging.StagingRefusedError, R>,
) =>
  HttpRouter.add(
    method,
    `${Cargo.ROUTE}/:move${step}`,
    Effect.gen(function* () {
      const client = yield* admitLink;
      if (HttpServerResponse.isHttpServerResponse(client)) return client;
      const { move } = yield* HttpRouter.params;
      if (!isMoveId(move)) return refusal(400, "invalid_request");
      return yield* handle(move, client.sessionId).pipe(
        Effect.catch((error) =>
          Effect.succeed(
            isRefused(error)
              ? refusal(error.status, error.message)
              : refusal(400, "invalid_request"),
          ),
        ),
      );
    }),
  );

const prepareRoute = moveRoute("POST", "/prepare", (move, sessionId) =>
  Effect.gen(function* () {
    const order = yield* readText.pipe(Effect.flatMap(decodeOrder));
    const staging = yield* Staging.Staging;
    const prepared = yield* staging.prepare(move, sessionId, order);
    return answer(200, yield* encodeAnswer(prepared));
  }),
);

const arrivedRoute = moveRoute("GET", "", (move) =>
  Effect.gen(function* () {
    const source = yield* query.pipe(Effect.flatMap(decodeSource));
    const logbook = yield* Logbook.Logbook;
    const { neighbours } = yield* logbook.thread(yield* Staging.threadIdOf(source, move));
    const folders = yield* logbook.folders;
    const arrived = Object.entries(neighbours).flatMap(([there, { path }]) => {
      const one = path === null ? undefined : folders[path]?.counterparts[source.environmentId];
      return one?.path === there ? [[there, one.files] as const] : [];
    });
    return answer(200, {
      arrived: Object.fromEntries(arrived),
    } satisfies typeof Cargo.Arrived.Type);
  }),
);

const partRoute = moveRoute("PUT", "", (move, sessionId) =>
  Effect.gen(function* () {
    const { offset, total } = yield* query.pipe(Effect.flatMap(decodePart));
    const bytes = yield* readBody(Cargo.PART_BYTES * 2).pipe(Effect.flatMap(Cargo.expand));
    const staging = yield* Staging.Staging;
    const { received, accepted } = yield* staging.receive(move, sessionId, {
      offset,
      total,
      bytes,
    });
    return answer(accepted ? 200 : 409, { received });
  }),
);

const sealRoute = moveRoute("POST", "/seal", (move, sessionId) =>
  Effect.gen(function* () {
    const { sha256 } = yield* readText.pipe(Effect.flatMap(decodeSeal));
    const staging = yield* Staging.Staging;
    yield* staging.seal(move, sessionId, sha256);
    return HttpServerResponse.empty({ status: 204, headers: NO_STORE });
  }),
);

export const layer = Layer.mergeAll(probeRoute, prepareRoute, arrivedRoute, partRoute, sealRoute);
