import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Sse from "effect/encoding/Sse";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { eventStreamResponse } from "../eventStreamResponse.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerSettings from "../serverSettings.ts";
import { loginFormats, nextStep, type Login, type LoginFormat } from "./loginFormats.ts";
import * as ProviderInstanceRegistry from "./ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";

const ROUTE = "/api/links/logins";
const NO_STORE = { "cache-control": "no-store" };

const Json = Schema.Record(Schema.String, Schema.Unknown);
const SharedLogin = Schema.Struct({ instanceId: ProviderInstanceId, login: Schema.NullOr(Json) });
const encodeEvent = Schema.encodeEffect(Schema.fromJsonString(SharedLogin));
const decodeEvent = Schema.decodeUnknownOption(Schema.fromJsonString(SharedLogin));
const decodeBody = Schema.decodeUnknownEffect(SharedLogin);
const decodeFile = Schema.decodeUnknownEffect(Schema.fromJsonString(Json));
const encodeFile = Schema.encodeEffect(Schema.fromJsonString(Json));
const Paths = Schema.fromJsonString(Schema.Array(Schema.String));
const decodePaths = Schema.decodeUnknownEffect(Paths);
const encodePaths = Schema.encodeEffect(Paths);

class SharedLoginsError extends Schema.TaggedError<SharedLoginsError>()("SharedLoginsError", {
  message: Schema.String,
}) {}

interface LoginFile {
  readonly instance: ProviderInstance;
  readonly format: LoginFormat;
  readonly path: string;
}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { stateDir } = yield* ServerConfig.ServerConfig;
  const registry = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const http = yield* HttpClient.HttpClient;
  const links = yield* PeerLinks.PeerLinks;
  const context = yield* Effect.context<FileSystem.FileSystem | Path.Path>();

  const files = registry.listInstances.pipe(
    Effect.map((instances) =>
      instances.flatMap((instance): LoginFile[] => {
        const format = loginFormats[instance.driverKind];
        const binding = instance.auth?.credentialBinding;
        return instance.enabled &&
          format &&
          binding?.owner === "provider" &&
          binding.key.startsWith(format.credentialKeyPrefix)
          ? [
              {
                instance,
                format,
                path: path.join(binding.key.slice(format.credentialKeyPrefix.length), format.file),
              },
            ]
          : [];
      }),
    ),
  );

  const contents = (file: LoginFile) =>
    fs.readFileString(file.path).pipe(
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed("{}")),
      Effect.flatMap(decodeFile),
    );
  const read = (file: LoginFile) =>
    contents(file).pipe(
      Effect.map((current): Login | null | undefined => file.format.read(current)),
      Effect.orElseSucceed(() => undefined),
    );
  const write = Effect.fnUntraced(function* (file: LoginFile, login: Login | null) {
    const before = yield* contents(file);
    const next = file.format.write(before, login);
    if (next === null) yield* fs.remove(file.path, { force: true });
    else {
      yield* writeFileStringAtomically({
        filePath: file.path,
        contents: yield* encodeFile(next),
      }).pipe(Effect.provide(context));
    }
    const previous = file.format.read(before);
    if (login && previous && file.format.signedInAt(previous) === file.format.signedInAt(login))
      return;
    yield* file.instance.invalidateCaches ?? Effect.void;
    yield* providers.refreshInstance(file.instance.instanceId).pipe(Effect.forkDetach);
  });

  const watch = (file: LoginFile) =>
    Stream.merge(
      fs.watch(path.dirname(file.path)).pipe(
        Stream.filter((event) => path.basename(event.path) === file.format.file),
        Stream.catchCause(() => Stream.empty),
      ),
      Stream.tick("5 seconds"),
    ).pipe(
      Stream.mapEffect(() => read(file)),
      Stream.filter((login) => login !== undefined),
      Stream.changesWith((a, b) => JSON.stringify(a) === JSON.stringify(b)),
      Stream.map((login) => ({ file, login: login ?? null })),
    );
  const logins = Stream.concat(Stream.succeed(undefined), registry.streamChanges).pipe(
    Stream.switchMap(() =>
      Stream.unwrap(
        files.pipe(
          Effect.map((all) => Stream.mergeAll(all.map(watch), { concurrency: "unbounded" })),
        ),
      ),
    ),
  );

  const nextTry = new Map<string, number>();
  const renew = files.pipe(
    Effect.flatMap(
      Effect.forEach(
        Effect.fnUntraced(function* (file) {
          const login = yield* read(file);
          if (!login || !file.format.renewable(login)) return;
          const now = yield* Clock.currentTimeMillis;
          const late = now - file.format.expiresAt(login);
          if (late <= -4 * 60_000) nextTry.delete(file.path);
          else if (now >= (nextTry.get(file.path) ?? 0)) {
            nextTry.set(file.path, now + late / 10);
            yield* providers.refreshUsageLimits(file.instance.instanceId, { fresh: true });
          }
        }),
        { discard: true },
      ),
    ),
    Effect.repeat(Schedule.spaced("1 minute")),
  );

  const borrow = Effect.fn("SharedLogins.borrow")(function* (owner: EnvironmentId) {
    const signedInPath = path.join(stateDir, "shared-logins.json");
    const signedIn = new Set(
      yield* fs.readFileString(signedInPath).pipe(
        Effect.flatMap(decodePaths),
        Effect.orElseSucceed((): ReadonlyArray<string> => []),
      ),
    );
    const remember = Effect.fnUntraced(function* (file: LoginFile, present: boolean) {
      if (signedIn.has(file.path) === present) return;
      if (present) signedIn.add(file.path);
      else signedIn.delete(file.path);
      yield* writeFileStringAtomically({
        filePath: signedInPath,
        contents: yield* encodePaths([...signedIn]),
      }).pipe(Effect.provide(context));
    });
    const owned = new Map<ProviderInstanceId, Login | null>();
    const lock = yield* Semaphore.make(1);
    const ask = (request: (url: string) => HttpClientRequest.HttpClientRequest) =>
      links.resolve(owner).pipe(
        Effect.flatMap((peer) =>
          HttpClient.withScope(http)
            .execute(request(`${peer.url}${ROUTE}`).pipe(HttpClientRequest.bearerToken(peer.token)))
            .pipe(Effect.timeout(PeerLinks.probeTimeout(peer.url))),
        ),
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
        Effect.filterOrFail(
          (response) => response.status === 200 || response.status === 204,
          (response) => new SharedLoginsError({ message: `HTTP ${response.status}` }),
        ),
      );
    const send = (instanceId: ProviderInstanceId, login: Login) =>
      ask((url) =>
        HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe({ instanceId, login })),
      ).pipe(Effect.scoped, Effect.retry({ times: 5, schedule: Schedule.spaced("2 seconds") }));
    const reconcile = (file: LoginFile) =>
      lock.withPermit(
        Effect.gen(function* () {
          const id = file.instance.instanceId;
          const login = owned.get(id);
          const local = yield* read(file);
          if (local === undefined) yield* remember(file, true);
          if (login === undefined || local === undefined) return;
          const next = nextStep(file.format, login, local, signedIn.has(file.path));
          if (local) yield* remember(file, next !== "forget");
          if (next === "send" && local) yield* send(id, local);
          if (next === "borrow" || next === "forget") yield* write(file, login);
          if (next === "borrow") yield* remember(file, true);
        }).pipe(
          Effect.catchCause(() =>
            Effect.logWarning("Could not share a provider login.", {
              instanceId: file.instance.instanceId,
            }),
          ),
        ),
      );
    const receive = Effect.gen(function* () {
      const response = yield* ask(HttpClientRequest.get);
      yield* links.recordOutcome(owner, { error: null });
      const expiresAt = Option.flatMap(
        Option.fromNullishOr(response.headers[McpInvocationContext.LINK_EXPIRES_AT_HEADER]),
        DateTime.make,
      );
      if (Option.isSome(expiresAt)) yield* links.recordExpiry(owner, expiresAt.value);
      yield* response.stream.pipe(
        Stream.timeoutOrElse({ duration: "30 seconds", orElse: () => Stream.empty }),
        Stream.decodeText,
        Stream.pipeThroughChannel(Sse.decode()),
        Stream.runForEach((event) =>
          Option.match(decodeEvent(event.data), {
            onNone: () => Effect.void,
            onSome: Effect.fnUntraced(function* ({ instanceId, login }) {
              owned.set(instanceId, login);
              const file = (yield* files).find((entry) => entry.instance.instanceId === instanceId);
              if (file) yield* reconcile(file);
            }),
          }),
        ),
      );
    }).pipe(
      Effect.scoped,
      Effect.ignoreCause({ log: "Debug" }),
      Effect.repeat(Schedule.spaced("5 seconds")),
    );
    yield* Effect.all([receive, logins.pipe(Stream.runForEach(({ file }) => reconcile(file)))], {
      concurrency: "unbounded",
      discard: true,
    });
  });

  return { files, read, write, logins, renew, borrow };
});

const refuse = (status: number, error: string) =>
  HttpServerResponse.jsonUnsafe({ error }, { status, headers: NO_STORE });

const admit = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (request.headers.origin !== undefined) return refuse(403, "origin_not_allowed");
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const limits = (yield* ServerSettings.ServerSettingsService).managedPolicy?.limits;
  const verify = auth.authenticateMcpClient(request).pipe(Effect.option);
  const client = yield* verify;
  if (Option.isNone(client)) return refuse(401, "unauthorized");
  if (
    !client.value.peerLink ||
    client.value.access !== "full-access" ||
    limits?.linkedEnvironments === false ||
    (limits?.maxRuntimeMode !== undefined && limits.maxRuntimeMode !== "full-access")
  ) {
    return refuse(403, "not_a_full_access_link");
  }
  return {
    request,
    linkExpiresAt: client.value.linkExpiresAt,
    revoked: verify.pipe(
      Effect.repeat({ schedule: Schedule.spaced("30 seconds"), until: Option.isNone }),
    ),
  };
});

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { stateDir } = yield* ServerConfig.ServerConfig;
    const saved = yield* fs
      .readFileString(path.join(stateDir, "main-server"))
      .pipe(Effect.orElseSucceed(() => ""));
    if (saved.trim() === "") return Layer.empty;
    const owner = EnvironmentId.make(saved.trim());
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const shared = yield* make;
    if (owner !== (yield* environment.getEnvironmentId)) {
      return Layer.effectDiscard(shared.borrow(owner).pipe(Effect.forkScoped));
    }
    const lend = HttpRouter.add(
      "GET",
      ROUTE,
      Effect.gen(function* () {
        const link = yield* admit;
        if (HttpServerResponse.isHttpServerResponse(link)) return link;
        const response = eventStreamResponse(
          shared.logins.pipe(
            Stream.map(({ file, login }) => ({
              instanceId: file.instance.instanceId,
              login: login && file.format.lend(login),
            })),
            Stream.interruptWhen(link.revoked),
          ),
          encodeEvent,
        );
        return link.linkExpiresAt === undefined
          ? response
          : HttpServerResponse.setHeader(
              response,
              McpInvocationContext.LINK_EXPIRES_AT_HEADER,
              DateTime.formatIso(link.linkExpiresAt),
            );
      }),
    );
    const take = HttpRouter.add(
      "POST",
      ROUTE,
      Effect.gen(function* () {
        const link = yield* admit;
        if (HttpServerResponse.isHttpServerResponse(link)) return link;
        const body = yield* link.request.json.pipe(
          Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(64 * 1024)),
          Effect.flatMap(decodeBody),
          Effect.option,
        );
        if (Option.isNone(body) || !body.value.login) return refuse(400, "invalid_request");
        const { instanceId, login } = body.value;
        const file = (yield* shared.files).find(
          (entry) => entry.instance.instanceId === instanceId,
        );
        if (!file) return refuse(404, "unknown_instance");
        const sent = file.format.read(file.format.write({}, login) ?? {});
        const current = yield* shared.read(file);
        if (!sent || !file.format.renewable(sent) || current === undefined) {
          return refuse(400, "invalid_request");
        }
        if (!current || file.format.signedInAt(sent) > file.format.signedInAt(current)) {
          yield* shared.write(file, sent);
          yield* Effect.logInfo("Took over a provider sign-in from a linked environment.", {
            instanceId,
          });
        }
        return HttpServerResponse.empty({ status: 204, headers: NO_STORE });
      }).pipe(Effect.orElseSucceed(() => refuse(500, "login_not_saved"))),
    );
    return Layer.mergeAll(lend, take, Layer.effectDiscard(shared.renew.pipe(Effect.forkScoped)));
  }),
);
