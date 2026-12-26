import * as NodeHttp2 from "node:http2";
import * as NodeNet from "node:net";
import * as NodeTls from "node:tls";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ExecutionEnvironmentDescriptor } from "@t3tools/contracts/environment";
import { WebPushError, WebPushMessage, WebPushSubscription } from "@t3tools/contracts/webPush";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Aead from "effect/crypto/Aead";
import * as Kdf from "effect/crypto/Kdf";
import * as KeyAgreement from "effect/crypto/KeyAgreement";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Jwk from "effect/jose/Jwk";
import * as Jwt from "effect/jose/Jwt";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as Tracer from "effect/Tracer";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpWebhookTransport from "../mcp/McpWebhookTransport.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  finishedThread,
  makeThreadSource,
  second,
  THREAD_ID,
  waitingThread,
  workingThread,
} from "./threadSource.testkit.ts";
import * as WebPush from "./WebPush.ts";

interface PushRequest {
  readonly path: string;
  readonly headers: Readonly<Record<string, string | ReadonlyArray<string> | undefined>>;
  readonly body: Buffer;
}

const TEST_KEY = `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg3EwCztQysKTvzdcR
g0LWq+axzUd4tHi9PyMdqh7PlGShRANCAARfQpoLgv/tOsHWCLriDza7Ruaey2b7
mR/nS6mLu6W7+agkEqDm0mE3F/ngpPjL4Jj0IGadeMcKNKFRSBgiLdfn
-----END PRIVATE KEY-----
`;
const TEST_CERT = `-----BEGIN CERTIFICATE-----
MIIBsDCCAVagAwIBAgIUWbn2Wt5kTxii1UU57NJMt/wTaUgwCgYIKoZIzj0EAwIw
JDEiMCAGA1UEAwwZdDNjb2RlIG91dGJvdW5kIGh0dHAgdGVzdDAgFw0yNjEwMTEy
MjQyMzZaGA8yMTI2MDkxNzIyNDIzNlowJDEiMCAGA1UEAwwZdDNjb2RlIG91dGJv
dW5kIGh0dHAgdGVzdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABF9CmguC/+06
wdYIuuIPNrtG5p7LZvuZH+dLqYu7pbv5qCQSoObSYTcX+eCk+MvgmPQgZp14xwo0
oVFIGCIt1+ejZDBiMB0GA1UdDgQWBBSsekAc30Q/zdIE/tvVDQKJL5oiCDAfBgNV
HSMEGDAWgBSsekAc30Q/zdIE/tvVDQKJL5oiCDAPBgNVHRMBAf8EBTADAQH/MA8G
A1UdEQQIMAaHBH8AAAEwCgYIKoZIzj0EAwIDSAAwRQIgebUrkyP56242EJB7nCV7
A+Ke/q0rNPya3fjQa9O5B+kCIQC1SfmdNaFcNJ4JINlus4FfrRnfKiADS2MIJR9f
99BN0A==
-----END CERTIFICATE-----
`;

const pushService = Effect.acquireRelease(
  Effect.gen(function* () {
    const requests = yield* Queue.unbounded<PushRequest>();
    const statuses = new Map<string, number>();
    const trusted = NodeTls.getCACertificates("default");
    NodeTls.setDefaultCACertificates([...trusted, TEST_CERT]);
    const server = NodeHttp2.createSecureServer(
      { allowHTTP1: true, key: TEST_KEY, cert: TEST_CERT },
      (request, response) => {
        const chunks: Array<Buffer> = [];
        request.on("data", (chunk: Buffer) => chunks.push(chunk));
        request.on("end", () => {
          const path = request.url ?? "";
          response.writeHead(statuses.get(path) ?? 201).end();
          Queue.offerUnsafe(requests, {
            path,
            headers: request.headers,
            body: Buffer.concat(chunks),
          });
        });
      },
    );
    yield* Effect.callback<void>((resume) => {
      server.listen(0, "127.0.0.1", () => resume(Effect.void));
    });
    const origin = `https://127.0.0.1:${(server.address() as NodeNet.AddressInfo).port}`;
    return { origin, requests, statuses, server, trusted };
  }),
  ({ server, trusted }) =>
    Effect.sync(() => {
      server.close();
      NodeTls.setDefaultCACertificates(trusted);
    }),
);

const decodeMessage = Schema.decodeUnknownEffect(Schema.fromJsonString(WebPushMessage));
const utf8 = (text: string) => new TextEncoder().encode(text);

const makeBrowser = Effect.fnUntraced(function* (endpoint: string) {
  const keyAgreement = yield* KeyAgreement.KeyAgreement;
  const { privateKey, publicKey } = yield* keyAgreement.generateKeyPair(KeyAgreement.ecdhP256);
  const browserKey = yield* KeyAgreement.toBytes(publicKey);
  const auth = yield* (yield* SecureRandom.SecureRandom).randomBytes(16);
  return {
    subscription: {
      endpoint,
      p256dh: Base64Url.encode(browserKey),
      auth: Base64Url.encode(auth),
      notifyOnCompletion: true,
    } satisfies WebPushSubscription,
    read: Effect.fnUntraced(function* ({ body }: PushRequest) {
      const kdf = yield* Kdf.Kdf;
      const aead = yield* Aead.Aead;
      const salt = body.subarray(0, 16);
      const messageKey = body.subarray(21, 86);
      const inputKey = yield* kdf.derive(
        Kdf.hkdfSha256,
        yield* keyAgreement.deriveSharedSecret(
          privateKey,
          yield* KeyAgreement.publicKey(KeyAgreement.ecdhP256, messageKey),
        ),
        {
          salt: auth,
          info: Buffer.concat([utf8("WebPush: info\0"), browserKey, messageKey]),
          length: 32,
        },
      );
      const contentKey = yield* kdf.derive(Kdf.hkdfSha256, inputKey, {
        salt,
        info: utf8("Content-Encoding: aes128gcm\0"),
        length: 16,
      });
      const nonce = yield* kdf.derive(Kdf.hkdfSha256, inputKey, {
        salt,
        info: utf8("Content-Encoding: nonce\0"),
        length: 12,
      });
      const padded = yield* aead.decrypt(
        yield* Aead.key(Aead.aes128Gcm, contentKey),
        body.subarray(86),
        { nonce },
      );
      return yield* decodeMessage(new TextDecoder().decode(padded.slice(0, padded.lastIndexOf(2))));
    }),
  };
});

const verifiedClaims = Effect.fnUntraced(function* (request: PushRequest, publicKey: string) {
  const [, token = "", key = ""] =
    /^vapid t=([^,]+), k=(.+)$/.exec(String(request.headers["authorization"])) ?? [];
  expect(key).toBe(publicKey);
  const point = yield* Effect.fromResult(Base64Url.decode(key));
  const verified = yield* Jwt.verify(
    Schema.Struct({ aud: Schema.String, exp: Schema.Int }),
    token,
    yield* Jwk.importPublic(
      {
        kty: "EC",
        crv: "P-256",
        x: Base64Url.encode(point.slice(1, 33)),
        y: Base64Url.encode(point.slice(33)),
      },
      "ES256",
    ),
    { typ: "JWT", requiredClaims: ["exp", "sub"] },
  );
  return verified.claims;
});

const ENVIRONMENT_ID = EnvironmentId.make("environment");

const layerDependencies = Layer.mergeAll(
  SessionStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
  ServerSettings.layerTest(),
).pipe(
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(
    Layer.mergeAll(
      Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(ENVIRONMENT_ID),
      }),
      Layer.succeed(ServerEnvironment.ServerEnvironment, {
        getEnvironmentId: Effect.succeed(ENVIRONMENT_ID),
        getDescriptor: Effect.succeed<ExecutionEnvironmentDescriptor>({
          environmentId: ENVIRONMENT_ID,
          label: "Workshop",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "0.0.0",
          capabilities: { repositoryIdentity: true },
        }),
      }),
    ),
  ),
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-web-push-test-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const allowHost = (host: string) =>
  Effect.provide(
    ConfigProvider.layer(
      ConfigProvider.fromEnv({ env: { [McpWebhookTransport.ALLOWED_HOSTS_ENV]: host } }),
    ),
  );

it.effect("sends encrypted alerts only the subscribed browser can read", () =>
  Effect.gen(function* () {
    const { origin, requests } = yield* pushService;
    const { change, source } = yield* makeThreadSource;
    const { sessionId } = yield* (yield* SessionStore.SessionStore).issue();
    const webPush = yield* WebPush.makeWithSource(source);
    const browser = yield* makeBrowser(`${origin}/phone`);
    const spans: Array<Tracer.NativeSpan> = [];
    const tracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });
    yield* webPush.setSubscription(sessionId, browser.subscription);

    yield* change(waitingThread("request", second(1)));
    const request = yield* Queue.take(requests);
    const message = yield* browser.read(request);
    expect(message).toMatchObject({
      kind: "waiting_for_approval",
      title: "Port the cart totals",
      at: 1_000,
      environmentId: ENVIRONMENT_ID,
      threadId: THREAD_ID,
    });
    expect(request.path).toBe("/phone");
    expect(request.headers).toMatchObject({
      "content-encoding": "aes128gcm",
      topic: message.tag,
      urgency: "high",
    });
    expect(request.body.includes("Port the cart")).toBe(false);
    const claims = yield* verifiedClaims(request, yield* webPush.publicKey);
    expect(claims.aud).toBe(origin);
    expect(claims.exp).toBeLessThanOrEqual(24 * 60 * 60);

    yield* webPush.sendTest(sessionId).pipe(Effect.withTracer(tracer));
    const test = yield* Queue.take(requests);
    expect(yield* browser.read(test)).toMatchObject({
      kind: "test",
      title: "Workshop",
      threadId: null,
    });
    expect(test.body.length).toBe(request.body.length);
    expect(spans.map(({ name }) => name)).toContain("WebPush.send");
    expect(
      spans.flatMap(({ attributes }) => [...attributes.values()].map(String)).join("\n"),
    ).not.toContain(origin);
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("stops sending to signed-out, expired and unsubscribed browsers", () =>
  Effect.gen(function* () {
    const { origin, requests, statuses } = yield* pushService;
    statuses.set("/gone", 410);
    const { change, source } = yield* makeThreadSource;
    const sessions = yield* SessionStore.SessionStore;
    const webPush = yield* WebPush.makeWithSource(source);
    const subscribe = Effect.fnUntraced(function* (
      path: string,
      options?: Parameters<typeof sessions.issue>[0],
    ) {
      const { sessionId } = yield* sessions.issue(options);
      yield* webPush.setSubscription(
        sessionId,
        (yield* makeBrowser(`${origin}/${path}`)).subscription,
      );
      return sessionId;
    });
    const signedOut = yield* subscribe("signed-out");
    const expired = yield* subscribe("expired", { ttl: Duration.minutes(1) });
    const gone = yield* subscribe("gone");
    const turnedOff = yield* subscribe("turned-off");
    yield* subscribe("phone");

    yield* sessions.revoke(signedOut);
    yield* webPush.setSubscription(turnedOff, null);
    yield* TestClock.adjust("2 minutes");
    yield* change(waitingThread("first", second(120)));
    yield* webPush.drain;
    const first = yield* Queue.takeAll(requests);
    expect(first.map(({ path }) => path).toSorted()).toEqual(["/gone", "/phone"]);
    yield* change(waitingThread("second", second(121)));
    yield* webPush.drain;
    expect((yield* Queue.takeAll(requests)).map(({ path }) => path)).toEqual(["/phone"]);
    const refused = yield* Effect.forEach([signedOut, expired, gone, turnedOff], (sessionId) =>
      Effect.flip(webPush.sendTest(sessionId)),
    );
    expect(new Set(refused.map(({ reason }) => reason))).toEqual(new Set(["not-subscribed"]));
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("follows a sign-in to the session that renews it, until that one ends too", () =>
  Effect.gen(function* () {
    const { origin, requests } = yield* pushService;
    const { change, source } = yield* makeThreadSource;
    const sessions = yield* SessionStore.SessionStore;
    const webPush = yield* WebPush.makeWithSource(source);
    const signIn = sessions.issue({
      method: "dpop-access-token",
      subject: "cloud-connect",
      proofKeyThumbprint: "phone",
      ttl: Duration.hours(1),
    });
    const { sessionId } = yield* signIn;
    yield* sessions.markConnected(sessionId);
    yield* webPush.setSubscription(sessionId, (yield* makeBrowser(`${origin}/phone`)).subscription);
    yield* TestClock.adjust("59 minutes");
    yield* signIn;
    yield* TestClock.adjust("31 minutes");
    yield* sessions.markDisconnected(sessionId);

    yield* change(waitingThread("first", second(90 * 60)));
    yield* webPush.drain;
    expect(yield* Queue.takeAll(requests)).toHaveLength(1);

    yield* TestClock.adjust("30 minutes");
    expect((yield* Effect.flip(webPush.sendTest(sessionId))).reason).toBe("not-subscribed");
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("leaves out finished runs and hidden threads where the user asked for it", () =>
  Effect.gen(function* () {
    const { origin, requests } = yield* pushService;
    const { change, source } = yield* makeThreadSource;
    const sessions = yield* SessionStore.SessionStore;
    const settings = yield* ServerSettings.ServerSettingsService;
    const webPush = yield* WebPush.makeWithSource(source);
    const phone = yield* makeBrowser(`${origin}/phone`);
    const tablet = yield* makeBrowser(`${origin}/tablet`);
    yield* webPush.setSubscription((yield* sessions.issue()).sessionId, {
      ...phone.subscription,
      notifyOnCompletion: false,
    });
    yield* webPush.setSubscription((yield* sessions.issue()).sessionId, tablet.subscription);

    yield* settings.updateSettings({ hideTaggedThreads: true, hiddenThreadTags: ["private"] });
    yield* change(waitingThread("first", second(1), { tags: ["private"] }));
    yield* webPush.drain;
    expect(yield* Queue.size(requests)).toBe(0);
    yield* change(waitingThread("second", second(2)));
    yield* webPush.drain;
    const asked = yield* Queue.takeAll(requests);
    expect(asked.map(({ path }) => path).toSorted()).toEqual(["/phone", "/tablet"]);

    yield* change(finishedThread(second(3)));
    yield* webPush.drain;
    yield* TestClock.adjust("5 seconds");
    yield* webPush.drain;
    const [finished, ...others] = yield* Queue.takeAll(requests);
    expect(finished.path).toBe("/tablet");
    expect((yield* tablet.read(finished)).kind).toBe("completed");
    expect(others).toEqual([]);
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("sends after a restart what was under way, once per browser", () =>
  Effect.gen(function* () {
    const { origin, requests } = yield* pushService;
    const sessions = yield* SessionStore.SessionStore;
    const browser = yield* makeBrowser(`${origin}/phone`);
    const { sessionId } = yield* sessions.issue();
    const asking = waitingThread("request", second(1), { id: ThreadId.make("asking") });
    const finished = finishedThread(second(2));
    const publicKey = yield* Effect.gen(function* () {
      const { change, source } = yield* makeThreadSource;
      const webPush = yield* WebPush.makeWithSource(source);
      yield* webPush.setSubscription((yield* sessions.issue()).sessionId, browser.subscription);
      yield* webPush.setSubscription(sessionId, browser.subscription);
      yield* TestClock.adjust("2 seconds");
      yield* change(asking);
      yield* webPush.drain;
      expect(yield* Queue.takeAll(requests)).toHaveLength(1);
      yield* change(finished);
      yield* webPush.drain;
      return yield* webPush.publicKey;
    }).pipe(Effect.scoped);
    expect(yield* Queue.size(requests)).toBe(0);

    const { put, source } = yield* makeThreadSource;
    put(asking);
    put(finished);
    const webPush = yield* WebPush.makeWithSource(source);
    expect(yield* webPush.publicKey).toBe(publicKey);
    yield* TestClock.adjust("1 second");
    yield* webPush.drain;
    yield* TestClock.adjust("5 seconds");
    yield* webPush.drain;
    const messages = yield* Effect.forEach(yield* Queue.takeAll(requests), browser.read);
    expect(messages).toMatchObject([{ kind: "completed", threadId: THREAD_ID }]);

    yield* sessions.revoke(sessionId);
    yield* TestClock.adjust("1 second");
    expect((yield* Effect.flip(webPush.sendTest(sessionId))).reason).toBe("not-subscribed");
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("keeps trying while the push service is down, and gives up when it refuses", () =>
  Effect.gen(function* () {
    const { origin, requests, statuses } = yield* pushService;
    const { change, source } = yield* makeThreadSource;
    const sessions = yield* SessionStore.SessionStore;
    const failures = yield* Queue.unbounded<void>();
    const logger = Logger.make(({ message }) => {
      if (String(message).startsWith("push notification was not delivered")) {
        Queue.offerUnsafe(failures, undefined);
      }
    });
    const webPush = yield* WebPush.makeWithSource(source).pipe(
      Effect.provide(Logger.layer([logger], { mergeWithExisting: false })),
    );
    yield* webPush.setSubscription(
      (yield* sessions.issue()).sessionId,
      (yield* makeBrowser(`${origin}/phone`)).subscription,
    );
    statuses.set("/phone", 503);
    yield* change(waitingThread("first", second(1)));
    yield* Effect.forEach([1, 2, 4, 8, 16, 32, 60, 60, 60], (seconds) =>
      Queue.take(failures).pipe(Effect.andThen(TestClock.adjust(Duration.seconds(seconds)))),
    );
    yield* Queue.take(failures);
    statuses.delete("/phone");
    yield* TestClock.adjust("1 minute");
    yield* webPush.drain;
    expect(yield* Queue.takeAll(requests)).toHaveLength(11);

    statuses.set("/phone", 403);
    yield* change(workingThread());
    yield* change(waitingThread("second", second(2)));
    yield* webPush.drain;
    expect(yield* Queue.takeAll(requests)).toHaveLength(1);
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);

it.effect("refuses push services without a public https address", () =>
  Effect.gen(function* () {
    const { source } = yield* makeThreadSource;
    const { sessionId } = yield* (yield* SessionStore.SessionStore).issue();
    const webPush = yield* WebPush.makeWithSource(source);
    const { subscription } = yield* makeBrowser("https://push.example.com/send/1");
    const refused = yield* Effect.forEach(
      [
        "https://127.0.0.1/push",
        "https://localhost/push",
        "https://[::1]/push",
        "https://[::ffff:10.0.0.1]/push",
        "https://192.168.1.1/push",
        "https://169.254.169.254/latest/meta-data",
      ],
      (endpoint) => Effect.flip(webPush.setSubscription(sessionId, { ...subscription, endpoint })),
    );
    expect(new Set(refused.map((error) => JSON.stringify(error)))).toEqual(
      new Set([JSON.stringify(new WebPushError({ reason: "endpoint-refused" }))]),
    );
    const accepts = Schema.is(WebPushSubscription);
    expect(accepts(subscription)).toBe(true);
    expect(accepts({ ...subscription, endpoint: "http://push.example.com/send/1" })).toBe(false);
    expect(
      accepts({ ...subscription, endpoint: `${subscription.endpoint}${"1".repeat(2_048)}` }),
    ).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layerDependencies)),
);

it.effect("does not connect to a push service whose name now points inside the network", () =>
  Effect.gen(function* () {
    let connections = 0;
    const server = yield* Effect.acquireRelease(
      Effect.callback<NodeNet.Server>((resume) => {
        const listening = NodeNet.createServer((socket) => {
          connections += 1;
          socket.destroy();
        }).listen(0, "127.0.0.1", () => resume(Effect.succeed(listening)));
      }),
      (listening) => Effect.sync(() => listening.close()),
    );
    const { port } = server.address() as NodeNet.AddressInfo;
    const { sessionId } = yield* (yield* SessionStore.SessionStore).issue();
    const { subscription } = yield* makeBrowser(`https://localhost:${port}/phone`);
    const { source } = yield* makeThreadSource;
    yield* WebPush.makeWithSource(source).pipe(
      Effect.flatMap((webPush) => webPush.setSubscription(sessionId, subscription)),
      Effect.scoped,
      allowHost("localhost"),
    );

    const webPush = yield* WebPush.makeWithSource(source);
    expect((yield* Effect.flip(webPush.sendTest(sessionId))).reason).toBe("not-delivered");
    expect(connections).toBe(0);
  }).pipe(Effect.scoped, Effect.provide(layerDependencies)),
);

it.effect("turns on once the server can save its key and the subscription", () =>
  Effect.gen(function* () {
    const secrets = yield* ServerSecretStore.ServerSecretStore;
    let writable = false;
    const failsWhileFull = {
      ...secrets,
      set: (name: string, value: Uint8Array) =>
        Effect.suspend(() =>
          writable
            ? secrets.set(name, value)
            : Effect.fail(
                new ServerSecretStore.SecretStorePersistError({
                  resource: name,
                  cause: "ENOSPC",
                }),
              ),
        ),
    };
    const { origin, requests } = yield* pushService;
    const { source } = yield* makeThreadSource;
    const { sessionId } = yield* (yield* SessionStore.SessionStore).issue();
    const { subscription } = yield* makeBrowser(`${origin}/phone`);
    yield* Effect.gen(function* () {
      const webPush = yield* WebPush.makeWithSource(source);
      expect((yield* Effect.flip(webPush.publicKey)).reason).toBe("storage");
      const refused = yield* Effect.flip(webPush.setSubscription(sessionId, subscription));
      expect(refused.reason).toBe("storage");
      writable = true;
      expect(yield* webPush.publicKey).toBe(yield* webPush.publicKey);
      yield* webPush.setSubscription(sessionId, subscription);
    }).pipe(
      Effect.provideService(ServerSecretStore.ServerSecretStore, failsWhileFull),
      Effect.scoped,
    );
    yield* (yield* WebPush.makeWithSource(source)).sendTest(sessionId);
    expect(yield* Queue.size(requests)).toBe(1);
  }).pipe(Effect.scoped, allowHost("127.0.0.1"), Effect.provide(layerDependencies)),
);
