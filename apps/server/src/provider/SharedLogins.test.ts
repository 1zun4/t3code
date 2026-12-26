import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import {
  descriptorOf,
  layerEnvironmentAuth,
  layerLinkingEnvironment,
  linkTo,
  servePeer,
} from "../peer/PeerLinks.testkit.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { type Login, loginFormats, nextStep } from "./loginFormats.ts";
import * as ProviderInstanceRegistry from "./ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";
import * as SharedLogins from "./SharedLogins.ts";
import * as ProviderRegistryMock from "./testUtils/providerRegistryMock.ts";

const claudeAgent = ProviderInstanceId.make("claudeAgent");
const owner = descriptorOf("environment-owner", "Owner");
const laptop = descriptorOf("environment-laptop", "Laptop");
const json = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const decode = Schema.decodeUnknownEffect(json);
const encode = Schema.encodeEffect(json);

const claudeLogin = (token: string, signIn: number, refreshToken?: string): Login => ({
  accessToken: token,
  ...(refreshToken === undefined ? {} : { refreshToken }),
  expiresAt: Date.parse("2100-01-01T00:00:00Z"),
  refreshTokenExpiresAt: signIn,
  subscriptionType: "max",
});

const machine = Effect.fn(function* (name: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const account = Effect.fnUntraced(function* (instanceId: ProviderInstanceId) {
    const home = yield* fileSystem.makeTempDirectoryScoped({
      prefix: `t3-shared-logins-${name}-${instanceId}-`,
    });
    const file = path.join(home, ".credentials.json");
    const read = fileSystem.readFileString(file).pipe(
      Effect.flatMap(decode),
      Effect.orElseSucceed((): Login => ({})),
    );
    const instance = {
      instanceId,
      driverKind: ProviderDriverKind.make("claudeAgent"),
      enabled: true,
      auth: { credentialBinding: { owner: "provider", key: `claude:home:${home}` } },
    } as unknown as ProviderInstance;
    return {
      instance,
      signIn: (login: Login) =>
        encode({ mcpOAuth: { [name]: 1 }, claudeAiOauth: login }).pipe(
          Effect.flatMap((contents) => fileSystem.writeFileString(file, contents)),
        ),
      signOut: fileSystem.remove(file),
      until: (expected: Login) =>
        Stream.merge(Stream.succeed(undefined), fileSystem.watch(home)).pipe(
          Stream.mapEffect(() => read),
          Stream.map((contents) => contents.claudeAiOauth ?? {}),
          Stream.takeUntil((login) => {
            try {
              expect(login).toEqual(expected);
              return true;
            } catch {
              return false;
            }
          }),
          Stream.runDrain,
        ),
      contents: read,
      mode: fileSystem.stat(file).pipe(Effect.map((info) => info.mode & 0o777)),
    };
  });
  const first = yield* account(claudeAgent);
  const second = yield* account(ProviderInstanceId.make("claudeAgent_2"));
  const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: `t3-logins-${name}-` });
  const config = yield* layerConfig.pipe(Layer.build);
  const { stateDir } = Context.get(config, ServerConfig.ServerConfig);
  yield* fileSystem.makeDirectory(stateDir, { recursive: true });
  yield* fileSystem.writeFileString(path.join(stateDir, "main-server"), owner.environmentId);
  const services = Layer.mergeAll(
    Layer.succeedContext(config),
    ProviderRegistryMock.layer(),
    Layer.effect(
      ProviderInstanceRegistry.ProviderInstanceRegistry,
      Effect.map(ProviderInstanceRegistry.ProviderInstanceRegistry, (empty) =>
        ProviderInstanceRegistry.ProviderInstanceRegistry.of({
          ...empty,
          listInstances: Effect.succeed([first.instance, second.instance]),
          streamChanges: Stream.never,
        }),
      ),
    ).pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
  ).pipe(Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)));
  return { ...first, second, services };
});

const serveOwner = Effect.fn(function* (
  overrides: Layer.Layer<never> | Layer.Layer<FileSystem.FileSystem> = Layer.empty,
) {
  const here = yield* machine("owner");
  const linking = yield* layerLinkingEnvironment(owner).pipe(Layer.build);
  const peer = yield* servePeer(
    owner,
    Layer.empty,
    SharedLogins.layer.pipe(
      Layer.provide(overrides),
      Layer.provide(here.services),
      Layer.provide(Layer.succeed(PeerLinks.PeerLinks, Context.get(linking, PeerLinks.PeerLinks))),
      Layer.provide(FetchHttpClient.layer),
    ),
  );
  return { ...here, peer };
});

const startLaptop = Effect.gen(function* () {
  const here = yield* machine("laptop");
  const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
  const auth = yield* layerEnvironmentAuth("t3-shared-logins-laptop-").pipe(Layer.build);
  const start = HttpRouter.serve(
    SharedLogins.layer.pipe(
      Layer.provide(here.services),
      Layer.provide(Layer.succeedContext(linking)),
      Layer.provide(FetchHttpClient.layer),
    ),
    { disableListenLog: true, disableLogger: true },
  ).pipe(
    Layer.provide(Layer.succeedContext(auth)),
    Layer.provide(Layer.fresh(NodeHttpServer.layerTest)),
    Layer.build,
  );
  return { ...here, links: Context.get(linking, PeerLinks.PeerLinks), start };
});

const layerTest = Layer.mergeAll(
  NodeHttpServer.layerTest,
  NodeServices.layer,
  FetchHttpClient.layer,
);

describe("shared logins", () => {
  it.live("one sign-in serves every machine, and only the owner can renew it", () =>
    Effect.gen(function* () {
      const box = yield* serveOwner();
      const pc = yield* startLaptop;
      yield* box.signIn(claudeLogin("first", 100, "refresh-1"));
      yield* linkTo(pc.links, box.peer, "full-access");
      yield* pc.start;
      yield* pc.until(claudeLogin("first", 100));
      expect(yield* pc.mode).toBe(0o600);

      yield* box.signIn(claudeLogin("renewed", 100, "refresh-2"));
      yield* pc.until(claudeLogin("renewed", 100));

      yield* pc.signIn(claudeLogin("second", 200, "refresh-3"));
      yield* box.until(claudeLogin("second", 200, "refresh-3"));
      yield* pc.until(claudeLogin("second", 200));
      expect((yield* box.contents).mcpOAuth).toEqual({ owner: 1 });
      expect((yield* pc.contents).mcpOAuth).toEqual({ laptop: 1 });

      yield* box.signOut;
      yield* pc.until({});
      yield* box.signIn(claudeLogin("third", 300, "refresh-4"));
      yield* pc.until(claudeLogin("third", 300));
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );

  it.live(
    "a sign-out holds on its machine, also over a restart, until someone signs in there",
    () =>
      Effect.gen(function* () {
        const box = yield* serveOwner();
        const pc = yield* startLaptop;
        const pass = Effect.forEach(
          ["one", "two"],
          Effect.fnUntraced(function* (token) {
            yield* box.second.signIn(claudeLogin(token, 100, "refresh"));
            yield* pc.second.until(claudeLogin(token, 100));
          }),
        );
        yield* box.signIn(claudeLogin("first", 100, "refresh-1"));
        yield* pc.signIn(claudeLogin("first", 100));
        yield* linkTo(pc.links, box.peer, "full-access");

        yield* Effect.gen(function* () {
          yield* pc.start;
          yield* pass;
          yield* pc.signOut;
          yield* box.signIn(claudeLogin("renewed", 100, "refresh-2"));
          yield* pass;
          expect(yield* pc.contents).toEqual({});
        }).pipe(Effect.scoped);

        yield* pc.start;
        yield* pass;
        yield* box.signOut;
        yield* pass;
        yield* box.signIn(claudeLogin("again", 200, "refresh-3"));
        yield* pass;
        expect(yield* pc.contents).toEqual({});

        yield* pc.signIn(claudeLogin("own", 300, "refresh-4"));
        yield* box.until(claudeLogin("own", 300, "refresh-4"));
        yield* pc.until(claudeLogin("own", 300));
      }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );

  it.effect("an ended login is renewed for as long as it can be, less and less often", () =>
    Effect.gen(function* () {
      const hour = 3_600_000;
      let login = { ...claudeLogin("ended", 100, "refresh"), expiresAt: hour };
      let minutes: Array<number> = [];
      const layerRegistry = Layer.effect(
        ProviderRegistry.ProviderRegistry,
        Effect.map(ProviderRegistry.ProviderRegistry, (registry) =>
          ProviderRegistry.ProviderRegistry.of({
            ...registry,
            refreshUsageLimits: () =>
              Effect.map(Clock.currentTimeMillis, (now) => {
                minutes.push((now - login.expiresAt) / 60_000);
              }),
          }),
        ),
      ).pipe(Layer.provide(ProviderRegistryMock.layer()));
      const layerFiles = FileSystem.layerNoop({
        readFileString: (path) =>
          path.endsWith("main-server")
            ? Effect.succeed(owner.environmentId)
            : path.includes(`-${claudeAgent}-`)
              ? encode({ claudeAiOauth: login }).pipe(Effect.orDie)
              : Effect.succeed("{}"),
      });
      yield* serveOwner(Layer.merge(layerFiles, layerRegistry));
      yield* TestClock.adjust("2 days");
      expect(minutes.at(-1)).toBeGreaterThan(40 * 60);
      expect(minutes.slice(0, 14)).toEqual([-3, -2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
      expect(minutes.length).toBeLessThan(100);

      login = { ...claudeLogin("next", 200, "refresh"), expiresAt: 49 * hour };
      minutes = [];
      yield* TestClock.adjust("1 hour");
      expect(minutes).toEqual([-3, -2, -1, 0]);

      login = { ...claudeLogin("lent", 200), expiresAt: 49 * hour };
      minutes = [];
      yield* TestClock.adjust("1 day");
      expect(minutes).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );

  it.live("only a full-access link gets a login", () =>
    Effect.gen(function* () {
      const box = yield* serveOwner();
      const pc = yield* startLaptop;
      yield* box.signIn(claudeLogin("first", 100, "refresh-1"));
      const link = yield* linkTo(pc.links, box.peer, "auto");
      const { token } = yield* pc.links.resolve(link.environmentId);
      const ask = (headers: Record<string, string>) =>
        HttpClient.execute(
          HttpClientRequest.get(`${box.peer.url}/api/links/logins`).pipe(
            HttpClientRequest.setHeaders(headers),
          ),
        ).pipe(Effect.map((response) => response.status));
      expect(yield* ask({})).toBe(401);
      expect(yield* ask({ authorization: `Bearer ${token}` })).toBe(403);
      expect(yield* ask({ authorization: `Bearer ${token}`, origin: "https://a.test" })).toBe(403);
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );
});

describe("nextStep", () => {
  const claude = loginFormats.claudeAgent!;
  const own = (signIn: number) => claudeLogin(`own-${signIn}`, signIn, "refresh");
  const lent = claudeLogin("lent", 100);

  it.each([
    {
      name: "hands over a newer sign-in",
      owned: lent,
      local: own(200),
      signedInBefore: true,
      step: "send",
    },
    {
      name: "hands over when the owner has none",
      owned: null,
      local: own(1),
      signedInBefore: false,
      step: "send",
    },
    {
      name: "replaces an older sign-in",
      owned: lent,
      local: own(50),
      signedInBefore: false,
      step: "borrow",
    },
    {
      name: "takes a renewed token",
      owned: claudeLogin("new", 100),
      local: lent,
      signedInBefore: true,
      step: "borrow",
    },
    {
      name: "keeps the current token",
      owned: lent,
      local: lent,
      signedInBefore: true,
      step: "keep",
    },
    { name: "stays signed out here", owned: lent, local: null, signedInBefore: true, step: "keep" },
    {
      name: "follows the owner's sign-out",
      owned: null,
      local: lent,
      signedInBefore: true,
      step: "forget",
    },
  ])("$name", ({ owned, local, signedInBefore, step }) => {
    expect(nextStep(claude, owned, local, signedInBefore)).toBe(step);
  });

  it("never lends a Codex refresh token or other saved accounts", () => {
    const codex = loginFormats.codex!;
    const login = codex.read({
      auth_mode: "chatgpt",
      tokens: { id_token: "a.b.c", access_token: "access", refresh_token: "refresh" },
      other_sessions: [{ refresh_token: "another" }],
    })!;
    expect(JSON.stringify(codex.lend(login))).not.toMatch(/"refresh"|another/);
    expect(codex.read({ OPENAI_API_KEY: "sk", auth_mode: "apikey" })).toBeUndefined();
  });
});
