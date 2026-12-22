import { describe, expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ServerConfig from "../config.ts";
import * as HubDeviceHost from "./HubDeviceHost.ts";

const vm = { platform: "ios", physical: false, os: "windows" };
const image = { ...vm, id: "new-windows", name: "Windows 11", version: "", booted: false };

const fakeHub = () => {
  let running = false;
  const requests: Array<string> = [];
  const answers: Record<string, () => unknown> = {
    "GET /api/devices": () => ({
      simulators: running
        ? [image, { ...image, id: "win-1", name: "Windows 11 (win-1)", booted: true }]
        : [image],
      emulators: [],
    }),
    "POST /api/devices/boot": () => {
      running = true;
      return { ok: true, id: "win-1" };
    },
    "POST /vendor/serve-sim/grid/api/start": () => ({ ok: true }),
    "POST /vendor/serve-sim/grid/api/shutdown": () => {
      running = false;
      return { ok: true };
    },
  };
  const http = HttpClient.make((request) => {
    const route = `${request.method} ${new URL(request.url).pathname}`;
    requests.push(`${route} ${request.headers.authorization}`);
    const answer = answers[route];
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        answer ? Response.json(answer()) : new Response(null, { status: 404 }),
      ),
    );
  });
  return { http, requests };
};

const hostsWith = Effect.fn(function* (http: HttpClient.HttpClient, forkConfig?: string) {
  const { baseDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (forkConfig !== undefined) {
    yield* fileSystem.writeFileString(path.join(baseDir, "fork.json"), forkConfig);
  }
  return yield* HubDeviceHost.fromConfig().pipe(Effect.provideService(HttpClient.HttpClient, http));
});

const oneHub = `{"deviceHubs":[{"label":"Big PC","url":"http://127.0.0.1:4717/","token":"hub-token"}]}`;

const TestLayer = ServerConfig.layerTest(process.cwd(), { prefix: "t3-hub-device-" }).pipe(
  Layer.provideMerge(NodeServices.layer),
);

describe("HubDeviceHost", () => {
  it.effect("lists, boots and shuts down a PC with the hub's token", () =>
    Effect.gen(function* () {
      const hub = fakeHub();
      const [[id, host] = []] = yield* hostsWith(hub.http, oneHub);
      expect(id).toBe("hub-big-pc");
      const { devices } = yield* host!.ensureAgentReady(() => Effect.void);

      const [stopped] = (yield* devices.list).devices;
      expect(stopped).toMatchObject({ id: "new-windows", os: "windows", booted: false });
      expect(yield* devices.boot(stopped!)).toBe("win-1");
      expect((yield* devices.list).devices.map((device) => device.id)).toContain("win-1");
      yield* devices.shutdown({ id: "win-1", platform: "ios" });
      expect((yield* devices.list).devices).toHaveLength(1);
      expect(hub.requests.every((request) => request.endsWith("Bearer hub-token"))).toBe(true);
    }).pipe(Effect.provide(TestLayer)),
  );

  it.effect("gives up on a silent hub so other hosts still list", () =>
    Effect.gen(function* () {
      const [[, host] = []] = yield* hostsWith(
        HttpClient.make(() => Effect.never),
        oneHub,
      );
      const { devices } = yield* host!.ensureReady(() => Effect.void);
      const listing = yield* devices.list.pipe(Effect.flip, Effect.forkChild);
      yield* TestClock.adjust("10 seconds");
      expect(yield* Fiber.join(listing)).toMatchObject({ operation: "list" });
    }).pipe(Effect.provide(TestLayer)),
  );

  it.effect.each([
    { file: "no fork.json", contents: undefined },
    { file: "a broken fork.json", contents: "{" },
    {
      file: "a hub without a token",
      contents: `{"deviceHubs":[{"label":"x","url":"http://127.0.0.1"}]}`,
    },
  ])("adds no host with $file", ({ contents }) =>
    hostsWith(fakeHub().http, contents).pipe(
      Effect.map((hosts) => expect(hosts).toEqual([])),
      Effect.provide(TestLayer),
    ),
  );
});
