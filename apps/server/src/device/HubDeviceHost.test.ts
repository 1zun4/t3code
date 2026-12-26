import { describe, expect, it } from "@effect/vitest";
import { DeviceOperationError, type HubDeviceHostConfig } from "@t3tools/contracts/device";
import { SecretProviderId } from "@t3tools/contracts/secretReference";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as HubDeviceHost from "./HubDeviceHost.ts";

const encodeError = Schema.encodeEffect(DeviceOperationError);
const decodeError = Schema.decodeEffect(DeviceOperationError);

const config: HubDeviceHostConfig = {
  kind: "hub",
  id: "vms",
  label: "Virtual machines",
  url: "http://127.0.0.1:4717/",
  token: { provider: SecretProviderId.make("personal"), reference: "op://Private/Hub/token" },
};
const image = {
  id: "new-windows",
  platform: "ios",
  os: "windows",
  agentTool: { command: "vm", guide: "Run vm help." },
  name: "Windows 11",
  version: "",
  booted: false,
  physical: false,
};

const ownPc = {
  ...image,
  id: "own-pc",
  name: "Own PC",
  agentTool: { ...image.agentTool, mayShutDown: false },
  booted: true,
};

const fakeHub = (refusal?: string) => {
  let running = false;
  const requests: Array<string> = [];
  const answers: Record<string, () => unknown> = {
    "GET /api/devices": () => ({
      simulators: running
        ? [image, { ...image, id: "win-1", name: "Windows 11 (win-1)", booted: true }]
        : [image, ownPc],
      emulators: [],
    }),
    "POST /api/devices/boot": () => {
      running = true;
      return { ok: true, id: "win-1" };
    },
    "POST /vendor/serve-sim/grid/api/start": () => ({ ok: true }),
    "POST /vendor/serve-sim/grid/api/shutdown": () => {
      if (refusal) return { ok: false, error: refusal };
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

const secretsReading = (read: () => string | undefined) =>
  Layer.succeed(SecretResolver.SecretResolver, {
    label: (provider) => Effect.succeed(provider),
    read: (references) => Effect.sync(() => references.map(() => read())),
    invalidate: () => Effect.void,
  });

describe("HubDeviceHost", () => {
  it.effect("lists, boots and shuts down a machine with the hub's current token", () => {
    let token = "hub-token";
    return Effect.gen(function* () {
      const hub = fakeHub();
      const host = yield* HubDeviceHost.make(config).pipe(
        Effect.provideService(HttpClient.HttpClient, hub.http),
      );
      const { devices } = yield* host.ensureAgentReady(() => Effect.void);

      const [stopped, personal] = (yield* devices.list).devices;
      expect(stopped).toEqual(image);
      expect(personal).toEqual({ ...ownPc, physical: true });
      expect(yield* devices.boot(stopped!)).toBe("win-1");
      expect(devices.fixedIdPlatforms).toEqual([]);
      expect((yield* devices.list).devices.map((device) => device.id)).toContain("win-1");
      yield* devices.shutdown({ id: "win-1", platform: "ios" });
      expect((yield* devices.list).devices.map((device) => device.id)).not.toContain("win-1");
      expect(hub.requests.every((request) => request.endsWith("Bearer hub-token"))).toBe(true);

      token = "rotated";
      yield* (yield* host.ensureReady(() => Effect.void)).devices.list;
      expect(hub.requests.at(-1)).toMatch(/Bearer rotated$/);
    }).pipe(Effect.provide(secretsReading(() => token)));
  });

  it.effect("gives a machine ten minutes to boot and tells the hub so", () =>
    Effect.gen(function* () {
      const patience: Array<string | undefined> = [];
      const host = yield* HubDeviceHost.make(config).pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          HttpClient.make((request) => {
            const boots = request.url.endsWith("/api/devices/boot");
            if (boots) patience.push(request.headers.prefer);
            return Effect.succeed(
              HttpClientResponse.fromWeb(request, Response.json({ ok: true, id: "win-1" })),
            ).pipe(Effect.delay(boots ? "590 seconds" : "0 seconds"));
          }),
        ),
      );
      const { devices } = yield* host.ensureReady(() => Effect.void);
      const booting = yield* devices
        .boot({ ...image, platform: "ios", os: "windows" })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("590 seconds");
      expect(yield* Fiber.join(booting)).toBe("win-1");
      expect(patience).toEqual(["wait=600"]);
    }).pipe(Effect.provide(secretsReading(() => "hub-token"))),
  );

  it.effect("tells the person why the hub does not turn a machine off", () =>
    Effect.gen(function* () {
      const reason = "own-pc runs on another host; stop it there";
      const host = yield* HubDeviceHost.make(config).pipe(
        Effect.provideService(HttpClient.HttpClient, fakeHub(reason).http),
      );
      const { devices } = yield* host.ensureReady(() => Effect.void);
      const refused = yield* devices.shutdown({ id: "own-pc", platform: "ios" }).pipe(Effect.flip);
      const received = yield* encodeError(refused).pipe(Effect.flatMap(decodeError));
      expect(received.message).toContain(reason);
    }).pipe(Effect.provide(secretsReading(() => "hub-token"))),
  );

  it.effect("asks for nothing while its token cannot be read", () =>
    Effect.gen(function* () {
      const hub = fakeHub();
      const host = yield* HubDeviceHost.make(config).pipe(
        Effect.provideService(HttpClient.HttpClient, hub.http),
      );
      expect(yield* host.ensureReady(() => Effect.void).pipe(Effect.flip)).toMatchObject({
        _tag: "DeviceHostError",
        hostId: "vms",
      });
      expect(hub.requests).toEqual([]);
    }).pipe(Effect.provide(secretsReading(() => undefined))),
  );

  it.effect("gives up on a silent hub so other hosts still list", () =>
    Effect.gen(function* () {
      const host = yield* HubDeviceHost.make(config).pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          HttpClient.make(() => Effect.never),
        ),
      );
      const { devices } = yield* host.ensureReady(() => Effect.void);
      const listing = yield* devices.list.pipe(Effect.flip, Effect.forkChild);
      yield* TestClock.adjust("10 seconds");
      expect(yield* Fiber.join(listing)).toMatchObject({ operation: "list" });
    }).pipe(Effect.provide(secretsReading(() => "hub-token"))),
  );
});
