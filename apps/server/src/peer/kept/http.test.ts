import { expect, it } from "@effect/vitest";
import { ThreadId, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";

import { asked, layerTestHost, type Machine, makeMachine, send } from "../cargo/Cargo.testkit.ts";
import * as Cargo from "../cargo/Cargo.ts";
import { copiedTo, makeCopied, makePair } from "./kept.testkit.ts";
import * as Wire from "./Wire.ts";

const layerHost = Layer.merge(layerTestHost, FetchHttpClient.layer);

const clientOf = Effect.fnUntraced(function* (laptop: Machine, box: Machine) {
  const http = yield* HttpClient.HttpClient;
  const { token, url } = yield* laptop.links.resolve(box.environmentId);
  const root = `${url}${Wire.ROUTE}/${laptop.environmentId}`;
  const answered = (request: HttpClientRequest.HttpClientRequest) =>
    http
      .execute(HttpClientRequest.bearerToken(request, token))
      .pipe(
        Effect.flatMap((response) =>
          Effect.map(response.json, (body) => ({ status: response.status, body })),
        ),
      );
  const post = Effect.fnUntraced(function* (step: string, body: unknown) {
    const bytes = yield* Cargo.compress(new TextEncoder().encode(JSON.stringify(body)));
    return yield* answered(
      HttpClientRequest.post(`${root}/${step}`).pipe(
        HttpClientRequest.bodyUint8Array(bytes, "application/zstd"),
      ),
    );
  });
  const put = Effect.fnUntraced(function* (copy: string, offset: number, text: string) {
    const bytes = yield* Cargo.compress(new TextEncoder().encode(text));
    return yield* answered(
      HttpClientRequest.put(`${root}/copies/${copy}`, { urlParams: { offset, total: 10 } }).pipe(
        HttpClientRequest.bodyUint8Array(bytes, "application/zstd"),
      ),
    );
  });
  const get = (environmentId: EnvironmentId) =>
    answered(HttpClientRequest.get(`${url}${Wire.ROUTE}/${environmentId}/threads`));
  return { get, post, put };
});

it.live("a T3 Code that keeps copies another way is turned away with a sentence", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    yield* laptop.linkTo(box);
    const { post } = yield* clientOf(laptop, box);
    const { status, body } = yield* post("hello", { protocol: 2, anything: true });
    expect(status).toBe(426);
    expect(body).toMatchObject({ error: expect.stringContaining("Update T3 Code") });
    const waking = yield* box.waking;
    expect(yield* waking.machines).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerHost)),
);

it.live("a copy goes on where its transfer stopped, and a damaged one is refused", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    yield* laptop.linkTo(box);
    const { post, put } = yield* clientOf(laptop, box);
    const copy = "0123456789abcdef0123456789abcdef";
    expect(yield* put(copy, 0, "01234")).toEqual({ status: 200, body: { received: 5 } });
    expect(yield* put(copy, 7, "789")).toEqual({ status: 409, body: { received: 5 } });
    expect(yield* put(copy, 5, "56789")).toEqual({ status: 200, body: { received: 10 } });
    expect(yield* post(`copies/${copy}/seal`, { sha256: "wrong" })).toEqual({
      status: 422,
      body: { error: "The copy arrived damaged and is sent again." },
    });
    expect(yield* put("../../escape", 0, "01234")).toMatchObject({ status: 404 });
  }).pipe(Effect.scoped, Effect.provide(layerHost)),
);

it.live("a link below full access keeps no copies", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    yield* laptop.linkTo(box, "auto");
    const { post } = yield* clientOf(laptop, box);
    expect(yield* post("goodbye", {})).toEqual({
      status: 403,
      body: { error: "full_access_link_required" },
    });
  }).pipe(Effect.scoped, Effect.provide(layerHost)),
);

it.live("a machine reaches only its own copies, and still does after linking again", () =>
  Effect.gen(function* () {
    const { root, laptop, box } = yield* makeCopied();
    const other = yield* makeMachine("Other", root);
    yield* other.linkTo(box);
    const { get } = yield* clientOf(other, box);
    expect((yield* get(laptop.environmentId)).status).toBe(403);
    expect((yield* get(other.environmentId)).status).toBe(200);
    const before = yield* copiedTo(box, laptop);
    yield* laptop.linkTo(box);
    yield* send(laptop, "after linking again");
    yield* copiedTo(box, laptop, ({ stamp }) => stamp > before.stamp);
  }).pipe(Effect.scoped, Effect.provide(layerHost)),
);

it.live("two stored threads that change at once both keep their change", () =>
  Effect.gen(function* () {
    const other = ThreadId.make("thread:other");
    const { laptop, box } = yield* makeCopied();
    yield* asked(laptop, "project:shop", null, other);
    const entries = [yield* copiedTo(box, laptop), yield* copiedTo(box, laptop, undefined, other)];
    yield* laptop.stop;
    const shelf = yield* box.shelf;
    yield* Effect.forEach(entries, (entry) => shelf.noteEntry({ ...entry, problem: "changed" }), {
      concurrency: 2,
    });
    const now = yield* shelf.entries(laptop.environmentId);
    expect([...now.values()].map(({ problem }) => problem)).toEqual(["changed", "changed"]);
  }).pipe(Effect.scoped, Effect.provide(layerHost)),
);
