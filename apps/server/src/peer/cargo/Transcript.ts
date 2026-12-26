import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts/orchestrationV2";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { walk } from "./Cargo.ts";

const HOME = /^(claude|codex):home:(.+)$/s;
const MESSAGE = /"type":\s*"(?:user|assistant|response_item)"/;

const decodeHeader = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      payload: Schema.Struct({ history_base: Schema.Struct({ thread_id: Schema.String }) }),
    }),
  ),
);

export const collect = Effect.fn("Transcript.collect")(function* (
  continuationKey: string | undefined,
  nativeId: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const [, provider, home] = HOME.exec(continuationKey ?? "") ?? [];
  if (home === undefined) return null;

  if (provider === "claude") {
    const projects = path.join(home, "projects");
    let newest: { readonly cwd: string; readonly mtime: number } | undefined;
    for (const project of yield* fileSystem.readDirectory(projects)) {
      const cwd = path.join(projects, project);
      const info = yield* fileSystem.stat(path.join(cwd, `${nativeId}.jsonl`)).pipe(Effect.option);
      if (Option.isNone(info)) continue;
      const mtime = Option.getOrUndefined(info.value.mtime)?.getTime() ?? 0;
      if (newest === undefined || mtime > newest.mtime) newest = { cwd, mtime };
    }
    if (newest === undefined) return null;
    const beside = yield* walk(path.join(newest.cwd, nativeId)).pipe(
      Effect.orElseSucceed(() => []),
    );
    return {
      cwd: newest.cwd,
      paths: [`${nativeId}.jsonl`, ...beside.map((entry) => `${nativeId}/${entry}`)],
    };
  }

  const cwd = path.join(home, "sessions");
  const rollouts = (yield* walk(cwd)).filter((entry) =>
    path.basename(entry).startsWith("rollout-"),
  );
  const paths: Array<string> = [];
  const threads = [nativeId];
  for (const thread of threads) {
    for (const entry of rollouts) {
      if (!path.basename(entry).includes(thread) || paths.includes(entry)) continue;
      paths.push(entry);
      if (!entry.endsWith(".jsonl")) continue;
      const header = yield* fileSystem
        .stream(path.join(cwd, entry))
        .pipe(Stream.decodeText, Stream.splitLines, Stream.runHead);
      const base = Option.flatMap(header, decodeHeader);
      if (Option.isSome(base)) threads.push(base.value.payload.history_base.thread_id);
    }
  }
  return paths.length === 0 ? null : { cwd, paths };
});

const lacks = (text: string, other: string) => {
  const lines = new Set(other.split("\n"));
  return text.split("\n").some((line) => MESSAGE.test(line) && !lines.has(line));
};

export const place = Effect.fn("Transcript.place")(function* (
  continuationKey: string | undefined,
  nativeId: string,
  cwd: string,
  arrived: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const [, provider, home] = HOME.exec(continuationKey ?? "") ?? [];
  if (home === undefined) return null;
  const project = (yield* fileSystem.realPath(cwd)).replace(/[^a-zA-Z0-9]/g, "-");
  const target =
    provider === "claude"
      ? path.join(home, "projects", project.length > 200 ? `moved-${nativeId}` : project)
      : path.join(home, "sessions");

  const isItsOwn = (entry: string) =>
    provider === "claude"
      ? entry === `${nativeId}.jsonl` || entry.startsWith(`${nativeId}/`)
      : path.basename(entry).startsWith("rollout-");

  const writes: Array<string> = [];
  const kept: Array<string> = [];
  let arrivals = 0;
  for (const entry of yield* walk(arrived)) {
    const incoming = path.join(arrived, entry);
    if (!isItsOwn(entry) || (yield* fileSystem.stat(incoming)).type !== "File") continue;
    arrivals++;
    const present = path.join(target, entry);
    if ((yield* fileSystem.exists(present)) && entry.endsWith(".jsonl")) {
      const [mine, theirs] = yield* Effect.all([
        fileSystem.readFileString(present),
        fileSystem.readFileString(incoming),
      ]);
      if (lacks(mine, theirs)) {
        if (!lacks(theirs, mine)) continue;
        const aside = path.join(
          path.dirname(present),
          `before-move.${path.basename(present)}.kept`,
        );
        yield* fileSystem.rename(present, aside);
        kept.push(aside);
      }
    }
    writes.push(entry);
  }
  for (const entry of writes) {
    const present = path.join(target, entry);
    const part = `${present}.part`;
    yield* fileSystem.makeDirectory(path.dirname(present), { recursive: true, mode: 0o700 });
    yield* fileSystem.copyFile(path.join(arrived, entry), part);
    yield* fileSystem.chmod(part, 0o600);
    yield* fileSystem.rename(part, present);
  }
  return arrivals > 0 ? { kept } : null;
});

const Said = Schema.optionalKey(
  Schema.Union([
    Schema.String,
    Schema.Array(Schema.Struct({ text: Schema.optionalKey(Schema.String) })),
  ]),
);
const User = Schema.optionalKey(Schema.Literal("user"));

const decodeEntry = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      timestamp: Schema.DateTimeUtcFromString,
      message: Schema.optionalKey(Schema.Struct({ role: User, content: Said })),
      attachment: Schema.optionalKey(Schema.Struct({ prompt: Said })),
      payload: Schema.optionalKey(
        Schema.Struct({
          type: Schema.Literals(["message", "user_message", "thread_goal_updated"]),
          role: User,
          content: Said,
          message: Said,
          goal: Schema.optionalKey(Schema.Struct({ objective: Said })),
        }),
      ),
    }),
  ),
);

const wordsIn = (text: string) => text.match(/[\p{L}\p{N}]+/gu) ?? [];
const plain = (text: string) => wordsIn(text).join("") || text;

const saidIn = (line: string) =>
  Option.map(decodeEntry(line), ({ attachment, message, payload, timestamp }) => ({
    timestamp,
    texts: [
      message?.content,
      attachment?.prompt,
      payload?.content,
      payload?.message,
      payload?.goal?.objective,
    ].flatMap((said = []) =>
      typeof said === "string" ? [said] : said.flatMap(({ text = [] }) => text),
    ),
  }));

export const holds = Effect.fn("Transcript.holds")(function* (
  files: ReadonlyArray<string>,
  message: Pick<OrchestrationV2ConversationMessage, "context" | "createdAt" | "text">,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const records = message.context?.records ?? [];
  const sent = projectComposerContextForProvider({ text: message.text, records })
    .trim()
    .slice(0, 400);
  const request = sent.replace(/^[/$]\S+\s*/, "") || sent;
  const longest = wordsIn(request).reduce(
    (one, other) => (other.length > one.length ? other : one),
    "",
  );
  const isHeldIn = (line: string) =>
    line.includes(longest) &&
    Option.exists(
      saidIn(line),
      ({ texts, timestamp }) =>
        DateTime.isGreaterThanOrEqualTo(timestamp, message.createdAt) &&
        texts.some((text) => plain(text).includes(plain(request))),
    );
  for (const file of files) {
    const found = yield* fileSystem
      .stream(file)
      .pipe(Stream.decodeText, Stream.splitLines, Stream.filter(isHeldIn), Stream.runHead);
    if (Option.isSome(found)) return true;
  }
  return false;
});
