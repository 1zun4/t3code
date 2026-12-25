import type { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as Cargo from "./Cargo.ts";
import { entries, git, lines } from "./git.ts";

export const REBUILT = ["node_modules", ".venv", "venv", "__pycache__"];

export const some = (names: ReadonlyArray<string>) =>
  `${names.slice(0, 10).join(", ")}${names.length > 10 ? ` and ${names.length - 10} more` : ""}`;

export const hasWork = Effect.fn("leftovers.hasWork")(
  function* (cwd: string, sent: ReadonlyArray<string> = []) {
    const changed = yield* git(cwd, [
      "-c",
      "status.showStash=false",
      "status",
      "--porcelain",
      "-z",
      "--ignore-submodules=none",
      "--untracked-files=normal",
    ]);
    if (changed !== "") return true;
    const commits = yield* git(cwd, ["rev-list", "-n", "1", "HEAD", "--not", "--remotes", ...sent]);
    return commits !== "";
  },
  Effect.orElseSucceed(() => true),
);

export const worktreesOf = (cwd: string) =>
  git(cwd, ["worktree", "list", "--porcelain", "-z"]).pipe(
    Effect.map(entries),
    Effect.map((fields) =>
      fields.flatMap((field) =>
        field.startsWith("worktree ") ? [field.slice("worktree ".length)] : [],
      ),
    ),
    Effect.orElseSucceed((): ReadonlyArray<string> => []),
  );

export const ignoredIn = Effect.fn("leftovers.ignoredIn")(function* (
  cwd: string,
  repository: ReadonlyArray<string> = [],
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const status = yield* git(cwd, [
    ...repository,
    "status",
    "--porcelain",
    "-z",
    "--no-renames",
    "--ignore-submodules=all",
    "--ignored=matching",
    "--untracked-files=normal",
  ]);
  const ignored = entries(status).flatMap((entry) =>
    entry.startsWith("!! ") ? [entry.slice("!! ".length)] : [],
  );
  return yield* Effect.filter(ignored, (entry) =>
    entry.endsWith("/")
      ? fileSystem.readDirectory(path.join(cwd, entry)).pipe(
          Effect.map((inside) => inside.length > 0),
          Effect.orElseSucceed(() => true),
        )
      : Effect.succeed(true),
  );
});

export const withoutRebuilt = (ignored: ReadonlyArray<string>, sent: ReadonlyArray<string>) =>
  ignored.filter(
    (entry) =>
      !sent.includes(entry) && !REBUILT.includes(entry.replace(/\/$/, "").split("/").at(-1) ?? ""),
  );

export const unsentIn = Effect.fn("leftovers.unsentIn")(
  function* (cwd: string, sent: ReadonlyArray<string>) {
    const unsent = new Set(
      lines(yield* git(cwd, ["rev-list", "--branches", "--not", "--remotes", ...sent])),
    );
    const branches = lines(
      yield* git(cwd, ["for-each-ref", "--format=%(objectname) %(refname:short)", "refs/heads"]),
    ).flatMap((line) => {
      const at = line.indexOf(" ");
      const name = line.slice(at + 1);
      return unsent.has(line.slice(0, at)) && !name.startsWith(HandoffGit.MOVED_BRANCH_PREFIX)
        ? [name]
        : [];
    });
    const stashes = lines(yield* git(cwd, ["stash", "list"])).length;
    return [
      ...(branches.length === 0 ? [] : [`unpushed commits on ${some(branches)}`]),
      ...(stashes === 0 ? [] : [`${stashes} stashed change${stashes === 1 ? "" : "s"}`]),
    ];
  },
  Effect.orElseSucceed((): ReadonlyArray<string> => []),
);

export const spokenIn = Effect.fn("leftovers.spokenIn")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { messages, turnItems } = yield* threads.getThreadRecords(
    threadId,
    ["messages", "turnItems"],
    { turnItemTypes: ["command_execution", "file_change"] },
  );
  return [
    ...messages.map(({ text }) => text),
    ...turnItems.map((item) =>
      item.type === "command_execution"
        ? item.input
        : item.type === "file_change"
          ? item.fileName
          : "",
    ),
  ].join("\n");
});

export const mentions = Effect.fn("leftovers.mentions")(function* (
  text: string,
  folder: string,
  { cwd, home }: { readonly cwd: string; readonly home: string },
) {
  const path = yield* Path.Path;
  const belowHome = Cargo.innerPath(home, folder);
  const spellings = [
    folder,
    path.relative(cwd, folder),
    ...(belowHome === null ? [] : [`~/${belowHome}`]),
  ];
  return spellings.some((spelling) => {
    for (let at = text.indexOf(spelling); at !== -1; at = text.indexOf(spelling, at + 1)) {
      const after = text.slice(at + spelling.length, at + spelling.length + 2);
      if (!/^(?:[\w-]|\.\w)/.test(after)) return true;
    }
    return false;
  });
});
