// oxlint-disable-next-line effecttsgo/node-builtin-import -- a Git server that only asks for a login.
import * as NodeHttp from "node:http";

import { expect, it, vi } from "@effect/vitest";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import { AttachmentToolkit } from "../../mcp/toolkits/attachment/tools.ts";
import { ProjectToolkit } from "../../mcp/toolkits/project/tools.ts";
import {
  agent,
  asked,
  callerOn,
  createThread,
  git,
  idle,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  model,
  modelSelection,
  move,
  noteOn,
  pick,
  projectAt,
  read,
  refusal,
  rolloutOf,
  said,
  send,
  stagedOn,
  threadId,
  threadsOn,
  treeOf,
  write,
} from "./Cargo.testkit.ts";

type Options = NonNullable<Parameters<typeof makeMachine>[2]>;

const shopWith = Effect.fnUntraced(function* (here: Options = {}, there: Options = {}) {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  yield* world.publish("shop");
  const repo = yield* world.clone("shop", path.join(world.root, "laptop-shop"));
  const laptop = yield* makeMachine("Laptop", world.root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
    ...here,
  });
  const box = yield* makeMachine("Box", world.root, there);
  yield* laptop.linkTo(box);
  yield* asked(laptop, "project:shop");
  return { ...world, path, repo, laptop, box };
});

const originOf = (folder: string) => git(folder, "config", "--get", "remote.origin.url");

it.live("a plain folder the other machine lacks is created there, each clone on its branch", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("api");
    const suite = path.join(root, "work", "suite");
    const api = yield* clone("api", path.join(suite, "api"));
    yield* git(api, "checkout", "--quiet", "-b", "feature/x");
    yield* git(api, "commit", "--quiet", "--allow-empty", "-m", "pushed feature");
    yield* git(api, "push", "--quiet", "-u", "origin", "feature/x");
    yield* write(path.join(suite, "plan.md"), "# plan\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:suite", suite, { title: "suite" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:suite");

    yield* move(laptop, box);
    const there = path.join(box.projects, "suite");
    expect(yield* read(path.join(there, "plan.md"))).toBe("# plan\n");
    expect(yield* git(path.join(there, "api"), "status", "--short", "--branch")).toBe(
      "## feature/x...origin/feature/x",
    );
    expect(yield* noteOn(box)).not.toContain("Stayed on Laptop");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a project in a folder only the unpushed branch has moves too", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("mono");
    const repo = yield* clone("mono", path.join(root, "laptop-mono"));
    yield* git(repo, "checkout", "--quiet", "-b", "feat/app");
    const app = path.join(repo, "packages", "app");
    yield* write(path.join(app, "index.ts"), "export {};\n");
    yield* git(repo, "add", "--all");
    yield* git(repo, "commit", "--quiet", "-m", "app package");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:app", app, { title: "App" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:app");
    const { there } = yield* move(laptop, box);
    const landed = path.join(there.thread.worktreePath ?? "", "packages", "app", "index.ts");
    expect(yield* read(landed)).toBe("export {};\n");
    expect(yield* box.projectFolders).toEqual([path.join(box.projects, "mono", "packages", "app")]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("repositories of one folder name get a folder each", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "acme-api", "other-api"], publish);
    const repo = yield* clone("shop", path.join(root, "work", "shop"));
    const one = yield* clone("acme-api", path.join(root, "work", "acme", "api"));
    const two = yield* clone("other-api", path.join(root, "work", "other", "api"));
    yield* write(path.join(one, "one.ts"), "one\n");
    yield* write(path.join(two, "two.ts"), "two\n");
    const trackedFolders = [one, two].map((folder) => ({ path: folder, name: "api" }));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop", trackedFolders })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    yield* move(laptop, box);
    const note = yield* noteOn(box);
    const [first, second] = [treeOf(note, one), treeOf(note, two)];
    expect(yield* read(path.join(first, "one.ts"))).toBe("one\n");
    expect(yield* originOf(first)).toBe("https://github.com/acme/acme-api.git");
    expect(yield* read(path.join(second, "two.ts"))).toBe("two\n");
    expect(yield* originOf(second)).toBe("https://github.com/acme/other-api.git");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("another repository in a neighbour's place is left alone and named", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "api", "web"], publish);
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const api = yield* clone("api", path.join(repo, "api"));
    yield* write(path.join(api, "draft.ts"), "export {};\n");
    const there = yield* clone("shop", path.join(root, "box-shop"));
    const other = yield* clone("web", path.join(there, "api"));
    yield* git(other, "commit", "--quiet", "--allow-empty", "-m", "never pushed");
    yield* write(path.join(other, "mine.txt"), "work on the box\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root, { projects: [projectAt("project:there", there)] });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* move(laptop, box);
    expect(yield* read(path.join(other, "mine.txt"))).toBe("work on the box\n");
    expect(yield* git(other, "log", "-1", "--format=%s")).toBe("never pushed");
    expect(yield* noteOn(box)).toContain("api (another folder is in its place there)");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("work that finds no room there is named with the reason", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("api");
    const suite = path.join(root, "work", "suite");
    const api = yield* clone("api", path.join(suite, "api"));
    yield* write(path.join(api, "draft.ts"), "export {};\n");
    yield* write(path.join(suite, "capture.bin"), "");
    yield* fileSystem.truncate(path.join(suite, "capture.bin"), 60 * 1024 ** 2);
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:suite", suite, { title: "suite" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* fileSystem.makeDirectory(path.join(box.worktrees, "api"), { recursive: true });
    yield* fileSystem.chmod(path.join(box.worktrees, "api"), 0o500);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:suite");
    yield* move(laptop, box);
    yield* fileSystem.chmod(path.join(box.worktrees, "api"), 0o700);
    expect(yield* noteOn(box)).toContain(
      "Stayed on Laptop: capture.bin; api (git worktree failed.).",
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a clone that waits for a password gives way to a copy from here", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, root, repo, laptop, box } = yield* shopWith({}, { cloneSilence: "2 seconds" });
    const server = NodeHttp.createServer((_request, response) => {
      response.writeHead(401, { "www-authenticate": 'Basic realm="private"' });
      response.end();
    });
    yield* Effect.callback<void>((resume) => {
      server.listen(0, "127.0.0.1", () => resume(Effect.void));
    });
    yield* Effect.addFinalizer(() => Effect.sync(() => server.close()));
    const { port } = server.address() as { readonly port: number };
    const window = path.join(root, "password-window.sh");
    yield* write(window, "#!/bin/sh\nexec sleep 60\n");
    yield* fileSystem.chmod(window, 0o755);
    vi.stubEnv("GIT_ASKPASS", window);
    const url = `http://127.0.0.1:${port}/acme/shop.git`;
    yield* git(repo, "remote", "set-url", "origin", url);
    yield* git(repo, "checkout", "--quiet", "-b", "fix/login");
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "unfinished feature");

    const { there } = yield* move(laptop, box);
    expect(there.thread.branch).toBe("fix/login");
    const project = path.join(box.projects, "shop");
    expect(yield* originOf(project)).toBe(url);
    expect(yield* git(project, "for-each-ref", "--format=%(refname:short)", "refs/heads")).toBe(
      "fix/login",
    );
    expect(yield* read(path.join(project, "app.ts"))).toContain('name = "shop"');
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("clones follow the setting for host folders", () =>
  Effect.gen(function* () {
    const { path, clone, laptop, box } = yield* shopWith(
      {},
      { settings: { ghqCloneLayout: true } },
    );
    const existing = path.join(box.projects, "github.com", "acme", "shop");
    yield* clone("shop", existing);
    yield* move(laptop, box);
    expect(yield* box.projectFolders).toEqual([existing]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread goes on with the account that is signed in there", () =>
  Effect.gen(function* () {
    const { path, laptop, box } = yield* shopWith({}, { account: "codex_2" });
    yield* write(path.join(laptop.codexHome, rolloutOf()), said("asked"));
    const handoff = yield* laptop.handoff;
    yield* handoff.start({ threadId, environmentId: box.environmentId });
    const [landed] = yield* threadsOn(box);
    expect(landed?.modelSelection.instanceId).toBe("codex_2");
    const { providerThreads } = yield* box.orchestrator.getThreadProjection(landed!.id);
    expect(providerThreads.map(({ providerInstanceId }) => providerInstanceId)).toContain(
      "codex_2",
    );
    expect(yield* read(path.join(box.codexHome, rolloutOf()))).toBe(said("asked"));
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine with a single provider takes threads of every other one", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith({}, { account: "cloud", driver: "acpRegistry" });
    const handoff = yield* laptop.handoff;
    const { state } = yield* handoff.start({ threadId, environmentId: box.environmentId });
    expect(state).toBe("departed");
    const [landed] = yield* threadsOn(box);
    expect(landed?.modelSelection.instanceId).toBe("cloud");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const CLOUD_MODEL = {
  instanceId: ProviderInstanceId.make("own-acpRegistry"),
  model: "deep-2",
  options: [{ id: "effort", value: "max" }],
};
const withCloud = (codex: ServerProvider) => [codex, agent(codex, "acpRegistry")];
const withClaude = (codex: ServerProvider) => [agent(codex, "claudeAgent"), codex];

it.live("a thread whose agent is missing there goes on with the one of the default model", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith(
      { agents: withCloud },
      { agents: withClaude, settings: { defaultModelSelection: modelSelection } },
    );
    yield* pick(laptop, CLOUD_MODEL);
    const { options } = yield* Effect.flatMap(laptop.handoff, (one) => one.options(threadId));
    expect(options).toMatchObject([{ label: "Box", reason: null }]);

    const { there } = yield* move(laptop, box);
    expect(there.thread.modelSelection.instanceId).toBe(modelSelection.instanceId);
    expect(yield* noteOn(box)).toContain(
      "Box has no ACP Registry, so this thread goes on with Codex",
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("without a default model that is ready there, such a thread stays", () =>
  Effect.gen(function* () {
    const signedOut = { agents: withClaude, signedInUntilChecked: true };
    const { root, laptop, box } = yield* shopWith(
      { agents: withCloud },
      { ...signedOut, settings: { defaultModelSelection: modelSelection } },
    );
    const desk = yield* makeMachine("Desk", root, { agents: withClaude });
    yield* laptop.linkTo(desk);
    yield* pick(laptop, CLOUD_MODEL);
    expect(yield* refusal(laptop, box)).toBe("ACP Registry is not installed on Box.");
    expect(yield* refusal(laptop, desk)).toBe("ACP Registry is not installed on Desk.");
    expect(yield* stagedOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a model the other machine does not offer gives way to one it has", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith(
      {},
      { agents: (codex) => [{ ...codex, models: [model("gpt-7")] }] },
    );
    const { there } = yield* move(laptop, box);
    expect(there.thread.modelSelection).toEqual({ ...modelSelection, model: "gpt-7" });
    expect(there.runs.map((run) => run.modelSelection.model)).toEqual(["gpt-7"]);
    expect(yield* noteOn(box)).toContain(
      "Box does not offer gpt-5.4, so this thread goes on with gpt-7.",
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a login that ended since the last look is noticed before anything is sent", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* shopWith({}, { signedInUntilChecked: true });
    expect(yield* refusal(laptop, box)).toBe("Codex is not signed in on Box.");
    expect(yield* stagedOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine that does not answer gets no half move", () =>
  Effect.gen(function* () {
    const crashes = yield* Ref.make(false);
    const { path, repo, laptop, box } = yield* shopWith({}, { crashes });
    yield* write(path.join(repo, ".env"), "SECRET=1\n");
    yield* box.stop;
    expect(yield* refusal(laptop, box)).toContain("Box did not answer");
    yield* box.restart;
    yield* Ref.set(crashes, true);
    expect(yield* refusal(laptop, box)).toBe(
      "The other machine is not answering right now. Try again.",
    );
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(thread.handoff).toBeUndefined();
    yield* Ref.set(crashes, false);
    const { there } = yield* move(laptop, box);
    expect(yield* read(path.join(there.thread.worktreePath ?? "", ".env"))).toBe("SECRET=1\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a link that ends on the way is named in words, and a new one confirms the move", () =>
  Effect.gen(function* () {
    const revoking = yield* Ref.make<Machine | null>(null);
    const lostImportReplies = yield* Ref.make(0);
    const { laptop, box } = yield* shopWith({
      lostImportReplies,
      onRequest: ({ method }) =>
        Effect.gen(function* () {
          const machine = yield* Ref.get(revoking);
          if (method !== "PUT" || machine === null) return;
          const sessions = yield* machine.auth.listSessions();
          yield* Effect.forEach(sessions, ({ sessionId }) => machine.auth.revokeSession(sessionId));
        }).pipe(Effect.orDie),
    });
    yield* Ref.set(revoking, box);
    expect(yield* refusal(laptop, box)).toBe(
      "The link to the other machine ended or no longer has full access. Link it again, then move.",
    );
    yield* Ref.set(revoking, null);
    yield* laptop.linkTo(box);

    yield* Ref.set(lostImportReplies, 2);
    yield* refusal(laptop, box);
    yield* laptop.linkTo(box);
    const handoff = yield* laptop.handoff;
    yield* handoff.settle(threadId);
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const [landed, ...others] = yield* threadsOn(box);
    expect(others).toEqual([]);
    expect(thread.handoff).toMatchObject({ state: "departed", threadId: landed?.id });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a landing that fails for good leaves none of the files there", () =>
  Effect.gen(function* () {
    const { path, repo, laptop, box } = yield* shopWith(
      {},
      { settings: { worktreesDirectory: "relative/not/usable" } },
    );
    yield* write(path.join(repo, ".env"), "SECRET=1\n");
    expect(yield* refusal(laptop, box)).toContain("worktree location is not usable");
    expect(yield* stagedOn(box)).toEqual([]);
    yield* send(laptop, "AGAIN: go on here");
    yield* idle(laptop, threadId);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("only the link that sent the files may land them, with nobody else's upload", () =>
  Effect.gen(function* () {
    const held = yield* Deferred.make<void>();
    const { root, laptop, box } = yield* shopWith({
      onImport: Effect.flatMap(Deferred.succeed(held, undefined), (first) =>
        first ? Effect.never : Effect.void,
      ),
    });
    const stranger = yield* makeMachine("Stranger", root, {
      projects: [projectAt("project:any", root)],
    });
    yield* stranger.linkTo(box);
    yield* createThread(stranger, "project:any");
    const handoff = yield* laptop.handoff;
    yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
    yield* Deferred.await(held);
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const land = Effect.fnUntraced(function* (from: Machine, attachmentId?: string) {
      const forwarding = yield* from.forwarding;
      const commit = "0".repeat(40);
      return yield* forwarding.call(
        callerOn(from),
        ProjectToolkit.tools.t3_thread_import,
        box.environmentId,
        {
          source: {
            environmentId: laptop.environmentId,
            threadId,
            handoffId: thread.handoff?.handoffId ?? "",
          },
          projectId: ProjectId.make("t3:there"),
          title: "Stolen",
          modelSelection,
          messages: [],
          ...(attachmentId === undefined
            ? {}
            : { bundle: { attachmentId, branch: null, tip: commit, snapshot: commit } }),
        },
      );
    });
    expect((yield* Effect.flip(land(stranger))).message).toContain("over another link");
    const uploads = yield* stranger.forwarding;
    const { attachmentId } = yield* uploads.call(
      callerOn(stranger),
      AttachmentToolkit.tools.t3_attachment_prepare_upload,
      box.environmentId,
      { upload: { type: "file", name: "theirs", mimeType: "text/plain", sizeBytes: 6 } },
    );
    expect((yield* Effect.flip(land(laptop, attachmentId))).message).toContain(
      "Only the caller that prepared",
    );
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("the home folder and a cut-off history are refused with the way out", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, root, clone, box } = yield* shopWith();
    const seed = yield* clone("shop", path.join(root, "seed-more"));
    yield* git(seed, "commit", "--quiet", "--allow-empty", "-m", "two");
    yield* git(seed, "push", "--quiet");
    const short = path.join(root, "short");
    const address = `file://${path.join(root, "forge", "shop.git")}`;
    yield* git(root, "clone", "--quiet", "--depth", "1", address, short);
    yield* git(short, "remote", "set-url", "origin", "https://github.com/acme/shop.git");
    yield* fileSystem.remove(path.join(root, "forge"), { recursive: true });
    const home = path.join(root, "home", "alex");
    yield* write(path.join(home, ".ssh", "id_ed25519"), "key\n");
    const desk = yield* makeMachine("Desk", root, {
      projects: [projectAt("project:short", short), projectAt("project:home", home)],
    });
    yield* desk.linkTo(box);
    yield* asked(desk, "project:short");
    expect(yield* refusal(desk, box)).toContain("Run git fetch --unshallow there");
    const other = ThreadId.make("thread:home");
    yield* asked(desk, "project:home", null, other);
    const refused = refusal(desk, box, other).pipe(
      Effect.provideService(HostProcess.HomeDirectory, home),
    );
    expect(yield* refused).toContain("The home folder does not move.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
