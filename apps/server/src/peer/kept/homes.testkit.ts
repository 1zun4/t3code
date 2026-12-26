// oxlint-disable effecttsgo/node-builtin-import -- the servers are real processes that get killed.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Net from "@t3tools/shared/Net";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../config.ts";
import * as Sqlite from "../../persistence/Sqlite.ts";
import * as PeerLinks from "../PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment } from "../PeerLinks.testkit.ts";

const bin = NodeURL.fileURLToPath(new URL("../../bin.ts", import.meta.url));
const hurried = new URL("./fixtures/hurried.mjs", import.meta.url).href;
const agent = NodeURL.fileURLToPath(new URL("./fixtures/agent.mjs", import.meta.url));

const encodeSettings = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

export interface Home {
  readonly name: string;
  readonly home: string;
  readonly t3Home: string;
}

const environmentOf = ({ home, t3Home }: Home) => ({
  HOME: home,
  PATH: "/usr/local/bin:/usr/bin:/bin",
  LANG: "C.UTF-8",
  T3CODE_HOME: t3Home,
  T3CODE_TELEMETRY_ENABLED: "false",
  NODE_OPTIONS: "--max-old-space-size=1024",
});

const run = Effect.fnUntraced(function* (
  command: string,
  args: ReadonlyArray<string>,
  options: { readonly cwd?: string; readonly env?: Record<string, string> } = {},
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const child = yield* spawner.spawn(
    ChildProcess.make(command, args, { ...options, stdin: "ignore", extendEnv: true }),
  );
  const said = yield* child.all.pipe(Stream.decodeText, Stream.mkString);
  return (yield* child.exitCode) === 0 ? said.trim() : yield* Effect.die(said);
}, Effect.scoped);

const cli = (home: Home, ...args: ReadonlyArray<string>) =>
  run(process.execPath, [bin, ...args], { env: environmentOf(home) });

export const seen = Effect.fnUntraced(function* <E, R>(
  directory: string,
  isThere: Effect.Effect<boolean, E, R>,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  yield* Stream.merge(Stream.tick("1 second"), fileSystem.watch(directory)).pipe(
    Stream.buffer({ capacity: 1, strategy: "sliding" }),
    Stream.mapEffect(() => isThere),
    Stream.filter((found) => found),
    Stream.runHead,
  );
});

const textUntil = Effect.fnUntraced(function* (
  directory: string,
  file: string,
  isThere: (text: string) => boolean,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let text = "";
  yield* seen(
    directory,
    fileSystem.readFileString(path.join(directory, file)).pipe(
      Effect.map((read) => isThere((text = read))),
      Effect.orElseSucceed(() => false),
    ),
  );
  return text;
});

export const agentLog = ({ t3Home }: Pick<Home, "t3Home">, last: ReadonlyArray<string> = []) =>
  Effect.map(
    textUntil(`${t3Home}/agent`, "log", (text) => {
      const count = (lines: ReadonlyArray<string>, line: string) =>
        lines.filter((one) => one === line).length;
      return last.every((line) => count(text.split("\n"), line) >= count(last, line));
    }),
    (text) => text.trim().split("\n"),
  );

export const startThread = Effect.fnUntraced(function* (home: Home, at: string, text: string) {
  const model = ["--provider", "steady", "--model", "default"];
  const said = yield* cli(home, "thread", "start", at, text, ...model);
  return ThreadId.make(said.split("\n").at(-1)!);
});

const makeHome = Effect.fnUntraced(function* (
  directory: string,
  name: string,
  files: Readonly<Record<string, string>> = {},
  mainServer: string | null = null,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const home = `${directory}/${name}`;
  const t3Home = `${home}/.t3`;
  yield* fileSystem.makeDirectory(`${t3Home}/userdata`, { recursive: true });
  yield* fileSystem.makeDirectory(`${t3Home}/agent`);
  yield* fileSystem.writeFileString(`${t3Home}/agent/log`, "");
  const off = (driver: string) => [driver, { driver, enabled: false }];
  const settings = yield* encodeSettings({
    environmentName: name,
    mainServer,
    enableProviderUpdateChecks: false,
    automaticGitFetchInterval: 0,
    providerInstances: {
      steady: {
        driver: "acpRegistry",
        enabled: true,
        config: { source: "local", commandPath: process.execPath, commandArgs: [agent] },
      },
      ...Object.fromEntries(
        ["claudeAgent", "codex", "antigravity", "opencode", "pi", "cursor", "grok"].map(off),
      ),
    },
  });
  for (const [file, text] of Object.entries({ "settings.json": settings, ...files })) {
    yield* fileSystem.writeFileString(`${t3Home}/userdata/${file}`, text);
  }
  const made: Home = { name, home, t3Home };
  return made;
});

export const serve = Effect.fnUntraced(function* (home: Home, port: number, isHurried = false) {
  const fileSystem = yield* FileSystem.FileSystem;
  const { NODE_OPTIONS, ...rest } = environmentOf(home);
  const env = {
    ...rest,
    NODE_OPTIONS: isHurried ? `${NODE_OPTIONS} --import=${hurried}` : NODE_OPTIONS,
  };
  const log = yield* Effect.acquireRelease(
    Effect.sync(() => NodeFS.openSync(`${home.home}.log`, "a")),
    (file) => Effect.sync(() => NodeFS.closeSync(file)),
  );
  yield* fileSystem.remove(`${home.t3Home}/userdata/server-runtime.json`, { force: true });
  const { child, exited } = yield* Effect.acquireRelease(
    Effect.sync(() => {
      const child = NodeChildProcess.spawn(
        process.execPath,
        [bin, "serve", "--host", "127.0.0.1", "--port", String(port)],
        {
          cwd: home.home,
          env,
          stdio: ["ignore", log, log],
        },
      );
      const exited = new Promise<number | null>((done) => child.once("exit", done));
      return { child, exited };
    }),
    ({ child, exited }) =>
      Effect.suspend(() => {
        child.kill("SIGKILL");
        return Effect.promise(() => exited);
      }),
  );
  const end = (signal: NodeJS.Signals) =>
    Effect.suspend(() => {
      child.kill(signal);
      return Effect.promise(() => exited);
    });
  yield* textUntil(`${home.t3Home}/userdata`, "server-runtime.json", (text) => text !== "").pipe(
    Effect.raceFirst(
      Effect.flatMap(
        Effect.promise(() => exited),
        (code) => Effect.die(`${home.name} exited with ${code}`),
      ),
    ),
  );
  return { end };
});

const laptop = "0e1e2e3e-0000-4000-8000-000000000001";
const server = "0e1e2e3e-0000-4000-8000-000000000002";
const decodePairing = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ credential: Schema.String })),
);

export const layerHomes = Layer.mergeAll(
  NodeHttpServer.layerTest,
  FetchHttpClient.layer,
  NodeServices.layer,
  NodeCrypto.layer,
  Net.layer,
);

export const rowsIn = ({ t3Home }: Home, query: string) =>
  Effect.sync(() => {
    const db = new NodeSqlite.DatabaseSync(`${t3Home}/userdata/statev2.sqlite`, { readOnly: true });
    const rows = db.prepare(query).all();
    db.close();
    return rows;
  });

export const threadsIn = (home: Home) =>
  Effect.map(
    rowsIn(
      home,
      `SELECT title, json_extract(payload_json, '$.handoff.state') AS state,
         json_extract(payload_json, '$.handoff.held') AS held
       FROM orchestration_v2_projection_threads ORDER BY title`,
    ),
    (rows) =>
      rows.map(({ held, state, title }) => ({ held, state, title: String(title).slice(0, 14) })),
  );

export const keptIn = ({ t3Home }: Home) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const root = `${t3Home}/userdata/kept`;
    const names = yield* fileSystem.readDirectory(root, { recursive: true });
    return names.filter((name) => name.endsWith("/thread.json")).length;
  }).pipe(Effect.orElseSucceed(() => 0));

export const makeGone = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const { reserveLoopbackPort } = yield* Net.NetService;
  const directory = yield* fileSystem.realPath(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-kept-" }),
  );
  const main = yield* makeHome(directory, "main", { "environment-id": `${server}\n` });
  const away = yield* makeHome(directory, "laptop", { "environment-id": `${laptop}\n` }, server);
  const app = `${away.home}/app`;
  yield* run("git", ["init", "--quiet", app]);
  const identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com"];
  const commit = ["commit", "--quiet", "--allow-empty", "-m", "start"];
  yield* run("git", [...identity, ...commit], { cwd: app });
  yield* fileSystem.writeFileString(`${app}/draft.txt`, "unfinished\n");

  const mainPort = yield* reserveLoopbackPort();
  const first = yield* serve(main, mainPort);
  const { credential } = yield* cli(main, "auth", "pairing", "create", "--json").pipe(
    Effect.flatMap(decodePairing),
  );
  const layerConfig = ServerConfig.layerTest(process.cwd(), away.t3Home).pipe(
    Layer.provide(NodeServices.layer),
  );
  yield* PeerLinks.PeerLinks.pipe(
    Effect.flatMap((links) =>
      links.link({
        url: `http://127.0.0.1:${mainPort}`,
        pairingCode: credential,
        access: "full-access",
      }),
    ),
    Effect.provide(
      layerLinkingEnvironment(
        descriptorOf(laptop, "laptop"),
        ServerSecretStore.layer.pipe(Layer.provide(layerConfig)),
        Sqlite.layerConfig.pipe(Layer.provide(Layer.merge(layerConfig, NodeServices.layer))),
      ),
    ),
  );
  const port = yield* reserveLoopbackPort();
  const machine = yield* serve(away, port);
  yield* cli(away, "project", "add", app);
  yield* Effect.all(
    [startThread(away, app, "WORK solo"), startThread(away, app, "DELEGATE child")],
    { concurrency: 2 },
  );
  yield* agentLog(away, ["began solo", "began child"]);
  yield* seen(
    `${main.t3Home}/userdata`,
    Effect.map(keptIn(main), (count) => count === 3),
  );

  yield* machine.end("SIGTERM");
  const held = (title: string) => ({ title, state: "departing", held: 1 });
  expect(yield* threadsIn(away)).toEqual([
    held("DELEGATE child"),
    held("WORK child"),
    held("WORK solo"),
  ]);
  return { main, mainPort, first, away, port, app };
});
