import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Redacted from "effect/Redacted";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { driver } from "./driver.ts";

const encoder = new TextEncoder();
const USER_ID = "99ee88d2-6046-4ea7-92c2-acac464b1412";
const OTHER_USER_ID = "11111111-6046-4ea7-92c2-acac464b1412";
const itemId = (digit: number) => `0000000${digit}-0000-4000-8000-000000000000`;

const ITEMS = [
  {
    id: itemId(1),
    name: "OpenAI",
    notes: "a note",
    login: {
      username: "alice",
      password: "sk-live ",
      totp: "otpauth://totp/x",
      uris: [{ match: null, uri: "https://platform.openai.com" }],
    },
    fields: [
      { name: "api key", value: "sk-field", type: 1 },
      { name: "password", value: "sk-custom", type: 1 },
      { name: "twice", value: "a", type: 0 },
      { name: "twice", value: "b", type: 0 },
      { name: "linked", value: null, type: 3 },
    ],
  },
  { id: itemId(2), name: "OpenAI backup", login: { username: null, password: "sk-backup" } },
  { id: itemId(3), name: "Twin", login: { username: "a", password: "sk-a" } },
  { id: itemId(4), name: "Twin", login: { username: "b", password: "sk-b" } },
  {
    id: itemId(5),
    name: "Server",
    login: null,
    sshKey: { privateKey: "-----BEGIN\nkey\n-----END\n" },
  },
];

interface Call {
  readonly args: string;
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly secretEnv: ReadonlyArray<string>;
  readonly stdin: string | undefined;
}

type Answer =
  | { readonly stdout?: string; readonly stderr?: string; readonly code?: number }
  | "hang"
  | "missing";

function layerBitwarden(
  answer: (call: Call) => Effect.Effect<Answer, PlatformError.PlatformError, FileSystem.FileSystem>,
) {
  const calls: Array<Call> = [];
  const hanging = Deferred.makeUnsafe<void>();
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      if (!ChildProcess.isStandardCommand(command)) return yield* Effect.die("not a command");
      const { env = {}, stdin } = command.options;
      const call: Call = {
        args: command.args.join(" "),
        env: Object.fromEntries(
          Object.entries(env).map(([name, value]) => [
            name,
            Redacted.isRedacted(value) ? Redacted.value(value) : value,
          ]),
        ),
        secretEnv: Object.entries(env).flatMap(([name, value]) =>
          Redacted.isRedacted(value) ? [name] : [],
        ),
        stdin: Stream.isStream(stdin)
          ? yield* stdin.pipe(Stream.decodeText(), Stream.mkString)
          : undefined,
      };
      calls.push(call);
      const result = yield* answer(call).pipe(Effect.provide(NodeFileSystem.layer));
      if (result === "missing") {
        return yield* PlatformError.systemError({
          _tag: "NotFound",
          module: "ChildProcess",
          method: "spawn",
        });
      }
      if (result === "hang") yield* Deferred.succeed(hanging, undefined);
      const { stdout = "", stderr = "", code = 0 } = result === "hang" ? {} : result;
      const exitCode =
        result === "hang" ? Effect.never : Effect.succeed(ChildProcessSpawner.ExitCode(code));
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode,
        exitStatus: Effect.map(exitCode, (exited) => ({ _tag: "Exited", code: exited })),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.make(encoder.encode(stdout)),
        stderr: Stream.make(encoder.encode(stderr)),
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  return {
    calls,
    hanging,
    argsSoFar: () => calls.splice(0).map(({ args }) => args),
    layer: Layer.mergeAll(
      Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
      NodeFileSystem.layer,
      NodeCrypto.layer,
    ),
  };
}

const KEY_SECRET = "key-secret";
const PASSWORD = "master password";

function fakeBitwarden(
  options: {
    readonly signedIn?: boolean;
    readonly appApproves?: boolean;
    readonly portable?: boolean;
  } = {},
) {
  const account = { keySecret: KEY_SECRET, password: PASSWORD };
  const answers: { login?: Answer; sync?: Answer; totp?: Answer } = {};
  const folders = new Map<string | undefined, { password?: string; session?: string }>([
    [undefined, options.signedIn === true ? { password: PASSWORD } : {}],
  ]);
  let unlocks = 0;
  const bitwarden = layerBitwarden(
    Effect.fnUntraced(function* ({ args, env, stdin }) {
      const directory = env.BITWARDENCLI_APPDATA_DIR;
      if (directory !== undefined && options.portable !== true) {
        const fileSystem = yield* FileSystem.FileSystem;
        if (!(yield* fileSystem.exists(`${directory}/data.json`))) {
          folders.delete(directory);
          yield* fileSystem.makeDirectory(directory, { recursive: true });
          yield* fileSystem.writeFileString(`${directory}/data.json`, "{}");
        }
      }
      const folder = folders.get(directory) ?? {};
      folders.set(directory, folder);
      const unlocked = folder.session !== undefined && env.BW_SESSION === folder.session;
      const open = () => ({ stdout: (folder.session = `session ${++unlocks}`) });
      switch (args) {
        case "status":
          return {
            stdout: JSON.stringify({
              status:
                folder.password === undefined
                  ? "unauthenticated"
                  : unlocked
                    ? "unlocked"
                    : "locked",
            }),
          };
        case "login --apikey --nointeraction":
          if (answers.login !== undefined) return answers.login;
          if (env.BW_CLIENTSECRET !== account.keySecret) {
            return { code: 1, stderr: "client_id or client_secret is incorrect. Try again." };
          }
          folder.password = account.password;
          return { stdout: "You are logged in!" };
        case "unlock --raw --nointeraction --passwordenv BW_PASSWORD":
          return env.BW_PASSWORD === folder.password
            ? open()
            : { code: 1, stderr: "Cryptography error" };
        case "unlock --raw":
          return options.appApproves === true && stdin === "\n" ? open() : { stdout: "\n" };
        case "sync --nointeraction":
          return answers.sync ?? {};
        case "list items --nointeraction":
          return unlocked
            ? { stdout: JSON.stringify(ITEMS) }
            : { code: 1, stderr: "Vault is locked." };
        case `get totp ${itemId(1)} --nointeraction`:
          return answers.totp ?? { stdout: "123456" };
        default:
          return args.startsWith("config server ") ? {} : { code: 1 };
      }
    }),
  );
  const lockElsewhere = () => {
    folders.get(undefined)!.session = "another session";
  };
  return { ...bitwarden, account, answers, lockElsewhere };
}

const config = {
  serverUrl: "https://vault.example.com",
  clientId: `user.${USER_ID}`,
  clientSecret: KEY_SECRET,
  masterPassword: PASSWORD,
};
const serversOwn = { serverUrl: "", clientId: "", clientSecret: "", masterPassword: "" };

const STATUS = "status";
const CONFIG_SERVER = "config server https://vault.example.com";
const LOGIN = "login --apikey --nointeraction";
const UNLOCK = "unlock --raw --nointeraction --passwordenv BW_PASSWORD";
const SYNC = "sync --nointeraction";
const LIST = "list items --nointeraction";
const FIRST_READ = [STATUS, CONFIG_SERVER, LOGIN, UNLOCK, SYNC, LIST];

const makeDirectory = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-bitwarden-" });
});

describe("Bitwarden driver", () => {
  it.effect("signs in to a folder of its own and reads every reference from one listing", () => {
    const bitwarden = fakeBitwarden();
    return Effect.gen(function* () {
      const directory = yield* makeDirectory;
      const values = yield* driver.read(
        config,
        [
          "bw://OpenAI/password",
          "bw://OpenAI/fields/password",
          "bw://OpenAI/api key",
          "bw://OpenAI/uri",
          "bw://OpenAI/totp",
          "bw://Server/privateKey",
          `bw://${itemId(3).toUpperCase()}/password`,
        ],
        directory,
      );

      assert.deepStrictEqual(values, [
        "sk-live ",
        "sk-custom",
        "sk-field",
        "https://platform.openai.com",
        "123456",
        "-----BEGIN\nkey\n-----END\n",
        "sk-a",
      ]);
      for (const { args, env, secretEnv } of bitwarden.calls) {
        assert.strictEqual(env.BITWARDENCLI_APPDATA_DIR, directory);
        assert.isTrue("BW_SESSION" in env, "the server's own session must not reach this account");
        for (const [name, value] of Object.entries(env)) {
          if (value === undefined || name === "BITWARDENCLI_APPDATA_DIR") continue;
          assert.include(secretEnv, name);
          assert.notInclude(args, value);
        }
      }
      assert.deepStrictEqual(bitwarden.argsSoFar(), [
        ...FIRST_READ,
        `get totp ${itemId(1)} --nointeraction`,
      ]);

      yield* driver.read(config, ["bw://OpenAI/password"], directory);
      assert.deepStrictEqual(bitwarden.argsSoFar(), [LIST]);
      yield* TestClock.adjust("4 seconds");
      yield* driver.read(config, ["bw://OpenAI/password"], directory);
      assert.deepStrictEqual(bitwarden.argsSoFar(), [SYNC, LIST]);
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("does not guess between items or fields that share a name", () => {
    const bitwarden = fakeBitwarden();
    return Effect.gen(function* () {
      const values = yield* driver.read(
        config,
        [
          "bw://Twin/password",
          "bw://OpenAI/twice",
          "bw://OpenAI/linked",
          "bw://openai/password",
          "bw://OpenAI back/password",
          "bw://OpenAI/constructor",
          `bw://${itemId(9)}/password`,
        ],
        yield* makeDirectory,
      );

      assert.deepStrictEqual(values, Array(7).fill(undefined));
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("keeps no folder that was signed in with another account or key", () => {
    const bitwarden = fakeBitwarden();
    const reference = "bw://OpenAI/password";
    return Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const directory = yield* makeDirectory;
      const read = (edited: Partial<typeof config>) =>
        driver.read({ ...config, ...edited }, [reference], directory);
      const check = (edited: Partial<typeof config>) =>
        driver.check!({ ...config, ...edited }, { directory, prompt: false });
      const vault = `${directory}/vault`;
      yield* read({});
      yield* fileSystem.writeFileString(vault, "the first account's vault");
      yield* check({});
      assert.isTrue(yield* fileSystem.exists(vault));
      bitwarden.argsSoFar();

      assert.deepStrictEqual(yield* read({ clientId: `user.${OTHER_USER_ID}` }), ["sk-live "]);
      assert.deepStrictEqual(bitwarden.argsSoFar(), FIRST_READ);
      assert.isFalse(yield* fileSystem.exists(vault));

      yield* read({});
      assert.include(yield* check({ clientSecret: "made up" }), "refused the API key");
      yield* read({});
      bitwarden.account.keySecret = "rotated";
      bitwarden.argsSoFar();
      assert.deepStrictEqual(yield* read({ clientSecret: "rotated" }), ["sk-live "]);
      assert.deepStrictEqual(bitwarden.argsSoFar(), FIRST_READ);

      assert.include(yield* check({ clientSecret: "" }), "Add both the client ID");
      assert.isFalse(yield* fileSystem.exists(directory));
      assert.strictEqual(yield* check({ clientSecret: "rotated" }), undefined);
      yield* driver.check!(serversOwn, { directory, prompt: false });
      assert.isFalse(yield* fileSystem.exists(directory));
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("accepts a master password that was changed at Bitwarden", () => {
    const bitwarden = fakeBitwarden();
    return Effect.gen(function* () {
      const directory = yield* makeDirectory;
      const check = (masterPassword: string) =>
        driver.check!({ ...config, masterPassword }, { directory, prompt: false });
      assert.strictEqual(yield* check(PASSWORD), undefined);
      bitwarden.account.password = "changed";
      bitwarden.argsSoFar();

      assert.strictEqual(yield* check("changed"), undefined);
      assert.deepStrictEqual(bitwarden.argsSoFar(), [
        STATUS,
        UNLOCK,
        CONFIG_SERVER,
        LOGIN,
        UNLOCK,
        SYNC,
      ]);
      assert.include(yield* check("wrong"), "did not accept the master password");
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("reads the last sync while Bitwarden is away and says so when asked", () => {
    const bitwarden = fakeBitwarden();
    return Effect.gen(function* () {
      const directory = yield* makeDirectory;
      const read = driver.read(config, ["bw://OpenAI/password"], directory);
      const check = (prompt = true) => driver.check!(config, { directory, prompt });
      yield* read;

      bitwarden.answers.sync = {
        code: 1,
        stderr: "Syncing failed: FetchError: request to https://vault.example.com failed",
      };
      yield* TestClock.adjust("4 seconds");
      assert.deepStrictEqual(yield* read, ["sk-live "]);
      bitwarden.argsSoFar();
      const away = yield* check(false);
      assert.include(away, "Could not reach Bitwarden.");
      assert.include(away, "as of its last sync");
      assert.deepStrictEqual(bitwarden.argsSoFar(), []);

      bitwarden.answers.sync = {
        code: 1,
        stderr: 'Syncing failed: {"response":{"error":"invalid_client"},"statusCode":400}',
      };
      const refused = yield* check();
      assert.include(refused, "refused the API key");
      assert.notInclude(refused, "last sync");
      assert.deepStrictEqual(yield* read, [undefined]);

      delete bitwarden.answers.sync;
      assert.strictEqual(yield* check(), undefined);
      assert.deepStrictEqual(yield* read, ["sk-live "]);
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("unlocks the server's own bw with the desktop app, never while only checking", () => {
    const bitwarden = fakeBitwarden({ signedIn: true, appApproves: true });
    return Effect.gen(function* () {
      const directory = yield* makeDirectory;
      const check = driver.check!(serversOwn, { directory, prompt: false });
      const read = driver.read(serversOwn, ["bw://OpenAI/password"], directory);
      assert.include(yield* check, "Bitwarden is locked.");
      assert.deepStrictEqual(bitwarden.argsSoFar(), [STATUS]);

      assert.deepStrictEqual(yield* read, ["sk-live "]);
      assert.isTrue(bitwarden.calls.every(({ env }) => !("BITWARDENCLI_APPDATA_DIR" in env)));
      assert.include(bitwarden.argsSoFar(), "unlock --raw");
      assert.strictEqual(yield* check, undefined);

      bitwarden.lockElsewhere();
      bitwarden.argsSoFar();
      assert.deepStrictEqual(yield* read, ["sk-live "]);
      assert.deepStrictEqual(bitwarden.argsSoFar(), [LIST, STATUS, "unlock --raw", LIST]);

      yield* TestClock.adjust("11 minutes");
      assert.include(yield* check, "Bitwarden is locked.");
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });

  it.effect("says what keeps the vault closed", () => {
    const check = (bitwarden: ReturnType<typeof layerBitwarden>, checked: typeof config) =>
      Effect.gen(function* () {
        const directory = yield* makeDirectory;
        const reference = "bw://OpenAI/password";
        assert.deepStrictEqual(yield* driver.read(checked, [reference], directory), [undefined]);
        return yield* driver.check!(checked, { directory, prompt: true });
      }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
    const loginFails = (stderr: string) => {
      const bitwarden = fakeBitwarden();
      bitwarden.answers.login = { code: 1, stderr };
      return bitwarden;
    };
    return Effect.gen(function* () {
      for (const [bitwarden, checked, problem] of [
        [layerBitwarden(() => Effect.succeed("missing")), config, "Install the Bitwarden CLI (bw)"],
        [fakeBitwarden({ portable: true }), config, "bw-data folder next to the program"],
        [fakeBitwarden(), serversOwn, "Bitwarden is signed out."],
        [fakeBitwarden({ signedIn: true }), serversOwn, "Bitwarden is locked."],
        [
          fakeBitwarden({ signedIn: true }),
          { ...serversOwn, masterPassword: "x" },
          "did not accept the master password",
        ],
        [fakeBitwarden(), { ...config, clientSecret: "" }, "Add both the client ID"],
        [fakeBitwarden(), { ...config, clientSecret: "x" }, "refused the API key"],
        [loginFails("Rate limit exceeded. Try again later."), config, "limiting requests"],
        [
          loginFails('Unable to fetch ServerConfig\n{"response":null,"statusCode":503}'),
          config,
          "Could not reach Bitwarden",
        ],
        [loginFails("Legacy encryption is no longer supported."), config, "bw login --apikey"],
      ] as const) {
        assert.include(yield* check(bitwarden, checked), problem);
      }
    });
  });

  it.effect("keeps what it has read when bw stops answering, and other vaults readable", () => {
    const bitwarden = fakeBitwarden();
    return Effect.gen(function* () {
      const directory = yield* makeDirectory;
      const elsewhere = yield* makeDirectory;
      const password = "bw://OpenAI/password";
      yield* driver.read(config, [password], elsewhere);
      bitwarden.answers.totp = "hang";

      const reading = yield* driver
        .read(config, ["bw://OpenAI/totp", password], directory)
        .pipe(Effect.forkChild);
      yield* Deferred.await(bitwarden.hanging);
      assert.deepStrictEqual(yield* driver.read(config, [password], elsewhere), ["sk-live "]);
      yield* TestClock.adjust("1 minute");

      assert.deepStrictEqual(yield* Fiber.join(reading), [undefined, "sk-live "]);
      assert.include(
        yield* driver.check!(config, {
          directory: elsewhere,
          prompt: false,
          unreadable: "bw://OpenAI/totp",
        }),
        "a Premium plan",
      );
    }).pipe(Effect.scoped, Effect.provide(bitwarden.layer));
  });
});
