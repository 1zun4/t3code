import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Redacted from "effect/Redacted";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";

import { driver } from "./driver.ts";

const encoder = new TextEncoder();
const id = (digit: number) => `0000000${digit}-0000-4000-8000-000000000000`;

const PROJECTS = [
  { id: id(1), name: "Web App" },
  { id: id(2), name: "Infra" },
  { id: id(3), name: "Same Name" },
  { id: id(4), name: "Same Name" },
];
const SECRETS = [
  { id: id(5), key: "API_KEY", value: "sk-web", projectId: id(1) },
  { id: id(6), key: "API_KEY", value: "sk-infra\n", projectId: id(2) },
  { id: id(7), key: "TWICE", value: "a", projectId: id(1) },
  { id: id(8), key: "TWICE", value: "b", projectId: id(1) },
  { id: id(9), key: "LOOSE", value: "sk-loose", projectId: null },
];

type Answer = { readonly stdout?: unknown; readonly stderr?: string };

function fakeSecretsManager(answer: (args: ReadonlyArray<string>) => Answer | "missing") {
  const calls: Array<{ readonly args: string; readonly env: unknown }> = [];
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      if (!ChildProcess.isStandardCommand(command)) return yield* Effect.die("not a command");
      const args = command.args.map(String).filter((arg) => !arg.startsWith("--"));
      calls.push({ args: args.join(" "), env: command.options.env });
      const result = answer(args);
      if (result === "missing") {
        return yield* PlatformError.systemError({
          _tag: "NotFound",
          module: "ChildProcess",
          method: "spawn",
        });
      }
      const exitCode = Effect.succeed(
        ChildProcessSpawner.ExitCode(result.stdout === undefined ? 1 : 0),
      );
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode,
        exitStatus: Effect.map(exitCode, (code) => ({ _tag: "Exited", code })),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.make(encoder.encode(JSON.stringify(result.stdout) ?? "")),
        stderr: Stream.make(encoder.encode(result.stderr ?? "")),
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  return {
    calls,
    layer: Layer.mergeAll(
      Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
      NodeFileSystem.layer,
      NodeCrypto.layer,
    ),
  };
}

const fakeAccount = () =>
  fakeSecretsManager(([object, action, wanted]) => ({
    stdout:
      object === "project"
        ? PROJECTS
        : action === "get"
          ? SECRETS.find((secret) => secret.id === wanted)
          : SECRETS.filter((secret) => wanted === undefined || secret.projectId === wanted),
  }));

const config = { accessToken: "0.token", serverUrl: "https://vault.bitwarden.eu" };

describe("Bitwarden Secrets Manager driver", () => {
  it.effect("reads every reference from one listing and never guesses between two secrets", () => {
    const secretsManager = fakeAccount();
    return Effect.gen(function* () {
      const values = yield* driver.read(config, [
        "bws://Web App/API_KEY",
        `bws://${id(2).toUpperCase()}/API_KEY`,
        `bws://${id(9)}`,
        "bws://Web App/TWICE",
        "bws://Same Name/API_KEY",
        "bws://web app/API_KEY",
        "bws://Infra/LOOSE",
      ]);

      assert.deepStrictEqual(values, [
        "sk-web",
        "sk-infra\n",
        "sk-loose",
        undefined,
        undefined,
        undefined,
        undefined,
      ]);
      assert.deepStrictEqual(
        secretsManager.calls.map(({ args }) => args),
        ["project list", "secret list"],
      );
    }).pipe(Effect.provide(secretsManager.layer));
  });

  it.effect("asks for no more secrets than the references name", () => {
    const secretsManager = fakeAccount();
    return Effect.gen(function* () {
      assert.deepStrictEqual(yield* driver.read(config, [`bws://${id(9)}`]), ["sk-loose"]);
      const inOneProject = ["bws://Infra/API_KEY", "bws://Infra/GONE"];
      assert.deepStrictEqual(yield* driver.read(config, inOneProject), ["sk-infra\n", undefined]);
      assert.deepStrictEqual(
        secretsManager.calls.map(({ args }) => args),
        [`secret get ${id(9)}`, "project list", `secret list ${id(2)}`],
      );
    }).pipe(Effect.provide(secretsManager.layer));
  });

  it.effect("sends a typed token to the typed address, or else to bitwarden.com", () => {
    const secretsManager = fakeAccount();
    return Effect.gen(function* () {
      const reference = `bws://${id(9)}`;
      yield* driver.read(config, [reference]);
      yield* driver.read({ ...config, serverUrl: "" }, [reference]);
      yield* driver.read({ accessToken: "", serverUrl: "" }, [reference]);
      const accessToken = Redacted.make("0.token");
      assert.deepStrictEqual(
        secretsManager.calls.map(({ env }) => env),
        [
          { BWS_ACCESS_TOKEN: accessToken, BWS_SERVER_URL: "https://vault.bitwarden.eu" },
          { BWS_ACCESS_TOKEN: accessToken, BWS_SERVER_URL: "https://vault.bitwarden.com" },
          {},
        ],
      );
    }).pipe(Effect.provide(secretsManager.layer));
  });

  it.effect("says what is wrong with the token, the connection or the CLI", () => {
    const check = (answer: Answer | "missing") => {
      const secretsManager = fakeSecretsManager(() => answer);
      return Effect.gen(function* () {
        const empty = { accessToken: "", serverUrl: "" };
        const reference = "bws://Web App/API_KEY";
        assert.deepStrictEqual(yield* driver.read(empty, [reference]), [undefined]);
        return yield* driver.check!(empty, { directory: "/unused", prompt: true });
      }).pipe(Effect.provide(secretsManager.layer));
    };
    return Effect.gen(function* () {
      for (const [answer, problem] of [
        ["missing", "Install the Bitwarden Secrets Manager CLI (bws)"],
        [{ stderr: "Missing access token" }, "Add an access token"],
        [{ stderr: 'server: [400 Bad Request] {"error":"invalid_client"}' }, "refused the access"],
        [{ stderr: "Doesn't contain a decryption key" }, "refused the access token"],
        [{ stderr: "The decryption operation failed" }, "refused the access token"],
        [{ stderr: "server: [429 Too Many Requests]" }, "limiting requests"],
        [{ stderr: "error sending request for url (https://x)" }, "Could not reach Bitwarden"],
        [{ stderr: "server: [503 Service Unavailable]" }, "Could not reach Bitwarden"],
        [{ stderr: "panicked" }, "Run bws project list"],
      ] as const) {
        assert.include(yield* check(answer), problem);
      }
    });
  });
});
