import {
  isCommandMissingCause,
  spawnAndCollect,
} from "@t3tools/provider-core/server/snapshotProbe";
import { defineSecretProviderDriver, digestOf } from "@t3tools/secret-provider-core/server/driver";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";

import {
  type BitwardenSecretProviderConfig,
  definition,
  parseBitwardenReference,
} from "../shared/definition.ts";

const BITWARDEN_ID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

const BITWARDEN_BINARY = "bw";
const CODE_FIELD = "totp";
const READ_TIMEOUT = Duration.seconds(45);
const SYNC_TIMEOUT = Duration.seconds(20);
const SYNC_AGAIN_AFTER = Duration.seconds(3);
const FAILED_SYNC_AGAIN_AFTER = Duration.seconds(30);
const APPROVAL_IDLE_LIMIT = Duration.minutes(10);
const US_CLOUD = "https://bitwarden.com";

const PROBLEMS = {
  not_installed: "Install the Bitwarden CLI (bw) on the T3 Code server.",
  shared_folder:
    "This bw keeps its data in a bw-data folder next to the program, so T3 Code cannot sign in apart from it. Remove that folder, or leave the API key and the server URL empty to use the account it is signed in to.",
  signed_out:
    "Bitwarden is signed out. Add an API key in Settings > Secrets, or run bw login on the T3 Code server.",
  key_incomplete:
    "Add both the client ID and the client secret of the Bitwarden API key in Settings > Secrets. To use the account bw is signed in to, leave both and the server URL empty.",
  key_refused:
    "Bitwarden refused the API key. Check the client ID, the client secret and the server URL.",
  rate_limited: "Bitwarden is limiting requests from the T3 Code server. Try again in a minute.",
  unreachable:
    "Could not reach Bitwarden. Check the server URL, its certificate and the connection of the T3 Code server.",
  sign_in_failed:
    "The Bitwarden CLI (bw) could not sign in. Run bw login --apikey on the T3 Code server to see why.",
  locked:
    "Bitwarden is locked. Add the master password in Settings > Secrets, or unlock it with the Bitwarden desktop app on the T3 Code server.",
  password_refused: "Bitwarden did not accept the master password.",
  no_code:
    "It has no code for this reference. Check the spelling. Codes need an authenticator key in the item and, on bitwarden.com, a Premium plan.",
  timed_out: "Bitwarden did not answer in time. Check the connection of the T3 Code server.",
  failed: "The Bitwarden CLI (bw) failed. Run bw status on the T3 Code server to see why.",
} as const;
type Problem = keyof typeof PROBLEMS;

const PROBLEM_TEXTS: ReadonlyArray<readonly [RegExp, Problem]> = [
  [/client_id|client_secret|invalid_client/, "key_refused"],
  [/Rate limit exceeded/, "rate_limited"],
  [/FetchError|"response":null/, "unreachable"],
];
const problemIn = (stderr: string, otherwise: Problem) => {
  const reason = stderr.trim().split("\n").at(-1) ?? "";
  return PROBLEM_TEXTS.find(([text]) => text.test(reason))?.[1] ?? otherwise;
};

class BitwardenError extends Schema.TaggedError<BitwardenError>()("BitwardenError", {
  problem: Schema.Literals(Object.keys(PROBLEMS) as Array<Problem>),
  readsLastSync: Schema.optional(Schema.Boolean),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    const text = PROBLEMS[this.problem];
    return this.readsLastSync === true
      ? `${text} Until then, T3 Code reads the vault as of its last sync.`
      : text;
  }
}

interface DataFolder {
  readonly lock: Semaphore.Semaphore;
  session?: {
    readonly configDigest: string;
    readonly key: Redacted.Redacted<string> | undefined;
    readonly approved: boolean;
    usedAt: number;
  };
  sync?: { readonly problem: Problem | undefined; readonly validUntil: number } | undefined;
}

const dataFolders = new Map<string | undefined, DataFolder>();
const dataFolderAt = (directory: string | undefined) => {
  const folder: DataFolder = dataFolders.get(directory) ?? { lock: Semaphore.makeUnsafe(1) };
  dataFolders.set(directory, folder);
  return folder;
};

interface Vault {
  readonly config: BitwardenSecretProviderConfig;
  readonly configDigest: string;
  readonly ownDirectory: string | undefined;
  readonly folder: DataFolder;
}

const findSession = Effect.fnUntraced(function* ({ configDigest, folder }: Vault) {
  const { session } = folder;
  if (session?.configDigest !== configDigest) return undefined;
  const now = yield* Clock.currentTimeMillis;
  if (session.approved && now - session.usedAt > Duration.toMillis(APPROVAL_IDLE_LIMIT)) {
    delete folder.session;
    return undefined;
  }
  session.usedAt = now;
  return session;
});
const holdSession = Effect.fnUntraced(function* (
  { configDigest, folder }: Vault,
  key?: Redacted.Redacted<string>,
  approved = false,
) {
  const usedAt = yield* Clock.currentTimeMillis;
  folder.session = { configDigest, key, approved, usedAt };
});

const runBitwarden = Effect.fn("BitwardenDriver.runBitwarden")(function* (
  vault: Vault,
  args: ReadonlyArray<string>,
  options: {
    readonly env?: Readonly<Record<string, Redacted.Redacted<string>>>;
    readonly emptyLine?: boolean;
  } = {},
) {
  const spawnCommand = yield* resolveSpawnCommand(BITWARDEN_BINARY, args);
  const key = (yield* findSession(vault))?.key;
  return yield* spawnAndCollect(
    BITWARDEN_BINARY,
    ChildProcess.make(spawnCommand.command, spawnCommand.args, {
      shell: spawnCommand.shell,
      stdin: options.emptyLine === true ? Stream.make(new TextEncoder().encode("\n")) : "ignore",
      extendEnv: true,
      env: {
        BITWARDENCLI_DEBUG: undefined,
        BW_CLEANEXIT: undefined,
        BW_NOINTERACTION: undefined,
        BW_PRETTY: undefined,
        BW_QUIET: undefined,
        BW_RAW: undefined,
        BW_RESPONSE: undefined,
        ...(vault.ownDirectory === undefined
          ? {}
          : { BITWARDENCLI_APPDATA_DIR: vault.ownDirectory, BW_SESSION: undefined }),
        ...(key === undefined ? {} : { BW_SESSION: key }),
        ...options.env,
      },
    }),
    { maxStdoutBytes: 64 * 1024 * 1024 },
  ).pipe(
    Effect.mapError(
      (cause) =>
        new BitwardenError({
          problem: isCommandMissingCause(cause) ? "not_installed" : "failed",
          cause,
        }),
    ),
  );
});

const decodeStatus = Schema.decodeOption(
  Schema.fromJsonString(
    Schema.Struct({ status: Schema.Literals(["unauthenticated", "locked", "unlocked"]) }),
  ),
);

const readStatus = Effect.fn("BitwardenDriver.readStatus")(function* (vault: Vault) {
  const { stdout } = yield* runBitwarden(vault, ["status"]);
  const { status } = yield* Effect.fromOption(
    decodeStatus(stdout),
    () => new BitwardenError({ problem: "failed" }),
  );
  return status;
});

const onFiles = <A, E, R>(use: (fileSystem: FileSystem.FileSystem) => Effect.Effect<A, E, R>) =>
  Effect.flatMap(FileSystem.FileSystem, use).pipe(
    Effect.mapError((cause) => new BitwardenError({ problem: "failed", cause })),
  );

const startOver = Effect.fn("BitwardenDriver.startOver")(function* (directory: string) {
  const folder = dataFolderAt(directory);
  delete folder.session;
  delete folder.sync;
  yield* onFiles((fileSystem) => fileSystem.remove(directory, { recursive: true, force: true }));
});

const signInFile = (directory: string) => `${directory}/signed-in-with`;
const signInDigest = ({ serverUrl, clientId, clientSecret }: BitwardenSecretProviderConfig) =>
  digestOf([serverUrl, clientId, clientSecret]);

const signIn = Effect.fn("BitwardenDriver.signIn")(function* (vault: Vault, directory: string) {
  const { serverUrl, clientId, clientSecret } = vault.config;
  yield* startOver(directory);
  if (clientId === "" || clientSecret === "") {
    return yield* new BitwardenError({ problem: "key_incomplete" });
  }
  const server = yield* runBitwarden(vault, ["config", "server", serverUrl || US_CLOUD]);
  if (server.code !== 0) return yield* new BitwardenError({ problem: "failed" });
  const login = yield* runBitwarden(vault, ["login", "--apikey", "--nointeraction"], {
    env: { BW_CLIENTID: Redacted.make(clientId), BW_CLIENTSECRET: Redacted.make(clientSecret) },
  });
  if (login.code !== 0) {
    return yield* new BitwardenError({ problem: problemIn(login.stderr, "sign_in_failed") });
  }
  const digest = yield* signInDigest(vault.config);
  yield* onFiles((fileSystem) =>
    fileSystem.writeFileString(signInFile(directory), digest, { mode: 0o600 }),
  );
});

const isSignedIn = Effect.fn("BitwardenDriver.isSignedIn")(function* (
  { config }: Vault,
  directory: string,
) {
  if (!(yield* onFiles((fileSystem) => fileSystem.exists(`${directory}/data.json`)))) {
    return yield* new BitwardenError({ problem: "shared_folder" });
  }
  const signedInWith = yield* onFiles((fileSystem) =>
    fileSystem.readFileString(signInFile(directory)),
  ).pipe(Effect.option);
  return Option.contains(signedInWith, yield* signInDigest(config));
});

const unlock = Effect.fn("BitwardenDriver.unlock")(function* (vault: Vault, prompt: boolean) {
  const { masterPassword } = vault.config;
  const asksApp = masterPassword === "";
  if (asksApp && !prompt) return yield* new BitwardenError({ problem: "locked" });
  const { code, stdout } = yield* asksApp
    ? runBitwarden(vault, ["unlock", "--raw"], { emptyLine: true })
    : runBitwarden(vault, ["unlock", "--raw", "--nointeraction", "--passwordenv", "BW_PASSWORD"], {
        env: { BW_PASSWORD: Redacted.make(masterPassword) },
      });
  const key = stdout.trim();
  if (code !== 0 || key === "") {
    return yield* new BitwardenError({ problem: asksApp ? "locked" : "password_refused" });
  }
  yield* holdSession(vault, Redacted.make(key), asksApp);
});

const openVault = Effect.fn("BitwardenDriver.openVault")(function* (vault: Vault, prompt: boolean) {
  const { ownDirectory } = vault;
  const status = yield* readStatus(vault);
  if (ownDirectory === undefined) {
    if (status === "unauthenticated") return yield* new BitwardenError({ problem: "signed_out" });
    if (status === "locked") return yield* unlock(vault, prompt);
    if ((yield* findSession(vault)) === undefined) yield* holdSession(vault);
    return;
  }
  if ((yield* isSignedIn(vault, ownDirectory)) && status !== "unauthenticated") {
    if (status === "unlocked") return;
    const opened = yield* unlock(vault, prompt).pipe(
      Effect.as(true),
      Effect.catchIf(
        ({ problem }) => problem === "password_refused",
        () => Effect.succeed(false),
      ),
    );
    if (opened) return;
  }
  yield* signIn(vault, ownDirectory);
  yield* unlock(vault, prompt);
});

const findRecentSync = Effect.fnUntraced(function* ({ folder }: Vault) {
  const now = yield* Clock.currentTimeMillis;
  return folder.sync !== undefined && now < folder.sync.validUntil ? folder.sync : undefined;
});

const syncVault = Effect.fn("BitwardenDriver.syncVault")(function* (vault: Vault) {
  const recent = yield* findRecentSync(vault);
  if (recent !== undefined) return recent.problem;
  const problem = yield* runBitwarden(vault, ["sync", "--nointeraction"]).pipe(
    Effect.map(({ code, stderr }) => (code === 0 ? undefined : problemIn(stderr, "failed"))),
    Effect.timeoutOrElse({
      duration: SYNC_TIMEOUT,
      orElse: () => Effect.succeed("timed_out" as const),
    }),
  );
  const again = problem === undefined ? SYNC_AGAIN_AFTER : FAILED_SYNC_AGAIN_AFTER;
  vault.folder.sync = {
    problem,
    validUntil: (yield* Clock.currentTimeMillis) + Duration.toMillis(again),
  };
  return problem;
});

const checkVault = Effect.fn("BitwardenDriver.checkVault")(function* (
  vault: Vault,
  prompt: boolean,
) {
  if (prompt) delete vault.folder.sync;
  const justUsed =
    (yield* findSession(vault)) !== undefined && (yield* findRecentSync(vault)) !== undefined;
  if (!justUsed) yield* openVault(vault, prompt);
  let problem = yield* syncVault(vault);
  if (problem === "failed") {
    yield* openVault(vault, prompt);
    problem = yield* syncVault(vault);
  }
  if (problem === undefined) return;
  return yield* new BitwardenError({ problem, readsLastSync: problem !== "key_refused" });
});

const decodeItems = Schema.decodeOption(Schema.fromJsonString(Schema.Array(Schema.Unknown)));

const listItems = Effect.fn("BitwardenDriver.listItems")(function* (vault: Vault) {
  const { code, stdout } = yield* runBitwarden(vault, ["list", "items", "--nointeraction"]);
  return code === 0 ? decodeItems(stdout) : Option.none();
});

const syncAndListItems = Effect.fn("BitwardenDriver.syncAndListItems")(function* (vault: Vault) {
  const problem = yield* syncVault(vault);
  if (problem === "key_refused") return yield* new BitwardenError({ problem });
  return { problem, items: yield* listItems(vault) };
});

const readItems = Effect.fn("BitwardenDriver.readItems")(function* (vault: Vault) {
  if ((yield* findSession(vault)) === undefined) yield* openVault(vault, true);
  let answer = yield* syncAndListItems(vault);
  if (Option.isNone(answer.items)) {
    yield* openVault(vault, true);
    answer = yield* syncAndListItems(vault);
  }
  const { problem, items } = answer;
  if (Option.isNone(items)) return yield* new BitwardenError({ problem: "failed" });
  if (problem !== undefined) {
    yield* Effect.logWarning("Could not sync Bitwarden, so secrets come from its last sync", {
      problem,
    });
  }
  return items.value;
});

const Text = Schema.optional(Schema.NullOr(Schema.String));
const Details = Schema.optional(Schema.NullOr(Schema.Record(Schema.String, Schema.Unknown)));
const VaultItem = Schema.Struct({
  id: Schema.String.check(Schema.isPattern(BITWARDEN_ID)),
  notes: Text,
  login: Details,
  card: Details,
  identity: Details,
  sshKey: Details,
  fields: Schema.optional(Schema.NullOr(Schema.Array(Schema.Struct({ name: Text, value: Text })))),
});
const decodeItem = Schema.decodeUnknownOption(VaultItem);

const single = <A>(matches: ReadonlyArray<A>) => (matches.length === 1 ? matches[0] : undefined);
const nonBlank = (value: unknown) =>
  typeof value === "string" && value.trim() !== "" ? value : undefined;

const findItem = (items: ReadonlyArray<unknown>, wanted: string) => {
  const [key, value] = BITWARDEN_ID.test(wanted)
    ? (["id", wanted.toLowerCase()] as const)
    : (["name", wanted] as const);
  const match = single(
    items.filter((item) => Predicate.hasProperty(item, key) && item[key] === value),
  );
  return Option.getOrUndefined(decodeItem(match));
};

function valueOf(item: typeof VaultItem.Type, field: string) {
  const custom = (name: string) =>
    nonBlank(single((item.fields ?? []).filter((entry) => entry.name === name))?.value);
  if (field.startsWith("fields/")) return custom(field.slice("fields/".length));
  const uris = item.login?.uris;
  const [uri] = Array.isArray(uris) ? (uris as ReadonlyArray<unknown>) : [];
  const standard: Readonly<Record<string, unknown>> = {
    ...item.login,
    ...item.card,
    ...item.identity,
    ...item.sshKey,
    notes: item.notes,
    uri: Predicate.hasProperty(uri, "uri") ? uri.uri : undefined,
  };
  return (Object.hasOwn(standard, field) ? nonBlank(standard[field]) : undefined) ?? custom(field);
}

const readVault = Effect.fn("BitwardenDriver.readVault")(function* (
  vault: Vault,
  references: ReadonlyArray<string>,
  values: Array<string | undefined>,
) {
  const items = yield* readItems(vault);
  const codes: Array<readonly [index: number, itemId: string]> = [];
  for (const [index, reference] of references.entries()) {
    const wanted = parseBitwardenReference(reference);
    const item = wanted && findItem(items, wanted.item);
    if (wanted === undefined || item === undefined) continue;
    if (wanted.field === CODE_FIELD && nonBlank(item.login?.totp) !== undefined) {
      codes.push([index, item.id]);
    } else {
      values[index] = valueOf(item, wanted.field);
    }
  }
  for (const [index, itemId] of codes) {
    const { code, stdout } = yield* runBitwarden(vault, [
      "get",
      CODE_FIELD,
      itemId,
      "--nointeraction",
    ]);
    if (code === 0) values[index] = nonBlank(stdout.trim());
  }
});

const withVault = Effect.fn("BitwardenDriver.withVault")(function* <A, R>(
  config: BitwardenSecretProviderConfig,
  directory: string | undefined,
  use: (vault: Vault) => Effect.Effect<A, BitwardenError, R>,
) {
  const signsIn = config.serverUrl !== "" || config.clientId !== "" || config.clientSecret !== "";
  if (signsIn && directory === undefined) return yield* new BitwardenError({ problem: "failed" });
  const ownDirectory = signsIn ? directory : undefined;
  const folder = dataFolderAt(ownDirectory);
  const configDigest = yield* digestOf(config);
  return yield* Effect.gen(function* () {
    if (!signsIn && directory !== undefined) {
      yield* startOver(directory).pipe(dataFolderAt(directory).lock.withPermits(1));
    }
    return yield* use({ config, configDigest, ownDirectory, folder });
  }).pipe(
    Effect.timeoutOrElse({
      duration: READ_TIMEOUT,
      orElse: () => Effect.fail(new BitwardenError({ problem: "timed_out" })),
    }),
    folder.lock.withPermits(1),
  );
});

export const driver = defineSecretProviderDriver({
  kind: definition.kind,
  definition,
  read: Effect.fn("BitwardenDriver.read")(function* (config, references, directory) {
    const values: Array<string | undefined> = references.map(() => undefined);
    yield* withVault(config, directory, (vault) => readVault(vault, references, values)).pipe(
      Effect.catch(({ problem }) =>
        Effect.logWarning("Could not read secrets from Bitwarden", {
          problem,
          references: references.length,
        }),
      ),
    );
    return values;
  }),
  check: (config, { directory, prompt, unreadable }) =>
    withVault(config, directory, (vault) => checkVault(vault, prompt)).pipe(
      Effect.as(unreadable?.endsWith(`/${CODE_FIELD}`) === true ? PROBLEMS.no_code : undefined),
      Effect.catch((error) => Effect.succeed(error.message)),
    ),
});
