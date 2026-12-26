import {
  isCommandMissingCause,
  spawnAndCollect,
} from "@t3tools/provider-core/server/snapshotProbe";
import { defineSecretProviderDriver } from "@t3tools/secret-provider-core/server/driver";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";

import {
  type BitwardenSecretsManagerConfig,
  definition,
  isSecretsManagerId,
  parseSecretsManagerReference,
} from "../shared/definition.ts";

const SECRETS_MANAGER_BINARY = "bws";
const READ_TIMEOUT = Duration.seconds(45);
const US_CLOUD = "https://vault.bitwarden.com";

const PROBLEMS = {
  not_installed: "Install the Bitwarden Secrets Manager CLI (bws) on the T3 Code server.",
  no_token:
    "Add an access token in Settings > Secrets, or set BWS_ACCESS_TOKEN in the environment of the T3 Code server.",
  refused:
    "Bitwarden refused the access token. It may be incomplete, revoked, expired or from another server URL.",
  rate_limited: "Bitwarden is limiting requests from the T3 Code server. Try again in a minute.",
  unreachable:
    "Could not reach Bitwarden. Check the server URL, its certificate and the connection of the T3 Code server.",
  not_found: "Bitwarden found nothing at this address. Check the server URL.",
  timed_out: "Bitwarden did not answer in time. Check the connection of the T3 Code server.",
  failed:
    "The Bitwarden Secrets Manager CLI (bws) failed. Run bws project list on the T3 Code server to see why.",
} as const;
type Problem = keyof typeof PROBLEMS;

class SecretsManagerError extends Schema.TaggedError<SecretsManagerError>()("SecretsManagerError", {
  problem: Schema.Literals(Object.keys(PROBLEMS) as Array<Problem>),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return PROBLEMS[this.problem];
  }
}

const PROBLEM_TEXTS: ReadonlyArray<readonly [RegExp, Problem]> = [
  [/Missing access token/, "no_token"],
  [
    /invalid_client|decryption key|decryption operation|number of parts|wrong version|invalid identifier|base64/,
    "refused",
  ],
  [/\[429 /, "rate_limited"],
  [/Resource not found/, "not_found"],
  [/error sending request|\[404 |\[5\d\d /, "unreachable"],
];

const Projects = Schema.fromJsonString(
  Schema.Array(Schema.Struct({ id: Schema.String, name: Schema.String })),
);
const Secret = Schema.Struct({
  id: Schema.String,
  key: Schema.String,
  value: Schema.String,
  projectId: Schema.NullOr(Schema.String),
});
const OneSecret = Schema.fromJsonString(Secret);
const Secrets = Schema.fromJsonString(Schema.Array(Secret));

const runSecretsManager = Effect.fn("SecretsManagerDriver.runSecretsManager")(function* <A>(
  { accessToken, serverUrl }: BitwardenSecretsManagerConfig,
  args: ReadonlyArray<string>,
  output: Schema.Codec<A, string>,
) {
  const spawnCommand = yield* resolveSpawnCommand(SECRETS_MANAGER_BINARY, [
    ...args,
    "--output=json",
    "--color=no",
  ]);
  const result = yield* spawnAndCollect(
    SECRETS_MANAGER_BINARY,
    ChildProcess.make(spawnCommand.command, spawnCommand.args, {
      shell: spawnCommand.shell,
      stdin: "ignore",
      extendEnv: true,
      env: {
        ...(accessToken === "" ? {} : { BWS_ACCESS_TOKEN: Redacted.make(accessToken) }),
        ...(accessToken === "" && serverUrl === ""
          ? {}
          : { BWS_SERVER_URL: serverUrl || US_CLOUD }),
      },
    }),
    { maxStdoutBytes: 64 * 1024 * 1024 },
  ).pipe(
    Effect.mapError(
      (cause) =>
        new SecretsManagerError({
          problem: isCommandMissingCause(cause) ? "not_installed" : "failed",
          cause,
        }),
    ),
  );
  const decoded = result.code === 0 ? Schema.decodeOption(output)(result.stdout) : Option.none<A>();
  if (Option.isSome(decoded)) return decoded.value;
  return yield* new SecretsManagerError({
    problem: PROBLEM_TEXTS.find(([text]) => text.test(result.stderr))?.[1] ?? "failed",
  });
});

const listProjects = (config: BitwardenSecretsManagerConfig) =>
  runSecretsManager(config, ["project", "list"], Projects);

const single = <A>(matches: ReadonlyArray<A>) => (matches.length === 1 ? matches[0] : undefined);

const readSecrets = Effect.fn("SecretsManagerDriver.readSecrets")(function* (
  config: BitwardenSecretsManagerConfig,
  references: ReadonlyArray<string>,
) {
  const wanted = references.flatMap((reference) => parseSecretsManagerReference(reference) ?? []);
  const lone = single(wanted);
  if (lone !== undefined && lone.project === undefined) {
    const secret = yield* runSecretsManager(config, ["secret", "get", lone.secret], OneSecret).pipe(
      Effect.catchIf(
        ({ problem }) => problem === "not_found",
        () => Effect.undefined,
      ),
    );
    return [secret?.value];
  }
  const projects = wanted.some(
    ({ project }) => project !== undefined && !isSecretsManagerId(project),
  )
    ? yield* listProjects(config)
    : [];
  const owners = wanted.map(({ project }) =>
    project === undefined || isSecretsManagerId(project)
      ? project?.toLowerCase()
      : single(projects.filter(({ name }) => name === project))?.id,
  );
  const [owner] = owners;
  const sharedOwner = owners.every((id) => id === owner) ? owner : undefined;
  const secrets = yield* runSecretsManager(
    config,
    ["secret", "list", ...(sharedOwner === undefined ? [] : [sharedOwner])],
    Secrets,
  );
  return wanted.map(({ project, secret }, index) => {
    if (project === undefined) return secrets.find(({ id }) => id === secret.toLowerCase())?.value;
    if (owners[index] === undefined) return undefined;
    return single(
      secrets.filter(({ key, projectId }) => key === secret && projectId === owners[index]),
    )?.value;
  });
});

const withinReadTimeout = Effect.timeoutOrElse({
  duration: READ_TIMEOUT,
  orElse: () => Effect.fail(new SecretsManagerError({ problem: "timed_out" })),
});

export const driver = defineSecretProviderDriver({
  kind: definition.kind,
  definition,
  read: (config, references) =>
    readSecrets(config, references).pipe(
      withinReadTimeout,
      Effect.catch(({ problem }) =>
        Effect.logWarning("Could not read secrets from Bitwarden Secrets Manager", {
          problem,
          references: references.length,
        }).pipe(Effect.as(references.map(() => undefined))),
      ),
    ),
  check: (config) =>
    listProjects(config).pipe(
      withinReadTimeout,
      Effect.as(undefined),
      Effect.catch((error) => Effect.succeed(error.message)),
    ),
});
