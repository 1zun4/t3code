import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

export type Login = Readonly<Record<string, unknown>>;

interface LoginFormat {
  readonly credentialKeyPrefix: string;
  readonly file: string;
  readonly read: (file: Login) => Login | null | undefined;
  readonly write: (file: Login, login: Login | null) => Login | null;
  readonly token: (login: Login) => string;
  readonly renewable: (login: Login) => boolean;
  readonly signedInAt: (login: Login) => number;
  readonly expiresAt: (login: Login) => number;
  readonly lend: (login: Login) => Login;
}

const text = (value: unknown) => (typeof value === "string" ? value : "");
const count = (value: unknown) => (typeof value === "number" ? value : 0);
const record = (value: unknown): Login =>
  typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Login) : {};

const parse = (json: string): Login => {
  try {
    return record(JSON.parse(json));
  } catch {
    return {};
  }
};
const claims = (jwt: unknown): Login =>
  parse(Buffer.from(text(jwt).split(".")[1] ?? "", "base64url").toString());

const claude: LoginFormat = {
  credentialKeyPrefix: "claude:home:",
  file: ".credentials.json",
  read: (file) => {
    const login = record(file.claudeAiOauth);
    return text(login.accessToken) ? login : null;
  },
  write: ({ claudeAiOauth: _, ...others }, login) =>
    login === null ? others : { ...others, claudeAiOauth: login },
  token: (login) => text(login.accessToken),
  renewable: (login) => text(login.refreshToken) !== "",
  signedInAt: (login) => count(login.refreshTokenExpiresAt),
  expiresAt: (login) => count(login.expiresAt),
  lend: ({ refreshToken: _, ...login }) => login,
};

const codex: LoginFormat = {
  credentialKeyPrefix: "codex:",
  file: "auth.json",
  read: (file) => {
    if ((file.auth_mode ?? "chatgpt") !== "chatgpt" || file.OPENAI_API_KEY) return undefined;
    const tokens = record(file.tokens);
    return text(tokens.access_token)
      ? { auth_mode: "chatgpt", OPENAI_API_KEY: null, tokens, last_refresh: file.last_refresh }
      : null;
  },
  write: (_file, login) => login,
  token: (login) => text(record(login.tokens).access_token),
  renewable: (login) => text(record(login.tokens).refresh_token) !== "",
  signedInAt: (login) => count(claims(record(login.tokens).id_token).auth_time) * 1000,
  expiresAt: (login) => count(claims(record(login.tokens).access_token).exp) * 1000,
  lend: (login) => ({ ...login, tokens: { ...record(login.tokens), refresh_token: "" } }),
};

export const loginFormats: Readonly<Record<string, LoginFormat | undefined>> = {
  claudeAgent: claude,
  codex,
};

export type { LoginFormat };

export const nextStep = (
  format: LoginFormat,
  owned: Login | null,
  local: Login | null,
  signedInBefore: boolean,
): "send" | "borrow" | "forget" | "keep" => {
  if (local === null) return owned === null || signedInBefore ? "keep" : "borrow";
  if (
    format.renewable(local) &&
    (owned === null || format.signedInAt(local) > format.signedInAt(owned))
  ) {
    return "send";
  }
  if (owned === null) return "forget";
  return format.renewable(local) || format.token(local) !== format.token(owned) ? "borrow" : "keep";
};

export const makeDropLentCodexLogin = Effect.fn("makeDropLentCodexLogin")(function* (
  credentialKey: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const file = path.join(credentialKey.slice(codex.credentialKeyPrefix.length), codex.file);
  return fs.readFileString(file).pipe(
    Effect.flatMap((contents) => {
      const login = codex.read(parse(contents));
      return login && !codex.renewable(login)
        ? Effect.as(fs.remove(file), true)
        : Effect.succeed(false);
    }),
    Effect.orElseSucceed(() => false),
  );
});
