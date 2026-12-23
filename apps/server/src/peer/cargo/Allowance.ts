import * as Context from "effect/Context";
import * as Effect from "effect/Effect";

export const Allowance = Context.Reference<{
  readonly maxBytes?: number;
  readonly timeoutMs?: number;
  readonly bundleArgs?: ReadonlyArray<string>;
  readonly known?: ReadonlyArray<string>;
  readonly sentAs?: string;
  readonly envOf?: (cwd: string) => NodeJS.ProcessEnv | undefined;
  readonly exclude: (topLevel: string) => Effect.Effect<ReadonlyArray<string>>;
}>("t3/peer/cargo/Allowance", { defaultValue: () => ({ exclude: () => Effect.succeed([]) }) });
