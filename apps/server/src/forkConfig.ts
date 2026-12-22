import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "./config.ts";

const ForkConfig = Schema.Struct({
  deviceHubs: Schema.Array(
    Schema.Struct({
      label: Schema.NonEmptyString,
      url: Schema.URLFromString,
      token: Schema.NonEmptyString,
    }),
  ).pipe(Schema.withDecodingDefault(Effect.succeed([]))),
});

const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(ForkConfig));

export const read = Effect.fn("ForkConfig.read")(function* () {
  const { baseDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const file = path.join(baseDir, "fork.json");
  const contents = yield* fileSystem.readFileString(file).pipe(Effect.orElseSucceed(() => "{}"));
  return yield* decode(contents).pipe(
    Effect.catch(() =>
      Effect.logWarning("Ignored an invalid fork.json", { file }).pipe(
        Effect.andThen(decode("{}")),
        Effect.orDie,
      ),
    ),
  );
});
