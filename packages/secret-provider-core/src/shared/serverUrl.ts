import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

const HTTPS_ADDRESS = /^https:\/\/[A-Za-z0-9.:[\]-]+(?:\/[A-Za-z0-9._~/-]*)?$/;

const withoutTrailingSlashes = (url: string) => url.replace(/\/+$/, "");

export const OptionalServerUrl = TrimmedString.pipe(
  Schema.decodeTo(
    Schema.String.check(
      Schema.isMaxLength(253),
      Schema.makeFilter((url: string) =>
        url === "" || HTTPS_ADDRESS.test(url)
          ? true
          : "Enter an address that starts with https://, or leave it empty.",
      ),
    ),
    SchemaTransformation.transform({
      decode: withoutTrailingSlashes,
      encode: withoutTrailingSlashes,
    }),
  ),
  Schema.withDecodingDefault(Effect.succeed("")),
);
