import * as Context from "effect/Context";

import type * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";

type Imports = ThreadImportService.ThreadImportService["Service"];

export const Landing = Context.Reference<(imports: Imports) => Imports>("t3/peer/cargo/Landing", {
  defaultValue: () => (imports) => imports,
});
