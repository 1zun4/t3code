import { expect } from "e2e";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { T3_HOME } from "../e2e.config.ts";
import { SECOND_HOME, startSecondServer } from "./second-server.ts";
import { makeState, rpcClient, runPromise, test, WEB } from "./t3.ts";

const decodePairing = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ credential: Schema.String })),
);

test(
  "A running thread moves to a machine without its project",
  WEB,
  async ({ t3, app, screen }) => {
    const project = await t3.project("Field notes");
    const origin = app.baseUrl ?? "";
    const server = startSecondServer(origin);
    try {
      const { host } = await server.ready;
      await runPromise(
        Effect.gen(function* () {
          const here = yield* rpcClient(T3_HOME, origin);
          const there = yield* rpcClient(SECOND_HOME, host);
          yield* there["server.updateSettings"]({
            patch: { addProjectBaseDirectory: `${SECOND_HOME}/projects` },
          });
          const pairing = yield* makeState(SECOND_HOME).cli([
            "auth",
            "pairing",
            "create",
            "--json",
          ]);
          const { credential } = yield* decodePairing(pairing.stdout);
          yield* here["peerLinks.link"]({
            url: host,
            pairingCode: credential,
            access: "full-access",
          });
        }).pipe(Effect.scoped),
      );

      const title = "Which notes to keep";
      await t3.open(await t3.thread({ project, title, messages: ["Start"], model: "question" }));
      const actions = screen.getByRole("button", `Thread actions for ${title}`);
      await actions.waitFor({ timeout: 120_000 });
      await actions.tap();
      await screen.getByRole("menuitem", "Continue on another machine…").tap();
      await screen.getByRole("button", /^Move to /).waitFor();
      await app.screenshot("move-without-a-project");
      await expect(screen.getByRole("combobox", "Choose a project")).not.toBeVisible();
      await screen.getByRole("button", /^Move to /).tap();
      await screen.getByText("Thread moved", { exact: true }).waitFor({ timeout: 60_000 });
      await runPromise(
        Effect.gen(function* () {
          const there = yield* rpcClient(SECOND_HOME, host);
          const item = yield* there["orchestration.subscribeShell"]({}).pipe(Stream.runHead);
          if (item._tag !== "Some" || item.value.kind !== "snapshot") throw Error("No snapshot");
          const { projects, threads } = item.value.snapshot;
          const moved = threads.find((thread) => thread.title === title);
          expect(projects.find(({ id }) => id === moved?.projectId)?.workspaceRoot).toBe(
            `${SECOND_HOME}/projects/Field notes`,
          );
        }).pipe(Effect.scoped),
      );
    } finally {
      await server.stop();
    }
  },
);
