import { PROVIDER_DISPLAY_NAMES } from "@t3tools/contracts/model";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";

import type * as Cargo from "./Cargo.ts";
import { some } from "./leftovers.ts";
import type * as Logbook from "./Logbook.ts";

type Manifest = typeof Cargo.Manifest.Type;

interface Landed {
  readonly manifest: Manifest;
  readonly here: {
    readonly label: string;
    readonly platform: string;
    readonly driver: ProviderDriverKind | undefined;
    readonly model: string;
  };
  readonly cwd: string;
  readonly branch: string | null;
  readonly copies: ReadonlyArray<string>;
  readonly neighbours: Readonly<Record<string, Logbook.Neighbour>>;
  readonly aside: string | null;
  readonly differing: ReadonlyArray<string>;
  readonly lost: ReadonlyArray<string>;
  readonly session: { readonly kept: ReadonlyArray<string> } | null;
  readonly attachments: Readonly<Record<string, string>>;
  readonly attached: ReadonlyArray<{
    readonly name: string;
    readonly path: string;
    readonly text: string;
  }>;
}

const LONGEST_TEXT = 30_000;

const cut = (text: string) =>
  text.length > LONGEST_TEXT ? `${text.slice(0, LONGEST_TEXT)} [cut off]` : text;

const agesOf = (
  { conversation, folder, isBehind }: NonNullable<Manifest["kept"]>,
  label: string,
) => [
  `${label} is away, so this thread goes on from a copy. The conversation is from ${conversation}${isBehind ? ", and more was said after that" : ""}.`,
  folder === null
    ? `Its files did not come along: you see this machine's own.`
    : `Its files are from ${folder}.`,
  `Later changes are still on ${label}. Check what is here before you build on it.`,
];

const agentName = (driver: ProviderDriverKind) => PROVIDER_DISPLAY_NAMES[driver] ?? driver;

const agentChange = ({ agent }: Manifest["from"], { driver, label, model }: Landed["here"]) => {
  if (agent === undefined || driver === undefined) return [];
  if (agent.driver !== driver) {
    return [
      `${label} has no ${agentName(agent.driver)}, so this thread goes on with ${agentName(driver)} (${model}).`,
    ];
  }
  return agent.model === model
    ? []
    : [`${label} does not offer ${agent.model}, so this thread goes on with ${model}.`];
};

const quoted = (text: string) => {
  const line = text
    .replace(/\]\([^)\s]*\)/g, "]")
    .replace(/\s+/g, " ")
    .trim();
  return line === "" ? "" : ` of "${line.length > 60 ? `${line.slice(0, 60)}…` : line}"`;
};

export const noteFor = ({
  manifest,
  here,
  cwd,
  branch,
  copies,
  neighbours,
  aside,
  differing,
  lost,
  session,
  attachments,
  attached,
}: Landed) => {
  const { checkout, from, kept, siblings, stopped, subagents, waiting } = manifest;
  const nameOf = ({ path, title }: Manifest["siblings"][number]) =>
    siblings.some((one) => one.path !== path && one.title === title) ? path : title;
  const works = siblings.flatMap((sibling) => {
    const one = neighbours[sibling.path];
    if (one?.path == null) return [];
    const where = one.branch === null ? "" : ` on ${one.branch}`;
    const belongs =
      one.branch === null && sibling.branch !== null
        ? ` Its commits belong on ${sibling.branch}.`
        : "";
    const lfs = sibling.lfs
      ? " Its Git LFS files are still pointers: tell the user, and download them only from an endpoint this machine already trusts."
      : "";
    const older =
      one.copies.length === 0 ? "" : ` An older copy with other changes is in ${some(one.copies)}.`;
    return [`The work from ${nameOf(sibling)} is in ${one.path}${where}.${belongs}${older}${lfs}`];
  });
  const stayed = [
    ...manifest.stayed,
    ...siblings.flatMap((sibling) => {
      const one = neighbours[sibling.path];
      return one?.path == null ? [`${nameOf(sibling)} (${one?.reason ?? "not applied"})`] : [];
    }),
    ...lost,
  ];
  const more = stayed.length > 40 ? `; and ${stayed.length - 40} more` : "";
  const said = (kind: Manifest["waiting"][number]["kind"], heading: string) => {
    const texts = waiting
      .filter((message) => message.kind === kind)
      .map(({ text, files }) =>
        [
          cut(text),
          ...files.map(({ name, stored }) =>
            attachments[stored] === undefined
              ? `(Attached there, but it did not come along: ${name})`
              : `(Attached: ${attachments[stored]})`,
          ),
        ].join("\n"),
      );
    return texts.length === 0 ? [] : [`${heading}\n\n${texts.join("\n\n")}`];
  };
  const isElsewhere = checkout.branch !== null && branch === null;
  return [
    `This thread moved from ${from.label} (${from.platform}) to ${here.label} (${here.platform}).`,
    ...(kept === undefined ? [] : [...agesOf(kept, from.label), ...kept.family]),
    cwd === from.cwd
      ? `Its folder is still ${cwd}.`
      : `Its folder was ${from.cwd} and is now ${cwd}. Earlier messages name the old paths.`,
    ...agentChange(from, here),
    ...(isElsewhere
      ? [
          `The checkout sits on commit ${checkout.tip.slice(0, 12)} without a branch, because ${checkout.branch} is checked out elsewhere here or has other commits. Your commits belong on ${checkout.branch}.`,
        ]
      : []),
    ...(copies.length === 0
      ? []
      : [
          `An older copy of this folder with other changes is in ${some(copies)}, so you got a checkout of your own.`,
        ]),
    ...works,
    ...(aside === null
      ? []
      : [`Files that exist here with other contents were put in ${aside} instead.`]),
    ...(differing.length === 0
      ? []
      : [`Kept as they are here, although ${from.label} has other contents: ${some(differing)}.`]),
    ...(stayed.length === 0
      ? []
      : [`Stayed on ${from.label}: ${stayed.slice(0, 40).join("; ")}${more}.`]),
    stopped.length === 0
      ? "Processes that were running there did not move."
      : `Processes that were running there did not move. The move stopped: ${some(stopped)}.`,
    ...(manifest.session !== null && session === null
      ? ["Its session could not be continued here. The messages above are all you have of it."]
      : []),
    ...(session === null || session.kept.length === 0
      ? []
      : [`The session file that was here had other messages. It is now ${some(session.kept)}.`]),
    ...(attached.length === 0
      ? []
      : [
          `Files of earlier messages: ${some(attached.map(({ name, path, text }) => `${path} (${name}${quoted(text)})`))}.`,
        ]),
    ...(session === null || subagents.length === 0
      ? []
      : [
          `Its subagents did not move. Their reports are in the messages of this thread. Not finished or with work of their own: ${some(subagents)}.`,
        ]),
    ...(kept === undefined || session === null || kept.newer.length === 0
      ? []
      : [
          `Said since your session was saved (${kept.session}):\n\n${kept.newer
            .map(({ role, text }) => `${role === "user" ? "User" : "You"}: ${cut(text)}`)
            .join("\n\n")}`,
        ]),
    ...said("unread", "The user sent this just before the move, and it was not answered:"),
    ...said("queued", "The user had already queued this:"),
    ...said("notice", "These notices were waiting for you:"),
  ].join("\n");
};
