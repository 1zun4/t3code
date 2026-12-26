import { LegendList, type LegendListRef } from "@legendapp/list/react";
import { useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { formatRelativeTimeLabel } from "@t3tools/client-runtime/relative-time";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { KeptMachine, KeptThread } from "@t3tools/contracts/keptThread";
import * as DateTime from "effect/DateTime";
import { foldSearchQuery, scoreThreadSearch } from "@t3tools/shared/paletteSearch";
import { part, plural, useGT, useMessages } from "gt-react";
import { EllipsisIcon, SearchIcon, XIcon } from "lucide-react";
import { type RefObject, useRef, useState } from "react";

import { requestConfirmDialog } from "~/confirmDialog";
import { useClientSettings } from "~/hooks/useSettings";
import { useNowMinute } from "~/hooks/useNowMinute";
import { useOpenKeptThread } from "~/hooks/useOpenKeptThread";
import { useHasSoftwareKeyboard } from "~/hooks/useSoftwareKeyboardOpen";
import {
  type EnvironmentPresentation,
  useEnvironmentMachines,
  useEnvironments,
} from "~/state/environments";
import { keepsThreads, keptThreadEnvironment } from "~/state/keptThreads";
import { useEnvironmentQuery } from "~/state/query";
import { useAtomCommand } from "~/state/use-atom-command";
import { textDirection } from "~/textDirection";
import { formatDayAwareTimestamp } from "~/timestampFormat";
import { EnvironmentMachineIcon } from "../EnvironmentMachineIcon";
import { PageEmptyState } from "../PageEmptyState";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { InputGroup, InputGroupAddon, InputGroupInput } from "../ui/input-group";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { Spinner } from "../ui/spinner";
import { ITEM_ROW_CLASSNAME, ITEM_ROW_INNER_CLASSNAME } from "./itemRows";
import { SettingsSection } from "./settingsLayout";

export function KeptThreadsSettings() {
  return useEnvironments()
    .environments.filter(keepsThreads)
    .map((environment) => <KeptMachines key={environment.environmentId} keeper={environment} />);
}

function KeptMachines({ keeper }: { readonly keeper: EnvironmentPresentation }) {
  const gt = useGT();
  const overview = useEnvironmentQuery(
    keptThreadEnvironment.overview({ environmentId: keeper.environmentId, input: {} }),
  );
  const machines = overview.data?.machines ?? [];
  if (machines.length === 0) return null;
  return (
    <SettingsSection title={gt`Threads kept on ${{ machine: keeper.label }}`}>
      {machines.map((machine) => (
        <KeptMachineRow key={machine.environmentId} keeper={keeper} machine={machine} />
      ))}
    </SettingsSection>
  );
}

function KeptMachineRow({
  keeper,
  machine,
}: {
  readonly keeper: EnvironmentPresentation;
  readonly machine: KeptMachine;
}) {
  const gt = useGT();
  const m = useMessages();
  const nowMinute = useNowMinute();
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const kinds = useEnvironmentMachines();
  const [listing, setListing] = useState(false);
  const searchRef = useRef<HTMLInputElement>(null);
  const hasSoftwareKeyboard = useHasSoftwareKeyboard();
  const { opening, openThread } = useOpenKeptThread(machine.environmentId, keeper);
  const remove = useAtomCommand(keptThreadEnvironment.remove, { reportFailure: false });
  const mayDelete = useAtomValue(keptThreadEnvironment.remove.permissionAtom(keeper.environmentId));
  const [failure, setFailure] = useState<string | null>(null);
  const problem = failure ?? machine.problem;
  const deleteCopies = async () => {
    const confirmed = await requestConfirmDialog(
      gt`Delete the copies of all threads on ${{ machine: machine.label }}? If ${{ machine: machine.label }} is lost, they are gone for good.`,
      { variant: "destructive" },
    );
    if (confirmed !== true) return;
    const { environmentId } = machine;
    const result = await remove({ environmentId: keeper.environmentId, input: { environmentId } });
    const hasFailed = result._tag === "Failure" && !isAtomCommandInterrupted(result);
    setFailure(hasFailed ? thrownErrorMessage(squashAtomCommandFailure(result), m) : null);
  };
  const lastContact = formatDayAwareTimestamp(
    DateTime.formatIso(machine.lastContactAt),
    timestampFormat,
    Date.parse(nowMinute),
    undefined,
    m,
  );
  return (
    <div className={ITEM_ROW_CLASSNAME}>
      <div className={ITEM_ROW_INNER_CLASSNAME}>
        <div className="flex min-w-0 flex-1 items-center gap-3">
          <EnvironmentMachineIcon
            aria-hidden
            kind={kinds.get(machine.environmentId) ?? "server"}
            className="size-4 shrink-0 text-muted-foreground"
          />
          <div className="min-w-0">
            <h3
              className="truncate text-sm font-medium text-foreground"
              dir={textDirection(machine.label)}
            >
              {machine.label}
            </h3>
            <p className="text-xs text-muted-foreground">
              {machine.away
                ? gt`Away since ${{ time: lastContact }}`
                : `${gt`Connected`} · ${gt`${plural(
                    { count: machine.threadCount },
                    {
                      one: part`${{ count: machine.threadCount }} thread`,
                      other: part`${{ count: machine.threadCount }} threads`,
                    },
                  )}`}`}
            </p>
            {problem === null ? null : <p className="text-xs text-destructive">{problem}</p>}
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-1">
          {machine.away && machine.threadCount > 0 ? (
            <Button size="xs" variant="outline" onClick={() => setListing(true)}>
              {opening === null ? null : <Spinner />}
              {opening === null
                ? gt`Open its threads (${{ count: machine.threadCount }})`
                : gt`Opening…`}
            </Button>
          ) : null}
          {machine.canDelete === true && mayDelete ? (
            <Menu>
              <MenuTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost-muted"
                    size="icon-xs"
                    aria-label={gt`More actions for ${{ label: machine.label }}`}
                  />
                }
              >
                <EllipsisIcon className="size-3.5" />
              </MenuTrigger>
              <MenuPopup align="end">
                <MenuItem variant="destructive" onClick={() => void deleteCopies()}>
                  {gt`Delete its copies`}
                </MenuItem>
              </MenuPopup>
            </Menu>
          ) : null}
        </div>
      </div>
      <Dialog open={listing} onOpenChange={setListing}>
        <DialogPopup
          className="max-w-lg"
          initialFocus={() =>
            hasSoftwareKeyboard
              ? (searchRef.current?.closest<HTMLElement>("[role=dialog]") ?? true)
              : (searchRef.current ?? true)
          }
        >
          <DialogHeader>
            <DialogTitle>{gt`Threads of ${{ machine: machine.label }}`}</DialogTitle>
            <DialogDescription>
              {gt`Opens the copy on ${{ machine: keeper.label }}. It goes on there when you write in it.`}
            </DialogDescription>
          </DialogHeader>
          <DialogPanel>
            <KeptThreads
              searchRef={searchRef}
              keeperId={keeper.environmentId}
              machineId={machine.environmentId}
              opening={opening}
              onOpen={(thread) => void openThread(thread)}
            />
          </DialogPanel>
        </DialogPopup>
      </Dialog>
    </div>
  );
}

function KeptThreads({
  keeperId,
  machineId,
  searchRef,
  opening,
  onOpen,
}: {
  readonly searchRef: RefObject<HTMLInputElement | null>;
  readonly keeperId: EnvironmentId;
  readonly machineId: EnvironmentId;
  readonly opening: ThreadId | null;
  readonly onOpen: (thread: KeptThread) => void;
}) {
  const gt = useGT();
  const [query, setQuery] = useState("");
  const listRef = useRef<LegendListRef>(null);
  const list = useEnvironmentQuery(
    keptThreadEnvironment.list({
      environmentId: keeperId,
      input: { environmentId: machineId },
    }),
  );
  const kept = (list.data?.threads ?? [])
    .toSorted((left, right) => DateTime.Order(right.lastActivityAt, left.lastActivityAt))
    .map((thread) => ({
      thread,
      subject: { title: thread.title, projectTitle: thread.projectTitle, activityAt: null },
    }));
  const foldedQuery = foldSearchQuery(query);
  const matches = (typos: boolean) =>
    kept.filter(
      ({ subject }) => scoreThreadSearch(foldedQuery, subject, 0, { typos, picks: false }) !== null,
    );
  const exact = foldedQuery === "" ? kept : matches(false);
  const shown = exact.length > 0 ? exact : matches(true);
  const search = (next: string) => {
    setQuery(next);
    void listRef.current?.scrollToOffset({ offset: 0, animated: false });
  };
  const clear = () => {
    search("");
    searchRef.current?.focus();
  };
  return (
    <>
      <InputGroup
        onKeyDown={(event) => {
          if (event.key !== "Escape" || event.defaultPrevented || query === "") return;
          event.stopPropagation();
          if (event.nativeEvent.isComposing) return;
          event.preventDefault();
          clear();
        }}
      >
        <InputGroupAddon>
          <SearchIcon aria-hidden />
        </InputGroupAddon>
        <InputGroupInput
          ref={searchRef}
          type="text"
          role="searchbox"
          enterKeyHint="search"
          spellCheck={false}
          autoComplete="off"
          aria-label={gt`Search threads`}
          placeholder={gt`Search threads`}
          value={query}
          onChange={(event) => search(event.currentTarget.value)}
        />
        {query === "" ? null : (
          <InputGroupAddon align="inline-end">
            <Button
              type="button"
              size="icon-micro"
              variant="ghost-muted"
              aria-label={gt`Clear search`}
              onClick={clear}
            >
              <XIcon className="size-3" />
            </Button>
          </InputGroupAddon>
        )}
      </InputGroup>
      {list.data === null ? (
        list.error === null ? (
          <p className="flex items-center gap-2 text-sm text-muted-foreground">
            <Spinner size="sm" />
            {gt`Loading threads…`}
          </p>
        ) : (
          <p role="alert" className="text-sm text-destructive">
            {list.error}
          </p>
        )
      ) : (
        <div className="-mx-2" style={{ height: `clamp(12rem, ${kept.length * 64}px, 60dvh)` }}>
          {shown.length === 0 ? (
            <div role="status">
              <PageEmptyState
                icon={<SearchIcon />}
                title={gt`No threads found`}
                description={gt`Try another title or project.`}
                className="py-6"
              />
            </div>
          ) : (
            <LegendList<(typeof shown)[number]>
              ref={listRef}
              data={shown}
              keyExtractor={({ thread }) => thread.threadId}
              estimatedItemSize={64}
              extraData={opening}
              recycleItems
              className="h-full overscroll-contain"
              renderItem={({ item }) => (
                <KeptThreadRow
                  thread={item.thread}
                  opening={opening}
                  onOpen={() => onOpen(item.thread)}
                />
              )}
            />
          )}
        </div>
      )}
    </>
  );
}

function KeptThreadRow({
  thread,
  opening,
  onOpen,
}: {
  readonly thread: KeptThread;
  readonly opening: ThreadId | null;
  readonly onOpen: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const nowMs = Date.parse(useNowMinute());
  const ago = (at: DateTime.Utc) => formatRelativeTimeLabel(DateTime.formatIso(at), m, nowMs);
  const { copiedAt, folderCopiedAt } = thread;
  return (
    <button
      type="button"
      aria-disabled={opening !== null}
      className="flex w-full cursor-pointer items-center gap-3 rounded-md px-2 py-1.5 text-left text-xs text-muted-foreground outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset aria-disabled:cursor-default aria-disabled:hover:bg-transparent"
      onClick={() => {
        if (opening === null) onOpen();
      }}
    >
      <span className="min-w-0 flex-1">
        <span
          className="block truncate text-sm font-medium text-foreground"
          dir={textDirection(thread.title)}
        >
          {thread.title}
        </span>
        <span className="block truncate">
          {thread.projectTitle} · {gt`Last active ${{ time: ago(thread.lastActivityAt) }}`}
        </span>
        <span className="block truncate">
          {thread.openedAs !== null
            ? gt`Already opened`
            : folderCopiedAt !== null &&
                DateTime.toEpochMillis(copiedAt) - DateTime.toEpochMillis(folderCopiedAt) >
                  3_600_000
              ? gt`Copied ${{ time: ago(copiedAt) }}, its files ${{ files: ago(folderCopiedAt) }}`
              : gt`Copied ${{ time: ago(copiedAt) }}`}
        </span>
        {thread.problem === null ? null : (
          <span className="block text-warning-foreground">{thread.problem}</span>
        )}
      </span>
      {opening === thread.threadId ? (
        <span className="flex shrink-0 items-center gap-1.5">
          <Spinner size="sm" />
          {gt`Opening…`}
        </span>
      ) : null}
    </button>
  );
}
