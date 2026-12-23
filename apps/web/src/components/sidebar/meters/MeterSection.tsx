import * as Schema from "effect/Schema";
import type { LucideIcon } from "lucide-react";
import type { ComponentProps, ReactNode } from "react";

import { useLocalStorage } from "../../../hooks/useLocalStorage";
import { cn } from "../../../lib/utils";
import type { UsageTone } from "../../chat/ThreadDetailsUsage";
import { CollapsibleSectionHeader } from "../../ui/collapsible-section-header";
import { ScrollArea } from "../../ui/scroll-area";
import { SidebarMenuButton } from "../../ui/sidebar";

const COLUMN_WIDTH = "w-9 md:w-7.5";

export function MeterSection({
  id,
  title,
  columns,
  foldedAlert,
  className,
  children,
}: {
  readonly id: string;
  readonly title: string;
  readonly columns: Readonly<Record<string, LucideIcon>>;
  readonly foldedAlert?: ReactNode;
  readonly className?: string;
  readonly children: ReactNode;
}) {
  const [expanded, setExpanded] = useLocalStorage(
    `t3code:sidebar:${id}-expanded`,
    true,
    Schema.Boolean,
  );
  return (
    <section aria-label={title} className={cn("flex min-h-0 flex-col", className)}>
      <div className="mx-0.5 -mb-1 shrink-0">
        <CollapsibleSectionHeader
          expanded={expanded}
          onClick={() => setExpanded((value) => !value)}
          accessory={
            expanded ? (
              <Cells>
                {Object.entries(columns).map(([column, Icon]) => (
                  <span key={column} className={cn("flex justify-center", COLUMN_WIDTH)}>
                    <Icon className="size-3" />
                  </span>
                ))}
              </Cells>
            ) : (
              foldedAlert
            )
          }
        >
          {title}
        </CollapsibleSectionHeader>
      </div>
      {expanded ? (
        <ScrollArea
          hideScrollbars
          scrollFade
          scrollFadePadding={false}
          viewportTabIndex={-1}
          className="flex h-auto flex-col"
        >
          <ul>{children}</ul>
        </ScrollArea>
      ) : null}
    </section>
  );
}

export function MeterRow({
  icon,
  name,
  muted = false,
  status,
  alert,
  children,
  ...props
}: Omit<ComponentProps<typeof SidebarMenuButton>, "name" | "size" | "className"> & {
  readonly icon: ReactNode;
  readonly name: ReactNode;
  readonly muted?: boolean;
  readonly status?: string | null;
  readonly alert?: ReactNode;
}) {
  const color = muted ? "text-sidebar-foreground/70" : "text-sidebar-foreground/85";
  return (
    <SidebarMenuButton
      {...props}
      size="sm"
      className="h-auto min-h-7 *:-my-1 md:min-h-6 md:*:-my-1.5"
    >
      {icon}
      <span className={cn("min-w-0 flex-1 truncate text-sm md:text-xs", color)}>{name}</span>
      <span
        className={cn(
          "text-2xs tabular-nums md:text-3xs",
          color,
          status ? "max-w-1/2 truncate" : "flex shrink-0 flex-col gap-0.5",
        )}
      >
        {status || children}
      </span>
      <span className="flex size-3 shrink-0 items-center">{alert}</span>
    </SidebarMenuButton>
  );
}

export function Cells({ children }: { readonly children: ReactNode }) {
  return (
    <span className="flex items-center gap-0.5 @max-[14.5rem]:[&>*:first-child]:hidden">
      {children}
    </span>
  );
}

export function TextCell({ children }: { readonly children: ReactNode }) {
  return (
    <span className="min-w-9 text-center whitespace-nowrap text-sidebar-muted-foreground md:min-w-7.5">
      {children}
    </span>
  );
}

export function Meter({
  percent,
  tone,
  strong,
}: {
  readonly percent: number | null;
  readonly tone: UsageTone;
  readonly strong: boolean;
}) {
  if (percent === null) return <span className={COLUMN_WIDTH} />;
  return (
    <span
      className={cn(
        "relative isolate flex h-5 items-center justify-center overflow-hidden rounded-sm md:h-4",
        COLUMN_WIDTH,
        tone === "error"
          ? "bg-error/10 dark:bg-error-foreground/12"
          : tone === "warning"
            ? "bg-warning/10"
            : "bg-foreground/[0.035] dark:bg-foreground/[0.055]",
      )}
    >
      <span
        aria-hidden
        className={cn(
          "absolute inset-y-0 start-0 -z-10",
          tone === "error"
            ? "bg-error/15 dark:bg-error-foreground/25"
            : tone === "warning"
              ? "bg-warning/15"
              : strong
                ? "bg-foreground/16"
                : "bg-foreground/8",
        )}
        style={{ width: `${percent}%` }}
      />
      <span
        className={cn(
          strong && "font-medium text-sidebar-foreground",
          tone === "error" &&
            "text-error-foreground light:brightness-85 dark:text-sidebar-foreground",
          tone === "warning" && "text-warning-foreground light:brightness-85",
        )}
      >
        {percent}%
      </span>
    </span>
  );
}
