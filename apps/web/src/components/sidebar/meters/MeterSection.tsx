import * as Schema from "effect/Schema";
import type { ComponentProps, ReactNode } from "react";

import { useLocalStorage } from "../../../hooks/useLocalStorage";
import { cn } from "../../../lib/utils";
import type { UsageTone } from "../../chat/ThreadDetailsUsage";
import { CollapsibleSectionHeader } from "../../ui/collapsible-section-header";
import { ScrollArea } from "../../ui/scroll-area";
import { SidebarMenuButton } from "../../ui/sidebar";

export function MeterSection({
  id,
  title,
  foldedAlert,
  className,
  children,
}: {
  readonly id: string;
  readonly title: string;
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
          accessory={expanded ? null : foldedAlert}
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
  aside,
  alert,
  children,
  ...props
}: Omit<ComponentProps<typeof SidebarMenuButton>, "name" | "size" | "className"> & {
  readonly icon: ReactNode;
  readonly name: ReactNode;
  readonly muted?: boolean;
  readonly aside?: string | null | undefined;
  readonly alert?: ReactNode;
}) {
  return (
    <SidebarMenuButton
      {...props}
      size="sm"
      className="h-auto flex-wrap *:-my-0.5 md:[@media(max-height:64rem)]:*:-my-1"
    >
      {icon}
      <span
        className={cn(
          "min-w-0 flex-1 truncate text-sm md:text-xs",
          muted ? "text-sidebar-foreground/70" : "text-sidebar-foreground/85",
        )}
      >
        {name}
      </span>
      {aside ? (
        <span className="max-w-1/2 truncate text-2xs text-sidebar-muted-foreground tabular-nums">
          {aside}
        </span>
      ) : null}
      {alert ? <span className="flex shrink-0">{alert}</span> : null}
      {children}
    </SidebarMenuButton>
  );
}

export function MeterLine({
  muted,
  children,
}: {
  readonly muted: boolean;
  readonly children: ReactNode;
}) {
  return (
    <span
      className={cn(
        "flex w-full items-center gap-2.5 ps-5.5 @max-[15rem]:gap-1.5 @max-[15rem]:ps-0",
        muted && "opacity-60",
      )}
    >
      {children}
    </span>
  );
}

const METER_LAYOUT = {
  inline: {
    meter: "@max-[15rem]:flex-wrap",
    label: "min-w-5.5 @max-[15rem]:min-w-0 @max-[15rem]:flex-1",
    bar: "flex-1 @max-[15rem]:order-last @max-[15rem]:basis-full",
    percent: "min-w-8 @max-[15rem]:min-w-0",
  },
  stacked: {
    meter: "flex-wrap",
    label: "min-w-0 flex-1",
    bar: "order-last basis-full",
    percent: "@max-[15rem]:text-2xs",
  },
};

export function Meter({
  label,
  percent,
  stacked = false,
}: {
  readonly label: string;
  readonly percent: number | null;
  readonly stacked?: boolean;
}) {
  if (percent === null) return <span className="flex-1" />;
  const layout = METER_LAYOUT[stacked ? "stacked" : "inline"];
  return (
    <span
      className={cn(
        "flex min-w-0 flex-1 items-center gap-x-1.5 gap-y-0.5 @max-[15rem]:gap-x-0.5",
        layout.meter,
      )}
    >
      <span
        className={cn(
          "truncate text-2xs text-sidebar-muted-foreground @max-[15rem]:text-3xs",
          layout.label,
        )}
      >
        {label}
      </span>
      <MeterBar percent={percent} className={layout.bar} />
      <MeterPercent percent={percent} className={layout.percent} />
    </span>
  );
}

export const meterTone = (percent: number): UsageTone =>
  percent >= 80 ? "error" : percent >= 50 ? "warning" : null;

function MeterBar({
  percent,
  className,
}: {
  readonly percent: number;
  readonly className?: string;
}) {
  const tone = meterTone(percent);
  return (
    <span
      className={cn(
        "h-1.25 min-w-3 overflow-hidden rounded-full bg-foreground/12 forced-colors:outline",
        className,
      )}
    >
      <span
        className={cn(
          "block h-full rounded-full forced-colors:bg-[Highlight]",
          tone === "error" ? "bg-error" : tone === "warning" ? "bg-warning" : "bg-foreground/55",
        )}
        style={{ width: `${percent}%` }}
      />
    </span>
  );
}

export function MeterPercent({
  percent,
  className,
}: {
  readonly percent: number;
  readonly className?: string;
}) {
  const tone = meterTone(percent);
  return (
    <span
      className={cn(
        "shrink-0 text-end text-xs font-medium tabular-nums",
        tone === "error"
          ? "text-error-foreground"
          : tone === "warning"
            ? "text-warning-foreground"
            : "text-foreground/85",
        className,
      )}
    >
      {percent}%
    </span>
  );
}
