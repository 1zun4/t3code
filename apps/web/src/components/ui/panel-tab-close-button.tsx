import { X } from "lucide-react";
import type { ReactNode } from "react";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";

interface PanelTabCloseButtonProps {
  children: ReactNode;
  label: string;
  onClick: () => void;
  tooltip?: string;
}

export function PanelTabCloseButton({
  children,
  label,
  onClick,
  tooltip,
}: PanelTabCloseButtonProps) {
  const button = (
    <button
      type="button"
      className="cursor-pointer group/close relative flex size-4 shrink-0 items-center justify-center rounded-sm hover:bg-muted pointer-coarse:group-data-[active-tab=false]/tab:pointer-events-none pointer-coarse:group-data-[active-tab=true]/tab:-ms-1.5 pointer-coarse:group-data-[active-tab=true]/tab:size-10"
      aria-label={label}
      onPointerDown={(event) => event.stopPropagation()}
      onClick={onClick}
    >
      <span className="relative flex size-3 items-center justify-center group-hover/tab:hidden group-focus-visible/close:hidden pointer-coarse:group-data-[active-tab=true]/tab:hidden">
        {children}
      </span>
      <X className="hidden size-3 group-hover/tab:block group-focus-visible/close:block pointer-coarse:group-data-[active-tab=true]/tab:block pointer-coarse:size-4" />
    </button>
  );

  if (!tooltip) return button;

  return <SharedTooltipTrigger render={button} label={tooltip} />;
}
