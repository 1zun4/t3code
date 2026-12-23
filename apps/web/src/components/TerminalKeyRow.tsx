import { ArrowDownIcon, ArrowLeftIcon, ArrowRightIcon, ArrowUpIcon } from "lucide-react";
import { useGT } from "gt-react";
import type { ReactNode } from "react";

import { Button } from "./ui/button";

export function TerminalKeyRow({
  ctrlHeld,
  onCtrlHeldChange,
  onPress,
}: {
  readonly ctrlHeld: boolean;
  readonly onCtrlHeldChange: (held: boolean) => void;
  readonly onPress: (key: string) => void;
}) {
  const gt = useGT();
  const keyButton = (key: string, label: string, cap: ReactNode = label) => (
    <Button
      aria-label={label}
      className="min-w-0 flex-1"
      size="icon-xl"
      variant="ghost"
      onClick={() => onPress(key)}
    >
      {cap}
    </Button>
  );
  return (
    <div
      role="toolbar"
      aria-label={gt`Terminal`}
      className="mb-(--safe-area-bottom,env(safe-area-inset-bottom)) flex shrink-0 gap-1 border-t border-border/60 px-1 py-0.5"
      onPointerDown={(event) => event.preventDefault()}
    >
      {keyButton("Escape", "Esc")}
      {keyButton("Tab", "Tab")}
      <Button
        aria-pressed={ctrlHeld}
        className="min-w-0 flex-1"
        size="icon-xl"
        variant={ctrlHeld ? "default" : "ghost"}
        onClick={() => onCtrlHeldChange(!ctrlHeld)}
      >
        Ctrl
      </Button>
      {keyButton("ArrowLeft", "Left", <ArrowLeftIcon />)}
      {keyButton("ArrowUp", "Up", <ArrowUpIcon />)}
      {keyButton("ArrowDown", "Down", <ArrowDownIcon />)}
      {keyButton("ArrowRight", "Right", <ArrowRightIcon />)}
    </div>
  );
}
