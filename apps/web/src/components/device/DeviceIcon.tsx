import type { DeviceOs } from "@t3tools/contracts/device";
import { MonitorIcon, SmartphoneIcon, type LucideProps } from "lucide-react";
import type { FunctionComponent } from "react";

import { AppleIcon, LinuxIcon } from "../Icons";

const ICON_BY_OS: Record<DeviceOs, FunctionComponent<LucideProps>> = {
  windows: MonitorIcon,
  linux: LinuxIcon,
  macos: AppleIcon,
};

export const DEVICE_OS_NAMES: Record<DeviceOs, string> = {
  windows: "Windows",
  linux: "Linux",
  macos: "macOS",
};

export function DeviceIcon({ os, ...props }: LucideProps & { readonly os: DeviceOs | undefined }) {
  const Icon = os ? ICON_BY_OS[os] : SmartphoneIcon;
  return <Icon {...props} />;
}
