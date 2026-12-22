import type { DeviceOs, DeviceSummary } from "@t3tools/contracts";

const COMMAND_CONTEXT: Record<DeviceOs, string> = {
  windows: "PowerShell as SYSTEM; add --desktop to run as user ci in the visible session",
  linux: "sh as root; add --desktop to run as user ci in the visible session",
  macos: "zsh as user ci",
};

export const openedPc = (device: DeviceSummary, os: DeviceOs) => ({
  device,
  agentDevice: { command: "agent-vm", targetArgs: [device.id], session: device.id },
  quickStart: [
    `The user is watching ${device.name} in the Device panel. It is a virtual PC: agent-vm drives it, not agent-device.`,
    `With the agent-vm MCP tools, pass name="${device.id}": vm_ui lists controls with #index handles, vm_click, vm_set_value, vm_type, vm_key, vm_scroll and vm_drag act on them, vm_batch runs several steps at once, vm_screenshot looks, vm_exec runs a command, vm_copy moves files.`,
    "Without them, use the CLI on this machine:",
    `  agent-vm ui ${device.id} --window 'App'`,
    `  agent-vm click ${device.id} --text 'Install'`,
    `  agent-vm type ${device.id} 'text' --enter`,
    `  agent-vm exec ${device.id} '<command>'  # ${COMMAND_CONTEXT[os]}`,
    `  agent-vm cp ${device.id} ./setup.exe ':<path in the VM>'`,
    "Call device_close with shutdown: true when you are done. That deletes a disposable VM and its disk.",
  ].join("\n"),
});
