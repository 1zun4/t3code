import { useAtomValue } from "@effect/atom-react";
import { atomCommandFailureMessage, settlePromise } from "@t3tools/client-runtime/state/runtime";
import { resolveThreadAlertKinds } from "@t3tools/client-runtime/state/thread-alert-kinds";
import { T, useGT, useMessages } from "gt-react";
import { useState } from "react";

import { useEnvironments } from "../../state/environments";
import { useAtomCommand } from "../../state/use-atom-command";
import { webPushEnvironment } from "../../state/webPush";
import {
  hasDesktopNotifications,
  hasNotificationSound,
  NOTIFICATION_MODE_LABELS,
  unlockNotificationAudio,
} from "../../threadNotifications";
import { isWebPushSupported, webPushAllowedAtom, webPushStatesAtom } from "../../webPush";
import { mobileClientNotificationDetail } from "../clerk/MobileClientsUserProfilePage.logic";
import { Button } from "../ui/button";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import { toastManager } from "../ui/toast";
import { SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

async function notificationRefusal(gt: ReturnType<typeof useGT>): Promise<string | null> {
  if (typeof Notification === "undefined" || !window.isSecureContext) {
    return gt`Notifications need a supported browser over HTTPS, or the desktop app. Sound only is still available.`;
  }
  const permission = await settlePromise(() => Notification.requestPermission());
  if (permission._tag === "Failure") {
    return gt`Notifications are unavailable in this browser. Sound only is still available.`;
  }
  return permission.value === "granted"
    ? null
    : gt`Allow notifications in your browser or system settings, then choose this option again. Sound only is still available.`;
}

export function NotificationSettings() {
  const searchableSetting = useSearchableSetting();
  const gt = useGT();
  const m = useMessages();
  const mode = useScopedSettings((settings) => settings.notificationMode);
  const updateSettings = useUpdateScopedSettings();
  const [permissionMessage, setPermissionMessage] = useState<string | null>(null);
  const [requesting, setRequesting] = useState(false);

  return (
    <SettingsRow
      {...searchableSetting("thread-notifications")}
      description={
        permissionMessage ??
        gt`System alerts when a thread finishes, fails, or needs input or approval. Applies to this device while T3 Code is open.`
      }
      control={
        <Select
          value={mode}
          disabled={requesting}
          onValueChange={async (value) => {
            if (
              value !== "off" &&
              value !== "notifications" &&
              value !== "sound" &&
              value !== "notifications-and-sound"
            )
              return;
            setPermissionMessage(null);
            if (hasNotificationSound(value)) unlockNotificationAudio();
            if (hasDesktopNotifications(value)) {
              setRequesting(true);
              const refusal = await notificationRefusal(gt);
              setRequesting(false);
              if (refusal !== null) {
                setPermissionMessage(refusal);
                return;
              }
            }
            updateSettings({ notificationMode: value });
          }}
        >
          <SelectTrigger size="sm" className="w-full sm:w-56" aria-label={gt`Thread notifications`}>
            <SelectValue>{m(NOTIFICATION_MODE_LABELS[mode])}</SelectValue>
          </SelectTrigger>
          <SelectPopup align="end" alignItemWithTrigger={false}>
            {Object.entries(NOTIFICATION_MODE_LABELS).map(([value, label]) => (
              <SelectItem key={value} hideIndicator value={value}>
                {m(label)}
              </SelectItem>
            ))}
          </SelectPopup>
        </Select>
      }
    />
  );
}

export function PushNotificationSettings() {
  const searchableSetting = useSearchableSetting();
  const gt = useGT();
  const m = useMessages();
  const mode = useScopedSettings((settings) => settings.notificationMode);
  const onlyWhenNeeded = useScopedSettings((settings) => settings.notificationsOnlyWhenNeeded);
  const enabled = useScopedSettings((settings) => settings.pushNotificationsEnabled);
  const updateSettings = useUpdateScopedSettings();
  const allowed = useAtomValue(webPushAllowedAtom);
  const states = useAtomValue(webPushStatesAtom);
  const { environments } = useEnvironments();
  const sendTest = useAtomCommand(webPushEnvironment.sendTest, { reportFailure: false });
  const [refusal, setRefusal] = useState<string | null>(null);
  const [testing, setTesting] = useState(false);
  if (window.desktopBridge !== undefined) return null;

  const supported = isWebPushSupported();
  const on = allowed && enabled && hasDesktopNotifications(mode);
  const reached = on
    ? environments.filter(({ environmentId }) => states.get(environmentId) === "subscribed")
    : [];
  const missed = on
    ? environments.filter(
        ({ environmentId }) =>
          states.has(environmentId) && states.get(environmentId) !== "subscribed",
      )
    : [];
  const refused =
    reached.length === 0 &&
    missed.some(({ environmentId }) => states.get(environmentId) === "browser-refused");
  const missedMessages = missed.map(({ environmentId, label }) => (
    <span key={environmentId} className="block">
      {states.get(environmentId) === "unsupported"
        ? gt`Update T3 Code on ${{ environment: label }}`
        : gt`Could not save on ${{ label }}: ${{ message: gt`Check the connection and try again.` }}`}
    </span>
  ));
  const description = !supported
    ? gt`Notifications need a supported browser over HTTPS, or the desktop app. Sound only is still available.`
    : (refusal ??
      (refused
        ? gt`Notifications are unavailable in this browser. Sound only is still available.`
        : reached.length === 0 && missed.length > 0
          ? missedMessages
          : mobileClientNotificationDetail(
              { notifications: { enabled: on, ...resolveThreadAlertKinds(onlyWhenNeeded) } },
              m,
            )));
  const test = async () => {
    setTesting(true);
    const results = await Promise.all(
      reached.map(({ environmentId }) => sendTest({ environmentId, input: {} })),
    );
    setTesting(false);
    for (const result of results) {
      if (result._tag === "Success") continue;
      toastManager.add({
        type: "error",
        title: gt`Push notifications`,
        description: atomCommandFailureMessage(result),
      });
    }
  };

  return (
    <SettingsRow
      {...searchableSetting("push-notifications")}
      description={description}
      status={reached.length > 0 && missed.length > 0 ? missedMessages : undefined}
      control={
        <div className="flex items-center gap-2 @min-[32rem]/settings-row:flex-row-reverse">
          <Switch
            checked={on}
            disabled={!supported}
            onCheckedChange={async (checked) => {
              const next = checked ? await notificationRefusal(gt) : null;
              setRefusal(next);
              if (next !== null) return;
              updateSettings({
                pushNotificationsEnabled: checked,
                ...(checked && !hasDesktopNotifications(mode)
                  ? { notificationMode: "notifications-and-sound" }
                  : {}),
              });
            }}
            aria-label={gt`Push notifications`}
          />
          <Button
            size="xs"
            variant="outline"
            disabled={testing || reached.length === 0}
            onClick={() => void test()}
          >
            <T>Test</T>
          </Button>
        </div>
      }
    />
  );
}
