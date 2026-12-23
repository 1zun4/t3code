# Mobile notifications

Get push alerts, Live Activities, and home-screen widgets on iOS and Android when agents finish, fail, or need your approval or input. The web app has [push alerts of its own](#in-a-browser).

## Prerequisites

- Sign in to **T3 Connect** on both your phone and host machine (direct/Tailscale connections alone do not deliver background push notifications).
- Enable **Publish agent activity** in **Settings → Sharing & access** on the host.
- Enable **Device Notifications** in **Settings → Notifications** on mobile (Android requires Android 7.0+ and Google Play services).

## Live updates and widgets

- **Live progress**: Enable **Live Activity Updates** (iOS), **Agent Live Updates** (Android 16+, check **Live Update Settings** if missing), or **Ongoing Agent Activity** (older Android). Finished results stay visible for up to 15 minutes.
- **Silent live updates (Android 8+)**: Keep **Ongoing agent activity** on and disable **Agent alerts** in Android system notification settings.
- **iOS widget**: Add the **Agent Activity** widget to your Home Screen or Lock Screen (refreshes when you open T3; marks unfinished work stale after 10 minutes).

## In a browser

The web app can alert you while it is closed, for example in Chrome on Android. It does not need T3 Connect.

1. Open T3 Code over HTTPS. On iPhone and iPad, add it to the Home Screen first.
2. Turn on **Settings → General → Push notifications**, then tap **Test**. Every connected environment that supports it sends one alert.

**Thread notifications** decides whether alerts make a sound, and **Only when a thread needs you** leaves out finished turns. Alerts cover every project, including those the sidebar filters out. They are encrypted between the environment and your browser: the browser vendor's push service sees when one is sent, not what it says.

Alerts stop when the browser's sign-in ends. [Pairing directly](./remote-access.md#pair-over-a-lan-or-private-network) lasts 30 days; over T3 Connect the sign-in ends within an hour after you close T3 Code.

## Notes

- Ordinary alerts are muted while the mobile app is in the foreground, though viewing a thread on another device does not silence your phone.
- Force-stopping T3 Code in Android system Settings pauses push delivery until you reopen the app.
