# Remote access

Drive T3 Code from your phone, browser (`app.t3.codes`), or another desktop app while your agents run on a host computer or server. The host must stay awake and running while you work.

## T3 Connect (recommended)

T3 Connect links your host to your other devices without router port-forwarding. When a device can reach the host over your LAN or Tailscale, the desktop and mobile apps connect directly instead, which is faster and allows attachments up to 2 GB. This needs no setup. On Windows, allow T3 Code when Windows Firewall asks.

- **Desktop host**: Open **Settings → Sharing & access**, sign in, and turn on **T3 Connect**. Closing the desktop app's last window stops its local server unless you turn on **Settings → Labs → Keep running in tray** on Windows or Linux; then T3 Code keeps running in the system tray until you choose **Quit** from the tray icon. Use the [background service](./background-service.md) for unattended access.
- **CLI / headless host**: Run `t3 up` (or `t3 connect` / `t3 up --connect --lan --yes` for non-interactive scripts) and complete the printed sign-in link on any device. Check status with `t3 status [--json]`.
- **Other devices**: Sign in to the same T3 Connect account. Every environment on the account is added and connects by itself. To leave one out on a device, switch it off or remove it in **Settings → Environments**. A removed environment stays removed on that device until you add it again or sign out.

On Linux, **Keep running in tray** needs a desktop with a system tray. Without one, closing the window quits T3 Code.

While T3 Code is hidden in the tray, it can still notify you when a thread finishes or needs you. If notifications are off, choose **Turn on notifications** next to the setting.

### Add a machine without signing in on it

On the machine you want to add, run this command with a verified email address on your T3 account. Check the address carefully. Whoever owns it can approve the request and control this machine.

```sh
t3 connect --for you@example.com
```

Save the code the command prints. You can close the terminal. In the T3 Code desktop app, click the T3 Connect notification to review the request. The machine supplies its own name. Only select **Add machine** if the code matches the one you saved. The background service connects it automatically.

Closing the notification, selecting **Not now**, or rejecting a request mutes join notifications for this account on this desktop for 24 hours. Requests made during that time stay silent. To turn off these notifications, go to **Settings → General → Notifications → T3 Connect join requests**.

To review pending requests on any signed-in device, open your account menu → **T3 Connect**. Requests last up to 7 days and can expire earlier if the list fills up. If your request disappears before you approve it, run the command again and compare the new code.

Run `t3 connect request status` to check progress or `t3 connect request cancel` to withdraw the request. If setup fails after the machine uses your approval, run the command again and approve the new code.

### Name your environments

Environments use their machine's name. To rename one on every device, choose **Rename…** from its menu in **Settings → Environments**, run `t3 environment name "Big Box"` on the host, or set `"environmentName"` in its `userdata/settings.json`. Connected devices show the new name right away.

### Approve new devices

By default, any device signed into your T3 Connect account can connect. Turn on **Require approval for new devices** in **Settings → Sharing & access** on the host so new devices must present a short code (valid 10 minutes) that you approve from an existing device or via `t3 auth connect-device approve <code>`. Revoke devices anytime in **Settings → Sharing & access** or `t3 auth connect-device revoke <code>`.

### More machines with T3 Chat

Free T3 Connect accounts can link up to **3 host machines** (phones and browsers don't count). Link a paid T3 Chat account from your account menu → **T3 Chat → Link T3 Chat** to raise the limit to **10** (Pro) or **100** (Premier).

## Pair over a LAN or private network

- **Desktop host**: Enable **Settings → Sharing & access → Network access** (restarts desktop) and create a one-time pairing link.
- **CLI host**: Run `t3 up --lan` (background service) or `t3 serve --lan` (foreground), then run `t3 pair` to generate a QR code / pairing URL (`t3code://pair` opens directly in the desktop app).
- **Hosted web app (`app.t3.codes`)**: Requires an HTTPS endpoint (T3 Connect or Tailscale HTTPS). For plain HTTP on a LAN, open the direct pairing URL in a local browser or pair from the desktop/mobile app. For custom CAs on Android, install the CA certificate in Android security settings.
- **Session lifetime**: Paired devices stay signed in while active; sessions unused for 30 days must re-pair.

### Reach one machine several ways

A host can have multiple routes (LAN, Tailscale, VPN, public URL, SSH, T3 Connect). T3 Code learns LAN and Tailscale routes from any host that has T3 Connect or network access on. It reconnects over the route that worked last, then moves to a higher-priority route once that one is connected, so switching never interrupts your session. Reorder or add routes in **Settings → Environments** (**Add route**).

Routes T3 Code finds for a machine you added through T3 Connect still sign in through T3 Connect, so they stop working within an hour if T3 Connect is unreachable. To make one independent, choose **Pair directly** on that route while you are connected through T3 Connect. The button appears only when the machine runs a T3 Code version that supports it; update the machine if you don't see it. The host then lists this device under **Sharing & access** like any paired device, and you can revoke it there. Signing out of T3 Connect, or switching accounts, removes these routes from the device.

### Tailscale HTTPS

Join both devices to a tailnet with [MagicDNS and HTTPS certificates](https://tailscale.com/docs/how-to/set-up-https-certificates) enabled (on Linux, grant [operator permission](https://tailscale.com/docs/reference/troubleshooting/linux/linux-operator-permission)).

- **Desktop**: Enable **Settings → Sharing & access → Tailscale HTTPS**. In WSL-only mode, sign in to Tailscale on Windows and keep WSL localhost forwarding enabled.
- **CLI**: Run `t3 serve --tailscale-serve` or `t3 pair --tailscale` (use `--tailscale-serve-port` if 443 is taken; remove with `tailscale serve --https=443 --set-path=/ off`).

### Balance new threads across machines

On web and desktop with 2+ connected machines, enable **Settings → Environments → Load balancing** (per client) to auto-select a host for new threads in shared projects. Set each machine to **Prefer**, **Normal**, **Less often**, or **Manual only**.

### Machines that are often offline

T3 Code learns which machines stay online. A machine that is online less than 22 hours on most days, such as a laptop, counts as often offline after two days of use. While another machine is connected or connecting, mobile loads without waiting for it and does not report it as failing to connect. Load balancing picks it only when no other machine can take the thread, also while it is online. There is no setting.

## Desktop-managed SSH

In the desktop app, open **Settings → Environments → Add environment → SSH** and enter a host or SSH alias (e.g. `user@example.com`). T3 Code downloads its runtime to `~/.t3/runtime` on the Linux or Apple Silicon macOS host, starts or reuses a server, and manages port forwarding automatically.

- Provider CLIs must be on a non-interactive login shell's `PATH` (check with `ssh user@example.com 'sh -lc "command -v claude codex"'`).
- For 2FA/Duo hosts on macOS/Linux, enable SSH `ControlMaster` in `~/.ssh/config` and open a terminal SSH session first.
- Revoke unused SSH sessions in **Settings → Sharing & access** or `t3 auth session revoke <id>`.
- If you open the T3 Code app on the host itself while a server started over SSH uses the host's default T3 home, the app stops that server and uses the home, and the SSH environment reconnects to the app's server. This interrupts work running on that server. A server from a newer T3 Code version is left running, and the app explains how to stop it.

## Browser on a remote environment

Browser tabs belong to the host environment so you and your agents share them from any device.

- **Streaming & local loading**: Web and mobile stream tabs from the host. In the desktop app, tabs you open for a remote environment load locally while routing `localhost` requests to the host over the **preview tunnel** (so element picker and annotations work locally).
- **Port forwarding (desktop)**: Forward any remote host port to your local `localhost` via the thread's **Servers** list or **Forwarded ports** in the command palette (`Cmd/Ctrl-click` forwards and opens in your browser).
- **Open on this device (mobile)**: Tap **Open on this device** on a streamed `localhost` tab or long-press a `localhost` link in chat for native touch scrolling.
- **Disable preview tunnel**: Turn off **Settings → Sharing & access → Preview tunnel** on the host (or via [managed policy](./managed-policy.md#other-capabilities)) to disable port forwarding and **Open on this device** (streamed tabs continue working).
- **Take control**: Click **Take control** before typing into an agent's tab, and release control when done.
- **Local servers**: T3 Code lists listening ports from your terminals and agents as `http://localhost:<port>` (set a script's **Preview URL** for HTTPS or subpaths). Disable discovery with `T3CODE_PORT_DISCOVERY=0`.

### Browser host setup

The first server browser tab downloads ~120 MB headless Chromium (shared with [HTML renders](./html-renders.md)). On Ubuntu 23.10+ or minimal Linux containers, run the one-time setup command on the host:

```sh
sudo t3 browser setup
```

This installs an AppArmor profile for Chrome's sandbox plus missing libraries and fonts. Never run the T3 server as root (Chrome's sandbox rejects root); if sandboxing is impossible on your host, set `T3CODE_SERVER_BROWSER_SANDBOX=0` in the server environment and restart.

## Link another environment

Link two T3 Code machines so agents on one can launch, message, delegate to, and manage threads on the other.

1. On the source machine, open **Settings → Environments → Linked environments → Link** (or drag from one machine's `+` to another on the Environments map, or run `t3 environment link <address> --pairing-code <code> --access <mode>`). Use **Link several…** or `--from <file>` for batch linking. Update both machines first: older versions refuse links unless **Settings → Labs → Linked environments** is on (or `"linkedEnvironmentsEnabled": true` in `userdata/settings.json`).
2. Links are one-way (tick **Also link … back** for two-way) and do not chain. Links expire after 30 days of inactivity and can be revoked in **Settings → Sharing & access** or **Forget**.

- **Access boundary**: Agents never get more permissions on the target than the link's access level or their own thread mode. Below Full access, linked agents can only modify threads they started and skip project setup scripts.
- **Delegation**: Agents can target a linked machine with `delegate_task`, or ask you to link an unlinked machine via an in-thread approval card.

### Read a linked machine's threads

Open a delegated task or thread link on a linked machine to follow it live (read-only) in the right panel without pairing your client directly. Click **Connect to interact** to pair and take action (one-click if the link has Full access and you can manage access). Files, images, and HTML renders stay on the remote machine until you connect directly.

### Continue a thread on another machine

A thread can move to a linked machine with its conversation and its files. Choose **Continue on another machine** from the thread's menu or the command palette (the thread's long-press menu on mobile), then pick the machine. The copy here becomes read-only, with a way to open it there.

You can also tell the agent to move it, for example "I need to wrap up, move this to my VPS". The agent can only ask: a card in the thread lets you pick the machine and confirm, or decline. The thread moves when the agent's reply ends. Sending a message before then cancels the move. The card can also link a machine this app is connected to.

Both machines need this version of T3 Code or a newer one, a link with **Full access**, and an agent that is signed in there. A machine without the thread's agent continues it with the agent of its default model. A model it does not offer gives way to its default model, or to the agent's first one. The end of this section lists what applies otherwise.

- **A running thread** can move. Its reply, subagents and background commands stop, and queued messages go along. If the move fails, the reply goes on here, and the agent is told what else was stopped. On mobile, stop the reply first.
- **The project** does not have to exist there. The other machine uses its project with the same repository, or clones it into the folder set in **Settings → Threads → Add project starts in**. A repository it cannot clone is sent from here. You pick a project only when several could be meant.
- **These files move**, up to 2 GB together: unpushed commits, uncommitted edits, new files, and ignored `.env`, `.env.*`, `.envrc` and `.dev.vars` files up to 1 MB each. The project's other repositories with such work go along, and so do worktrees the thread worked in. Pictures and files of earlier messages move too, the newest first, up to 100 MB.
- **The session** of Claude and Codex moves too. Other agents continue with the most recent messages. Linked pull requests stay linked, and watched ones are watched there.
- **These stay here**, and the agent is told: other ignored files, unpushed branches and stashes the thread does not use, subagent threads, side chats, and scheduled tasks. A scheduled task that sends to the thread turns off the next time it runs, so create it again there.

If the other machine goes away or the link to it ends while the thread lands there, the move waits. After about a minute you can also send a message here, and the thread goes on here instead. A copy that did land there is stopped and archived when that machine is back. If the link ended, archive that copy there yourself.

A Git thread continues in a new worktree. If its worktree here was cleaned up, it is checked out again before the move. If its branch is checked out there or has other commits, that branch is left alone and the worktree starts on the thread's commit without a branch. A thread that moves back continues in the folder it left, on its branch. If that folder changed in the meantime, it is left alone and the thread gets a new worktree. End a rebase or merge before you move.

Its work from other repositories and worktrees lands in worktrees of its own there. When the thread moves on, they let go of their branches. **Delete worktrees with deleted threads** in **Settings → Worktrees → Cleanup** also removes them, once everything in them arrived on the next machine or is on a remote.

A **No project** thread gets a new folder with its Git history, but without `node_modules` and Python environments. One without a folder of its own here starts there with an empty one. A project folder that is not a Git repository goes into the folder of the same name, with its repositories and up to 50 MB of other files. A file that was changed there stays, and the one from here goes into a `.moved-from-<machine>` folder. The home folder itself does not move, and `.ssh`, `.gnupg`, `.aws` and `.kube` folders always stay.

**Subagents.** The conversation brings their tasks and last reports. Unpushed work from a subagent's own checkout arrives as a branch named `t3code/moved/…`, with uncommitted changes in its last commit. If that branch is checked out there at another commit, the move is refused. Switch that worktree to another branch, then try again.

**Submodules.** Commit and push changes inside a submodule first. The other machine checks submodules out from their remotes. If its worktree submodule setting is **Skip**, a move that changes a submodule is refused. Run `git submodule init -- <path>` there before you use Git submodule commands in the new worktree.

**Git LFS.** Commit and push new or changed LFS files first, and stage renames, copies and deletions. They arrive as pointers. To download them, the other machine needs Git LFS and an endpoint it trusts. LFS files inside a submodule cannot move.

**An older version there, or a link with less than full access.** Then these limits apply:

- Stop the thread and its subagents first.
- The project must exist there. **Add project and move** clones it when this app is connected to that machine.
- The folder must be a Git repository with a commit and without other repositories or worktrees inside, or a **No project** folder without links, nested repositories, and names with colons or backslashes.
- Up to 50 MB can move, and at most 10,000 files and folders for a **No project** thread. `.env` files and the agent's session stay here.
- Uncommitted changes in the project's other repositories stop the move. So do commits on the branch there that this one lacks.

With less than full access the thread also arrives limited. It runs at most in the link's mode, and its agent cannot change your other threads there or use that machine's links. Moving it from an app that is also connected to the other machine lifts this. Otherwise open it there and choose **Make it a normal thread**.

### Keep threads on a main server

Choose a linked machine with **Full access** as the main server: **Settings → Environments**, the link's menu, **Use as main server**. It keeps a copy of all threads of this machine, with the files of recent ones, including uncommitted changes and `.env` files. A thread whose agent or model is missing there continues with another one, as after a move.

- **This machine shuts down:** running threads and their subagents continue on the main server after three minutes, and so do threads that only wait for a subagent. Results reach them there. If this machine is back sooner, nothing moves.
- **It is just gone** (a crash, sleep, no network): open its threads on the main server, with **Open on …** in a thread or **Open its threads** in the main server's **Settings → Environments**. A thread continues there when you write in it.
- **It is back:** threads that continued elsewhere are marked as moved, and messages still queued in them do not run here again. Nothing here is overwritten: a thread whose last answers never reached the main server stays, and waits until you write in it.
- **Files or a session over 2 GB** stay on this machine, and its link to the main server says so. The conversation is copied anyway.
- **You revoke its access** on the main server: nothing is copied or continued any more. The copies stay and can be opened until you choose **Delete its copies** in the machine's row there.
- **Windows:** closing the desktop app or shutting down counts as just gone.

## Manage or revoke access

Manage pairing links and active client sessions in **Settings → Sharing & access** or via `t3 auth --help`.

The page covers every environment at once. It lists each client once, with when it last connected to each environment, followed by the pairing links still open. Pick one environment at the top on web and desktop, or in the filter on mobile, to see only that one; on web and desktop this also shows what belongs to that computer, such as network access and its MCP address.

The switches below, such as **Require approval** and the managed tunnel, change every environment shown that allows it. A switch is off and says "Mixed" while environments differ; turning it on turns it on everywhere. Most phones can turn a tunnel off but not on again, so the app asks first.

Open a device to revoke it on every environment shown that lists it and that you can manage. **Sign out all other clients** signs out every client except this one, ends unused pairing links, and breaks the links other machines have to these environments. The app names any environment where a client may still have access, so you can try again there. Clients that only look alike stay separate sessions, because T3 Code can't tell whether they are the same device. If a device you revoke is also listed as a separate client, revoke that one too.

- **Scoped tokens**: Pass `--scope <scope>` (repeatable) to `t3 pair`, `t3 auth pairing create`, or `t3 auth session issue` to restrict permissions (e.g. `orchestration:read`, `source-control:write`, `filesystem:read`, `filesystem:write`, `terminal:operate`, `relay:configure`). Re-pair with a fresh link to change an existing client's scopes.
- **Deregister from T3 Connect**: Open your account menu → **T3 Connect → Deregister** (or `t3 connect unlink` / `t3 connect logout` on CLI hosts). Idle tunnels are automatically cleaned up after 5–10 minutes offline and recreated on reconnect (hosts on older versions offline for 7+ days need an update first).
- Treat pairing URLs and codes as passwords—never paste them into logs or screenshots.

## Desktop app as a remote only

Switch off **Settings → Environments → Local environment** in the desktop app to run with no local server, WSL backend, or incoming connections while continuing to drive remote hosts (if a local background service uses the same T3 home, **Open in** still works locally).

## Troubleshooting

See [T3 Connect troubleshooting](./t3-connect-troubleshooting.md) for step-by-step connection diagnostics, and [Outside agents](./outside-agents.md) for MCP connections.
