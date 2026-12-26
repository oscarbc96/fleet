# Install

fleet ships as a GitHub release built with cargo-dist for macOS (arm64 and x86_64). Each archive holds both binaries, `fleet` and `fleetd`. Installs go through mise, and `fleetd` runs as a mise user service.

Add this to the global mise config, `~/.config/mise/config.toml`. It must be the global file, because the service runs from `/` and does not see project configs:

```toml
[tools]
"github:oscarbc96/fleet" = { version = "0.6.3", postinstall = "ln -sf fleet \"$MISE_TOOL_INSTALL_PATH/fleet-next\"; mise reshim; fleet daemon restart || true" }

[bootstrap.services.fleetd]
scope = "user"
command = "<HOME>/.local/share/mise/shims/fleetd"
requires_tools = true
environment = { PATH = "<HOME>/.local/share/mise/shims:/usr/bin:/bin:/usr/sbin:/sbin", FLEET_BIN = "<HOME>/.local/share/mise/shims/fleet" }
```

Replace `<HOME>` with your absolute home directory: mise passes `environment` through unexpanded, so `~` would not resolve. `FLEET_BIN` is the path workers use to call back; it must be the stable shim, because the versioned install directory is removed after an upgrade (fleetd also defaults to the shim when it runs from a mise install directory). `PATH` must let fleetd find `rex`, `git`, `gh` and `op`; add the directories where those live on your machine.

On a first install pin the version instead of `latest`: mise's `minimum_release_age` hides a release for its first 24 hours. Run `mise install` before `mise bootstrap services apply`, because apply hangs in kickstart when the shim is missing.

Then:

```sh
mise install
mise bootstrap services apply
mise bootstrap services status
```

The service manager restarts `fleetd` after any exit that is not clean. Every SIGTERM that `fleetd` handles exits 143. One that did not come from the service manager is therefore followed by a restart; `launchctl bootout gui/$(id -u)/dev.mise.fleetd` on macOS and `systemctl --user stop dev.mise.fleetd.service` on Linux stop it without one (Linux may then list the unit as failed because of the 143). SIGINT (Ctrl-C on a `fleetd` run by hand) and a shutdown asked over its socket exit 0 and it stays down; a restart exits 75. The last `fleetd exiting` line in `<state dir>/fleetd.log` names the cause of a graceful exit; a crash, SIGKILL or startup error writes none.

The `postinstall` hook keeps a `fleet-next` link next to `fleet` (hooks that v0.3.0 wrote into live runs call that name; the link goes away one release later), reshims and restarts fleetd after every `mise install` or `mise upgrade` of fleet, so the daemon runs the new version. `|| true` keeps the install green when fleetd is not running.

If the hook did not run (for example the tool was installed some other way), the CLI covers it: when a command finds a fleetd older than itself, or one whose protocol major differs, it asks fleetd to restart once, waits up to 10 seconds for it to return and carries on, printing `fleetd upgraded a.b.c -> x.y.z` on stderr. A newer or equal daemon is never restarted, and a failed attempt is not repeated for the same CLI version. Auto-restart needs the mise service, because a fleetd started by hand just exits instead of coming back. Set `FLEET_NO_AUTO_RESTART=1` to turn this off. As a last resort restart by hand:

```sh
fleet daemon restart
```

## Worker host

A worker host runs workers for a hub ([hub.md](hub.md)). It needs Rex, mise, Tailscale, `gh`
logged in to github.com, `op`, commit signing and the runtimes your runs use. The hub and the
worker host need fleet 0.6.0 or newer.

Add the `[[hosts]]` entry on the hub, then run this on the hub:

```sh
fleet hosts bootstrap vm
```

It writes the mise tool and service shown above into the host's `~/.config/mise/config.toml`, and
`[machine]` and `[hub]` into its fleet config, then runs `mise install` and
`mise bootstrap services apply`. Make the host's 1Password item readable there yourself: fleet
does not copy keys.

Bootstrap refuses to install a version older than the host has, reported or pinned in its mise
config: an older build refuses a newer database. Pass `--allow-downgrade` only after you have
restored the database, see [Downgrading](#downgrading).

## Claude plugin

In each Claude Code home, install the plugin that carries the fleet skills:

```text
/plugin marketplace add oscarbc96/fleet
/plugin install fleet@fleet
```

Its version follows fleet's; after upgrading fleet run `claude plugin update fleet@fleet`. See [plugin.md](plugin.md).

## Why a user service and not a LaunchDaemon

`fleetd` needs your login session: it talks to Rex, uses your git and `gh` credentials and reads secrets through `op`. A LaunchDaemon runs outside that session, so it could not reach any of them. A mise user service runs inside it.

## Downgrading

The state database upgrades itself the first time a newer build opens it. Before applying a
migration to an existing database, fleet copies it to `<state dir>/fleet.db.v<old>.bak`
(for example `fleet.db.v3.bak`); only the latest copy is kept. An older build refuses a
newer database, so to downgrade, follow the steps below.

First close every run opened since the upgrade with `fleet close <ticket>`, or close its tab in Rex.
The restored database does not know these runs: their workers would go on with nothing managing
them, and their run numbers are given out again.

In [hub mode](hub.md), also empty the worker hosts. The restored database does not know their
workers and gives their run numbers out again:

- On the hub, run `fleet hosts drain <host>` for every worker host, then `fleet close <ticket>`, in
  the repository of each run's project, for every run that `fleet ls` shows with `@<host>`.
- Stop `fleetd` on the hub (step 1 below).
- On every worker host: stop `fleetd`, then close any worker tab left in Rex. On a host that does
  not restore its own `.bak`, also move `~/Library/Application Support/fleet` to a name that does
  not exist yet.
- Remove the hub mode tables and keys from the config, as
  [Upgrading to 0.6.0](../README.md#upgrading-to-060) lists them: older builds refuse them.

Do not log out or restart these Macs until you are done, because that can start `fleetd` again.

Then, on each machine that goes back:

1. Stop `fleetd`: `launchctl bootout gui/$(id -u)/dev.mise.fleetd`.
2. Check that `<state dir>/fleet.db.v<old>.bak` exists for the schema of the version you go back to. If it does not, stop here and keep the database files.
3. Move `<state dir>/fleet.db`, `<state dir>/fleet.db-wal` and `<state dir>/fleet.db-shm` (those that exist) into a new directory. Delete nothing. A `-wal` or `-shm` file left in place would overlay the restored file.
4. Copy `<state dir>/fleet.db.v<old>.bak` to `<state dir>/fleet.db`.
5. Install the older version.
6. Run `mise bootstrap services apply` to load `fleetd` again.

`<state dir>` is `~/Library/Application Support/fleet`. Changes made after the upgrade are lost.

## Upgrading from 0.3.0

Replace the whole `"github:oscarbc96/fleet"` line and the service's `FLEET_BIN` (now `.../shims/fleet`), not just `version`. With the old `postinstall` there is no `fleet-next` link, `mise reshim` drops the `fleet-next` shim, and runs started by 0.3.0 call a hook command that no longer exists.
