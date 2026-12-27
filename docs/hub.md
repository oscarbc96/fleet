# Hub mode

In hub mode one Mac, the hub, places runs on other Macs, the worker hosts, over the tailnet. A
placed run has its tab, worktree, git, commit signing and model on the worker host. The hub keeps
the queue, the run state, pull request checks and merges. [Named managers](managers.md) live on the
hub; worker hosts need no change for them.

> **Experimental.** Automated tests cover hub mode, but it has not yet been tried between two
> real Macs. Commands, config and the protocol between machines may change. Try it first with a
> project you can afford to redo.

Hub mode is off unless you set `machine.mode = "hub"`. This is not the same as
`exec = "remote:<host>"`, which runs only builds and tests elsewhere ([hosts.md](hosts.md)).

## What you need

- Two or more Macs with fleet 0.6.0 or newer, on the same tailnet.
- 1Password access through `op` on every machine, with the desktop app or a service account.
  fleet stores no token and never creates or copies a key.
- On each worker host: Rex, mise, `gh` logged in to github.com, commit signing that works with
  nobody present, and the runtimes and accounts your runs use.
- Rex on the hub can reach each worker host (`rex -S <rex>`).

## Open the port

The worker host dials the hub on TCP port 7493. The hub never dials this port on a worker.
Allow it in your tailnet policy, for example:

```json
{
  "hosts": { "hub": "100.64.0.1", "vm": "100.64.0.2" },
  "acls": [{ "action": "accept", "src": ["vm"], "dst": ["hub:7493"] }]
}
```

The hub listens only on its own Tailscale address. It refuses `0.0.0.0` and LAN addresses. It
finds the Tailscale CLI on `PATH`, else inside the macOS app.

## Make a key

Each worker host has its own key. In 1Password, generate a password of 64 characters and save it
as one item per host. Configs hold only the `op://` reference to it. The key must be at least 32
characters. The hub and that worker host must both be able to read the item.

## Set up the hub

In the hub's global config (`<config dir>/config.toml`):

```toml
[machine]
name = "hub"
mode = "hub"

[hub]
role = "coordinator"

[[hosts]]
name = "vm"
rex = "vm.example.ts.net"
role = "worker"
tailnet = "vm.example.ts.net"
key_ref = "op://Vault/item/field"
accept = ["my-project"]
max_runs = 4
```

`tailnet` is the full name of the node that fleetd on the worker connects from. A short name is
refused. If a Mac has more than one tailnet node, use the Mac's own node.

Then restart:

```sh
fleet daemon restart
```

fleetd reads these tables when it starts. Restart it after every change to them.

## Set up a worker host

If the Mac already runs fleet, empty it first: finish its open runs, or close them there with
`fleet close <ticket>`. A worker host starts, checks and relaunches only the runs of its hub, so
its own open runs, queued ones too, stop moving. Bootstrap warns when it finds open runs. If some
are left after the change, `fleetd` on that host raises one `NEEDS_OWNER` notice that names them.

From the hub:

```sh
fleet hosts bootstrap vm
```

It shows the changed lines of the host's mise config and fleet config and asks you to confirm
(`--yes` skips the question, and is needed without a terminal). It then installs the fleet version
of the hub's CLI, applies the service and restarts fleetd. The previous files stay as `.bak`
copies. It does not copy the key. It ends by naming the 1Password item that the host must be able
to read. It does not replace a different `[machine]` or `[hub]` that the host already has.

The fleetd service gets its own `PATH`. Bootstrap asks the login shell of the host where `op`,
`gh`, `git`, `rex`, `claude`, `opencode` and `tailscale` are, and writes the mise shims, then
those directories, then the system ones. An `environment` that the service already has is not
changed: bootstrap names the directory to add when a tool is not reachable through it. It also
names `op`, `gh`, `git` or `rex` when the login shell does not find it.

A tool that you install later in a new directory is not on that `PATH`, also after a new
bootstrap. Run `fleet hosts bootstrap vm` to see the directory (it stops before that when the
host's `[hub]` has keys that you added, such as `root`: then run `command -v <tool>` in a login
shell of the host). Add it to `environment.PATH` in
`[bootstrap.services.fleetd]` in the host's mise config (not to a `PATH` key of the service
itself). Then run these on the host:

```sh
mise bootstrap services apply --yes
fleet daemon restart
```

The host's global config looks like this:

```toml
[machine]
name = "vm"
mode = "hub"

[hub]
role = "worker"
addr = "100.64.0.1:7493"
key_ref = "op://Vault/item/field"
accept = ["my-project"]
```

`addr` is the hub's `hub.addr` when set. Else it is `hub.bind`, or the hub's Tailscale address when
that is not set, with `hub.port`. `accept` is copied from the `[[hosts]]` entry. Clones go to
`hub.root`, `~/work` by default. If you add keys to `[hub]` on the host, such as `root`, a later
`bootstrap` refuses to touch it.

`machine.name` on the worker must be the same as the `name` of its `[[hosts]]` entry on the hub.

On a worker host, `rex_session` is read only from the host's own global config; a value in the
project's `.fleet.toml` or `projects/<name>.toml` is ignored there and logged once. Without one,
runs open in the session labelled `fleet`.

Check the host:

```sh
fleet hosts doctor vm
fleet hosts ls
```

`fleet hosts ls` shows `up` when the link works. `doctor` checks that a signing key is
configured, not that signing works with nobody present: try a signed commit there.

## Place a project on a host

In the project's `.fleet.toml`:

```toml
[requires]
hosts = ["vm"]
```

A run goes to a worker host only when all of these are true:

- `requires.hosts` names the host, or one of its tags;
- `requires.not_hosts` does not;
- the hub's `[[hosts]]` `accept` matches the project;
- the worker's own `[hub] accept` matches the project.

The host must also be `up` or `locked`, not drained, with room, and have the runtime and account
of the run. A run that needs `op` waits while `op` there is locked or missing.

`accept` is a list of globs. It matches the project name only, not the path, repository or
ticket. An empty list accepts nothing. The hub's list and the worker's list must both match.

With `requires.hosts` unset, runs stay on the hub. To let the hub take runs too, add `"local"` to
the list. The order of the list is the order of preference, after the host of the previous
launch. Ticket labels cannot set hosts. To narrow one run to a listed host:

```sh
fleet spawn T-3 --host vm
```

`fleet ls` shows why a run waits, for example `waiting: vm full (4 of 4)` or
`waiting: vm op locked`. For a placed run it also shows the host, `@vm`, and when the host is
not up its state, `host vm down`. The dashboard marks the row `@vm down`.

## What runs where

- The worker clones the repository with `gh` into `<root>/<project>` on first use. The clone's
  origin must be on github.com. A directory that exists with another origin is refused.
- The first clone may take up to 7.5 minutes. A slower one is stopped, the run is marked `failed`
  and you get a `NEEDS_OWNER` notice. Then clone the repository by hand on the host into
  `<root>/<project>` and relaunch the run.
- The clone in `<root>/<project>` becomes the root of the project on that host. If the host already
  had a project of the same name in another directory, that root is replaced. The directory stays.
- Guards come from the hub. The hub's `secrets_allow` is used as sent: the worker host does not
  narrow it. The host's own config can only add `block` entries.
- A worker host has no queue of its own. `fleet spawn`, `fleet adopt` and auto start are refused
  there: spawn on the hub.
- `fleet stop` and `fleet close` also work on the worker host. The run ends there and the hub is
  told: it marks the run `failed` and raises one `NEEDS_OWNER` notice. Relaunch or close it on the
  hub.
- With `[power] caffeinate` on, the hub stays awake on AC power while placed runs work, not only for
  its own workers.
- While the hub is away, workers keep running and their signals wait on the host. They are sent
  in order when the link returns. A host relaunches its own dead workers, within the
  `liveness.relaunch_max` cap.

## Host states

| State | Meaning | What to do |
| --- | --- | --- |
| `never` | The host has not connected yet. | Check the service on the host, the ACL, `hub.addr`, the key and `tailnet`. Check that `op` is in a directory of the service's `PATH`. Read the fleetd logs for `refused`. |
| `up` | A beat arrived in the last 45 s. | Nothing. |
| `locked` | The host is connected, but `op` there is locked. Runs that sign or need secrets wait. | Unlock 1Password on the host. |
| `stale` | No beat for 45 s. No new runs go there. | Wait. If `fleet hosts ls --json` has the detail `fleetd answers, link is down`, check the ACL and the key. |
| `down` | No beat for 2 min, and fleetd does not answer over Rex. | Check that the Mac is awake and the service runs. Wait, or move the runs. |
| `skewed` | The host's link version has another major. No new runs go there. Its workers keep running and their signals wait. | Upgrade the older side: `fleet hosts upgrade vm` if the host is older, else upgrade the hub. |

To stop new runs on a host, without touching the running ones:

```sh
fleet hosts drain vm
fleet hosts undrain vm
```

## Move a run

fleet never moves a run by itself. The worktree and unpushed work are on its host. When a host
stays `down` for `hub.strand_after` (default `30m`) with open runs, you get one `NEEDS_OWNER`
notice per host and outage, naming them. The dashboard shows a line for the host while runs are
open there. If you remove a host from `[[hosts]]` while it has open runs, you get one notice that
names them. Wait for the host, or move the run:

```sh
fleet relaunch T-3 --host local
```

`local` is the hub. The notice names it only when the project lets the runs go there. You can also
name another worker host that the project allows; it must be able to take the run now. The new
launch starts from the pushed branch. **Unpushed work stays on the old host**: the command prints
its directory there, when the hub knows it. A branch that was never pushed cannot move, and
nothing changes. When the old host returns, its old tab is closed and its worktree stays. Until
then, the old worker can still push to the branch, and you get a `NEEDS_OWNER` notice that it may
still run.

A move to the hub needs a Rex session for the new tab: run the command in a Rex tab, or set
`rex_session` in the config. Without one nothing changes.

The run stays on the machine you named, as with `fleet spawn --host`, also when it was there
already; an earlier `--host` choice is replaced. Messages still waiting on the hub go to the new launch. Messages the old host already
had are not sent again: the command names the file that lists them (`inbox.carried.md`).

If `fleetd` on the hub stops in the middle of a move, the run can be left with no worker. At its
next start it marks the run `failed` and raises a `NEEDS_OWNER` notice that the move was cut
short. Run the command in the notice, for example `fleet relaunch T-3 --host local`.

## Jump to a tab

```sh
fleet focus T-3
```

It prints the host, the Rex session and the tab label. It also asks Rex to select the tab, but
the app may not switch. If it does not, click the tab in the Rex sidebar. In the Rex command
palette, focus on a placed run shows that line as a warning: there is no local tab to jump to.

## Rotate a key

The hub can keep a key it has read for up to 10 minutes. If you change the value in an existing
item, the hub can refuse the new key during that time. Use `key_ref_next` to rotate without a
gap:

1. Make a new 1Password item with a new 64 character password.
2. On the hub, set `key_ref_next` to its reference. Run `fleet daemon restart`.
3. On the worker host, set `[hub] key_ref` to the same reference. Run `fleet daemon restart`.
4. On the hub, set `key_ref` to that reference and remove `key_ref_next`. Run
   `fleet daemon restart`.

## Upgrade

Upgrade the worker hosts first, then the hub. The next release is the exception: upgrade the hub
first (see the upgrade notes in the README). From the hub:

```sh
fleet hosts upgrade vm --to <version>
```

Without names it upgrades every worker host, one at a time, and stops at the first failure. It
waits for each host to send a beat on the new version. Without `--to` it uses the version of the
hub's CLI, so pass `--to` when the hub is still on the old version. A version older than the
one the host last reported, or the one its mise config pins, is refused unless you pass
`--allow-downgrade`. Restarting fleetd does not close tabs. `fleet doctor` flags a host whose
version differs from the hub's.

## A rebuilt hub database

The hub numbers its runs, and each worker host records which number each of its runs has. A new or
restored hub database gives numbers out again, and they collide with those records. A host can
then refuse a new run with `stale launch`, `the hub run changed its project, ticket or kind` or
`<ticket> already has an open run on this host`.

A hub that does not know a run interrupts its worker when the host connects: one ctrl+c, the run
is closed on the host and the tab stays open. So a worker may already be stopped when you read
this. A worker whose run number the hub has given out again can keep running with nothing
managing it. A restored copy can also list as running a run that the host has no record of: the
hub marks it `failed` and raises a `NEEDS_OWNER` notice.

If it happens, clear the records of every worker host while the hub is stopped. Keep this order,
and do not log out or restart these Macs until you are done, because that can start `fleetd`
again.

1. On the hub, stop `fleetd`:

   ```sh
   launchctl bootout gui/$(id -u)/dev.mise.fleetd
   ```

2. On each worker host, stop `fleetd` with the same command. Do this before you close any tab: a
   running `fleetd` takes a closed tab for a dead worker and opens a new one.
3. On each worker host, close the tabs of its workers in Rex and check that none is left. A tab
   left open keeps a worker that no machine manages.
4. Push or copy unpushed work from the worktrees if a new run may use the same branch.
5. On each worker host, move the state directory to a new name and start `fleetd`:

   ```sh
   mv "$HOME/Library/Application Support/fleet" "$HOME/Library/Application Support/fleet.$(date +%Y%m%d-%H%M%S)"
   mise bootstrap services apply --yes
   ```

6. When every worker host is done, start the hub with `mise bootstrap services apply --yes`.

A host starts with an empty database. Its config, clones and worktrees stay. Its run history,
token counts and signals not yet sent stay in the moved directory, and the hub does not get them.
A host that you skip keeps the old records: it refuses runs as above, or its workers are
interrupted when it connects.

## Keys

| Key | Where | Default | Meaning |
| --- | --- | --- | --- |
| `machine.name` | both | `local` | Required in hub mode. Lower case letters, digits and `-`, at most 63. `local` is reserved and always means the hub. No worker host can have the name of another machine. |
| `machine.mode` | both | `standalone` | `standalone` or `hub`. |
| `hub.role` | both | none | `coordinator` on the hub, `worker` on a worker host. Required in hub mode. |
| `hub.port` | hub | `7493` | Port the hub listens on. |
| `hub.bind` | hub | the Tailscale address | Must be a Tailscale address of the hub. |
| `hub.strand_after` | hub | `30m` | How long a host is `down` before the notice. |
| `hub.addr` | worker | required | The hub as `name:port`. |
| `hub.key_ref` | worker | required | `op://` reference to the host's key. |
| `hub.accept` | worker | `[]` | Projects the host takes. |
| `hub.root` | worker | `~/work` | Where the host keeps its clones. |

The `[[hosts]]` keys are in [hosts.md](hosts.md). `[machine]` and `[hub]` belong to the global
config. In a project file they are ignored with a warning.

## Limits

- Jumping to a tab on a worker host is best effort.
- Closing a run while its host is away books no tokens for a worker that is still running there,
  also not after the host returns.
- There is no federated mode: when the hub sleeps, no new runs start and pull request checks and
  merges wait. `machine.mode = "federated"` is refused.
- Do not delete or rebuild the hub's `fleet.db`, or restore an older copy, while worker hosts
  keep theirs. See [A rebuilt hub database](#a-rebuilt-hub-database).
- fleet does not clean the worktrees of merged runs on a worker host yet, so its disk fills until
  `min_disk_gb` holds new runs. Remove them by hand on the host, when the run is closed and nothing
  in the worktree is needed: `git -C <root>/<project> worktree list` shows them, and
  `git -C <root>/<project> worktree remove <dir>` removes one. It refuses a worktree with changes,
  but deletes ignored files such as `.env.local`.
- Worker hosts are Macs. A live run does not move with its worktree.
