# M6a acceptance: hub mode checklist

Run by the owner on two real Macs: the hub and one worker host. The scripted tests cover the same
paths against fakes; this list covers what they cannot: a real tailnet, real Rex, real `op` and a
real GitHub. Setup of both sides is in [hub.md](hub.md).

Placeholders: `HOST` is the worker host's `name` in the hub's `[[hosts]]`, `SIDE` is a side
project that the `accept` lists match, `TICKET` is a throwaway ticket of that project.

## Before you start

1. Back up both state databases, on the hub and on `HOST`. Stop fleetd first:

   ```sh
   launchctl bootout gui/$(id -u)/dev.mise.fleetd
   mkdir -p ~/fleet-backup
   cp -p "$HOME/Library/Application Support/fleet/"fleet.db* ~/fleet-backup/
   mise bootstrap services apply --yes
   ```

2. Run check 0 (standalone) before you turn on hub mode.
3. Call fleet by the full path that `mise which fleet` prints, because another `fleet` may come
   first on `PATH`. On each machine, in each new shell:

   ```sh
   FLEET="$(mise which fleet)"
   "$FLEET" --version
   ```

4. Install the release candidate by path on both machines. On each:

   ```sh
   dir="$(dirname "$(mise which fleet)")"
   cp -p "$dir/fleet" "$dir/fleetd" ~/fleet-backup/
   cp target/release/fleet target/release/fleetd "$dir/"
   "$FLEET" daemon restart
   ```

   `fleet hosts bootstrap` and `fleet hosts upgrade` install a released version through mise. On
   `HOST`, run these lines again after the bootstrap of check 1.

The fleetd log of each machine is `~/Library/Application Support/fleet/fleetd.log`. Call it
`LOG` below:

```sh
LOG="$HOME/Library/Application Support/fleet/fleetd.log"
```

## Check 0: standalone parity

Purpose: with no `[machine]` table the new build behaves like the old one.

On the hub, with the old config, in the repository of `SIDE`:

```sh
"$FLEET" daemon status
"$FLEET" ls
"$FLEET" spawn TICKET --brief brief.md
"$FLEET" ls
"$FLEET" close TICKET --verdict pass
lsof -nP -iTCP:7493 -sTCP:LISTEN
```

Must be seen: `daemon status` answers, the ticket gets a tab and closes, and `lsof` prints
nothing.

Result: ______

## Check 1: end to end

Purpose: a run placed on `HOST` goes through signing, review and close.

Before: the hub's config has `[machine]`, `[hub]` and the `[[hosts]]` entry of `HOST`
([hub.md](hub.md#set-up-the-hub)).

On the hub:

```sh
"$FLEET" daemon restart
"$FLEET" hosts bootstrap HOST
"$FLEET" hosts doctor HOST
"$FLEET" hosts ls
```

Set `requires.hosts = ["HOST"]` in `SIDE`'s `.fleet.toml`, then, in its repository:

```sh
"$FLEET" spawn TICKET --brief brief.md
"$FLEET" ls --json | jq '.[].placed_on'
gh pr view N --json commits
```

On `HOST`, in the run's worktree:

```sh
git log --format=%G? -1
```

After the review, on the hub:

```sh
"$FLEET" review ls
ls "$("$FLEET" dir TICKET)"
"$FLEET" ls
"$FLEET" close TICKET --verdict pass
"$FLEET" stats
```

Must be seen: `hosts ls` shows `up`; `placed_on` is `HOST`; the commit is signed (`G`); the
review queue has the item; `report.md` is in the hub's run directory; `ls` shows a reviewer run;
`stats` shows the run's tokens after the close.

S1 recheck, while the run is open and with nobody typing:

```sh
"$FLEET" focus TICKET
```

Must be seen: the host and the tab label are printed. Note whether the app switched.

Result: ______

App switched on focus: ______

## Check 2: not allowed

Purpose: the hub and the host each refuse a project they must not take.

Part 1. Set `requires.not_hosts = ["HOST"]` for the project, then on the hub:

```sh
"$FLEET" spawn TICKET --host HOST --brief brief.md
```

Must be seen: the spawn is refused (`HOST is excluded by requires.not_hosts`).

Part 2, the host's own check. Remove `not_hosts`. Pick a project that the `[hub] accept` on
`HOST` does not match. List it in the hub's `[[hosts]]` `accept` and in its `requires.hosts`, run
`"$FLEET" daemon restart` on the hub, and spawn a throwaway ticket. Do not bootstrap `HOST` again
during this check: it copies the hub's `accept`. On `HOST`:

```sh
rg "does not accept" "$LOG"
```

Must be seen: the launch fails and `HOST`'s log has `does not accept`. Revert the config and
restart the hub.

Result: ______

## Check 3: bad peers

Purpose: a wrong key, a wrong node and a wrong listen address never get a run.

Do each change on its own, then restore it and restart before the next one:

- (a) on `HOST`, point `[hub] key_ref` at another 1Password item;
- (b) on the hub, set a wrong `tailnet` in the `[[hosts]]` entry of `HOST`;
- (c) on the hub, set `[hub] bind = "0.0.0.0"`.

After each change, on the machine that changed:

```sh
"$FLEET" daemon restart
```

Then, on the hub:

```sh
rg "refused|not a Tailscale address|link cannot listen" "$LOG"
"$FLEET" events --all --last 20
"$FLEET" hosts ls
```

Must be seen: (a) and (b) log `link handshake refused`; (c) logs `link cannot listen`; no new
event, no `up` state and no placement.

Result (a): ______

Result (b): ______

Result (c): ______

## Check 4: hub away

Purpose: a worker keeps working and its signals arrive once, in order.

With a run of `TICKET` busy on `HOST` (its brief asks for at least 3 notes, about 3 minutes
apart, with `fleet set working "note N"`), on the hub:

```sh
launchctl bootout gui/$(id -u)/dev.mise.fleetd
sleep 600
mise bootstrap services apply --yes
"$FLEET" events --all --last 100
```

Must be seen: each note once, in the order the worker set them.

Result: ______

## Check 5: host away

Purpose: a lost host shows `down`, raises one notice and its run can move.

On the hub set `[hub] strand_after = "5m"` and run `"$FLEET" daemon restart`. With a run open on
`HOST`, stop fleetd on `HOST` (a plain kill is restarted by launchd):

```sh
launchctl bootout gui/$(id -u)/dev.mise.fleetd
```

On the hub:

```sh
"$FLEET" hosts ls
"$FLEET" events --all --last 20
"$FLEET" relaunch --help
```

Must be seen: `down` within 2 minutes; after 5 more minutes one notice that starts with
`host_stranded`.

Moving the run needs `--host` on `relaunch`. If `relaunch --help` does not list it, this build
cannot move the run: record that and skip to the start of `HOST`. If it does:

```sh
"$FLEET" relaunch TICKET --host local
"$FLEET" get TICKET
```

Start `HOST` again:

```sh
mise bootstrap services apply --yes
```

Must be seen: `launch_n` is one higher than before; the old tab on `HOST` closes and its worktree
stays; only one tab of the run is open.

Remove `strand_after` and restart the hub.

Result: ______

## Check 6: version skew

Purpose: a host with another link version shows `skewed` and comes back without losing its tab.

In a throwaway worktree of this repository set `LINK_VERSION` to `(0, 9)` in
`crates/fleet-orchestrator/src/link/wire.rs` and build it. With a run open on `HOST`, copy its
`fleet` and `fleetd` over the installed ones on `HOST` as in "Before you start", step 4 (back up
to another directory), and run `"$FLEET" daemon restart`. On the hub:

```sh
"$FLEET" hosts ls
"$FLEET" events --all --last 20
```

Must be seen: `skewed`, with one notice.

`hosts upgrade` does not replace a version that mise has already installed. So on `HOST` copy the
saved binaries back first. Then, on the hub:

```sh
"$FLEET" hosts upgrade HOST --to VERSION
"$FLEET" hosts ls
```

`VERSION` is the released version that `HOST`'s mise config pins.

Must be seen: `up` again, and the worker tab has the same id.

Result: ______

## After

Record the results above with neutral host names. Restore the saved binaries if the release
candidate must not stay.
