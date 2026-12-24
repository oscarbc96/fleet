# M6a acceptance: hub mode checklist

Run by the owner on two real Macs: the hub and one worker host. The scripted tests cover the same
paths against fakes; this list covers what they cannot: a real tailnet, real Rex, real `op` and a
real GitHub. Setup of both sides is in [hub.md](hub.md).

Placeholders: `HOST` is the worker host's `name` in the hub's `[[hosts]]`, `SIDE` is a side
project that the `accept` lists match, `TICKET` is a throwaway ticket of that project.

## Before you start

`HOST` is either new (no fleet, no fleetd, no database) or one that already runs fleet. Both need
`mise` and the tools of [hub.md](hub.md). Both Macs must have the same CPU architecture, because
`HOST` gets the binaries built on the hub.

1. Back up the hub, and `HOST` if it already runs fleet. A new `HOST` has nothing to back up.
   Each run makes a new directory; never write into an earlier one.

   ```sh
   B="$(mktemp -d "$HOME/fleet-backup-XXXXXX")"
   echo "$B"
   launchctl bootout gui/$(id -u)/dev.mise.fleetd
   cp -p "$HOME/Library/Application Support/fleet/"fleet.db* "$B/"
   cp -p ~/.config/fleet/config.toml "$B/fleet-config.toml"
   cp -p ~/.config/mise/config.toml "$B/mise-config.toml"
   mise bootstrap services apply --yes
   ```

2. Put the release candidate in its own mise install directory, on the hub and on `HOST`. The
   directory of the old version stays as it is. On the hub, in the checkout of the candidate:

   ```sh
   cargo build --release
   SRC="$PWD/target/release"
   ```

   Copy the binaries to `HOST` (`scp`, or any other way):

   ```sh
   ssh HOST mkdir -p fleet-candidate
   scp target/release/fleet target/release/fleetd HOST:fleet-candidate/
   ```

   On `HOST`:

   ```sh
   SRC="$HOME/fleet-candidate"
   ```

   Then on both:

   ```sh
   VERSION="$("$SRC/fleet" --version | awk '{print $2}')"
   echo "$VERSION"
   test "$VERSION" = 0.6.0 && echo "version ok" || echo "wrong version: stop"
   mise ls --installed github:oscarbc96/fleet
   ```

   It must print `version ok`: `VERSION` is the release being tried, `0.6.0`. A candidate built
   before the version bump still says `0.5.3`, and the list below does not catch that on a machine
   without 0.5.3. `VERSION` also must not be in that list: the candidate needs a version of its
   own. If either check fails, stop. If both pass, on both:

   ```sh
   dir="$HOME/.local/share/mise/installs/github-oscarbc96-fleet/$VERSION"
   mkdir -p "$dir"
   cp "$SRC/fleet" "$SRC/fleetd" "$dir/"
   ln -s fleet "$dir/fleet-next"
   m="$HOME/.local/share/mise/installs/.mise-installs.toml"
   grep -q github-oscarbc96-fleet "$m" 2>/dev/null || printf '\n[github-oscarbc96-fleet]\nshort = "github:oscarbc96/fleet"\nfull = "github:oscarbc96/fleet"\nexplicit_backend = true\n' >> "$m"
   mise reshim
   ```

   The entry in `.mise-installs.toml` is needed on a Mac that never had fleet: without it
   `mise reshim` makes no `fleet` or `fleetd` shim for a hand-made directory. This was tried with
   mise 2026.12.11.

3. On the hub, pin the candidate: in `~/.config/mise/config.toml` set the version of
   `"github:oscarbc96/fleet"` to the value of `VERSION`. Then:

   ```sh
   mise install github:oscarbc96/fleet
   mise bootstrap services apply --yes
   FLEET="$(mise which fleet)"
   "$FLEET" daemon restart
   "$FLEET" --version
   ```

   `mise install` must say `already installed`, and `--version` must print `VERSION`. Do not pin or
   start anything on `HOST` by hand: `hosts bootstrap` in check 1 does it.

4. Call fleet by the full path that `mise which fleet` prints, because another `fleet` may come
   first on `PATH`. Set `FLEET` again in each new shell:

   ```sh
   FLEET="$(mise which fleet)"
   ```

The fleetd log of each machine is `~/Library/Application Support/fleet/fleetd.log`. Call it
`LOG` below:

```sh
LOG="$HOME/Library/Application Support/fleet/fleetd.log"
```

Replace a binary that may be running only by rename, never by `cp` over it: on Apple silicon the
overwritten program is killed.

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
([hub.md](hub.md#set-up-the-hub)). If `HOST` already runs fleet, it has no open runs: on `HOST`, run
`fleet ls` and finish every run it shows, or close it with `fleet close <ticket>`. A worker host does
not work on its own runs any more.

On the hub:

```sh
"$FLEET" daemon restart
"$FLEET" hosts bootstrap HOST
"$FLEET" hosts doctor HOST
"$FLEET" hosts ls
```

On `HOST`, set `FLEET` now that the bootstrap has pinned the candidate:

```sh
FLEET="$(mise which fleet)"
"$FLEET" --version
```

It must print `VERSION`.

Set `requires.hosts = ["HOST"]` in `SIDE`'s `.fleet.toml`, then on the hub, in its repository:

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
`"$FLEET" daemon restart` on the hub, and spawn a throwaway ticket. `HOST` keeps its own
`accept`: a new `hosts bootstrap` would not copy the hub's change, it would stop because the
`[hub]` on `HOST` differs. On `HOST`:

```sh
grep "does not accept" "$LOG"
```

Must be seen: the launch fails and `HOST`'s log has `does not accept`. Close the ticket, revert
the config and restart the hub.

Result: ______

## Check 3: bad peers

Purpose: a wrong key, a wrong node and a wrong listen address never get a run.

Keep `requires.hosts = ["HOST"]` for `SIDE`. Do each change on its own:

- (a) on `HOST`, point `[hub] key_ref` at another 1Password item;
- (b) on the hub, set a wrong `tailnet` in the `[[hosts]]` entry of `HOST`;
- (c) on the hub, set `[hub] bind = "0.0.0.0"`.

For each, after the edit, first mark where the hub's log ends. On the hub:

```sh
seen=$(wc -l < "$LOG")
```

Then restart fleetd on the machine that changed:

```sh
"$FLEET" daemon restart
```

Then run this on the hub. The one `sleep 90` covers both waits: the host may take up to 60 seconds
to dial again, and an earlier `up` must be gone. After it, the commands spawn a ticket that must
stay waiting and read only the new log lines:

```sh
sleep 90
"$FLEET" spawn TICKET --brief brief.md
tail -n "+$((seen + 1))" "$LOG" | grep -E "link handshake refused|link cannot listen"
"$FLEET" events --last 20
"$FLEET" hosts ls
"$FLEET" ls --json | jq '.[] | select(.ticket == "TICKET") | {state, placed_on, waiting_reason}'
```

Must be seen: (a) and (b) log `link handshake refused`; (c) logs `link cannot listen`; `hosts ls`
does not show `up`; the ticket stays `queued`, with no `placed_on` and a `waiting_reason` that
names `HOST`; no new event says it started.

Then, before you undo the change:

```sh
"$FLEET" close TICKET --verdict abandoned
```

Restore the config and restart the same machine before the next case.

Result (a): ______

Result (b): ______

Result (c): ______

## Check 4: hub away

Purpose: a worker keeps working and its signals arrive once, in order.

Spawn `TICKET` so that it runs on `HOST`. Its brief tells the worker to send 3 questions with
different texts, about 3 minutes apart, and to keep working after each: `fleet ask "note 1"`,
`fleet ask "note 2"`, `fleet ask "note 3"`. Each new question text makes its own `BLOCKED` event.
(`fleet set working "note"` writes no event on a working run, so it cannot show this.) Right after
the worker starts, on the hub:

```sh
launchctl bootout gui/$(id -u)/dev.mise.fleetd
sleep 600
mise bootstrap services apply --yes
sleep 90
"$FLEET" events --last 100
```

Must be seen: `BLOCKED TICKET note 1`, `BLOCKED TICKET note 2` and `BLOCKED TICKET note 3`, each
once, in this order.

Result: ______

## Check 5: host away

Purpose: a lost host shows `down`, raises one notice and its run can move.

On the hub set `[hub] strand_after = "5m"` and run `"$FLEET" daemon restart`. Set
`requires.hosts = ["HOST", "local"]` in `SIDE`'s `.fleet.toml`: the move to the hub is refused
with `HOST` alone. Let the brief tell the worker to commit and push its branch: a branch that was
never pushed cannot move.

```sh
"$FLEET" spawn TICKET --brief brief.md
"$FLEET" ls --json | jq '.[] | select(.ticket == "TICKET") | .placed_on'
```

Must be seen: `HOST`. After the worker has pushed, stop fleetd on `HOST` (a plain kill is
restarted by launchd):

```sh
launchctl bootout gui/$(id -u)/dev.mise.fleetd
```

On the hub:

```sh
sleep 150
"$FLEET" hosts ls
sleep 330
"$FLEET" events --last 20
"$FLEET" relaunch --help
```

Must be seen: `down` at the first `hosts ls` (if it still shows `stale`, wait 30 seconds and look
again); at the end one notice line that contains `host_stranded`.

Moving the run needs `--host` on `relaunch`. If `relaunch --help` does not list it, this build
cannot move the run: record that and skip to the start of `HOST`. If it does, on the hub, in the
repository of `SIDE` (`get` takes the project from the current directory):

```sh
"$FLEET" get TICKET
"$FLEET" relaunch TICKET --host local
"$FLEET" get TICKET
```

Must be seen: the command prints `unpushed work on HOST stays there:` with the directory on `HOST`,
and `launch_n` is one higher than before.

Start `HOST` again:

```sh
mise bootstrap services apply --yes
```

Must be seen: the old tab on `HOST` closes and its worktree stays; only one tab of the run is
open.

Remove `strand_after`, set `requires.hosts` back to `["HOST"]` (check 6 needs the run on `HOST`;
"After" removes it) and restart the hub. The run now stays on the hub: once its branch is pushed,
`"$FLEET" relaunch TICKET --host HOST` takes it back.

Result: ______

## Check 6: version skew

Purpose: a host with another link version shows `skewed` and comes back without losing its tab.

On the hub, in a throwaway worktree of the candidate, set `LINK_VERSION` to `(0, 9)` in
`crates/fleet-orchestrator/src/link/wire.rs`, run `cargo build --release` and copy the two
binaries to `fleet-skew/` on `HOST`, as in "Before you start", step 2. With a run of `TICKET` open
on `HOST`, note its tab on the hub, in the repository of `SIDE`, not in the throwaway worktree
(`get` takes the project from the current directory):

```sh
"$FLEET" get TICKET | jq -r .window_id
```

On `HOST`, swap the binaries by rename and restart (`VERSION` as in "Before you start"):

```sh
dir="$HOME/.local/share/mise/installs/github-oscarbc96-fleet/$VERSION"
for b in fleet fleetd; do cp "$HOME/fleet-skew/$b" "$dir/$b.new" && mv -f "$dir/$b.new" "$dir/$b"; done
"$(mise which fleet)" daemon restart
```

On the hub:

```sh
sleep 15
"$FLEET" hosts ls
"$FLEET" events --all --last 20
```

The host has to dial again before it shows as skewed. Must be seen: `skewed`, with one notice.

`hosts upgrade` does not replace a version that mise has already installed. So put the candidate
binaries back first, again by rename. On `HOST`:

```sh
for b in fleet fleetd; do cp "$HOME/fleet-candidate/$b" "$dir/$b.new" && mv -f "$dir/$b.new" "$dir/$b"; done
```

Then, on the hub, in the repository of `SIDE`, with `VERSION` the candidate's own version (the
upgrade waits for a beat with exactly this version and refuses a lower one):

```sh
"$FLEET" hosts upgrade HOST --to "$VERSION"
"$FLEET" hosts ls
"$FLEET" get TICKET | jq -r .window_id
```

Must be seen: `up` again, and the same `window_id` as before the swap.

Result: ______

## After

Record the results above with neutral host names.

Remove `requires.hosts` from `SIDE`'s `.fleet.toml`, whether you keep the release or go back.

To keep the release: once it is out under the same version number, mise still sees the hand-made
directory. On each machine set `VERSION` again and replace it:

```sh
VERSION=0.6.0
mise uninstall github:oscarbc96/fleet@"$VERSION"
mise install github:oscarbc96/fleet
"$(mise which fleet)" daemon restart
```

To go back to the old version, on each machine that has a backup, follow the order of
[Upgrading to 0.6.0](../README.md#upgrading-to-060). An older build refuses the upgraded database
and the hub mode keys, so restoring the binaries alone is not enough. `B` is the backup directory
of step 1.

First empty `HOST`, because the restored database does not know its workers and gives their run
numbers out again. On the hub, run `"$(mise which fleet)" hosts drain HOST`, then
`"$(mise which fleet)" close <ticket>`, in the repository of each run's project, for every run
that `"$(mise which fleet)" ls` shows with `@HOST`. Then stop the hub's `fleetd` with the command of step 2. Only after that, go through steps
1 to 6 on each machine that has a backup, or the last paragraph of this section on a `HOST` that
was new. On `HOST`, close any worker tab left in Rex once its `fleetd` is stopped.
Do not log out or restart these Macs until you are done, because that can start `fleetd` again.

1. Remove the `[machine]` and `[hub]` tables from the fleet config, and the `role`, `tailnet`,
   `key_ref`, `key_ref_next` and `accept` keys from its `[[hosts]]` entries (or copy
   `"$B/fleet-config.toml"` back). `requires.hosts` must be gone from `SIDE`'s `.fleet.toml` too.
2. `launchctl bootout gui/$(id -u)/dev.mise.fleetd`
3. In `~/Library/Application Support/fleet`, first check that the copy for step 4 exists. It is
   named after the schema of the old version: `fleet.db.v7.bak` from 0.5.0, `fleet.db.v8.bak` from
   0.5.1 to 0.5.3. Then move `fleet.db`, `fleet.db-wal` and `fleet.db-shm` (those that exist) into
   a new directory. Delete nothing.

   ```sh
   cd "$HOME/Library/Application Support/fleet"
   old="$(mktemp -d "$PWD/before-downgrade-XXXXXX")"
   for f in fleet.db fleet.db-wal fleet.db-shm; do [ ! -e "$f" ] || mv "$f" "$old/"; done
   ```

4. There, copy that file to `fleet.db`. If it is missing, copy `"$B/fleet.db"` and, if present,
   `"$B/fleet.db-wal"` back together instead. Changes made since the upgrade are lost.
5. Put the old version back: copy `"$B/mise-config.toml"` to `~/.config/mise/config.toml`, then
   `mise install`.
6. `mise bootstrap services apply --yes`

A `HOST` that was new has no old version. Stop its `fleetd` with the command of step 2, then
close any worker tab left in Rex, then move its state directory to a new name:

```sh
mv "$HOME/Library/Application Support/fleet" "$HOME/Library/Application Support/fleet.$(date +%Y%m%d-%H%M%S)"
```

Uninstall the service with `mise bootstrap services remove fleetd`, then remove the fleet tool
and the `fleetd` service from its mise config.
