# Cutover from the bash fleet

A runbook for the day the owner switches from the bash fleet to fleet. Steps 1 to 7 are safe to
repeat. Do them in one sitting, with the owner present for step 3.

Installing 0.5.1 is itself the name switch. The mise shim directory comes before `~/.local/bin`
on the owner's `PATH`, so the moment the mise shim `fleet` is 0.5.1, every `fleet ...` call from a
bash manager, skill or worker reaches the Rust CLI. For that reason the install is step 4, after
the watchers are stopped and the bash state is imported-ready, and not before.

Before you start:

- The release is published, but the global mise config (`~/.config/mise/config.toml`) still pins
  `"github:oscarbc96/fleet"` to the `0.3.x` version. Keep it there until step 4, so live bash
  managers and workers keep reaching the bash `fleet`.
- The pilot checklist in [acceptance-m4.md](acceptance-m4.md) is ticked.
- The owner knows the cutover starts now and the managers have stopped spawning new work.

Below, `~/.claude/fleet` is the bash home and `<state dir>` is `~/Library/Application Support/fleet`.

## 1. Snapshot

    mkdir -p ~/.claude/fleet/backup-m4
    rsync -a --exclude 'runs/*/*/data' --exclude backup-m4 --exclude archive \
      ~/.claude/fleet/ ~/.claude/fleet/backup-m4/bash-home-$(date +%F)/
    cp "<state dir>/fleet.db" ~/.claude/fleet/backup-m4/fleet.db.before-import

Stop `fleetd` first for a clean copy of `fleet.db` (a running daemon keeps recent writes in a
`-wal` file the copy does not include), or use the nightly `<state dir>/fleet.db.bak` instead.
The `runs/` copy is what rollback restores adopted run dirs from, so do not skip it.

## 2. Stop the bash watchers (adopt)

With the bash `fleet` still first on `PATH`, run `fleet adopt` in each bash project root that has
open runs. It stops that project's `fleet watch`. Then check that none is left:

    pgrep -fl 'fleet watch'

It must print nothing. If the old supervisor is loaded, unload it now so it cannot restart a
watcher:

    launchctl print gui/$(id -u)/io.fleet.supervise
    launchctl bootout gui/$(id -u)/io.fleet.supervise     # only if the print succeeded

and move its plist out of `~/Library/LaunchAgents`.

## 3. Free the bash name

Keep the bash script under a second name, so rollback and the old helper scripts can still call it:

    readlink ~/.local/bin/fleet           # confirm it points at the bash script
    mv ~/.claude/fleet/bin/fleet ~/.claude/fleet/bin/fleet-bash
    rm ~/.local/bin/fleet
    ln -s ~/.claude/fleet/bin/fleet-bash ~/.local/bin/fleet-bash

## 4. Install 0.5.1 (the name switch)

Replace the whole `"github:oscarbc96/fleet"` line of `~/.config/mise/config.toml`, and the
service's `FLEET_BIN`, with the 0.5.1 ones in [install.md](install.md) (not just the version), then:

    mise install
    mise bootstrap services apply
    hash -r; which -a fleet
    fleet --version

`which -a fleet` must list the mise shim first and `fleet --version` must print `0.5.1`. From now
on every `fleet ...` call, including the ones bash managers and workers make, reaches the Rust CLI.
Bash helper scripts that call `$BIN/fleet` (the auto start inside bash `watch`) are no longer run
by anything.

## 5. Import

    fleet daemon status
    fleet import --dry-run > ~/.claude/fleet/backup-m4/import-plan.txt

Review the plan with the owner, line by line: the run, review and outcome counts, every `skip`,
every `exists ... keys differ` and every `not imported`. Then:

    fleet import
    fleet import            # prints "nothing new"
    fleet ls
    fleet review ls

The open runs and the pending review items must match the plan. If the import wrote global
config, restart fleetd (`fleet daemon restart`). See [import.md](import.md) for the mapping.

## 6. Global notes

Update the owner's `~/.claude/CLAUDE.md` (keep a copy in `backup-m4`) so it names the new
commands: `fleet manage [dir]`, `fleet capacity`, `fleet review ls`, the rendered queue at
`<state dir>/REVIEW.md`. Set `auto_manage.command` if the owner wants a non-default manager
command.

## 7. Verify

    fleet doctor            # all ok
    fleet health            # each live imported worker shows a recent signal
    fleet manage <dir>      # a manager attaches
    fleet top               # MANAGERS shows it up

Then add a line to `~/.claude/fleet/FROZEN.md`: `bash fleet retired <date>: fleet-bash kept for
rollback`.

## 8. Rollback (only if step 7 fails)

The import itself never writes bash files. After it, fleetd owns the adopted run dirs under the
bash home: inbox, status, meta, logs, and the data cleanup on close. The rest of the bash tree is
never written. So rollback restores the adopted run dirs from the step 1 snapshot; edits fleetd
made to them since the cutover are lost.

1. Stop fleetd. It runs as a mise user service, so stop the service, not the process:

       launchctl bootout gui/$(id -u)/dev.mise.fleetd

   The label is `dev.mise.fleetd` for the mise user service. If yours differs, find it with
   `launchctl list | grep -i fleetd` or the `Label` key of the plist in `~/Library/LaunchAgents`.
2. Put the previous 0.3.x `"github:oscarbc96/fleet"` line and the service's `FLEET_BIN` back in
   `~/.config/mise/config.toml` (the whole lines, not just the version), then remove 0.5.1 so the
   mise shim `fleet` goes away (0.3.x ships no `fleet` binary):

       mise uninstall github:oscarbc96/fleet@0.5.1
       mise install
       mise reshim
3. Restore the bash name:

       mv ~/.claude/fleet/bin/fleet-bash ~/.claude/fleet/bin/fleet
       rm -f ~/.local/bin/fleet-bash
       ln -sf ~/.claude/fleet/bin/fleet ~/.local/bin/fleet
       hash -r; which -a fleet

   `which -a fleet` must list `~/.local/bin/fleet` first, and `fleet` must print the bash usage.
   If not, stop and fix `PATH` before going on.
4. Restore the adopted run dirs from the step 1 snapshot:

       rsync -a ~/.claude/fleet/backup-m4/bash-home-<date>/runs/ ~/.claude/fleet/runs/

5. Restore `~/.claude/CLAUDE.md` and any bash skills from `backup-m4`.
6. Start the bash watchers with the bash binary, never the Rust CLI (it has no `watch`):

       ~/.claude/fleet/bin/fleet watch

   once per project from its manager, or `fleet-bash watch` if the bash name is not restored.
7. To drop the imported data too, follow the rollback section of [import.md](import.md).
