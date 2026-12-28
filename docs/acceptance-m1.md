# M1 acceptance: manual checklist

Run this on one real personal side project, with the bash fleet still running for your other
projects. The scripted end to end test (`cargo nextest run -p fleet-orchestrator --test
e2e_acceptance`) covers the same path against fakes; this list covers what fakes cannot: a real
Rex, a real Claude, a real forge.

- [x] Install: `mise use -g github:oscarbc96/fleet` (after the first release), or
  `install -m 755 target/release/{fleet,fleetd} ~/.local/bin/`. Add the
  `[bootstrap.services.fleetd]` block from `docs/install.md`, run `mise bootstrap services apply`,
  then check that `fleet ls` answers.
- [ ] In the side project run `fleet adopt`. Then `fleet ls` (bash) shows that project's
  watcher gone; the other bash projects are untouched.
- [x] Put a ticket file in `.fleet/tickets/` and run `fleet spawn <ID> --worktree fleet/<ID>`.
  A Rex tab opens with the label `<ID> running ...`. In the tab, ask the worker to run
  `op item list`: it is blocked by `fleet-guard`.
- [x] The worker runs `fleet lock cargo build` (exec level local): it takes a bash buildlock slot
  (`cat ~/.cache/buildlock.d*/cmd`).
- [x] Mid-run, `fleet daemon restart` (or `kill -9` fleetd: the mise service restarts it).
  The same tab is reattached and no second tab opens.
- [x] Stop fleetd. In the worker tab run `$FLEET_BIN set working "offline"`: it exits 0 and prints
  `fleetd down: saved to spool`. Start fleetd: `fleet ls` shows the state and the spool file
  is gone.
- [x] The worker finishes with a report and `set review`: a reviewer tab opens and the reviewer
  gives a verdict. The manager session running `fleet events --project <p> --follow` under
  Monitor sees `REVIEW_DONE`.
- [ ] Kill a worker process by hand on a second ticket: one desktop notification `NEEDS_OWNER`
  with the ticket id arrives, and only one.
- [x] `fleet close <ID> --verdict pass`: the outcome has tokens (`fleet ls --all --json` or
  `fleet stats --json` show them; the close event carries only the verdict; no sqlite3 CLI
  needed).
- [x] `fleet dash` shows the run moving through RUNNING, NEEDS YOU and closed; enter jumps to
  the tab.
- [x] On a second ticket with a real draft PR, push a commit that fails CI. Within a minute or two
  the worker tab gets `CI is red ... <run dir>/ci-failure.md` and the dash CHECKS column says `red`.
  After the fix push it says `green`. With `merge = "on_green"` in the project config and a pass
  verdict, fleetd merges the PR and the run closes.

## Results, 2026-12-27 (v0.6.6)

Run against an isolated fleetd (its own state, config and log dirs) on a private test repo, with
small Claude workers.

- Item 3, 27 Dec, v0.6.6: tab `L-2 running ...` opened; `op item list` was blocked by
  `fleet-guard`. Deviation: spawned without `--worktree`, because a new Claude trust dialog stopped
  the worktree spawn (fix in #144, seen working in v0.6.7, below).
- Item 4, 27 Dec, v0.6.6: `~/.cache/buildlock.d/cmd` read `cargo build` while the worker ran it.
- Item 9, 27 Dec, v0.6.6: after `close --verdict pass`, tokens showed in `ls --all --json` and
  `stats --json`. Deviation: the PR was still open at close and was merged right after.
- Item 10, 27 Dec, v0.6.6: the dash showed a run in RUNNING, then NEEDS YOU, then in outcomes after
  close; enter jumped to the worker tab.
- Item 11, 27 Dec, v0.6.6: real CI failed, the worker was told and dash said `red`; after the fix it
  said `green` and fleetd merged and closed the run. Deviation: the green came from a commit status
  posted by hand, because GitHub Actions could not run in the test repo.

## Results, 2026-12-28 (v0.6.7)

Run against an isolated fleetd on a private throwaway repository, with small Claude workers.

- Item 3, 28 Dec, v0.6.7: `spawn --worktree` on a repo Claude did not trust yet opened the tab,
  fleetd accepted the trust dialog, and `op item list` was blocked by `fleet-guard`.
- Item 6, 28 Dec, v0.6.7: with fleetd stopped by SIGTERM, `fleet ls` showed a read-only view and
  `set working "offline"` went to the spool. After the start, fleetd replayed 2 entries, the spool
  file was gone and the run kept the same tab. Deviations: fleetd was started by hand, not by the
  service, and `fleet ls` showed `running` with the old question, not the `offline` note.

## Results from everyday use, 2026-12-22 to 2026-12-26

Seen on the owner's own fleetd during normal work, not in a run made for this list.

- Item 1, 26 Dec, v0.6.2: the service ran from the mise install and `fleet ls` answered. Deviation:
  the install steps were not run again.
- Item 5, 24 and 26 Dec, version not recorded for 24 Dec, v0.6.2 on 26 Dec: after fleetd restarts,
  runs kept the same tab and no second tab opened.
- Item 6, 22 Dec, version not recorded: a worker tab printed `fleetd down: saved to spool`; fleetd
  later replayed it and the spool was gone. Deviation: the `fleet ls` state was not recorded
  (it was in the v0.6.7 run above).
- Item 7, 25 Dec, version not recorded: the manager session saw `REVIEW_DONE`, fail and then pass.
