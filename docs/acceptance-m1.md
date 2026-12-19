# M1 acceptance: manual checklist

Run this on one real personal side project, with the bash fleet still running for your other
projects. The scripted end to end test (`cargo nextest run -p fleet-orchestrator --test
e2e_acceptance`) covers the same path against fakes; this list covers what fakes cannot: a real
Rex, a real Claude, a real forge.

- [ ] Install: `mise use -g github:oscarbc96/fleet` (after the first release), or
  `install -m 755 target/release/{fleet-next,fleetd} ~/.local/bin/`. Add the
  `[bootstrap.services.fleetd]` block from `docs/install.md`, run `mise bootstrap services apply`,
  then check that `fleet-next ls` answers.
- [ ] In the side project run `fleet-next adopt`. Then `fleet ls` (bash) shows that project's
  watcher gone; the other bash projects are untouched.
- [ ] Put a ticket file in `.fleet/tickets/` and run `fleet-next spawn <ID> --worktree fleet/<ID>`.
  A Rex tab opens with the label `<ID> running ...`. In the tab, ask the worker to run
  `op item list`: it is blocked by `fleet-guard`.
- [ ] The worker runs `fleet lock cargo build` (exec level local): it takes a bash buildlock slot
  (`cat ~/.cache/buildlock.d*/cmd`).
- [ ] Mid-run, `fleet-next daemon restart` (or `kill -9` fleetd: the mise service restarts it).
  The same tab is reattached and no second tab opens.
- [ ] Stop fleetd. In the worker tab run `$FLEET_BIN set working "offline"`: it exits 0 and prints
  `fleetd down: saved to spool`. Start fleetd: `fleet-next ls` shows the state and the spool file
  is gone.
- [ ] The worker finishes with a report and `set review`: a reviewer tab opens and the reviewer
  gives a verdict. The manager session running `fleet-next events --project <p> --follow` under
  Monitor sees `REVIEW_DONE`.
- [ ] Kill a worker process by hand on a second ticket: one desktop notification `NEEDS_OWNER`
  with the ticket id arrives, and only one.
- [ ] `fleet-next close <ID> --verdict pass`: the outcome has tokens (`fleet-next events --project
  <p>` shows the close event with verdict and tokens; no sqlite3 CLI needed).
- [ ] `fleet-next dash` shows the run moving through RUNNING, NEEDS YOU and closed; enter jumps to
  the tab.
- [ ] On a second ticket with a real draft PR, push a commit that fails CI. Within a minute or two
  the worker tab gets `CI is red ... inbox/ci-failure.md` and the dash CHECKS column says `red`.
  After the fix push it says `green`. With `merge = "on_green"` in the project config and a pass
  verdict, fleetd merges the PR and the run closes.
