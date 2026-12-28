# Named managers: acceptance checklist

Run by the owner with two real manager tabs in one test repository, on a side project. The scripted
tests cover the same paths against fakes; this list covers what they cannot: a real Rex and real
Claude sessions.

Run the commands from the test repository. `T-1` and `T-2` are throwaway tickets.

- [x] `fleet manage` opens the default manager. `fleet manage --name alpha` opens a second tab,
  `<project>-alpha-manager`, where `echo "$FLEET_MANAGER"` prints `alpha`. Both sessions start a
  follower with `--project`.
- [x] Spawn `T-1` from the default tab and `T-2` from the `alpha` tab, each with a brief that makes
  the worker ask one question first. Each manager gets only its own `BLOCKED`.
- [x] `fleet top` shows both runs, with the manager column: `-` for `T-1`, `alpha` for `T-2`.
  `fleet ls --mine` in the `alpha` tab shows only `T-2`.
- [x] Close the `alpha` tab. Wait a little over a minute, then make the `T-2` worker block again.
  The event shows in the default manager, once.
- [x] `fleet manage --name alpha` again. The new follower does not repeat the event the default
  manager read. The next event of `T-2` shows only in `alpha`.
- [x] `fleet handover T-2 --to default`: the default manager gets one `HANDOVER`, and the next
  event of `T-2` shows only there. Hand it back with `--to alpha`: `alpha` gets one `HANDOVER`.
- [x] Close the `alpha` tab after `alpha` has shown a `BLOCKED` of `T-2`, and do not answer it. Ten
  minutes later, start a new default manager session: `fleet top --all` shows `<project>/alpha` as
  `down`. The session takes `T-2` with `fleet handover T-2 --to default`, gets one `HANDOVER` and
  answers the worker.
- [x] Upgrade from 0.6.0 with a state database whose follower ran without `--project` and had read
  everything. Start the follower again with `--project`: no old event shows, the next one does.

## Results, 2026-12-27 (v0.6.6)

Run against an isolated fleetd (its own state, config and log dirs) on a private test repo, with
small Claude workers.

- Item 1, 27 Dec, v0.6.6: both tabs opened, `alpha` printed its name, both followed with
  `--project`. Deviations: small model, a shorter start prompt and a wrapper command for the
  isolated setup.
- Item 2, 27 Dec, v0.6.6: each manager got only its own `BLOCKED`. Deviations: spawns typed as shell
  lines in the manager tabs, light exec and no `--worktree`.
- Item 3, 27 Dec, v0.6.6: `top` showed `-` and `alpha`; `ls --mine` in `alpha` listed only `T-2`.
- Item 4, 27 Dec, v0.6.6: with `alpha` closed, the event showed once in the default follower.
  Deviation: a plain follower stood in for the default Claude session.
- Item 5, 27 Dec, v0.6.6: the new `alpha` repeated nothing and got the next event alone. Deviation: a
  plain follower stood in for the default Claude session.
- Item 6, 27 Dec, v0.6.6: each handover gave one `HANDOVER` to the new owner. Deviation: a plain
  follower stood in for the default Claude session.
- Item 7, 27 Dec, v0.6.6: `alpha` showed as `down`; a new default session took `T-2`, got one
  `HANDOVER` and answered. Deviations: `alpha` was told not to act, and the new session was given
  the answer and the steps to read.
- Item 8, 27 Dec, v0.6.0 to v0.6.6 release assets: the new follower showed no old event and then the
  next one.
