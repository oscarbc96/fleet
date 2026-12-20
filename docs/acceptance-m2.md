# M2 acceptance: manual checklist

Run this on one personal side project with a real host. Use no employer project, and set the host
rules (`requires.not_hosts`) so that such projects can never reach the host. The scripted end to
end test (`cargo nextest run -p fleet-orchestrator --test e2e_m2`) covers the same paths against
fakes; this list covers what fakes cannot: a real Rex, a real host, a real battery.

- [x] Add a `[[hosts]]` entry for the VM to the global config (see `docs/hosts.md`).
  `fleet-next vm doctor` prints `ok` on every line.
- [x] In a project with `exec = "remote:<host>"`, spawn a ticket. In the tab the worker runs
  `vm sync` and `vm run -- cargo nextest run`; exit code and output match a local run. `cargo
  test` typed directly is blocked with the vm hint.
- [x] In a project with `requires.not_hosts` naming the host, `spawn --exec remote:<host>` and
  `vm run` from its checkout are both refused.
- [x] The tab badge changes running, blocked, review as hooks fire. The hook also writes
  the badge sequence straight to the claude tty, because Claude Code ignores `terminalSequence`
  on most hooks.
- [x] Leave a worker idle past `liveness.stale_after`: one `NEEDS_OWNER stalled` notification.
  Type in the tab: the dash drops `STALL`.
- [x] Kill a worker process: it relaunches on its own. The fourth kill within an hour gives
  `relaunch_cap`.
- [x] Unplug power with `requires.on_ac = true`: new spawns wait with `waiting: on battery`.
  `fleet-next capacity` shows the battery warning below 20 %.
- [x] Stop Rex on the host (or disconnect it): queued remote runs show `waiting: host <h>
  unreachable`, and nothing starts locally.
- [x] `fleet-next janitor --dry-run --force` lists sizes (without `--force` it does nothing while
  free disk is above the threshold). A real run frees space and logs to
  `~/Library/Logs/fleet-janitor.log`.

## Results, 2026-12-20 (v0.2.0 candidate)

Run against an isolated fleetd (its own state, config and log dirs) on a Mac with one VM host.

- vm doctor: every line ok.
- Remote spawn: `vm sync` and `vm run -- cargo nextest run --test worker` exit 0 with the same
  test count as a local run; a direct `cargo test` was blocked with the vm hint.
- `not_hosts`: spawn refused (`host vm is excluded by requires.not_hosts`), `vm run` exit 2.
- Badge: blocked/question when the worker asked, cleared once `say` answered it, done when it
  set review. Found and fixed during the run: `say` read fleet's own badge records back as the
  program's state.
- Stall: one `NEEDS_OWNER stalled` after 3 min idle, cleared by typing in the tab.
- Kill: launches 2 to 4 relaunched on their own; the fourth kill gave `failed relaunch_cap`.
- Battery: simulated with `FLEET_PMSET_BIN` reporting 15 % on battery: `capacity` warns, spawn
  waits with `waiting: on battery`.
- Host down: a host with an unknown Rex name kept the run queued with `waiting: host ghost
  unreachable`; no tab opened.
- Janitor: the dry run listed a 200 MB `target`; the real run removed it and logged it.
