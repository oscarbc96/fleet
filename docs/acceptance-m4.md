# M4 acceptance: manual checklist

Run this on the pilot day. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m4`) covers the same paths against fakes; this
list covers what fakes cannot: a real opencode, a real network and the owner's real bash home.

- [ ] `fleet doctor` all ok on the Mac (opencode, seed, plugin, op).
- [x] One real opencode ticket on a side project from spawn to close: plugin status in the tab label, a `fleet say` delivered, tokens booked.
- [ ] Pull the network for 2 minutes during an opencode round: no stall, no round counted, run continues.
- [ ] `fleet top`, `fleet health`, `fleet stats` match what bash showed for the same projects.
- [ ] `fleet import --dry-run` on the real bash home reviewed line by line with the owner.
- [x] `fleet manage --all` opens a manager for a project with open runs and no manager.
- [x] Battery: unplug under 20 % (or a fake `pmset` through `FLEET_PMSET_BIN`): spawns queue, plug in: they start.

## Results, 2026-12-27 (v0.6.6)

Run against an isolated fleetd (its own state, config and log dirs) on a private test repo, with
small Claude workers.

- Item 6, 27 Dec, v0.6.6: `manage --all` opened a manager for the project with a blocked run and no
  manager, and nothing on a second call.

## Results, 2026-12-28 (v0.6.7 and v0.6.8)

Run against an isolated fleetd on a private throwaway repository, with small Claude and opencode
workers.

- Item 2, 28 Dec, v0.6.8: an opencode ticket ran from spawn to close without `FLEET_OPENCODE_BIN`.
  The run state was in the tab label and followed the run, up to about 5 s late. A `say` was
  delivered once and acted on, tokens were booked and the run closed with `pass`. Deviations:
  - After Esc twice in the worker tab, the program status showed as `(idle)`. It should have said
    `(interrupted)` (#167). It does not show in the normal flow, because idle lasts under a second.
  - `(retry)`, `(network)` and `(error)` were not tested.
  - Reasoning tokens were not booked.
- Item 7, 28 Dec, v0.6.7: with a fake `pmset` on battery at 15 %, a new run stayed `queued`; on
  power it started. Deviation: the hold came 22 s after the unplug, because the power reading is
  cached for 30 s, and two runs spawned in that time started.
- Messages to busy workers (#153), 28 Dec, v0.6.7: 3 messages, 1 to a Claude worker and 2 to an
  opencode worker, were saved and each delivered once when the worker was idle.

## Results from everyday use, 2026-12-23

- Item 7, 23 Dec, version not recorded: on battery, queued runs waited; on power, they started.
  Deviations: seen in normal use, the battery level was not recorded, and the Mac was probably
  asleep for part of the wait.
