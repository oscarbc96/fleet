# M4 acceptance: manual checklist

Run this on the pilot day. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m4`) covers the same paths against fakes; this
list covers what fakes cannot: a real opencode, a real network and the owner's real bash home.

- [ ] `fleet doctor` all ok on the Mac (opencode, seed, plugin, op).
- [ ] One real opencode ticket on a side project from spawn to close: plugin status in the tab label, a `fleet say` delivered, tokens booked.
- [ ] Pull the network for 2 minutes during an opencode round: no stall, no round counted, run continues.
- [ ] `fleet top`, `fleet health`, `fleet stats` match what bash showed for the same projects.
- [ ] `fleet import --dry-run` on the real bash home reviewed line by line with the owner.
- [ ] `fleet manage --all` opens a manager for a project with open runs and no manager.
- [ ] Battery: unplug under 20 % (or a fake `pmset` through `FLEET_PMSET_BIN`): spawns queue, plug in: they start.
