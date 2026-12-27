# M5a acceptance: manual checklist

Run this on the pilot day. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m5a`) covers the same paths against fakes; this
list covers what fakes cannot: a real GitHub, real reviewers and a real upgrade.

- [x] A real `side` project ticket labelled `fleet:exec=light` spawns light; `--explain exec` names the ticket layer; a widening label is refused.
- [ ] On a real side project PR: a trusted change request leads to one fix round; the worker pushes and replies with the marker.
- [ ] An untrusted comment becomes an owner review item; `fleet review yes` sends it.
- [ ] With `pr.approvals = 1`, merge waits for the approval, then merges on green.
- [ ] After upgrade, `fleet doctor` lists every project with an empty `secrets_allow`; each gets explicit prefixes; runs open at upgrade keep working until relaunched.

## Results, 2026-12-27 (v0.6.6)

Run against an isolated fleetd (its own state, config and log dirs) on a private test repo, with
small Claude workers.

- Item 1, 27 Dec, v0.6.6: a ticket labelled `fleet:exec=light` spawned light, `--explain exec`
  named the ticket layer, and a label widening `light` to `local` was refused.
