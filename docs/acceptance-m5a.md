# M5a acceptance: manual checklist

Run this on the pilot day. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m5a`) covers the same paths against fakes; this
list covers what fakes cannot: a real GitHub, real reviewers and a real upgrade.

- [ ] A real `side` project ticket labelled `fleet:exec=light` spawns light; `--explain exec` names the ticket layer; a widening label is refused.
- [ ] On a real side project PR: a trusted change request leads to one fix round; the worker pushes and replies with the marker.
- [ ] An untrusted comment becomes an owner review item; `fleet review yes` sends it.
- [ ] With `pr.approvals = 1`, merge waits for the approval, then merges on green.
- [ ] After upgrade, `fleet doctor` lists every project with an empty `secrets_allow`; each gets explicit prefixes; runs open at upgrade keep working until relaunched.
