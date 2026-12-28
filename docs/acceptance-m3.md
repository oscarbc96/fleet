# M3 acceptance: manual checklist

Run this on one personal side project. Use no employer project. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m3`) covers the same paths against fakes
(a GitHub issues fake, a fake Rex, a fake `op`, a fake ntfy server); this list covers what fakes
cannot: real services, a real Rex and a real vault.

- [x] `fleet init --auto` picks the backend per the `[orgs]` rule. A public repo whose rule
  says `if_public = "local"` gets the local backend.
- [x] A GitHub issue labelled `fleet` shows in `fleet tracker status` within one poll. With
  auto start on, it spawns with the templated brief, and the issue gets the label
  `status:in-progress`.
- [ ] Jira and Linear: `ticket new`, `ticket status`, `ticket comment` and `ticket ready` work
  against a sandbox project. A transition that does not exist prints the available ones. The
  contract tests cover this with mocked HTTP; the live smoke is a follow-up.
- [x] Close a run with `--verdict pass` and a merged PR: the issue closes, `REVIEW.md` shows the
  FYI item, and `review seen --all` clears it.
- [x] `review changes` from the dash (`c`) gives the manager a `CHANGES` event.
- [ ] ntfy: `notify test --ntfy` arrives. A `NEEDS_OWNER` arrives with high priority. The 21st
  alert within an hour is held, and one summary arrives.
- [ ] Lock 1Password: one notification arrives and tracker sync pauses. Unlock it: sync resumes
  (the locked answer is cached for up to 60 s).
- [ ] `fleet setup rex`, then `rex config reload`: the Rex palette shows the fleet actions,
  "needs you" jumps to the tab, and `setup rex --remove` takes them away.
- [x] In the dash on a live run: `:` palette, `s`, `r`, `x`, `/` and `tab` work.
- [x] With `auto_manage.enabled = true` (needs a configured Rex session), the manager tab closed
  for 10 minutes and a judgment event waiting: one alert, one review item and one manager tab.
  No second tab opens for at least 60 minutes.

## Results, 2026-12-27 (v0.6.6)

Run against an isolated fleetd (its own state, config and log dirs) on a private test repo, with
small Claude workers.

- Item 1, 27 Dec, v0.6.6: a private repo got the github tracker, a public clone got local.
  Deviation: with an untrusted `mise.toml` in the clone, `gh` fails and a private repo is read as
  public (#146).
- Item 2, 27 Dec, v0.6.6: a labelled issue was picked up, spawned with the templated brief and got
  `status:in-progress`. Deviations: polled every minute; it waited 2 minutes for the one slot; the
  worker then stopped at the new Claude trust dialog (fix in #144, seen working in v0.6.7,
  see the M1 list).
- Item 4, 27 Dec, v0.6.6: close with `pass` on a merged PR closed the issue, added the FYI item, and
  `review seen --all` cleared it. Deviation: seen on a second short run on the already merged PR.
- Item 5, 27 Dec, v0.6.6: `c` with a note in the dash gave the manager a `CHANGES` event.
- Item 9, 27 Dec, v0.6.6: the palette, `s`, `r`, `x`, `/` and `tab` worked. `s` to a busy worker
  saved the message to its inbox.
- Item 10, 27 Dec, v0.6.6: after 10 minutes there was one alert, one review item and one manager
  tab, and no second tab for 60 minutes. Deviation: the desktop banner was not looked at.
