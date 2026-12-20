# M3 acceptance: manual checklist

Run this on one personal side project. Use no employer project. The scripted end to end test
(`cargo nextest run -p fleet-orchestrator --test e2e_m3`) covers the same paths against fakes
(a GitHub issues fake, a fake Rex, a fake `op`, a fake ntfy server); this list covers what fakes
cannot: real services, a real Rex and a real vault.

- [ ] `fleet-next init --auto` picks the backend per the `[orgs]` rule. A public repo whose rule
  says `if_public = "local"` gets the local backend.
- [ ] A GitHub issue labelled `fleet` shows in `fleet-next tracker status` within one poll. With
  auto start on, it spawns with the templated brief, and the issue gets the label
  `status:in-progress`.
- [ ] Jira and Linear: `ticket new`, `ticket status`, `ticket comment` and `ticket ready` work
  against a sandbox project. A transition that does not exist prints the available ones. The
  contract tests cover this with mocked HTTP; the live smoke is a follow-up.
- [ ] Close a run with `--verdict pass` and a merged PR: the issue closes, `REVIEW.md` shows the
  FYI item, and `review seen --all` clears it.
- [ ] `review changes` from the dash (`c`) gives the manager a `CHANGES` event.
- [ ] ntfy: `notify test --ntfy` arrives. A `NEEDS_OWNER` arrives with high priority. The 21st
  alert within an hour is held, and one summary arrives.
- [ ] Lock 1Password: one notification arrives and tracker sync pauses. Unlock it: sync resumes
  (the locked answer is cached for up to 60 s).
- [ ] `fleet-next setup rex`, then `rex config reload`: the Rex palette shows the fleet actions,
  "needs you" jumps to the tab, and `setup rex --remove` takes them away.
- [ ] In the dash on a live run: `:` palette, `s`, `r`, `x`, `/` and `tab` work.
- [ ] With `auto_manage.enabled = true` (needs a configured Rex session), the manager tab closed
  for 10 minutes and a judgment event waiting: one alert, one review item and one manager tab.
  No second tab opens for at least 60 minutes.
