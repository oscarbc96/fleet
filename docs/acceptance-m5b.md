# M5b pilot day checklist

Run by the owner on the real machine.

- [ ] Back up `~/.claude/agents` and `~/.config/opencode/agent`. Run `fleet setup personas --adopt`, move the printed TOML into the global config, then run `fleet setup personas`. `fleet doctor` shows `personas` ok, and a test hand edit shows as a warning.
- [ ] Install the plugin with `/plugin marketplace add oscarbc96/fleet` and `/plugin install fleet@fleet`. Remove the personal `fleet-manager`, `fleet-worker` and `tickets` skills. Doctor `claude-plugin` is ok in every Claude home. A manager session loads the plugin skill.
- [ ] Add the default login as account `a` first: `fleet account add a --runtime claude --config-dir ~/.claude --no-login --priority 1`.
- [ ] `fleet account add b --runtime claude` and log in to the second account in the tab. Install the plugin in `b`'s home with the commands it prints, then run `fleet setup personas`. Start `claude --permission-mode bypassPermissions` once with `b`'s `CLAUDE_CONFIG_DIR` and accept the prompt, so unattended workers don't stop there. `fleet doctor` shows no `not logged in` warning for `a` or `b`.
- [ ] **OWNER-GATED** Part B from [spikes/claude-accounts.md](spikes/claude-accounts.md): set `[switch] claude = "resume"`, switch a live worker from `a` to `b`, and record `PART_B: pass|fail` in the spike file. On fail set `claude = "handoff"`.
- [ ] With the first account rate limited for real (or `fleet account pause a`), the next spawn lands on `b`, and `fleet stats --by account` splits tokens.
- [ ] Run `opencode auth login` for a second credential, then `fleet seed --rebuild`, and add it as an opencode account: a spawn uses it, as seen in the worker's provider.
- [ ] Upgrade notes in the README followed. `fleet.db.v7.bak` is kept until the end of the pilot day.
