# Accounts

With more than one Claude or opencode account, fleet picks one for every launch, waits or moves on when an account hits its limit, and books tokens per account. With no account configured for a runtime, launches behave as before: fleet does not set `CLAUDE_CONFIG_DIR`.

## Config

Accounts live in the global config only:

```toml
[accounts.a]
runtime = "claude"
config_dir = "~/.claude-accounts/a"  # claude only; unset means the default login
priority = 1                         # lower goes first, default 100
projects = []                        # empty: all projects
budget_daily = 2000000               # input + output tokens per local day

[accounts.work]
runtime = "opencode"
integration = "anthropic"
credential = "work"
```

Names match `^[a-z0-9][a-z0-9_-]*$`. Two Claude accounts may not share a home. An opencode account needs both `integration` and `credential`.

## Login

```sh
fleet account add b --runtime claude
```

This writes the config (comments are kept) and opens a tab `login b` that runs `claude /login` with that account's `CLAUDE_CONFIG_DIR` (default `~/.claude-accounts/b`). `--no-login` skips the tab, and `--config-dir`, `--priority` and `--project` (repeatable) set the fields. It also prints the plugin install commands for the new home. For opencode, pass `--integration` and `--credential`; run `opencode auth login`, then `fleet seed --rebuild`, so the credential is in the opencode seed. A run seeded before a credential existed cannot move to it: respawn it instead.

For Claude, then start `claude --permission-mode bypassPermissions` once in that home (with `CLAUDE_CONFIG_DIR=~/.claude-accounts/b` for a non-default home) and accept the prompt, so unattended workers don't stop there.

**Adding the first Claude account moves new Claude launches onto the configured accounts.** The default login is no longer used on its own. `fleet account add` prints a note; to keep it in rotation add it as an account:

```sh
fleet account add main --runtime claude --config-dir ~/.claude --no-login
```

`fleet doctor` warns when a Claude account is not logged in (it only checks that the home's `.claude.json` has an `oauthAccount`), is paused or is limited.

## Commands

```sh
fleet account ls [--json]
fleet account use b [--project P]     # pin, globally or for one project
fleet account use --clear [--project P]
fleet account pause b
fleet account resume b                # clears paused and limited
fleet switch RUN b [--now]
fleet spawn T-1 --account b
fleet stats --by account
```

`ls` shows name, runtime, priority, state (`ok`, `limited until HH:MM`, `over budget`, `paused`), 5h and 7d usage, today against the budget, pins and live launches.

## Selection order

If the run asked for an account (`spawn --account` or a switch) that account is used, or the run waits for it. Otherwise fleet takes, in order: the project pin, the global pin, `priority`, the lower 5h usage, the name. It skips accounts that are limited, over `budget_daily`, paused or not allowed for the project. When none is left the run is held with `waiting: all <runtime> accounts limited until HH:MM` (or `over budget_daily`, `paused`, or `no <runtime> account allows project P`).

## Windows

Usage is counted over a rolling 5 hours, a rolling 7 days and today since local midnight, from booked tokens plus live launches.

## Limits

A rate limit report marks the launch's account limited until the `resets at HH:MM` in the message, or for `liveness.limit_wait` (30m) when there is none. You get one notification when every account of the runtime is limited.

With `on_limit = "wait"` (default) the run waits. With `on_limit = "failover"` it follows `failover = ["account", "model", "runtime"]`: an account hop keeps runtime and model and takes another eligible account. For errors that block no account (a server error), an account already tried for that runtime and model is skipped. A limit with no hop left waits instead of failing. On Claude, an authentication or billing error blocks the launch's account in the same way, for `liveness.limit_wait`, and `fleet account resume` clears it. A Claude auth error also files a `claude-login` item and tells you which account to log in.

## Pins

An owner pin (`spawn --account` or `fleet switch`) yields to limit failover: an automatic hop off a limited pinned account clears the pin, and an automatic hop never sets one.

## Switching a running worker

`fleet switch RUN NAME [--now]` works on running or blocked runs. It is refused when the account does not exist, belongs to another runtime, is limited, paused, over budget or not allowed for the project. Without `--now` the switch is pending until the worker is idle, and also until it has consumed any answer you sent: a blocked worker is never relaunched while its question stands, and after a message or answer it counts as working until it reports idle again. `--now` acts only on a running worker. A pending switch to an account that became limited keeps waiting.

The mode depends on the runtime:

| Mode | When | What happens |
| --- | --- | --- |
| `handoff` | Claude, default | A new session with a note in the inbox: ticket, from and to account, `report.md` and `/status`. |
| `resume` | Claude, `[switch] claude = "resume"` | The transcript is copied to the target home and the launch runs `--resume {old} --fork-session --session-id {launch_id}`. |
| `auth` | opencode | The run's credential is switched at launch. |

### Spike result

[docs/spikes/claude-accounts.md](spikes/claude-accounts.md) records `DECISION: resume-optin` with Claude Code 2.1.354: copying a transcript and resuming it with a fork under a fleet chosen session id works. Part B (two real accounts, server side behaviour with thinking blocks) is pending and run by the owner. Keep `handoff` until it passes.

## opencode accounts

At launch fleet runs `opencode auth switch --standalone <integration> <credential>` in the run's isolated data dir (bounded by `opencode.seed_timeout`). If it fails, the launch fails.

## Not included

Hub and federated modes, `requires.hosts` and per account hosts (later milestone), and binstall or curl installs.
