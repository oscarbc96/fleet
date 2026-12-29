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
reserve = 15                         # percent of a long window kept back for interactive work

[accounts.work]
runtime = "opencode"
integration = "anthropic"
credential = "work"
```

Names match `^[a-z0-9][a-z0-9_-]*$`. Two Claude accounts may not share a home. An opencode account needs both `integration` and `credential` (the credential id or label). `reserve` (default `0`) stops new workers landing on the account once a long usage window has that percent or less left; a requested account and a pinned one ignore it (both are your explicit choice), and values outside `0..100` are rejected.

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

If the run asked for an account (`spawn --account` or a switch) that account is used, or the run waits for it. Otherwise fleet takes, in order: the project pin, the global pin, `priority`, then the account whose quota is most at risk of being lost — the highest remaining-percent-per-hour across the long windows (weekly and monthly for opencode, the seven-day window for cswap) — with ties broken by the lower 5 h usage and then the name. An account with no usable reading stays eligible but ranks last. It skips accounts that are limited, over `budget_daily`, paused, not allowed for the project, or (for a non-pinned account) past its `reserve`. When none is left the run is held with `waiting: all <runtime> accounts limited until HH:MM` (or `over budget_daily`, `paused`, `at their reserve`, or `no <runtime> account allows project P`).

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

## cswap accounts

A Claude account can be one the `cswap` multi-account tool (claude-swap) holds, instead of a home of its own:

```toml
[accounts.cswap-1]
runtime = "claude"
cswap = "1"           # a cswap account number or email; excludes config_dir

[cswap]
bin = "cswap"         # default
threshold = 90        # percent used at which an account is skipped: cswap's seven-day and five-hour windows, every opencode window
```

```sh
fleet account import cswap                                 # one account per cswap account
fleet account add work --runtime claude --cswap me@example.com   # or one by hand
```

`import` names each account by its cswap alias, else `cswap-<n>`, pauses the ones disabled in cswap (this needs `fleetd` running) and leaves an account already configured as it is. `add --cswap` opens no login tab: cswap owns the login. API key accounts are skipped by `import` and never picked, since `cswap run` cannot launch them.

**Plugins are per account.** A cswap account runs in a profile of its own that shares settings, skills, agents, `CLAUDE.md` and history with `~/.claude`, but not plugins (the active default account is the exception: it runs in `~/.claude` itself). Install the fleet plugin once per cswap account: `cswap run <account>`, then `/plugin marketplace add oscarbc96/fleet` and `/plugin install fleet@fleet`. `add --cswap` and `import` print this, and `fleet doctor` warns for each profile without it.

fleet only ever runs `cswap run <account> -- <claude args>` and `cswap list --json`; it never switches, logs in or changes settings, so the default login is never moved by fleet. `cswap run` on the currently active default account runs plain claude, so a manual `cswap switch` can move those workers. To keep work and personal use apart, give each account a `projects` allow list. Machines without cswap, and opencode, keep using `config_dir` and opencode accounts as before.

**Picking by usage.** `fleetd` reads `cswap list --json` every minute. After the pins and `priority`, fleet takes the account whose seven-day quota is most at risk of being lost (remaining percent against the hours to its reset), with the lower 5 h usage and the name as tie-breakers. An account whose seven-day or five-hour window is at or over `threshold` is limited until that window's reset (the latest when both are; an hour when cswap gives no reset). A five-hour window past its reset, or not reported, limits nothing, and it does not enter the ranking. When cswap has no current usage for an account (`token_expired` while a session is live, a failed fetch), its last good reading counts until that window resets. With no reading at all the account stays eligible but is ranked last, and `ls` shows `cswap usage unknown (<status>)`. A dead login (`relogin_required`, `no_credentials`) is never picked until `cswap login <account>`. All cswap accounts sit out when cswap cannot be read. A slow `cswap list` is never killed (that could log an account out): fleet keeps the last reading and takes the result when it arrives. `fleet account ls` shows each one's seven-day usage and reset, plus the five-hour window when cswap reports it, `fleet stats --by account` the percentage used, and `fleet doctor` whether `cswap list --json` answers and which profiles lack the fleet plugin. For a broken login, run `cswap login <account>`.

## opencode accounts

At launch fleet runs `opencode auth switch --standalone <integration> <credential>` in the run's isolated data dir (bounded by `opencode.seed_timeout`). If it fails, the launch fails. A switch that runs out of that time is tried again instead: the run is queued with the relaunch backoff, and after `liveness.relaunch_max` timeouts in a row it fails. After a timeout a forced launch returns to the queue as a normal run with `force not kept` in its waiting reason; a plain `fleet relaunch` tries at once. On a hub, a run placed on a worker host fails at the first timeout. At most two launches run this step at the same time.

For an account on the `opencode` integration (OpenCode Go), `fleetd` also polls `GET https://opencode.ai/inference/go/v1/usage` with the account's bearer token, at the cswap interval, in the background and never on the launch path. Each account has its own one minute interval. The token is read from the owner's opencode db (read-only, never rotated) and goes only to that host, with no redirects, and is never logged. The response has `rolling` (5 h), `weekly` and `monthly` windows, each with a `status`, `percent` and `resetsAt`.

A window (5 h, weekly or monthly) at or over `[cswap] threshold` (default 90, the same setting cswap accounts use), or reported `rate-limited`, limits the account until that window's reset (the latest when several do), and `account ls` shows `limited until HH:MM`; the run is held or fails over. Selection otherwise ranks accounts by the quota at risk of being lost across the long windows, the way cswap accounts are. Each window reads as unknown once its own reset passes, for the limit, `reserve`, the ranking and `ls`. With no usable reading the account stays eligible and ranks last, and `ls` shows `opencode usage unknown: <reason>`. On an expired token or a 401/403 the last good reading counts until its windows reset, then reads as unknown. The token of a login opencode is not using may expire; fleet does not refresh it, and its usage then reads unknown until opencode uses that login again. An opencode error that says the limit is used up (the `provider.go-limit` "usage limit reached" error, or `QuotaExceeded`) marks the account limited until the reset of the full window in the last usage reading, else for `limit_wait`; other quota errors (an unavailable model, insufficient balance) do not. A full window with no reset time limits the account for an hour. `fleet account ls` shows the percent and reset of each window in an `OPENCODE` column for both text and `--json`.

## Not included

Hub and federated modes, `requires.hosts` and per account hosts (later milestone), and binstall or curl installs.
