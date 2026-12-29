# fleet

A daemon (`fleetd`) and a CLI that run coding agents in Rex terminal tabs, one ticket per tab, with a queue, capacity limits and a read-only dashboard. Early development; the CLI is `fleet`; `fleet-next` stays as an alias for one release.

## Install

Installs go through mise; `fleetd` runs as a mise user service. Add the snippet from [docs/install.md](docs/install.md) to your mise config, then:

```sh
mise install
mise bootstrap services apply
```

The release holds one archive per macOS target with both `fleet` and `fleetd`.

## Configuration

Layers, lowest first: built-in, global (`<config dir>/config.toml`), project (`.fleet.toml` in the repo, else the personal `<config dir>/projects/<name>.toml`), the ticket's `fleet:` labels, command line flags. So a flag beats a label for `runtime`, `persona`, `model` and `effort`. Labels and flags can only tighten `exec`, and labels can only tighten secrets (see [docs/trackers.md](docs/trackers.md)). To see which layer sets a key:

```sh
fleet config show --ticket T-1 --explain exec
```

`fleet spawn T-3 --requires 'cpu<60,mem>=8G,ac'` holds a run until the host meets the requirements; `fleet ls` shows what it waits for. The grammar is a comma list of `cpu<N`, `mem>=NG`, `disk>=NG`, `swap<NG`, `window=HH:MM-HH:MM`, `pressure<=normal|warn|critical`, `thermal<=nominal|fair|serious|critical`, `ac` and `network`.

`[pr]` sets who may steer a run from a pull request and how many approvals a merge needs: `approvals`, `trusted`, `others`, `fix_max` and `[pr.bots]`. See [docs/pr-loop.md](docs/pr-loop.md).

Personas are agent definitions written once under `[persona.<name>]` and rendered for Claude and opencode with `fleet setup personas` ([docs/personas.md](docs/personas.md)). Accounts under `[accounts.<name>]` let fleet spread launches over several logins and wait or move on at their limits; `[switch] claude` chooses how a Claude worker moves between them ([docs/accounts.md](docs/accounts.md)). The skills ship as a Claude plugin ([docs/plugin.md](docs/plugin.md)).

Queued runs start by explicit priority, then reviews (a review run, or a run with the `reviewer` persona) because a finished review is what closes a worker, then fair share between projects, then age. A review still needs a free slot. So does `fleet relaunch` of a run that holds no slot: with none it waits in the queue, in the same order, and `--force` starts it now. A run that only a worker host may take is not started by `--force`: it goes first in the queue and the command says so. `spawn --force` also skips the project's other `requires` gates (schedule, disk, `max_workers`). A run queued by `relaunch` waits for the worker host that has its work (only `relaunch --host` moves it), and it keeps the place it had when first queued, so an old run goes ahead of newer ones. It does not count against the dead worker relaunch limit. When memory holds the queue while workers that wait in review are still alive, the waiting reason and `fleet capacity` say how many.

When queued work waits only for memory, fleet parks an idle worker in review: its process ends, its session is kept, and `fleet say`, a red check or `fleet relaunch` resumes it. `fleet ls` shows it as `parked`. Turn it off with `park_idle_review = false` under `[capacity]`. See [docs/parking.md](docs/parking.md).

### Upgrading to 0.6.9

- From 0.6.8: no database migration and no config change. From an older version, read the notes below first.
- Run `claude plugin update fleet@fleet`: the manager skill changed for the new `relaunch` answers. Restart a running manager for it to read it.
- `fleet relaunch` of a run that holds no slot now waits in the queue for a worker slot; `--force` starts it now. `spawn --force`, ignored until now, starts over the limit. A run that only a worker host may take goes first in the queue instead.
- A `fleet relaunch` that takes over about 20 s answers `launching` and goes on in fleetd; a failure then shows on the run.
- An opencode account switch that times out is tried again, up to `liveness.relaunch_max` times in a row, and a forced launch goes back to the queue as a normal run. A run placed on a worker host still fails at once.
- Every opencode launch now takes your current logins, so a relaunch after a login change works, and `fleet doctor` warns about a stale seed.
- `fleet say` now reaches a `blocked` or `review` Claude worker that rests with a shell or monitor still running.
- `fleet doctor` now says when the CLI is older than fleetd, and new manager tabs get `$FLEET_BIN`.
- The `(retry)`, `(network)` or `(error)` of an opencode tab label is no longer wiped by opencode's own report to Rex.

### Upgrading to 0.6.8

- From 0.6.7: no database migration and no config change. From an older version, read the notes below first.
- The Rex tab label now follows the run: `<ticket> <state>[ (<program>)] <title>[ ci:x]` ([Tab labels](#tab-labels)). Tabs already open are relabelled once, and a name you gave a tab by hand is overwritten.
- A message that puts a run in review or blocked back to work starts a new round, so an opencode worker gets its prompt rounds again.
- `fleet capacity` now shows when fleetd holds all spawns on low battery.
- Pull requests of closed runs that are still watched are now checked even when no run is open.

### Upgrading to 0.6.7

- From 0.6.6: no database migration and no config change. From an older version, read the notes below first.
- Run `claude plugin update fleet@fleet`: the manager and worker skills changed to match the new message delivery. Restart a running manager for it to read them.
- Fleet now answers the "Trust this repository?" dialog of Claude Code 2.1.358, which held up the first worker in a new worktree.
- opencode is started from its real binary, never from a mise shim. If fleet cannot find the binary behind the shim, the launch fails and names the shim.
- A message kept for a busy worker is now typed in once the worker is idle with an empty input box. A dead or parked worker is not started for it. In hub mode, an older hub keeps showing a run as blocked or in review after a worker host delivered its message, so upgrade the hub too.
- After a usage limit or a network outage, a `continue` that cannot be typed is retried, and you are told if a worker at rest still does not take it.
- A change request or red CI that arrives while the reviewer is starting now relaunches the worker.

### Upgrading to 0.6.6

- From 0.6.5: no database migration and no config change. From an older version, read the notes below first.
- Hub mode: upgrade the hub first, then the worker hosts, unlike earlier releases. An older hub with a newer host keeps naming the old commit after a reviewed worktree moved in a rebase, so every relaunch is refused until the review is closed.
- Hub mode: a passing review from a worker on another host now counts only for the commit named in its brief. A reviewer that the hub placed before the upgrade is reviewed once more.
- A relaunch after a crash, an account switch and a worker host's own relaunch of a queued run no longer hold up the daemon's tick while opencode gets ready. An error then shows on the run. In hub mode, upgrade the worker hosts to get the last one.
- `fleet switch --now` now replaces a pending switch, and a newer switch request is no longer lost when an older one finishes.
- Shutdown lets opencode launches that are still waiting finish for a while: up to 15 s from the start of the shutdown on `fleet daemon restart` and SIGINT, 4 s on a SIGTERM on macOS, and 15 s on a SIGTERM elsewhere.
- opencode workers now use your `gh` login, with all of its permissions: whatever you can do with `gh`, a worker can do too ([docs/opencode.md](docs/opencode.md)). Relaunch opencode runs started before the upgrade to give them this.
- A worker can be relaunched into a worktree stopped in a rebase of its own branch. A review waits until that rebase ends, and you are told.
- A slow or hung `route` or `pmset` no longer stalls `fleet top`, `fleet capacity` and other commands, which use the last answer.
- You no longer get `NEW_ISSUE` for a ticket while `fleet spawn` is running for it. If the spawn leaves no run, it comes afterwards.

### Upgrading to 0.6.5

- From 0.6.4: no database migration and no config change, and nothing to do beyond the upgrade and the daemon restart. From an older version, read the notes below first.
- An opencode launch that waits for its screen no longer holds up the queue or the daemon's tick: once its tab is open, other work starts meanwhile. The launch keeps its slot, and an error after the tab opened shows on the run, not in that queue pass.
- `pmset`, `route` and `osascript` are now killed when they hang for 5 s. `pmset` and `route` then keep their last answer and are left alone for 30 s. A needs-you alert whose `osascript` timed out counts as delivered, so it is not repeated.

### Upgrading to 0.6.4

- From 0.6.3: no database migration and no config change. From an older version, read the notes below first.
- Reviews now record their token counts. At its first start after the upgrade, `fleetd` also fills them in for older closed reviews, in the background; you run nothing. A review whose transcript is gone, or that ran on a remote host, stays without a count.
- A closed GitHub issue is left alone: run state changes no longer touch its labels, and only an explicit `fleet ticket status` reopens it, `todo` included. A state write to a local ticket that cannot be parsed is no longer retried: each project gets one review item listing those tickets. A skipped ticket file is logged once until it changes.
- Checks and PR comments are acted on only while the worktree is on the run's own branch. Otherwise nothing is started there, and you are told once when the PR needs work. A job without a log still gets its fix round, and a merge is seen after the worktree is gone.
- A command whose output is closed early (`fleet ls | head`) now ends quietly, with exit code 141 unless it still has work to finish.
- Hub mode: stopping a relaunch that is still waiting on a worker host, or was refused, now tells the hub that the previous worker is dead. Upgrade the worker hosts to get this.

### Upgrading to 0.6.3

- From 0.6.2: no database migration and no config change. From an older version, read the notes below first.
- `fleetd` now exits 143 on SIGTERM instead of 0, so launchd (or systemd) starts it again after a stray one. To stop it, use the service manager ([docs/install.md](docs/install.md)). SIGINT still exits 0. The last `fleetd exiting` line in `fleetd.log` names the cause.
- The `NO_SPAWN_CLEARED` event now says why the battery hold ended: on AC, the battery level, or turned off in config.

### Upgrading to 0.6.2

- From 0.6.1: no database migration and no config change. From an older version the state database is migrated, so read the 0.6.1 and 0.6.0 notes below first.
- Runs on a remote host (`remote:<host>`) no longer take light slots on this Mac, so they cannot keep reviews waiting. The host's `max_runs` limits them, and starting one still needs free memory and disk here. A waiting remote run now names what its host lacks, and `fleet capacity` shows each host's load and limit. If `light_max` was what limited your remote runs, check `max_runs`. See [docs/hosts.md](docs/hosts.md).
- Auto start reports a ticket of a remote project as `AUTO-QUEUED`, because its host decides when it starts.
- opencode workers now get `HOME`, so `fleet set` finds its state directory, and with fleet from mise the shell guard no longer denies every command. Relaunch opencode runs that were started before the upgrade. 0.5.7 has this fix too.

### Upgrading to 0.6.1

- Nothing changes unless you give a manager a name. New: several managers can share one repository ([docs/managers.md](docs/managers.md)).
- The state database moves to schema v10. Before migrating, fleet copies it to `<state dir>/fleet.db.v<old>.bak`: `fleet.db.v9.bak` from 0.6.0. To go back, follow the steps under 0.6.0 below with that file. When you go back to 0.6.0 itself, keep the `[machine]`, `[hub]` and `[[hosts]]` config: only builds before 0.6.0 refuse it.
- Restart running `events --follow` processes once, with `--project <name>`: an old one, or one without a project, keeps showing every manager's events. The `fleet-manager` skill now follows with `--project`, so after `claude plugin update fleet@fleet` managers should restart their follower.
- If you once used `events --project` and later stopped, you may be shown old events again, once.
- Hub mode stays experimental, as in 0.6.0.

### Upgrading to 0.6.0

- Standalone users change nothing. Without `[machine] mode = "hub"`, fleet opens no port and works as before, except for the `report.md` rule below.
- New, experimental: hub mode places runs on other Macs over the tailnet ([docs/hub.md](docs/hub.md)). It is off by default. Automated tests cover it, but it has not yet been tried between two real Macs.
- The state database moves to schema v9. Before migrating, fleet copies it to `<state dir>/fleet.db.v<old>.bak`, named after the schema it found: `fleet.db.v7.bak` from 0.5.0 (schema v7), `fleet.db.v8.bak` from 0.5.1 to 0.5.6 (schema v8). To go back to the version you upgraded from, follow this order. First close every run opened since the upgrade (`fleet close <ticket>`), or close its tab in Rex: the restored database does not know it, so its worker would go on with nothing managing it. In hub mode, also empty the worker hosts, because the restored database does not know their workers and gives their run numbers out again: on the hub, run `fleet hosts drain <host>` for every worker host and `fleet close <ticket>`, in the repository of each run's project, for every run that `fleet ls` shows with `@<host>`, then stop `fleetd` on the hub (command below). Then, on every worker host, stop `fleetd` and close any worker tab left in Rex; on a host that does not restore its own `.bak`, also move `~/Library/Application Support/fleet` to a name that does not exist yet. Do not log out or restart these Macs until you are done, because that can start `fleetd` again. After that, on each machine that goes back: first remove the `[machine]` and `[hub]` tables from the fleet config, and the `role`, `tailnet`, `key_ref`, `key_ref_next` and `accept` keys from `[[hosts]]` entries: older builds refuse all of them. Then stop `fleetd` (`launchctl bootout gui/$(id -u)/dev.mise.fleetd`), check that the `.bak` file named above exists (if it does not, stop and keep the database files), move `<state dir>/fleet.db`, `fleet.db-wal` and `fleet.db-shm` (those that exist) into a new directory, copy that `.bak` file to `<state dir>/fleet.db`, pin the old version, run `mise install`, then `mise bootstrap services apply`. Changes made since the upgrade are lost. `<state dir>` is `~/Library/Application Support/fleet`.
- A `report.md` that is a symlink is now refused, also standalone: the worker must write a regular file.
- In hub mode, upgrade the worker hosts first, then the hub.

### Upgrading to 0.5.7

- Bug fixes only: no database migration and no config change. opencode workers now get `HOME`, so `fleet set` finds its state directory, and with fleet from mise the shell guard no longer denies every command. Relaunch opencode runs that were started before the upgrade. See [docs/opencode.md](docs/opencode.md).
- 0.6.0 and 0.6.1 do not have this fix; 0.6.2 has it.

### Upgrading to 0.5.6

- No database migration. fleet now parks idle workers in review when queued work waits only for memory. This is on by default; set `park_idle_review = false` under `[capacity]` and restart `fleetd` to turn it off. See [docs/parking.md](docs/parking.md).
- opencode workers start with the requested persona also when the project defines an agent of the same name as a subagent. The project's prompt is used; model and mode come from the run.

### Upgrading to 0.5.5

- Bug fixes only: no database migration and no config change. opencode workers start again with opencode 2.3 and later, with the persona, model and effort of the run. A persona without an opencode agent file is refused, and a launch that does not get ready within 45 s fails with the reason; the queue waits for it meanwhile (see [docs/opencode.md](docs/opencode.md)).
- `fleet say` reaches idle Claude workers again: fleet turns off Claude Code's prompt suggestions for the workers it launches. Runs created before the upgrade keep them, also after a relaunch; for those the reply now says that the input box holds text.

### Upgrading to 0.5.4

- Bug fixes only: no database migration and no config change. `fleet lock` gives a free build slot to the oldest waiter and prints your place in the queue; callers on an older fleet still take a slot without queueing, so upgrade every install. Queued reviews start before other work of the same priority, and a run held by memory says when idle workers in review are holding it.
- Known problem: opencode 2.3 and later has no `--agent` and `--model` flags in its TUI, so opencode workers do not start with it. Fixed in 0.5.5.

### Upgrading to 0.5.3

- Bug fixes only: no database migration and no config change. A configured Rex session label is now resolved to its id, also for open runs, and `fleet doctor` warns when a different fleet comes first on `PATH`.

### Upgrading to 0.5.2

- Claude accounts can be backed by the cswap multi-account tool: `fleet account import cswap` adds one per cswap account, and they are picked by live usage ([docs/accounts.md](docs/accounts.md#cswap-accounts)). Nothing changes for other accounts, and there is no database migration.

### Upgrading to 0.5.1

- The state database moves to schema v8. Before migrating, fleet copies it to `<state dir>/fleet.db.v7.bak`; to downgrade to 0.5.0: stop `fleetd` (`launchctl bootout gui/$(id -u)/dev.mise.fleetd`), check that `<state dir>/fleet.db.v7.bak` exists (if it does not, stop and keep the database files), move `<state dir>/fleet.db`, `fleet.db-wal` and `fleet.db-shm` (those that exist) into a new directory, copy `<state dir>/fleet.db.v7.bak` to `<state dir>/fleet.db`, then install 0.5.0 and run `mise bootstrap services apply` to load `fleetd` again. `<state dir>` is `~/Library/Application Support/fleet`; without moving the `-wal` and `-shm` files aside the old build still sees schema v8.
- `FLEET_STORE_MODE=mvcc` is rejected and the store stays WAL.
- If `defaults.persona` or `review.persona` names a custom persona, it now needs a `[persona.<name>]` table.
- Run `fleet setup personas --adopt` once, and add the TOML it prints to the global config.
- Install the plugin ([docs/plugin.md](docs/plugin.md)).

### Upgrading to 0.5.0

An empty `secrets_allow` now denies every `op://` reference for new spawns and relaunches. Runs open at upgrade keep the guard they started with until they are relaunched. A relaunch closes an empty list; a run with a non-empty one keeps its old hook even then, unless you relaunch it with `--exec`, or close it and spawn it again. Run `fleet doctor`: it lists each project with an empty list. Give each one its prefixes, or set `secrets_allow = ["op://"]` under `[guards]` to allow all. To downgrade, stop `fleetd` (`launchctl bootout gui/$(id -u)/dev.mise.fleetd`), check that `<state dir>/fleet.db.v6.bak` exists, move `<state dir>/fleet.db`, `fleet.db-wal` and `fleet.db-shm` (those that exist) into a new directory, copy `<state dir>/fleet.db.v6.bak` to `<state dir>/fleet.db` and install the older version, then run `mise bootstrap services apply` to load `fleetd` again.

## Liveness and failover

fleetd watches each running worker through Claude hooks. A worker quiet for longer than `liveness.stale_after` is flagged as stalled and you get one `NEEDS_OWNER` notification; a dead worker is relaunched on its own, up to a cap per hour. When a runtime reports a billing, auth or server error, the run moves to the next entry of `failover_chain` for its persona. A spawn without `--model` is booked, and launched with `--model`, as the first `failover_chain` entry of the same runtime for its persona (not `chain[0]` when that one is another runtime); with no such entry it runs on the runtime's own default. A runtime that does not load the Claude hooks (`hooks = false` under `[runtimes.<name>]`) is never flagged as stalled, because it sends no beats. A worker that dies while rate limited waits out `limited_until` before it is requeued.

## Janitor

When free disk drops below a threshold, fleetd removes what is safe to delete: worktrees of closed runs, idle build directories and old run logs. `fleet janitor --dry-run --force` shows what would go (a dry run is also held back above the free-disk threshold unless you pass `--force`). See [docs/janitor.md](docs/janitor.md).

## Remote hosts

A project can set `exec = "remote:<host>"` to run its builds and tests on another machine reached through Rex, while the tab, git, signing and secrets stay on your Mac. An unreachable host keeps runs queued; nothing falls back to local. See [docs/hosts.md](docs/hosts.md).

In hub mode (experimental), whole workers run on other Macs over the tailnet. See [docs/hub.md](docs/hub.md).

## Trackers and auto start

A project can mirror its tickets from GitHub issues, Jira or Linear (`[tracker]` in `.fleet.toml`). Sync is a poll with an outbox for writes, so a locked vault or a lost connection never drops a status change. With `[auto_start] enabled = true`, a ticket that carries the project label starts on its own with a templated brief, up to `max` at a time. See [docs/trackers.md](docs/trackers.md).

## Review queue

Finished runs land in a queue (`fleet review ls`, rendered to `REVIEW.md`) as pull requests, tickets and decisions that need you. You mark them reviewed, ask for changes, or mark them seen; a pass close adds an FYI item. See [docs/review.md](docs/review.md).

## Notifications

`NEEDS_OWNER` events go to macOS notifications and, with `[ntfy]` enabled, to an ntfy topic that lives in 1Password. Priority, an away rule and an hourly cap are configurable. See [docs/notifications.md](docs/notifications.md).

## Tab labels

The tab of a run is labelled `<ticket> <state> <title>`, with ` ci:red`, ` ci:green` or ` ci:pending` when the run has a PR (a PR with no checks shows `ci:pending`): `DEMO-12 review Fix the thing ci:green`. fleetd follows every state change on its next tick and writes only a changed text. A running opencode worker also shows what its plugin reports when that says more: `(idle)`, `(interrupted)`, `(retry)`, `(network)` or `(error)`, as in `DEMO-12 running (idle) Fix the thing`. The machine that owns the tab writes its label, so a run on a worker host is labelled by that host.

## Messaging a worker

`fleet say` types into a worker that is idle with an empty input box; otherwise the message is saved to its inbox and typed in once the worker is idle with an empty box (a dead or parked worker is not started for it). The reply says `busy` while the worker is in a turn, and names the input box when it holds text (`fleet peek <ticket>` shows it): that text may be your draft, so it is never typed over. A `blocked` or `review` Claude worker that ended its turn and left a shell or monitor running reports itself as working; fleet types to it all the same when the screen shows the end of the turn, the shell or monitor still running and an empty input box. Claude Code's grey prompt suggestions look like typed text, so fleet turns them off for the Claude workers it launches (`CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION=false` in the run's `settings.json`). Your own settings are not touched.

## Palette

Rex gets a fleet palette (focus, peek, say, needs you, dashboard, review queue) through `fleet setup rex`, and the dash has the same list under `:`. See [docs/palette.md](docs/palette.md).

## Migrating from the bash fleet

`fleet import` copies the bash fleet's config, review queue, outcomes and open runs into fleet. It only reads the bash home (`~/.claude/fleet`) and is safe to repeat.

```sh
fleet import --dry-run   # print the plan, write nothing
fleet import             # do it; a second run imports nothing new
```

If a bash `fleet watch` is still running for a project, run `fleet adopt` in that project first. See [docs/import.md](docs/import.md) for what is imported and how to roll back, and [docs/cutover.md](docs/cutover.md) for the full switch-over runbook.
