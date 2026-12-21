# fleet

A daemon (`fleetd`) and a CLI that run coding agents in Rex terminal tabs, one ticket per tab, with a queue, capacity limits and a read-only dashboard. Early development; the CLI is `fleet`; `fleet-next` stays as an alias for one release.

## Install

Installs go through mise; `fleetd` runs as a mise user service. Add the snippet from [docs/install.md](docs/install.md) to your mise config, then:

```sh
mise install
mise bootstrap services apply
```

The release holds one archive per macOS target with both `fleet` and `fleetd`.

## Liveness and failover

fleetd watches each running worker through Claude hooks. A worker quiet for longer than `liveness.stale_after` is flagged as stalled and you get one `NEEDS_OWNER` notification; a dead worker is relaunched on its own, up to a cap per hour. When a runtime reports a billing, auth or server error, the run moves to the next entry of `failover_chain` for its persona. A spawn without `--model` is booked, and launched with `--model`, as the first `failover_chain` entry of the same runtime for its persona (not `chain[0]` when that one is another runtime); with no such entry it runs on the runtime's own default. A runtime that does not load the Claude hooks (`hooks = false` under `[runtimes.<name>]`) is never flagged as stalled, because it sends no beats. A worker that dies while rate limited waits out `limited_until` before it is requeued.

## Janitor

When free disk drops below a threshold, fleetd removes what is safe to delete: worktrees of closed runs, idle build directories and old run logs. `fleet janitor --dry-run --force` shows what would go (a dry run is also held back above the free-disk threshold unless you pass `--force`). See [docs/janitor.md](docs/janitor.md).

## Remote hosts

A project can set `exec = "remote:<host>"` to run its builds and tests on another machine reached through Rex, while the tab, git, signing and secrets stay on your Mac. An unreachable host keeps runs queued; nothing falls back to local. See [docs/hosts.md](docs/hosts.md).

## Trackers and auto start

A project can mirror its tickets from GitHub issues, Jira or Linear (`[tracker]` in `.fleet.toml`). Sync is a poll with an outbox for writes, so a locked vault or a lost connection never drops a status change. With `[auto_start] enabled = true`, a ticket that carries the project label starts on its own with a templated brief, up to `max` at a time. See [docs/trackers.md](docs/trackers.md).

## Review queue

Finished runs land in a queue (`fleet review ls`, rendered to `REVIEW.md`) as pull requests, tickets and decisions that need you. You mark them reviewed, ask for changes, or mark them seen; a pass close adds an FYI item. See [docs/review.md](docs/review.md).

## Notifications

`NEEDS_OWNER` events go to macOS notifications and, with `[ntfy]` enabled, to an ntfy topic that lives in 1Password. Priority, an away rule and an hourly cap are configurable. See [docs/notifications.md](docs/notifications.md).

## Palette

Rex gets a fleet palette (focus, peek, say, needs you, dashboard, review queue) through `fleet setup rex`, and the dash has the same list under `:`. See [docs/palette.md](docs/palette.md).

## Migrating from the bash fleet

`fleet import` copies the bash fleet's config, review queue, outcomes and open runs into fleet. It only reads the bash home (`~/.claude/fleet`) and is safe to repeat.

```sh
fleet import --dry-run   # print the plan, write nothing
fleet import             # do it; a second run imports nothing new
```

If a bash `fleet watch` is still running for a project, run `fleet adopt` in that project first. See [docs/import.md](docs/import.md) for what is imported and how to roll back, and [docs/cutover.md](docs/cutover.md) for the full switch-over runbook.
