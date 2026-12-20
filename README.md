# fleet

A daemon (`fleetd`) and a CLI that run coding agents in Rex terminal tabs, one ticket per tab, with a queue, capacity limits and a read-only dashboard. Early development; the CLI ships as `fleet-next` while it overlaps with the shell version.

## Install

Installs go through mise; `fleetd` runs as a mise user service. Add the snippet from [docs/install.md](docs/install.md) to your mise config, then:

```sh
mise install
mise bootstrap services apply
```

The release holds one archive per macOS target with both `fleet-next` and `fleetd`.

## Liveness and failover

fleetd watches each running worker through Claude hooks. A worker quiet for longer than `liveness.stale_after` is flagged as stalled and you get one `NEEDS_OWNER` notification; a dead worker is relaunched on its own, up to a cap per hour. When a runtime reports a billing, auth or server error, the run moves to the next entry of `failover_chain` for its persona. A spawn without `--model` is booked, and launched with `--model`, as the first `failover_chain` entry of the same runtime for its persona (not `chain[0]` when that one is another runtime); with no such entry it runs on the runtime's own default. A runtime that does not load the Claude hooks (`hooks = false` under `[runtimes.<name>]`) is never flagged as stalled, because it sends no beats. A worker that dies while rate limited waits out `limited_until` before it is requeued.

## Janitor

When free disk drops below a threshold, fleetd removes what is safe to delete: worktrees of closed runs, idle build directories and old run logs. `fleet-next janitor --dry-run --force` shows what would go (a dry run is also held back above the free-disk threshold unless you pass `--force`). See [docs/janitor.md](docs/janitor.md).

## Remote hosts

A project can set `exec = "remote:<host>"` to run its builds and tests on another machine reached through Rex, while the tab, git, signing and secrets stay on your Mac. An unreachable host keeps runs queued; nothing falls back to local. See [docs/hosts.md](docs/hosts.md).
