# Importing the bash fleet

`fleet import` copies the state of the old bash fleet into fleet: config, review queue,
outcomes and runs. It only reads the bash home (`~/.claude/fleet`, or `FLEET_BASH_HOME`). It
never writes, renames or deletes anything there. Adopted open runs stay in their bash dirs; from
then on fleetd owns those dirs (inbox, status, meta, logs, data cleanup on close), and nothing
else in the bash tree is written.

    fleet import --dry-run   # print the plan, write nothing
    fleet import             # do it

`fleetd` must be running. The import runs inside the daemon. `fleet doctor` warns `bash-state`
until an import was recorded.

## What is imported

Order: config, review queue, outcomes, runs.

| Bash source | Becomes | Notes |
| --- | --- | --- |
| `projects/<name>.json` (the repo's `.fleet.json` wins when the project root exists) | `<config dir>/projects/<name>.toml` (personal layer) | Never merged into or over an existing file; a differing existing file is reported as `exists <path>: keys differ: ...`. The project root is registered when it exists. |
| `orgs.json` | `[orgs.<org>]` in `<config dir>/config.toml` | Only keys the file does not set yet. |
| `capacity.json` | `[capacity]` and `[liveness]` in `<config dir>/config.toml` | Only keys not set yet. |
| `review.jsonl` | review queue items | Numbers are kept when free. |
| `outcomes.jsonl` | outcome rows | One per valid line; shown in `fleet stats`. |
| `runs/<project>/<ticket>/` open | an adopted run | The run dir stays the bash dir, because the live worker's `FLEET_RUN` points there. |
| `runs/<project>/<ticket>/` with `queued.json` | a queued run | Gets a new run dir under the state dir. |
| `runs/<project>/<ticket>-review/` | a review run of `<ticket>` | |

Not imported: `managers/`, `.supervise/`, `kit/` (reported as `skip <path>: not imported`),
closed run dirs (a dir with a `closed` file) and `archive/`. Their outcomes are imported through
`outcomes.jsonl`.

### Project config keys

From `projects/<name>.json`: `max_workers`; `defaults.runtime`, `defaults.persona`,
`defaults.model`; the `tickets` keys `backend`, `team`, `project_key`, `repo`, `base_url`,
`email_ref`, `token_ref`, `dir`, `prefix`; `auto_start`, `auto_start_max` and `auto_start_every`
(to `[auto_start]` `enabled`, `max`, `every`, the interval in seconds); `secrets_allow` (a list,
to `[guards] secrets_allow`; an empty list, which allowed any reference in bash, denies every reference in fleet 0.5, and the import prints a note for that project); and `supervise.failover` as the persona's
`failover_chain`. Aliases in a failover entry resolve through `supervise.models`; an unknown
alias `a` becomes `opencode-go/a`, and a bare `deepseek` becomes `opencode-go/deepseek-v4.1-flash`.

### Global config keys

`capacity.json` keys `per_worker_gb`, `reserve_gb`, `max_load_ratio`, `min_disk_gb`, `hard_max`
go to `[capacity]`. Its `supervise` block maps to `[liveness]`:

| Bash | fleet |
| --- | --- |
| `stall_after` (minutes) | `stale_after` |
| `wait_max` (minutes) | `wait_max` |
| `max_nudges` | `max_nudges` |
| `cpu_busy` | `cpu_busy` |
| `wait_re` | `wait_re` |

When the import writes the global config, it prints `global config changed: restart fleetd to
apply`. A running fleetd keeps its start-up copy.

### Status mapping (open runs)

| Bash `status` | Run state |
| --- | --- |
| `working` | running |
| `blocked` | blocked |
| `review`, `done` | review |
| `failed` | failed |
| anything else | skipped (`unknown status`) |

A run dir with no `meta.json` launch, or with an invalid ticket id, is skipped with the reason.
The adopted run keeps its session id, block id, window id and start time from `meta.json`, so
fleet finds the live tab again by block id. The model is the bash value, else the project default,
else the persona's failover entry for the runtime.

### Review state mapping

| Bash `state` | Review state |
| --- | --- |
| `pending` | pending |
| `changes` | changes |
| `reviewed` | reviewed |
| `fyi`, `seen` | seen |
| `merged` | merged |
| `closed` | closed |

When two lines share a number, the one with the latest `updated` wins. A line with an unknown
state is dropped. Imported items carry the reason `imported from the bash fleet`.

## Refusals

If a bash `fleet watch` is alive for a project (its `.watch/pid` names a live process), that
project's runs are not imported. The plan prints `bash watch running for <project>: run fleet
adopt first`. Run `fleet adopt` in the project root, which stops the bash watcher, then import
again. A ticket that already has an open run in fleet is reported as `not imported: the ticket
already has an open run`.

## Idempotence

Every item is marked in the store right after it is written, keyed by source and a stable key
(config label, review number and `updated` stamp, outcome line hash, run dir and launch id). A
second `fleet import` skips marked items, and an import that was interrupted resumes where it
stopped. If a review item changed in bash since (state or notes), the next import updates the
stored item instead of adding a copy.

A finished second import prints `nothing new`. If nothing was added but bash changed existing review
items since the first import, it prints `updated: N existing review items` instead.

## Rollback

The import never writes bash files. After it, fleetd owns the adopted run dirs under the bash
home: inbox, status, meta, logs, and the data cleanup on close. The rest of the bash tree is never
written. To undo the import on the fleet side:

1. Stop `fleetd` (it runs as a mise user service, so stop the service rather than the process, or it
   restarts).
2. Restore the state database from a copy taken before the import: `<state dir>/fleet.db.bak` is
   the nightly copy, `fleet.db.bak.1` the one before. Take your own copy of `fleet.db` before
   the first real import if you need an exact point.
3. Remove the personal config files the import wrote (`<config dir>/projects/<name>.toml`) and
   the keys it added to `<config dir>/config.toml`. The `--dry-run` output lists them as `config
   ... -> <path>`.
4. Restore the adopted run dirs from the snapshot taken before the import (see
   [cutover.md](cutover.md)), then start the bash `fleet watch` for the project again with the bash
   binary, not the Rust CLI.

Changes made in fleet after the import are lost with the restore.
