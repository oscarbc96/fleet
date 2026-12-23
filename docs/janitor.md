# Disk janitor

fleetd frees disk space on its own and `fleet janitor` does it on demand.

## When it runs

- On the tick, when free disk is below `janitor.free_gb_min` (default 50 GB), at most once per `janitor.min_interval` (default 1 h).
- After a queue pass that held a start back because of disk space (`waiting: disk ...`), once per interval.
- On demand: `fleet janitor [--dry-run] [--force]`. `--dry-run` lists what would be removed and deletes nothing; `--force` ignores the threshold and the interval. The threshold also gates a dry run: with free disk above `janitor.free_gb_min`, `--dry-run` without `--force` prints a note and lists nothing, so use `--dry-run --force` to see the plan on a machine with free space. With fleetd down, only `--dry-run` works (it reads the database read-only); a real run asks you to start fleetd.
- `mise prune --yes` runs at most once a week on the tick (`janitor.mise_prune = "weekly"`), whatever the disk level. Set `FLEET_MISE_BIN` to use another binary.

## What it removes

Worktrees of closed runs (merged at HEAD, or abandoned and never pushed), `target/` and `node_modules/` in idle checkouts, run logs older than `janitor.keep_run_logs`, old browser temp dirs and the paths in `janitor.extra_paths`. It leaves anything a live process uses, anything with a held cargo lock or written in the last hour, dirty worktrees and VM images (reported only).

The local branch is deleted only when the worktree was merged at HEAD. An abandoned run's branch is kept, so commits that were never pushed are not lost. A later attempt that uses the same branch name therefore starts from those old commits.

`git worktree remove` deletes ignored files in the worktrees it removes, for example `.env.local` or local build output. Keep anything you need in tracked files or outside the worktree.

Removed paths are first moved into `<state dir>/janitor-trash`, then deleted.

## Where it looks

- `janitor.roots` (default `[]`) lists directories whose direct children are scanned: every git checkout directly under a root, adopted by fleet or not, gets its idle `target/` and `node_modules/` cleaned. A checkout nested deeper than a root's direct children is not found.
- Fleet's own projects and the worktrees of their runs are always scanned, whatever `roots` says.
- `janitor.extra_paths` lists single directories to clear. An entry is refused when it is a symlink, `$HOME`, a project root, or holds or sits inside a git checkout (found up to 3 levels down).

## What you see

- One line per action in `~/Library/Logs/fleet-janitor.log` and in the database.
- A `JANITOR` event after each real run: `freed 1.2 GB, 3 actions`.
- When the disk is still below the threshold after a run, one `NEEDS_OWNER` (`disk_low`) lists the five largest directories under the roots. It fires again only after a later run ended above the threshold.

## Notes

- `fleet janitor` waits for fleetd to finish; a real run can take minutes on a large disk.
- The janitor runs in its own task inside fleetd, so queue passes, checks and backups keep going meanwhile.
- `[janitor]` is read when fleetd starts: restart fleetd after editing it.
