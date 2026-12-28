# Parked workers

A worker whose run is in `review` waits for a verdict, but its process keeps its memory. When queued work waits only for memory, fleet ends the process of one such worker and keeps its session. The run stays in `review`, its tab closes, and `fleet ls` shows `parked` (`review PARKED` in `fleet top`).

## When a worker is parked

At most one per queue pass, the longest idle first, with at least 10 seconds between two. The pass after that measures memory again. A worker is parked only when all of this holds:

- Memory is the only thing the queued run waits for: not a slot, disk, load, an account, a host or one of its own requirements.
- Its run is in `review` and is not a review run or a run with the `reviewer` persona.
- It is idle and no message waits in its inbox.
- Its input box is empty, and nothing the owner typed is elsewhere in the tab: no stashed draft in Claude (ctrl+s), no dialog or menu open over opencode's input box. Claude cuts the line that says "draft stashed" when other notices, such as a paused goal, do not fit beside it. A worker whose line may be cut is not parked, and neither is one in a tab narrower than 40 columns.
- Its session can be resumed: Claude has the transcript on disk, opencode has a session that got its first message.
- It runs no command of its own in the background, for example a shell that waits for CI. MCP servers and other helpers beside the agent do not count.
- Its tab has no second pane.

## What wakes it

`fleet say`, a red check, a pull request finding that goes to the worker, and `fleet relaunch`. The worker resumes the same session on the same account, with the same persona, model, effort and worktree, and gets the message once. A failed review verdict does not wake it by itself, the `fleet say` after it does.

`fleet relaunch` needs a free worker slot, as a new spawn does: with none, the run is queued and the command says why (`--force` starts it now). When the launch takes longer than about 20 s the command says `launching RUN, see fleet peek/ls` and exits 0: fleetd finishes the launch, and a failure then shows on the run, as an event and as a `spawn_failed` notice to the manager. A run that still waits for the queue to give it a slot is answered `queued RUN: ...` instead. While a relaunch is under way a second plain `fleet relaunch` gets the same answer and starts nothing; with `--force`, `--replace`, `--host` or an override it is refused. The wakes fleet makes on its own start at once. When the account of the session is at its limit the run waits in the queue, shows the reason and keeps its message. When the session cannot be resumed the worker starts fresh with a handoff note and still gets the message.

`fleet close` and `fleet stop` work on a parked run. A restart of fleetd keeps it parked.

## Turn it off

In `<config dir>/config.toml`:

```toml
[capacity]
park_idle_review = false   # default true
```

Restart fleetd after the change.

Each park writes one `PARKED` line to `drain.log` and one `PARKED` event, which does not wake the manager.

## Limits

Work that an idle agent runs inside its own process, or a job it detached completely, is not seen.

Workers that hub mode placed on another Mac are not parked.

If a project's host requirements change to exclude this Mac while a worker is parked, its next wake still starts here, where its worktree is.

When fleetd stops, or Rex gives no answer, while a tab is being closed and the worker lives on, `fleet ls` and `fleet peek` show `parked` until the next launch or park. `fleet say` still reaches it.
