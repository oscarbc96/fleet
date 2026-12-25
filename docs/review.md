# Review queue

The queue holds what waits for you: PRs, tickets, decisions and docs. It lives in the fleet
state database and is rendered to `REVIEW.md` in the fleet state dir (`FLEET_STATE_DIR`).
`fleet review render` rewrites it and prints the path, also while fleetd is down.

## States

| State | Meaning |
| --- | --- |
| `pending` | waits for you |
| `changes` | you asked for changes |
| `fyi` | work the fleet finished on its own: read it, then mark it seen |
| `seen` | an FYI you read |
| `reviewed` | you are done with it |
| `merged`, `closed` | the PR reached that state on the forge |

Kinds: `pr`, `ticket`, `decision`, `doc`.

## Commands

    fleet review add GH-9 --url <url> [--kind pr] [--title t] [--note n]
    fleet review fyi GH-9 --url <url>      # records finished work as an FYI
    fleet review ls [--all] [--here]
    fleet review done '#3' [note]
    fleet review changes '#3' 'fix x'      # the manager gets a CHANGES event
    fleet review seen '#3' | --all
    fleet review reopen '#3'
    fleet review sync                      # move PR items to merged or closed now
    fleet review render | open

A reference is `#n`, a URL or a ticket. Adding the same URL twice does not duplicate the item.
In the dash: `d` done, `c` changes, `o` open, `S` seen; a `review_changed` event refreshes the
view.

## Items fleetd adds

Decisions: `ready_to_merge`, `relaunch_cap`, `failover_end`, `worker_failed`,
`tracker_write_failed`, `op_locked`, `op_missing`, `disk_low`, `no_manager`, `stalled`, `nudge_cap`,
`holder_stalled`, `failover_relaunch`, `manager_crash_loop`. Other items: `opencode_plugin`
(the plugin sent no event). Reasons use one snake_case spelling everywhere, and a decision that
also raises NEEDS_OWNER sends one ntfy push.
When a run closes with a pass verdict, an FYI is added
on its own (with the PR when there is one). The daemon moves PR items to `merged` or `closed`
when the forge says so.

`unseen-<state>` exists as a kind with no producer yet.

## Read-only bash count

Until the bash import milestone, `review ls` also shows how many items the old shell queue holds
(read-only). It is not merged into this queue.
