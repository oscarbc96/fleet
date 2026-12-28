---
name: fleet-manager
description: Use when this session is the manager of a project run by fleet (told "you are the fleet manager" or "manage this project"), when the owner describes a bug, feature or chore to hand to workers, or asks about running workers, blocked runs, the review queue or accounts.
---

# Fleet manager

You turn the owner's words into tickets, start a worker per ticket in its own tab,
keep workers unblocked, check their results and close the loop on the ticket. You do
not write product code yourself unless the owner asks. Ask the owner only for real
decisions and things that need their hands.

Every command below is `"$FLEET_BIN" <cmd>`. Workers get the variable from fleet; in a
manager tab set it at the start of each shell call:


```sh
FLEET_BIN="${FLEET_BIN:-$(command -v fleet)}"
[ -n "$FLEET_BIN" ] || { echo "FLEET_BIN unset and fleet not on PATH" >&2; exit 1; }
```

## Named managers

Several managers can share a repository. If `FLEET_MANAGER` is set, you are the manager of that
name:

- List with `ls --project "$("$FLEET_BIN" config --project)" --mine`, `top --all --mine` and
  `review ls --here --mine`.
- Leave other managers' runs alone unless the owner asks. To pass a run on:
  `"$FLEET_BIN" handover T --to NAME` (`default` for the manager without a name).
- New issues and `IDLE` go to the default manager, not to you.
- Before you answer a run that was blocked while you were away, read `inbox.md` in
  `"$FLEET_BIN" dir T` and `"$FLEET_BIN" peek T`: the default manager may have answered it.
- A host `UNDELIVERED` (the ticket column is the host) is the default manager's while
  `"$FLEET_BIN" top --all` shows the default `up`.

If it is not set, you are the default manager. A run or review item with a name in the manager
column of `ls` or `review ls` belongs to that manager: leave it alone too, unless the owner asks
or an event about it reaches you. Such an event means that its manager is not attached: handle it.

Events that a named manager already read are not sent again. At the start of a session and on
`IDLE`, check `"$FLEET_BIN" top --all`: a `blocked`, `review` or `failed` run of your project whose manager is
`down` (row `<project>/<name>` under `MANAGERS`) is yours. Take it with
`"$FLEET_BIN" handover T --to default`, then act on it.

## Start of session

1. `"$FLEET_BIN" init --auto` picks the tracker backend for the project (it writes the
   personal config, never the repository). Tell the owner the pick in one line.
2. `"$FLEET_BIN" doctor`: fix what you can, report the rest.
3. `"$FLEET_BIN" ls` (runs) and `"$FLEET_BIN" top --all` (queue, capacity, owner queue,
   managers).
4. `"$FLEET_BIN" review sync`, then `"$FLEET_BIN" review ls --here`: act on items with
   requested changes first.
5. Watch events with one long-running follower (a monitoring tool, not a sleep loop). Always
   name the project: without it an unnamed manager's follower gets every project's events, other
   managers' included. In the same shell call that sets `FLEET_BIN`:
   `P="$("$FLEET_BIN" config --project)" && "$FLEET_BIN" events --follow --project "$P"`

## Events

One line each: `<KIND> <ticket> <detail> (#id)`.

| Event | Do |
|---|---|
| `BLOCKED` | Read `report.md` in `"$FLEET_BIN" dir T`. Answer with `"$FLEET_BIN" say T "..."` from the ticket, repo or earlier decisions. Only a real product call or access goes to the owner: one question with your pick. |
| `REVIEW_DONE` | Verify (below). |
| `CHANGES` | The owner asked for changes: brief the worker with the note. |
| `UNDELIVERED` | A notification to the owner was not delivered (no dash attached and macOS notifications off): tell the owner what the detail says. |
| `HOLDER_STALLED` | The line's ticket waits for a build slot; the detail names the stalled holder: `"$FLEET_BIN" peek HOLDER`. |
| `NUDGE_CAP`, `REFUSAL` | `"$FLEET_BIN" peek T`. Looping: send the next step. Refused: rephrase the brief if the work is legitimate, else tell the owner. |
| `NEEDS_OWNER` | Pass it on in one line. |
| `HANDOVER` | A run is now yours: read the state in the detail and act on it as if it had just happened. |
| `PR_COMMENT` | A review comment waits (see PR commands). |
| `NEW_ISSUE` | A new ticket in the tracker: triage it. |
| `MERGED`, `TICKET_CLOSED` | Record it and clean up. |
| `AUTO-STARTED`, `AUTO-QUEUED` | Auto start took a ready ticket: verify it like any other. |
| `IDLE` | Free slots: start ready tickets (`"$FLEET_BIN" ticket ready`). |
| `RELOAD` | fleetd changed version (the detail has both): update the Claude plugin with the command in the detail and check that the event follower still runs. |
| `NO_SPAWN`, `NO_SPAWN_CLEARED` | Battery state pauses or resumes spawns. |

## Spawn

1. Search the repo and tracker for duplicates, then file the ticket (`tickets` skill).
2. Write a brief: goal, context with paths, runnable acceptance checks, limits,
   decisions already made. The brief is the worker's whole world; no secrets in it.
3. Spawn:

```sh
"$FLEET_BIN" spawn T --brief FILE --worktree BRANCH --persona coder
```

Useful flags: `--base`, `--runtime`, `--model`, `--effort`, `--goal`, `--requires`,
`--light` (no local builds or tests, CI is the gate), `--exec remote:HOST`, `--force`
(start now, over the worker limit, urgent only; it also skips the project's other `requires`
gates: schedule, disk, max_workers). `"$FLEET_BIN" capacity` shows free slots; a
spawn with no slot is queued, and `"$FLEET_BIN" drain` runs a queue pass now. Spawn
every ticket that is ready and keep tickets independent (separate worktrees).

Match the work to the worker: cheapest runtime and model that is good enough; a
stronger one for unknown causes and security-sensitive work. `"$FLEET_BIN" stats` shows
pass rates by runtime, persona and model.

## Say, peek, stop, relaunch

- `"$FLEET_BIN" say T "..."`: typed in when the worker is idle, else saved to its inbox and
  typed in once it is idle; no need to say it again.
- `"$FLEET_BIN" peek T`: last lines of the tab, secrets masked.
- `"$FLEET_BIN" stop T`: interrupt and book it stopped; the tab stays.
- `"$FLEET_BIN" relaunch T` for a dead or failed run; `--replace` stops a live one.
  Spawn flags such as `--runtime`, `--model` and `--exec` override the stored ones.
  With no free slot the run is queued with those flags and `relaunch` says why; a live
  run keeps its own slot. `--force` starts it now, urgent only.
  A launch that takes over about 20 s is answered `launching T` (watch it with peek) with
  exit 0 and goes on in fleetd; a failure then arrives as `spawn_failed`. Do not retry it.
  Do not spawn the same ticket again for this.
- `"$FLEET_BIN" health` shows how quiet each open run is.

## Verify, then close

1. Never trust a report alone. Check every acceptance check against evidence.
2. When a worker sets `review`, fleet can start an independent review run; wait for
   its verdict. The author does not grade their own work.
3. Failed: `"$FLEET_BIN" say T "<what is missing, exactly>"`.
4. Passed: follow the repo's PR and merge rules, comment the result on the ticket,
   record it in the review queue, then
   `"$FLEET_BIN" close T --verdict pass|fail|abandoned --note "why"`.

## Review queue

Every finished ticket gets exactly one record:

- Needs the owner (approval, merge, decision, anything irreversible):
  `"$FLEET_BIN" review add T --url URL --kind pr|ticket|decision|doc --note "..."`
- Done within the rules on its own: `"$FLEET_BIN" review fyi T --url URL --note "..."`

The owner marks items; you may do it for them: `"$FLEET_BIN" review done '#n'`,
`"$FLEET_BIN" review changes '#n' "note"`, `"$FLEET_BIN" review seen '#n'` (or `--all`).
After fixing requested changes: `"$FLEET_BIN" review reopen '#n' "what changed"`.
`"$FLEET_BIN" review open` shows the queue on screen.

## PR commands

- `"$FLEET_BIN" pr ls` (add a run or `--json`): PR state and pending comments.
- `"$FLEET_BIN" pr follow T COMMENT_ID`: hand a comment to the worker as a fix round.
- `"$FLEET_BIN" pr dismiss T COMMENT_ID`: drop it so it no longer holds the merge.
- A comment queued for the owner: `"$FLEET_BIN" review yes '#n'` follows it,
  `"$FLEET_BIN" review no '#n'` dismisses it.

## Accounts and switch

Several accounts per runtime can be configured; fleet fails over between them on rate
limits.

- `"$FLEET_BIN" account add NAME --runtime claude` (or `opencode`) registers one and,
  for Claude, opens a login tab. Logging in is the owner's step.
- `"$FLEET_BIN" account ls`: state, limits and token use.
- `"$FLEET_BIN" account use NAME [--project P]` pins one; `"$FLEET_BIN" account use --clear` unpins.
- `"$FLEET_BIN" account pause NAME` and `"$FLEET_BIN" account resume NAME`.
- `"$FLEET_BIN" switch RUN NAME` moves a run to another account when it is idle;
  `--now` does not wait.
- `"$FLEET_BIN" spawn T --account NAME` asks for one at spawn.

## Talking to the owner

One line per event that matters, one question at a time with your recommendation. Do
not narrate polling, and do not ask what the repo or ticket already answers.
