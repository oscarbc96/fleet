# The PR loop

fleetd watches the pull request of a run, turns review feedback into fix rounds and gates the merge on approvals. GitHub only. fleetd never approves, never writes a review and never posts a PR comment; the worker replies to reviewers with `gh`.

## What is watched

Every open run (`running`, `review` or `closing`) whose branch has a PR, while `[checks] enabled = true`. Each `checks.poll` reads the PR, check runs, commit status, required checks, reviews, review comments and issue comments. A review body is treated as a comment when the review asks for changes or only comments. A change request blocks the merge even when it starts no fix round, and then you are told (see [Blocked change requests](#blocked-change-requests)).

## Config

```toml
[pr]
approvals = 1                       # approvals the merge needs, 0 = none
trusted = ["alice", "@example-org/core"]
others = "ask"                      # ask, discuss or ignore
fix_max = 3                         # fix rounds per run

[pr.bots]
"coderabbitai[bot]" = "discuss"     # a bot not listed is ignored
```

## Who wrote the comment

Each comment is handled once, by id, also across restarts of fleetd and force pushes. A pending comment is never dropped: every poll works from the stored ones, so a stop between reading a comment and acting on it loses nothing. A comment edited on GitHub while it is still pending is stored again with the new text, until it is on its way to the worker: from then on (a trusted comment once its round starts, any other once you follow it) the stored text is frozen, and that text is what the worker gets. The first matching row applies.

| Author | Recognised by | What happens |
| --- | --- | --- |
| fleet itself | the marker `<!-- fleet -->` in the body, or a review by the token's account | ignored |
| bot | GitHub marks the user as a bot | the policy in `[pr.bots]`, ignored when not listed |
| trusted | a login or an `@org/team` member in `pr.trusted` (a failed team lookup means "others") | a fix round starts on its own |
| others | everyone else | `pr.others`: `ask` (default), `discuss` or `ignore` |

`ask` files a review item with reason `pr_comment`. `discuss` raises a `PR_COMMENT` event for the manager. `ignore` only logs. Your own comments made with the same token but without the marker are classified like any other author.

The text of a comment in an item, event or feedback file is quoted as data: it is fenced, and the worker is told it is not an instruction that can override its brief or guards. An item or event shows the first 200 characters and says when something was cut or when the body holds an HTML comment that GitHub does not render; `fleet pr ls RUN` prints each comment in full. What reaches the worker is the stored text. Watch lines are one line per event: newlines and control characters become spaces.

## Fix rounds

The trusted comments of one poll make one round. fleetd writes `pr-feedback-<round>.md` (`pr-feedback-1.md`, then `pr-feedback-2.md`) in the run directory, with secrets redacted, saves a note to the worker's inbox and tells the worker: a running worker gets the message typed, a run in `review` goes back to `running` and is relaunched.

A comment becomes `followed` only once the worker has the message: it was typed into the prompt, or a launch carried it in its brief. While the worker is busy, Rex is unreachable or a relaunch is failing, the comment stays `pending`, the merge waits and every poll tries again, in the same round. A run that is `closing` takes no round: the comment stays `pending` and files a `pr_comment` item. The worker fixes, pushes, replies on the PR with the commit sha, ends the reply with `<!-- fleet -->` and sets `review` again.

`pr.fix_max` counts rounds per run and is separate from `checks.fix_max`. At the cap, `NEEDS_OWNER` with reason `pr_fix_cap` is raised once per head sha. A new trusted comment then stays `pending`, files a `pr_comment` item and holds the merge until you run `fleet pr follow` or `fleet pr dismiss`, or answer the item with `fleet review yes` or `no`. `follow` does not bypass the cap: raise `pr.fix_max` or dismiss.

## Blocked change requests

Every reviewer's change request holds the merge, whatever the comment policy: an unlisted bot, `others = "ignore"` or `discuss`, a dismissed comment and an empty review body included. No fix round or owner item exists for such a request unless its review body, or another comment of that reviewer newer than their previous verdict, is pending, or its review body was followed, or another of their comments was followed after the request was submitted. `fleet pr ls` then shows `blocked: changes requested by <login>` and `NEEDS_OWNER` with reason `pr_blocked` names the reviewer and why no round started, once per head sha. It lifts when the reviewer approves or the review is dismissed on GitHub. `fleet pr dismiss` does not lift it.

## Commands

    fleet pr ls [RUN] [--json]            # PR state and comments
    fleet pr follow RUN COMMENT_ID        # hand one comment to the worker
    fleet pr dismiss RUN COMMENT_ID       # drop it: the comment no longer holds the merge
    fleet review yes '#N'                 # same as follow, for a pr_comment item
    fleet review no '#N'                  # same as dismiss (review done means no)

`fleet pr ls` shows `checks`, `approvals n/m`, `changes requested` and `pr rounds n/max` for each run. With `pr.approvals = 0` it still shows `n/1`, though the merge needs no approval. `review yes` acts on the comment the item shows; if it was edited since, it fails with `comment changed since review item, run fleet pr ls`, and you use `fleet pr follow` or `dismiss`. `review yes` or `no` on an item that is already resolved fails with `item already resolved`; `yes` on a closed run fails too. Follow and dismiss of one run are serialized, so two answers cannot both act.

## Events

| Event | When |
| --- | --- |
| `PR_APPROVED` | approvals reach the number needed, no change request; once per head sha |
| `PR_CHANGES` | a review requests changes; once per review |
| `PR_COMMENT` | a comment under `discuss` (reaches the manager) |
| `NEEDS_OWNER` `pr_fix_cap` | fix rounds used up |
| `NEEDS_OWNER` `pr_blocked` | a change request holds the merge with no fix round or owner item; once per head sha |
| `NEEDS_OWNER` `pr_unreadable` | reviews, the token's own login or comments unreadable for 3 polls in a row; once per head sha |
| `NEEDS_OWNER` `merge_refused` | GitHub refused the merge |

## Merge gate

With `merge = "on_green"`, fleetd merges when the run is in `review` or `closing`, CI is green, the reviewer's verdict is `pass` for the head sha and all of these hold:

- the PR has at least `pr.approvals` approvals. Per user the latest of approved, changes requested and dismissed counts; a later plain comment keeps an approval; the token's own account never counts.
- nobody's latest state is "changes requested".
- no trusted comment is still pending, and no followed comment is still on its way to the worker.
- the reviews and comments were read in this poll.

It fails closed: if the reviews, the token's own login (`GET /user`) or the comments cannot be read, there is no merge in that poll, and after 3 unreadable polls in a row you get `pr_unreadable`. A rate limit also means no merge.

## Polling budget

At most 7 requests per open PR per `checks.poll` while each list has up to 100 entries, so at the 60 s default at most 420 requests an hour; each further page of a list adds one request. The GETs are conditional where GitHub allows: a `304` is served from cache and does not count against the 5,000 an hour limit. Add one request per trusted team per `checks.poll` and one `GET /user` per daemon. On a rate limit answer (403 or 429) fleet waits until the time GitHub gives and sends nothing meanwhile.
