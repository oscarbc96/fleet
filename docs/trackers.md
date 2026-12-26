# Trackers and auto start

A project reads its tickets from one tracker: a folder of Markdown files, GitHub issues, Jira
or Linear. fleetd mirrors the tickets it needs, writes state changes back through an outbox and
can start ready tickets on its own.

## `[tracker]`

Set it in the project's `.fleet.toml` or the personal layer. The defaults come from the embedded
config.

| Key | Default | Used by |
| --- | --- | --- |
| `backend` | `local` | all: `local`, `github`, `jira`, `linear` |
| `poll` | `2m` | all: time between syncs |
| `write_retries` | `5` | all: tries before a write becomes a review item |
| `ready_label` | `fleet` | GitHub label, Jira label (a ticket is ready when it carries it) |
| `dir` | `.fleet/tickets` | local |
| `prefix` | `T` | local ticket ids (`T-1`) |
| `repo` | from `origin` | GitHub (`owner/name`) |
| `base_url` | none | Jira site URL |
| `project_key` | none | Jira project |
| `team` | none | Linear team key |
| `auth.token` | none | an `op://` reference (GitHub, Jira, Linear) |
| `auth.email` | none | Jira: an `op://` reference or a plain address |
| `states.in_progress`, `states.review`, `states.done`, `states.cancelled` | adapter default | Jira and Linear state names |

Ticket ids are `GH-<n>` on GitHub, the issue key on Jira and Linear, `T-<n>` for local folders.

## Seven states

`todo`, `ready`, `in_progress`, `blocked`, `review`, `done`, `cancelled`.

| State | GitHub | Jira | Linear |
| --- | --- | --- | --- |
| todo | open, no label | category "To Do" | backlog or unstarted |
| ready | open with `ready_label` | "To Do" with `ready_label` | unstarted with `ready_label` |
| in_progress | label `status:in-progress` | other "In Progress" states | started |
| blocked | label `status:blocked` | state named "Blocked" | none: refused with a no-transition error |
| review | label `status:review` | `states.review` or "In Review" | `states.review` |
| done | closed as completed | category "Done" | completed |
| cancelled | closed as not planned | `states.cancelled` or "Cancelled" | canceled |

A Jira or Linear transition that does not exist prints the ones that are available.

GitHub and closed issues: an explicit `fleet ticket status GH-7 <state>` (by you or a worker)
reopens a closed issue for `todo`, `ready`, `in_progress`, `blocked` and `review`.
Writes that follow run state (the outbox: a run starts, goes to review, and so on) write nothing
on a closed issue, so an issue you closed outside fleet stays closed and `TICKET_CLOSED` is the
signal.

## Ticket labels and front matter

A ticket can set config for its own run with labels `fleet:KEY=VALUE`. In a local folder the front matter line `fleet.KEY: VALUE` means the same:

    ---
    title: Tidy the docs
    fleet.exec: light
    ---

Keys: `exec`, `runtime`, `persona`, `model`, `effort`, `requires.<field>`, `guards.secrets_allow` (comma list) and `guards.exec.<level>.block` (comma list). Unknown keys are ignored, and `fleet spawn` prints a warning for each.

A ticket may only tighten policy. A wider `exec`, or a `secrets_allow` entry outside the project's prefixes, refuses the spawn and names the label. Block lists are added to the project's. A looser `requires` value has no effect. `requires.max_workers`, `requires.hosts` and `requires.not_hosts` are refused. A review run keeps the guard of its work run. If the tracker cannot be read, the spawn is refused.

    fleet config show --ticket T-1 --explain exec    # which layer sets a key and which wins

## Auth

Tokens are `op://` references read through 1Password. For GitHub the order is
`FLEET_GITHUB_TOKEN`, then `tracker.auth.token`, then the global `[github] token`, then
`gh auth token`. A read token is cached for ten minutes. A locked 1Password raises one
`NEEDS_OWNER op_locked` alert and pauses the sync; unlocking clears it and the sync resumes.
When `op` is not on fleetd's PATH the sync pauses the same way, the alert is `op_missing`, and the next
answer from `op` clears it. Queued writes wait in both cases.

## `[orgs]` and `init --auto`

`[orgs."<owner>"]` in the global config maps a repository owner to a backend. `*` is the
fallback. Keys: `backend`, `if_public` (backend used when the repo is public), `repo`, `team`,
`base_url`, `project_key`.

    [orgs."my-org"]
    backend = "github"

    [orgs."*"]
    backend = "local"

`fleet init --auto` matches the owner of `origin` (any git host), then writes `[tracker]` to the
personal layer, never into the repository. With no rule the backend is `local`. If the repo
already has a `.fleet.toml` it refuses and prints a block to paste. `--dry-run` shows the choice.

## Sync and outbox

Each poll lists tickets changed since the last cursor (GitHub uses ETags and `since`). A ticket
that becomes ready raises `NEW_ISSUE` once. A ticket closed while its run is live raises one
`TICKET_CLOSED`; the run is left alone.

State changes, PR links and comments are queued in the store and delivered after each sync, in
order per ticket, so a tracker outage never blocks a run. Failed writes back off and retry. After
`write_retries` failures the write is dropped and one `tracker_write_failed` review item is
raised. A network error waits and never gives up. While `op` is locked the outbox pauses.

A local ticket file that cannot be parsed is not retried. The project gets one
`tracker_write_failed` item listing the affected tickets; a later state write that succeeds, or a
write that finds the ticket deleted, takes its ticket off the list, and the item closes when the
list is empty. Resolving the item restarts the list: the next lost
write raises a new item.

## Auto start

    [auto_start]
    enabled = false
    max = 2
    every = "5m"
    retry_after = "1h"

Every `every`, fleetd starts the oldest ready tickets of each project, up to `max` runs, with a
brief built from the ticket. It raises `AUTO-STARTED <id>` (or `AUTO-QUEUED <id>` when the
slots are taken, and always for a remote project, whose host decides,
except on a hub without local room whose worker takes the run: that is `AUTO-STARTED`) instead of `NEW_ISSUE`. A ticket whose run failed is not tried again before
`retry_after`. `fleet auto-start run` runs a pass by hand (`--dry-run` shows what would start).

`[auto_manage]` (off by default) opens a manager tab running `auto_manage.command` (default
`["claude", "-n", "{project} manager"]`; a `fleet manage` command comes with a later release)
when a judgment event has waited for `after` and no manager is open: one
alert, one review item, one tab. Without a Rex session the tab is skipped; the alert and the
item still fire.

## Commands

    fleet ticket new "title" [--body ...] [--type bug|feature|chore] [--priority n]
    fleet ticket get GH-7
    fleet ticket list [--status ready]
    fleet ticket ready            # ready tickets without an open run: ID, title, URL
    fleet ticket status GH-7 review
    fleet ticket comment GH-7 "text"
    fleet tracker status          # last sync, errors, outbox size
    fleet tracker sync [--full]
