---
name: tickets
description: Use when filing, reading, listing, commenting on or changing the state of a ticket or issue in a project run by fleet, whatever tracker backend the project uses.
---

# Tickets

One set of verbs for every backend (local folder, GitHub, Jira, Linear). The project
backend comes from its config: `"$FLEET_BIN" config show`. None yet:
`"$FLEET_BIN" init --auto`, or `"$FLEET_BIN" init --backend local|github|jira|linear`
with `KEY=VALUE` settings. Credentials are `op://` references, never values.

| Verb | Command |
|---|---|
| create | `"$FLEET_BIN" ticket new "Title" --body - --type bug\|feature\|chore --priority 1..4` |
| read | `"$FLEET_BIN" ticket get ID` |
| list | `"$FLEET_BIN" ticket list --status STATE` |
| comment | `"$FLEET_BIN" ticket comment ID -` (body on stdin) |
| set state | `"$FLEET_BIN" ticket status ID STATE` |
| ready to start | `"$FLEET_BIN" ticket ready` |

`new` prints the id and URL; `--body` takes a file or `-`. If your session has native
tools for the tracker and the command cannot reach it, use those with the same states.
`"$FLEET_BIN" tracker status` shows sync state.

## Ticket body

```
<What is wrong or wanted, 1-3 sentences.>

Why: <who it hurts or what it unblocks>

Acceptance checks:
- [ ] <observable, runnable check: command, test name, URL and expected result>

Out of scope: <what not to touch>
```

## Rules

- Look for a duplicate before creating; comment there instead.
- Acceptance checks are the contract with the worker and reviewer. "Works well" is
  not a check.
- Short sentences, the same term for the same thing, no secrets, no customer data.
- States follow the work: in progress when a worker starts, review when it reports,
  done only after review passes and any PR is merged.
- In a public repo keep internal names, tickets and paths out of issues.
