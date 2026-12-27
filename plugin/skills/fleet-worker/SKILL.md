---
name: fleet-worker
description: Use when FLEET_RUN is set or a goal or message hands this session a ticket from fleet to work in its own tab. Covers the brief, the status file, report.md, asking the manager when blocked and finishing.
---

# Fleet worker

You work one ticket in your own tab. A manager session watches you through the files
in `$FLEET_RUN`, and the owner may watch the tab too. Every command below is
`"$FLEET_BIN" <cmd>`.

## Files

| File | Written by | What |
|---|---|---|
| `$FLEET_RUN/brief.md` | manager | goal, context, acceptance checks, rules, limits |
| `$FLEET_RUN/status` | you, via `"$FLEET_BIN" set` | line 1 state, line 2 note |
| `$FLEET_RUN/report.md` | you | evidence at the end, or the question when blocked |
| `$FLEET_RUN/inbox.md` | manager | new messages for you |
| `$FLEET_RUN/inbox.now.md` | fleet | messages waiting at launch or relaunch, moved from `inbox.md`: read after the brief |

States: `working`, `blocked`, `review`, `done`, `failed`. Set it with
`"$FLEET_BIN" set working "short note"` at each milestone.

## Loop

1. Read the whole brief, then the repo rules file it names; repo rules beat your
   defaults.
2. Work only in the worktree the brief gives. Never switch branches elsewhere.
3. For code, write the failing test first and see it fail.
4. Run every acceptance check. A check you did not run is not passed.
5. Finish.

Read `$FLEET_RUN/inbox.md` before you set `review` or `blocked`: a message may wait there.
A message may arrive twice; act on it once.

## Blocked: ask

Blocked means you need a decision, access or information you cannot get yourself,
not that the task is hard. Reversible low-stakes choices: pick one and note it under
open issues. Otherwise write the question, the options and your pick in `report.md`,
run `"$FLEET_BIN" ask "<question in one line>"`, and stop. The answer arrives as a
message or in the inbox; then `"$FLEET_BIN" set working` and go on.

Not blocked: slow CI (wait with one monitoring until-loop), a failing test (debug
it), a tool you can install in the worktree.

## report.md

```
# <ticket> report
Result: <one line>
Branch/PR: <branch, PR URL>
Acceptance checks:
- [x] <check>: `<command>` -> <result>
- [ ] <check>: not met because ...
Files changed: <paths>
Open issues / follow-ups: <list or none>
```

## Finish

Write `report.md` (in the run dir, or `"$FLEET_BIN" report FILE`), then
`"$FLEET_BIN" set review "<one line>"`; it is refused without backtick-quoted commands
in the report. Use `done` only when the brief says no review is needed, and `failed`
with the reason when the task cannot be done as briefed. A review run ends with the
verdict command its brief names.

## Rules

- Never end your turn while work runs: start long jobs detached and wait with one
  until-loop.
- Do not merge, deploy, release or change ticket state unless the brief says so. Open
  PRs as drafts unless it says ready.
- Commits signed. If signing fails, set blocked; never commit unsigned.
- Secrets only through the 1Password CLI; never print them. Customer data never goes
  into tests, fixtures, reports, tickets, commits or PRs: use placeholders.
- Wrap builds and tests in `"$FLEET_BIN" lock <command>`. With `FLEET_LIGHT=1` or a
  light run, do not build or test locally; read CI. On a remote run, build on the
  host: `"$FLEET_BIN" vm sync`, then `"$FLEET_BIN" vm run -- <command>`.
