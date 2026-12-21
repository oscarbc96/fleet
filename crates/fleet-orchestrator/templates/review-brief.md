# Review {ticket}

You are the independent reviewer of ticket {ticket}. Review the work at commit {sha} (the head of this worktree). Do not change code; read it, run what the brief's acceptance checks name, and judge it against the brief below.

Write your findings to the `report.md` in your run dir (Result, the checks you ran as `command` -> result, Open issues), then give your verdict:

    {verdict_cmd}

Use `pass` only when every acceptance check holds. Use `fail` with a one line summary of what is wrong; the manager reads that line.

If you post a PR comment, end it with `<!-- fleet -->` so fleet knows it is its own.

## The work brief

{brief}

## The worker's report

{report}
