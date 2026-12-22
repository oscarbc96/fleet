# Spike: Claude resume across `CLAUDE_CONFIG_DIR`s

Can a session started under one `CLAUDE_CONFIG_DIR` be resumed under another after copying its
transcript? Run with:

    cargo run -p fleet-orchestrator --example claude_resume_spike -- all

It needs no login. The real `claude` runs in `-p` mode with a cleared environment, `HOME` and both
config dirs under a temp dir, the API pointed at a localhost stub, and a trap proxy that must record
nothing (A5). `FLEET_SPIKE_CLAUDE` selects another binary.

Limits of this result: the stub replies with plain text only, so thinking-block signatures and
account binding on the server side are not covered (that is Part B). The trap sees only traffic that
honours `HTTP_PROXY`/`HTTPS_PROXY`, and it cannot record a CONNECT to an IP literal (wiremock
panics on it), so A5 can miss one.

`RESUME_ARGV` was proven only after the A3 resume had already appended to the copied transcript; it
was not run on a freshly copied one. Part B covers the fresh case.

## Result 2026-12-22

```text
A1 start-in-a: PASS slug=<tmp-slug>-work transcript=true request-has-marker-1=true exit=0 stdout="stub-reply-1" stderr=""
A2 control-no-copy: PASS exit=1 stdout="" stderr="No conversation found with session ID: 11111111-1111-4111-8111-111111111111"
A3 resume-after-copy: PASS lines=24->34 missing-in-request=[] exit=0 stdout="stub-reply-1" stderr=""
A4 fork-with-our-id: PASS transcript=true missing-in-request=[] exit=0 stdout="stub-reply-1" stderr=""
A5 isolation: PASS trap recorded 0 requests
V1 claude-version: INFO 2.1.354 (Claude Code)
O1 opencode-auth: INFO exit=Some(0) help=DESCRIPTION manage integrations and credentials USAGE opencode auth <subcommand> [flags] GLOBAL FLAGS --help, -h Show help information --version, -v Show version information --wizard Start wizard mode for a command --completions <bash|zsh|fish|powershell|sh|pwsh> Print shell completion script (choic
P1 plugin-update: INFO exit=Some(0) update-listed=true
T1 probe-trap: INFO trap after probes recorded 0: []

A1: PASS slug=<tmp-slug>-work transcript=true request-has-marker-1=true exit=0 stdout="stub-reply-1" stderr=""
A2: PASS exit=1 stdout="" stderr="No conversation found with session ID: 11111111-1111-4111-8111-111111111111"
A3: PASS lines=24->34 missing-in-request=[] exit=0 stdout="stub-reply-1" stderr=""
A4: PASS transcript=true missing-in-request=[] exit=0 stdout="stub-reply-1" stderr=""
A5: PASS trap recorded 0 requests
FORK_WITH_SESSION_ID: yes
RESUME_ARGV: --resume {old} --fork-session --session-id {launch_id}
claude --version: 2.1.354 (Claude Code)
OPENCODE_AUTH_SWITCH: yes
OPENCODE_AUTH_SWITCH_USAGE: switch switch the active account for an integration
opencode --version: opencode v2.6.6
PLUGIN_UPDATE_CMD: claude plugin update fleet@fleet
DECISION: resume-optin
```

## Part B (owner, pilot day)

Needs a second real Claude account. Run by the owner, not by an agent.

1. With accounts `a` and `b` logged in through `fleet account add` and `[switch] claude = "resume"`
   set, run a Claude worker on `a` for a few turns with thinking on.
2. `fleet switch RUN b`.
3. PASS when the worker continues on `b` with its context, no API 400 mentions a signature or the
   transcript, and tokens of the new launch book to `b`.
4. The owner records `PART_B: pass|fail` and the date. On pass the owner keeps `claude = "resume"`;
   on fail sets `"handoff"`.

PART_B: pending
