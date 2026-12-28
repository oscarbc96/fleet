# opencode workers

fleet runs opencode workers with an isolated data and config dir per run and a small TypeScript
plugin (`fleet-opencode`) that reports status, tool activity and usage back to fleet and blocks
guarded shell commands. This page first says how to use them, then records what the plugin and
driver are built on (the spike).

## Usage

    fleet doctor                                   # opencode, seed and plugin lines must be ok
    fleet spawn DEMO-12 --runtime opencode --model fake/model-a --rounds 3
    fleet say DEMO-12 "use the existing helper"
    fleet close DEMO-12 --verdict pass

`fleet spawn` needs a model for opencode: `--model`, or `opencode.default_model` in the config.
Without either it fails with `opencode run has no model`. An effort (`--effort`) is appended to
the model as `<model>#<effort>`.

### Runtime config

`[runtimes.opencode]` ships in the default config (`command = "opencode"`, `model_flag =
"--model"`, `hooks = false`). `hooks = false` means opencode does not load the Claude hooks, so
fleet never flags it as stalled from missing beats; the plugin sends the beats instead.

The `[opencode]` table:

| Key | Default | Meaning |
| --- | --- | --- |
| `rounds` | `8` | Prompt rounds a run may use (see below). |
| `plugin_wait` | `60s` | How long fleetd waits for the first plugin event of a launch, and at most 45 s of it for the composer to be ready (see [First message](#first-message)). |
| `default_model` | empty | Model used when `--model` is not given. |
| `kit_dir` | empty | Kit directory; empty means `<state dir>/opencode-kit`. |
| `tools` | a list of common tools (`rg`, `gh`, `op`, `node`, ...) | Tools whose real binary directory goes on the worker's `PATH`; mise shims are skipped. |

`backoff_start`, `backoff_max` and `retry_cap` are accepted in the table but nothing reads them
yet.

The opencode binary is `opencode` on `PATH`, or `FLEET_OPENCODE_BIN`; a mise shim is never run:
fleet uses the binary behind it, or fails naming the shim. The owner's own opencode
data dir is `~/.local/share/opencode`, or `FLEET_OPENCODE_HOME`.

### Isolated environment

The worker starts through `env -i`, so nothing of the owner's shell leaks in. It gets its own
`XDG_DATA_HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME` and `XDG_CACHE_HOME` under the run dir
(`data/`, `config/`, `state/`, `cache/`), an empty `ZDOTDIR`, `MISE_DISABLED=1`, `HK=0`,
`OPENCODE_DISABLE_AUTOUPDATE=1`, `OPENCODE_DISABLE_MODELS_FETCH=1` and
`OPENCODE_CONFIG_CONTENT={"lsp":false,"formatter":false}` (the launch adds more, see below). It
also gets `FLEET_RUN`, `FLEET_TICKET`, `FLEET_EXEC`, `FLEET_BIN` and `FLEET_LAUNCH`.

From the owner it gets `HOME` (fleet, git, ssh, cargo and `op` need it) and, when they are set for
fleetd, `USER`, `LOGNAME`, `TMPDIR` and `LANG`. It also gets `GH_CONFIG_DIR` (see below). No other
variable is passed, so no token (`GH_TOKEN`, `GITHUB_TOKEN`) is in its environment.
`SSH_AUTH_SOCK` is left out on purpose: it would let the worker use every key in the agent. An
agent named in `~/.ssh/config` (`IdentityAgent`) works without it.

Workers act on GitHub with the owner's `gh` login and its full permissions: whatever the owner can
do with `gh`, a worker can do too. `GH_CONFIG_DIR` points at the owner's gh config dir: fleetd's own
`GH_CONFIG_DIR` if set, else `$XDG_CONFIG_HOME/gh`, else `$HOME/.config/gh`. It is left out when
that directory does not exist.

`FLEET_BIN` is never a mise shim when mise can name the binary behind it. The shim is mise itself:
it does not find its data under the run's `XDG_*`, and it refuses to run in a folder with an
untrusted `mise.toml`, so the guard would deny every command. fleet asks mise at each launch and
uses the path through mise's `global` or `latest` link (`.../installs/<tool>/global/fleet`), which
follows an upgrade that removes the old version. If no link points at the active version, it is
the path of that version, and the run needs a `fleet relaunch` once mise removes it.

opencode always runs with `--standalone`, `--auto`, and a session id that the run keeps across launches
(`ses_fleet<ticket><epoch>`).

The opencode 2.3+ TUI has no `--agent` or `--model` flag, so the launch adds the persona and the
model to `OPENCODE_CONFIG_CONTENT`: `default_agent`, `model`, `agents.<persona>.model` and
`agents.<persona>.mode`. `agents.<persona>.model` makes the run's model win over a `model` line in
the persona's agent file. `mode` is `primary`, because opencode merges a project's agent of the
same name (`.opencode/agents/<persona>.md`) over fleet's file: with `mode: subagent` there, the
persona cannot be `default_agent` and opencode falls back to `Build` without a warning. Such a
project file still replaces the prompt of fleet's persona; model and mode come from the launch. The
launch does not pass `--prompt` either: fleet types the first message (see [First message](#first-message)).

A resumed session keeps the model, effort and persona it started with, whatever the config says.
So a relaunch that changes any of them (`fleet relaunch --model`, `--effort`, `--persona`, or a
failover to another model) starts a new session. A relaunch that changes none of them resumes the
same session. fleet compares with `<run dir>/oc_launch.json`, written once a launch is confirmed.
When that file is missing or is not UTF-8 text, it compares with the session row in the run's db,
and starts a new session when a value differs or cannot be read. A file with any other content than
this launch would write (empty, corrupt or out of date) also starts a new session.

Whenever the session of a relaunch holds no message yet, its first message says that the
conversation is new and points the worker at the brief and `report.md` in the run dir. That is the
case after a changed value, after a switch from another runtime (`--runtime opencode` or a
failover), and after a launch that failed before its first message.

### First message

opencode runs a `--prompt` before it has loaded its agents and models, so the first turn could go
to the `build` agent on another model. fleet types the message instead, for new and relaunched
runs:

1. It waits until the composer's last line shows the persona, model and effort of the launch, for
   example `Coder auto · Model A Fake · high`. The plugin writes the model's display name to
   `<run dir>/oc-ready.json` when opencode offers the model. The wait is `plugin_wait`, at most
   45 s.
2. It pastes the whole message once and presses enter. The run is still `spawning` and its lock is
   held, so a `fleet say` or a continue text always comes after it.
3. It reads the session row in the run's db for up to 10 s. opencode stores persona, model and
   effort only together with the first message, so this check cannot run before sending. The run
   counts as started when the new message is there and the three values are the requested ones.
   An effort is compared only when the launch asked for one.

Anything else fails the launch with `spawn failed: <reason>` and closes the tab, if one is open:

| Reason | Usual cause |
| --- | --- |
| `opencode was not ready after Ns: asked for ...` | The text goes on with what the composer shows. A model the account does not cover, an effort the model does not have, or a plugin that did not load. Nothing was sent. |
| `persona ... has no opencode agent file` | The persona is not defined in the fleet config, or is disabled for opencode. No tab was opened. |
| `opencode started with ...; asked for ...` | The session has other values. The message was sent, and closing the tab ends that turn. |
| `opencode did not record the first message within Ns` | The message did not arrive. |
| `opencode exited while starting` | The process ended before the composer was ready. |

The wait holds the run's slot and lock, not the queue: once the tab is open, the other queued runs
start. So `STARTED` from `fleet drain` (and in `drain.log`) means the tab is open, not that opencode
has its message; a launch that fails later shows on the run. A fleetd that shuts down starts no new
launch and lets the waiting ones finish for a while: up to 15 s from the start of the shutdown on
`fleet daemon restart` and on SIGINT (the passes under way get the first 10 s), 4 s on a SIGTERM on
macOS (3 s for the passes), and 15 s on a SIGTERM elsewhere.

When fleetd stops before the message is confirmed, the next start fails that launch with `fleet
stopped before opencode got its first message`: relaunch the run.

Manager messages that were waiting for a failed launch go back to `inbox.md`, so the next launch
carries them.

### Persona and accounts

The isolated config dir never sees the owner's own agents, so fleet renders the run's persona into `<run dir>/config/opencode/agent` before the launch (see [personas.md](personas.md)). opencode does not reject an agent name it does not know: it runs a plain agent under that name. So fleet refuses to launch a persona that has no file there, also one that exists only in the repo's own `.opencode` dir.

With an opencode [account](accounts.md) that has `integration` and `credential`, fleet runs `opencode auth switch --standalone <integration> <credential>` in the run's data dir before the launch; a failure fails the launch, except a timeout, which is retried (see [accounts.md](accounts.md#opencode-accounts)).

### Rounds

The first message holds the worker protocol and points at the brief and at anything the manager
said before the start. Each time the plugin reports the turn as idle and the worker has not set `review`, `done`,
`failed` or `blocked`, fleetd types the continue text into the tab and counts one round. Past
`rounds` the run goes to `failed` with `ran N rounds without finishing` and a `NEEDS_OWNER`
event. `--rounds` on `fleet spawn` overrides the config for one run. An idle caused by the owner
pressing Esc (`interrupted`) types nothing. A provider rate limit or a network error is reported
as working (`retry`, `network`): no stall and no round is counted. The next tool call or ended
step clears it. opencode also reports its own state to Rex, without that detail: a Rex report
of the same state keeps it, and Rex's `idle` never replaces `error`. A Rex report of another
state does replace it, so the turn's final `idle` can replace `retry` or `network`. A pending
`fleet switch` and parking take `error` as idle; the switch first leaves an error that failover
answers to failover. The protocol and continue
texts can be replaced with the templates `oc-protocol` and `oc-continue`.

A message that puts a `review` or `blocked` run back to `running` (`fleet say`, the kept inbox
delivered at idle, a PR comment or a red CI result) is new work: the rounds start again, the
message counting as round 1. A worker that sets `working` by itself got no new message and keeps
its count. The count is stored with the launch, so a daemon restart does not reset it.

### Plugin

fleet embeds the plugin and writes it to `<run dir>/config/opencode/plugins/fleet-opencode.ts` on
every launch, so opencode auto-loads it from the run's own config dir. It forwards the events in
the table below to `$FLEET_BIN hook opencode --run <run dir>`, which turns them into statuses
(working, idle, blocked on a provider error), beats and token usage. It also follows
`model.updated` and `agent.updated`, which are not forwarded, to write `oc-ready.json`. A quota failure
(`provider.quota`) is reported as `billing_error`, so failover moves the run to the next
`failover_chain` step under the configured `failover` order (account, then model, then runtime
by default), which may be another model of the same runtime before it is claude. A new model means a new opencode session (see above). If no plugin event arrives within `plugin_wait`, fleet
files one review item `opencode_plugin`.

The plugin source is `plugins/fleet-opencode/` (`bun test` runs its tests). It has no runtime
dependencies.

### Seed

New runs start from a seed db so workers are signed in without sharing the owner's sessions.

    fleet seed             # print the seed db path; build it when missing
    fleet seed --rebuild   # copy the credentials again from the owner's opencode db

The seed is `<kit dir>/seed/opencode/opencode.db`: a fresh migrated db with only the tables
`account`, `account_state`, `control_account` and `credential` copied from the owner's own db. No
sessions or messages are copied. `fleet doctor` warns when the seed is missing, when a credential
table is empty, and when a credential id is only in the seed or only at the owner (ids only, never
a value; a refreshed token or a switch of accounts is not reported). Each run gets a copy at `<run dir>/data/opencode/opencode.db`, made only when the run has
none yet (a relaunch keeps its sessions). `fleet close` removes the run's `data/` dir.

Every launch also copies the owner's current logins into the seed and into the run's db, in one
transaction, without touching sessions. The owner's db is read from a private copy. Nothing is
written when nothing changed; if the owner's db cannot be read, the run goes on with what it has.
In a run's db:

- a login the owner removed is removed;
- for a credential with the same id, the run keeps its OAuth token only when that token expires
  strictly later than the owner's; in every other case (an API key, no or unreadable expiry, the
  same expiry) the owner's is taken. When the row was updated does not count: `opencode auth
  switch` bumps it on every row;
- the run's active login stays while it exists, so the owner switching accounts does not change a
  run without an account. When it is gone, the owner's active one is taken.

Only the columns both dbs have are copied, so a newer opencode on one side does not stop the
refresh.

A relaunch can get here while the opencode it replaces is still exiting and holds the run's db.
The launch then tries again for up to 10 seconds; after that it goes on and logs a warning that
names the run and says its logins may be old.

A run on a pinned [account](accounts.md) is switched to it after this, at every launch. A launch on
a worker host reads that host's own opencode db: no credential goes between machines.

### Tokens

opencode reports a running per-session total in `session.usage.updated`. The hook books the
difference from the previous value, so each token counts once. When no usage event was booked for
a launch, fleet reads the session total from a copy of the run's own db and subtracts the
baseline taken at launch. `fleet close` books the tokens of every launch, and `fleet stats` shows
them by runtime, persona and model.

### Guard shim

The plugin runs the same guard as the Claude hook before every shell command, also one that calls
`op` by absolute path: it blocks local builds and tests for workers below the `local` exec level,
and 1Password browsing. A denied command returns the reason to the model as the tool error. The
guard fails closed: a missing `FLEET_BIN`, a missing or failing guard binary or a timeout blocks
the command.

The Claude hook fails closed too: input it cannot read, a Bash call with no command string, or a
guard binary that is missing or crashes denies the command with exit 2. The one gap is a timeout:
when Claude's own hook timeout kills the guard, Claude runs the command, and a hook cannot change
that.

`fleet` writes the Claude hook at spawn. A relaunch rewrites it only with `--exec`, or when it
closes the empty `secrets_allow` of a run opened by 0.4. Every other run opened before this
version, one with a non-empty `secrets_allow` included, keeps its old hook, which lets the command
run when the guard is missing or crashes, also after a plain relaunch. Close such a run and spawn
it again to get the new hook.

For `op` there is also a PATH shim. `<run dir>/guardbin/op` is a two-line `sh` script that runs
`$FLEET_BIN op-shim`; `guardbin` is first on the worker's `PATH`. The shim applies the `op`
rules and then hands over to the real `op` (`FLEET_REAL_OP`). It allows `op://` references that
start with a prefix listed in `<run dir>/secrets_allow` (from the project's `secrets_allow`).
An empty or missing list denies every reference; `secrets_allow = ["op://"]` allows all. A
relaunch keeps the run's list. A run opened by 0.4.x with an empty list still allows all until
it is relaunched, and from then on denies.
Browsing subcommands such as `op item`, `vault`, `document` and `account` are refused. The guard is best effort, not a
sandbox. `fleet close` removes `guardbin/`.

## Spike (opencode 2.6.4)

Verified on 2026-12-20 against `opencode --version` = `v2.6.4` with a local mock model server
(OpenAI-compatible, `127.0.0.1`, provider `fake`, model `fake/model-a`), isolated `HOME`,
`XDG_DATA_HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME` in a temp dir, and probe
plugins that log every callback to a file. No real provider, credentials or network were used.

### Ruling

| Key | Value | Why |
| --- | --- | --- |
| `PLUGIN_API` | `v2-define` | 2.6.4 loads only a default export `{ id, setup(ctx) }` (or `{ id, effect }`). A v1 module (`export const P = async (input) => hooks`, or a default with only `server`) fails with `Plugin must export a default definition with an id and an effect or setup function`. A dual object (`setup` plus `server`) only gets `setup` called. |
| `INSTALL` | copy the single file to `$XDG_CONFIG_HOME/opencode/plugins/fleet-opencode.ts` | Every `.ts`/`.js` file (or directory) under `<config>/opencode/plugin/` or `<config>/opencode/plugins/` auto-loads. Alternative that also works: `"plugin": ["file:///abs/dir"]` in `OPENCODE_CONFIG_CONTENT` where the dir holds `index.ts` (or a `package.json`). A `file://` entry that points at a file is skipped with `configured plugin path must be a directory`. |
| `DRIVER` | `A` (interactive TUI, `opencode --standalone`) | In the TUI, text written to the pty starts a turn and every turn emits `session.execution.started` then `session.execution.succeeded` / `failed` / `interrupted`; the plugin can also enqueue a prompt itself (`ctx.session.prompt`). `B` is verified too (same events in `opencode run`, exit 0 on success, 1 on `execution.failed`), so it stays the fallback. |
| `DB_READER` | `turso` | `turso = "=0.8.4"` opened copies of a fresh 2.6.4 db and of a long-lived migrated db, read-only and read-write, and read `sqlite_master`, the account tables, `session_message` and `session_v2`. |

### Plugin shape (what Tasks 4 to 6 build on)

```ts
import type { Plugin } from "@opencode-ai/plugin/v2/promise" // type only, erased at load

const plugin = {
  id: "fleet-opencode",
  async setup(ctx: any) {
    const events = ctx.event.subscribe() // AsyncIterable of every event; pass { types: [...] } to filter
    ;(async () => { for await (const ev of events) { /* ev.type, ev.data */ } })()
    await ctx.tool.hook("execute.before", (e: any) => {
      // e.tool is "shell" for shell commands (the model may still call it "bash")
      // throw new Error(reason) to block; the model sees the message as the tool error
    })
  },
}
export default plugin
```

- The installed type package (`@opencode-ai/plugin` 1.19.3) describes a much smaller context
  than the 2.6.4 runtime. At runtime `ctx` also has `event.subscribe`, `tool.hook`,
  `tool.list`, `session.{prompt,compact,interrupt,get,list,hook,wait,...}`, `permission.hook`,
  `shell.hook`, `storage`, `vcs`, `worktree` and more. Type `ctx` locally; do not rely on the
  package types.
- A type-only import works without `node_modules`. A value import
  (`import { define } from "@opencode-ai/plugin/v2/promise"`) fails to load with
  `Cannot find package '@opencode-ai/plugin'`, and opencode installs nothing on its own. The
  plugin must have no runtime dependencies besides `node:*` builtins.
- `node:child_process.execFile` works from `setup` and from callbacks; the child sees the
  opencode process env (`FLEET_RUN`, `FLEET_BIN`, `PATH` as exported before `opencode` starts),
  and stdin can be written.
- Event envelope: `{ id, created, type, data, durable?, location?, metadata? }`. The payload is
  in `data` (not `properties`).

### Events (subscribe stream, 2.6.4)

Observed in `opencode run` and in the TUI unless noted. Every session event carries
`data.sessionID`.

| Signal | Event type | Payload fields (in `data`) |
| --- | --- | --- |
| Session created | `session.created` | `sessionID`, `projectID`, `location` (TUI only; `run` creates the session before the stream shows it) |
| Turn started (busy) | `session.execution.started` | `sessionID` |
| Turn ended ok (idle) | `session.execution.succeeded` | `sessionID` |
| Turn ended with error | `session.execution.failed` | `sessionID`, `error { type, message, status, response { body } }` |
| Turn interrupted | `session.execution.interrupted` | `sessionID`, `reason` (`user` on Esc) |
| Step failed | `session.step.failed` | `sessionID`, `assistantMessageID`, `error { type, message, status?, response? }`, `tokens`, `cost` |
| Retry scheduled (429) | `session.retry.scheduled` | `sessionID`, `assistantMessageID`, `attempt`, `at` (epoch ms), `error { type: "provider.rate-limit", message, status: 429, response { body } }`, `retryAfterMs` |
| Step started | `session.step.started` | `sessionID`, `assistantMessageID`, `agent`, `model { id, providerID }`, `started` |
| Step ended | `session.step.ended` | `sessionID`, `assistantMessageID`, `finish`, `rawFinish`, `cost`, `tokens { input, output, reasoning, cache { read, write } }` |
| Tool called | `session.tool.called` | `sessionID`, `assistantMessageID`, `id`, `input`, `executed` |
| Tool progress | `session.tool.progress` | `sessionID`, `id`, `metadata` |
| Tool done | `session.tool.success` / `session.tool.failed` | `sessionID`, `id`, `content` / `error { type, message }` |
| Usage | `session.usage.updated` | `sessionID`, `cost`, `tokens { input, output, reasoning, cache { read, write } }`, cumulative per session |
| Compaction | `session.compaction.started` / `session.compaction.failed` (`ended` exists in the binary) | `sessionID`, `reason`, `inputID`, `error` on failure |
| Inbox | `session.inbox.enqueued` / `session.inbox.delivered` | `sessionID`, `inboxID`, `item { type, payload { text }, delivery }` on enqueue |
| Models or agents loaded (2.6.6) | `model.updated` / `agent.updated` | none used; `ctx.model.list()` has the names afterwards |
| Shell process | `shell.created` / `shell.exited` | `info { id, command, cwd, status }` / `id`, `exit`, `status` |

Differences from the parent spec list:

- Not emitted in 2.6.4 (neither `run` nor TUI): `session.idle`, `session.status`,
  `session.error`, `session.usage.recorded`. The names exist in the binary as legacy bus
  definitions only. Use `session.execution.*` for busy, idle and errors.
- Errors carry the provider body: a 403 with `QuotaExceeded` arrives as
  `error.type = "provider.quota"`, `error.message = "QuotaExceeded: ..."` and the raw JSON in
  `error.response.body`, on both `session.step.failed` and `session.execution.failed`. A 429 is
  `provider.rate-limit` on `session.retry.scheduled`, then the run continues.
- The shell tool is `shell`, not `bash`. A model call to `bash` is repaired to `shell` (the
  tool result starts with a `<tool-repair>` note) and still passes through `execute.before`
  as `tool: "shell"`.
- The plugin hooks named in the parent spec all register: `tool.hook("execute.before" |
  "execute.after")`, `permission.hook("evaluate")`, `shell.hook("create.before")`,
  `session.hook("prompt" | "compaction" | "retry" | "model.request")`.

### Answers

- Q1: v2 only (see `PLUGIN_API`). Both install paths work (see `INSTALL`). `--standalone`
  exists on the root command and on `run`, and plugins load with it (every probe ran with it).
  Without it opencode talks to a shared background service, so fleet always passes
  `--standalone`.
- Q2: table above.
- Q3: yes. Throwing in `execute.before` stops the call (no `shell.created`), emits
  `session.tool.failed` with `error.message` = the thrown text, and the next model request
  carries `{"error":{"type":"unknown","message":"<thrown text>"},"content":[]}` as the tool
  result.
- Q4: yes, `execFile` runs and sees `FLEET_RUN`, `FLEET_BIN`, `PATH`.
- Q5: `opencode run` fires the same plugin events and exits when the execution ends (0 on
  succeeded, 1 on failed). In the TUI, typing into the pty starts a turn and every turn ends
  with `session.execution.succeeded`. `--session <id>` exists on both; `run --session <id>`
  continued the same session (usage kept accumulating on it).
- Q6: yes. `await ctx.session.prompt({ sessionID, text })` enqueues a user prompt
  (`delivery: "steer"`). Mid-turn it is delivered into the running execution; after the turn
  ended it starts a new execution (in `run` too, which waits for it). Each shows as
  `session.inbox.enqueued` then `session.inbox.delivered`.
- Q7: per step in `session.step.ended.tokens` and cumulative per session in
  `session.usage.updated.tokens`, fields `input`, `output`, `reasoning`, `cache.read`,
  `cache.write`. `input` excludes cached input (mock prompt 120, cached 50: `input` 70,
  `cache.read` 50). The last `session.usage.updated` equals `session_v2.tokens_*` in the db
  (420, 180, 300, 0 in the probe). Step sums are lower because title and compaction model calls
  only count in `session.usage.updated`, so book tokens from `session.usage.updated` (delta to
  the previous value) and use the db as the fallback. The OpenAI-compatible mock never reports
  cache writes, so `cache.write` stayed 0.
- Q8: the db is `$XDG_DATA_HOME/opencode/opencode.db` (WAL mode, plus `-wal` and `-shm`);
  `opencode debug paths` prints it. Tables `account`, `account_state`, `control_account`,
  `credential` and `session_message` exist; per-session totals are in `session_v2`
  (`tokens_input`, `tokens_output`, `tokens_reasoning`, `tokens_cache_read`,
  `tokens_cache_write`, `cost`, `time_idle`, `idle_outcome`). There is no `message` table in a
  fresh 2.6.4 db; a db migrated from older versions still has `message`, `part`, `session`,
  `session_share` and `todo`.
- Q9: yes, `.ts` loads directly. A type-only import needs no `node_modules`; a value import does.
- Q10: yes, see `DB_READER`.

### Evidence transcript

Commands, run from a scratch dir with the isolated env sourced (`HOME`, `XDG_*` pointing into
`<tmp>`, `OPENCODE_DISABLE_AUTOUPDATE=1`, `OPENCODE_DISABLE_MODELS_FETCH=1`), the mock on
`127.0.0.1:18555`, and `OPENCODE_CONFIG_CONTENT` set to:

```json
{"autoupdate":false,"share":"disabled","model":"fake/model-a","small_model":"fake/model-a",
 "permission":{"bash":"allow","edit":"allow"},
 "provider":{"fake":{"npm":"@ai-sdk/openai-compatible","name":"Fake",
   "options":{"baseURL":"http://127.0.0.1:18555/v1","apiKey":"dummy"},
   "models":{"model-a":{"name":"Model A"}}}}}
```

```text
$ opencode --version
opencode v2.6.4
$ opencode debug paths
data       <tmp>/data/opencode
config     <tmp>/config/opencode
db         <tmp>/data/opencode/opencode.db

# file entry in config
$ OPENCODE_CONFIG_CONTENT='{..., "plugin":["file://<tmp>/probe-v2.ts"]}' opencode --standalone run "SCEN:text hello"
log: level=WARN message="configured plugin path must be a directory" target=<tmp>/probe-v2.ts

# auto-load dir with a v1 module, a dual module and a v2 module
$ cp probe-v1fn.ts probe-dual.ts probe-v2.ts <tmp>/config/opencode/plugins/
$ FLEET_RUN=/x/run FLEET_BIN=/x/bin/fleet opencode --standalone run --format json "SCEN:tool please run it"
log:   failed to load plugin target=.../probe-v1fn.ts cause=PluginModule.LoadError: Plugin must export a default definition with an id and an effect or setup function.
probe: dual setup-called true                      (server never called)
probe: v2 execFile {"out":"child FLEET_RUN=/x/run FLEET_BIN=/x/bin/fleet\n{\"stdin\":\"ok\"}"}
probe: EV session.execution.started {"sessionID":"ses_..."}
probe: EV session.tool.called {"id":"call_1","input":{"command":"echo hi","description":"say hi"},"executed":false}
probe: v2 tool.execute.before {"tool":"shell","codemode":true,"sessionID":"ses_...","agent":"build","id":"call_1","input":{"command":"echo hi"}}
probe: EV session.step.ended {"finish":"tool-calls","cost":0,"tokens":{"input":70,"output":30,"reasoning":0,"cache":{"read":50,"write":0}}}
probe: EV session.usage.updated {"cost":0,"tokens":{"input":280,"output":120,"reasoning":0,"cache":{"read":200,"write":0}}}
probe: EV session.execution.succeeded {"sessionID":"ses_..."}

# guard: execute.before throws for tool shell
$ opencode --standalone run --format json "SCEN:block go"
probe: EV session.tool.failed {"id":"call_1","error":{"type":"unknown","message":"fleet guard: blocked for the spike (secret command)"},"executed":false}
mock:  next request tool result = {"error":{"type":"unknown","message":"fleet guard: blocked for the spike (secret command)"},"content":[]}

# 429 twice, then ok
$ opencode --standalone run --format json "SCEN:r429 go"            -> exit 0
probe: EV session.retry.scheduled {"attempt":2,"at":...,"error":{"type":"provider.rate-limit","message":"Rate limit reached, slow down","status":429,"response":{"body":"{...}"},"retryAfterMs":1000}}

# 403 QuotaExceeded
$ opencode --standalone run --format json "SCEN:quota go"           -> exit 1
probe: EV session.step.failed {"error":{"type":"provider.quota","message":"QuotaExceeded: monthly token quota exhausted for this account","status":403,"response":{"body":"{\"error\":{...\"code\":\"QuotaExceeded\"}}"}}}
probe: EV session.execution.failed {"error":{"type":"provider.quota","message":"QuotaExceeded: ...","status":403,"response":{...}}}

# prompt injection from the plugin
probe: v2 inject.ok {"id":"msg_...","type":"user","payload":{"text":"SCEN:inbox injected by plugin"},"delivery":"steer"}
probe: EV session.inbox.enqueued / session.inbox.delivered, then text "reply for inbox #1"

# TUI under a pty (expect), two typed prompts, then Esc during a slow tool
$ expect tui.exp opencode --standalone
probe: EV session.created, then per prompt: session.execution.started ... session.execution.succeeded
probe: EV session.step.failed {"error":{"type":"aborted","message":"Step interrupted"}}
probe: EV session.execution.interrupted {"reason":"user"}

# continue
$ opencode --standalone run --session ses_X --format json "SCEN:tool second"
probe: EV session.usage.updated {"tokens":{"input":420,"output":180,...}}   (continues from 280)

# turso 0.8.4 on a copy of the db (db, -wal, -shm copied to a temp dir)
$ dbread <tmp-copy>/opencode.db ro
TABLES account account_state ... control_account credential ... session_message ... session_v2 ...
TOKENS [Integer(420), Integer(180), Integer(300), Integer(0)]
```

### Notes for the driver

- Always pass `--standalone`; without it opencode uses (or starts) a shared background service.
- Turn end is `session.execution.succeeded`; errors are `session.execution.failed` with
  `error.type` (`provider.quota`, `provider.rate-limit`, `aborted`, ...) and the provider body.
- Set `OPENCODE_DISABLE_AUTOUPDATE=1` and `OPENCODE_DISABLE_MODELS_FETCH=1` in worker env so a
  run never reaches the network for anything but its provider.
- Re-run this spike on every opencode upgrade: the plugin API moves fast and the published type
  package lags the runtime.
