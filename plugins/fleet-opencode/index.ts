// fleet-opencode: forwards opencode events to `fleet hook opencode` and guards shell commands.
//
// Built for the opencode 2.x plugin API (a default export `{ id, setup(ctx) }`, see
// docs/opencode.md). No runtime dependencies: opencode installs none, so only `node:*` builtins
// and type-only imports are allowed here.
import { execFile } from "node:child_process"

const TIMEOUT_MS = 5000

/** The events fleet maps (see `map_event` in the orchestrator); everything else is not forwarded. */
export const EVENTS = [
  "session.created",
  "session.execution.started",
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
  "session.step.started",
  "session.step.failed",
  "session.tool.called",
  "session.tool.progress",
  "session.retry.scheduled",
  "session.usage.updated",
  "session.inbox.delivered",
]

/** Both names: the runtime says `shell`, a model may still call it `bash`. */
const SHELL_TOOLS = new Set(["shell", "bash"])

function env() {
  const run = process.env.FLEET_RUN
  const bin = process.env.FLEET_BIN
  return run && bin ? { run, bin } : undefined
}

/** Events go to fleet one at a time, in order: the last forward is the tail of this chain. */
let chain: Promise<void> = Promise.resolve()
let loop: Promise<void> = Promise.resolve()

function send(ev: { type?: string; data?: unknown }): Promise<void> {
  return new Promise((resolve) => {
    try {
      const e = env()
      if (!e || typeof ev?.type !== "string") return resolve()
      // The callback runs on exit, error and timeout alike, so the chain always moves on.
      const child = execFile(e.bin, ["hook", "opencode", "--run", e.run], { timeout: TIMEOUT_MS }, () => resolve())
      child.on("error", () => resolve())
      child.stdin?.on("error", () => {})
      child.stdin?.end(JSON.stringify({ type: ev.type, data: ev.data }))
    } catch {
      resolve() // never break opencode
    }
  })
}

/** Queue one event for `hook opencode`. Never blocks and never throws. */
export function forward(ev: { type?: string; data?: unknown }): void {
  chain = chain.then(() => send(ev))
}

/** Resolves when the event stream ended and every queued event was handled (tests). */
export async function flush(): Promise<void> {
  await loop
  await chain
}

/** Run the guard; resolves to the deny reason, or undefined when the command may run. */
export function guard(command: string): Promise<string | undefined> {
  const e = env()
  if (!e) return Promise.resolve(undefined)
  return new Promise((resolve) => {
    try {
      const child = execFile(
        e.bin,
        ["hook", "guard", "--run", e.run],
        { timeout: TIMEOUT_MS },
        (err, _stdout, stderr) => {
          const code = (err as { code?: unknown } | null)?.code
          resolve(code === 2 ? String(stderr).trim() || "blocked by fleet guard" : undefined)
        },
      )
      child.on("error", () => resolve(undefined))
      child.stdin?.on("error", () => {})
      child.stdin?.end(JSON.stringify({ tool_name: "Bash", tool_input: { command } }))
    } catch {
      resolve(undefined)
    }
  })
}

const plugin = {
  id: "fleet-opencode",
  // `ctx` is typed locally: the published plugin types lag the runtime.
  async setup(ctx: any) {
    if (!env()) return
    const events = ctx.event.subscribe({ types: EVENTS })
    loop = (async () => {
      try {
        for await (const ev of events) forward(ev)
      } catch {
        // a closed stream ends the forwarding, nothing more
      }
    })()
    await ctx.tool.hook("execute.before", async (e: any) => {
      if (!SHELL_TOOLS.has(String(e?.tool))) return
      const command = e?.input?.command
      if (typeof command !== "string" || command === "") return
      const reason = await guard(command)
      if (reason) throw new Error(reason)
    })
  },
}

export default plugin
