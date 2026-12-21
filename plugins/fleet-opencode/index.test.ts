import { afterEach, beforeEach, describe, expect, test } from "bun:test"
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import plugin, { EVENTS, flush } from "./index"

let dir: string
const saved = { run: process.env.FLEET_RUN, bin: process.env.FLEET_BIN }

/** A fake `fleet`: records argv and stdin, then exits with the code in `exit-code` (default 0). */
function fakeBin(exitCode = 0, stderr = ""): string {
  const bin = join(dir, "fleet")
  writeFileSync(
    bin,
    `#!/bin/sh
echo "$@" >> "${dir}/argv"
cat >> "${dir}/stdin"
echo >> "${dir}/stdin"
[ -n "${stderr}" ] && echo "${stderr}" >&2
exit ${exitCode}
`,
  )
  chmodSync(bin, 0o755)
  return bin
}

/** A ctx whose event stream yields what the test pushes and whose tool.hook is captured. */
function fakeCtx() {
  const queue: any[] = []
  let wake: (() => void) | undefined
  let closed = false
  const hooks: Record<string, (e: any) => Promise<void> | void> = {}
  let subscribed: any
  const ctx = {
    event: {
      subscribe(opts: any) {
        subscribed = opts
        return {
          async *[Symbol.asyncIterator]() {
            while (true) {
              if (queue.length) yield queue.shift()
              else if (closed) return
              else await new Promise<void>((r) => (wake = r))
            }
          },
        }
      },
    },
    tool: {
      async hook(name: string, fn: (e: any) => Promise<void> | void) {
        hooks[name] = fn
      },
    },
  }
  return {
    ctx,
    hooks,
    push(ev: any) {
      queue.push(ev)
      wake?.()
    },
    close() {
      closed = true
      wake?.()
    },
    subscribed: () => subscribed,
  }
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "fleet-oc-"))
  process.env.FLEET_RUN = join(dir, "run")
})
afterEach(() => {
  if (saved.run === undefined) delete process.env.FLEET_RUN
  else process.env.FLEET_RUN = saved.run
  if (saved.bin === undefined) delete process.env.FLEET_BIN
  else process.env.FLEET_BIN = saved.bin
  rmSync(dir, { recursive: true, force: true })
})

describe("fleet-opencode", () => {
  test("is a v2 plugin definition", () => {
    expect(plugin.id).toBe("fleet-opencode")
    expect(typeof plugin.setup).toBe("function")
  })

  test("forwards_event_as_json_line", async () => {
    process.env.FLEET_BIN = fakeBin()
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    expect(f.subscribed()).toEqual({ types: EVENTS })
    f.push({ id: "e1", type: "session.usage.updated", data: { sessionID: "s", tokens: { input: 1 } } })
    f.close()
    await flush()
    const line = readFileSync(join(dir, "stdin"), "utf8").split("\n")[0]
    expect(JSON.parse(line)).toEqual({
      type: "session.usage.updated",
      data: { sessionID: "s", tokens: { input: 1 } },
    })
    expect(readFileSync(join(dir, "argv"), "utf8").trim()).toBe(`hook opencode --run ${join(dir, "run")}`)
  })

  test("noop_without_fleet_run", async () => {
    delete process.env.FLEET_RUN
    process.env.FLEET_BIN = fakeBin()
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    expect(f.subscribed()).toBeUndefined()
    expect(Object.keys(f.hooks)).toEqual([])
    expect(existsSync(join(dir, "argv"))).toBe(false)
  })

  test("guard_deny_throws_with_reason", async () => {
    process.env.FLEET_BIN = fakeBin(2, "fleet-guard: blocked 'op item list': no")
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    for (const tool of ["shell", "bash"]) {
      await expect(f.hooks["execute.before"]({ tool, input: { command: "op item list" } })).rejects.toThrow(
        "fleet-guard: blocked 'op item list': no",
      )
    }
    f.close()
    const argv = readFileSync(join(dir, "argv"), "utf8")
    expect(argv).toContain(`hook guard --run ${join(dir, "run")}`)
    expect(JSON.parse(readFileSync(join(dir, "stdin"), "utf8").split("\n")[0])).toEqual({
      tool_name: "Bash",
      tool_input: { command: "op item list" },
    })
  })

  test("guard_allow_passes", async () => {
    process.env.FLEET_BIN = fakeBin(0)
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })
    // other tools never reach the guard
    await f.hooks["execute.before"]({ tool: "read", input: { path: "x" } })
    f.close()
    expect(readFileSync(join(dir, "argv"), "utf8").trim().split("\n").length).toBe(1)
  })

  test("exec_failure_never_throws", async () => {
    process.env.FLEET_BIN = join(dir, "does-not-exist")
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })
    f.push({ type: "session.created", data: {} })
    f.push({ type: "session.created", data: {} })
    f.close()
    // the forward path ran twice against a missing binary and the stream loop survived
    await flush()
    // a guard that crashes (exit 1) allows the command
    process.env.FLEET_BIN = fakeBin(1)
    await f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })
  })

  test("events_reach_fleet_one_at_a_time_in_order", async () => {
    // a slow first call must not be overtaken by the second
    const bin = join(dir, "fleet")
    writeFileSync(
      bin,
      `#!/bin/sh
cat > "${dir}/in.$$"
[ -f "${dir}/first" ] || { touch "${dir}/first"; sleep 0.3; }
echo "$(cat "${dir}/in.$$")" >> "${dir}/order"
rm "${dir}/in.$$"
`,
    )
    chmodSync(bin, 0o755)
    process.env.FLEET_BIN = bin
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    f.push({ type: "session.execution.started", data: { n: 1 } })
    f.push({ type: "session.execution.succeeded", data: { n: 2 } })
    f.close()
    await flush()
    const got = readFileSync(join(dir, "order"), "utf8").trim().split("\n").map((l) => JSON.parse(l).data.n)
    expect(got).toEqual([1, 2])
  })
})
