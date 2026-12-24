import { afterEach, beforeEach, describe, expect, test } from "bun:test"
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import plugin, { EVENTS, MODEL_EVENTS, flush, modelsFlushed, setGuardTimeout } from "./index"

let dir: string
const saved = { run: process.env.FLEET_RUN, bin: process.env.FLEET_BIN, home: process.env.HOME }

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

/**
 * The real `fleet` binary from `FLEET_TEST_BIN` (CI builds it on macOS; the crate does not build
 * on Linux). Without it: `FLEET_SKIP_E2E=1` skips, CI fails loudly, a local run skips with a reason.
 */
function realFleet(): string | undefined {
  const bin = process.env.FLEET_TEST_BIN
  if (bin) return bin
  if (process.env.FLEET_SKIP_E2E === "1") {
    console.log("skip absolute_op_path_denied_end_to_end: FLEET_SKIP_E2E=1")
    return undefined
  }
  if (process.env.CI) throw new Error("FLEET_TEST_BIN is not set (set FLEET_SKIP_E2E=1 to skip the end to end test)")
  console.log("skip absolute_op_path_denied_end_to_end: FLEET_TEST_BIN is not set")
  return undefined
}

/** An event stream that yields what the test pushes. */
function fakeStream() {
  const queue: any[] = []
  let wake: (() => void) | undefined
  let closed = false
  return {
    push(ev: any) {
      queue.push(ev)
      wake?.()
    },
    close() {
      closed = true
      wake?.()
    },
    async *[Symbol.asyncIterator]() {
      while (true) {
        if (queue.length) yield queue.shift()
        else if (closed) return
        else await new Promise<void>((r) => (wake = r))
      }
    },
  }
}

/** A ctx with one stream for the forwarded events and one for the model events. */
function fakeCtx() {
  const events = fakeStream()
  const changes = fakeStream()
  const hooks: Record<string, (e: any) => Promise<void> | void> = {}
  const subscribed: any[] = []
  let models: any[] = []
  const ctx = {
    event: {
      subscribe(opts: any) {
        subscribed.push(opts)
        return opts.types === MODEL_EVENTS ? changes : events
      },
    },
    model: {
      async list() {
        return { location: {}, data: models }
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
    push: events.push,
    close() {
      events.close()
      changes.close()
    },
    setModels(m: any[]) {
      models = m
      changes.push({ type: "model.updated", data: {} })
    },
    subscribed: () => subscribed[0],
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
  setGuardTimeout(5000)
  process.env.HOME = saved.home
  delete process.env.FLEET_STATE_DIR
  delete process.env.FLEET_CONFIG_DIR
  rmSync(dir, { recursive: true, force: true })
})

describe("fleet-opencode", () => {
  test("is a v2 plugin definition", () => {
    expect(plugin.id).toBe("fleet-opencode")
    expect(typeof plugin.setup).toBe("function")
  })

  test("reports_the_name_of_the_launch_model_once_opencode_has_loaded_it", async () => {
    process.env.FLEET_BIN = fakeBin()
    process.env.FLEET_LAUNCH = "l1"
    process.env.OPENCODE_CONFIG_CONTENT = JSON.stringify({ model: "fake/org/model-a#high" })
    const run = join(dir, "run")
    mkdirSync(run)
    const ready = () => JSON.parse(readFileSync(join(run, "oc-ready.json"), "utf8"))
    const until = async (f: () => boolean) => {
      for (let i = 0; i < 200 && !f(); i++) await new Promise((r) => setTimeout(r, 5))
      expect(f()).toBe(true)
    }
    try {
      const f = fakeCtx()
      await plugin.setup(f.ctx)
      await until(() => existsSync(join(run, "oc-ready.json")))
      expect(ready()).toEqual({ launch: "l1", model: "fake/org/model-a#high", name: null })
      f.setModels([
        { id: "org/model-a", providerID: "other", name: "Wrong" },
        { id: "org/model-a", providerID: "fake", name: "Model A" },
      ])
      await until(() => ready().name === "Model A")
      f.close()
      await modelsFlushed()
      await flush()
      // the model events are fleet's own business: nothing was forwarded
      expect(existsSync(join(dir, "stdin"))).toBe(false)
    } finally {
      delete process.env.FLEET_LAUNCH
      delete process.env.OPENCODE_CONFIG_CONTENT
    }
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

  test("no_events_without_fleet_run", async () => {
    delete process.env.FLEET_RUN
    process.env.FLEET_BIN = fakeBin()
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    expect(f.subscribed()).toBeUndefined()
    expect(Object.keys(f.hooks)).toEqual(["execute.before"])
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

  test("exec_failure_never_throws_from_events", async () => {
    process.env.FLEET_BIN = join(dir, "does-not-exist")
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    f.push({ type: "session.created", data: {} })
    f.push({ type: "session.created", data: {} })
    f.close()
    // the forward path ran twice against a missing binary and the stream loop survived
    await flush()
  })

  test("guard_timeout_denies", async () => {
    const bin = join(dir, "fleet")
    writeFileSync(bin, "#!/bin/sh\nsleep 10\n")
    chmodSync(bin, 0o755)
    process.env.FLEET_BIN = bin
    setGuardTimeout(150)
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    const t0 = Date.now()
    await expect(f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })).rejects.toThrow(
      /^fleet guard unavailable: guard timed out after .*s; command blocked$/,
    )
    expect(Date.now() - t0).toBeLessThan(3000)
  })

  test("guard_missing_bin_denies", async () => {
    delete process.env.FLEET_BIN
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    expect(Object.keys(f.hooks)).toEqual(["execute.before"])
    await expect(f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })).rejects.toThrow(
      "fleet guard unavailable: FLEET_BIN is not set; command blocked",
    )
  })

  test("guard_spawn_error_denies", async () => {
    process.env.FLEET_BIN = join(dir, "does-not-exist")
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await expect(f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })).rejects.toThrow(
      /^fleet guard unavailable: .*; command blocked$/,
    )
  })

  test("guard_exit_1_denies", async () => {
    process.env.FLEET_BIN = fakeBin(1)
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await expect(f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })).rejects.toThrow(
      "fleet guard unavailable: guard exited with code 1; command blocked",
    )
  })

  test("allowed_command_passes", async () => {
    process.env.FLEET_BIN = fakeBin(0)
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await f.hooks["execute.before"]({ tool: "shell", input: { command: "ls" } })
  })

  test("every_command_reaches_guard", async () => {
    process.env.FLEET_BIN = fakeBin(0)
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await f.hooks["execute.before"]({ tool: "bash", input: { command: "git push" } })
    expect(JSON.parse(readFileSync(join(dir, "stdin"), "utf8").split("\n")[0])).toEqual({
      tool_name: "Bash",
      tool_input: { command: "git push" },
    })
  })

  test("absolute_op_path_denied_end_to_end", async () => {
    const bin = realFleet()
    if (!bin) return
    const home = join(dir, "home")
    const runDir = join(dir, "run")
    mkdirSync(join(runDir), { recursive: true })
    writeFileSync(join(runDir, "secrets_allow"), "#fleet:closed\n")
    process.env.FLEET_BIN = bin
    process.env.FLEET_RUN = runDir
    process.env.HOME = home
    process.env.FLEET_STATE_DIR = join(dir, "state")
    process.env.FLEET_CONFIG_DIR = join(dir, "config")
    const f = fakeCtx()
    await plugin.setup(f.ctx)
    await expect(
      f.hooks["execute.before"]({ tool: "shell", input: { command: "/usr/local/bin/op read op://Dev/x" } }),
    ).rejects.toThrow(/secrets_allow is empty/)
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
