local FLEET = "@FLEET_BIN@"
local SHELL = "com.superlogical.terminal.shell"

-- Run `FLEET <args>` and return its stdout, or nil and a message.
local function fleet(args)
  local argv = { FLEET }
  for _, a in ipairs(args) do argv[#argv + 1] = a end
  local r, err = rex.exec(argv)
  if r == nil then return nil, err end
  if not r.ok then
    local msg = r.stderr
    if msg == nil or msg == "" then msg = "exit " .. tostring(r.code) end
    return nil, msg
  end
  return r.stdout
end

-- Fail the action: Rex shows the message of an error to the person (rex.log is silent in the
-- config).
local function warn(what, err)
  error("fleet: " .. what .. ": " .. tostring(err), 0)
end

local function fleet_json(args)
  local out, err = fleet(args)
  if out == nil then return nil, err end
  if out:match("^%s*$") then return nil, "empty reply" end
  local value, derr = rex.json.decode(out)
  if value == nil then return nil, "invalid JSON: " .. tostring(derr) end
  return value
end

-- Open `argv` in a split under the focused pane.
local function in_split(ctx, argv)
  local _, err = rex.session.new_split{
    anchor_id = ctx.block_id,
    direction = "vertical",
    focus = true,
    layout = rex.layout.block{ flavor = SHELL, options = { command = argv } },
  }
  if err ~= nil then warn("split", err) end
end

-- Show the output of `FLEET <args>` in a split, kept open until Enter.
local function show(ctx, args)
  local argv = { "sh", "-c", '"$@"; printf "\\n[enter to close] "; read _', "fleet", FLEET }
  for _, a in ipairs(args) do argv[#argv + 1] = a end
  in_split(ctx, argv)
end

-- Which run of the ticket a row stands for: needs-you rows carry run_kind (their kind is the
-- row type), ls rows carry kind.
local function run_kind(row)
  return row.run_kind or row.kind or "work"
end

-- Jump to a run's tab: the focus RPC has no Rex side, so move there here.
local function jump(row)
  local at, err = fleet_json({ "palette", "focus", row.ref or row.ticket, "--project", row.project, "--kind", run_kind(row), "--json" })
  if at == nil then return warn("focus", err) end
  local _, ferr = rex.call("session.focus_window", { session_id = at.session, window_id = at.window_id })
  if ferr ~= nil then return warn("focus_window", ferr) end
  rex.client.queue("session.select", { session_id = at.session, window_id = at.window_id })
end

-- Pick one of the open runs (nil when cancelled or none).
local function pick_run(title)
  local rows, err = fleet_json({ "ls", "--json" })
  if rows == nil then return warn("ls", err) end
  local items, by_id = {}, {}
  for i, r in ipairs(rows) do
    local id = tostring(i)
    by_id[id] = r
    items[#items + 1] = { id = id, title = r.ticket, subtitle = r.project, detail = r.state }
  end
  if #items == 0 then error("fleet: no open runs", 0) end
  local choice = rex.ui.pick{ title = title, placeholder = "Filter runs", items = items }
  if choice == nil then return nil end
  return by_id[choice]
end

local handlers = {}

handlers["focus"] = function(ctx)
  local row = pick_run("Focus run")
  if row ~= nil then jump(row) end
end

handlers["peek"] = function(ctx)
  local row = pick_run("Peek at run")
  if row ~= nil then show(ctx, { "palette", "peek", row.ticket, "--project", row.project, "--kind", run_kind(row) }) end
end

handlers["say"] = function(ctx)
  local row = pick_run("Say to run")
  if row == nil then return end
  local text = rex.ui.input{ title = "Say to " .. row.ticket, confirm = "Send" }
  if text == nil or text == "" then return end
  local out, err = fleet({ "palette", "say", row.ticket, "--project", row.project, "--kind", run_kind(row), "--text=" .. text })
  if out == nil then return warn("say", err) end
end

handlers["needs-you"] = function(ctx)
  local rows, err = fleet_json({ "palette", "needs-you", "--json" })
  if rows == nil then return warn("needs-you", err) end
  local items, by_id = {}, {}
  for i, r in ipairs(rows) do
    local id = tostring(i)
    by_id[id] = r
    local title = r.title
    if r.kind == "run" then title = "jump to " .. r.ref end
    items[#items + 1] = {
      id = id,
      title = title,
      subtitle = r.project .. ": " .. r.reason,
      detail = tostring(math.floor((r.age_s or 0) / 60)) .. "m",
    }
  end
  if #items == 0 then error("fleet: nothing needs you", 0) end
  local choice = rex.ui.pick{ title = "Needs you", placeholder = "Filter", items = items }
  if choice == nil then return end
  local row = by_id[choice]
  if row.kind == "run" then
    jump(row)
  else
    local _, oerr = fleet({ "palette", "review-open", row.ref })
    if oerr ~= nil then warn("review-open", oerr) end
  end
end

handlers["dashboard"] = function(ctx)
  local cmd, err = fleet_json({ "palette", "dashboard", "--json" })
  if cmd == nil then return warn("dashboard", err) end
  in_split(ctx, cmd.argv)
end

handlers["review-queue"] = function(ctx)
  show(ctx, { "palette", "review-queue" })
end

@ACTIONS@
