# Claude plugin

The `fleet` plugin carries the manager and worker skills (`fleet-manager`, `fleet-worker`, `tickets`) and the `/fleet` and `/fleet-status` commands. It installs no hooks: fleetd wires hooks into each worker itself.

## Install

In Claude Code:

```text
/plugin marketplace add oscarbc96/fleet
/plugin install fleet@fleet
```

Or from a shell, `claude plugin marketplace add oscarbc96/fleet` and `claude plugin install fleet@fleet`. Each Claude home needs its own install: prefix the commands with `CLAUDE_CONFIG_DIR=<home>` for an account home (`fleet account add` prints them).

## Update

```sh
claude plugin update fleet@fleet
```

The plugin version equals the fleet version. `fleet doctor` has a `claude-plugin` check per Claude home (the default one and every account's): ok, a version mismatch with the update command, not installed, or installed for one project only.

## Personal skills

A personal skill in `<home>/skills/fleet-manager`, `fleet-worker` or `tickets` shadows the plugin's skill of the same name. Doctor warns `personal skill <dir> shadows the plugin skill`; remove the personal copy.
