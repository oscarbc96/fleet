# Remote hosts

A project can run its workers' builds and tests on another machine, a VM or a spare Mac that Rex
can reach. The tab, git, commit signing and secrets stay on your Mac; only commands run on the
host.

## Roles

Each `[[hosts]]` entry has a `role`:

- `exec` (default): runs builds and tests for workers on your Mac, as this page describes.
- `worker`: runs whole workers through its own fleetd, in hub mode. See [hub.md](hub.md).

## Configure a host

Hosts belong to the machine, so they go in the global config (`[[hosts]]` in a project file is
ignored with a warning):

```toml
[[hosts]]
name = "vm"
rex = "vm.example.com"
```

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | required | Name used in `exec`, `requires` and `--host`. |
| `rex` | required | Address Rex uses (`rex -S <rex>`). |
| `root` | `~/work` | Directory on the host that holds mirrored checkouts. |
| `slots` | `2` | Build slots: `vm run` commands that may run at once on the host. |
| `max_runs` | `slots` | Cap on live remote runs on the host. On a worker host, the cap on runs placed there. |
| `tags` | `[]` | Labels that `requires.hosts` and `requires.not_hosts` also match. |
| `session` | `fleet` | Rex session on the host that commands run in. |
| `tmp` | `/tmp` | Scratch directory on the host for bundles and output. |
| `run_gb` | `4` | Estimated memory in GB of one run on this host: runs placed since the last host sample are counted at this figure when the memory gate decides whether another run fits. Must be a finite number greater than 0; `0`, a negative number, `inf` and `nan` are refused at load. |
| `role` | `exec` | `exec` or `worker`. |
| `key_ref` | none | Worker hosts, required: `op://` reference to the link key. |
| `key_ref_next` | none | Worker hosts: `op://` reference to the next key during a rotation. |
| `tailnet` | none | Worker hosts, required: full tailnet name, like `vm.example.ts.net`. |
| `accept` | `[]` | Worker hosts: globs of project names the host takes. Empty takes nothing. The host's own `[hub] accept` must match too. |

In hub mode, a worker host's `name` must be lower case letters, digits and `-`, at most 63, not
`local`, and not the `machine.name` of another machine. Names of `exec` hosts have no new rule.

## The hosts commands

- `fleet hosts ls [--json]` lists each host with its role, state, runs, free memory, `op` state,
  version and last beat.
- `fleet hosts doctor <name>` checks a host over Rex. For a connected worker host it also checks
  `op`, `gh`, `git`, signing, Tailscale and disk as its fleetd sees them.
- `fleet hosts drain <name>` and `undrain <name>` stop and allow new runs on a worker host. Run
  them on the hub.
- `fleet hosts bootstrap <name> [--yes] [--allow-downgrade]` sets up a worker host.
- `fleet hosts upgrade [<name>..] [--to <version>] [--allow-downgrade]` upgrades worker hosts, one
  at a time.

Both refuse to install a version older than the host has: the newer of the version the host last
reported to the hub and the version its mise config pins. `--allow-downgrade` permits it,
`--yes` does not.

## Run a project on a host

Set `exec = "remote:<host>"` in the project's `.fleet.toml`, or pass `--exec remote:<host>` to
`spawn`. The worker keeps its tab on your Mac. Its guard blocks local builds and points to `vm
run`.

A remote run takes no local slot: it is not counted as a light worker, and `light_max`,
`hard_max` and the local slots do not hold it. The host's `max_runs` is its limit. Starting one
still needs `light_min_free_gb` of free memory and `min_disk_gb` of free disk on your Mac, and
the memory of its agent is taken into account for local slots. When the host refuses a run, its
waiting reason names the host. `fleet capacity` shows each host's runs, free memory, disk and load
and, for a host used by `remote:` runs that takes no further one, why. A run placed on a worker host takes a light slot on that host.

Keep a project off a host with `requires.not_hosts`, or allow only some hosts with
`requires.hosts`. Entries match a host name or any of its tags. A refused spawn fails with
`may not run on host <h>` and queues nothing; `vm run` refuses the same way.

## The vm commands

- `fleet vm sync [--host h] [-C dir]` mirrors the current worktree to
  `<root>/<project>-sync-<slug>` on the host. The `<slug>` is the branch name without its first
  path segment, then a short hash of the full branch name, so `m2/t1` and `m3/t1` never share a
  mirror (or the `refs/fleet/<slug>` ref in the host clone). The mirror holds a `.fleet-sync`
  marker with the full branch name; it is never a `-wt-` worktree. `vm sync` refuses with exit 3
  and changes nothing when the directory exists without that marker, or with a marker that names
  another branch.
- `fleet vm run [--host h] [-C dir] -- <cmd>` runs a command on the host under a host slot.
  The exit code comes back unchanged, and so do the output bytes, but stderr is merged into
  stdout and the output arrives when the command ends. The default directory is the branch's
  sync mirror: before the first `vm sync` it does not exist, and `vm run` says `no such directory
  on the host` and exits 1. Light and ci exec levels refuse it (exit 3). Exit 125 means the host
  could not be reached.
- `fleet vm get [--host h] <remote> <local>` and `vm put [--host h] <local> <remote>` copy
  single files, not directories.
- `fleet vm doctor [--host h]` checks Rex, mise, the tools and disk on the host.

The host comes from `--host`, then `FLEET_HOST`, then the project's `exec`, then the only
configured host.

## Prerequisites on the host

- Rex reachable from your Mac over the tailnet.
- mise installed, with the project's tools available through it.
- `gh` logged in, so the host can clone the repository.

## When the host is down

fleetd samples each host once a minute; the interval is fixed at 60 s and has no config key. A run for an unreachable host stays queued with
`waiting: host <h> unreachable` and starts when the host answers again. It never falls back to
running locally.
