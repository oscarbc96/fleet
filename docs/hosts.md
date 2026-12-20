# Remote hosts

A project can run its workers' builds and tests on another machine, a VM or a spare Mac that Rex
can reach. The tab, git, commit signing and secrets stay on your Mac; only commands run on the
host.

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
| `max_runs` | `slots` | Cap on live remote runs on the host. |
| `tags` | `[]` | Labels that `requires.hosts` and `requires.not_hosts` also match. |
| `session` | `fleet` | Rex session on the host that commands run in. |
| `tmp` | `/tmp` | Scratch directory on the host for bundles and output. |
| `run_gb` | `4` | Estimated memory in GB of one run on this host: runs placed since the last host sample are counted at this figure when the memory gate decides whether another run fits. Must be a finite number greater than 0; `0`, a negative number, `inf` and `nan` are refused at load. |

## Run a project on a host

Set `exec = "remote:<host>"` in the project's `.fleet.toml`, or pass `--exec remote:<host>` to
`spawn`. The worker keeps its tab on your Mac. Its guard blocks local builds and points to `vm
run`.

Keep a project off a host with `requires.not_hosts`, or allow only some hosts with
`requires.hosts`. Entries match a host name or any of its tags. A refused spawn fails with
`may not run on host <h>` and queues nothing; `vm run` refuses the same way.

## The vm commands

- `fleet-next vm sync [--host h] [-C dir]` mirrors the current worktree to
  `<root>/<project>-sync-<slug>` on the host. The `<slug>` is the branch name without its first
  path segment, then a short hash of the full branch name, so `m2/t1` and `m3/t1` never share a
  mirror (or the `refs/fleet/<slug>` ref in the host clone). The mirror holds a `.fleet-sync`
  marker with the full branch name; it is never a `-wt-` worktree. `vm sync` refuses with exit 3
  and changes nothing when the directory exists without that marker, or with a marker that names
  another branch.
- `fleet-next vm run [--host h] [-C dir] -- <cmd>` runs a command on the host under a host slot.
  The exit code comes back unchanged, and so do the output bytes, but stderr is merged into
  stdout and the output arrives when the command ends. The default directory is the branch's
  sync mirror: before the first `vm sync` it does not exist, and `vm run` says `no such directory
  on the host` and exits 1. Light and ci exec levels refuse it (exit 3). Exit 125 means the host
  could not be reached.
- `fleet-next vm get [--host h] <remote> <local>` and `vm put [--host h] <local> <remote>` copy
  single files, not directories.
- `fleet-next vm doctor [--host h]` checks Rex, mise, the tools and disk on the host.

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
