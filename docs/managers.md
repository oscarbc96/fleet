# Named managers

Several manager sessions can work in one repository, each with its own runs. A manager without a
name is the default manager. With no name anywhere, output and behaviour are as before.

## Names

A name has 1 to 32 characters of `a-z`, `0-9` and `-`, and does not start with `-`. `default`, or an empty
`FLEET_MANAGER`, means no name: a look without `--manager` then shows every manager's events. A
bad name ends the command with status 2, and so does an empty `--manager`.

A command acts for the manager of `--manager NAME`, else of `FLEET_MANAGER`, else the default
manager. An empty variable counts as unset. A worker inherits the variable from its manager, so
where `FLEET_RUN` is set only the flag counts.

## Start one

```sh
fleet manage --name alpha [DIR]
```

This opens the tab `<project>-alpha-manager` with `FLEET_MANAGER=alpha`. Or export the variable
before you start the session:

```sh
export FLEET_MANAGER=alpha
claude
```

`fleet manage` takes the name from `--name` only, never from the variable.

A run belongs to the manager that spawned it (`fleet spawn` takes `--manager` too). Its reviewer
runs, relaunches and moves to another host keep it. Runs from auto start, `fleet adopt` and
`fleet import` belong to the default manager.

## Follow events

Always name the project:

```sh
fleet events --follow --project "$(fleet config --project)"
```

`fleet config --project` prints the project of the current directory. Without a name, a follower
without a project gets every event of every project, those of attached named managers included, and
it does not count as a project's manager. With a name, fleet takes the project of the current
directory; outside one, `--manager` fails and the variable is ignored with a note. With
`FLEET_MANAGER` set the command is the same: the name comes from the variable.

Without `--follow`, `fleet events --manager alpha` (or the variable) shows what the follower of
`alpha` would get: the events of its runs and the shared ones. `--manager default` does the same for
the default manager, without the runs of managers that are not attached. `--manager` cannot be used
with `--consumer`.

## Who gets which event

| Event | Goes to |
|---|---|
| About a run | the manager of the run |
| About a ticket with no run id (`CHANGES`, `TICKET_CLOSED`) | the manager of the ticket's latest work run |
| `NEW_ISSUE`, `IDLE`, auto start | the default manager only |
| `NO_SPAWN`, `NO_SPAWN_CLEARED`, `RELOAD`, `UNDELIVERED` about a host, and `NEEDS_OWNER` about a host with open runs of the project | the default manager and every attached named manager |
| `NEEDS_OWNER` about a host without such runs | only a follower without a project |

A named manager is attached while its follower runs. When it was not attached for 60 seconds, the
events of its runs that it has not read go to the default manager. This is longer than a follower
needs to reconnect, so a `fleetd` restart moves nothing. When the named manager attaches again, it
starts after the last event that was read. An event printed but not yet acknowledged can show a
second time.

Events already read are not sent again. A manager that closes after it read a `BLOCKED` leaves that
run waiting: `fleet top --all` shows the manager `down` under `MANAGERS`, as `<project>/<name>`
(`stale` for the first 10 minutes). The default manager checks this at start and on `IDLE`, takes
each of its `blocked`, `review` or `failed` runs of your project with `fleet handover T --to default`, and then
acts. A manager that comes back reads `inbox.md` in `fleet dir T`, or `fleet peek T`, before it
answers a run that was blocked while it was away.

A host `UNDELIVERED` (the ticket column is the host) reaches every attached manager. Named managers
leave it to the default manager while `fleet top --all` shows it `up`.

Run one default manager per repository. Only it gets new issues and `IDLE`: with named managers
only, new issues wait and `IDLE` is not raised. Auto manage opens only the default manager. `fleet
manage --all` right after `fleetd` starts can skip a project that has only named runs, for one
minute.

## Your runs

`fleet ls`, `fleet top`, `fleet review ls` and `fleet dash` show a manager column for a project
when one of its rows shown has a named manager; `-` is the default manager. `--mine` keeps only the
rows of the manager you act for, also the default one:

```sh
fleet ls --mine
fleet top --mine
fleet review ls --here --mine
fleet dash --mine
```

`fleet top --mine` still counts the review items of the whole machine. `REVIEW.md` has no manager
column.

`say`, `close` and `relaunch` work on another manager's run too, and print one line on stderr that
says whose it is.

## Hand a run over

```sh
fleet handover T-1 --to beta
fleet handover T-1 --to default
```

This moves the open runs of the ticket. Later events go to the new manager, who gets one
`HANDOVER` event with the old manager and the state of the run. Events written before stay with
the old manager.

## What is shared

All managers of a repository share the tracker, the config, the capacity and queue, the review
queue and the rule of one open run per ticket. A second spawn of a ticket is refused and names the
manager that has it.
