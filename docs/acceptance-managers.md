# Named managers: acceptance checklist

Run by the owner with two real manager tabs in one test repository, on a side project. The scripted
tests cover the same paths against fakes; this list covers what they cannot: a real Rex and real
Claude sessions.

Run the commands from the test repository. `T-1` and `T-2` are throwaway tickets.

- [ ] `fleet manage` opens the default manager. `fleet manage --name alpha` opens a second tab,
  `<project>-alpha-manager`, where `echo "$FLEET_MANAGER"` prints `alpha`. Both sessions start a
  follower with `--project`.
- [ ] Spawn `T-1` from the default tab and `T-2` from the `alpha` tab, each with a brief that makes
  the worker ask one question first. Each manager gets only its own `BLOCKED`.
- [ ] `fleet top` shows both runs, with the manager column: `-` for `T-1`, `alpha` for `T-2`.
  `fleet ls --mine` in the `alpha` tab shows only `T-2`.
- [ ] Close the `alpha` tab. Wait a little over a minute, then make the `T-2` worker block again.
  The event shows in the default manager, once.
- [ ] `fleet manage --name alpha` again. The new follower does not repeat the event the default
  manager read. The next event of `T-2` shows only in `alpha`.
- [ ] `fleet handover T-2 --to default`: the default manager gets one `HANDOVER`, and the next
  event of `T-2` shows only there. Hand it back with `--to alpha`: `alpha` gets one `HANDOVER`.
- [ ] Close the `alpha` tab after `alpha` has shown a `BLOCKED` of `T-2`, and do not answer it. Ten
  minutes later, start a new default manager session: `fleet top --all` shows `<project>/alpha` as
  `down`. The session takes `T-2` with `fleet handover T-2 --to default`, gets one `HANDOVER` and
  answers the worker.
- [ ] Upgrade from 0.6.0 with a state database whose follower ran without `--project` and had read
  everything. Start the follower again with `--project`: no old event shows, the next one does.
