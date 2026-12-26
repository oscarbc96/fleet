//! The resync decision table and the alert for a host that stays down.

mod fake_store;
mod link_fx;
mod model_fx;
mod move_fx;
mod placed_fx;
mod queue_fx;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use fleet_orchestrator::Error;
use fleet_orchestrator::Result;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{ExecLevel, HostCfg};
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::hosts::{LaunchOnHost, Resync, RunOnHost, resync};
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::conn::Inbound;
use fleet_orchestrator::link::coordinator::{Coordinator, Deps, Prober};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::link::wire::{
    HeldLaunch, HelloParams, HelloReply, HostCall, HostReply, LaunchRef, Signal, SignalBody,
    SignalEnvelope, Spawned,
};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::ops::{self, SayOutcome, SayResult};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::{RunRef, SetParams};
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::spool::SetHook;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    EventFilter, LaunchRow, NewLaunch, NewRun, PlacedRow, RunId, RunRow, Store, Verdict,
};
use model_fx::{ModelHost, Seen};
use move_fx::Moves;
use placed_fx::Fx;

// ---- the table ----

fn lo(id: &str, n: u32, opened: bool, ended: bool) -> LaunchOnHost {
    LaunchOnHost {
        id: id.into(),
        n,
        opened,
        ended,
    }
}

fn on(run: RunId, state: RunState, launches: Vec<LaunchOnHost>) -> RunOnHost {
    RunOnHost {
        run,
        state,
        current_here: true,
        launches,
    }
}

fn at(run: RunId, id: &str, n: u32) -> LaunchRef {
    LaunchRef {
        run,
        launch_id: id.into(),
        launch_n: n,
    }
}

fn held(run: RunId, id: &str, n: u32) -> HeldLaunch {
    HeldLaunch {
        at: at(run, id, n),
        alive: true,
        spawned: None,
    }
}

/// `(adopt, resend, stop, lost)`.
type Want = [Vec<LaunchRef>; 4];

fn got(r: Resync) -> Want {
    [r.adopt, r.resend, r.stop, r.lost]
}

fn adopt(v: LaunchRef) -> Want {
    [vec![v], vec![], vec![], vec![]]
}
fn resend(v: LaunchRef) -> Want {
    [vec![], vec![v], vec![], vec![]]
}
fn stop(v: LaunchRef) -> Want {
    [vec![], vec![], vec![v], vec![]]
}
fn lost(v: LaunchRef) -> Want {
    [vec![], vec![], vec![], vec![v]]
}
fn nothing() -> Want {
    Default::default()
}

#[test]
fn resync_table() {
    use RunState::*;
    let open = |state| on(1, state, vec![lo("a", 2, true, false)]);
    let elsewhere = RunOnHost {
        current_here: false,
        ..open(Running)
    };
    let mut dead = held(1, "a", 2);
    dead.alive = false;
    let unanswered = |state| {
        on(
            1,
            state,
            vec![lo("a", 1, true, true), lo("b", 2, false, false)],
        )
    };

    let unopened = |id, n| HeldLaunch {
        alive: false,
        ..held(1, id, n)
    };
    let refused = |state| {
        on(
            1,
            state,
            vec![
                lo("a", 1, true, false),
                lo("b", 2, false, true),
                lo("c", 3, false, true),
            ],
        )
    };

    let cases: Vec<(&str, Vec<RunOnHost>, Vec<HeldLaunch>, Want)> = vec![
        ("empty, no runs", vec![], vec![], nothing()),
        (
            "1 unknown run",
            vec![],
            vec![held(1, "a", 2)],
            stop(at(1, "a", 2)),
        ),
        (
            "1 closed",
            vec![open(Closed)],
            vec![held(1, "a", 2)],
            stop(at(1, "a", 2)),
        ),
        (
            "1 elsewhere",
            vec![elsewhere.clone()],
            vec![held(1, "a", 2)],
            stop(at(1, "a", 2)),
        ),
        (
            "2 current",
            vec![open(Running)],
            vec![held(1, "a", 2)],
            adopt(at(1, "a", 2)),
        ),
        (
            "2 current, spawning",
            vec![open(Spawning)],
            vec![held(1, "a", 2)],
            adopt(at(1, "a", 2)),
        ),
        (
            "2 current, not alive",
            vec![open(Running)],
            vec![dead],
            adopt(at(1, "a", 2)),
        ),
        (
            "2 current, failed run",
            vec![open(Failed)],
            vec![held(1, "a", 2)],
            adopt(at(1, "a", 2)),
        ),
        (
            "3 greater",
            vec![open(Running)],
            vec![held(1, "z", 3)],
            adopt(at(1, "z", 3)),
        ),
        (
            "3 greater than a spawning launch",
            vec![open(Spawning)],
            vec![held(1, "z", 3)],
            adopt(at(1, "z", 3)),
        ),
        (
            "3 greater supersedes the current",
            vec![open(Running)],
            vec![held(1, "a", 2), held(1, "z", 3)],
            [vec![at(1, "z", 3)], vec![], vec![at(1, "a", 2)], vec![]],
        ),
        (
            "4 refused one",
            vec![on(1, Queued, vec![lo("a", 2, false, true)])],
            vec![held(1, "z", 2)],
            adopt(at(1, "z", 2)),
        ),
        (
            "4 opened",
            vec![on(1, Queued, vec![lo("a", 2, true, true)])],
            vec![held(1, "z", 2)],
            stop(at(1, "z", 2)),
        ),
        (
            "4 not ended",
            vec![on(1, Running, vec![lo("a", 2, false, false)])],
            vec![held(1, "z", 2)],
            stop(at(1, "z", 2)),
        ),
        (
            "4 the host relaunched before the hub's relaunch came",
            vec![on(
                1,
                Spawning,
                vec![lo("a", 1, true, false), lo("b", 2, false, false)],
            )],
            vec![held(1, "z", 2)],
            adopt(at(1, "z", 2)),
        ),
        (
            "refused, still known to the host",
            vec![on(1, Queued, vec![lo("a", 1, false, true)])],
            vec![held(1, "a", 1)],
            stop(at(1, "a", 1)),
        ),
        (
            "refused below the current",
            vec![on(
                1,
                Running,
                vec![
                    lo("a", 1, true, false),
                    lo("b", 2, false, true),
                    lo("c", 3, false, true),
                ],
            )],
            vec![held(1, "a", 1), held(1, "b", 2)],
            stop(at(1, "b", 2)),
        ),
        (
            "5 lower, unanswered, newer refused",
            vec![on(
                1,
                Failed,
                vec![lo("a", 1, false, false), lo("b", 2, false, true)],
            )],
            vec![held(1, "a", 1)],
            adopt(at(1, "a", 1)),
        ),
        (
            "5 lower, newer refused, still spawning",
            vec![on(
                1,
                Spawning,
                vec![lo("a", 1, true, false), lo("b", 2, false, true)],
            )],
            vec![held(1, "a", 1)],
            adopt(at(1, "a", 1)),
        ),
        (
            "6 queued, never answered",
            vec![on(1, Queued, vec![lo("a", 1, false, false)])],
            vec![],
            resend(at(1, "a", 1)),
        ),
        (
            "5 lower",
            vec![open(Running)],
            vec![held(1, "z", 1)],
            [vec![], vec![], vec![at(1, "z", 1)], vec![at(1, "a", 2)]],
        ),
        (
            "5 unanswered relaunch",
            vec![unanswered(Running)],
            vec![held(1, "a", 1)],
            nothing(),
        ),
        (
            "5 unanswered relaunch, spawning",
            vec![unanswered(Spawning)],
            vec![held(1, "a", 1)],
            resend(at(1, "b", 2)),
        ),
        (
            "6 resend",
            vec![on(1, Spawning, vec![lo("a", 1, false, false)])],
            vec![],
            resend(at(1, "a", 1)),
        ),
        (
            "6 ended",
            vec![on(1, Spawning, vec![lo("a", 1, false, true)])],
            vec![],
            nothing(),
        ),
        (
            "7 running",
            vec![open(Running)],
            vec![],
            lost(at(1, "a", 2)),
        ),
        ("7 review", vec![open(Review)], vec![], lost(at(1, "a", 2))),
        (
            "7 blocked",
            vec![open(Blocked)],
            vec![],
            lost(at(1, "a", 2)),
        ),
        ("7 closing", vec![open(Closing)], vec![], nothing()),
        (
            "7 ended",
            vec![on(1, Review, vec![lo("a", 1, true, true)])],
            vec![],
            nothing(),
        ),
        (
            "7 newer launches refused",
            vec![refused(Running)],
            vec![],
            lost(at(1, "a", 1)),
        ),
        (
            "5 newer launches refused",
            vec![refused(Running)],
            vec![held(1, "a", 1)],
            nothing(),
        ),
        (
            "5 refused after an opened one",
            vec![on(
                1,
                Running,
                vec![
                    lo("a", 1, true, true),
                    lo("b", 2, true, false),
                    lo("c", 3, false, true),
                ],
            )],
            vec![held(1, "a", 1), held(1, "b", 2)],
            [vec![], vec![], vec![at(1, "a", 1)], vec![]],
        ),
        (
            "closing, current id",
            vec![open(Closing)],
            vec![held(1, "a", 2)],
            nothing(),
        ),
        (
            "closing, own number where the hub's was refused",
            vec![on(
                1,
                Closing,
                vec![lo("a", 1, true, false), lo("b", 2, false, true)],
            )],
            vec![held(1, "z", 2)],
            stop(at(1, "z", 2)),
        ),
        (
            "closing, newer number",
            vec![open(Closing)],
            vec![held(1, "z", 3)],
            stop(at(1, "z", 3)),
        ),
        (
            "7 never opened",
            vec![on(1, Running, vec![lo("a", 1, false, false)])],
            vec![],
            nothing(),
        ),
        ("7 elsewhere", vec![elsewhere], vec![], nothing()),
        ("8 queued", vec![open(Queued)], vec![], nothing()),
        ("8 failed", vec![open(Failed)], vec![], nothing()),
        ("8 closed", vec![open(Closed)], vec![], nothing()),
        (
            "rebuilt database, another run id",
            vec![open(Running), on(7, Running, vec![lo("c", 1, true, false)])],
            vec![held(7, "a", 2), held(7, "c", 1)],
            [vec![at(7, "c", 1)], vec![], vec![at(7, "a", 2)], vec![]],
        ),
        (
            "own relaunch, next to an unopened one of the hub",
            vec![on(
                1,
                Spawning,
                vec![lo("a", 1, true, false), lo("b", 2, false, false)],
            )],
            vec![
                HeldLaunch {
                    alive: false,
                    ..held(1, "b", 2)
                },
                held(1, "x", 2),
            ],
            [vec![at(1, "x", 2)], vec![], vec![at(1, "b", 2)], vec![]],
        ),
        (
            "own relaunch that has not opened, next to the live worker",
            vec![open(Running)],
            vec![held(1, "a", 2), unopened("x", 3)],
            adopt(at(1, "a", 2)),
        ),
        (
            "the same when its worker is dead",
            vec![open(Running)],
            vec![
                HeldLaunch {
                    alive: false,
                    ..held(1, "a", 2)
                },
                unopened("x", 3),
            ],
            adopt(at(1, "a", 2)),
        ),
        (
            "own relaunch that opened, next to the worker it replaced",
            vec![open(Running)],
            vec![held(1, "a", 2), held(1, "x", 3)],
            [vec![at(1, "x", 3)], vec![], vec![at(1, "a", 2)], vec![]],
        ),
        (
            "own relaunch that has not opened, alone",
            vec![open(Running)],
            vec![unopened("x", 3)],
            adopt(at(1, "x", 3)),
        ),
        (
            "own relaunch, not announced, below two refused",
            vec![refused(Running)],
            vec![held(1, "z", 2)],
            adopt(at(1, "z", 2)),
        ),
        (
            "the same, closing",
            vec![refused(Closing)],
            vec![held(1, "z", 2)],
            nothing(),
        ),
        (
            "own number of the live launch",
            vec![refused(Running)],
            vec![held(1, "a", 1), held(1, "z", 1)],
            nothing(),
        ),
        (
            "duplicates",
            vec![open(Running)],
            vec![held(1, "a", 2), held(1, "a", 2)],
            adopt(at(1, "a", 2)),
        ),
        (
            "duplicates of a stopped one",
            vec![],
            vec![held(1, "a", 2), held(1, "a", 2)],
            stop(at(1, "a", 2)),
        ),
        (
            "ordered",
            vec![],
            vec![held(2, "b", 1), held(1, "d", 2), held(1, "c", 1)],
            [
                vec![],
                vec![],
                vec![at(1, "c", 1), at(1, "d", 2), at(2, "b", 1)],
                vec![],
            ],
        ),
    ];
    for (name, hub, list, want) in cases {
        assert_eq!(got(resync(&hub, &list)), want, "{name}");
    }
}

/// xorshift64.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn flag(&mut self) -> bool {
        self.below(2) == 0
    }
}

/// Held, and in no list by design: rule 5, and the current launch of a closing run.
fn left_alone(hub: &[RunOnHost], at: &LaunchRef) -> bool {
    let Some(r) = hub.iter().find(|r| r.run == at.run) else {
        return false;
    };
    let Some(current) = r.launches.iter().max_by_key(|l| l.n) else {
        return false;
    };
    if r.state == RunState::Closed || !r.current_here {
        return false;
    }
    if at.launch_id == current.id {
        return r.state == RunState::Closing;
    }
    let own = r.launches.iter().find(|l| l.id == at.launch_id);
    let closing = r.state == RunState::Closing;
    if !closing && own.is_some_and(|l| l.ended && !l.opened) {
        return false;
    }
    if at.launch_n >= current.n {
        return false;
    }
    let refused = r
        .launches
        .iter()
        .filter(|l| l.n > at.launch_n)
        .all(|l| l.ended && !l.opened);
    if refused {
        let pending = r.state == RunState::Spawning || own.is_some_and(|l| !l.opened && !l.ended);
        let live = r.launches.iter().filter(|l| l.opened || !l.ended);
        let relaunched = own.is_none() && live.map(|l| l.n).max().is_some_and(|n| at.launch_n > n);
        return closing || !(pending || relaunched);
    }
    !current.opened && !current.ended
}

#[test]
fn resync_adopts_and_stops_never_overlap() {
    use RunState::*;
    let states = [
        Queued, Spawning, Running, Blocked, Review, Closing, Closed, Failed,
    ];
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for round in 0..5000 {
        let mut hub = Vec::new();
        for run in 1..=rng.below(4) as i64 {
            let launches = (1..=rng.below(4) as u32)
                .map(|n| lo(&format!("h{run}-{n}"), n, rng.flag(), rng.flag()))
                .collect();
            let mut r = on(run, states[rng.below(8) as usize], launches);
            r.current_here = rng.below(4) != 0;
            hub.push(r);
        }
        let mut list: Vec<HeldLaunch> = (0..rng.below(7))
            .map(|_| {
                let run = 1 + rng.below(4) as i64;
                let n = 1 + rng.below(5) as u32;
                let id = match rng.below(3) {
                    0 => format!("x{}", rng.below(4)),
                    1 => format!("h{run}-{n}"),
                    _ => format!("h{}-{}", 1 + rng.below(3), 1 + rng.below(3)),
                };
                held(run, &id, n)
            })
            .collect();
        let out = resync(&hub, &list);

        let all: Vec<&LaunchRef> = [&out.adopt, &out.resend, &out.stop, &out.lost]
            .into_iter()
            .flatten()
            .collect();
        let ids: BTreeSet<&str> = all.iter().map(|a| a.launch_id.as_str()).collect();
        assert_eq!(ids.len(), all.len(), "round {round}: {out:?}");
        let mut adopted = BTreeMap::new();
        for a in &out.adopt {
            assert!(
                adopted.insert(a.run, ()).is_none(),
                "round {round}: {out:?}"
            );
        }
        for h in &list {
            let id = &h.at.launch_id;
            assert!(
                !out.resend
                    .iter()
                    .chain(&out.lost)
                    .any(|a| a.launch_id == *id)
            );
            let refs: Vec<&LaunchRef> = list
                .iter()
                .map(|h| &h.at)
                .filter(|a| a.launch_id == *id)
                .collect();
            // a known launch under another run id
            let foreign = hub.iter().any(|r| {
                r.launches.iter().any(|l| l.id == *id) && refs.iter().any(|a| a.run != r.run)
            });
            let adopted = out.adopt.iter().any(|a| a.launch_id == *id);
            let stopped = out.stop.iter().any(|a| a.launch_id == *id);
            let what = format!("round {round}, {id}: {out:?} {hub:?}");
            if foreign {
                assert!(!adopted && stopped, "{what}");
                continue;
            }
            let at = refs.iter().min_by_key(|a| (a.run, a.launch_n)).unwrap();
            let lists = usize::from(adopted) + usize::from(stopped);
            assert_eq!(lists, usize::from(!left_alone(&hub, at)), "{what}");
        }

        // the order of the inputs changes nothing
        list.reverse();
        hub.reverse();
        assert_eq!(resync(&hub, &list), out, "round {round}");
    }
}

// ---- the strand alert ----

const T0: i64 = 1_800_000_000;
const DOWN_AT: u64 = 120;
const STRAND: u64 = 30 * 60;

struct Net;
#[async_trait]
impl Tailnet for Net {
    async fn ips(&self) -> Result<Vec<IpAddr>> {
        Ok(vec![])
    }
    async fn whois(&self, _peer: SocketAddr) -> Result<String> {
        Ok(String::new())
    }
}

struct Keys;
impl SecretSource for Keys {
    fn read(&self, _reference: &str) -> std::result::Result<String, SecretError> {
        Err(SecretError::Locked)
    }
}

struct Probe;
#[async_trait]
impl Prober for Probe {
    async fn probe(&self, _host: &HostCfg) -> bool {
        false
    }
}

#[derive(Default)]
struct Notes {
    lines: Mutex<Vec<String>>,
    /// Hosts and reasons of the notices sent as host notices.
    hosts: Mutex<Vec<(String, String)>>,
    /// Subjects and reasons of the notices taken back.
    cleared: Mutex<Vec<(String, String)>>,
    /// Nobody can be reached.
    unreachable: AtomicBool,
    /// The notification command fails.
    failing: AtomicBool,
}
impl Notifier for Notes {
    fn host_notice(&self, host: &str, reason: &str, title: &str, body: &str) -> Result<Handoff> {
        self.hosts
            .lock()
            .unwrap()
            .push((host.into(), reason.into()));
        if self.unreachable.load(Ordering::SeqCst) {
            return Ok(Handoff::Undelivered);
        }
        if self.failing.load(Ordering::SeqCst) {
            return Err(Error::Db("osascript failed".into()));
        }
        self.notify(title, body).map(|()| Handoff::Delivered)
    }

    fn clear(&self, subject: &str, reason: &str) -> Result<()> {
        let gone = (subject.to_owned(), reason.to_owned());
        self.cleared.lock().unwrap().push(gone);
        Ok(())
    }

    fn notify(&self, title: &str, body: &str) -> Result<()> {
        self.lines.lock().unwrap().push(format!("{title} | {body}"));
        Ok(())
    }
}

struct Rig {
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    notes: Arc<Notes>,
    coord: Arc<Coordinator>,
    dir: tempfile::TempDir,
}

async fn load(
    store: &Arc<TursoStore>,
    clock: &Arc<FakeClock>,
    notes: &Arc<Notes>,
) -> Arc<Coordinator> {
    let host: HostCfg = toml::from_str(
        "name='vm'\nrex='vm'\nrole='worker'\nkey_ref='op://vault/item/key'\n\
         tailnet='vm.example.ts.net'\naccept=['*']",
    )
    .unwrap();
    Coordinator::load(Deps {
        store: store.clone(),
        hub: Hub::new(store.clone(), clock.clone()),
        notifier: notes.clone(),
        clock: clock.clone(),
        hosts: vec![host],
        secrets: Arc::new(Keys),
        net: Arc::new(Net),
        probe: Arc::new(Probe),
        apply: None,
        strand_after: Duration::from_secs(STRAND),
    })
    .await
    .unwrap()
}

async fn rig() -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::from_second(T0).unwrap()));
    let store = Arc::new(
        TursoStore::open(&dir.path().join("fleet.db"), clock.clone())
            .await
            .unwrap(),
    );
    let notes = Arc::new(Notes::default());
    let coord = load(&store, &clock, &notes).await;
    Rig {
        store,
        clock,
        notes,
        coord,
        dir,
    }
}

impl Rig {
    fn advance(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
    }

    async fn tick(&self) {
        for probe in self.coord.tick().await {
            probe.await.unwrap();
        }
    }

    async fn beat(&self) {
        let sample = serde_json::json!({
            "free_gb": 32.0, "load1": 1.0, "ncpu": 8, "disk_free_gb": 50.0, "swap_used_gb": 0.0,
            "pressure": fleet_orchestrator::config::MemoryPressure::Normal,
            "thermal": fleet_orchestrator::config::Thermal::Nominal,
            "on_ac": null, "battery_pct": null, "network_up": null});
        let beat = serde_json::json!({
            "sample": sample, "live": [], "lock_used": 0, "lock_total": 2, "op": "unlocked",
            "accounts": [], "runtimes": ["claude"], "version": "0.6.0", "link": [1, 0]});
        self.coord
            .open("vm")
            .on("vm", "host.beat", beat)
            .await
            .unwrap();
    }

    /// Beat, then silence until the host is seen down.
    async fn go_down(&self) {
        self.beat().await;
        self.advance(DOWN_AT);
        self.tick().await;
        self.tick().await;
        let rows = self.store.list_hosts().await.unwrap();
        assert_eq!(rows[0].state, "down");
    }

    async fn run(&self, ticket: &str, host: Option<&str>) -> RunId {
        self.run_of("side-app", ticket, host).await
    }

    async fn run_of(&self, project: &str, ticket: &str, host: Option<&str>) -> RunId {
        let id = self
            .store
            .insert_run(NewRun {
                requires: Vec::new(),
                project: project.into(),
                ticket: ticket.into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: PathBuf::from("/tmp/run"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap()
            .id;
        assert!(self.store.place_run(id, host).await.unwrap());
        id
    }

    async fn alerts(&self) -> Vec<String> {
        let events = needs_owner(&self.store).await;
        events
            .into_iter()
            .filter(|t| t.contains("fleet relaunch"))
            .collect()
    }

    fn notes(&self) -> Vec<String> {
        let notes = self.notes.lines.lock().unwrap();
        notes
            .iter()
            .filter(|n| n.contains("fleet relaunch"))
            .cloned()
            .collect()
    }
}

async fn needs_owner(s: &TursoStore) -> Vec<String> {
    s.events_after(0, Default::default(), 1000)
        .await
        .unwrap()
        .iter()
        .filter(|e| e.kind == "NEEDS_OWNER")
        .map(fleet_orchestrator::events::format_line)
        .collect()
}

#[tokio::test]
async fn strand_alert_once_per_host() {
    let r = rig().await;
    for t in ["T-1", "T-2", "T-3"] {
        r.run(t, Some("vm")).await;
    }
    r.run("T-LOCAL", None).await;
    r.run("T-OTHER", Some("vm2")).await;
    let closed = r.run("T-DONE", Some("vm")).await;
    r.store
        .transition(closed, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    r.go_down().await;
    assert_eq!(r.notes(), Vec::<String>::new());
    r.advance(STRAND);
    r.tick().await;
    r.tick().await;
    let notes = r.notes();
    assert_eq!(notes.len(), 1, "{notes:?}");
    for part in [
        "host vm",
        "down for 30 min",
        "#1 T-1, #2 T-2, #3 T-3",
        "Wait",
        "fleet relaunch RUN --host local",
    ] {
        assert!(notes[0].contains(part), "{part}: {}", notes[0]);
    }
    for part in ["T-LOCAL", "T-OTHER", "T-DONE", "more"] {
        assert!(!notes[0].contains(part), "{part}: {}", notes[0]);
    }
    assert_eq!(r.alerts().await.len(), 1);
    r.advance(STRAND);
    r.tick().await;
    assert_eq!(r.notes().len(), 1);
    assert_eq!(r.alerts().await.len(), 1);
    // up again, then down again: a new period
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    assert_eq!(r.notes().len(), 2);
    assert_eq!(r.alerts().await.len(), 2);
}

#[tokio::test]
async fn short_outage_no_alert() {
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.advance(29 * 60);
    r.tick().await;
    assert_eq!(r.notes(), Vec::<String>::new());
    assert_eq!(
        r.store.list_hosts().await.unwrap()[0].strand_notified_at,
        None
    );
}

#[tokio::test]
async fn strand_without_runs_claims_nothing() {
    let r = rig().await;
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    assert_eq!(r.notes(), Vec::<String>::new());
    assert_eq!(
        r.store.list_hosts().await.unwrap()[0].strand_notified_at,
        None
    );
    r.run("T-1", Some("vm")).await;
    r.tick().await;
    assert_eq!(r.notes().len(), 1);
}

#[tokio::test]
async fn strand_alert_survives_hub_restart() {
    let mut r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    assert_eq!(r.notes().len(), 1);
    r.coord = load(&r.store, &r.clock, &r.notes).await;
    r.advance(60);
    r.tick().await;
    r.tick().await;
    assert_eq!(r.notes().len(), 1);
    assert_eq!(r.alerts().await.len(), 1);
}

#[tokio::test]
async fn strand_alert_lists_ten_runs_with_clean_labels() {
    let r = rig().await;
    for i in 1..=12 {
        let id = r.run(&format!("T-{i}"), Some("vm")).await;
        if i == 1 {
            r.store
                .upsert_placed(&PlacedRow {
                    run_id: id,
                    host: "vm".into(),
                    repo: None,
                    branch: None,
                    head_sha: None,
                    host_cwd: None,
                    rex_session: None,
                    label: Some("fix\u{1b}[31m\nlogin".into()),
                    program_status: None,
                    updated_at: T0,
                })
                .await
                .unwrap();
        }
    }
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    let notes = r.notes();
    assert!(notes[0].contains("#1 fix[31mlogin, #2 T-2"), "{}", notes[0]);
    assert!(notes[0].contains("#10 T-10 and 2 more"), "{}", notes[0]);
    assert!(!notes[0].contains("T-11"), "{}", notes[0]);
}

#[tokio::test]
async fn strand_claim_and_event_are_written_together() {
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    let sql = turso::Builder::new_local(&r.dir.path().join("fleet.db").to_string_lossy())
        .build()
        .await
        .unwrap()
        .connect()
        .unwrap();
    sql.execute("ALTER TABLE events RENAME TO events_away", ())
        .await
        .unwrap();
    r.advance(STRAND);
    r.tick().await;
    // no event, so no claim and no notice yet
    assert_eq!(
        r.store.list_hosts().await.unwrap()[0].strand_notified_at,
        None
    );
    assert_eq!(r.notes(), Vec::<String>::new());
    sql.execute("ALTER TABLE events_away RENAME TO events", ())
        .await
        .unwrap();
    r.tick().await;
    r.tick().await;
    assert_eq!(r.alerts().await.len(), 1);
    assert_eq!(r.notes().len(), 1);
    let sent = r.notes.hosts.lock().unwrap().clone();
    assert_eq!(sent, [("vm".to_owned(), "host_stranded".to_owned())]);
}

#[tokio::test]
async fn host_notice_nobody_got_is_recorded() {
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.notes.unreachable.store(true, Ordering::SeqCst);
    r.advance(STRAND);
    r.tick().await;
    let events = r
        .store
        .events_after(0, Default::default(), 1000)
        .await
        .unwrap();
    let lost: Vec<_> = events.iter().filter(|e| e.kind == "undelivered").collect();
    assert_eq!(lost.len(), 1, "{events:?}");
    assert_eq!(lost[0].ticket.as_deref(), Some("vm"));
}

#[tokio::test]
async fn host_notice_that_failed_is_recorded() {
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.notes.failing.store(true, Ordering::SeqCst);
    r.advance(STRAND);
    r.tick().await;
    let events = r
        .store
        .events_after(0, Default::default(), 1000)
        .await
        .unwrap();
    let lost: Vec<_> = events.iter().filter(|e| e.kind == "undelivered").collect();
    assert_eq!(lost.len(), 1, "{events:?}");
    assert_eq!(lost[0].ticket.as_deref(), Some("vm"));
}

impl Rig {
    /// Host notices in the feed of a project's manager.
    async fn feed(&self, project: &str) -> usize {
        let filter = EventFilter {
            project: Some(project.into()),
            with_global: true,
            ..Default::default()
        };
        let events = self.store.events_after(0, filter, 1000).await.unwrap();
        events.iter().filter(|e| e.kind == "NEEDS_OWNER").count()
    }

    async fn close(&self, id: RunId) {
        self.store
            .transition(id, RunState::Closed, Cause::Cancel, None)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn project_feed_gets_the_hosts_of_its_open_runs() {
    let r = rig().await;
    let id = r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    assert_eq!(r.feed("side-app").await, 1);
    assert_eq!(r.feed("other-app").await, 0);
    // a replay after the runs closed still tells its own project
    r.close(id).await;
    assert_eq!(r.feed("side-app").await, 1);
}

#[tokio::test]
async fn run_placed_after_the_outage_brings_no_old_notice() {
    let r = rig().await;
    let id = r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.advance(STRAND);
    r.tick().await;
    r.close(id).await;
    r.advance(24 * 3600);
    r.beat().await;
    r.run_of("other-app", "T-2", Some("vm")).await;
    assert_eq!(r.feed("other-app").await, 0);
}

#[tokio::test]
async fn any_host_notice_is_addressed_when_written() {
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    let event = EventKind::NeedsOwner.new_event(None, None, Some("vm"), "host_skewed: x");
    r.store.append_event(event).await.unwrap();
    r.run_of("other-app", "T-2", Some("vm")).await;
    assert_eq!(r.feed("side-app").await, 1);
    assert_eq!(r.feed("other-app").await, 0);
}

#[tokio::test]
async fn strand_after_follows_the_timer_seam() {
    // SAFETY: nextest runs each test in its own process, before any other thread reads env.
    unsafe { std::env::set_var("FLEET_TEST_LINK_TIMERS", "0.1") };
    let r = rig().await;
    r.run("T-1", Some("vm")).await;
    r.go_down().await;
    r.advance(STRAND / 10 - 1);
    r.tick().await;
    assert_eq!(r.notes(), Vec::<String>::new());
    r.advance(1);
    r.tick().await;
    assert_eq!(r.notes().len(), 1);
}

#[tokio::test]
async fn strand_notice_clears_when_back() {
    let rig = rig().await;
    rig.run("T-1", Some("vm")).await;
    rig.go_down().await;
    rig.advance(STRAND);
    rig.tick().await;
    assert_eq!(rig.notes().len(), 1);
    let gone = ("vm".to_owned(), "host_stranded".to_owned());
    assert!(!rig.notes.cleared.lock().unwrap().contains(&gone));
    rig.beat().await;
    for _ in 0..support::polls(10) {
        if rig.notes.cleared.lock().unwrap().contains(&gone) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rig.beat().await;
    let cleared = rig.notes.cleared.lock().unwrap().clone();
    assert_eq!(cleared.iter().filter(|c| **c == gone).count(), 1);
    // the next outage is told again
    rig.go_down().await;
    rig.advance(STRAND);
    rig.tick().await;
    assert_eq!(rig.notes().len(), 2);
}

// ---- hello ----

struct NoHook;

#[async_trait]
impl SetHook for NoHook {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        true
    }
}

/// A hub that has a run placed on `vm`, and the hellos `vm` sends.
struct Hello {
    fx: Fx,
    coord: Arc<Coordinator>,
}

fn spawned(block: &str) -> Spawned {
    Spawned {
        cwd: "/host/wt".into(),
        branch: Some("fleet/T-1".into()),
        session: "S-host".into(),
        window_id: "w9".into(),
        block_id: Some(block.into()),
        label: "T-1".into(),
        account: None,
        model: None,
    }
}

fn open(at: LaunchRef, block: &str) -> HeldLaunch {
    HeldLaunch {
        at,
        alive: true,
        spawned: Some(spawned(block)),
    }
}

impl Hello {
    async fn new() -> Hello {
        let fx = Fx::new().await;
        let host: HostCfg = toml::from_str(
            "name='vm'\nrex='vm'\nrole='worker'\nkey_ref='op://vault/item/key'\n\
             tailnet='vm.example.ts.net'\naccept=['*']",
        )
        .unwrap();
        let coord = Coordinator::load(Deps {
            store: fx.store.clone(),
            hub: fx.ctx.hub.clone(),
            notifier: fx.notifier.clone(),
            clock: fx.clock.clone(),
            hosts: vec![host],
            secrets: Arc::new(Keys),
            net: Arc::new(Net),
            probe: Arc::new(Probe),
            apply: Some((Arc::new(fx.ctx.clone()), Arc::new(NoHook))),
            strand_after: Duration::from_secs(STRAND),
        })
        .await
        .unwrap();
        Hello { fx, coord }
    }

    /// The launches the host has to stop.
    async fn hello(&self, launches: Vec<HeldLaunch>) -> Vec<String> {
        let p = HelloParams {
            host: "vm".into(),
            version: "0.6.0".into(),
            link: (1, 0),
            launches,
        };
        let reply = self
            .coord
            .open("vm")
            .on("vm", "host.hello", serde_json::to_value(p).unwrap())
            .await
            .unwrap();
        serde_json::from_value::<HelloReply>(reply).unwrap().stop
    }

    /// Launch `id` sent to `vm`, its answer not here yet. The run is `spawning`.
    async fn sent(&self, run: &RunRow, id: &str) -> LaunchRef {
        let l = self
            .fx
            .store
            .insert_launch(NewLaunch {
                id: id.into(),
                run_id: run.id,
                host: Some("vm".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        at(run.id, id, l.n)
    }

    async fn spawning(&self, ticket: &str) -> RunRow {
        let new = self.fx.insert(ticket, RunKind::Work, None).await;
        let run = self.fx.store.insert_run(new).await.unwrap();
        self.fx.spawnable(&run);
        assert!(self.fx.store.place_run(run.id, Some("vm")).await.unwrap());
        assert!(self.fx.store.claim_queued(run.id).await.unwrap());
        self.fx.run(run.id).await
    }

    async fn becomes(&self, id: RunId, want: RunState) -> RunRow {
        for _ in 0..support::polls(10) {
            let run = self.fx.run(id).await;
            if run.state == want {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("run {id}: {:?}, not {want:?}", self.fx.run(id).await.state);
    }

    async fn calls(&self, n: usize) -> Vec<HostCall> {
        for _ in 0..support::polls(10) {
            if self.fx.link.calls().len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let calls: Vec<_> = self.fx.link.calls().into_iter().map(|c| c.1).collect();
        assert_eq!(calls.len(), n, "{calls:?}");
        calls
    }

    /// Give a step that must not happen the time to happen.
    async fn settle(&self) {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    async fn signal(&self, at: &LaunchRef, body: SignalBody) -> Vec<String> {
        let s = Signal {
            uuid: uuid::Uuid::new_v4().to_string(),
            at: at.clone(),
            ts_ms: self.fx.clock_s() * 1000,
            body,
        };
        let batch = vec![SignalEnvelope::try_from(s).unwrap()];
        apply_batch(&self.fx.ctx, Some(&NoHook), None, "vm", batch)
            .await
            .unwrap()
            .stop
    }

    async fn told(&self) -> Vec<String> {
        needs_owner(&self.fx.store).await
    }
}

#[tokio::test]
async fn lost_spawn_reply_is_adopted() {
    let h = Hello::new().await;
    let run = h.spawning("T-1").await;
    let l = h.sent(&run, "l-1").await;
    let now = h.fx.run_dir(&run).join("inbox.now.md");
    std::fs::write(&now, "in the call\n").unwrap();
    assert!(h.hello(vec![open(l, "b9")]).await.is_empty());
    h.becomes(run.id, RunState::Running).await;
    let l = h.fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(l.len(), 1);
    assert_eq!(l[0].block_id.as_deref(), Some("b9"));
    assert_eq!(l[0].window_id.as_deref(), Some("w9"));
    let row = h.fx.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!(row.host_cwd.as_deref(), Some("/host/wt"));
    h.settle().await;
    assert!(!now.exists(), "the text went with the launch");
    assert!(h.fx.link.calls().is_empty(), "nothing is sent again");
}

#[tokio::test]
async fn lost_launch_alerts_and_never_respawns() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    h.fx.spawnable(&run);
    assert!(h.hello(vec![]).await.is_empty());
    h.becomes(run.id, RunState::Failed).await;
    h.hello(vec![]).await;
    h.settle().await;
    let told = h.told().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("T-1") && told[0].contains("no longer knows launch 1"));
    assert!(told[0].contains("may still be there, start it again with"));
    assert!(h.fx.link.calls().is_empty(), "nothing is started for it");
    // the owner can start it again; the host is not asked about a launch it does not know
    h.fx.link
        .answer("spawn", Ok(HostReply::Spawned(spawned("b2"))));
    fleet_orchestrator::spawn::launch(&h.fx.ctx, run.id, Cause::Relaunch)
        .await
        .unwrap();
    h.becomes(run.id, RunState::Running).await;
    assert!(matches!(h.calls(1).await[0], HostCall::Spawn(_)));
}

#[tokio::test]
async fn half_lost_launch_is_told_at_the_next_hello() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    // the hub died right after it gave the launch up
    let l = format!("l-{}", run.id);
    h.fx.store
        .end_launch(&l, Verdict::Abandoned, None)
        .await
        .unwrap();
    h.hello(vec![]).await;
    h.becomes(run.id, RunState::Failed).await;
    assert_eq!(h.told().await.len(), 1);
}

#[tokio::test]
async fn resend_is_idempotent() {
    let h = Hello::new().await;
    let run = h.spawning("T-1").await;
    let l = h.sent(&run, "l-1").await;
    let now = h.fx.run_dir(&run).join("inbox.now.md");
    std::fs::write(&now, "in the call\n").unwrap();
    let answer = h.fx.link.hold("spawn");
    h.hello(vec![]).await;
    let calls = h.calls(1).await;
    let HostCall::Spawn(spec) = &calls[0] else {
        panic!("{calls:?}")
    };
    assert_eq!(spec.at, l);
    assert_eq!(spec.inbox, "in the call\n");
    // the launch is in its call: another hello sends no second one
    h.hello(vec![]).await;
    h.settle().await;
    h.calls(1).await;
    answer.send(Ok(HostReply::Spawned(spawned("b9")))).unwrap();
    h.becomes(run.id, RunState::Running).await;
    assert_eq!(h.fx.store.list_launches(run.id).await.unwrap().len(), 1);
    assert!(h.hello(vec![open(l, "b9")]).await.is_empty());
    h.settle().await;
    h.calls(1).await;
    assert!(!now.exists());
}

#[tokio::test]
async fn received_but_unopened_launch_is_sent_again() {
    let h = Hello::new().await;
    let run = h.spawning("T-1").await;
    let l = h.sent(&run, "l-1").await;
    h.fx.link
        .answer("spawn", Ok(HostReply::Spawned(spawned("b9"))));
    let known = HeldLaunch {
        at: l,
        alive: false,
        spawned: None,
    };
    assert!(h.hello(vec![known]).await.is_empty());
    h.becomes(run.id, RunState::Running).await;
    h.calls(1).await;
}

#[tokio::test]
async fn host_relaunch_during_hub_outage_is_adopted() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    let id = uuid::Uuid::new_v4().to_string();
    let new = at(run.id, &id, 2);
    assert!(h.hello(vec![open(new.clone(), "b2")]).await.is_empty());
    h.settle().await;
    assert_eq!(h.fx.run(run.id).await.state, RunState::Running);
    assert!(h.told().await.is_empty(), "never lost");
    let body = SignalBody::Launched {
        replaces: format!("l-{}", run.id),
        spawned: spawned("b2"),
    };
    assert!(h.signal(&new, body).await.is_empty());
    let l = h.fx.store.list_launches(run.id).await.unwrap();
    assert_eq!((l.len(), l[1].id.as_str()), (2, id.as_str()));
    assert_eq!(l[1].block_id.as_deref(), Some("b2"));
    assert!(h.hello(vec![open(new, "b2")]).await.is_empty());
    h.settle().await;
    assert!(h.fx.link.calls().is_empty());
}

#[tokio::test]
async fn adopted_worker_gets_the_waiting_text() {
    let h = Hello::new().await;
    // one whose answer was lost, and one that ran through the outage
    let lost = h.spawning("T-1").await;
    let l = h.sent(&lost, "l-a").await;
    let ran = h.fx.placed("T-2").await;
    for r in [&lost, &ran] {
        std::fs::write(h.fx.run_dir(r).join("inbox.md"), "please wait\n").unwrap();
        h.fx.link.answer(
            "say",
            Ok(HostReply::Said(SayResult {
                outcome: SayOutcome::Typed,
                message: "sent".into(),
            })),
        );
    }
    let r = at(ran.id, &format!("l-{}", ran.id), 1);
    h.hello(vec![open(l, "b9"), open(r, "b1")]).await;
    let mut to: Vec<RunId> = h
        .calls(2)
        .await
        .iter()
        .map(|c| match c {
            HostCall::Say { at, text } => {
                assert!(text.contains("please wait"));
                at.run
            }
            other => panic!("{other:?}"),
        })
        .collect();
    to.sort_unstable();
    assert_eq!(to, [lost.id, ran.id]);
    h.settle().await;
    for r in [&lost, &ran] {
        let dir = h.fx.run_dir(r);
        let left = std::fs::read_to_string(dir.join("inbox.md")).unwrap_or_default();
        assert_eq!(left, "");
        assert!(!dir.join("inbox.now.md").exists());
    }
}

#[tokio::test]
async fn reused_run_id_is_stopped_not_adopted() {
    let h = Hello::new().await;
    let one = h.fx.placed("T-1").await;
    let two = h.fx.placed("T-2").await;
    let (a, b) = (format!("l-{}", one.id), format!("l-{}", two.id));
    // the database was rebuilt: the host has launch `a` under the id run two has now
    let list = vec![open(at(two.id, &a, 3), "b7"), open(at(two.id, &b, 1), "b1")];
    assert_eq!(h.hello(list).await, std::slice::from_ref(&a));
    h.settle().await;
    let l = h.fx.store.list_launches(two.id).await.unwrap();
    assert_eq!((l.len(), l[0].id.as_str()), (1, b.as_str()));
    // also when the run the launch belongs to is closed by now
    for to in [RunState::Closing, RunState::Closed] {
        h.fx.store
            .transition(one.id, to, Cause::Close, None)
            .await
            .unwrap();
    }
    let list = vec![open(at(two.id, &a, 3), "b7"), open(at(two.id, &b, 1), "b1")];
    assert_eq!(h.hello(list).await, [a]);
}

#[tokio::test]
async fn lower_live_launch_adopted_and_heard() {
    let h = Hello::new().await;
    let run = h.spawning("T-1").await;
    let low = h.sent(&run, "l-1").await;
    h.sent(&run, "l-2").await;
    h.fx.store
        .end_launch("l-2", Verdict::Abandoned, None)
        .await
        .unwrap();
    assert!(h.hello(vec![open(low.clone(), "b9")]).await.is_empty());
    h.becomes(run.id, RunState::Running).await;
    let l = h.fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(l[0].block_id.as_deref(), Some("b9"));
    assert_eq!(l[0].ended_at, None);
    let program = SignalBody::Program {
        status: "busy".into(),
    };
    assert!(h.signal(&low, program).await.is_empty());
    let row = h.fx.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!(row.program_status.as_deref(), Some("busy"));
}

/// The host relaunched its worker under the number of the hub's own unanswered relaunch: the
/// hello leaves it alone and its announcement is taken.
#[tokio::test]
async fn host_launch_under_an_unanswered_hub_number_is_adopted() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    let first = format!("l-{}", run.id);
    let c = Cause::RelaunchReplace;
    let moved = h.fx.store.transition(run.id, RunState::Spawning, c, None);
    moved.await.unwrap();
    h.sent(&run, "l-hub").await;
    let id = uuid::Uuid::new_v4().to_string();
    let new = at(run.id, &id, 2);
    assert!(h.hello(vec![open(new.clone(), "b2")]).await.is_empty());
    h.settle().await;
    assert!(h.told().await.is_empty(), "never lost");
    let body = SignalBody::Launched {
        replaces: first,
        spawned: spawned("b2"),
    };
    assert!(h.signal(&new, body).await.is_empty());
    let l = h.fx.store.list_launches(run.id).await.unwrap();
    let mine = l.iter().find(|l| l.id == id).unwrap();
    assert_eq!((mine.n, mine.block_id.as_deref()), (2, Some("b2")));
    let hub = l.iter().find(|l| l.id == "l-hub").unwrap();
    assert_eq!(hub.verdict, Some(Verdict::Abandoned));
    assert!(h.hello(vec![open(new, "b2")]).await.is_empty());
    h.settle().await;
    assert_eq!(h.fx.run(run.id).await.state, RunState::Running);
}

/// The host opened the hub's relaunch, its answer was lost, and the host replaced that worker by
/// itself: both launches before the new one are over. Found by `at_most_one_current_launch`.
#[tokio::test]
async fn a_launch_adopted_past_a_lost_answer_ends_all_before_it() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    let c = Cause::RelaunchReplace;
    let moved = h.fx.store.transition(run.id, RunState::Spawning, c, None);
    moved.await.unwrap();
    let hub = uuid::Uuid::new_v4().to_string();
    h.sent(&run, &hub).await;
    let id = uuid::Uuid::new_v4().to_string();
    let new = at(run.id, &id, 3);
    let body = SignalBody::Launched {
        replaces: hub,
        spawned: spawned("b3"),
    };
    assert!(h.signal(&new, body).await.is_empty());
    let all = h.fx.store.list_launches(run.id).await.unwrap();
    let open: Vec<_> = all.iter().filter(|l| l.ended_at.is_none()).collect();
    assert_eq!(open.len(), 1, "{open:?}");
    assert_eq!(open[0].id, id);
    assert_eq!(h.fx.store.list_outcomes(run.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn queued_leftover_on_host_is_stopped() {
    let h = Hello::new().await;
    let run = h.spawning("T-1").await;
    let l = h.sent(&run, "l-1").await;
    h.fx.store
        .end_launch("l-1", Verdict::Abandoned, None)
        .await
        .unwrap();
    h.fx.store
        .transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await
        .unwrap();
    let left = HeldLaunch {
        at: l.clone(),
        alive: false,
        spawned: None,
    };
    assert_eq!(h.hello(vec![left]).await, ["l-1"]);
    assert_eq!(h.hello(vec![open(l.clone(), "b9")]).await, ["l-1"]);
    h.settle().await;
    assert_eq!(h.fx.run(run.id).await.state, RunState::Queued);
    // what it still says changes nothing
    let done = SignalBody::Program {
        status: "busy".into(),
    };
    h.signal(&l, done).await;
    assert_eq!(h.fx.run(run.id).await.state, RunState::Queued);
}

#[tokio::test]
async fn worker_its_host_gave_up_leaves_running() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    let l = at(run.id, &format!("l-{}", run.id), 1);
    let body = SignalBody::NeedsOwner {
        reason: "relaunch_cap".into(),
        text: "3 relaunches in 60 min".into(),
    };
    h.signal(&l, body).await;
    let run = h.fx.run(run.id).await;
    assert_eq!(run.state, RunState::Failed);
    assert_eq!(run.fail_kind.as_deref(), Some("relaunch_cap"));
}

// ---- an unanswered launch sent again ----

impl Hello {
    /// Launch `l-1` unanswered, its text in the call, and sent once more by a hello.
    async fn resent(&self) -> (RunRow, LaunchRef, Answer) {
        let run = self.spawning("T-1").await;
        let l = self.sent(&run, "l-1").await;
        std::fs::write(self.now(&run), "in the call\n").unwrap();
        let answer = self.fx.link.hold("spawn");
        self.hello(vec![]).await;
        self.calls(1).await;
        (run, l, answer)
    }

    fn now(&self, run: &RunRow) -> PathBuf {
        self.fx.run_dir(run).join("inbox.now.md")
    }

    /// No stop gets through: an owed one stays owed.
    fn stops_fail(&self) {
        for _ in 0..5 {
            let away = Err(Error::HostAway("host vm down".into()));
            self.fx.link.answer("stop", away);
        }
    }

    async fn owed(&self) -> Vec<String> {
        let owed = ops::owed_stops(&self.fx.ctx, "vm").await.unwrap();
        owed.into_iter().map(|o| o.launch).collect()
    }

    async fn close(&self, run: &RunRow) {
        let r = RunRef {
            project: run.project.clone(),
            ticket: run.ticket.clone(),
            kind: run.kind,
        };
        ops::close(&self.fx.ctx, &r, Verdict::Pass, None)
            .await
            .unwrap();
    }
}

type Answer = tokio::sync::oneshot::Sender<Result<HostReply>>;

fn link_closed() -> Result<HostReply> {
    Err(Error::HostAway("link closed".into()))
}

#[tokio::test]
async fn away_resend_keeps_the_open_worker() {
    let h = Hello::new().await;
    let (run, l, answer) = h.resent().await;
    answer.send(link_closed()).ok();
    h.settle().await;
    // the first call may have opened it
    assert_eq!(h.fx.run(run.id).await.state, RunState::Spawning);
    let launches = h.fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(launches.len(), 1);
    assert_eq!(launches[0].ended_at, None);
    let text = std::fs::read_to_string(h.now(&run)).unwrap();
    assert_eq!(text, "in the call\n");
    assert!(h.hello(vec![open(l, "b9")]).await.is_empty());
    h.becomes(run.id, RunState::Running).await;
}

#[tokio::test]
async fn failed_resend_of_a_closed_run_keeps_its_owed_stop() {
    let too_large = || Err(Error::Other("the call is too large".into()));
    for reply in [link_closed(), too_large()] {
        let h = Hello::new().await;
        h.stops_fail();
        let (run, _, answer) = h.resent().await;
        h.close(&run).await;
        assert_eq!(h.owed().await, ["l-1"]);
        let what = format!("{reply:?}");
        answer.send(reply).ok();
        h.settle().await;
        assert_eq!(h.owed().await, ["l-1"], "{what}");
    }
}

#[tokio::test]
async fn permanent_error_of_a_resend_owes_the_stop() {
    let h = Hello::new().await;
    h.stops_fail();
    let (run, _, answer) = h.resent().await;
    let too_large = Error::Other("the call is too large".into());
    answer.send(Err(too_large)).ok();
    h.becomes(run.id, RunState::Failed).await;
    h.settle().await;
    assert_eq!(h.owed().await, ["l-1"]);
}

#[tokio::test]
async fn resend_that_cannot_be_built_owes_the_stop() {
    let h = Hello::new().await;
    h.stops_fail();
    let run = h.spawning("T-1").await;
    h.sent(&run, "l-1").await;
    std::fs::remove_file(h.fx.run_dir(&run).join("spawn.json")).unwrap();
    h.hello(vec![]).await;
    h.becomes(run.id, RunState::Failed).await;
    h.settle().await;
    assert_eq!(h.owed().await, ["l-1"]);
    let calls = h.fx.link.calls();
    assert!(
        calls.iter().all(|c| matches!(c.1, HostCall::Stop { .. })),
        "{calls:?}"
    );
}

#[tokio::test]
async fn waiting_host_launch_leaves_the_run_live() {
    let h = Hello::new().await;
    let run = h.fx.placed("T-1").await;
    let l = h.fx.store.list_launches(run.id).await.unwrap().remove(0);
    let body = SignalBody::NeedsOwner {
        reason: "launch_waits".into(),
        text: "this host does not accept side-app".into(),
    };
    h.signal(&at(run.id, &l.id, l.n), body).await;
    assert_eq!(h.fx.run(run.id).await.state, RunState::Running);
    let l = h.fx.store.list_launches(run.id).await.unwrap().remove(0);
    assert_eq!(l.ended_at, None);
    let told = h.told().await;
    assert!(
        told.len() == 1 && told[0].contains("does not accept"),
        "{told:?}"
    );
}

/// The answer the hub never had comes with a hello while a resend of the same launch fails.
#[tokio::test]
async fn failed_resend_does_not_stop_a_worker_adopted_behind_it() {
    let h = Hello::new().await;
    h.stops_fail();
    let run = h.spawning("T-1").await;
    let l = h.sent(&run, "l-1").await;
    std::fs::remove_file(h.fx.run_dir(&run).join("spawn.json")).unwrap();
    let lock = h.fx.ctx.run_locks.lock_for(run.id);
    let guard = lock.lock().await;
    // the lock is fair: the resend gets it first, the adoption next
    h.hello(vec![]).await;
    h.settle().await;
    h.hello(vec![open(l, "b9")]).await;
    h.settle().await;
    drop(guard);
    h.settle().await;
    let state = h.fx.run(run.id).await.state;
    let stopped = !h.fx.link.calls().is_empty();
    assert!(
        !(state == RunState::Running && stopped),
        "the worker of a running run was stopped"
    );
    assert_eq!(state, RunState::Failed);
    assert_eq!(h.owed().await, ["l-1"]);
}

// ---- a host that comes back after its run moved ----

/// A hub with the hosts `vm` and `vm2`, and their hellos.
struct Two {
    fx: Moves,
    coord: Arc<Coordinator>,
}

impl Two {
    async fn new() -> Two {
        Two::on(Moves::new().await).await
    }

    async fn on(fx: Moves) -> Two {
        let host = |name: &str| -> HostCfg {
            toml::from_str(&format!(
                "name='{name}'\nrex='{name}'\nrole='worker'\nkey_ref='op://vault/item/key'\n\
                 tailnet='{name}.example.ts.net'\naccept=['*']"
            ))
            .unwrap()
        };
        let coord = Coordinator::load(Deps {
            store: fx.store.clone(),
            hub: fx.ctx.hub.clone(),
            notifier: fx.ctx.notifier.clone(),
            clock: fx.ctx.clock.clone(),
            hosts: vec![host("vm"), host("vm2")],
            secrets: Arc::new(Keys),
            net: Arc::new(Net),
            probe: Arc::new(Probe),
            apply: Some((fx.ctx.clone(), Arc::new(NoHook))),
            strand_after: Duration::from_secs(STRAND),
        })
        .await
        .unwrap();
        Two { fx, coord }
    }

    async fn hello(&self, host: &str, launches: Vec<HeldLaunch>) -> Vec<String> {
        let p = HelloParams {
            host: host.into(),
            version: "0.6.0".into(),
            link: (1, 0),
            launches,
        };
        let reply = self
            .coord
            .open(host)
            .on(host, "host.hello", serde_json::to_value(p).unwrap())
            .await
            .unwrap();
        serde_json::from_value::<HelloReply>(reply).unwrap().stop
    }

    async fn signal(&self, host: &str, at: &LaunchRef, body: SignalBody) -> Vec<String> {
        let s = Signal {
            uuid: uuid::Uuid::new_v4().to_string(),
            at: at.clone(),
            ts_ms: 1,
            body,
        };
        let batch = vec![SignalEnvelope::try_from(s).unwrap()];
        apply_batch(
            &self.fx.ctx,
            Some(&NoHook),
            Some(&*self.fx.ctx),
            host,
            batch,
        )
        .await
        .unwrap()
        .stop
    }

    async fn calls(&self, n: usize) -> Vec<(String, HostCall)> {
        for _ in 0..support::polls(10) {
            if self.fx.link.calls().len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let calls = self.fx.link.calls();
        assert_eq!(calls.len(), n, "{calls:?}");
        calls
    }
}

fn stopped() -> Result<HostReply> {
    Ok(HostReply::Stopped { tokens: None })
}

/// The run was on `vm`, then on `vm2`, and is back: its old copy on `vm` misses the work of
/// `vm2`, so a launch sent again is a spawn as it was the first time.
#[tokio::test]
async fn resend_after_a_return_is_the_same_call() {
    let h = Two::new().await;
    let run = h.fx.on_vm().await;
    h.fx.push("feature-x", "one.txt");
    for host in ["vm2", "vm"] {
        h.fx.link.answer("stop", stopped());
        let reply = match host {
            "vm" => Err(Error::HostUnclear("spawn: timed out".into())),
            _ => move_fx::opened("/srv/side-app"),
        };
        h.fx.link.answer("spawn", reply);
        h.fx.relaunch_to(&run, host).await.unwrap();
        if host == "vm2" {
            h.fx.state(run.id, RunState::Running).await;
        }
    }
    let first = h.calls(5).await.pop().unwrap();
    assert!(matches!(first.1, HostCall::Spawn(_)), "{first:?}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_a, _b) = (h.fx.link.hold("spawn"), h.fx.link.hold("relaunch"));
    h.hello("vm", vec![]).await;
    let again = h.calls(6).await.pop().unwrap();
    assert!(matches!(again.1, HostCall::Spawn(_)), "{again:?}");
}

/// `vm` replaced its worker by itself while it was away, and the run moved to `vm2` meanwhile.
#[tokio::test]
async fn host_relaunch_after_move_is_stopped() {
    let h = Two::new().await;
    let run = h.fx.on_vm().await;
    h.fx.push("feature-x", "one.txt");
    let first = move_fx::at_of(&run, &h.fx.launches(run.id).await[0]);
    h.fx.link.away("vm", "host vm down");
    h.fx.link.answer("spawn", move_fx::opened("/srv/side-app"));
    h.fx.relaunch_to(&run, "vm2").await.unwrap();
    h.fx.state(run.id, RunState::Running).await;
    let (moved, launches) = (h.fx.run(run.id).await, h.fx.launches(run.id).await);
    assert_eq!(launches.len(), 2);

    h.fx.link.back("vm");
    // what the host says to the stop it owes for the launch it replaced
    h.fx.link.answer("stop", stopped());
    let own = at(run.id, "0b7e6c1a-2f3d-4c5b-8a69-0123456789ab", 2);
    let stop = h.hello("vm", vec![open(own.clone(), "b2")]).await;
    assert_eq!(stop, std::slice::from_ref(&own.launch_id));

    let told = h.fx.needs_owner().await;
    let news = [
        SignalBody::Launched {
            replaces: first.launch_id.clone(),
            spawned: spawned("b2"),
        },
        SignalBody::Program {
            status: "working".into(),
        },
        SignalBody::Exited { tokens: None },
        SignalBody::NeedsOwner {
            reason: "relaunch_cap".into(),
            text: "it keeps dying".into(),
        },
    ];
    for body in news {
        h.signal("vm", &own, body).await;
    }
    // it has nothing left, and is asked for nothing more
    assert!(h.hello("vm", vec![]).await.is_empty());
    assert!(
        h.hello("vm2", vec![open(move_fx::at_of(&run, &launches[1]), "b7")])
            .await
            .is_empty()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.fx.run(run.id).await, moved);
    assert_eq!(h.fx.launches(run.id).await, launches);
    assert_eq!(h.fx.needs_owner().await, told);
    assert!(ops::owed_stops(&h.fx.ctx, "vm").await.unwrap().is_empty());
    let stops = h.fx.link.calls();
    let stops: Vec<_> = stops
        .iter()
        .filter(|(_, c)| matches!(c, HostCall::Stop { .. }))
        .collect();
    assert_eq!(stops.len(), 1, "{stops:?}");
}

// ---- both halves together, at random ----

/// The model does what `placed_ops::a_worker_kept_after_a_refused_launch_is_started_again` shows
/// of the real host. Its answers are drawn: only the seeds that refuse launch 2 count.
#[tokio::test]
async fn the_model_starts_a_kept_worker_again_after_a_refused_launch() {
    let mut seen = 0;
    for seed in 1..=2000 {
        let m = ModelHost::new("vm", (seed * 0x9E37_79B9) | 1);
        let (one, two) = (link_fx::spec(1, 1), link_fx::spec(1, 2));
        let (from, refused) = (one.at.clone(), two.at.clone());
        let again = HostCall::Relaunch {
            from,
            spec: Box::new(two),
        };
        for call in [HostCall::Spawn(Box::new(one)), again] {
            // an answer that is held never comes here
            let _ = tokio::time::timeout(Duration::from_millis(1), m.handle(call)).await;
        }
        let held = m.holds();
        let [a, b] = &held[..] else { continue };
        if !a.alive || b.spawned.is_some() {
            continue;
        }
        seen += 1;
        m.stop(&[refused.launch_id]);
        assert!(m.exit(false));
        assert!(m.pass(), "seed {seed}: {}", m.dump());
        assert_eq!(m.alive(), 1);
    }
    assert!(seen > 0);
}

const STEPS: usize = 500;
const SEEDS: u64 = 20;

/// `f` to its end. The hosts hold some answers back until the next step, which `f` may wait for.
async fn pushed<T>(hosts: &[Arc<ModelHost>; 2], f: impl Future<Output = T>) -> T {
    let mut f = std::pin::pin!(f);
    loop {
        if let Ok(done) = tokio::time::timeout(Duration::from_millis(20), &mut f).await {
            return done;
        }
        for m in hosts {
            m.release();
        }
    }
}

/// One run on a hub with two model hosts.
struct World {
    h: Two,
    hosts: [Arc<ModelHost>; 2],
    run: RunRow,
    rng: model_fx::Rng,
    events: Vec<String>,
    /// Operator commands that wait for an answer of a host.
    open: tokio::task::JoinSet<Option<String>>,
    /// The text of each `say` that was taken.
    said: Vec<String>,
    says: usize,
    moves: usize,
    checked: usize,
}

impl World {
    async fn new(seed: u64) -> World {
        let h = Two::on(Moves::new().await).await;
        let store = &h.fx.store;
        // a run id of its own: the locks of a run are one set per process
        for n in 1..seed {
            let other = store
                .insert_run(NewRun {
                    requires: Vec::new(),
                    project: "side-app".into(),
                    ticket: format!("OLD-{n}"),
                    kind: RunKind::Work,
                    parent_run: None,
                    exec: ExecLevel::Local,
                    exec_host: None,
                    runtime: None,
                    persona: None,
                    model: None,
                    effort: None,
                    cwd: None,
                    run_dir: PathBuf::from("/nonexistent"),
                    rex_session: None,
                    priority: 0,
                    review_sha: None,
                    rounds: None,
                    oc_session: None,
                })
                .await
                .unwrap();
            store
                .transition(other.id, RunState::Closed, Cause::Cancel, None)
                .await
                .unwrap();
        }
        let mix = |n: u64| (seed * 4 + n).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let hosts = [ModelHost::new("vm", mix(1)), ModelHost::new("vm2", mix(2))];
        for m in &hosts {
            let to = m.clone();
            let handler = move |call| {
                let to = to.clone();
                Box::pin(async move { to.handle(call).await }) as std::pin::Pin<Box<_>>
            };
            h.fx.link.drive(m.name, Arc::new(handler));
        }
        h.fx.push("feature-x", "one.txt");
        let run = h.fx.queued().await;
        assert!(store.place_run(run.id, Some("vm")).await.unwrap());
        ops_start(&h.fx, run.id).await;
        World {
            h,
            hosts,
            run,
            rng: model_fx::Rng(mix(3)),
            events: Vec::new(),
            open: Default::default(),
            said: Vec::new(),
            says: 0,
            moves: 0,
            checked: 0,
        }
    }

    fn reference(&self) -> RunRef {
        move_fx::run_ref(&self.run)
    }

    fn note(&mut self, what: impl Into<String>) {
        self.events.push(what.into());
    }

    /// The link of host `i` comes up: hello, then the signals that wait there.
    async fn hello(&mut self, i: usize) {
        let m = self.hosts[i].clone();
        self.h.fx.link.back(m.name);
        let held = m.holds();
        let hello = Box::pin(self.h.hello(m.name, held.clone()));
        let stop = pushed(&self.hosts, hello).await;
        m.stop(&stop);
        self.note(format!(
            "hello {} held {:?} stop {}",
            m.name,
            held.iter()
                .map(|l| (l.at.launch_n, l.alive, l.spawned.is_some()))
                .collect::<Vec<_>>(),
            stop.len()
        ));
        self.signals(i).await;
    }

    async fn signals(&mut self, i: usize) {
        let m = self.hosts[i].clone();
        let out = m.outbox();
        if out.is_empty() || self.h.fx.link.ready(m.name).await.is_err() {
            return;
        }
        let what: Vec<_> = out
            .iter()
            .map(|s| match &s.body {
                SignalBody::Launched { .. } => format!("launched {}", s.at.launch_n),
                SignalBody::NeedsOwner { reason, .. } => format!("{reason} {}", s.at.launch_n),
                other => format!("{other:?}"),
            })
            .collect();
        let batch = out
            .into_iter()
            .map(|s| SignalEnvelope::try_from(s).unwrap())
            .collect();
        let ctx = &self.h.fx.ctx;
        let taken = Box::pin(apply_batch(ctx, Some(&NoHook), Some(&**ctx), m.name, batch));
        let reply = pushed(&self.hosts, taken).await.unwrap();
        m.acked(&reply.acked);
        m.stop(&reply.stop);
        self.note(format!("signals {} {what:?}", m.name));
    }

    fn relaunch(&mut self, to: Option<&'static str>) {
        let (ctx, r) = (self.h.fx.ctx.clone(), self.reference());
        self.open.spawn(async move {
            let o = Default::default();
            let done = match to {
                Some(host) => ops::relaunch_to(&ctx, &r, host, true, false, &o, true)
                    .await
                    .map(drop),
                None => ops::relaunch(&ctx, &r, true, false, &o).await.map(drop),
            };
            // refused by a rule or by a host: the operator reads why
            drop(done);
            None
        });
        self.note(format!("relaunch {}", to.unwrap_or("where it is")));
    }

    fn say(&mut self) {
        self.says += 1;
        let text = format!("say-{};", self.says);
        self.note(format!("say {}", self.says));
        let (ctx, r) = (self.h.fx.ctx.clone(), self.reference());
        self.open.spawn(async move {
            let taken = ops::say(&ctx, &r, &text).await.is_ok();
            taken.then_some(text)
        });
    }

    async fn step(&mut self) {
        let i = self.rng.below(2) as usize;
        let m = self.hosts[i].clone();
        match self.rng.below(24) {
            0..=3 => self.hello(i).await,
            4 | 5 => {
                self.h.fx.link.away(m.name, "link closed");
                m.cut();
                self.note(format!("drop {}", m.name));
            }
            6..=8 => self.relaunch(None),
            9 | 10 => {
                self.moves += 1;
                self.relaunch(Some(m.name));
            }
            11 if self.rng.below(3) == 0 => {
                self.moves += 1;
                self.relaunch(Some("mac"));
            }
            11..=13 => {
                let opens = self.rng.below(3) > 0;
                let did = m.relaunch_itself(opens);
                self.note(format!("{} relaunches, tab {opens}: {did}", m.name));
            }
            14..=16 => self.say(),
            17 | 18 => {
                let told = self.rng.below(3) == 0;
                let did = m.exit(told);
                self.note(format!("exit on {}, given up {told}: {did}", m.name));
            }
            19 | 20 => {
                let n = m.release();
                self.note(format!("{} answers {n}", m.name));
            }
            21 | 22 => self.signals(i).await,
            _ => {
                self.send_owed().await;
                self.note("owed stops");
            }
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
        // commands wait behind each other on the run's lock: no more than a few, also on a
        // machine that is slow
        while self.open.len() > 3 {
            for m in &self.hosts {
                m.release();
            }
            let wait = Duration::from_millis(5);
            if let Ok(Some(done)) = tokio::time::timeout(wait, self.open.join_next()).await {
                self.said.extend(done.unwrap());
            }
        }
        while let Some(done) = self.open.try_join_next() {
            self.said.extend(done.unwrap());
        }
    }

    /// At most one launch is open, but for one the hub waits for: the worker before it runs
    /// until the new one has opened.
    async fn one_current(&mut self) -> std::result::Result<(), String> {
        let lock = self.h.fx.ctx.run_locks.lock_for(self.run.id);
        // a command that waits for its host holds it
        let Ok(_held) = lock.try_lock() else {
            return Ok(());
        };
        self.checked += 1;
        let all = self.h.fx.launches(self.run.id).await;
        let live: Vec<_> = all.iter().filter(|l| l.ended_at.is_none()).collect();
        let waiting = |l: &LaunchRow| l.host.is_some() && l.block_id.is_none();
        let waits: Vec<_> = live.iter().filter(|l| waiting(l)).collect();
        let open = live.len() - waits.len();
        let newest = all.last().map(|l| &l.id);
        if open > 1 || waits.len() > 1 || waits.iter().any(|l| Some(&l.id) != newest) {
            let live: Vec<_> = live.iter().map(|l| (l.n, &l.host, &l.block_id)).collect();
            return Err(format!("more than one current launch: {live:?}"));
        }
        self.texts().await
    }

    fn here(&self) -> usize {
        std::fs::read_dir(self.h.fx.t().join("rex/alive")).map_or(0, |d| d.count())
    }

    /// Both hosts are back, every answer came, and nothing is under way.
    async fn settle(&mut self) -> std::result::Result<(), String> {
        for m in &self.hosts {
            m.calm();
        }
        let mut quiet = 0;
        for _ in 0..200 {
            for i in 0..2 {
                self.hosts[i].release();
                if self.hosts[i].pass() {
                    self.note(format!("{} goes on", self.hosts[i].name));
                }
                self.hello(i).await;
            }
            self.send_owed().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            while let Some(done) = self.open.try_join_next() {
                self.said.extend(done.unwrap());
            }
            let waits = self
                .h
                .fx
                .launches(self.run.id)
                .await
                .iter()
                .any(|l| l.ended_at.is_none() && l.block_id.is_none());
            let busy = waits
                || !self.open.is_empty()
                || !self.owed().await.is_empty()
                || self.hosts.iter().any(|m| !m.outbox().is_empty());
            quiet = if busy { 0 } else { quiet + 1 };
            if quiet == 3 {
                return Ok(());
            }
        }
        Err(format!(
            "it never settles: {} commands wait, owed {:?}",
            self.open.len(),
            self.owed().await
        ))
    }

    async fn send_owed(&self) {
        let sent = Box::pin(ops::send_owed_stops(&self.h.fx.ctx, Duration::ZERO));
        pushed(&self.hosts, sent).await.unwrap();
    }

    async fn owed(&self) -> Vec<String> {
        let mut all = Vec::new();
        for m in &self.hosts {
            for o in ops::owed_stops(&self.h.fx.ctx, m.name).await.unwrap() {
                all.push(format!("{} on {}", o.launch, m.name));
            }
        }
        all
    }

    async fn at_the_end(&self) -> std::result::Result<(), String> {
        let live = self.here() + self.hosts.iter().map(|m| m.alive()).sum::<usize>();
        if live > 1 {
            return Err(format!("{live} live workers, {} on the hub", self.here()));
        }
        if live == 0 && self.h.fx.run(self.run.id).await.state == RunState::Running {
            return Err("running without a live worker".into());
        }
        self.texts().await
    }

    /// Each message is with a worker, or in a file of the hub or of a host.
    async fn texts(&self) -> std::result::Result<(), String> {
        let run = self.h.fx.run(self.run.id).await;
        let mut text = self.h.fx.rex_calls();
        for name in ["", "now.", "carried.", "delivered."] {
            text += &self.h.fx.file(&run, &format!("inbox.{name}md"));
        }
        for m in &self.hosts {
            text += &m.text();
        }
        let lost: Vec<_> = self.said.iter().filter(|s| !text.contains(*s)).collect();
        if !lost.is_empty() {
            return Err(format!("text lost: {lost:?}"));
        }
        Ok(())
    }

    async fn play(&mut self) -> std::result::Result<(), String> {
        for _ in 0..STEPS {
            self.step().await;
            self.one_current().await?;
        }
        self.settle().await?;
        self.one_current().await?;
        self.at_the_end().await
    }
}

/// The first launch of the run, whatever its host makes of it.
async fn ops_start(fx: &Moves, run: RunId) {
    fleet_orchestrator::spawn::start(&fx.ctx, run)
        .await
        .unwrap();
}

async fn random_world(seed: u64) -> std::result::Result<[usize; 9], String> {
    let mut w = World::new(seed).await;
    // only for one that hangs: a busy machine makes a seed many times slower
    let played = tokio::time::timeout(Duration::from_secs(180), w.play()).await;
    if let Err(e) = played.unwrap_or_else(|_| Err("it hangs".into())) {
        let run = w.h.fx.run(w.run.id).await;
        let tail = w.events.len().saturating_sub(20);
        return Err(format!(
            "seed {seed}, step {}: {e}\nhub: {:?} on {:?}\n{}\n{}\n  {}",
            w.events.len(),
            run.state,
            run.host,
            w.hosts[0].dump(),
            w.hosts[1].dump(),
            w.events[tail..].join("\n  ")
        ));
    }
    let sum = |f: fn(&Seen) -> usize| w.hosts.iter().map(|m| f(&m.seen())).sum::<usize>();
    let own: Vec<_> = w.hosts.iter().flat_map(|m| m.own()).collect();
    let all = w.h.fx.launches(w.run.id).await;
    Ok([
        w.checked,
        w.moves,
        w.said.len(),
        all.iter().filter(|l| own.contains(&l.id)).count(),
        sum(|s| s.opened),
        sum(|s| s.own),
        sum(|s| s.own_unopened),
        sum(|s| s.refused),
        sum(|s| s.stopped_on_hello),
    ])
}

/// Hellos, drops, relaunches here and there, relaunches of a host by itself, refused launches,
/// messages and dead workers in any order: one run never has two workers for good, no stop stays
/// owed and no message is lost. A seed has a thread of its own, so that it plays nearly the same
/// each time.
#[test]
fn at_most_one_current_launch() {
    let one = std::env::var("SEED").ok().map(|s| s.parse().unwrap());
    let seeds: Vec<u64> = one.map_or((1..=SEEDS).collect(), |s| vec![s]);
    let plays: Vec<_> = seeds
        .into_iter()
        .map(|seed| {
            let play = move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(random_world(seed))
            };
            let name = format!("seed {seed}");
            std::thread::Builder::new().name(name).spawn(play).unwrap()
        })
        .collect();
    let (mut bad, mut seen) = (Vec::new(), [0; 9]);
    for (n, play) in plays.into_iter().enumerate() {
        match play.join() {
            Ok(Ok(s)) => seen.iter_mut().zip(s).for_each(|(all, n)| *all += n),
            Ok(Err(e)) => bad.push(e),
            Err(_) => bad.push(format!("play {n} panicked, see above")),
        }
    }
    eprintln!(
        "checked, moves, said, adopted, opened, own, own unopened, refused, stopped: {seen:?}"
    );
    assert!(bad.is_empty(), "{} seeds:\n{}", bad.len(), bad.join("\n\n"));
    assert!(seen.iter().all(|n| *n > 0), "{seen:?}");
}
