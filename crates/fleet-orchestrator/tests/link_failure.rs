//! The resync decision table and the alert for a host that stays down.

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
use fleet_orchestrator::link::conn::Inbound;
use fleet_orchestrator::link::coordinator::{Coordinator, Deps, Prober};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::link::wire::{HeldLaunch, LaunchRef};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, NewRun, PlacedRow, RunId, Store};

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
    let unanswered = !current.opened && !current.ended;
    let refused = r
        .launches
        .iter()
        .filter(|l| l.n > at.launch_n)
        .all(|l| l.ended && !l.opened);
    at.launch_n < current.n && (unanswered || refused)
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
