//! The hub side of the link over loopback, with fake keys, tailnet, probe and clock.

mod support;

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{ExecLevel, HostCfg, Requires, embedded_default};
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::auth::{LinkKey, Role};
use fleet_orchestrator::link::conn::{Caps, Inbound, Peer, accept, dial, run_conn};
use fleet_orchestrator::link::coordinator::{Coordinator, Deps, Prober};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::link::wire::{
    HostCall, LaunchRef, ReportParams, Signal, SignalBody, SignalEnvelope,
};
use fleet_orchestrator::notify::Notifier;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::placement::{Ask, HostState, LocalRoom, Place, place};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SetParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::spool::SetHook;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, HostRow, NewLaunch, NewRun, RunGate, RunRow, Store};
use fleet_orchestrator::{Error, Result};

const KEY: &str = "0123456789abcdef0123456789abcdef";
const BAD: &str = "badbadbadbadbadbadbadbadbadbadbad";
const NODE: &str = "vm.example.ts.net";
const REF: &str = "op://vault/item/key";
const T0: i64 = 1_800_000_000;

fn seam() {
    // SAFETY: nextest runs each test in its own process, before any other thread reads env.
    unsafe { std::env::set_var("FLEET_TEST_LINK_LOOPBACK", "1") };
}

#[derive(Default)]
struct Net {
    wrong_peer: AtomicBool,
}

#[async_trait]
impl Tailnet for Net {
    async fn ips(&self) -> Result<Vec<IpAddr>> {
        Ok(vec!["100.101.102.103".parse().unwrap()])
    }
    async fn whois(&self, _peer: SocketAddr) -> Result<String> {
        Ok(match self.wrong_peer.load(Ordering::SeqCst) {
            true => "other.example.ts.net.".into(),
            false => format!("{NODE}."),
        })
    }
}

struct Keys(AtomicBool);

impl SecretSource for Keys {
    fn read(&self, reference: &str) -> std::result::Result<String, SecretError> {
        assert_eq!(reference, REF);
        match self.0.load(Ordering::SeqCst) {
            true => Err(SecretError::Locked),
            false => Ok(KEY.into()),
        }
    }
}

/// Answers from a queue, then `false`.
#[derive(Default)]
struct Probe {
    answers: Mutex<VecDeque<bool>>,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl Prober for Probe {
    async fn probe(&self, host: &HostCfg) -> bool {
        self.asked.lock().unwrap().push(host.name.clone());
        self.answers.lock().unwrap().pop_front().unwrap_or(false)
    }
}

#[derive(Default)]
struct Notes(Mutex<Vec<String>>);

impl Notifier for Notes {
    fn notify(&self, title: &str, body: &str) -> Result<()> {
        self.0.lock().unwrap().push(format!("{title} | {body}"));
        Ok(())
    }
}

struct NoCalls;

#[async_trait]
impl Inbound for NoCalls {
    async fn on(&self, _host: &str, method: &str, _params: Value) -> Result<Value> {
        match method {
            "host.peek" => Ok(json!({"kind": "screen", "data": {"text": "hi"}})),
            _ => Err(Error::Other("unexpected".into())),
        }
    }
}

fn host_cfg(name: &str) -> HostCfg {
    toml::from_str(&format!(
        "name='{name}'\nrex='{name}'\nrole='worker'\nkey_ref='{REF}'\ntailnet='{NODE}'\naccept=['*']"
    ))
    .unwrap()
}

struct Rig {
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    net: Arc<Net>,
    keys: Arc<Keys>,
    probe: Arc<Probe>,
    notes: Arc<Notes>,
    coord: Arc<Coordinator>,
    addr: String,
    _dir: tempfile::TempDir,
}

async fn coordinator(rig_parts: &(Arc<TursoStore>, Arc<FakeClock>), rig: &Rig) -> Arc<Coordinator> {
    let (store, clock) = rig_parts;
    Coordinator::load(deps(
        store, clock, &rig.net, &rig.keys, &rig.probe, &rig.notes,
    ))
    .await
    .unwrap()
}

fn deps(
    store: &Arc<TursoStore>,
    clock: &Arc<FakeClock>,
    net: &Arc<Net>,
    keys: &Arc<Keys>,
    probe: &Arc<Probe>,
    notes: &Arc<Notes>,
) -> Deps {
    Deps {
        store: store.clone(),
        hub: Hub::new(store.clone(), clock.clone()),
        notifier: notes.clone(),
        clock: clock.clone(),
        hosts: vec![host_cfg("vm"), host_cfg("vm2")],
        secrets: keys.clone(),
        net: net.clone(),
        probe: probe.clone(),
        apply: None,
        strand_after: Duration::from_secs(1800),
    }
}

async fn rig() -> Rig {
    rig_with(None).await
}

async fn rig_with(notifier: Option<Arc<dyn Notifier>>) -> Rig {
    rig_full(notifier, false).await
}

/// A hub that applies signals and reports when `apply`.
async fn rig_full(notifier: Option<Arc<dyn Notifier>>, apply: bool) -> Rig {
    seam();
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::from_second(T0).unwrap()));
    let store = Arc::new(
        TursoStore::open(&dir.path().join("fleet.db"), clock.clone())
            .await
            .unwrap(),
    );
    let net = Arc::new(Net::default());
    let keys = Arc::new(Keys(AtomicBool::new(false)));
    let probe = Arc::new(Probe::default());
    let notes = Arc::new(Notes::default());
    let mut d = deps(&store, &clock, &net, &keys, &probe, &notes);
    if let Some(n) = notifier {
        d.notifier = n;
    }
    if apply {
        d.apply = Some((
            spawn_ctx(dir.path(), &store, &clock),
            Arc::new(NoHook) as Arc<dyn SetHook>,
        ));
    }
    let coord = Coordinator::load(d).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(coord.clone().serve(listener));
    Rig {
        store,
        clock,
        net,
        keys,
        probe,
        notes,
        coord,
        addr,
        _dir: dir,
    }
}

impl Rig {
    async fn connect_with(&self, key: &str) -> Result<Peer> {
        self.connect_as(key, Arc::new(NoCalls)).await
    }

    async fn connect_as(&self, key: &str, inbound: Arc<dyn Inbound>) -> Result<Peer> {
        let key = LinkKey::from_secret(key).unwrap();
        let framed = dial(&self.addr, "vm", &key, &*self.net).await?;
        Ok(run_conn(
            framed,
            "vm".into(),
            Role::Worker,
            inbound,
            Caps::default(),
        ))
    }

    async fn connect(&self) -> Peer {
        self.connect_with(KEY).await.unwrap()
    }

    async fn rows(&self) -> Vec<HostRow> {
        self.store.list_hosts().await.unwrap()
    }

    async fn row(&self, name: &str) -> HostRow {
        let rows = self.rows().await;
        rows.into_iter().find(|r| r.name == name).unwrap()
    }

    fn state(&self) -> HostState {
        self.coord.hosts()[0].state
    }

    fn advance(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
    }

    /// One tick, with its probes finished.
    async fn tick(&self) {
        for probe in self.coord.tick().await {
            probe.await.unwrap();
        }
    }
}

async fn ask(peer: &Peer, method: &str, params: Value) -> Result<Value> {
    peer.request(method, params, Duration::from_secs(5)).await
}

fn hello(link: (u32, u32)) -> Value {
    json!({"host": "vm", "version": "0.6.0", "link": link, "launches": []})
}

fn beat(op: &str) -> Value {
    json!({
        "sample": {"free_gb": 32.0, "load1": 1.0, "ncpu": 8, "disk_free_gb": 50.0,
            "swap_used_gb": 0.0, "pressure": "Normal", "thermal": "Nominal",
            "on_ac": null, "battery_pct": null, "network_up": null},
        "live": [], "lock_used": 0, "lock_total": 2, "op": op,
        "accounts": [{"name": "main", "runtime": "claude"}],
        "runtimes": ["claude"], "version": "0.6.0", "link": [1, 0],
    })
}

fn beat_json() -> Value {
    let sample = fleet_orchestrator::probe::SystemSample {
        free_gb: 32.0,
        load1: 1.0,
        ncpu: 8,
        disk_free_gb: 50.0,
        swap_used_gb: 0.0,
        pressure: fleet_orchestrator::config::MemoryPressure::Normal,
        thermal: fleet_orchestrator::config::Thermal::Nominal,
        on_ac: None,
        battery_pct: None,
        network_up: None,
    };
    let mut b = beat("unlocked");
    b["sample"] = serde_json::to_value(sample).unwrap();
    b
}

#[tokio::test]
async fn beat_updates_row_and_view() {
    let r = rig().await;
    let peer = r.connect().await;
    assert_eq!(r.state(), HostState::Never);
    assert_eq!(
        ask(&peer, "host.beat", beat_json()).await.unwrap(),
        json!({})
    );
    let row = r.row("vm").await;
    assert_eq!(row.state, "up");
    assert_eq!(row.last_beat, Some(T0));
    assert_eq!(row.version.as_deref(), Some("0.6.0"));
    assert_eq!((row.link_major, row.link_minor), (Some(1), Some(0)));
    assert_eq!(row.op_state.as_deref(), Some("unlocked"));
    let w = &r.coord.hosts()[0];
    assert_eq!(w.state, HostState::Up);
    assert_eq!(w.beat.as_ref().unwrap().runtimes, ["claude"]);
    let events = r
        .store
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    let states: Vec<_> = events.iter().filter(|e| e.kind == "host_state").collect();
    assert_eq!(states.len(), 1, "{states:?}");

    let mut locked = beat_json();
    locked["op"] = json!("locked");
    ask(&peer, "host.beat", locked).await.unwrap();
    assert_eq!(r.state(), HostState::Locked);
}

#[tokio::test]
async fn beat_from_other_name_is_ignored() {
    let r = rig().await;
    let peer = r.connect().await;
    let mut b = beat_json();
    b["host"] = json!("vm2");
    ask(&peer, "host.beat", b).await.unwrap();
    let rows = r.rows().await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].name, "vm");
    assert_eq!(r.coord.hosts()[1].state, HostState::Never);
}

#[tokio::test]
async fn signals_and_reports_are_not_acked_yet() {
    let r = rig().await;
    let peer = r.connect().await;
    for method in ["host.signal", "host.report"] {
        let e = ask(&peer, method, json!({})).await.unwrap_err();
        assert!(
            matches!(&e, Error::HostRefused(t) if t.contains("retry")),
            "{e:?}"
        );
    }
}

#[tokio::test]
async fn down_needs_failed_fleetd_probe() {
    let r = rig().await;
    let peer = r.connect().await;
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    r.advance(104);
    r.tick().await;
    assert!(r.probe.asked.lock().unwrap().is_empty());
    assert_eq!(r.state(), HostState::Stale);
    // beats stopped, so the connection is closed
    assert!(*peer.closed().borrow() || peer.closed().changed().await.is_ok());
    r.advance(1);
    r.tick().await;
    assert_eq!(*r.probe.asked.lock().unwrap(), ["vm"]);
    r.advance(15);
    r.tick().await;
    assert_eq!(r.state(), HostState::Down);
    assert_eq!(r.row("vm").await.down_since, Some(T0 + 120));
    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("host vm down"), "{e}");
    // the next beat ends the down period
    let peer = r.connect().await;
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    assert_eq!(r.state(), HostState::Up);
    assert_eq!(r.row("vm").await.down_since, None);
}

#[tokio::test]
async fn probe_ok_without_link_stays_stale() {
    let r = rig().await;
    r.probe.answers.lock().unwrap().extend([true, true]);
    let peer = r.connect().await;
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    r.advance(105);
    r.tick().await;
    r.advance(15);
    r.tick().await;
    assert_eq!(r.state(), HostState::Stale);
    assert_eq!(
        r.row("vm").await.detail.as_deref(),
        Some("fleetd answers, link is down")
    );
    // repeats every 30 s: the second try at 135 s
    assert_eq!(r.probe.asked.lock().unwrap().len(), 1);
    r.advance(15);
    r.tick().await;
    assert_eq!(r.probe.asked.lock().unwrap().len(), 2);
    assert_eq!(r.state(), HostState::Stale);
}

#[tokio::test]
async fn skewed_hello_blocks_placement() {
    let r = rig().await;
    let peer = r.connect().await;
    // a skewed peer may send params this hub cannot decode
    let params = json!({"link": [0, 9], "launches": "not a list"});
    let reply = ask(&peer, "host.hello", params.clone()).await.unwrap();
    assert_eq!(reply, json!({"skewed": true, "stop": []}));
    ask(&peer, "host.hello", params).await.unwrap();
    assert_eq!(r.state(), HostState::Skewed);
    let notes = r.notes.0.lock().unwrap().clone();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("vm"), "{notes:?}");
    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("skewed"), "{e}");

    let requires = toml::from_str("hosts=['vm']").unwrap();
    let ask_vm = Ask {
        project: "side-app",
        layers: vec![&requires],
        runtime: "claude",
        account: None,
        needs_op: false,
        light: false,
        prefer: None,
    };
    let local = LocalRoom {
        name: Some("mac"),
        free: 1,
    };
    let placed = place(
        &ask_vm,
        &r.coord.hosts(),
        &local,
        &embedded_default().unwrap().capacity,
    );
    assert_eq!(placed, Place::Wait("waiting: vm skewed".into()));

    let reply = ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    assert_eq!(reply, json!({"skewed": false, "stop": []}));
    assert_eq!(r.state(), HostState::Up);
}

#[tokio::test]
async fn newer_minor_is_up() {
    let r = rig().await;
    let peer = r.connect().await;
    let reply = ask(&peer, "host.hello", hello((1, 7))).await.unwrap();
    assert_eq!(reply["skewed"], false);
    assert_eq!(r.state(), HostState::Up);
}

#[tokio::test]
async fn calls_reach_the_host() {
    let r = rig().await;
    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("host vm not connected"), "{e}");
    let peer = r.connect().await;
    ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    let at = fleet_orchestrator::link::wire::LaunchRef {
        run: 1,
        launch_id: "l1".into(),
        launch_n: 1,
    };
    let reply = r
        .coord
        .call("vm", HostCall::Peek { at, lines: 5 })
        .await
        .unwrap();
    assert_eq!(
        reply,
        fleet_orchestrator::link::wire::HostReply::Screen { text: "hi".into() }
    );
}

/// Answers `host.peek` by its line count: 1 with an error, 3 with no reply of the protocol, 4 as
/// a stopping host, else never. `host.stop` is answered with the reply of another call.
#[derive(Default)]
struct Script(Mutex<Vec<String>>);

#[async_trait]
impl Inbound for Script {
    async fn on(&self, _host: &str, method: &str, params: Value) -> Result<Value> {
        self.0.lock().unwrap().push(method.into());
        if method == "host.stop" {
            return Ok(json!({"kind": "screen", "data": {"text": "hi"}}));
        }
        match params["lines"].as_u64() {
            Some(1) => Err(Error::Other("SIDE-1 is closed".into())),
            Some(3) => Ok(json!({"kind": "nonsense"})),
            Some(4) => Err(Error::HostAway("host.peek: the host is stopping".into())),
            _ => std::future::pending().await,
        }
    }
}

fn peek(lines: u32) -> HostCall {
    let at = fleet_orchestrator::link::wire::LaunchRef {
        run: 1,
        launch_id: "l1".into(),
        launch_n: 1,
    };
    HostCall::Peek { at, lines }
}

#[tokio::test]
async fn host_errors_say_what_is_known() {
    let r = rig().await;
    let on_host = Arc::new(Script::default());
    let peer = r.connect_as(KEY, on_host.clone()).await.unwrap();
    ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    ask(&peer, "host.beat", beat_json()).await.unwrap();

    let e = r.coord.call("vm", peek(1)).await.unwrap_err();
    assert!(
        matches!(&e, Error::HostRefused(t) if t == "host vm: SIDE-1 is closed"),
        "{e:?}"
    );
    assert!(!e.is_transient());

    tokio::time::pause();
    let e = r.coord.call("vm", peek(2)).await.unwrap_err();
    tokio::time::resume();
    assert!(
        matches!(&e, Error::HostUnclear(t) if t == "host vm: host.peek: timed out"),
        "{e:?}"
    );
    assert!(!e.is_transient());

    r.advance(120);
    r.tick().await;
    r.tick().await;
    assert_eq!(r.state(), HostState::Down);
    let seen = on_host.0.lock().unwrap().len();
    let e = r.coord.call("vm", peek(2)).await.unwrap_err();
    assert!(
        matches!(&e, Error::HostAway(t) if t == "host vm down"),
        "{e:?}"
    );
    assert!(e.is_transient());
    assert_eq!(on_host.0.lock().unwrap().len(), seen);
}

#[tokio::test]
async fn only_the_reply_of_the_call_is_ok() {
    let r = rig().await;
    let peer = r
        .connect_as(KEY, Arc::new(Script::default()))
        .await
        .unwrap();
    ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    let at = fleet_orchestrator::link::wire::LaunchRef {
        run: 1,
        launch_id: "l1".into(),
        launch_n: 1,
    };
    let stop = HostCall::Stop {
        at,
        close: None,
        note: None,
    };
    for call in [stop, peek(3)] {
        let e = r.coord.call("vm", call).await.unwrap_err();
        assert!(
            matches!(&e, Error::HostUnclear(t) if t == "host vm sent a reply the hub cannot read"),
            "{e:?}"
        );
    }
    let e = r.coord.call("vm", peek(4)).await.unwrap_err();
    assert!(
        matches!(&e, Error::HostAway(t) if t == "host vm: not sent, host.peek: the host is stopping"),
        "{e:?}"
    );
}

#[tokio::test]
async fn ready_matches_call() {
    let r = rig().await;
    let both = async |want: &str| {
        let ready = r.coord.ready("vm").await.unwrap_err();
        let call = r.coord.call("vm", HostCall::Doctor).await.unwrap_err();
        for e in [ready, call] {
            assert!(matches!(&e, Error::HostAway(t) if t == want), "{e:?}");
        }
    };
    both("host vm not connected").await;

    let peer = r.connect().await;
    ask(&peer, "host.hello", hello((0, 9))).await.unwrap();
    both("host vm skewed").await;

    ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    r.coord.ready("vm").await.unwrap();

    r.advance(120);
    r.tick().await;
    r.tick().await;
    both("host vm down").await;
}

#[tokio::test]
async fn second_connection_replaces_first() {
    let r = rig().await;
    let first = r.connect().await;
    ask(&first, "host.beat", beat_json()).await.unwrap();
    let second = r.connect().await;
    ask(&second, "host.beat", beat_json()).await.unwrap();
    let mut closed = first.closed();
    tokio::time::timeout(Duration::from_secs(5), closed.wait_for(|c| *c))
        .await
        .expect("the first connection was not closed")
        .unwrap();
    assert!(!*second.closed().borrow());
    assert!(ask(&first, "host.beat", beat_json()).await.is_err());
}

#[tokio::test]
async fn late_beat_of_a_replaced_connection_changes_nothing() {
    let r = rig().await;
    let old = r.coord.open("vm");
    let new = r.coord.open("vm");
    let mut fresh = beat_json();
    fresh["version"] = json!("0.6.1");
    new.on("vm", "host.beat", fresh).await.unwrap();
    r.advance(1);
    let before = r.rows().await;
    assert!(old.on("vm", "host.beat", beat_json()).await.is_err());
    assert!(old.on("vm", "host.hello", hello((0, 9))).await.is_err());
    assert_eq!(r.rows().await, before);
}

#[tokio::test]
async fn failed_auth_changes_no_state() {
    let r = rig().await;
    r.store.set_host_drain("vm", true).await.unwrap();
    let before = format!("{:?}", r.rows().await);
    assert!(r.connect_with(BAD).await.is_err());
    r.net.wrong_peer.store(true, Ordering::SeqCst);
    assert!(r.connect_with(KEY).await.is_err());
    assert_eq!(format!("{:?}", r.rows().await), before);
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn op_locked_on_hub_refuses_link() {
    let logs = Logs::default();
    let writer = logs.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(sub);
    let r = rig().await;
    r.keys.0.store(true, Ordering::SeqCst);
    assert!(r.connect_with(KEY).await.is_err());
    let text = String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned();
    assert!(text.contains("link key cannot be read"), "{text}");
    assert!(text.contains("vm"), "{text}");
    assert!(!text.contains("op://"), "{text}");
    assert!(r.rows().await.is_empty());
}

#[tokio::test]
async fn drain_survives_restart() {
    let r = rig().await;
    r.store.set_host_drain("vm", true).await.unwrap();
    let peer = r.connect().await;
    ask(&peer, "host.beat", beat_json()).await.unwrap();
    assert!(r.row("vm").await.drain);
    let again = coordinator(&(r.store.clone(), r.clock.clone()), &r).await;
    let w = &again.hosts()[0];
    assert!(w.draining);
    // the last known state, until the first beat
    assert_eq!(w.state, HostState::Up);
    assert!(w.beat.is_some());
}

#[tokio::test]
async fn a_restarted_hub_keeps_down_until_it_hears_something() {
    let r = rig().await;
    r.coord
        .open("vm")
        .on("vm", "host.beat", beat_json())
        .await
        .unwrap();
    r.advance(120);
    r.tick().await;
    r.tick().await;
    assert_eq!(r.state(), HostState::Down);
    let events = async || {
        r.store
            .events_after(0, EventFilter::default(), 100)
            .await
            .unwrap()
            .len()
    };
    let before = events().await;
    let again = coordinator(&(r.store.clone(), r.clock.clone()), &r).await;
    for h in again.tick().await {
        h.await.unwrap();
    }
    assert_eq!(again.hosts()[0].state, HostState::Down);
    assert_eq!(events().await, before);
}

fn assert_nothing_to_place_on(w: &[fleet_orchestrator::placement::WorkerHost]) {
    assert_eq!(w[0].beat, None);
    let requires = toml::from_str("hosts=['vm']").unwrap();
    let ask = Ask {
        project: "side-app",
        runtime: "claude",
        account: None,
        needs_op: false,
        light: false,
        prefer: None,
        layers: vec![&requires],
    };
    let local = LocalRoom {
        name: Some("mac"),
        free: 1,
    };
    let placed = place(&ask, w, &local, &embedded_default().unwrap().capacity);
    assert_eq!(placed, Place::Wait("waiting: vm never connected".into()));
}

#[tokio::test]
async fn a_hello_after_a_silence_drops_the_old_beat() {
    let r = rig().await;
    let s = r.coord.open("vm");
    s.on("vm", "host.beat", beat_json()).await.unwrap();
    r.advance(3600);
    r.coord
        .open("vm")
        .on("vm", "host.hello", hello((1, 0)))
        .await
        .unwrap();
    let row = r.row("vm").await;
    assert_eq!((row.beat, row.op_state), (None, None));
    assert_eq!(r.state(), HostState::Up);
    assert_nothing_to_place_on(&r.coord.hosts());
}

#[tokio::test]
async fn hellos_without_beats_do_not_keep_a_host_up() {
    let r = rig().await;
    let greet = async || {
        let s = r.coord.open("vm");
        s.on("vm", "host.hello", hello((1, 0))).await.unwrap();
        let mut broken = beat_json();
        broken["sample"] = json!(null);
        assert!(s.on("vm", "host.beat", broken).await.is_err());
    };
    greet().await;
    assert_eq!(r.state(), HostState::Up);
    r.advance(50);
    r.tick().await;
    greet().await;
    assert_eq!(r.state(), HostState::Stale);
    r.advance(70);
    r.tick().await;
    r.tick().await;
    assert_eq!(r.state(), HostState::Down);
    greet().await;
    assert_eq!(r.state(), HostState::Down);
    assert_nothing_to_place_on_down(&r.coord.hosts());
}

fn assert_nothing_to_place_on_down(w: &[fleet_orchestrator::placement::WorkerHost]) {
    assert_eq!(w[0].beat, None);
}

/// Until the runs are compared with what the host holds, no launch may be sent to it: it would
/// be missing in the list, and look lost.
#[tokio::test]
async fn a_hello_that_failed_leaves_the_host_without_calls() {
    let r = rig_full(None, true).await;
    let rename = async |from: &str, to: &str| {
        let conn = r.store.raw_connection().unwrap();
        conn.execute(&format!("ALTER TABLE {from} RENAME TO {to}"), ())
            .await
            .unwrap();
    };
    let peer = r.connect().await;
    rename("runs", "runs_gone").await;
    let e = ask(&peer, "host.hello", hello((1, 0))).await;
    assert!(e.is_err(), "{e:?}");
    rename("runs_gone", "runs").await;
    let e = r.coord.ready("vm").await.unwrap_err().to_string();
    assert!(e.contains("host vm not connected"), "{e}");
    ask(&peer, "host.hello", hello((1, 0))).await.unwrap();
    r.coord.ready("vm").await.unwrap();
}

#[tokio::test]
async fn calls_need_a_hello_on_this_connection() {
    let r = rig().await;
    let first = r.connect().await;
    ask(&first, "host.hello", hello((1, 0))).await.unwrap();
    // the next connection inherits nothing
    let second = r.connect().await;
    ask(&second, "host.beat", beat_json()).await.unwrap();
    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("host vm not connected"), "{e}");
    ask(&second, "host.hello", hello((1, 0))).await.unwrap();
    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    // it reached the host, which refuses this call
    assert!(e.contains("unexpected"), "{e}");
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_hello_overtaken_by_a_new_connection_does_not_greet_it() {
    let r = rig().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let key = LinkKey::from_secret(KEY).unwrap();
    let (client, server) = tokio::join!(dial(&addr, "vm", &key, &*r.net), async {
        let (sock, _) = listener.accept().await.unwrap();
        accept(sock, &*r.coord, &*r.net).await
    });
    let _client = run_conn(
        client.unwrap(),
        "vm".into(),
        Role::Worker,
        Arc::new(NoCalls),
        Caps::default(),
    );
    let (host, framed) = server.unwrap();

    // hold the old connection's hello between its generation check and its change
    let old = r.coord.open(&host);
    let held = r.store.hold().await;
    let mut greeting = std::pin::pin!(old.on("vm", "host.hello", hello((1, 0))));
    tokio::select! {
        biased;
        _ = &mut greeting => panic!("the hello did not wait for the store"),
        _ = std::future::ready(()) => {}
    }
    let new = r.coord.open(&host);
    new.attach(run_conn(
        framed,
        host,
        Role::Coordinator,
        Arc::new(NoCalls),
        Caps::default(),
    ));
    drop(held);
    let _ = greeting.await;

    let e = r
        .coord
        .call("vm", HostCall::Doctor)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("host vm not connected"), "{e}");
}

#[tokio::test]
async fn a_beat_in_flight_when_the_link_is_closed_changes_nothing() {
    let r = rig().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let key = LinkKey::from_secret(KEY).unwrap();
    let (client, server) = tokio::join!(dial(&addr, "vm", &key, &*r.net), async {
        let (sock, _) = listener.accept().await.unwrap();
        accept(sock, &*r.coord, &*r.net).await
    });
    let _client = client.unwrap();
    let (host, framed) = server.unwrap();
    let session = r.coord.open(&host);
    session.attach(run_conn(
        framed,
        host,
        Role::Coordinator,
        Arc::new(NoCalls),
        Caps::default(),
    ));
    session.on("vm", "host.beat", beat_json()).await.unwrap();
    r.advance(45);
    r.tick().await;
    let before = r.rows().await;
    assert!(session.on("vm", "host.beat", beat_json()).await.is_err());
    assert_eq!(r.rows().await, before);
}

#[tokio::test]
async fn peer_text_is_checked_before_it_is_stored() {
    let r = rig().await;
    let s = r.coord.open("vm");
    s.on("vm", "host.beat", beat_json()).await.unwrap();
    let before = r.rows().await;
    let escape = "x\u{1b}[2J";
    for (at, bad) in [
        ("/version", escape),
        ("/accounts/0/name", escape),
        ("/accounts/0/runtime", "a b"),
        ("/runtimes/0", escape),
    ] {
        let mut b = beat_json();
        *b.pointer_mut(at).unwrap() = json!(bad);
        assert!(s.on("vm", "host.beat", b).await.is_err(), "{at}");
    }
    let mut b = beat_json();
    b["live"] = json!([{"run": 1, "launch_id": escape, "launch_n": 1}]);
    assert!(s.on("vm", "host.beat", b).await.is_err());
    let mut h = hello((1, 0));
    h["version"] = json!(escape);
    assert!(s.on("vm", "host.hello", h).await.is_err());
    assert_eq!(r.rows().await, before);
    // a skewed host is still marked, without its text
    let mut h = hello((0, 9));
    h["version"] = json!(escape);
    s.on("vm", "host.hello", h).await.unwrap();
    assert_eq!(r.state(), HostState::Skewed);
    assert_eq!(r.row("vm").await.version.as_deref(), Some("0.6.0"));
}

struct Broken;

impl Notifier for Broken {
    fn notify(&self, _title: &str, _body: &str) -> Result<()> {
        Err(Error::Other("/opt/secret-path/osascript: failed".into()))
    }
}

#[tokio::test]
async fn a_failed_notice_logs_no_detail() {
    let logs = Logs::default();
    let writer = logs.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(sub);
    let r = rig_with(Some(Arc::new(Broken))).await;
    r.coord
        .open("vm")
        .on("vm", "host.hello", hello((0, 9)))
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned();
    assert!(text.contains("notification failed"), "{text}");
    assert!(!text.contains("secret-path"), "{text}");
}

/// Blocks in the notification until a message arrives, or gives up after a while.
struct Slow {
    entered: std::sync::mpsc::Sender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Notifier for Slow {
    fn notify(&self, _title: &str, _body: &str) -> Result<()> {
        self.entered.send(()).unwrap();
        let _ = self
            .release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(20));
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_notice_holds_up_no_host() {
    let (entered, was_entered) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let r = rig_with(Some(Arc::new(Slow {
        entered,
        release: Mutex::new(released),
    })))
    .await;
    let vm = r.coord.open("vm");
    let slow = tokio::spawn(async move { vm.on("vm", "host.hello", hello((0, 9))).await });
    was_entered.recv_timeout(Duration::from_secs(10)).unwrap();
    let vm2 = r.coord.open("vm2");
    tokio::time::timeout(
        Duration::from_secs(5),
        vm2.on("vm2", "host.beat", beat_json()),
    )
    .await
    .expect("the other host waited for the notification")
    .unwrap();
    release.send(()).unwrap();
    slow.await.unwrap().unwrap();
}

mod daemon {
    use std::time::{Duration, Instant};

    use fleet_orchestrator::hosts::HostView;
    use fleet_orchestrator::rpc::client::Client;
    use serde_json::{Value, json};

    use super::support::TestEnv;

    const CONFIG: &str = "[machine]\nmode = 'hub'\nname = 'mac'\n[hub]\nrole = 'coordinator'\n\
        [[hosts]]\nname = 'vm'\nrex = 'vm'\nrole = 'worker'\nkey_ref = 'op://vault/item/key'\n\
        tailnet = 'vm.example.ts.net'\n";

    fn env() -> TestEnv {
        let env = TestEnv::new();
        std::fs::create_dir_all(env.temp.path().join("config")).unwrap();
        std::fs::write(env.temp.path().join("config/config.toml"), CONFIG).unwrap();
        // logged out
        std::fs::write(env.temp.path().join("tailscale/fail"), "secret-stderr").unwrap();
        env
    }

    fn hosts(c: &mut Client) -> Vec<HostView> {
        c.call("hosts.ls", &json!({})).unwrap()
    }

    #[test]
    fn no_tailscale_keeps_daemon_alive() {
        let env = env();
        let mut d = env.start_fleetd();
        let log = env.temp.path().join("state/fleetd.log");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("link cannot listen")
        {
            assert!(Instant::now() < deadline, "no warning");
            std::thread::sleep(Duration::from_millis(50));
        }
        env.fleet(&["ls"]).assert().success();
        let mut c = Client::connect(&env.paths()).unwrap();
        assert_eq!(hosts(&mut c)[0].state, "never");
        assert_eq!(
            d.stop().code(),
            Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
        );
        let text = std::fs::read_to_string(&log).unwrap();
        assert_eq!(text.matches("link cannot listen").count(), 1, "{text}");
        assert!(!text.contains("secret-stderr"), "{text}");
    }

    #[test]
    fn drain_rpc_survives_a_daemon_restart() {
        let env = env();
        let mut d = env.start_fleetd();
        let mut c = Client::connect(&env.paths()).unwrap();
        let _: Value = c.call("hosts.drain", &json!({"name": "vm"})).unwrap();
        assert!(
            c.call::<_, Value>("hosts.drain", &json!({"name": "nope"}))
                .is_err()
        );
        assert_eq!(
            d.stop().code(),
            Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
        );
        let mut d = env.start_fleetd();
        let mut c = Client::connect(&env.paths()).unwrap();
        assert!(hosts(&mut c)[0].draining);
        let _: Value = c.call("hosts.undrain", &json!({"name": "vm"})).unwrap();
        assert!(!hosts(&mut c)[0].draining);
        assert_eq!(
            d.stop().code(),
            Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
        );
    }
}

struct NoHook;

#[async_trait]
impl SetHook for NoHook {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        true
    }
}

fn spawn_ctx(
    dir: &std::path::Path,
    store: &Arc<TursoStore>,
    clock: &Arc<FakeClock>,
) -> Arc<SpawnCtx> {
    let paths = Paths::from_lookup(|k| match k {
        "HOME" => Some(dir.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(dir.join("state").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some(dir.join("no-opencode").display().to_string()),
        _ => None,
    });
    let cfg = embedded_default().unwrap();
    Arc::new(SpawnCtx {
        store: store.clone(),
        term: Arc::new(RexCli::new(dir.join("no-rex"))),
        notifier: Arc::new(Notes::default()),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(move |_| cfg.clone()),
        hub: Hub::new(store.clone(), clock.clone()),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        link: Default::default(),
    })
}

const LAUNCH: &str = "11111111-1111-4111-8111-111111111111";

/// A run placed on `vm`, running; its launch and run dir.
async fn placed(r: &Rig) -> (RunRow, LaunchRef) {
    r.store
        .upsert_project(&Project {
            name: "side-app".into(),
            root: r._dir.path().join("side-app"),
        })
        .await
        .unwrap();
    let run_dir = r._dir.path().join("runs/SIDE-1");
    std::fs::create_dir_all(&run_dir).unwrap();
    let run = r
        .store
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "side-app".into(),
            ticket: "SIDE-1".into(),
            kind: RunKind::Work,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: Some("claude".into()),
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir,
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    assert!(r.store.place_run(run.id, Some("vm")).await.unwrap());
    assert!(r.store.claim_queued(run.id).await.unwrap());
    r.store
        .insert_launch(NewLaunch {
            id: LAUNCH.into(),
            run_id: run.id,
            host: Some("vm".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let run = r
        .store
        .transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    let at = LaunchRef {
        run: run.id,
        launch_id: LAUNCH.into(),
        launch_n: 1,
    };
    (run, at)
}

#[tokio::test]
async fn signals_reach_the_store_through_the_link() {
    let r = rig_full(None, true).await;
    let (run, at) = placed(&r).await;
    let peer = r.connect().await;
    let uuid = uuid::Uuid::new_v4().to_string();
    let signal = SignalEnvelope::try_from(Signal {
        uuid: uuid.clone(),
        at: at.clone(),
        ts_ms: T0 * 1000,
        body: SignalBody::Program {
            status: "working".into(),
        },
    })
    .unwrap();
    let reply = ask(&peer, "host.signal", json!({"signals": [signal]}))
        .await
        .unwrap();
    assert_eq!(reply, json!({"acked": [uuid], "stop": []}));
    let p = r.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!(p.program_status.as_deref(), Some("working"));
    let report = ReportParams {
        uuid: uuid::Uuid::new_v4().to_string(),
        at,
        text: "Result: ok".into(),
    };
    let reply = ask(&peer, "host.report", serde_json::to_value(report).unwrap())
        .await
        .unwrap();
    assert_eq!(reply, json!({}));
    assert_eq!(
        std::fs::read_to_string(run.run_dir.clone() + "/report.md").unwrap(),
        "Result: ok"
    );
}

#[tokio::test]
async fn apply_errors_are_generic_to_the_peer() {
    let r = rig_full(None, true).await;
    let (run, at) = placed(&r).await;
    let peer = r.connect().await;
    // the run dir is a file: the report cannot be written
    std::fs::remove_dir_all(&run.run_dir).unwrap();
    std::fs::write(&run.run_dir, "x").unwrap();
    let report = ReportParams {
        uuid: uuid::Uuid::new_v4().to_string(),
        at,
        text: "Result: ok".into(),
    };
    for (method, params) in [
        ("host.report", serde_json::to_value(report).unwrap()),
        ("host.signal", json!({"signals": 7})),
    ] {
        let e = ask(&peer, method, params).await.unwrap_err().to_string();
        assert!(e.ends_with("not applied, retry later"), "{method}: {e}");
        assert!(!e.contains("SIDE-1") && !e.contains('/'), "{e}");
    }
}

/// What the owner is told of a run on `vm`, whose project has `requires`, once `vm` is down.
async fn strand_text(requires: Requires) -> String {
    let r = rig_full(None, true).await;
    let (run, _) = placed(&r).await;
    let gate = RunGate {
        source: "project".into(),
        requires,
    };
    r.store.set_run_gates(run.id, &[gate]).await.unwrap();
    let vm = r.coord.open("vm");
    vm.on("vm", "host.beat", beat_json()).await.unwrap();
    r.advance(120);
    r.tick().await;
    r.tick().await;
    r.advance(1800);
    r.tick().await;
    let mut notes = r.notes.0.lock().unwrap().clone();
    assert_eq!(notes.len(), 1, "{notes:?}");
    notes.remove(0)
}

#[tokio::test]
async fn a_strand_names_the_hub_only_for_runs_that_may_go_there() {
    let text = strand_text(Requires::default()).await;
    assert!(text.contains("fleet relaunch RUN --host local"), "{text}");
    let refused = [
        Requires {
            not_hosts: vec!["local".into()],
            ..Default::default()
        },
        Requires {
            hosts: Some(vec!["vm".into(), "vm2".into()]),
            ..Default::default()
        },
    ];
    for requires in refused {
        let text = strand_text(requires).await;
        assert!(text.contains("fleet relaunch RUN --host NAME"), "{text}");
        assert!(!text.contains("--host local"), "{text}");
    }
}
