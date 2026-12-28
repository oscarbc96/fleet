//! The worker side of the link: what is queued for the hub and how it is delivered.
mod fake_store;
mod support;

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, AccountCfg, Config, ExecLevel, HostCfg};
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::auth::LinkKey;
use fleet_orchestrator::link::conn::{self, Backoff, Caps, HostKeys, Inbound, KnownHost, Peer};
use fleet_orchestrator::link::coordinator::{Coordinator, Deps, Prober};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, OpState, SignalEnvelope, SpawnSpec,
};
use fleet_orchestrator::link::worker::{
    self, OpCliProbe, OpProbe, REPORT_MAX, Service, Timers, cap_report,
};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::probe::{Sampler, SystemSample};
use fleet_orchestrator::protocol::SetParams;
use fleet_orchestrator::remote::doctor::Check;
use fleet_orchestrator::rex::{RexCli, RexEvent};
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::spool::{self, ApplyResult, SpoolOp};
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, NewRun, OutboxEntry, Store};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;

const KEY: &str = "0123456789abcdef0123456789abcdef";
const LAUNCH: &str = "00000000-0000-4000-8000-000000000101";

fn uuid(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(o.status.success(), "git {args:?}");
    String::from_utf8_lossy(&o.stdout).trim().to_owned()
}

struct Fx {
    dir: TempDir,
    ctx: Arc<SpawnCtx>,
    store: Arc<TursoStore>,
    notifier: Arc<RecordingNotifier>,
    run: i64,
}

impl Fx {
    async fn new() -> Fx {
        Fx::build(true).await
    }

    async fn build(linked: bool) -> Fx {
        Fx::of(linked, RunKind::Work).await
    }

    async fn of(linked: bool, kind: RunKind) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path().canonicalize().unwrap();
        for d in ["rex", "work", "run", "config"] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        let work = t.join("work");
        git(&work, &["init", "-q", "-b", "feat/t-1"]);
        git(&work, &["commit", "-q", "--allow-empty", "-m", "one"]);
        git(
            &work,
            &[
                "remote",
                "add",
                "origin",
                "git@example.com:acme/work-app.git",
            ],
        );
        let (ctx, store, notifier) = open(&t, Path::new(env!("CARGO_MANIFEST_DIR"))).await;
        let run = store
            .insert_run(NewRun {
                project: "work-app".into(),
                ticket: "T-1".into(),
                kind,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: Some("claude".into()),
                persona: None,
                model: None,
                effort: None,
                cwd: Some(work),
                run_dir: t.join("run"),
                rex_session: Some("work-app".into()),
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
                requires: Vec::new(),
            })
            .await
            .unwrap()
            .id;
        assert!(store.claim_queued(run).await.unwrap());
        store
            .insert_launch(NewLaunch {
                id: LAUNCH.into(),
                run_id: run,
                account: None,
                runtime: None,
                model: None,
                claude_home: None,
                host: None,
            })
            .await
            .unwrap();
        store
            .transition(run, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
        if linked {
            store
                .insert_link_launch(&LinkLaunch {
                    launch_id: LAUNCH.into(),
                    local_run: run,
                    hub_run: 7,
                    hub_n: 1,
                    spawned: None,
                    stopped_at: None,
                })
                .await
                .unwrap();
        }
        Fx {
            dir,
            ctx,
            store,
            notifier,
            run,
        }
    }

    fn t(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap()
    }

    fn op(&self, state: WorkerState, note: &str, n: u32) -> SpoolOp {
        SpoolOp::Set(SetParams {
            run_dir: self.t().join("run").display().to_string(),
            launch_id: LAUNCH.into(),
            state,
            note: Some(note.into()),
            verdict: None,
            entry: uuid(n).parse().unwrap(),
        })
    }

    async fn set(&self, state: WorkerState, n: u32) -> ApplyResult {
        let op = self.op(state, &format!("note {n}"), n);
        spool::apply_op(&*self.store, &uuid(n), op, None)
            .await
            .unwrap()
    }

    fn report(&self, text: &str) {
        fs::write(self.t().join("run/report.md"), text).unwrap();
    }

    async fn outbox(&self) -> Vec<OutboxEntry> {
        self.store.link_outbox_head(1000, usize::MAX).await.unwrap()
    }

    fn start(&self, addr: SocketAddr) -> watch::Sender<bool> {
        start_service(self.ctx.clone(), addr)
    }

    async fn drained(&self) {
        for _ in 0..1000 {
            if self.outbox().await.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("outbox not drained: {:?}", self.outbox().await);
    }
}

async fn open(
    t: &Path,
    manifest: &Path,
) -> (Arc<SpawnCtx>, Arc<TursoStore>, Arc<RecordingNotifier>) {
    let state = t.join("state");
    let paths = Paths::from_lookup(|k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(state.display().to_string()),
        "FLEET_CONFIG_DIR" => Some(t.join("config").display().to_string()),
        "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some(t.join("no-opencode").display().to_string()),
        _ => None,
    });
    let mut cfg = config::embedded_default().unwrap();
    cfg.machine.name = Some("vm".into());
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2026-01-05T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(&state, clock.clone()).await;
    let term = RexCli::new(manifest.join("tests/fixtures/fake-rex"))
        .with_env("FAKE_REX_DIR", t.join("rex"));
    let notifier = Arc::new(RecordingNotifier::default());
    let ctx = Arc::new(SpawnCtx {
        store: store.clone(),
        term: Arc::new(term),
        notifier: notifier.clone(),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(move |_| cfg.clone()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    });
    ctx.hub.set_claude_home(ctx.paths.claude_home.clone());
    (ctx, store, notifier)
}

struct Secret;

impl SecretSource for Secret {
    fn read(&self, _reference: &str) -> Result<String, SecretError> {
        Ok(KEY.into())
    }
}

struct Unlocked;

#[async_trait]
impl OpProbe for Unlocked {
    async fn state(&self) -> OpState {
        OpState::Unlocked
    }
}

struct Fixed;

impl Sampler for Fixed {
    fn sample(&self, _disk: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(SystemSample::default())
    }
}

fn start_service(ctx: Arc<SpawnCtx>, addr: SocketAddr) -> watch::Sender<bool> {
    start_beating(ctx, addr, Duration::from_millis(100))
}

fn start_beating(ctx: Arc<SpawnCtx>, addr: SocketAddr, every: Duration) -> watch::Sender<bool> {
    start_with(ctx, addr, |svc| svc.timers.beat = every)
}

fn start_with(
    ctx: Arc<SpawnCtx>,
    addr: SocketAddr,
    change: impl FnOnce(&mut Service),
) -> watch::Sender<bool> {
    // SAFETY: nextest runs each test in its own process.
    unsafe { std::env::set_var("FLEET_TEST_LINK_LOOPBACK", "1") };
    let mut cfg: Config = config::embedded_default().unwrap();
    cfg.machine.name = Some("vm".into());
    cfg.hub.addr = Some(addr.to_string());
    cfg.hub.key_ref = Some("op://vault/item/key".into());
    let mut svc = Service::new(ctx, cfg).unwrap();
    svc.secrets = Arc::new(Secret);
    svc.probe = Arc::new(Unlocked);
    svc.sampler = Arc::new(Fixed);
    svc.timers = Timers {
        beat: Duration::from_millis(100),
        reply: support::WAIT,
        poll: Duration::from_millis(20),
        retry: Duration::from_millis(50),
        op_probe: Duration::from_secs(300),
        beat_refused: Duration::from_secs(120),
    };
    change(&mut svc);
    let (tx, rx) = watch::channel(false);
    tokio::spawn(svc.run(rx));
    tx
}

#[derive(Default)]
struct FakeHub {
    calls: Mutex<Vec<(String, Value)>>,
    skewed: bool,
    /// The first signal batch is never answered.
    lose_first: bool,
    /// The first signal batch is acked for its first entry only.
    partial_first: bool,
    stop: Vec<String>,
    /// The launches a hello reply stops.
    hello_stop: Vec<String>,
    /// The first signal batch is answered with an error.
    fail_first: bool,
    /// Every beat is answered with an error.
    refuse_beats: bool,
    /// Every hello is answered with an error.
    refuse_hello: bool,
}

impl FakeHub {
    fn calls(&self, method: &str) -> Vec<Value> {
        let calls = self.calls.lock().unwrap();
        calls
            .iter()
            .filter(|c| c.0 == method)
            .map(|c| c.1.clone())
            .collect()
    }

    fn batches(&self) -> Vec<Vec<SignalEnvelope>> {
        self.calls("host.signal")
            .into_iter()
            .map(|p| serde_json::from_value(p["signals"].clone()).unwrap())
            .collect()
    }

    fn methods(&self) -> Vec<String> {
        let calls = self.calls.lock().unwrap();
        calls.iter().map(|c| c.0.clone()).collect()
    }

    async fn wait(&self, what: &str, done: impl Fn(&FakeHub) -> bool) {
        for _ in 0..1000 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{what}: {:?}", self.methods());
    }
}

#[async_trait]
impl Inbound for FakeHub {
    async fn on(
        &self,
        _host: &str,
        method: &str,
        params: Value,
    ) -> fleet_orchestrator::Result<Value> {
        let first = self.calls(method).is_empty();
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params.clone()));
        Ok(match method {
            "host.hello" if self.refuse_hello => {
                return Err(fleet_orchestrator::Error::Other("bad hello".into()));
            }
            "host.hello" => json!({"skewed": self.skewed, "stop": self.hello_stop}),
            "host.beat" if self.refuse_beats => {
                return Err(fleet_orchestrator::Error::Other("bad beat".into()));
            }
            "host.signal" => {
                if first && self.fail_first {
                    return Err(fleet_orchestrator::Error::Other("still spawning".into()));
                }
                if first && self.lose_first {
                    std::future::pending::<()>().await;
                }
                let mut acked: Vec<Value> = params["signals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|s| s["uuid"].clone())
                    .collect();
                if first && self.partial_first {
                    acked.truncate(1);
                }
                json!({"acked": acked, "stop": self.stop})
            }
            _ => json!({}),
        })
    }
}

struct Keys;

#[async_trait]
impl HostKeys for Keys {
    async fn get(&self, _host: &str) -> fleet_orchestrator::Result<Option<KnownHost>> {
        Ok(Some(KnownHost {
            name: "vm".into(),
            tailnet: "vm.example.ts.net".into(),
            keys: vec![LinkKey::from_secret(KEY).unwrap()],
        }))
    }
}

struct Net;

#[async_trait]
impl Tailnet for Net {
    async fn ips(&self) -> fleet_orchestrator::Result<Vec<std::net::IpAddr>> {
        Ok(Vec::new())
    }
    async fn whois(&self, _peer: SocketAddr) -> fleet_orchestrator::Result<String> {
        Ok("vm.example.ts.net.".into())
    }
}

fn serve(listener: TcpListener, hub: Arc<FakeHub>) {
    tokio::spawn(async move {
        let mut peers: Vec<Peer> = Vec::new();
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            if let Ok((host, framed)) = conn::accept(sock, &Keys, &Net).await {
                peers.push(conn::run_conn(
                    framed,
                    host,
                    fleet_orchestrator::link::auth::Role::Coordinator,
                    hub.clone(),
                    Caps::default(),
                ));
            }
        }
    });
}

async fn hub(hub: FakeHub) -> (SocketAddr, Arc<FakeHub>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let hub = Arc::new(hub);
    serve(l, hub.clone());
    (addr, hub)
}

fn ids(b: &[SignalEnvelope]) -> Vec<String> {
    b.iter().map(|s| s.uuid.clone()).collect()
}

#[tokio::test]
async fn set_reaches_hub_with_same_uuid() {
    let fx = Fx::new().await;
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = fx.start(addr);
    assert_eq!(fx.set(WorkerState::Working, 1).await, ApplyResult::Applied);
    fx.drained().await;
    let sent = h.batches().concat();
    assert_eq!(ids(&sent), [uuid(1)]);
    assert_eq!((sent[0].at.run, sent[0].at.launch_n), (7, 1));
    assert_eq!(sent[0].at.launch_id, LAUNCH);
    let git_facts = &sent[0].body["data"]["git"];
    assert_eq!(git_facts["repo"], "acme/work-app");
    assert_eq!(git_facts["branch"], "feat/t-1");
    assert_eq!(
        git_facts["head"],
        git(&fx.t().join("work"), &["rev-parse", "HEAD"])
    );
    assert_eq!(h.methods()[0], "host.hello");
    h.wait("a beat", |h| !h.calls("host.beat").is_empty()).await;
}

fn stop_rebase(fx: &Fx) {
    let work = fx.t().join("work");
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(&work)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(["rebase", "-f", "--root", "-x", "false"])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(!out.status.success(), "the rebase did not stop: {out:?}");
}

/// The hub hears the head of a half done rebase: the host notes it for the run's reviewer.
#[tokio::test]
async fn a_set_from_a_stopped_rebase_is_noted() {
    let fx = Fx::new().await;
    stop_rebase(&fx);
    assert_eq!(fx.set(WorkerState::Working, 1).await, ApplyResult::Applied);
    let key = format!("rebase_seen:{}", fx.run);
    assert_eq!(fx.store.meta_get(&key).await.unwrap().as_deref(), Some("1"));
}

/// Only the work run's worktree state says anything about a review of it.
#[tokio::test]
async fn a_set_of_a_reviewer_notes_no_rebase() {
    let fx = Fx::of(true, RunKind::Review).await;
    stop_rebase(&fx);
    assert_eq!(fx.set(WorkerState::Working, 1).await, ApplyResult::Applied);
    let key = format!("rebase_seen:{}", fx.run);
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
}

#[tokio::test]
async fn the_first_beat_does_not_wait_for_the_interval() {
    let fx = Fx::new().await;
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = start_beating(fx.ctx.clone(), addr, Duration::from_secs(3600));
    h.wait("a beat", |h| !h.calls("host.beat").is_empty()).await;
    assert_eq!(h.methods()[..2], ["host.hello", "host.beat"]);
}

#[tokio::test]
async fn offline_signals_replay_in_order_once() {
    let fx = Fx::new().await;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    let _stop = fx.start(addr);
    for n in 1..=20 {
        assert_eq!(fx.set(WorkerState::Working, n).await, ApplyResult::Applied);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let h = Arc::new(FakeHub::default());
    serve(TcpListener::bind(addr).await.unwrap(), h.clone());
    fx.drained().await;
    let sent = ids(&h.batches().concat());
    assert_eq!(sent, (1..=20).map(uuid).collect::<Vec<_>>());
}

#[tokio::test]
async fn ack_lost_resends_same_uuid() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    let (addr, h) = hub(FakeHub {
        lose_first: true,
        ..Default::default()
    })
    .await;
    // the lost ack is only noticed when the reply limit runs out
    let _stop = start_with(fx.ctx.clone(), addr, |svc| {
        svc.timers.reply = Duration::from_millis(500)
    });
    fx.drained().await;
    let b = h.batches();
    assert_eq!(b.len(), 2);
    assert_eq!(ids(&b[0]), ids(&b[1]));
    assert_eq!(h.calls("host.hello").len(), 2);
}

#[tokio::test]
async fn an_error_reply_keeps_the_signals_queued_on_the_same_link() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    fx.set(WorkerState::Working, 2).await;
    let (addr, h) = hub(FakeHub {
        fail_first: true,
        ..Default::default()
    })
    .await;
    let _stop = fx.start(addr);
    fx.drained().await;
    let b = h.batches();
    assert_eq!(b.len(), 2);
    assert_eq!(ids(&b[1]), [uuid(1), uuid(2)]);
    assert_eq!(h.calls("host.hello").len(), 1);
}

#[tokio::test]
async fn partial_ack_keeps_rest() {
    let fx = Fx::new().await;
    for n in 1..=3 {
        fx.set(WorkerState::Working, n).await;
    }
    let (addr, h) = hub(FakeHub {
        partial_first: true,
        ..Default::default()
    })
    .await;
    let _stop = fx.start(addr);
    fx.drained().await;
    let b = h.batches();
    assert_eq!(ids(&b[0]), [uuid(1), uuid(2), uuid(3)]);
    assert_eq!(ids(&b[1]), [uuid(2), uuid(3)]);
    assert_eq!(b.len(), 2);
}

#[tokio::test]
async fn set_review_queues_report_before_signal() {
    let fx = Fx::new().await;
    fx.report("ran `cargo test` ok\n");
    assert_eq!(fx.set(WorkerState::Review, 1).await, ApplyResult::Applied);
    let queued = fx.outbox().await;
    let kinds: Vec<&str> = queued.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds, ["report", "signal"]);
    assert_eq!(queued[1].uuid, uuid(1));
    assert_ne!(queued[0].uuid, queued[1].uuid);
    // the same entry again, as a replay of the spool does
    assert_eq!(
        fx.set(WorkerState::Review, 1).await,
        ApplyResult::AlreadyApplied
    );
    assert_eq!(fx.outbox().await, queued);
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = fx.start(addr);
    fx.drained().await;
    let order: Vec<String> = h
        .methods()
        .into_iter()
        .filter(|m| m == "host.report" || m == "host.signal")
        .collect();
    assert_eq!(order, ["host.report", "host.signal"]);
    assert_eq!(h.calls("host.report")[0]["text"], "ran `cargo test` ok\n");
}

#[tokio::test]
async fn report_is_redacted_and_capped() {
    let token = format!("ghp_{}", "a1".repeat(18));
    let text = format!("{token}\n{}\n{token}", "é€😀".repeat(1 << 17));
    assert!(text.len() > 1 << 20);
    let out = cap_report(&text, "/w/run/report.md");
    assert!(out.len() <= REPORT_MAX, "{}", out.len());
    assert!(!out.contains(&token));
    assert!(out.contains("`/w/run/report.md`"));
    assert!(out.starts_with("[redacted]") && out.ends_with("[redacted]"));
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("report.md"), &out).unwrap();
    fleet_orchestrator::worker::report_gate(dir.path(), jiff::Timestamp::UNIX_EPOCH).unwrap();
    assert_eq!(cap_report("`ls` ok\u{1}", "p"), "`ls` ok ");
}

#[tokio::test]
async fn fleetd_crash_between_apply_and_send_loses_nothing() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    let t = fx.t();
    let Fx {
        dir, ctx, store, ..
    } = fx;
    drop((ctx, store));
    let (ctx, store, _) = open(&t, Path::new(env!("CARGO_MANIFEST_DIR"))).await;
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = start_service(ctx, addr);
    h.wait("the signal", |h| !h.batches().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(ids(&h.batches().concat()), [uuid(1)]);
    assert!(
        store
            .link_outbox_head(10, 1 << 20)
            .await
            .unwrap()
            .is_empty()
    );
    drop(dir);
}

#[tokio::test]
async fn local_refusal_is_not_forwarded() {
    let fx = Fx::new().await;
    assert!(matches!(
        fx.set(WorkerState::Review, 1).await,
        ApplyResult::Refused(_)
    ));
    assert!(fx.outbox().await.is_empty());
}

#[tokio::test]
async fn standalone_set_writes_no_outbox() {
    let fx = Fx::build(false).await;
    fx.report("`ls` ok\n");
    assert_eq!(fx.set(WorkerState::Review, 1).await, ApplyResult::Applied);
    assert!(fx.outbox().await.is_empty());
}

#[tokio::test]
async fn skewed_holds_outbox() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    let (addr, h) = hub(FakeHub {
        skewed: true,
        ..Default::default()
    })
    .await;
    let _stop = fx.start(addr);
    h.wait("beats", |h| h.calls("host.beat").len() >= 3).await;
    assert!(h.batches().is_empty());
    assert_eq!(fx.outbox().await.len(), 1);
}

#[tokio::test]
async fn hello_waits_while_rex_does_not_answer() {
    let fx = Fx::new().await;
    fx.store
        .set_launch_rex(LAUNCH, Some("w1"), "b1")
        .await
        .unwrap();
    fx.set(WorkerState::Working, 1).await;
    let calls = fx.t().join("rex-calls");
    let rex = fx.t().join("broken-rex");
    let body = format!("#!/bin/sh\necho x >> '{}'\nexit 1\n", calls.display());
    fs::write(&rex, body).unwrap();
    fs::set_permissions(&rex, fs::Permissions::from_mode(0o755)).unwrap();
    let mut ctx = Arc::into_inner(fx.ctx).unwrap();
    ctx.term = Arc::new(RexCli::new(rex));
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = start_service(Arc::new(ctx), addr);
    // several retries of the listing have passed, and nothing was said
    let tries = || fs::read_to_string(&calls).map_or(0, |t| t.lines().count());
    for _ in 0..support::polls(20) {
        if tries() >= 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(tries() >= 4);
    assert!(h.methods().is_empty(), "{:?}", h.methods());
}

#[tokio::test]
async fn a_batch_reply_stops_launches() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    let (addr, _h) = hub(FakeHub {
        stop: vec![LAUNCH.into()],
        ..Default::default()
    })
    .await;
    let _stop = fx.start(addr);
    for _ in 0..support::polls(20) {
        let l = fx.store.link_launch(LAUNCH).await.unwrap().unwrap();
        if l.stopped_at.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not stopped");
}

impl Fx {
    /// A worker whose launch has a live tab that takes no key until [`Fx::take_keys`].
    async fn stuck_tab() -> Fx {
        let fx = Fx::new().await;
        let opened = fx.store.set_launch_rex(LAUNCH, Some("w1"), "b1").await;
        opened.unwrap();
        fs::create_dir_all(fx.t().join("rex/alive")).unwrap();
        fs::write(fx.t().join("rex/alive/b1"), "").unwrap();
        fs::write(fx.t().join("rex/fail_key"), "").unwrap();
        fx
    }

    fn take_keys(&self) {
        fs::remove_file(self.t().join("rex/fail_key")).unwrap();
    }

    /// How often the worker was interrupted, or tried to be.
    fn tries(&self) -> usize {
        let log = fs::read_to_string(self.t().join("rex/calls.log")).unwrap_or_default();
        log.lines().filter(|l| l.contains("send-key")).count()
    }

    async fn stopped(&self) -> bool {
        let l = self.store.link_launch(LAUNCH).await.unwrap().unwrap();
        l.stopped_at.is_some()
    }

    async fn wait_stopped(&self) {
        for _ in 0..1500 {
            if self.stopped().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("not stopped after {} tries", self.tries());
    }

    async fn wait_tries(&self, n: usize) {
        for _ in 0..1500 {
            if self.tries() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{} tries, not {n}", self.tries());
    }

    /// The launch stays open although its tab takes keys now.
    async fn is_left_alone(&self) {
        let before = self.tries();
        self.take_keys();
        // longer than the next retry would wait: 1 s, then 2 s
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(!self.stopped().await);
        assert_eq!(self.tries(), before);
    }
}

/// A hub whose connections the test holds.
async fn accept(listener: &TcpListener, hub: &Arc<FakeHub>) -> Peer {
    let (sock, _) = listener.accept().await.unwrap();
    let (host, framed) = conn::accept(sock, &Keys, &Net).await.unwrap();
    let role = fleet_orchestrator::link::auth::Role::Coordinator;
    conn::run_conn(framed, host, role, hub.clone(), Caps::default())
}

fn stopping_hub() -> FakeHub {
    FakeHub {
        stop: vec![LAUNCH.into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn a_failed_stop_is_tried_again() {
    let fx = Fx::stuck_tab().await;
    let (addr, h) = hub(stopping_hub()).await;
    let _stop = fx.start(addr);
    fx.set(WorkerState::Working, 1).await;
    fx.wait_tries(1).await;
    assert!(!fx.stopped().await);
    fx.take_keys();
    fx.wait_stopped().await;
    let sent = fs::read_to_string(fx.t().join("rex/sent.log")).unwrap();
    assert_eq!(sent.matches("ctrl+c").count(), 1, "{sent}");
    // the hub asked for it once
    assert_eq!((h.calls("host.hello").len(), h.batches().len()), (1, 1));
}

#[tokio::test]
async fn a_stop_waits_for_a_store_that_cannot_be_read() {
    let fx = Fx::new().await;
    fx.set(WorkerState::Working, 1).await;
    let (addr, h) = hub(FakeHub {
        fail_first: true,
        ..stopping_hub()
    })
    .await;
    let _stop = fx.start(addr);
    h.wait("the first batch", |h| !h.batches().is_empty()).await;
    sql(
        &fx,
        "ALTER TABLE link_launches RENAME TO link_launches_away",
    )
    .await;
    fx.drained().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    sql(
        &fx,
        "ALTER TABLE link_launches_away RENAME TO link_launches",
    )
    .await;
    fx.wait_stopped().await;
}

#[tokio::test]
async fn a_newer_hello_that_keeps_the_launch_ends_its_stop() {
    let fx = Fx::stuck_tab().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub = Arc::new(stopping_hub());
    let _stop = fx.start(listener.local_addr().unwrap());
    let first = accept(&listener, &hub).await;
    fx.set(WorkerState::Working, 1).await;
    fx.wait_tries(1).await;
    first.close("test");
    let _second = accept(&listener, &hub).await;
    // a beat follows once the reply to the hello was read
    let beats = hub.calls("host.beat").len();
    hub.wait("the second hello", |h| {
        h.calls("host.hello").len() == 2 && h.calls("host.beat").len() > beats
    })
    .await;
    fx.is_left_alone().await;
}

#[tokio::test]
async fn a_launch_request_ends_the_stop_of_its_launch() {
    let fx = Fx::stuck_tab().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub = Arc::new(stopping_hub());
    let _stop = fx.start(listener.local_addr().unwrap());
    let peer = accept(&listener, &hub).await;
    fx.set(WorkerState::Working, 1).await;
    fx.wait_tries(1).await;
    let call = HostCall::Spawn(Box::new(SpawnSpec {
        at: LaunchRef {
            run: 7,
            launch_id: LAUNCH.into(),
            launch_n: 1,
        },
        project: "work-app".into(),
        ticket: "T-1".into(),
        title: "One".into(),
        kind: RunKind::Work,
        repo: "acme/work-app".into(),
        worktree: None,
        reuse_run: None,
        review_sha: None,
        brief: "# T-1".into(),
        inbox: String::new(),
        goal: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        account: None,
        rounds: None,
        guard: serde_json::from_value(json!({"exec": "local"})).unwrap(),
    }));
    let v = serde_json::to_value(call).unwrap();
    // the hub wants it, whatever the host answers
    let _ = peer
        .request("host.spawn", v["params"].clone(), Duration::from_secs(20))
        .await;
    fx.is_left_alone().await;
}

#[tokio::test]
async fn one_launch_has_one_stop_at_a_time() {
    let fx = Fx::stuck_tab().await;
    let (addr, h) = hub(FakeHub {
        hello_stop: vec![LAUNCH.into()],
        ..stopping_hub()
    })
    .await;
    let _stop = fx.start(addr);
    // the hub asks nine times, with the hello and with every batch
    for n in 1..=8 {
        fx.set(WorkerState::Working, n).await;
        fx.drained().await;
    }
    assert_eq!(h.batches().len(), 8);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // tries wait at least 0.5, 1 and 2 s
    assert!((1..=4).contains(&fx.tries()), "{} tries", fx.tries());
    fx.take_keys();
    fx.wait_stopped().await;
}

#[tokio::test]
async fn a_stop_ends_with_the_daemon() {
    let fx = Fx::stuck_tab().await;
    let (addr, _h) = hub(stopping_hub()).await;
    let stop = fx.start(addr);
    fx.set(WorkerState::Working, 1).await;
    fx.wait_tries(1).await;
    stop.send(true).unwrap();
    // a try that already runs is finished, and would succeed once the tab takes keys: wait for
    // every task of the daemon to end. One that keeps trying never does.
    tokio::time::timeout(Duration::from_secs(30), stop.closed())
        .await
        .expect("the daemon's tasks did not end");
    fx.is_left_alone().await;
}

fn signal_kinds(outbox: &[OutboxEntry]) -> Vec<String> {
    outbox
        .iter()
        .map(|e| {
            let s: SignalEnvelope = serde_json::from_str(&e.body).unwrap();
            s.body["kind"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[tokio::test]
async fn needs_owner_goes_to_the_hub_not_the_screen() {
    let fx = Fx::new().await;
    let run = fx.store.get_run(fx.run).await.unwrap();
    for _ in 0..2 {
        fleet_orchestrator::events::raise_needs_owner(
            &fx.ctx.hub,
            &*fx.ctx.notifier,
            &run,
            "stalled",
            "quiet for an hour",
        )
        .await
        .unwrap();
    }
    assert_eq!(signal_kinds(&fx.outbox().await), ["needs_owner"]);
    assert!(fx.notifier.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tab_exit_and_program_status_are_forwarded_once() {
    let fx = Fx::new().await;
    fx.store
        .set_launch_rex(LAUNCH, Some("w1"), "b1")
        .await
        .unwrap();
    let ev = |e: RexEvent| {
        let ctx = fx.ctx.clone();
        async move {
            fleet_orchestrator::reconcile::on_event(&ctx.hub, &*ctx.notifier, &*ctx.term, e)
                .await
                .unwrap();
        }
    };
    ev(support_program_status("b1")).await;
    ev(RexEvent::ProgramStatusRemoved {
        session: None,
        block_id: "b1".into(),
        id: None,
    })
    .await;
    ev(support_exit("b1")).await;
    ev(support_exit("b1")).await;
    let sent = fx.outbox().await;
    assert_eq!(signal_kinds(&sent), ["program", "program", "exited"]);
    let removed: SignalEnvelope = serde_json::from_str(&sent[1].body).unwrap();
    assert_eq!(removed.body["data"]["status"], "");
}

fn support_program_status(block: &str) -> RexEvent {
    RexEvent::ProgramStatus {
        session: None,
        block_id: block.into(),
        id: None,
        state: fleet_orchestrator::rex::ProgStatus::Working,
        kind: None,
        app: None,
        msg: None,
    }
}

fn support_exit(block: &str) -> RexEvent {
    RexEvent::BlockExited {
        session: None,
        block_id: block.into(),
        code: 1,
    }
}

#[tokio::test]
async fn a_linked_run_queues_no_tracker_write() {
    use fleet_orchestrator::tracker::{TicketState, outbox};
    for (linked, rows) in [(true, 0), (false, 1)] {
        let fx = Fx::build(linked).await;
        outbox::enqueue_logged(
            &*fx.store,
            &*fx.ctx.clock,
            "work-app",
            "T-1",
            outbox::OutboxOp::SetState(TicketState::Done),
        )
        .await;
        let due = fx.store.outbox_due(i64::MAX, 10).await.unwrap();
        assert_eq!(due.len(), rows, "linked: {linked}");
    }
}

#[test]
fn beat_lists_accounts_by_name_only() {
    let mut cfg = config::embedded_default().unwrap();
    let account: AccountCfg = serde_json::from_value(json!({
        "runtime": "claude",
        "cswap": "someone@example.com",
        "config_dir": "/home/someone/.claude-work",
    }))
    .unwrap();
    cfg.accounts.insert("work".into(), account.clone());
    cfg.accounts.insert("Bad\u{7}name".into(), account);
    let beat = worker::beat(
        &cfg,
        SystemSample::default(),
        Vec::new(),
        1,
        OpState::Unlocked,
        vec!["claude".into(), "no good".into()],
    );
    assert_eq!(beat.runtimes, ["claude"]);
    assert_eq!(beat.accounts.len(), 1);
    assert_eq!((beat.lock_used, beat.lock_total), (1, 2));
    let text = serde_json::to_string(&beat).unwrap();
    assert!(!text.contains('@') && !text.contains("/home"), "{text}");
}

#[tokio::test]
async fn op_probe_states() {
    let dir = TempDir::new().unwrap();
    let script = |name: &str, body: &str| {
        let p = dir.path().join(name);
        fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
        p
    };
    let state = |bin: PathBuf| async move { OpCliProbe::new(bin, support::WAIT).state().await };
    let ok = script("ok", "[ \"$1 $2\" = 'vault list' ] && echo secretname");
    assert_eq!(state(ok).await, OpState::Unlocked);
    let locked = script(
        "locked",
        "echo 'you are not currently signed in' >&2; exit 1",
    );
    assert_eq!(state(locked).await, OpState::Locked);
    let broken = script("broken", "echo boom >&2; exit 1");
    assert_eq!(state(broken).await, OpState::Unknown);
    assert_eq!(state(dir.path().join("none")).await, OpState::Missing);
    let slow = script("slow", "exec sleep 30");
    let probe = OpCliProbe::new(slow, Duration::from_millis(100));
    assert_eq!(probe.state().await, OpState::Locked);
}

/// Counts the reads; the first `wrong` of them give a key the hub does not have.
#[derive(Default)]
struct CountedSecret {
    reads: Arc<Mutex<u32>>,
    wrong: u32,
}

impl SecretSource for CountedSecret {
    fn read(&self, _reference: &str) -> Result<String, SecretError> {
        let mut reads = self.reads.lock().unwrap();
        *reads += 1;
        Ok(if *reads <= self.wrong {
            KEY.replace('0', "f")
        } else {
            KEY.into()
        })
    }
}

async fn dead_addr() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap()
}

#[tokio::test]
async fn a_refused_connection_keeps_the_key_and_a_refused_handshake_drops_it() {
    for (wrong, expected) in [(0, 1), (1, 2)] {
        let fx = Fx::new().await;
        fx.set(WorkerState::Working, 1).await;
        let addr = dead_addr().await;
        let reads = Arc::new(Mutex::new(0));
        let secret = CountedSecret {
            reads: reads.clone(),
            wrong,
        };
        let _stop = start_with(fx.ctx.clone(), addr, |s| s.secrets = Arc::new(secret));
        // the first dial finds nobody listening
        tokio::time::sleep(Duration::from_millis(300)).await;
        let h = Arc::new(FakeHub::default());
        serve(TcpListener::bind(addr).await.unwrap(), h.clone());
        fx.drained().await;
        assert_eq!(*reads.lock().unwrap(), expected, "wrong keys: {wrong}");
    }
}

#[tokio::test]
async fn exited_carries_the_tokens_of_the_transcript() {
    let fx = Fx::new().await;
    fx.store
        .set_launch_rex(LAUNCH, Some("w1"), "b1")
        .await
        .unwrap();
    let project = fx.t().join("claude/projects/p");
    fs::create_dir_all(&project).unwrap();
    let line = json!({"type": "assistant", "message": {"id": "m1", "usage": {
        "input_tokens": 11, "output_tokens": 7,
        "cache_read_input_tokens": 5, "cache_creation_input_tokens": 3}}});
    fs::write(project.join(format!("{LAUNCH}.jsonl")), format!("{line}\n")).unwrap();
    exit(&fx).await;
    let queued = fx.outbox().await;
    let sent: SignalEnvelope = serde_json::from_str(&queued[0].body).unwrap();
    assert_eq!(sent.body["kind"], "exited");
    assert_eq!(
        sent.body["data"]["tokens"],
        json!({"input": 11, "output": 7, "cache_read": 5, "cache_write": 3})
    );
}

async fn exit(fx: &Fx) -> bool {
    fleet_orchestrator::reconcile::on_event(
        &fx.ctx.hub,
        &*fx.ctx.notifier,
        &*fx.ctx.term,
        support_exit("b1"),
    )
    .await
    .is_ok()
}

async fn sql(fx: &Fx, statement: &str) {
    let c = fx.store.raw_connection().unwrap();
    c.execute(statement, ()).await.unwrap();
}

async fn needs_owner(fx: &Fx, reason: &str) -> bool {
    let run = fx.store.get_run(fx.run).await.unwrap();
    fleet_orchestrator::events::raise_needs_owner(
        &fx.ctx.hub,
        &*fx.ctx.notifier,
        &run,
        reason,
        "quiet",
    )
    .await
    .is_ok()
}

#[tokio::test]
async fn a_failed_push_leaves_no_sent_mark() {
    let fx = Fx::new().await;
    fx.store
        .set_launch_rex(LAUNCH, Some("w1"), "b1")
        .await
        .unwrap();
    sql(&fx, "ALTER TABLE link_outbox RENAME TO link_outbox_away").await;
    assert!(!needs_owner(&fx, "stalled").await);
    assert!(!exit(&fx).await);
    sql(&fx, "ALTER TABLE link_outbox_away RENAME TO link_outbox").await;
    assert!(needs_owner(&fx, "stalled").await);
    assert!(exit(&fx).await);
    assert_eq!(signal_kinds(&fx.outbox().await), ["needs_owner", "exited"]);
}

async fn notices(fx: &Fx) -> Vec<(String, String)> {
    fx.outbox()
        .await
        .iter()
        .map(|e| serde_json::from_str::<SignalEnvelope>(&e.body).unwrap())
        .filter(|s| s.body["kind"] == "needs_owner")
        .map(|s| {
            let data = &s.body["data"];
            (
                data["reason"].as_str().unwrap().to_owned(),
                data["text"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Feed a failed turn; the hop after a login failure may fail, the notice comes first.
async fn fail_turn(fx: &Fx, kind: &str) {
    let run = fx.store.get_run(fx.run).await.unwrap();
    let _ = fleet_orchestrator::failover::on_status(&fx.ctx, &run, "error", Some(kind)).await;
}

async fn nothing_shown(fx: &Fx) {
    let shown = fx.notifier.0.lock().unwrap().clone();
    assert!(shown.is_empty(), "{shown:?}");
    let items = fx
        .store
        .list_review_items(Default::default())
        .await
        .unwrap();
    assert!(items.is_empty(), "{items:?}");
}

#[tokio::test]
async fn every_refused_launch_of_a_linked_run_tells_the_hub() {
    let fx = Fx::new().await;
    fail_turn(&fx, "model_refusal").await;
    let second = uuid(900);
    fx.store
        .insert_launch(NewLaunch {
            id: second.clone(),
            run_id: fx.run,
            account: None,
            runtime: None,
            model: None,
            claude_home: None,
            host: None,
        })
        .await
        .unwrap();
    fx.store
        .insert_link_launch(&LinkLaunch {
            launch_id: second.clone(),
            local_run: fx.run,
            hub_run: 7,
            hub_n: 2,
            spawned: None,
            stopped_at: None,
        })
        .await
        .unwrap();
    fx.store.set_waiting_reason(fx.run, None).await.unwrap();
    fail_turn(&fx, "model_refusal").await;
    let reasons: Vec<String> = notices(&fx).await.into_iter().map(|n| n.0).collect();
    assert_eq!(
        reasons,
        [format!("refusal/{LAUNCH}"), format!("refusal/{second}")]
    );
    nothing_shown(&fx).await;
}

#[tokio::test]
async fn a_login_notice_of_a_linked_run_names_the_host() {
    let fx = Fx::new().await;
    fail_turn(&fx, "authentication_failed").await;
    let sent = notices(&fx).await;
    assert!(
        sent.contains(&(
            format!("claude-login/{LAUNCH}"),
            "Claude account problem (authentication_failed): run /login in a Claude tab on host vm"
                .to_owned()
        )),
        "{sent:?}"
    );
    nothing_shown(&fx).await;
}

#[tokio::test]
async fn unseen_leaves_linked_runs_to_the_hub() {
    let fx = Fx::new().await;
    assert_eq!(fx.set(WorkerState::Blocked, 1).await, ApplyResult::Applied);
    let unseen = fleet_orchestrator::supervise::unseen::Unseen::new();
    for _ in 0..3 {
        assert_eq!(unseen.pass(&fx.ctx).await.unwrap(), 0);
    }
    assert!(notices(&fx).await.is_empty());
    nothing_shown(&fx).await;
}

struct Broken;

impl Sampler for Broken {
    fn sample(&self, _disk: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Err(fleet_orchestrator::Error::Other("no sample".into()))
    }
}

#[tokio::test]
async fn a_failed_sample_keeps_the_link() {
    let fx = Fx::new().await;
    let (addr, h) = hub(FakeHub::default()).await;
    let _stop = start_with(fx.ctx.clone(), addr, |s| s.sampler = Arc::new(Broken));
    h.wait("hello", |h| !h.calls("host.hello").is_empty()).await;
    for n in 1..=2 {
        fx.set(WorkerState::Working, n).await;
        fx.drained().await;
    }
    assert_eq!(h.calls("host.hello").len(), 1);
}

#[tokio::test]
async fn refused_beats_keep_the_link_until_they_last() {
    let fx = Fx::new().await;
    let (addr, h) = hub(FakeHub {
        refuse_beats: true,
        ..Default::default()
    })
    .await;
    let _stop = start_with(fx.ctx.clone(), addr, |s| {
        s.timers.beat_refused = Duration::from_millis(1500);
    });
    h.wait("refused beats", |h| h.calls("host.beat").len() >= 3)
        .await;
    assert_eq!(h.calls("host.hello").len(), 1);
    h.wait("a redial", |h| h.calls("host.hello").len() >= 2)
        .await;
}

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_refused_hello_is_logged_with_its_method() {
    let log = Log::default();
    let sink = log.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    // the worker's tasks run on this thread
    let _g = tracing::subscriber::set_default(sub);
    let fx = Fx::new().await;
    let (addr, h) = hub(FakeHub {
        refuse_hello: true,
        ..Default::default()
    })
    .await;
    let _stop = start_with(fx.ctx.clone(), addr, |_| {});
    h.wait("a redial", |h| h.calls("host.hello").len() >= 2)
        .await;
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(
        text.contains("link to the hub: host.hello: bad hello"),
        "{text}"
    );
}

#[test]
fn beat_stays_within_the_hub_limits() {
    let mut cfg = config::embedded_default().unwrap();
    let account: AccountCfg = serde_json::from_value(json!({"runtime": "claude"})).unwrap();
    for n in 0..70 {
        cfg.accounts.insert(format!("a{n:02}"), account.clone());
    }
    cfg.accounts.insert("a".repeat(65), account);
    let runtimes = (0..20).map(|n| format!("r{n}")).collect();
    let beat = worker::beat(
        &cfg,
        SystemSample::default(),
        Vec::new(),
        0,
        OpState::Unlocked,
        runtimes,
    );
    assert_eq!((beat.accounts.len(), beat.runtimes.len()), (64, 16));
    assert!(beat.accounts.iter().all(|a| a.name.len() <= 64));
}

#[tokio::test]
async fn a_report_that_is_no_regular_file_is_not_read() {
    let fx = Fx::new().await;
    let secret = fx.t().join("elsewhere");
    fs::write(&secret, "`ls` ok\n").unwrap();
    let report = fx.t().join("run/report.md");
    std::os::unix::fs::symlink(&secret, &report).unwrap();
    assert!(matches!(
        fx.set(WorkerState::Review, 1).await,
        ApplyResult::Refused(_)
    ));
    fs::remove_file(&report).unwrap();
    let made = Command::new("mkfifo").arg(&report).status().unwrap();
    assert!(made.success());
    assert!(matches!(
        fx.set(WorkerState::Review, 2).await,
        ApplyResult::Refused(_)
    ));
}

// ---- the doctor, the test link version and the test timers ----

/// Fake `op`, `gh`, `git`, `tailscale` and `df` for this process; `gh` is not signed in.
fn fake_tools(dir: &Path, op: &str) {
    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    support::script(&bin.join("op"), op);
    support::script(&bin.join("gh"), "exit 1\n");
    support::script(
        &bin.join("git"),
        "[ \"$1\" = config ] && echo ABCD\nexit 0\n",
    );
    support::script(&bin.join("tailscale"), "exit 0\n");
    support::script(
        &bin.join("df"),
        "echo header\necho 'd 209715200 0 104857600 0% /'\n",
    );
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    // SAFETY: nextest runs each test in its own process.
    unsafe {
        std::env::set_var("PATH", path);
        std::env::set_var("HOME", dir);
        std::env::set_var("FLEET_OP_BIN", bin.join("op"));
        std::env::set_var("FLEET_TAILSCALE_BIN", bin.join("tailscale"));
    }
}

fn names_and_ok(checks: &[Check]) -> Vec<(&str, bool)> {
    checks.iter().map(|c| (c.name.as_str(), c.ok)).collect()
}

const DOCTOR: [(&str, bool); 6] = [
    ("op", true),
    ("gh", false),
    ("git", true),
    ("signing", true),
    ("tailscale", true),
    ("disk", true),
];

struct NoProbe;

#[async_trait]
impl Prober for NoProbe {
    async fn probe(&self, _host: &HostCfg) -> bool {
        false
    }
}

#[tokio::test]
async fn doctor_through_a_linked_worker() {
    let fx = Fx::new().await;
    fake_tools(&fx.t(), "exit 0\n");
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2026-01-05T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(&fx.t().join("hub"), clock.clone()).await;
    let host: HostCfg = toml::from_str(
        "name='vm'\nrex='vm'\nrole='worker'\nkey_ref='op://vault/item/key'\n\
         tailnet='vm.example.ts.net'\naccept=['*']",
    )
    .unwrap();
    let coordinator = Coordinator::load(Deps {
        store: store.clone(),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
        notifier: Arc::new(RecordingNotifier::default()),
        clock,
        hosts: vec![host],
        secrets: Arc::new(Secret),
        net: Arc::new(Net),
        probe: Arc::new(NoProbe),
        apply: None,
        strand_after: Duration::from_secs(1800),
    })
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _stop = fx.start(addr);
    tokio::spawn(coordinator.clone().serve(listener));

    let mut reply = None;
    for _ in 0..support::polls(20) {
        match coordinator.call("vm", HostCall::Doctor).await {
            Err(e) if e.to_string().contains("host vm ") => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            other => {
                reply = Some(other);
                break;
            }
        }
    }
    match reply.expect("the worker connects").unwrap() {
        HostReply::Checks(checks) => assert_eq!(names_and_ok(&checks), DOCTOR),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_slow_doctor_does_not_delay_a_beat_or_a_peek() {
    let fx = Fx::new().await;
    fx.store
        .set_launch_rex(LAUNCH, Some("w1"), "b1")
        .await
        .unwrap();
    fs::write(fx.t().join("rex/screen.b1"), "on screen\n").unwrap();
    let started = fx.t().join("op-started");
    fake_tools(
        &fx.t(),
        &format!("touch '{}'\nsleep 3\n", started.display()),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hub = Arc::new(FakeHub::default());
    let _stop = fx.start(addr);
    let (sock, _) = listener.accept().await.unwrap();
    let (host, framed) = conn::accept(sock, &Keys, &Net).await.unwrap();
    let peer = Arc::new(conn::run_conn(
        framed,
        host,
        fleet_orchestrator::link::auth::Role::Coordinator,
        hub.clone(),
        Caps::default(),
    ));
    hub.wait("first beat", |h| !h.calls("host.beat").is_empty())
        .await;

    let ask = |call: HostCall| {
        let peer = peer.clone();
        async move {
            let v = serde_json::to_value(call).unwrap();
            let method = v["method"].as_str().unwrap().to_owned();
            let params = v.get("params").cloned().unwrap_or(Value::Null);
            let reply = peer.request(&method, params, Duration::from_secs(20)).await;
            serde_json::from_value::<HostReply>(reply.unwrap()).unwrap()
        }
    };
    let doctor = tokio::spawn(ask(HostCall::Doctor));
    for _ in 0..support::polls(10) {
        if started.exists() || doctor.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let beats = hub.calls("host.beat").len();
    let at = LaunchRef {
        run: 7,
        launch_id: LAUNCH.into(),
        launch_n: 1,
    };
    let screen = ask(HostCall::Peek { at, lines: 5 }).await;
    assert!(matches!(screen, HostReply::Screen { .. }), "{screen:?}");
    hub.wait("beats during the doctor", |h| {
        h.calls("host.beat").len() >= beats + 3
    })
    .await;
    assert!(!doctor.is_finished(), "the doctor held up the host");
    assert!(matches!(doctor.await.unwrap(), HostReply::Checks(_)));
}

#[tokio::test]
async fn worker_hello_uses_the_test_link_version() {
    // SAFETY: nextest runs each test in its own process.
    unsafe { std::env::set_var("FLEET_TEST_LINK_VERSION", "7.3") };
    let fx = Fx::new().await;
    let (addr, hub) = hub(FakeHub::default()).await;
    let _stop = fx.start(addr);
    hub.wait("beat", |h| !h.calls("host.beat").is_empty()).await;
    assert_eq!(hub.calls("host.hello")[0]["link"], json!([7, 3]));
    assert_eq!(hub.calls("host.beat")[0]["link"], json!([7, 3]));
}

#[tokio::test]
async fn link_timers_apply_to_the_worker() {
    // SAFETY: nextest runs each test in its own process.
    unsafe { std::env::set_var("FLEET_TEST_LINK_TIMERS", "0.01") };
    let ms = Duration::from_millis;
    assert_eq!(Timers::default().beat, ms(150));
    let mut b = Backoff::without_jitter();
    let delays: Vec<_> = (0..8).map(|_| b.next_delay()).collect();
    assert_eq!(delays, [10, 20, 40, 80, 160, 320, 600, 600].map(ms));
    b.connected(ms(600));
    assert_eq!(b.next_delay(), ms(10));

    // the service redials on that schedule: unscaled, 3 s allow about two tries
    let fx = Fx::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _stop = fx.start(addr);
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..7 {
            drop(listener.accept().await.unwrap());
        }
    })
    .await
    .expect("seven dials within 3 s");
}
