//! Reconciliation against fake-rex with an in-memory Store (the real fleetd and
//! TursoStore arrive with Tasks 5 and 6; the fleetd-level cases run there).

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fleet_orchestrator::Result;
use fleet_orchestrator::clock::{FakeClock, SystemClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::notify::Notifier;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::reconcile::{on_event, run_events, startup};
use fleet_orchestrator::rex::Result as RexResult;
use fleet_orchestrator::rex::*;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, LaunchRow, NewLaunch, NewRun, RunId, Store};
use serde_json::json;
use tempfile::TempDir;

/// The real store, with the helpers the cases below read it through.
struct Db(Arc<TursoStore>);

impl Db {
    async fn state(&self, run: RunId) -> RunState {
        self.0.get_run(run).await.unwrap().state
    }
    async fn launch(&self) -> LaunchRow {
        self.0.latest_launch(1).await.unwrap().unwrap()
    }
    async fn rows(&self, kind: EventKind) -> Vec<fleet_orchestrator::store::EventRow> {
        self.0
            .events_after(0, EventFilter::default(), 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == kind.wire())
            .collect()
    }
    async fn count(&self, kind: EventKind) -> usize {
        self.rows(kind).await.len()
    }
    async fn details(&self, kind: EventKind) -> Vec<String> {
        self.rows(kind)
            .await
            .into_iter()
            .filter_map(|e| e.payload?["detail"].as_str().map(str::to_owned))
            .collect()
    }
}

#[derive(Default)]
struct Rec(Mutex<usize>);
impl Notifier for Rec {
    fn notify(&self, _: &str, _: &str) -> Result<()> {
        *self.0.lock().unwrap() += 1;
        Ok(())
    }
}

/// Delegates to RexCli, but can pretend a block's process exited while it stays listed.
struct Wrap {
    inner: RexCli,
    exited: Vec<String>,
}

#[async_trait]
impl Terminal for Wrap {
    async fn sessions(&self) -> RexResult<Vec<SessionInfo>> {
        self.inner.sessions().await
    }
    async fn whoami(&self) -> RexResult<String> {
        self.inner.whoami().await
    }
    async fn open_window(&self, w: OpenWindow) -> RexResult<WindowRef> {
        self.inner.open_window(w).await
    }
    async fn set_label(&self, s: &str, w: &str, l: &str) -> RexResult<()> {
        self.inner.set_label(s, w, l).await
    }
    async fn close_window(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.close_window(s, w).await
    }
    async fn focus(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.focus(s, w).await
    }
    async fn list_blocks(&self, s: Option<&str>) -> RexResult<Vec<BlockInfo>> {
        self.inner.list_blocks(s).await
    }
    async fn process(&self, s: &str, b: &str) -> RexResult<ProcState> {
        if self.exited.iter().any(|x| x == b) {
            return Ok(ProcState::Exited { code: 0 });
        }
        self.inner.process(s, b).await
    }
    async fn resume_records(&self, s: &str, b: &str) -> RexResult<Vec<ResumeRecord>> {
        self.inner.resume_records(s, b).await
    }
    async fn program_status(&self, s: &str, b: &str) -> RexResult<Vec<ProgramStatus>> {
        self.inner.program_status(s, b).await
    }
    async fn capture(&self, s: &str, b: &str, n: u32) -> RexResult<String> {
        self.inner.capture(s, b, n).await
    }
    async fn cursor(&self, s: &str, b: &str) -> RexResult<Option<(usize, usize)>> {
        self.inner.cursor(s, b).await
    }
    async fn paste(&self, s: &str, b: &str, t: &str) -> RexResult<()> {
        self.inner.paste(s, b, t).await
    }
    async fn key(&self, s: &str, b: &str, k: &str) -> RexResult<()> {
        self.inner.key(s, b, k).await
    }
    async fn events(&self) -> RexResult<tokio::sync::mpsc::Receiver<RexEvent>> {
        self.inner.events().await
    }
}

struct Fx {
    dir: TempDir,
    store: Db,
    rec: Arc<Rec>,
    hub: Arc<Hub>,
}

fn fake_bin() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex")
}

const RUN_DIR: &str = "/state/runs/demo/T-1/work-1";
const LAUNCH: &str = "L-1";

/// Insert a run of `ticket` and drive it to `state`; its launch points at `window`/`block`.
async fn add_run(
    s: &TursoStore,
    ticket: &str,
    run_dir: &str,
    launch: &str,
    window: &str,
    block: &str,
    state: RunState,
) -> RunId {
    let run = s
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "demo".into(),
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
            run_dir: PathBuf::from(run_dir),
            rex_session: Some("S-test".into()),
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    assert!(s.claim_queued(run.id).await.unwrap());
    s.insert_launch(NewLaunch {
        claude_home: None,
        id: launch.into(),
        run_id: run.id,
        account: None,
        runtime: None,
        model: None,
        host: None,
    })
    .await
    .unwrap();
    s.set_launch_rex(launch, Some(window), block).await.unwrap();
    let t = |to, cause| s.transition(run.id, to, cause, None);
    if state != RunState::Spawning {
        t(RunState::Running, Cause::SpawnOk).await.unwrap();
    }
    match state {
        RunState::Spawning | RunState::Running => {}
        RunState::Blocked => {
            t(RunState::Blocked, Cause::Worker).await.unwrap();
        }
        RunState::Review => {
            t(RunState::Review, Cause::Worker).await.unwrap();
        }
        RunState::Closing => {
            t(RunState::Closing, Cause::Close).await.unwrap();
        }
        other => panic!("fixture cannot reach {other:?}"),
    }
    run.id
}

impl Fx {
    /// One run `T-1` in `state` whose launch points at block b1/w1 (alive).
    async fn new(state: RunState) -> Fx {
        let dir = TempDir::new().unwrap();
        for sub in ["resume", "status", "labels", "alive", "exit"] {
            fs::create_dir_all(dir.path().join(sub)).unwrap();
        }
        let s = Arc::new(
            TursoStore::open(&dir.path().join("fleet.db"), Arc::new(SystemClock))
                .await
                .unwrap(),
        );
        s.upsert_project(&Project {
            name: "demo".into(),
            root: PathBuf::from("/tmp/demo"),
        })
        .await
        .unwrap();
        add_run(&s, "T-1", RUN_DIR, LAUNCH, "w1", "b1", state).await;
        let hub = Hub::new(s.clone(), Arc::new(SystemClock));
        let fx = Fx {
            dir,
            store: Db(s),
            rec: Arc::new(Rec::default()),
            hub,
        };
        fx.block(1, "T-1 running x", true);
        fx
    }
    fn p(&self) -> &Path {
        self.dir.path()
    }
    fn cli(&self) -> RexCli {
        RexCli::new(fake_bin())
            .with_env("FAKE_REX_DIR", self.p())
            .with_backoff(Duration::from_millis(50), Duration::from_millis(200))
    }
    fn block(&self, n: u32, label: &str, alive: bool) {
        fs::write(self.p().join(format!("labels/w{n}")), label).unwrap();
        if alive {
            fs::write(self.p().join(format!("alive/b{n}")), "").unwrap();
        }
    }
    fn kill(&self, n: u32) {
        fs::remove_file(self.p().join(format!("alive/b{n}"))).unwrap();
        let _ = fs::remove_file(self.p().join(format!("labels/w{n}")));
    }
    fn record(&self, n: u32, trusted: bool, run: &str, launch: &str) {
        fs::write(
            self.p().join(format!("resume/b{n}.json")),
            json!({"records":[{"owner":{"pid":2,"name":"claude"},"program":"claude","chosen":true,
                "trusted":trusted,"command":["claude"],
                "env":[format!("FLEET_RUN={run}"), format!("FLEET_LAUNCH={launch}")]}]})
            .to_string(),
        )
        .unwrap();
    }
    fn calls(&self) -> String {
        fs::read_to_string(self.p().join("calls.log")).unwrap_or_default()
    }
    fn notifications(&self) -> usize {
        *self.rec.0.lock().unwrap()
    }
    async fn start(&self) -> fleet_orchestrator::reconcile::ReconcileReport {
        self.start_with(&self.cli()).await
    }
    async fn start_with(&self, t: &dyn Terminal) -> fleet_orchestrator::reconcile::ReconcileReport {
        let clock = FakeClock::new(jiff::Timestamp::UNIX_EPOCH);
        startup(&self.hub, &*self.rec, t, &clock).await.unwrap()
    }
    async fn ev(&self, e: RexEvent) {
        on_event(&self.hub, &*self.rec, &self.cli(), e)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn fleetd_restart_reattaches() {
    let fx = Fx::new(RunState::Running).await;
    let r = fx.start().await;
    assert_eq!(r.reattached, vec![1]);
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert_eq!(fx.store.launch().await.block_id.as_deref(), Some("b1"));
    assert!(!fx.calls().contains("window new"));
}

#[tokio::test]
async fn rex_restart_adopts_restored_block() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(7, "T-1 running x", true);
    fx.record(7, true, RUN_DIR, LAUNCH);
    let r = fx.start().await;
    assert_eq!(r.adopted, vec![1]);
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert_eq!(fx.store.launch().await.block_id.as_deref(), Some("b7"));
    assert_eq!(fx.store.launch().await.window_id.as_deref(), Some("w7"));
    assert!(!fx.calls().contains("window new"));
}

#[tokio::test]
async fn untrusted_record_is_stray() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(7, "T-1 running x", true);
    fx.record(7, false, RUN_DIR, LAUNCH);
    let r = fx.start().await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(r.missing, vec![1]);
    assert_eq!(r.strays.len(), 1);
    assert_eq!(r.strays[0].block_id, "b7");
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 1);
    assert_eq!(fx.store.0.get_run(1).await.unwrap().fail_kind, None);
    assert_eq!(fx.store.count(EventKind::Stray).await, 1);
    assert_eq!(fx.store.launch().await.block_id.as_deref(), Some("b1"));
}

#[tokio::test]
async fn tab_gone_without_lookalike_is_relaunchable() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    let r = fx.start().await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(r.missing, vec![1]);
    assert_eq!(
        fx.store.0.get_run(1).await.unwrap().fail_kind.as_deref(),
        Some("process_exited")
    );
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn label_only_is_stray() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(7, "T-1 running x", true);
    let r = fx.start().await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(r.strays.len(), 1);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 1);
    assert_eq!(fx.store.0.get_run(1).await.unwrap().fail_kind, None);
    assert_eq!(fx.store.launch().await.block_id.as_deref(), Some("b1"));
}

#[tokio::test]
async fn record_for_other_launch_is_not_adopted() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(7, "T-1 running x", true);
    fx.record(7, true, RUN_DIR, "L-other");
    fx.start().await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
}

#[tokio::test]
async fn missing_spawning_requeued() {
    let fx = Fx::new(RunState::Spawning).await;
    fx.kill(1);
    let r = fx.start().await;
    assert_eq!(r.missing, vec![1]);
    assert_eq!(fx.store.state(1).await, RunState::Queued);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn two_candidates_needs_owner() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    for n in [7, 8] {
        fx.block(n, "T-1 running x", true);
        fx.record(n, true, RUN_DIR, LAUNCH);
    }
    let r = fx.start().await;
    assert!(r.adopted.is_empty() && r.missing.is_empty());
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert_eq!(fx.store.launch().await.block_id.as_deref(), Some("b1"));
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 1);
}

#[tokio::test]
async fn reconcile_with_rex_down_changes_nothing() {
    let fx = Fx::new(RunState::Running).await;
    fs::write(fx.p().join("down"), "").unwrap();
    let r = fx.start().await;
    assert!(r.deferred);
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
    fs::remove_file(fx.p().join("down")).unwrap();
    let r = fx.start().await;
    assert!(!r.deferred);
    assert_eq!(r.reattached, vec![1]);
}

fn status(state: ProgStatus, msg: &str) -> RexEvent {
    RexEvent::ProgramStatus {
        session: Some("S-test".into()),
        block_id: "b1".into(),
        id: None,
        state,
        kind: Some("question".into()),
        app: None,
        msg: Some(msg.into()),
    }
}

#[tokio::test]
async fn program_status_stored() {
    let fx = Fx::new(RunState::Running).await;
    fx.ev(status(ProgStatus::Working, "w")).await;
    fx.ev(status(ProgStatus::Blocked, "b")).await;
    {
        let r = fx.store.0.get_run(1).await.unwrap();
        assert_eq!(
            (
                r.prog_state.as_deref(),
                r.prog_kind.as_deref(),
                r.prog_msg.as_deref()
            ),
            (Some("blocked"), Some("question"), Some("b"))
        );
    }
    assert_eq!(fx.store.count(EventKind::ProgramStatus).await, 2);
    fx.ev(RexEvent::ProgramStatusRemoved {
        session: None,
        block_id: "b1".into(),
        id: None,
    })
    .await;
    let r = fx.store.0.get_run(1).await.unwrap();
    assert_eq!((r.prog_state, r.prog_kind), (None, None));
}

/// Issue #167 is opencode's: a Claude run takes every record, also one without a kind.
#[tokio::test]
async fn a_claude_run_takes_a_record_without_a_kind() {
    let fx = Fx::new(RunState::Running).await;
    fx.ev(status(ProgStatus::Blocked, "b")).await;
    let mut plain = status(ProgStatus::Blocked, "b");
    if let RexEvent::ProgramStatus { kind, .. } = &mut plain {
        *kind = None;
    }
    fx.ev(plain).await;
    assert_eq!(fx.store.0.get_run(1).await.unwrap().prog_kind, None);
}

#[tokio::test]
async fn fleet_badge_status_event_changes_nothing() {
    let fx = Fx::new(RunState::Running).await;
    let RexEvent::ProgramStatus {
        session, block_id, ..
    } = status(ProgStatus::Blocked, "b")
    else {
        unreachable!()
    };
    fx.ev(RexEvent::ProgramStatus {
        session,
        block_id,
        id: None,
        state: ProgStatus::Error,
        kind: Some("question".into()),
        app: Some("fleet".into()),
        msg: Some("badge".into()),
    })
    .await;
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert!(fx.store.0.get_run(1).await.unwrap().prog_state.is_none());
    assert_eq!(fx.store.count(EventKind::ProgramStatus).await, 0);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn sub_id_status_ignored() {
    let fx = Fx::new(RunState::Running).await;
    let RexEvent::ProgramStatus {
        session,
        block_id,
        state,
        ..
    } = status(ProgStatus::Working, "w")
    else {
        unreachable!()
    };
    fx.ev(RexEvent::ProgramStatus {
        session,
        block_id,
        id: Some("sub".into()),
        state,
        kind: None,
        app: None,
        msg: None,
    })
    .await;
    assert!(fx.store.0.get_run(1).await.unwrap().prog_state.is_none());
}

#[tokio::test]
async fn program_error_raises_needs_owner_once() {
    let fx = Fx::new(RunState::Running).await;
    fx.ev(status(ProgStatus::Error, "boom")).await;
    fx.ev(status(ProgStatus::Error, "boom again")).await;
    assert_eq!(fx.notifications(), 1);
    let p = fx.store.details(EventKind::NeedsOwner).await;
    assert_eq!(p.len(), 1);
    assert!(p[0].starts_with("program_error"), "{p:?}");
    assert_eq!(fx.store.state(1).await, RunState::Running);
}

#[tokio::test]
async fn block_exit_fails_run() {
    let fx = Fx::new(RunState::Running).await;
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(fx.p().join("events.jsonl"))
        .unwrap();
    let l = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","creator_name":"com.superlogical.terminal","name":"child_exited","payload":{"exit_code":1}}}}});
    writeln!(f, "{l}").unwrap();
    let l = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_closed","payload":{"block_id":"b1"}}}});
    writeln!(f, "{l}").unwrap();
    drop(f);
    let clock = FakeClock::new(jiff::Timestamp::UNIX_EPOCH);
    let cli = fx.cli();
    let pump = run_events(&fx.hub, &*fx.rec, &cli, &clock);
    let _ = tokio::time::timeout(Duration::from_secs(3), pump).await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(fx.notifications(), 0);
}

#[tokio::test]
async fn reconcile_eligible_exit_does_not_notify() {
    let fx = Fx::new(RunState::Running).await;
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(fx.p().join("events.jsonl"))
        .unwrap();
    let l = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","creator_name":"com.superlogical.terminal","name":"child_exited","payload":{"exit_code":1}}}}});
    writeln!(f, "{l}").unwrap();
    drop(f);
    let clock = FakeClock::new(jiff::Timestamp::UNIX_EPOCH);
    let cli = fx.cli();
    let pump = run_events(&fx.hub, &*fx.rec, &cli, &clock);
    let _ = tokio::time::timeout(Duration::from_secs(3), pump).await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(
        fx.store.0.get_run(1).await.unwrap().fail_kind.as_deref(),
        Some("process_exited")
    );
    assert_eq!(fx.notifications(), 0);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn exit_after_review_is_ignored() {
    let fx = Fx::new(RunState::Review).await;
    fx.ev(RexEvent::BlockExited {
        session: None,
        block_id: "b1".into(),
        code: 0,
    })
    .await;
    assert_eq!(fx.store.state(1).await, RunState::Review);
}

#[tokio::test]
async fn process_changed_confirms_with_process() {
    let fx = Fx::new(RunState::Running).await;
    let e = || RexEvent::ProcessChanged {
        session: Some("S-test".into()),
        block_id: "b1".into(),
    };
    fx.ev(e()).await;
    assert_eq!(fx.store.state(1).await, RunState::Running);
    fs::write(fx.p().join("down"), "").unwrap();
    fx.ev(e()).await;
    assert_eq!(
        fx.store.state(1).await,
        RunState::Running,
        "unreachable waits"
    );
    fs::remove_file(fx.p().join("down")).unwrap();
    fs::remove_file(fx.p().join("alive/b1")).unwrap();
    fx.ev(e()).await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn window_closed_fails_run() {
    let fx = Fx::new(RunState::Blocked).await;
    fx.ev(RexEvent::WindowClosed {
        session: None,
        window_id: "w1".into(),
    })
    .await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
}

#[tokio::test]
async fn closing_or_review_tab_gone_leaves_the_run_to_its_close_flow() {
    for st in [RunState::Closing, RunState::Review] {
        let fx = Fx::new(st).await;
        fx.ev(RexEvent::BlockClosed {
            session: None,
            block_id: "b1".into(),
        })
        .await;
        fx.ev(RexEvent::WindowClosed {
            session: None,
            window_id: "w1".into(),
        })
        .await;
        fx.ev(RexEvent::BlockExited {
            session: None,
            block_id: "b1".into(),
            code: 0,
        })
        .await;
        // F7: a closing run is logged only; the close flow books and closes it
        let end = st;
        assert_eq!(fx.store.state(1).await, end);
        // startup, tab gone
        fx.kill(1);
        fx.start().await;
        assert_eq!(fx.store.state(1).await, end);
        // startup, block listed but process exited
        let fx = Fx::new(st).await;
        let w = Wrap {
            inner: fx.cli(),
            exited: vec!["b1".into()],
        };
        let r = fx.start_with(&w).await;
        assert_eq!(fx.store.state(1).await, end);
        assert!(r.strays.is_empty());
        assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
        assert_eq!(fx.notifications(), 0);
    }
}

#[tokio::test]
async fn own_block_exited_at_restart_is_process_exited() {
    let fx = Fx::new(RunState::Running).await;
    let w = Wrap {
        inner: fx.cli(),
        exited: vec!["b1".into()],
    };
    let r = fx.start_with(&w).await;
    assert_eq!(fx.store.state(1).await, RunState::Failed);
    assert!(r.strays.is_empty());
    assert_eq!(fx.store.count(EventKind::Stray).await, 0);
    assert_eq!(
        fx.store.0.get_run(1).await.unwrap().fail_kind.as_deref(),
        Some("process_exited"),
        "liveness relaunches it, capped"
    );
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn unreachable_mid_reconcile_changes_nothing() {
    // resume_records succeed, process says unreachable: nothing may be applied.
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(2, "T-2 running y", true);
    add_run(
        &fx.store.0,
        "T-2",
        "/state/runs/demo/T-2/work-1",
        "L-2",
        "w2",
        "b2",
        RunState::Running,
    )
    .await;
    // b2 alive; make `process` unreachable only for b2 via the down file after list.
    struct DownOnProcess(RexCli);
    #[async_trait]
    impl Terminal for DownOnProcess {
        async fn sessions(&self) -> RexResult<Vec<SessionInfo>> {
            self.0.sessions().await
        }
        async fn whoami(&self) -> RexResult<String> {
            self.0.whoami().await
        }
        async fn open_window(&self, w: OpenWindow) -> RexResult<WindowRef> {
            self.0.open_window(w).await
        }
        async fn set_label(&self, s: &str, w: &str, l: &str) -> RexResult<()> {
            self.0.set_label(s, w, l).await
        }
        async fn close_window(&self, s: &str, w: &str) -> RexResult<()> {
            self.0.close_window(s, w).await
        }
        async fn focus(&self, s: &str, w: &str) -> RexResult<()> {
            self.0.focus(s, w).await
        }
        async fn list_blocks(&self, s: Option<&str>) -> RexResult<Vec<BlockInfo>> {
            self.0.list_blocks(s).await
        }
        async fn process(&self, _: &str, _: &str) -> RexResult<ProcState> {
            Err(RexError::Unreachable("down".into()))
        }
        async fn resume_records(&self, s: &str, b: &str) -> RexResult<Vec<ResumeRecord>> {
            self.0.resume_records(s, b).await
        }
        async fn program_status(&self, s: &str, b: &str) -> RexResult<Vec<ProgramStatus>> {
            self.0.program_status(s, b).await
        }
        async fn capture(&self, s: &str, b: &str, n: u32) -> RexResult<String> {
            self.0.capture(s, b, n).await
        }
        async fn cursor(&self, s: &str, b: &str) -> RexResult<Option<(usize, usize)>> {
            self.0.cursor(s, b).await
        }
        async fn paste(&self, s: &str, b: &str, t: &str) -> RexResult<()> {
            self.0.paste(s, b, t).await
        }
        async fn key(&self, s: &str, b: &str, k: &str) -> RexResult<()> {
            self.0.key(s, b, k).await
        }
        async fn events(&self) -> RexResult<tokio::sync::mpsc::Receiver<RexEvent>> {
            self.0.events().await
        }
    }
    let t = DownOnProcess(fx.cli());
    let r = fx.start_with(&t).await;
    assert!(r.deferred);
    assert_eq!(
        fx.store.state(1).await,
        RunState::Running,
        "run 1 (tab gone) untouched"
    );
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}

#[tokio::test]
async fn repeated_startup_dedupes_stray_and_ambiguous() {
    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    for n in [7, 8] {
        fx.block(n, "T-1 running x", true);
        fx.record(n, true, RUN_DIR, LAUNCH);
    }
    fx.start().await;
    let r = fx.start().await;
    assert!(r.strays.is_empty(), "ambiguous candidates are not strays");
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 1);
    assert_eq!(fx.store.count(EventKind::Stray).await, 0);

    let fx = Fx::new(RunState::Running).await;
    fx.kill(1);
    fx.block(7, "T-1 running x", true);
    fx.start().await;
    fx.start().await;
    assert_eq!(fx.store.count(EventKind::Stray).await, 1);
}

#[tokio::test]
async fn stray_links_to_newest_attempt() {
    let fx = Fx::new(RunState::Running).await;
    for to in [RunState::Closing, RunState::Closed] {
        fx.store
            .0
            .transition(1, to, Cause::Close, None)
            .await
            .unwrap();
    }
    let second = add_run(
        &fx.store.0,
        "T-1",
        "/state/runs/demo/T-1/work-2",
        "L-1b",
        "w9",
        "b9",
        RunState::Review,
    )
    .await;
    assert_eq!(second, 2);
    fx.block(7, "T-1 relaunched", true);
    fx.start().await;
    let rows = fx.store.rows(EventKind::Stray).await;
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|e| e.run_id == Some(2)), "{rows:?}");
}

#[tokio::test]
async fn spawning_with_a_running_block_becomes_running() {
    let fx = Fx::new(RunState::Spawning).await;
    fx.store.0.meta_set("login_retry:1", "1:60").await.unwrap();
    let r = fx.start().await;
    assert_eq!(r.reattached, vec![1]);
    assert_eq!(fx.store.state(1).await, RunState::Running);
    assert!(
        fx.store
            .0
            .meta_get("login_retry:1")
            .await
            .unwrap()
            .is_none()
    );
}

/// A run `ticket` in `spawning` whose launch never got a block (fleetd died after the window
/// opened, before it recorded it).
async fn add_unlinked_spawning(s: &TursoStore, ticket: &str) -> RunId {
    let run = s
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "demo".into(),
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
            run_dir: PathBuf::from(format!("/state/runs/demo/{ticket}/work-1")),
            rex_session: Some("S-test".into()),
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    assert!(s.claim_queued(run.id).await.unwrap());
    s.insert_launch(NewLaunch {
        claude_home: None,
        id: format!("L-{ticket}"),
        run_id: run.id,
        account: None,
        runtime: None,
        model: None,
        host: None,
    })
    .await
    .unwrap();
    run.id
}

#[tokio::test]
async fn spawning_without_a_block_but_a_labelled_tab_needs_the_owner_not_a_second_tab() {
    let fx = Fx::new(RunState::Running).await;
    let id = add_unlinked_spawning(&fx.store.0, "T-2").await;
    // the tab the cut-off spawn opened: labelled with the ticket, no resume record yet
    fx.block(2, "T-2 spawning thing", true);
    let r = fx.start().await;
    assert_ne!(
        fx.store.state(id).await,
        RunState::Queued,
        "would open a second tab"
    );
    assert_eq!(fx.store.state(id).await, RunState::Failed);
    assert_eq!(r.missing, vec![id]);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 1);
    assert!(fx.store.details(EventKind::NeedsOwner).await[0].contains("spawn_interrupted"));
    // the tab is accounted for: not also reported as a stray
    assert_eq!(fx.store.count(EventKind::Stray).await, 0);
    assert_eq!(fx.store.state(1).await, RunState::Running);
}

#[tokio::test]
async fn spawning_without_a_block_and_no_tab_is_requeued() {
    let fx = Fx::new(RunState::Running).await;
    let id = add_unlinked_spawning(&fx.store.0, "T-2").await;
    let r = fx.start().await;
    assert_eq!(r.missing, vec![id]);
    assert_eq!(fx.store.state(id).await, RunState::Queued);
    assert_eq!(fx.store.count(EventKind::NeedsOwner).await, 0);
}
