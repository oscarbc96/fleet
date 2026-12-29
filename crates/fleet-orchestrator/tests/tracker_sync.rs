//! Tracker sync in fleetd: mirror, NEW_ISSUE, TICKET_CLOSED, backoff and the shared
//! 1Password alert. Real store in a temp dir, fake clock, fake trackers, no network.
mod fake_store;
mod support;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::checks::{Runner, TokenStep};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, TrackerBackend, TrackerCfg};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::secrets::{LockSink, SecretError, SecretSource};
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewRun, RunRow, Store};
use fleet_orchestrator::tracker::sync::{OpLockAlert, RealOpener, SyncRunner};
use fleet_orchestrator::tracker::{
    Changed, Cursor, FakeTracker, NewTicket, Ticket, TicketState, Tracker, TrackerError,
    TrackerOpener,
};

fn ticket(id: &str, state: TicketState) -> Ticket {
    Ticket {
        id: id.into(),
        title: format!("title {id}"),
        state,
        labels: vec![],
        body: String::new(),
        url: format!("https://example.test/{id}"),
        updated_at: None,
    }
}

/// Hands out one `FakeTracker` per project root (by directory name); can be locked.
#[derive(Default)]
struct Opener {
    trackers: Mutex<HashMap<String, Arc<FakeTracker>>>,
    locked: AtomicBool,
    /// `op` is not on the PATH.
    missing: AtomicBool,
    /// Only this project's root is locked (a local or cached project needs no `op`).
    lock_only: Mutex<Option<String>>,
    opens: AtomicUsize,
    invalidated: Mutex<Vec<PathBuf>>,
}

impl Opener {
    fn tracker(&self, project: &str) -> Arc<FakeTracker> {
        self.trackers
            .lock()
            .unwrap()
            .entry(project.to_string())
            .or_insert_with(|| Arc::new(FakeTracker::with(vec![])))
            .clone()
    }
}

#[async_trait]
impl TrackerOpener for Opener {
    async fn open(&self, _: &TrackerCfg, root: &Path) -> Result<Arc<dyn Tracker>, TrackerError> {
        self.opens.fetch_add(1, SeqCst);
        let name = root.file_name().unwrap().to_string_lossy().into_owned();
        if self.locked.load(SeqCst) || self.lock_only.lock().unwrap().as_deref() == Some(&name) {
            return Err(TrackerError::Locked);
        }
        if self.missing.load(SeqCst) {
            return Err(TrackerError::OpMissing);
        }
        Ok(self.tracker(&name))
    }

    fn invalidate(&self, root: &Path) {
        self.invalidated.lock().unwrap().push(root.to_path_buf());
    }
}

struct Fx {
    _dir: tempfile::TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    opener: Opener,
    runner: SyncRunner,
    alert: Arc<OpLockAlert>,
}

impl Fx {
    async fn new(projects: &[&str]) -> Fx {
        Fx::with(projects, |_| {}).await
    }

    async fn with(projects: &[&str], edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = tempfile::TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state");
        let state_s = state.display().to_string();
        let home = t.join("home").display().to_string();
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
        let bin = t.join("bin/fleet").display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
            "HOME" => Some(home.clone()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BIN" => Some(bin.clone()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        cfg.tracker.poll = Duration::from_secs(60);
        edit(&mut cfg);
        let clock = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        for p in projects {
            let root = t.join(p);
            std::fs::create_dir_all(&root).unwrap();
            store
                .upsert_project(&Project {
                    name: (*p).into(),
                    root,
                })
                .await
                .unwrap();
        }
        let notifier = Arc::new(RecordingNotifier::default());
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(RexCli::new(t.join("no-rex"))),
            notifier,
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        let alert = Arc::new(OpLockAlert::from_ctx(&ctx));
        Fx {
            _dir: dir,
            ctx,
            store,
            clock,
            opener: Opener::default(),
            runner: SyncRunner::new(alert.clone()),
            alert,
        }
    }

    fn now(&self) -> i64 {
        use fleet_orchestrator::clock::Clock;
        self.clock.now().as_second()
    }

    fn advance(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
    }

    async fn pass(&self) -> fleet_orchestrator::tracker::sync::SyncReport {
        let rep = self
            .runner
            .pass(&self.ctx, &self.opener, Some(true), None)
            .await
            .unwrap();
        self.alert.flush().await;
        rep
    }

    async fn events(&self, kind: &str) -> Vec<fleet_orchestrator::store::EventRow> {
        fake_store::all_events(&self.store)
            .await
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }

    async fn open_run(&self, project: &str, ticket: &str) -> i64 {
        self.store
            .insert_run(NewRun {
                requires: Vec::new(),
                project: project.into(),
                ticket: ticket.into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: config::ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: PathBuf::from("/nonexistent/run"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap()
            .id
    }
}

#[tokio::test]
async fn new_ready_ticket_raises_new_issue_once() {
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::Ready));
    tr.push_change(ticket("GH-2", TicketState::Todo));
    let rep = fx.pass().await;
    assert_eq!(rep.synced, ["demo"]);
    assert_eq!(rep.new_issues, ["GH-1"]);
    let evs = fx.events("NEW_ISSUE").await;
    assert_eq!(evs.len(), 1);
    assert!(evs[0].judgment);
    assert_eq!(
        evs[0].payload.as_ref().unwrap()["detail"],
        "GH-1 title GH-1"
    );
    let mirror = fx.store.list_mirror("demo", None).await.unwrap();
    assert_eq!(mirror.len(), 2);

    // the ticket changes again: still the one event
    let mut t = ticket("GH-1", TicketState::Ready);
    t.title = "renamed".into();
    tr.push_change(t);
    fx.advance(61);
    assert!(fx.pass().await.new_issues.is_empty());
    assert_eq!(fx.events("NEW_ISSUE").await.len(), 1);
}

#[tokio::test]
async fn new_issue_once_across_restart_and_full_sync() {
    let fx = Fx::new(&["demo"]).await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    assert_eq!(fx.pass().await.new_issues, ["GH-1"]);

    // a restarted daemon: new runner; `--full`: cursor cleared
    let runner = SyncRunner::new(fx.alert.clone());
    runner.reset(&fx.ctx, "demo").await.unwrap();
    let row = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert!(row.cursor.is_none() && row.etag.is_none());
    let rep = runner
        .pass(&fx.ctx, &fx.opener, Some(true), Some("demo"))
        .await
        .unwrap();
    assert_eq!(rep.synced, ["demo"]);
    assert!(rep.new_issues.is_empty());
    assert_eq!(fx.events("NEW_ISSUE").await.len(), 1);
}

#[tokio::test]
async fn ticket_with_open_run_no_new_issue() {
    let fx = Fx::new(&["demo"]).await;
    fx.open_run("demo", "GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    assert!(fx.pass().await.new_issues.is_empty());
    assert!(fx.events("NEW_ISSUE").await.is_empty());
    assert!(fx.held_issues().await.is_empty());
}

#[tokio::test]
async fn auto_start_enabled_suppresses_new_issue() {
    let fx = Fx::with(&["demo"], |c| c.auto_start.enabled = true).await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    let rep = fx.pass().await;
    assert_eq!(rep.synced, ["demo"]);
    assert!(rep.new_issues.is_empty());
    assert!(fx.events("NEW_ISSUE").await.is_empty());
}

#[tokio::test]
async fn closed_under_live_run_emits_ticket_closed() {
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::InProgress));
    tr.push_change(ticket("GH-2", TicketState::InProgress));
    let run = fx.open_run("demo", "GH-1").await;
    fx.pass().await;

    tr.push_change(ticket("GH-1", TicketState::Done));
    tr.push_change(ticket("GH-2", TicketState::Cancelled));
    fx.advance(61);
    let rep = fx.pass().await;
    assert_eq!(rep.closed, ["GH-1"], "GH-2 has no run");
    let evs = fx.events("TICKET_CLOSED").await;
    assert_eq!(evs.len(), 1);
    assert!(evs[0].judgment);
    assert_eq!(
        evs[0].payload.as_ref().unwrap()["detail"],
        "GH-1 done on tracker; run queued left running"
    );
    assert_eq!(fx.store.get_run(run).await.unwrap().state, RunState::Queued);

    // seen again with no change: no second event
    fx.advance(61);
    tr.push_change(ticket("GH-1", TicketState::Done));
    assert!(fx.pass().await.closed.is_empty());
}

#[tokio::test]
async fn not_modified_only_stamps() {
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::Todo));
    fx.pass().await;
    let before = fx.store.get_sync("demo").await.unwrap().unwrap();
    fx.advance(61);
    tr.not_modified_next();
    let rep = fx.pass().await;
    assert_eq!(rep.synced, ["demo"]);
    let after = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert_eq!(after.cursor, before.cursor);
    assert_eq!(after.last_ok, Some(fx.now()));
    assert_eq!(after.next_at, Some(fx.now() + 60));
    assert!(
        fx.events("tracker_sync").await.len() == 1,
        "only the first pass"
    );
}

#[tokio::test]
async fn rate_limit_sets_next_at() {
    let fx = Fx::new(&["demo"]).await;
    let retry_at = fx.now() + 500;
    fx.opener
        .tracker("demo")
        .fail_next(TrackerError::RateLimited { retry_at });
    let rep = fx.pass().await;
    assert!(rep.synced.is_empty());
    let row = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert_eq!(row.next_at, Some(retry_at));
    assert!(row.last_err.is_some());
    fx.advance(300);
    assert_eq!(fx.pass().await.skipped[0].1, "not due");
    fx.advance(201);
    assert_eq!(fx.pass().await.synced, ["demo"]);
}

#[tokio::test]
async fn error_backs_off_exponentially() {
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    let mut waits = vec![];
    for _ in 0..7 {
        tr.fail_next(TrackerError::Other("boom".into()));
        let rep = fx.pass().await;
        assert!(rep.skipped[0].1.contains("boom"));
        let row = fx.store.get_sync("demo").await.unwrap().unwrap();
        waits.push(row.next_at.unwrap() - fx.now());
        fx.advance(row.next_at.unwrap() as u64 - fx.now() as u64);
    }
    // poll 60 s doubling per failure, capped at 30 minutes
    assert_eq!(waits, [120, 240, 480, 960, 1800, 1800, 1800]);
    let row = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert_eq!(row.failures, 7);
    assert_eq!(row.last_err.as_deref(), Some("boom"));
    // a success resets it
    assert_eq!(fx.pass().await.synced, ["demo"]);
    let row = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert_eq!((row.failures, row.last_err), (0, None));
}

#[tokio::test]
async fn offline_skips_everything() {
    let fx = Fx::new(&["a", "b"]).await;
    let rep = fx
        .runner
        .pass(&fx.ctx, &fx.opener, Some(false), None)
        .await
        .unwrap();
    assert!(rep.synced.is_empty());
    assert_eq!(rep.skipped.len(), 2);
    assert!(rep.skipped.iter().all(|(_, r)| r == "offline"));
    assert_eq!(fx.opener.opens.load(SeqCst), 0);
    assert!(fx.store.get_sync("a").await.unwrap().is_none());
}

#[tokio::test]
async fn op_locked_alerts_once_across_projects() {
    let fx = Fx::new(&["a", "b", "c"]).await;
    fx.opener.locked.store(true, SeqCst);
    let rep = fx.pass().await;
    assert!(rep.synced.is_empty());
    assert_eq!(rep.skipped.len(), 3);
    assert_eq!(fx.opener.opens.load(SeqCst), 1, "later projects wait");
    fx.advance(61);
    fx.pass().await;
    let owner = fake_store::events(&fx.store).await;
    assert_eq!(owner.len(), 1);
    assert!(
        owner[0].payload.as_ref().unwrap()["detail"]
            .as_str()
            .unwrap()
            .starts_with("op_locked: 1Password locked: tracker sync paused")
    );
    assert_eq!(
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn op_unlock_resumes_and_clears() {
    let fx = Fx::new(&["a", "b"]).await;
    fx.opener.locked.store(true, SeqCst);
    fx.pass().await;
    let row = fx.store.get_sync("a").await.unwrap().unwrap();
    assert_eq!(row.last_err.as_deref(), Some("1Password locked"));
    assert_eq!(row.next_at, None, "retried on the next tick");
    let row_b = fx.store.get_sync("b").await.unwrap().unwrap();
    assert_eq!(
        row_b.last_err.as_deref(),
        Some("1Password locked"),
        "skipped after the lock"
    );
    fx.opener.locked.store(false, SeqCst);
    let rep = fx.pass().await;
    assert_eq!(rep.synced, ["a", "b"]);
    // syncing alone is no proof that 1Password answered
    assert_eq!(
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
    // `op` answered: the secrets layer says so
    let sink: Arc<dyn LockSink> = Arc::new(fx.alert.clone());
    sink.op_unlocked();
    until(|| async {
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref()
            == Some("")
    })
    .await;
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
    // the next lock reaches the owner again
    fx.opener.locked.store(true, SeqCst);
    fx.advance(61);
    fx.pass().await;
    assert_eq!(fake_store::events(&fx.store).await.len(), 2);
}

#[tokio::test]
async fn local_project_success_never_clears_the_lock_alert() {
    // `a` needs no `op` and syncs; `b` is locked. Order is by name.
    let fx = Fx::new(&["a", "b"]).await;
    *fx.opener.lock_only.lock().unwrap() = Some("b".into());
    for _ in 0..3 {
        let rep = fx.pass().await;
        assert!(rep.synced.contains(&"a".to_string()) || rep.skipped[0].1 == "not due");
        fx.advance(61);
    }
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
    assert_eq!(
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn poll_interval_respected() {
    let fx = Fx::new(&["demo"]).await;
    assert_eq!(fx.pass().await.synced, ["demo"]);
    fx.advance(30);
    let rep = fx.pass().await;
    assert!(rep.synced.is_empty());
    assert_eq!(rep.skipped, [("demo".to_string(), "not due".to_string())]);
    fx.advance(30);
    assert_eq!(fx.pass().await.synced, ["demo"]);
    // force ignores the interval
    let rep = fx
        .runner
        .pass(&fx.ctx, &fx.opener, Some(true), Some("demo"))
        .await
        .unwrap();
    assert_eq!(rep.synced, ["demo"]);
}

#[tokio::test]
async fn auth_error_reresolves_token_next_pass() {
    let fx = Fx::new(&["demo"]).await;
    fx.opener
        .tracker("demo")
        .fail_next(TrackerError::Auth("bad token".into()));
    let rep = fx.pass().await;
    assert!(rep.skipped[0].1.contains("auth failed"));
    let inv = fx.opener.invalidated.lock().unwrap().clone();
    assert_eq!(inv.len(), 1);
    assert!(inv[0].ends_with("demo"));
    fx.advance(121);
    assert_eq!(fx.pass().await.synced, ["demo"]);
    assert_eq!(
        fx.opener.opens.load(SeqCst),
        2,
        "opened again after the error"
    );
}

async fn until<F, Fut>(mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..support::polls(10) {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

#[tokio::test]
async fn op_locked_from_checks_and_tracker_alerts_once() {
    let fx = Fx::new(&["a"]).await;
    let sink: Arc<dyn LockSink> = Arc::new(fx.alert.clone());
    sink.op_locked();
    sink.op_locked();
    until(|| async { fake_store::events(&fx.store).await.len() == 1 }).await;
    fx.opener.locked.store(true, SeqCst);
    fx.pass().await;
    sink.op_locked();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
}

#[tokio::test]
async fn op_unlocked_clears_alert() {
    let fx = Fx::new(&[]).await;
    let sink: Arc<dyn LockSink> = Arc::new(fx.alert.clone());
    sink.op_locked();
    until(|| async {
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref()
            == Some("1")
    })
    .await;
    sink.op_unlocked();
    until(|| async {
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref()
            == Some("")
    })
    .await;
    assert!(!fx.store.was_notified(0, "op_locked").await.unwrap());
}

#[tokio::test]
async fn disabled_without_a_token_does_not_clear_alert() {
    let fx = Fx::new(&[]).await;
    // SAFETY: nextest runs each test in its own process, before any other thread reads it.
    unsafe {
        std::env::remove_var("FLEET_GITHUB_TOKEN");
        std::env::set_var("FLEET_GH_BIN", "/nonexistent/gh");
    }
    let runner = Runner::new().with_lock_sink(Arc::new(fx.alert.clone()));
    fx.alert.raise().await.unwrap();
    let mut cfg = config::embedded_default().unwrap();
    cfg.github.token = None;
    assert!(matches!(
        runner.token_step(&cfg, 0).await,
        TokenStep::Disabled
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn bad_reference_decided_locally_does_not_clear_alert() {
    let fx = Fx::new(&[]).await;
    // SAFETY: nextest runs each test in its own process, before any other thread reads it.
    unsafe { std::env::remove_var("FLEET_GITHUB_TOKEN") };
    let runner = Runner::new().with_lock_sink(Arc::new(fx.alert.clone()));
    fx.alert.raise().await.unwrap();
    let mut cfg = config::embedded_default().unwrap();
    cfg.github.token = Some("not-a-reference".into());
    assert!(matches!(
        runner.token_step(&cfg, 0).await,
        TokenStep::Retry { .. }
    ));
    fx.alert.flush().await;
    assert_eq!(
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn op_error_that_is_not_a_lock_clears_alert() {
    let fx = Fx::new(&[]).await;
    let op = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/op");
    let opdir = fx._dir.path().join("op");
    std::fs::create_dir_all(opdir.join("items")).unwrap();
    // SAFETY: nextest runs each test in its own process, before any other thread reads it.
    unsafe {
        std::env::remove_var("FLEET_GITHUB_TOKEN");
        std::env::set_var("FLEET_OP_BIN", &op);
        std::env::set_var("FAKE_OP_DIR", &opdir);
    }
    let runner = Runner::new().with_lock_sink(Arc::new(fx.alert.clone()));
    fx.alert.raise().await.unwrap();
    let mut cfg = config::embedded_default().unwrap();
    cfg.github.token = Some("op://vault/item/field".into());
    // `op` runs and says "isn't an item": it answered, so it is not locked
    assert!(matches!(
        runner.token_step(&cfg, 0).await,
        TokenStep::Retry { .. }
    ));
    until(|| async {
        fx.store
            .meta_get("tracker.op_locked")
            .await
            .unwrap()
            .as_deref()
            == Some("")
    })
    .await;
}

struct Source {
    reads: AtomicUsize,
    invalidated: Mutex<Vec<String>>,
}

impl SecretSource for Source {
    fn read(&self, _: &str) -> Result<String, SecretError> {
        self.reads.fetch_add(1, SeqCst);
        Ok("tok".into())
    }
    fn invalidate(&self, reference: &str) {
        self.invalidated.lock().unwrap().push(reference.into());
    }
}

#[tokio::test]
async fn real_opener_caches_per_root_and_invalidates() {
    // SAFETY: nextest runs each test in its own process, before any other thread reads it.
    unsafe { std::env::remove_var("FLEET_GITHUB_TOKEN") };
    let src = Arc::new(Source {
        reads: AtomicUsize::new(0),
        invalidated: Mutex::new(vec![]),
    });
    let opener = RealOpener::new(src.clone()).with_github_ref(Some("op://v/i/gh".into()));
    let mut cfg = config::embedded_default().unwrap().tracker;
    cfg.backend = TrackerBackend::Github;
    cfg.repo = "example-org/demo".into();
    let root = Path::new("/nonexistent/demo");
    let a = opener.open(&cfg, root).await.unwrap();
    let b = opener.open(&cfg, root).await.unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(src.reads.load(SeqCst), 1, "falls back to github.token");
    opener.invalidate(root);
    assert_eq!(*src.invalidated.lock().unwrap(), ["op://v/i/gh"]);
    let c = opener.open(&cfg, root).await.unwrap();
    assert!(!Arc::ptr_eq(&a, &c));
    assert_eq!(src.reads.load(SeqCst), 2);

    // a config change rebuilds, and the tracker's own token wins
    let mut cfg2 = cfg.clone();
    cfg2.auth.token = "op://v/i/own".into();
    let d = opener.open(&cfg2, root).await.unwrap();
    assert!(!Arc::ptr_eq(&c, &d));
    opener.invalidate_all();
    assert_eq!(
        src.invalidated.lock().unwrap().last().unwrap(),
        "op://v/i/own"
    );
}

#[tokio::test]
async fn cursor_from_another_backend_forces_a_full_sync() {
    // A-I6: a cursor stored by the local backend means nothing to the one that replaced it
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::Ready));
    fx.store
        .put_sync(fleet_orchestrator::store::SyncRow {
            project: "demo".into(),
            cursor: Some("local:999".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(fx.pass().await.new_issues, ["GH-1"]);
    let row = fx.store.get_sync("demo").await.unwrap().unwrap();
    assert_eq!(row.cursor.as_deref(), Some("github:1"));
    // the matching cursor is used as before
    fx.advance(61);
    tr.push_change(ticket("GH-2", TicketState::Ready));
    assert_eq!(fx.pass().await.new_issues, ["GH-2"]);
}

#[tokio::test]
async fn sync_seeing_a_ticket_not_ready_clears_its_auto_start_stamp() {
    let fx = Fx::new(&["demo"]).await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    fx.store
        .meta_set("autostarted.demo.GH-1", "10:abc")
        .await
        .unwrap();
    // still ready: the stamp stays
    fx.advance(61);
    tr.push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    assert!(
        fx.store
            .meta_get("autostarted.demo.GH-1")
            .await
            .unwrap()
            .is_some()
    );
    // closed, seen by sync only
    fx.advance(61);
    tr.push_change(ticket("GH-1", TicketState::Done));
    fx.pass().await;
    assert_eq!(
        fx.store.meta_get("autostarted.demo.GH-1").await.unwrap(),
        None
    );
}

const MISSING: &str = "`op` is not on fleetd's PATH";

async fn meta(fx: &Fx, key: &str) -> Option<String> {
    fx.store.meta_get(key).await.unwrap()
}

#[tokio::test]
async fn a_missing_op_alerts_once_and_clears_when_op_answers() {
    let fx = Fx::new(&["a", "b"]).await;
    fx.opener.missing.store(true, SeqCst);
    let rep = fx.pass().await;
    assert_eq!(rep.skipped.len(), 2);
    assert!(rep.skipped.iter().all(|(_, why)| why == MISSING), "{rep:?}");
    assert_eq!(fx.opener.opens.load(SeqCst), 1, "later projects wait");
    let row = fx.store.get_sync("a").await.unwrap().unwrap();
    assert_eq!(row.last_err.as_deref(), Some(MISSING));
    assert_eq!(row.next_at, None, "retried on the next tick");
    fx.advance(61);
    fx.pass().await;
    let owner = fake_store::events(&fx.store).await;
    assert_eq!(owner.len(), 1);
    let detail = owner[0].payload.as_ref().unwrap()["detail"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        detail.starts_with(&format!("op_missing: {MISSING}")),
        "{detail}"
    );
    assert!(!detail.contains("locked"), "{detail}");
    assert_eq!(meta(&fx, "tracker.op_locked").await, None);
    // `op` answered
    fx.opener.missing.store(false, SeqCst);
    let sink: Arc<dyn LockSink> = Arc::new(fx.alert.clone());
    sink.op_unlocked();
    fx.alert.flush().await;
    assert_eq!(meta(&fx, "tracker.op_missing").await.as_deref(), Some(""));
    assert!(!fx.store.was_notified(0, "op_missing").await.unwrap());
    // the next time reaches the owner again
    fx.opener.missing.store(true, SeqCst);
    fx.advance(61);
    fx.pass().await;
    assert_eq!(fake_store::events(&fx.store).await.len(), 2);
}

#[tokio::test]
async fn checks_polls_with_a_missing_op_alert_once() {
    let fx = Fx::new(&[]).await;
    // SAFETY: nextest runs each test in its own process, before any other thread reads it.
    unsafe {
        std::env::remove_var("FLEET_GITHUB_TOKEN");
        std::env::set_var("FLEET_OP_BIN", "/nonexistent/op");
    }
    let runner = Runner::new().with_lock_sink(Arc::new(fx.alert.clone()));
    let mut cfg = config::embedded_default().unwrap();
    cfg.github.token = Some("op://vault/item/field".into());
    for now in [0, 100, 200] {
        let step = runner.token_step(&cfg, now).await;
        assert!(matches!(step, TokenStep::OpMissing { .. }), "{step:?}");
    }
    fx.alert.flush().await;
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
}

#[tokio::test]
async fn a_lock_means_op_is_there_again() {
    let fx = Fx::new(&[]).await;
    let sink: Arc<dyn LockSink> = Arc::new(fx.alert.clone());
    sink.op_missing();
    sink.op_locked();
    fx.alert.flush().await;
    assert_eq!(meta(&fx, "tracker.op_missing").await.as_deref(), Some(""));
    assert_eq!(meta(&fx, "tracker.op_locked").await.as_deref(), Some("1"));
}

/// The tracker a spawn reads: `get` parks until the test answers it, so a sync runs inside
/// the spawn.
#[derive(Default)]
struct HeldRead {
    entered: tokio::sync::Notify,
    answer: tokio::sync::Notify,
    fail: AtomicBool,
}

struct HeldOpener(Arc<HeldRead>);

#[async_trait]
impl TrackerOpener for HeldOpener {
    async fn open(&self, _: &TrackerCfg, _: &Path) -> Result<Arc<dyn Tracker>, TrackerError> {
        Ok(self.0.clone())
    }

    fn invalidate(&self, _: &Path) {}
}

#[async_trait]
impl Tracker for HeldRead {
    fn backend(&self) -> TrackerBackend {
        TrackerBackend::Github
    }

    async fn list_changed(&self, _: &Cursor) -> Result<Changed, TrackerError> {
        unimplemented!()
    }

    async fn list(&self, _: Option<TicketState>) -> Result<Vec<Ticket>, TrackerError> {
        unimplemented!()
    }

    async fn get(&self, id: &str) -> Result<Ticket, TrackerError> {
        self.entered.notify_one();
        self.answer.notified().await;
        if self.fail.load(SeqCst) {
            return Err(TrackerError::Locked);
        }
        Ok(ticket(id, TicketState::Ready))
    }

    async fn set_state(&self, _: &str, _: TicketState) -> Result<(), TrackerError> {
        unimplemented!()
    }

    async fn comment(&self, _: &str, _: &str) -> Result<(), TrackerError> {
        unimplemented!()
    }

    async fn create(&self, _: NewTicket) -> Result<Ticket, TrackerError> {
        unimplemented!()
    }

    async fn link_pr(&self, _: &str, _: &str) -> Result<(), TrackerError> {
        unimplemented!()
    }

    fn url(&self, _: &str) -> String {
        unimplemented!()
    }
}

type Spawning = tokio::task::JoinHandle<fleet_orchestrator::Result<RunRow>>;

impl Fx {
    /// A spawn of `ticket` in `demo`, parked between its registration and its run row.
    async fn held_spawn(&self, ticket: &str) -> (Arc<HeldRead>, Spawning) {
        let held = Arc::new(HeldRead::default());
        // one spawn per fixture: the opener is set once
        assert!(
            self.ctx
                .tracker_opener
                .set(Arc::new(HeldOpener(held.clone())))
                .is_ok()
        );
        let root = self._dir.path().join("demo");
        let params: SpawnParams =
            serde_json::from_value(serde_json::json!({"project_root": root, "ticket": ticket}))
                .unwrap();
        std::fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        std::fs::write(
            root.join(format!(".fleet/tickets/{ticket}.md")),
            format!("---\nid: {ticket}\ntitle: {ticket}\nstate: ready\n---\n# brief\n"),
        )
        .unwrap();
        let ctx = self.ctx.clone();
        let mut cfg = (ctx.cfg_for)("demo");
        // remote: an unreadable ticket refuses the spawn
        cfg.tracker.backend = TrackerBackend::Github;
        let project = Project {
            name: "demo".into(),
            root,
        };
        let task =
            tokio::spawn(async move { spawn::prepare_run(&ctx, &project, &cfg, &params).await });
        held.entered.notified().await;
        (held, task)
    }

    async fn announced(&self) -> Vec<(Option<String>, String)> {
        self.events("NEW_ISSUE")
            .await
            .into_iter()
            .map(|e| {
                let detail = e.payload.as_ref().unwrap()["detail"].as_str().unwrap();
                let id = detail.split(' ').next().unwrap().to_string();
                (e.project, id)
            })
            .collect()
    }
}

fn of(project: &str, id: &str) -> (Option<String>, String) {
    (Some(project.into()), id.into())
}

#[tokio::test]
async fn no_new_issue_for_a_ticket_being_spawned() {
    let fx = Fx::new(&["demo", "other"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    let tr = fx.opener.tracker("demo");
    tr.push_change(ticket("GH-1", TicketState::Ready));
    tr.push_change(ticket("GH-2", TicketState::Ready));
    fx.opener
        .tracker("other")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    // the unrelated ticket and the same id elsewhere are announced
    let others = [of("demo", "GH-2"), of("other", "GH-1")];
    assert_eq!(fx.announced().await, others);

    held.answer.notify_one();
    task.await.unwrap().unwrap();
    fx.advance(61);
    fx.pass().await;
    assert_eq!(fx.announced().await, others);
}

#[tokio::test]
async fn failed_spawn_announces_its_ticket_once() {
    let fx = Fx::new(&["demo"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    assert!(fx.pass().await.new_issues.is_empty());
    // still spawning at the next pass
    fx.advance(61);
    assert!(fx.pass().await.new_issues.is_empty());

    held.fail.store(true, SeqCst);
    held.answer.notify_one();
    assert!(task.await.unwrap().is_err());
    // the tracker lists nothing new from here on
    assert_eq!(fx.pass().await.new_issues, ["GH-1"]);
    fx.advance(61);
    assert!(fx.pass().await.new_issues.is_empty());
    assert_eq!(fx.announced().await, [of("demo", "GH-1")]);
}

#[tokio::test]
async fn cancelled_spawn_announces_its_ticket() {
    let fx = Fx::new(&["demo"]).await;
    let (_held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    fx.pass().await;
    assert_eq!(fx.announced().await, [of("demo", "GH-1")]);
}

#[tokio::test]
async fn restart_during_a_spawn_keeps_the_new_issue() {
    let mut fx = Fx::new(&["demo"]).await;
    let (_held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    // a new daemon has nothing in memory
    fx.ctx.run_locks = Default::default();
    fx.pass().await;
    assert_eq!(fx.announced().await, [of("demo", "GH-1")]);
    task.abort();
}

#[tokio::test]
async fn a_refused_second_spawn_leaves_the_first_one_covered() {
    let fx = Fx::new(&["demo"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    // the second one is refused: a run of the ticket is open
    let run = fx.open_run("demo", "GH-1").await;
    let root = fx._dir.path().join("demo");
    let params: SpawnParams =
        serde_json::from_value(serde_json::json!({"project_root": root, "ticket": "GH-1"}))
            .unwrap();
    let project = Project {
        name: "demo".into(),
        root,
    };
    let cfg = (fx.ctx.cfg_for)("demo");
    assert!(
        spawn::prepare_run(&fx.ctx, &project, &cfg, &params)
            .await
            .is_err()
    );
    fx.store
        .transition(run, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    held.answer.notify_one();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn spawned_run_closed_before_the_next_pass_raises_nothing() {
    let fx = Fx::new(&["demo"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    held.answer.notify_one();
    let run = task.await.unwrap().unwrap();
    fx.store
        .transition(run.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    fx.advance(61);
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
}

/// The sync lists the ticket between the run row and a failed write of the run dir, which
/// waits on a FIFO.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_failing_after_its_run_row_announces_once() {
    let fx = Fx::new(&["demo"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    let dir = fx.ctx.paths.run_dir("demo", "GH-1", RunKind::Work, 1);
    std::fs::create_dir_all(dir.join("status")).unwrap();
    let fifo = dir.join("brief.md");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    held.answer.notify_one();
    while fx
        .store
        .find_run("demo", "GH-1", RunKind::Work)
        .await
        .unwrap()
        .is_none()
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    std::fs::read_to_string(&fifo).unwrap();
    assert!(task.await.unwrap().is_err());
    let run = fx
        .store
        .find_run("demo", "GH-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, RunState::Closed);
    for _ in 0..3 {
        fx.advance(61);
        fx.pass().await;
    }
    assert_eq!(fx.announced().await, [of("demo", "GH-1")]);
}

/// A second spawn begins inside the resolve: `cfg_for` runs there after the first check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_starting_while_a_held_issue_resolves_keeps_it() {
    let mut fx = Fx::new(&["demo"]).await;
    let (held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    held.fail.store(true, SeqCst);
    held.answer.notify_one();
    assert!(task.await.unwrap().is_err());

    let second: Arc<Mutex<Option<Spawning>>> = Default::default();
    let calls = AtomicUsize::new(0);
    let old = fx.ctx.cfg_for.clone();
    let (ctx, slot, h) = (fx.ctx.clone(), second.clone(), held.clone());
    let root = fx._dir.path().join("demo");
    fx.ctx.cfg_for = Arc::new(move |p| {
        let mut cfg = old(p);
        // 1: the due check, 2: announce_held
        if calls.fetch_add(1, SeqCst) == 1 {
            let (ctx, root) = (ctx.clone(), root.clone());
            let mut c = cfg.clone();
            c.tracker.backend = TrackerBackend::Github;
            *slot.lock().unwrap() = Some(tokio::spawn(async move {
                let params: SpawnParams = serde_json::from_value(
                    serde_json::json!({"project_root": root, "ticket": "GH-1"}),
                )
                .unwrap();
                let project = Project {
                    name: "demo".into(),
                    root,
                };
                spawn::prepare_run(&ctx, &project, &c, &params).await
            }));
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(h.entered.notified())
            });
        }
        cfg.tracker.poll = Duration::from_secs(60);
        cfg
    });
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    let t = second.lock().unwrap().take().expect("hook ran");
    held.answer.notify_one();
    assert!(t.await.unwrap().is_err());
    fx.pass().await;
    assert_eq!(fx.announced().await, [of("demo", "GH-1")]);
}

/// A held ticket that closed on the tracker is forgotten.
#[tokio::test]
async fn held_new_issue_of_a_closed_ticket_is_dropped() {
    let fx = Fx::new(&["demo"]).await;
    let (_held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    task.abort();
    let _ = task.await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Done));
    fx.advance(61);
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    assert!(
        fx.store
            .meta_keys("tracker.new_issue_held/")
            .await
            .unwrap()
            .is_empty()
    );
}

/// The fixture's spawn holds a NEW_ISSUE for `GH-1` and ends without a run.
async fn held_then_aborted(fx: &Fx) {
    let (_held, task) = fx.held_spawn("GH-1").await;
    fx.opener
        .tracker("demo")
        .push_change(ticket("GH-1", TicketState::Ready));
    fx.pass().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

impl Fx {
    async fn held_issues(&self) -> Vec<String> {
        self.store
            .meta_keys("tracker.new_issue_held/")
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn held_new_issue_with_an_open_run_is_dropped() {
    let fx = Fx::new(&["demo"]).await;
    held_then_aborted(&fx).await;
    fx.open_run("demo", "GH-1").await;
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    assert!(fx.held_issues().await.is_empty());
}

#[tokio::test]
async fn held_new_issue_is_dropped_once_auto_start_is_on() {
    let mut fx = Fx::new(&["demo"]).await;
    held_then_aborted(&fx).await;
    let old = fx.ctx.cfg_for.clone();
    fx.ctx.cfg_for = Arc::new(move |p| {
        let mut cfg = old(p);
        cfg.auto_start.enabled = true;
        cfg
    });
    fx.pass().await;
    assert!(fx.announced().await.is_empty());
    assert!(fx.held_issues().await.is_empty());
}
