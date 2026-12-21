//! Relaunch serialization (#10): two relaunches of one run never retire each other's launch.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use fleet_orchestrator::Result;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config;
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SpawnOverrides, SpawnParams};
use fleet_orchestrator::rex::{
    BlockInfo, OpenWindow, ProcState, ProgramStatus, Result as RexResult, ResumeRecord, RexCli,
    RexError, RexEvent, Terminal, WindowRef,
};
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{Store, Verdict};
use tempfile::TempDir;

struct Quiet;
impl Notifier for Quiet {
    fn notify(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    fn needs_owner(&self, _: &str, _: &str, _: &str, _: &str) -> Result<Handoff> {
        Ok(Handoff::Delivered)
    }
    fn clear(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
}

/// The fake Rex, with `close_window` made to fail on demand.
struct FailClose {
    inner: RexCli,
    fail: Arc<AtomicBool>,
}

#[async_trait]
impl Terminal for FailClose {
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
        if self.fail.load(Ordering::SeqCst) {
            return Err(RexError::Call {
                method: "session.close_window".into(),
                msg: "injected".into(),
            });
        }
        self.inner.close_window(s, w).await
    }
    async fn focus(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.focus(s, w).await
    }
    async fn list_blocks(&self, s: Option<&str>) -> RexResult<Vec<BlockInfo>> {
        self.inner.list_blocks(s).await
    }
    async fn process(&self, s: &str, b: &str) -> RexResult<ProcState> {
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
    _dir: TempDir,
    rexdir: std::path::PathBuf,
    ctx: Arc<SpawnCtx>,
    store: Arc<TursoStore>,
    fail_close: Arc<AtomicBool>,
    r: RunRef,
    run_id: i64,
}

impl Fx {
    async fn new() -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state");
        let root = t.join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        let state_s = state.display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            _ => None,
        });
        let cfg = config::embedded_default().unwrap();
        let cfg2 = cfg.clone();
        let rex = RexCli::new(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        )
        .with_env("FAKE_REX_DIR", &rexdir);
        let fail_close = Arc::new(AtomicBool::new(false));
        let term = FailClose {
            inner: rex,
            fail: fail_close.clone(),
        };
        let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let store = Arc::new(
            TursoStore::open(&state.join("fleet.db"), clock.clone())
                .await
                .unwrap(),
        );
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(Quiet),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
        });
        let project = Project {
            name: "demo".into(),
            root,
        };
        let params = SpawnParams {
            project_root: project.root.display().to_string(),
            ticket: "T-1".into(),
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            exec: None,
            brief_path: None,
            goal: None,
            worktree: None,
            cwd: None,
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        };
        let run = spawn::prepare_run(&ctx, &project, &cfg, &params)
            .await
            .unwrap();
        if let Some(t) = spawn::start(&ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        Fx {
            _dir: dir,
            rexdir,
            ctx,
            store,
            fail_close,
            r: RunRef {
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
            },
            run_id: run.id,
        }
    }

    async fn original(&self) -> fleet_orchestrator::store::LaunchRow {
        self.store
            .list_launches(self.run_id)
            .await
            .unwrap()
            .remove(0)
    }
}

#[tokio::test]
async fn concurrent_relaunch_retires_only_previous() {
    let fx = Fx::new().await;
    let original = fx.original().await;
    let o = Default::default();
    let (a, b) = tokio::join!(
        ops::relaunch(&fx.ctx, &fx.r, true, false, &o),
        ops::relaunch(&fx.ctx, &fx.r, true, false, &o),
    );
    for t in [a.unwrap(), b.unwrap()].into_iter().flatten() {
        t.await.unwrap();
    }
    let launches = fx.store.list_launches(fx.run_id).await.unwrap();
    assert_eq!(launches.len(), 2, "one new launch, not two");
    let live: Vec<_> = launches.iter().filter(|l| l.ended_at.is_none()).collect();
    assert_eq!(live.len(), 1);
    assert_ne!(live[0].id, original.id);
    assert!(live[0].block_id.is_some());
    let outs = fx.store.list_outcomes(fx.run_id).await.unwrap();
    assert_eq!(outs.len(), 1, "only the original was booked");
    assert_eq!(outs[0].launch_id, original.id);
    assert_eq!(outs[0].verdict, Some(Verdict::Relaunched));
}

#[tokio::test]
async fn deduped_relaunch_never_drops_overrides() {
    let fx = Fx::new().await;
    let plain = Default::default();
    let with_model = SpawnOverrides {
        model: Some("opus".into()),
        ..Default::default()
    };
    // whichever wins the lock, the override must be applied: a relaunch that waited behind
    // another one is satisfied by it only when it carries nothing of its own
    let (a, b) = tokio::join!(
        ops::relaunch(&fx.ctx, &fx.r, true, false, &plain),
        ops::relaunch(&fx.ctx, &fx.r, true, false, &with_model),
    );
    for t in [a.unwrap(), b.unwrap()].into_iter().flatten() {
        t.await.unwrap();
    }
    let run = fx.store.get_run(fx.run_id).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("opus"), "override stored");
    let live: Vec<_> = fx
        .store
        .list_launches(fx.run_id)
        .await
        .unwrap()
        .into_iter()
        .filter(|l| l.ended_at.is_none())
        .collect();
    assert_eq!(live.len(), 1, "one live launch");
    assert_eq!(live[0].model.as_deref(), Some("opus"), "launched with it");
}

#[tokio::test]
async fn say_to_a_dead_worker_never_retires_a_concurrent_relaunch() {
    let fx = Fx::new().await;
    // the worker's tab is gone
    let l = fx.original().await;
    let _ = fs::remove_file(fx.rexdir.join("alive").join(l.block_id.as_deref().unwrap()));
    let o = Default::default();
    let (a, b) = tokio::join!(
        ops::relaunch(&fx.ctx, &fx.r, true, false, &o),
        ops::say(&fx.ctx, &fx.r, "carry on"),
    );
    a.unwrap();
    b.unwrap();
    let launches = fx.store.list_launches(fx.run_id).await.unwrap();
    assert_eq!(
        launches.len(),
        2,
        "one new launch: say saw the live relaunch"
    );
    assert_eq!(
        launches.iter().filter(|l| l.ended_at.is_none()).count(),
        1,
        "the new launch is live and unretired"
    );
    assert_eq!(fx.store.list_outcomes(fx.run_id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn failed_tab_close_keeps_the_old_launch_unbooked_and_is_retried() {
    let fx = Fx::new().await;
    let original = fx.original().await;
    let o = Default::default();
    fx.fail_close.store(true, Ordering::SeqCst);
    let e = ops::relaunch(&fx.ctx, &fx.r, true, false, &o).await;
    assert!(e.is_err(), "the failed close surfaces");
    assert!(
        fx.store.list_outcomes(fx.run_id).await.unwrap().is_empty(),
        "an old tab that may still run is not booked retired"
    );
    assert_eq!(fx.store.list_launches(fx.run_id).await.unwrap().len(), 1);
    // the retry closes it again, books it and starts the new launch
    fx.fail_close.store(false, Ordering::SeqCst);
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r, true, false, &o)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let outs = fx.store.list_outcomes(fx.run_id).await.unwrap();
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].launch_id, original.id);
    assert!(
        !fx.rexdir
            .join("alive")
            .join(original.block_id.as_deref().unwrap())
            .exists(),
        "old tab closed"
    );
}
