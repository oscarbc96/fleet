//! fleetd main loop. Later tasks register handlers and timers here.
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;

use crate::capacity;
use crate::clock::{Clock, SystemClock};
use crate::config::{self, Config};
use crate::events::{self, Hub, IdleProbe};
use crate::link::wire::{HostCall, HostReply, LaunchRef};
use crate::notify::{Notifier, Osascript, Rex};
use crate::ops;
use crate::paths::Paths;
use crate::probe::{LastNetSampler, MacSampler, Sampler};
use crate::protocol::*;
use crate::queue::{self, RecentSpawns, Spawner};
use crate::rex::RexCli;
use crate::rpc::server::{self, Handler};
use crate::spawn::{self, SpawnCtx};
use crate::state::RunState;
use crate::store::EventKind;
use crate::store::turso::TursoStore;
use crate::store::{LaunchRow, PlacedRow, RunFilter, RunId, RunRow, Store};

/// Exit code that makes the mise user service restart fleetd.
pub const EXIT_RESTART: i32 = 75;
/// Exit code after a SIGTERM (128 + 15). Not 0, so that the service manager restarts fleetd:
/// a deliberate stop goes through the service manager, which does not restart it.
pub const EXIT_SIGTERM: i32 = 143;

/// What shutdown waits for: `shared` for the passes under way, then `launches` more for the
/// launches they left waiting for opencode.
#[derive(Debug, PartialEq)]
struct Grace {
    shared: Duration,
    launches: Duration,
}

/// The grace of a shutdown that ends in exit `code`. Only a SIGTERM runs against the clock of
/// the service manager. launchd kills after 5 s here (`launchctl print`: exit timeout = 5), so
/// 4 s leaves 1 s to abort, remove the socket, give blocking work [`blocking_grace`] and exit.
/// systemd's documented default is 90 s (not measured). `RESTART_WAIT` of the client is longer
/// than the whole of a restart, 17 s.
fn shutdown_grace(code: i32, macos: bool) -> Grace {
    let (shared, launches) = if code == EXIT_SIGTERM && macos {
        (3, 1)
    } else {
        (10, 5)
    };
    Grace {
        shared: Duration::from_secs(shared),
        launches: Duration::from_secs(launches),
    }
}

/// How long fleetd, once [`run`] returned `code`, waits for blocking work (a janitor run) before
/// it leaves it behind.
pub fn blocking_grace(code: i32, macos: bool) -> Duration {
    if code == EXIT_SIGTERM && macos {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(2)
    }
}

/// `FLEET_TEST_SHUTDOWN_GRACE_MS=shared,launches` shortens the grace, in debug builds only.
fn test_grace() -> Option<Grace> {
    let v = std::env::var("FLEET_TEST_SHUTDOWN_GRACE_MS").ok();
    let v = v.filter(|_| cfg!(debug_assertions))?;
    let (shared, launches) = v.split_once(',')?;
    let ms = |s: &str| s.parse().ok().map(Duration::from_millis);
    Some(Grace {
        shared: ms(shared)?,
        launches: ms(launches)?,
    })
}

/// How long `relaunch` waits for its launch before it answers "launching": well under the
/// CLI's read timeout. `FLEET_TEST_LAUNCH_WAIT_MS` shortens it in debug builds.
fn launch_answer_wait() -> Duration {
    let v = std::env::var("FLEET_TEST_LAUNCH_WAIT_MS").ok();
    v.filter(|_| cfg!(debug_assertions))
        .and_then(|v| v.parse().ok())
        .map_or(Duration::from_secs(20), Duration::from_millis)
}

/// Send tracing output to `<state>/fleetd.log`.
pub fn init_logging(paths: &Paths) -> anyhow::Result<()> {
    std::fs::create_dir_all(&paths.state_dir)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.state_dir.join("fleetd.log"))?;
    tracing_subscriber::fmt()
        .with_writer(std::sync::Mutex::new(file))
        .with_ansi(false)
        .init();
    Ok(())
}

struct DaemonHandler {
    ntfy: Arc<crate::ntfy::Ntfy>,
    exit: mpsc::UnboundedSender<i32>,
    pending: std::sync::Mutex<Option<i32>>,
    store: Arc<TursoStore>,
    paths: Paths,
    /// Build-lock holders by 0-based slot index into `buildlock::SLOTS`.
    locks: Arc<std::sync::Mutex<HashMap<u32, LockHold>>>,
    hub: Arc<Hub>,
    spawn: Arc<SpawnCtx>,
    /// The checks runner: owns the shared GitHub client the review RPCs use too.
    checks: Arc<crate::checks::Runner>,
    sched: Arc<Sched>,
    roots: Roots,
    /// One manager open at a time: the `manage` RPC and the auto manage pass share it.
    manage_gate: Arc<tokio::sync::Mutex<()>>,
    /// Runs enqueued by `spawn` whose reply is still being written.
    enqueued: std::sync::Mutex<usize>,
    replayer: Arc<Replayer>,
    /// Set once the first Rex reconcile finished: until then a queue pass could spawn over a
    /// tab not matched yet, so `spawn` leaves the pass to the first tick.
    reconciled_once: Arc<std::sync::atomic::AtomicBool>,
    /// `ticket.*` and `tracker.*` RPCs.
    tracker_opener: Arc<dyn crate::tracker::TrackerOpener>,
    sync_runner: Arc<crate::tracker::sync::SyncRunner>,
    /// When fleetd started and the unix second of its last tick (0 before the first), for `health`.
    started: std::time::Instant,
    last_tick: Arc<std::sync::atomic::AtomicI64>,
}

/// Spool replay, one at a time: on start, on client connect and on a timer.
struct Replayer {
    store: Arc<TursoStore>,
    paths: Paths,
    hook: Arc<ReviewHook>,
    gate: tokio::sync::Mutex<()>,
}

impl Replayer {
    async fn run(&self) {
        let _one = self.gate.lock().await;
        match crate::spool::replay_with(&self.paths, &*self.store, Some(&*self.hook)).await {
            Ok(r) if r.applied + r.refused > 0 => {
                tracing::info!(
                    applied = r.applied,
                    skipped = r.skipped,
                    refused = r.refused,
                    "spool replayed"
                );
            }
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "spool replay failed"),
        }
    }
}

/// Review flow after an applied worker `set` (live or replayed): queue the reviewer, record a
/// verdict. Failures are logged; the set itself already applied. A worker host runs no review
/// flow: the hub does.
pub(crate) struct ReviewHook {
    pub(crate) ctx: Arc<SpawnCtx>,
    pub(crate) worker: bool,
}

#[async_trait::async_trait]
impl crate::spool::SetHook for ReviewHook {
    async fn after_status(&self, p: &crate::protocol::HookStatusParams) {
        crate::failover::after_status(&self.ctx, p).await;
        crate::park::after_status(&self.ctx, p).await;
        if p.state == "idle" {
            crate::opencode::driver::on_idle(&self.ctx, p).await;
        }
    }

    async fn after_set(&self, p: &crate::protocol::SetParams, was: crate::state::RunState) -> bool {
        if self.worker {
            return true;
        }
        let ctx = &self.ctx;
        let project = match ctx.store.run_by_dir(&p.run_dir).await {
            Ok(Some(r)) => r.project,
            Ok(None) => return true,
            Err(e) => {
                tracing::warn!(error = %e, "review hook lookup failed");
                return false;
            }
        };
        let cfg = (ctx.cfg_for)(&project);
        // A failed flow raised NEEDS_OWNER itself (or is logged): the owner knows, so the hook
        // counts as done and is not repeated.
        if let Err(e) = crate::review::after_set(ctx, &cfg, p, was).await {
            tracing::warn!(error = %e, run_dir = %p.run_dir, "review flow failed after set");
        }
        true
    }
}

#[cfg(test)]
mod hook_link_tests {
    use std::time::Duration;

    use super::*;
    use crate::Result;
    use crate::config::ExecLevel;
    use crate::link::HostLink;
    use crate::link::wire::{HostCall, HostReply};
    use crate::paths::RunKind;
    use crate::protocol::SetParams;
    use crate::spool::SetHook;
    use crate::state::{Cause, RunState, WorkerState};
    use crate::store::{NewLaunch, NewRun, PlacedRow, RunRow};

    struct Quiet;

    impl crate::notify::Notifier for Quiet {
        fn notify(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }
        fn needs_owner(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<crate::notify::Handoff> {
            Ok(crate::notify::Handoff::Delivered)
        }
        fn clear(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }
    }

    /// A host that never answers.
    struct Held;

    #[async_trait::async_trait]
    impl HostLink for Held {
        async fn call(&self, _: &str, _: HostCall) -> Result<HostReply> {
            std::future::pending().await
        }
        async fn ready(&self, _: &str) -> Result<()> {
            std::future::pending().await
        }
        fn hosts(&self) -> Vec<crate::placement::WorkerHost> {
            Vec::new()
        }
    }

    async fn placed(ctx: &SpawnCtx, dir: &Path, kind: RunKind, parent: Option<i64>) -> RunRow {
        let run_dir = dir.join(format!("{}-1", kind.as_str()));
        std::fs::create_dir_all(&run_dir).unwrap();
        std::fs::write(run_dir.join("guard.json"), r#"{"exec":"local"}"#).unwrap();
        let run = ctx
            .store
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind,
                parent_run: parent,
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
        ctx.store.place_run(run.id, Some("vm")).await.unwrap();
        ctx.store.claim_queued(run.id).await.unwrap();
        let id = format!("l-{}", run.id);
        ctx.store
            .insert_launch(NewLaunch {
                id: id.clone(),
                run_id: run.id,
                host: Some("vm".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        if kind == RunKind::Review {
            // what the hub keeps for a launch it sends
            crate::review::name_launch(&*ctx.store, &id, None)
                .await
                .unwrap();
        }
        ctx.store
            .set_launch_rex(&id, Some("w1"), "b1")
            .await
            .unwrap();
        ctx.store
            .upsert_placed(&PlacedRow {
                run_id: run.id,
                host: "vm".into(),
                repo: Some("demo/side".into()),
                branch: Some("fleet/T-1".into()),
                head_sha: Some("0123456789abcdef".into()),
                host_cwd: None,
                rex_session: None,
                label: None,
                program_status: None,
                updated_at: 1,
            })
            .await
            .unwrap();
        ctx.store
            .transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap()
    }

    async fn set(hook: &ReviewHook, run: &RunRow, state: WorkerState, was: RunState) {
        let p = SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: format!("l-{}", run.id),
            state,
            note: Some("x".into()),
            verdict: (run.kind == RunKind::Review).then_some(crate::store::Verdict::Pass),
            entry: uuid::Uuid::new_v4().to_string(),
        };
        let done = tokio::time::timeout(Duration::from_secs(1), hook.after_set(&p, was)).await;
        assert!(done.expect("the hook waited on the link"));
    }

    async fn fx() -> (tempfile::TempDir, ReviewHook) {
        fx_on(Arc::new(Held)).await
    }

    async fn fx_on(link: Arc<dyn HostLink>) -> (tempfile::TempDir, ReviewHook) {
        let dir = tempfile::tempdir().unwrap();
        let t = dir.path().to_path_buf();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
            _ => None,
        });
        let clock: Arc<dyn crate::clock::Clock> = Arc::new(SystemClock);
        let store: Arc<TursoStore> = Arc::new(
            TursoStore::open(&t.join("fleet.db"), clock.clone())
                .await
                .unwrap(),
        );
        let cfg = config::embedded_default().unwrap();
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(crate::rex::RexCli::new(t.join("no-rex"))),
            notifier: Arc::new(Quiet),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: crate::events::Hub::new(store.clone(), clock),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        assert!(ctx.link.set(link).is_ok());
        let hook = ReviewHook {
            ctx: Arc::new(ctx),
            worker: false,
        };
        (dir, hook)
    }

    /// A placed work run in `review` with its placed reviewer running.
    async fn pair(dir: &Path, hook: &ReviewHook) -> (RunRow, RunRow) {
        let ctx = &hook.ctx;
        let work = placed(ctx, dir, RunKind::Work, None).await;
        let work = ctx
            .store
            .transition(work.id, RunState::Review, Cause::Worker, None)
            .await
            .unwrap();
        let rv = placed(ctx, dir, RunKind::Review, Some(work.id)).await;
        (work, rv)
    }

    /// A host that is away until `up`, and then stops what it is asked to.
    #[derive(Default)]
    struct Late {
        up: std::sync::atomic::AtomicBool,
        stops: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl HostLink for Late {
        async fn call(&self, host: &str, call: HostCall) -> Result<HostReply> {
            self.ready(host).await?;
            let HostCall::Stop { at, .. } = call else {
                panic!("{call:?}");
            };
            self.stops.lock().unwrap().push(at.launch_id);
            Ok(HostReply::Stopped { tokens: None })
        }
        async fn ready(&self, _: &str) -> Result<()> {
            match self.up.load(std::sync::atomic::Ordering::SeqCst) {
                true => Ok(()),
                false => Err(crate::Error::HostAway("host vm not connected".into())),
            }
        }
        fn hosts(&self) -> Vec<crate::placement::WorkerHost> {
            Vec::new()
        }
    }

    /// fleetd died after a placed reviewer's `done` was stored and before its hook ran.
    async fn done_without_hook(link: Arc<Late>) -> (tempfile::TempDir, Arc<SpawnCtx>, RunRow) {
        let (dir, hook) = fx_on(link).await;
        let (_, rv) = pair(dir.path(), &hook).await;
        let store = &hook.ctx.store;
        store
            .set_run_verdict(rv.id, Some(crate::store::Verdict::Pass))
            .await
            .unwrap();
        store
            .transition(rv.id, RunState::Closing, Cause::Worker, None)
            .await
            .unwrap();
        (dir, hook.ctx, rv)
    }

    async fn events(ctx: &SpawnCtx, kind: EventKind) -> usize {
        let all = ctx
            .store
            .events_after(0, Default::default(), 1000)
            .await
            .unwrap();
        all.iter().filter(|e| e.kind == kind.wire()).count()
    }

    async fn owed(ctx: &SpawnCtx) -> usize {
        ops::owed_stops(ctx, "vm").await.unwrap().len()
    }

    /// The start itself never waits for the host.
    async fn start(ctx: &Arc<SpawnCtx>, wait: Duration) {
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(settle_left_over(ctx, wait)),
        )
        .await
        .expect("the start waited for the host");
    }

    #[tokio::test]
    async fn a_verdict_left_by_a_restart_waits_for_the_host_with_its_stop() {
        let link = Arc::new(Late::default());
        let (_dir, ctx, rv) = done_without_hook(link.clone()).await;
        start(&ctx, Duration::from_secs(60)).await;
        // the verdict does not wait
        let run = ctx.store.get_run(rv.id).await.unwrap();
        assert_eq!(run.state, RunState::Closed);
        assert_eq!(events(&ctx, EventKind::ReviewDone).await, 1);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(events(&ctx, EventKind::NeedsOwner).await, 0);
        assert_eq!(owed(&ctx).await, 1);
        link.up.store(true, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..1000 {
            if owed(&ctx).await == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(owed(&ctx).await, 0);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*link.stops.lock().unwrap(), [format!("l-{}", rv.id)]);
        assert_eq!(events(&ctx, EventKind::NeedsOwner).await, 0);
        let out = ctx.store.list_outcomes(rv.id).await.unwrap();
        assert_eq!(out[0].note, None);
    }

    #[tokio::test]
    async fn a_host_that_stays_away_after_a_restart_is_told_once() {
        let link = Arc::new(Late::default());
        let (_dir, ctx, rv) = done_without_hook(link).await;
        start(&ctx, Duration::from_millis(600)).await;
        for _ in 0..1000 {
            if events(&ctx, EventKind::NeedsOwner).await > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(events(&ctx, EventKind::NeedsOwner).await, 1);
        assert_eq!(owed(&ctx).await, 1);
        let out = ctx.store.list_outcomes(rv.id).await.unwrap();
        let note = out[0].note.as_deref().unwrap_or_default();
        assert_eq!(note.matches("not confirmed stopped").count(), 1, "{note}");
    }

    #[tokio::test]
    async fn review_hook_never_waits_on_the_link_for_a_review() {
        let (dir, hook) = fx().await;
        let ctx = hook.ctx.clone();
        let work = placed(&ctx, dir.path(), RunKind::Work, None).await;
        let work = ctx
            .store
            .transition(work.id, RunState::Review, Cause::Worker, None)
            .await
            .unwrap();
        set(&hook, &work, WorkerState::Review, RunState::Running).await;
        let rv = ctx
            .store
            .find_run("demo", "T-1", RunKind::Review)
            .await
            .unwrap();
        assert!(rv.is_some(), "no reviewer queued");
    }

    #[tokio::test]
    async fn review_hook_never_waits_on_the_link_when_work_resumes() {
        let (dir, hook) = fx().await;
        let (work, rv) = pair(dir.path(), &hook).await;
        hook.ctx
            .store
            .transition(work.id, RunState::Running, Cause::Worker, None)
            .await
            .unwrap();
        set(&hook, &work, WorkerState::Working, RunState::Review).await;
        let rv = hook.ctx.store.get_run(rv.id).await.unwrap();
        assert_eq!(rv.state, RunState::Closed);
    }

    #[tokio::test]
    async fn a_start_queues_the_review_left_owed() {
        let (dir, hook) = fx().await;
        let (work, rv) = pair(dir.path(), &hook).await;
        let ctx = hook.ctx.clone();
        let owed = format!("review_owed:{}", work.id);
        ctx.store
            .close_owing(rv.id, Cause::Stop, &owed)
            .await
            .unwrap();
        settle_left_over(&ctx, Duration::from_millis(1)).await;
        let next = ctx
            .store
            .find_run("demo", "T-1", RunKind::Review)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.id, rv.id);
        assert_eq!(ctx.store.meta_get(&owed).await.unwrap(), None);
    }

    #[tokio::test]
    async fn review_hook_never_waits_on_the_link_for_a_verdict() {
        for verdict in [crate::store::Verdict::Pass, crate::store::Verdict::Fail] {
            let (dir, hook) = fx().await;
            let (work, rv) = pair(dir.path(), &hook).await;
            let p = SetParams {
                run_dir: rv.run_dir.clone(),
                launch_id: format!("l-{}", rv.id),
                state: WorkerState::Done,
                note: Some("x".into()),
                verdict: Some(verdict),
                entry: uuid::Uuid::new_v4().to_string(),
            };
            let done = tokio::time::timeout(
                Duration::from_secs(1),
                hook.after_set(&p, RunState::Running),
            )
            .await;
            assert!(done.expect("the hook waited on the link"));
            let work = hook.ctx.store.get_run(work.id).await.unwrap();
            assert_eq!(work.verdict.as_deref(), Some(verdict.as_str()));
        }
    }
}

/// Whether this machine only runs what a hub sends it.
fn is_worker(cfg: &Config) -> bool {
    cfg.link_role() == Some(config::HubRole::Worker)
}

/// On start: what a fleetd before this one left half done. It does not wait for a host: the
/// stops still owed are sent by a task of their own, and a host gets `wait` to connect.
async fn settle_left_over(ctx: &Arc<SpawnCtx>, wait: Duration) {
    // first: the stop of a reviewer closed here is one of those owed
    finish_closing_reviews(ctx).await;
    Box::pin(crate::review::on_start(ctx)).await;
    let owing = ctx.clone();
    tokio::spawn(async move {
        if let Err(e) = crate::ops::send_owed_stops(&owing, wait).await {
            tracing::warn!(error = %e, "owed stops not sent");
        }
    });
}

/// On start: review runs left in `closing` (a crash mid-close) are finished. One with a
/// verdict gets its REVIEW_DONE and is closed; one without (a failed reviewer whose two-step
/// close was cut) goes through the ordinary close, which books its launch.
async fn finish_closing_reviews(ctx: &SpawnCtx) {
    let filter = crate::store::RunFilter {
        kind: Some(crate::paths::RunKind::Review),
        state: Some(crate::state::RunState::Closing),
        ..Default::default()
    };
    let runs = match ctx.store.list_runs(filter).await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(error = %e, "could not list closing reviews");
            return;
        }
    };
    for run in runs {
        let Some(v) = run
            .verdict
            .as_deref()
            .and_then(crate::store::Verdict::parse)
        else {
            let r = RunRef {
                project: run.project.clone(),
                ticket: run.ticket.clone(),
                kind: run.kind,
            };
            if let Err(e) = ops::close(ctx, &r, crate::store::Verdict::Unverified, None).await {
                tracing::warn!(error = %e, run = run.id, "could not finish a closing review");
            }
            continue;
        };
        if let Err(e) = crate::review::finish_reviewer(ctx, run.id, v).await {
            tracing::warn!(error = %e, run = run.id, "could not finish a closing review");
        }
    }
}

/// Turn stored and configured session labels into ids; `pending` stays set while Rex does not
/// answer, so the tick tries again.
async fn resolve_labels(ctx: &SpawnCtx, pending: &std::sync::atomic::AtomicBool) {
    let answered = crate::reconcile::resolve_sessions(ctx)
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(error = %e, "resolving session labels failed");
            true
        });
    pending.store(!answered, std::sync::atomic::Ordering::Release);
}

/// Project roots by name, for per-project config lookups from sync code.
type Roots = Arc<std::sync::Mutex<HashMap<String, std::path::PathBuf>>>;

#[derive(Debug, Clone)]
struct LockHold {
    pid: u32,
    cmd: Option<String>,
    run_dir: Option<String>,
}

fn bad(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(ERR_BAD_PARAMS, e.to_string())
}

/// Map an operator-command error to its wire code.
fn op_err(e: crate::Error) -> RpcError {
    match e {
        crate::Error::NotFound(m) => RpcError::new(ERR_NOT_FOUND, m),
        crate::Error::Transition(t) => RpcError::new(ERR_REFUSED_TRANSITION, t.to_string()),
        crate::Error::HostAway(m) => RpcError::new(ERR_HOST_AWAY, m),
        crate::Error::HostRefused(m) => RpcError::new(ERR_HOST_REFUSED, m),
        crate::Error::HostUnclear(m) => RpcError::new(ERR_HOST_UNCLEAR, m),
        e @ (crate::Error::Io { .. }
        | crate::Error::Db(_)
        | crate::Error::Busy(_)
        | crate::Error::Terminal(_)) => internal(e),
        other => RpcError::new(ERR_BAD_PARAMS, other.to_string()),
    }
}

fn internal(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(-32603, e.to_string())
}

/// Wire view of a run. `question` is the blocked run's pending question; any other
/// waiting reason (queue wait, NEEDS_OWNER text) goes to `waiting_reason`. A queue gate note
/// (`waiting: ...`) says nothing about a run that left the queue, so only a queued run shows it.
pub fn run_view(r: RunRow, launch: Option<crate::store::LaunchRow>) -> RunView {
    let blocked = r.state == RunState::Blocked;
    RunView {
        id: r.id,
        project: r.project,
        ticket: r.ticket,
        kind: r.kind,
        attempt: r.attempt,
        state: r.state,
        exec: r.exec.as_str().into(),
        runtime: r.runtime.unwrap_or_default(),
        persona: r.persona,
        model: r.model,
        launch_n: launch.as_ref().map_or(0, |l| l.n),
        window_id: launch.as_ref().and_then(|l| l.window_id.clone()),
        block_id: launch.as_ref().and_then(|l| l.block_id.clone()),
        question: if blocked {
            r.waiting_reason.clone()
        } else {
            None
        },
        waiting_reason: r
            .waiting_reason
            .filter(|w| !blocked && (r.state == RunState::Queued || !w.starts_with("waiting: "))),
        verdict: r.verdict.as_deref().and_then(crate::store::Verdict::parse),
        tokens: launch.and_then(|l| l.tokens),
        rex_session: r.rex_session,
        checks: r.checks,
        pr: r.pr,
        merged: r.merged_at.is_some(),
        run_dir: r.run_dir,
        updated_at: r.updated_at.unwrap_or(0),
        stalled: r.stalled_at.is_some(),
        parked: false,
        host: r.exec_host,
        placed_on: r.host,
        host_state: None,
        review_auto: true,
        badge: badge_name(r.prog_state.as_deref(), r.prog_kind.as_deref()),
        fail_kind: r.fail_kind,
        manager: r.manager,
    }
}

/// Tab badge word of a hook status: `running`, `blocked`, `review` (idle in review) or `failed`.
fn badge_name(state: Option<&str>, kind: Option<&str>) -> Option<String> {
    match (state?, kind) {
        ("working", _) => Some("running"),
        ("blocked", _) => Some("blocked"),
        ("idle", Some("review")) => Some("review"),
        ("error", _) => Some("failed"),
        _ => None,
    }
    .map(str::to_owned)
}

#[async_trait]
impl Handler for DaemonHandler {
    async fn subscribe(&self, id: Option<u64>, params: Value, stream: tokio::net::UnixStream) {
        let parsed = serde_json::from_value::<SubscribeParams>(params)
            .map_err(bad)
            .and_then(|p| {
                if let Some(name) = &p.manager {
                    crate::manager::parse(name).map_err(bad)?;
                }
                Ok(p)
            });
        let p = match parsed {
            Ok(p) => p,
            Err(e) => {
                use tokio::io::AsyncWriteExt;
                let resp = Response::err(id, e);
                let mut stream = stream;
                if let Ok(line) = serde_json::to_string(&resp) {
                    let _ = stream.write_all(format!("{line}\n").as_bytes()).await;
                }
                return;
            }
        };
        let (r, w) = stream.into_split();
        if let Err(e) = events::serve_subscription(self.hub.clone(), id, p, r, w).await {
            tracing::debug!(error = %e, "subscription ended");
        }
    }

    async fn after_reply(&self, method: &str) {
        if method == "hello" {
            // A client connected: drain whatever it spooled while we were away.
            let r = self.replayer.clone();
            tokio::spawn(async move { r.run().await });
            return;
        }
        if method == "spawn" {
            // The reply is out: open the tab through the queue, so capacity still gates it.
            let n = std::mem::take(&mut *self.enqueued.lock().expect("enqueued lock"));
            if n > 0
                && self
                    .reconciled_once
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                let sched = self.sched.clone();
                tokio::spawn(async move { sched.pass().await });
            }
            return;
        }
        if method == "shutdown" {
            let code = self.pending.lock().expect("pending lock").take();
            if let Some(code) = code {
                let _ = self.exit.send(code);
            }
        }
    }

    async fn handle(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        if matches!(method, "spawn" | "handover" | "adopt" | "auto_start.run")
            && is_worker(&self.sched.global)
        {
            return Err(bad("this machine is a worker host: spawn on the hub"));
        }
        match method {
            "shutdown" => {
                let p: ShutdownParams = serde_json::from_value(params).map_err(bad)?;
                let code = if p.restart { EXIT_RESTART } else { 0 };
                *self.pending.lock().expect("pending lock") = Some(code);
                Ok(json!({ "pid": std::process::id() }))
            }
            "account.ls" => {
                let rows = crate::accounts::rpc_ls(&self.spawn).await.map_err(op_err)?;
                serde_json::to_value(rows).map_err(internal)
            }
            "account.use" => {
                let p: crate::protocol::AccountUseParams =
                    serde_json::from_value(params).map_err(bad)?;
                crate::accounts::rpc_use(&self.spawn, p)
                    .await
                    .map_err(op_err)?;
                Ok(json!({}))
            }
            "account.pause" | "account.resume" => {
                let p: crate::protocol::AccountNameParams =
                    serde_json::from_value(params).map_err(bad)?;
                if method == "account.pause" {
                    crate::accounts::rpc_pause(&self.spawn, p).await
                } else {
                    crate::accounts::rpc_resume(&self.spawn, p).await
                }
                .map_err(op_err)?;
                Ok(json!({}))
            }
            "switch" => {
                let p: crate::protocol::SwitchParams =
                    serde_json::from_value(params).map_err(bad)?;
                let view = crate::switch::request(&self.spawn, p)
                    .await
                    .map_err(op_err)?;
                serde_json::to_value(view).map_err(internal)
            }
            "ls" => {
                let p: ListParams = serde_json::from_value(params).map_err(bad)?;
                let mut out = ops::ls(&self.spawn, &p).await.map_err(op_err)?;
                self.fill_host_state(&mut out);
                serde_json::to_value(out).map_err(internal)
            }
            "get" => {
                let r: RunRef = serde_json::from_value(params).map_err(bad)?;
                let mut v = ops::get(&self.spawn, &r).await.map_err(op_err)?;
                self.fill_host_state(std::slice::from_mut(&mut v));
                serde_json::to_value(v).map_err(internal)
            }
            "say" => {
                let p: SayParams = serde_json::from_value(params).map_err(bad)?;
                let out = ops::say(&self.spawn, &p.run, &p.text)
                    .await
                    .map_err(op_err)?;
                serde_json::to_value(out).map_err(internal)
            }
            "notify.test" => {
                let p: NotifyTestParams = serde_json::from_value(params).map_err(bad)?;
                let mut out: Vec<(String, String)> = Vec::new();
                if !p.ntfy_only {
                    let r = self
                        .spawn
                        .notifier
                        .notify("fleet", "fleet: test notification");
                    out.push((
                        "rex".into(),
                        r.map_or_else(|e| e.to_string(), |()| "ok".into()),
                    ));
                }
                let r = self.ntfy.test().await;
                out.push(("ntfy".into(), r.map_or_else(|e| e, |()| "ok".into())));
                serde_json::to_value(out).map_err(internal)
            }
            "peek" => {
                let p: PeekParams = serde_json::from_value(params).map_err(bad)?;
                let text = ops::peek(&self.spawn, &p.run, p.lines)
                    .await
                    .map_err(op_err)?;
                Ok(json!({ "text": text }))
            }
            "focus" => {
                let p: FocusParams = serde_json::from_value(params).map_err(bad)?;
                let reply = self.focus(&p.run).await?;
                serde_json::to_value(reply).map_err(internal)
            }
            "stop" => {
                let r: RunRef = serde_json::from_value(params).map_err(bad)?;
                ops::stop(&self.spawn, &r).await.map_err(op_err)?;
                self.tell_hub_closed(&r, "stopped").await;
                Ok(json!({}))
            }
            "relaunch" => {
                let p: RelaunchParams = serde_json::from_value(params).map_err(bad)?;
                let warning = ops::find(&self.spawn, &p.run)
                    .await
                    .ok()
                    .and_then(|r| ops::relaunch_secrets_warning(&r.run_dir));
                // `--force` starts now, and a worker host starts what the hub places on it
                let gate = match p.force || is_worker(&self.sched.global) {
                    true => None,
                    false => Some(self.sched.clone() as Arc<dyn queue::SlotGate>),
                };
                let host = p.host.is_some();
                let wait = launch_answer_wait();
                let answer = Box::pin(ops::relaunch_answering(&self.spawn, p, gate, wait)).await;
                let mut out = json!({});
                let notes = match answer.map_err(op_err)? {
                    ops::RelaunchAnswer::Done(done) => {
                        if let Some(why) = done.queued {
                            out["queued"] = why.into();
                        }
                        done.notes
                    }
                    ops::RelaunchAnswer::Launching(notes) => {
                        out["launching"] = true.into();
                        notes
                    }
                };
                if host {
                    out["notes"] = notes.into();
                }
                if let Some(w) = warning {
                    out["warning"] = w.into();
                }
                Ok(out)
            }
            "close" => {
                let p: CloseParams = serde_json::from_value(params).map_err(bad)?;
                // bash: closing a closed run is a no-op that says so (exit 0)
                if ops::find(&self.spawn, &p.run).await.map_err(op_err)?.state
                    == crate::state::RunState::Closed
                {
                    return Ok(json!({ "already_closed": true }));
                }
                let left = ops::close(&self.spawn, &p.run, p.verdict, p.note.as_deref())
                    .await
                    .map_err(op_err)?;
                self.tell_hub_closed(&p.run, "closed").await;
                Ok(match left {
                    Some(tab) => json!({ "tab_open": tab }),
                    None => json!({}),
                })
            }
            "outcomes" => {
                let p: OutcomesParams = serde_json::from_value(params).map_err(bad)?;
                let outs = self
                    .store
                    .list_outcomes_by_project(p.project.as_deref(), p.limit)
                    .await
                    .map_err(internal)?;
                let views: Vec<OutcomeView> = outs.iter().map(OutcomeView::from).collect();
                serde_json::to_value(views).map_err(internal)
            }
            "lock" => {
                let p: LockParams = serde_json::from_value(params).map_err(bad)?;
                self.lock_event(p).await
            }
            "import" => {
                let p: crate::protocol::ImportParams =
                    serde_json::from_value(params).map_err(bad)?;
                let bash_home = p
                    .bash_home
                    .as_deref()
                    .map_or_else(|| self.paths.bash_home.clone(), std::path::PathBuf::from);
                let plan = crate::import::plan_with_store(
                    &bash_home,
                    &self.paths.config_dir,
                    &*self.store,
                )
                .await
                .map_err(bad)?;
                let res = if p.dry_run {
                    crate::protocol::ImportResult {
                        dry_run: true,
                        lines: plan.render(),
                        ..Default::default()
                    }
                } else {
                    // `cfg_for` reads a project's personal config through its root
                    self.roots.lock().expect("roots lock").extend(plan.roots());
                    let rep = crate::import::apply(&self.spawn, &plan)
                        .await
                        .map_err(internal)?;
                    crate::protocol::ImportResult {
                        dry_run: false,
                        lines: rep.lines,
                        config: rep.config,
                        review: rep.review,
                        outcomes: rep.outcomes,
                        runs: rep.runs,
                        updated: rep.updated,
                        global_written: rep.global_written,
                    }
                };
                serde_json::to_value(res).map_err(internal)
            }
            "adopt" => {
                let p: AdoptParams = serde_json::from_value(params).map_err(bad)?;
                let root = std::path::PathBuf::from(p.project_root);
                let project =
                    tokio::task::spawn_blocking(move || crate::project::resolve(&root, &[]))
                        .await
                        .map_err(internal)?
                        .map_err(bad)?;
                let bash_home = p
                    .bash_home
                    .as_deref()
                    .map_or_else(|| self.paths.bash_home.clone(), std::path::PathBuf::from);
                let report = crate::adopt::handle(&*self.store, &bash_home, &project)
                    .await
                    .map_err(internal)?;
                // the next tracker sync reads this project's own `.fleet.toml`, not the defaults
                self.roots
                    .lock()
                    .expect("roots lock")
                    .insert(project.name.clone(), project.root.clone());
                serde_json::to_value(report).map_err(internal)
            }
            "spawn" => {
                let p: SpawnParams = serde_json::from_value(params).map_err(bad)?;
                let root = std::path::PathBuf::from(&p.project_root);
                let project =
                    tokio::task::spawn_blocking(move || crate::project::resolve(&root, &[]))
                        .await
                        .map_err(internal)?
                        .map_err(bad)?;
                // from here the sync may meet the ticket; dropped when the run row exists or
                // the spawn fails
                let _spawning = self.spawn.run_locks.spawn_guard(&project.name, &p.ticket);
                self.store
                    .upsert_project(&project)
                    .await
                    .map_err(internal)?;
                self.roots
                    .lock()
                    .expect("roots lock")
                    .insert(project.name.clone(), project.root.clone());
                let (cfg, _) =
                    config::load(&self.paths, Some(&project), &toml::Table::new()).map_err(bad)?;
                let (run, warnings) = spawn::prepare_run_warned(&self.spawn, &project, &cfg, &p)
                    .await
                    .map_err(bad)?;
                *self.enqueued.lock().expect("enqueued lock") += 1;
                let launch = self.store.latest_launch(run.id).await.map_err(internal)?;
                // `--force` does not wait for a slot; like any spawn it replies first and
                // starts in the background
                if p.force && !is_worker(&self.sched.global) {
                    ops::force_start(&self.spawn, run.id)
                        .await
                        .map_err(internal)?;
                }
                let mut view = serde_json::to_value(run_view(run, launch)).map_err(internal)?;
                if !warnings.is_empty() {
                    view["warnings"] = serde_json::json!(warnings);
                }
                Ok(view)
            }
            "handover" => {
                let p: crate::protocol::HandoverParams =
                    serde_json::from_value(params).map_err(bad)?;
                let v = crate::handover::handover(&self.spawn, &p)
                    .await
                    .map_err(op_err)?;
                serde_json::to_value(v).map_err(internal)
            }
            "set" | "ask" | "report" | "hook_status" | "opencode.event" => {
                let hook = ReviewHook {
                    ctx: self.spawn.clone(),
                    worker: is_worker(&self.sched.global),
                };
                crate::worker::handle_rpc_gated(
                    &*self.store,
                    method,
                    params,
                    Some(&hook),
                    crate::worker::SPAWN_WAIT,
                    Some(&*self.spawn),
                )
                .await
            }
            "pr.ls" => {
                let p: crate::protocol::PrRunParams =
                    serde_json::from_value(params).map_err(bad)?;
                let v = crate::prloop::ls(&self.spawn, &p).await.map_err(op_err)?;
                serde_json::to_value(v).map_err(internal)
            }
            "pr.follow" | "pr.dismiss" => {
                let p: crate::protocol::PrCommentParams =
                    serde_json::from_value(params).map_err(bad)?;
                if method == "pr.follow" {
                    crate::prloop::follow(&self.spawn, &p).await
                } else {
                    crate::prloop::dismiss(&self.spawn, &p).await
                }
                .map_err(op_err)?;
                Ok(serde_json::json!({}))
            }
            m if crate::reviewq::rpc::METHODS.contains(&m) => {
                crate::reviewq::rpc::handle(&self.spawn, &self.checks, m, params).await
            }
            "janitor" => {
                let p: crate::protocol::JanitorParams =
                    serde_json::from_value(params).map_err(bad)?;
                let mode = crate::janitor::Mode {
                    dry_run: p.dry_run,
                    force: p.force,
                };
                let free = free_gb_fn(&self.paths);
                let reply =
                    crate::janitor::run_once(&self.spawn, &self.sched.global.janitor, mode, &*free)
                        .await
                        .map_err(internal)?;
                serde_json::to_value(reply).map_err(internal)
            }
            m if crate::ticket_rpc::serves(m) => {
                let note = |name: &str, root: &std::path::Path| {
                    self.roots
                        .lock()
                        .expect("roots lock")
                        .insert(name.to_owned(), root.to_path_buf());
                };
                let ctx = crate::ticket_rpc::Ctx {
                    spawn: &self.spawn,
                    paths: &self.paths,
                    opener: &*self.tracker_opener,
                    runner: &self.sync_runner,
                    note_root: &note,
                };
                crate::ticket_rpc::handle(&ctx, m, params).await
            }
            "top" => {
                let p: TopParams = serde_json::from_value(params).map_err(bad)?;
                let now = self.spawn.clock.now().as_second();
                let hub = self.hub.clone();
                let reply = crate::top::build(&*self.store, &|c| hub.is_attached(c), now, p.all)
                    .await
                    .map_err(internal)?;
                serde_json::to_value(reply).map_err(internal)
            }
            "health" => {
                let now = self.spawn.clock.now().as_second();
                let tick = self.last_tick.load(std::sync::atomic::Ordering::Relaxed);
                let reply = crate::health::build(
                    &*self.store,
                    &self.paths.claude_home,
                    now,
                    self.started.elapsed().as_secs() as i64,
                    (tick > 0).then(|| (now - tick).max(0)),
                )
                .await
                .map_err(internal)?;
                serde_json::to_value(reply).map_err(internal)
            }
            "stats" => {
                let p: StatsParams = serde_json::from_value(params).map_err(bad)?;
                let outs = self
                    .store
                    .list_outcomes_since(p.project.as_deref(), p.since)
                    .await
                    .map_err(internal)?;
                let by = crate::stats::By::from_account_flag(p.by_account);
                let mut groups = crate::stats::compute_by(&outs, by);
                if p.by_account {
                    let cfg = crate::accounts::global_cfg(&self.spawn);
                    let pcts = crate::accounts::cswap_pcts(&cfg, self.spawn.cswap_source());
                    crate::stats::add_cswap_pct(&mut groups, &pcts);
                }
                serde_json::to_value(groups).map_err(internal)
            }
            "manage" => {
                let p: crate::protocol::ManageParams =
                    serde_json::from_value(params).map_err(bad)?;
                let name = match &p.name {
                    Some(n) => crate::manager::parse(n).map_err(bad)?,
                    None => None,
                };
                if p.all && name.is_some() {
                    return Err(bad("--name cannot be used with --all"));
                }
                let _one = self.manage_gate.lock().await;
                let lines = if p.all {
                    crate::manage::manage_all(&self.spawn)
                        .await
                        .map_err(internal)?
                } else {
                    let root = std::path::PathBuf::from(p.project_root.unwrap_or_default());
                    let project =
                        tokio::task::spawn_blocking(move || crate::project::resolve(&root, &[]))
                            .await
                            .map_err(internal)?
                            .map_err(bad)?;
                    // register it first so `cfg_for` reads the project's own config
                    self.store
                        .upsert_project(&project)
                        .await
                        .map_err(internal)?;
                    self.roots
                        .lock()
                        .expect("roots lock")
                        .insert(project.name.clone(), project.root.clone());
                    let row = crate::store::ProjectRow {
                        name: project.name,
                        root: project.root,
                        adopted_at: None,
                    };
                    vec![
                        crate::manage::open_line(
                            &self.spawn,
                            &row,
                            p.session.as_deref(),
                            name.as_deref(),
                        )
                        .await,
                    ]
                };
                serde_json::to_value(crate::protocol::LinesReply { lines }).map_err(internal)
            }
            "drain" => {
                let p: crate::protocol::DrainParams =
                    serde_json::from_value(params).map_err(bad)?;
                let reply = self
                    .sched
                    .drain(p.project.as_deref())
                    .await
                    .map_err(internal)?;
                serde_json::to_value(reply).map_err(internal)
            }
            "prune" => {
                let p: crate::protocol::PruneParams =
                    serde_json::from_value(params).map_err(bad)?;
                let days = p.days.unwrap_or(self.sched.global.prune.days);
                let lines = crate::prune::run(&self.spawn, days, p.dry_run)
                    .await
                    .map_err(internal)?;
                serde_json::to_value(crate::protocol::LinesReply { lines }).map_err(internal)
            }
            "hosts.ls" => {
                let rows = self.store.list_hosts().await.map_err(internal)?;
                let open = self.store.list_runs(open_runs()).await.map_err(internal)?;
                let views = crate::hosts::views(
                    worker_cfgs(&self.sched.global),
                    &rows,
                    &open,
                    self.spawn.clock.now().as_second(),
                );
                serde_json::to_value(views).map_err(internal)
            }
            "hosts.drain" | "hosts.undrain" => {
                let p: crate::hosts::HostName = serde_json::from_value(params).map_err(bad)?;
                let worker = worker_cfgs(&self.sched.global)
                    .iter()
                    .any(|h| h.name == p.name && h.role == config::HostRole::Worker);
                if !worker {
                    return Err(RpcError::new(
                        ERR_NOT_FOUND,
                        format!("{} is not a worker host", p.name),
                    ));
                }
                self.store
                    .set_host_drain(&p.name, method == "hosts.drain")
                    .await
                    .map_err(internal)?;
                Ok(json!({}))
            }
            "hosts.doctor" => {
                let p: crate::hosts::HostName = serde_json::from_value(params).map_err(bad)?;
                let link = self.spawn.link.get().ok_or_else(|| {
                    RpcError::new(ERR_NOT_FOUND, "this machine has no link to worker hosts")
                })?;
                match link.call(&p.name, HostCall::Doctor).await {
                    Ok(HostReply::Checks(checks)) => serde_json::to_value(checks).map_err(internal),
                    Ok(_) => Err(RpcError::new(
                        ERR_NOT_FOUND,
                        "unexpected reply from the host",
                    )),
                    Err(
                        e @ (crate::Error::HostAway(_)
                        | crate::Error::HostRefused(_)
                        | crate::Error::HostUnclear(_)),
                    ) => Err(op_err(e)),
                    Err(e) => Err(internal(e)),
                }
            }
            "capacity" => {
                let mut reply = capacity_now(&self.store, &self.paths)
                    .await
                    .map_err(internal)?;
                let memory = Some("memory");
                let cap = &mut reply.capacity;
                if cap.limit.as_deref() == memory || cap.light_limit.as_deref() == memory {
                    let open = self
                        .store
                        .list_runs(RunFilter {
                            open_only: true,
                            ..Default::default()
                        })
                        .await
                        .map_err(internal)?;
                    cap.idle_review = queue::idle_reviews_hint(
                        &self.sched.spawner,
                        &open,
                        &self.sched.recent,
                        self.sched.clock.now(),
                    )
                    .await;
                }
                reply.hosts = host_capacities(&self.store, &self.sched)
                    .await
                    .map_err(internal)?;
                serde_json::to_value(reply).map_err(internal)
            }
            "auto_start.run" => {
                let p: crate::protocol::AutoStartRunParams =
                    serde_json::from_value(params).map_err(bad)?;
                let opts = crate::autostart::AutoOpts {
                    dry_run: p.dry_run,
                    now_even_if_not_due: true,
                };
                let _one = self.sched.auto_gate.lock().await;
                let rep = self
                    .sched
                    .auto_start(p.project.as_deref(), opts)
                    .await
                    .map_err(internal)?;
                serde_json::to_value(rep).map_err(internal)
            }
            _ => Err(RpcError::new(
                ERR_UNKNOWN_METHOD,
                format!("unknown method {method}"),
            )),
        }
    }
}

/// The launch whose tab `fleet focus` selects.
pub fn focus_target<'a>(run: &RunRow, launches: &'a [LaunchRow]) -> Option<&'a LaunchRow> {
    match &run.host {
        // a refused launch opened nothing: the one before it is still there
        Some(_) => crate::link::apply::current_launch(launches),
        None => launches.iter().rfind(|l| l.on_hub()),
    }
}

impl DaemonHandler {
    fn fill_host_state(&self, views: &mut [RunView]) {
        if views.iter().any(|v| v.placed_on.is_some()) {
            let hosts = self.spawn.link.get().map(|l| l.hosts());
            crate::hosts::fill_host_state(views, &hosts.unwrap_or_default());
        }
    }

    /// The owner ended a run of the hub on this worker host: the hub hears it from here, as
    /// `ops` also ends runs on the hub's own word. The run is closed already, so a failure is
    /// only logged.
    async fn tell_hub_closed(&self, r: &RunRef, how: &str) {
        if !is_worker(&self.sched.global) {
            return;
        }
        let told = async {
            let run = ops::find(&self.spawn, r).await?;
            crate::link::worker::hub_closed(&*self.store, &run, how).await
        };
        if let Err(e) = told.await {
            tracing::warn!(ticket = %r.ticket, error = %e, "the hub was not told of the closed run");
        }
    }

    /// Select the run's tab: here, or best effort on its worker host. Run state is only read.
    async fn focus(&self, r: &RunRef) -> Result<FocusReply, RpcError> {
        let run = ops::find(&self.spawn, r).await.map_err(op_err)?;
        let launches = self.store.list_launches(run.id).await.map_err(internal)?;
        let launch = focus_target(&run, &launches).cloned();
        if let Some(host) = &run.host {
            let placed = self.store.placed(run.id).await.map_err(internal)?;
            let at = launch.map(|l| LaunchRef {
                run: run.id,
                launch_id: l.id,
                launch_n: l.n,
            });
            return Ok(focus_placed(
                self.spawn.link.get().map(AsRef::as_ref),
                host,
                at,
                placed.as_ref(),
                crate::hosts::scaled(FOCUS_TIMEOUT),
            )
            .await);
        }
        let Some(window) = launch.and_then(|l| l.window_id) else {
            return Err(bad(format!("{} has no open tab", run.ticket)));
        };
        let blocks = self.spawn.term.list_blocks(None).await;
        let block = blocks
            .iter()
            .flatten()
            .find(|b| b.window_id.as_deref() == Some(window.as_str()));
        let Some(session) = run
            .rex_session
            .clone()
            .or_else(|| block.map(|b| b.session.clone()))
        else {
            return Err(bad(format!("no Rex session for {}", run.ticket)));
        };
        self.spawn
            .term
            .focus(&session, &window)
            .await
            .map_err(internal)?;
        Ok(FocusReply {
            selected: true,
            host: None,
            session,
            label: block.map_or_else(|| run.ticket.clone(), |b| b.label.clone()),
        })
    }

    /// Track who holds a build slot and log it as a non-judgment `lock` event. A `release`
    /// that arrives before its `acquire` (the daemon restarted in between) is accepted.
    async fn lock_event(&self, p: LockParams) -> Result<Value, RpcError> {
        if p.slot as usize >= crate::buildlock::SLOTS.len() {
            return Err(bad(format!("slot {} out of range", p.slot)));
        }
        let verb = match p.event {
            LockEvent::Acquire => "acquire",
            LockEvent::Release => "release",
            LockEvent::Heartbeat => "heartbeat",
        };
        {
            let mut g = self.locks.lock().expect("locks lock");
            match p.event {
                LockEvent::Acquire | LockEvent::Heartbeat => {
                    g.insert(
                        p.slot,
                        LockHold {
                            pid: p.pid,
                            cmd: p.cmd.clone(),
                            run_dir: p.run_dir.clone(),
                        },
                    );
                }
                LockEvent::Release => match g.remove(&p.slot) {
                    Some(h) => {
                        tracing::debug!(slot = p.slot, pid = h.pid, cmd = ?h.cmd, "lock released")
                    }
                    None => tracing::debug!(slot = p.slot, pid = p.pid, "release without acquire"),
                },
            }
        }
        if p.event != LockEvent::Heartbeat {
            let project = match &p.run_dir {
                Some(d) => self.store.run_by_dir(d).await.map_err(internal)?,
                None => None,
            };
            let detail = format!(
                "{verb} slot {} pid {} {}",
                p.slot,
                p.pid,
                p.cmd.as_deref().unwrap_or("")
            );
            let ev = EventKind::Lock.new_event(
                project.as_ref().map(|r| r.project.as_str()),
                project.as_ref().map(|r| r.id),
                project.as_ref().map(|r| r.ticket.as_str()),
                detail.trim_end(),
            );
            self.store.append_event(ev).await.map_err(internal)?;
        }
        Ok(json!({}))
    }
}

/// How long `focus` waits for a worker host.
const FOCUS_TIMEOUT: Duration = Duration::from_secs(5);

/// Ask `host` to select the tab of launch `at` (`None`: never launched), waiting at most
/// `wait`. Whatever happens the reply names the tab to look for: the host's answer, else the
/// stored one.
pub async fn focus_placed(
    link: Option<&dyn crate::link::HostLink>,
    host: &str,
    at: Option<LaunchRef>,
    placed: Option<&PlacedRow>,
    wait: Duration,
) -> FocusReply {
    let answer = match (link, at) {
        (Some(link), Some(at)) => {
            tokio::time::timeout(wait, link.call(host, HostCall::Focus { at }))
                .await
                .ok()
                .and_then(Result::ok)
        }
        _ => None,
    };
    let (selected, session, label) = match answer {
        Some(HostReply::Focused { session, label }) => (true, Some(session), Some(label)),
        _ => (false, None, None),
    };
    // the host's text is data: it reaches a terminal
    let text = |answered: Option<String>, stored: Option<&String>| {
        answered
            .into_iter()
            .chain(stored.cloned())
            .map(|s| {
                s.chars()
                    .filter(|c| !c.is_control())
                    .take(200)
                    .collect::<String>()
            })
            .find(|s| !s.is_empty())
            .unwrap_or_else(|| "-".into())
    };
    FocusReply {
        selected,
        host: Some(host.to_owned()),
        session: text(session, placed.and_then(|p| p.rex_session.as_ref())),
        label: text(label, placed.and_then(|p| p.label.as_ref())),
    }
}

async fn capacity_now(store: &TursoStore, paths: &Paths) -> crate::Result<CapacityReply> {
    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let open = store
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await?;
    let (live, light_live) = queue::live_counts(&open);
    // off the runtime: a hung `pmset` must not stall the other RPCs
    let sample = tokio::task::spawn_blocking(|| {
        LastNetSampler.sample(&std::env::current_dir().unwrap_or_else(|_| "/".into()))
    })
    .await
    .map_err(|e| crate::Error::Other(e.to_string()))??;
    let remote = queue::remote_live(&open);
    let mut capacity =
        capacity::compute_remote(&sample, &cfg.capacity, live, light_live, remote, 0, 0);
    capacity.battery_warn = capacity::battery_warning(&sample, &cfg.power);
    // the state the daemon tick keeps
    if let Some(reason) = queue::no_spawn_reason_now(store).await? {
        capacity::block_slots(&mut capacity, &reason);
    }
    Ok(CapacityReply {
        capacity,
        free_gb: sample.free_gb,
        hosts: Vec::new(),
    })
}

/// The hosts a coordinator places runs on; none on any other machine.
fn worker_cfgs(cfg: &Config) -> &[config::HostCfg] {
    match cfg.link_role() {
        Some(config::HubRole::Coordinator) => &cfg.hosts,
        _ => &[],
    }
}

fn open_runs() -> RunFilter {
    RunFilter {
        open_only: true,
        ..Default::default()
    }
}

/// Remote hosts for the `capacity` reply, from the cached samples only: a host the sampler task
/// has not reached yet reads `unknown`. Never blocks on a host.
async fn host_capacities(
    store: &TursoStore,
    sched: &Sched,
) -> crate::Result<Vec<crate::capacity::HostCapacity>> {
    use crate::remote::hostcache::{HostProbe, HostState};
    let hosts = &sched.global.hosts;
    if hosts.is_empty() {
        return Ok(Vec::new());
    }
    let open = store
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await?;
    Ok(hosts
        .iter()
        .map(|h| {
            let runs = open
                .iter()
                .filter(|r| {
                    queue::holds_slot(r)
                        && r.exec == config::ExecLevel::Remote
                        && r.exec_host.as_deref() == Some(h.name.as_str())
                })
                .count() as u32;
            let mut hc = crate::capacity::HostCapacity {
                name: h.name.clone(),
                state: "unknown".into(),
                runs,
                max_runs: h.max_runs.unwrap_or(h.slots),
                ..Default::default()
            };
            match sched.hosts.get(&h.name) {
                HostState::Up(s, sampled_at) => {
                    let since = sched
                        .recent
                        .host_since(&h.name, sampled_at, sched.clock.now());
                    hc.load = Some(s.load1);
                    hc.ncpu = Some(s.ncpu);
                    hc.limit = queue::host_limit(&s, h, &sched.global.capacity, runs, since);
                    hc.state = "up".into();
                    hc.free_gb = Some(s.free_gb);
                    hc.disk_free_gb = Some(s.disk_free_gb);
                }
                HostState::Unreachable(_) => hc.state = "unreachable".into(),
                HostState::Unknown => {}
            }
            hc
        })
        .collect())
}

/// Free disk space of the volume fleet keeps its state on; an unreadable volume counts as
/// plenty, so a broken probe never triggers deletion.
fn free_gb_fn(paths: &Paths) -> Arc<dyn Fn() -> f64 + Send + Sync> {
    let dir = paths.state_dir.clone();
    Arc::new(move || crate::probe::disk_free_gb(&dir).unwrap_or(f64::MAX))
}

/// Feeds the IDLE timer: queued runs of the project and free local slots.
struct DaemonIdle {
    store: Arc<TursoStore>,
    paths: Paths,
}

#[async_trait]
impl IdleProbe for DaemonIdle {
    async fn state(&self, project: &str) -> crate::Result<(u32, u32)> {
        let queued = self
            .store
            .list_runs(RunFilter {
                project: Some(project.to_owned()),
                state: Some(RunState::Queued),
                ..Default::default()
            })
            .await?
            .len() as u32;
        let cap = capacity_now(&self.store, &self.paths).await?;
        Ok((queued, cap.capacity.slots))
    }
}

/// The queue's spawner: opens the tab of a claimed run.
struct StartSpawner(Arc<SpawnCtx>);

#[async_trait]
impl Spawner for StartSpawner {
    async fn live_here(&self, runs: &[RunRow]) -> crate::Result<HashSet<RunId>> {
        self.0.live_here(runs).await
    }

    async fn start(&self, run: RunId) -> crate::Result<()> {
        spawn::start_detached(&self.0, run).await
    }

    fn stopping(&self) -> bool {
        self.0.stopping()
    }

    async fn account_holds(&self, runs: &[RunRow]) -> crate::Result<HashMap<RunId, String>> {
        self.0.account_holds(runs).await
    }

    async fn idle_reviews(&self, open: &[RunRow]) -> crate::Result<u32> {
        self.0.idle_reviews(open).await
    }

    async fn park_one(&self, open: &[RunRow]) -> crate::Result<Option<RunId>> {
        self.0.park_one(open).await
    }
}

#[async_trait]
impl queue::SlotGate for Sched {
    async fn claim(&self, run: RunId) -> crate::Result<bool> {
        let asked = queue::Asked::new(&self.spawner, run, ops::ASKED);
        let pass = self.pass_with_spawner(&asked).await;
        // claimed: the caller launches it, whatever else went wrong in the pass
        if asked.claimed() {
            return Ok(true);
        }
        pass.map(|_| false)
    }
}

/// One scheduler: drains the queue with per-project config. Passes never overlap.
struct Sched {
    store: Arc<TursoStore>,
    paths: Paths,
    global: Config,
    cfg_cache: Arc<crate::cfgcache::ProjectCfgCache>,
    recent: RecentSpawns,
    spawner: StartSpawner,
    clock: Arc<dyn Clock>,
    roots: Roots,
    gate: tokio::sync::Mutex<()>,
    /// Auto start passes never overlap (the tick skips one while another runs).
    auto_gate: tokio::sync::Mutex<()>,
    caffeinate: crate::power::Caffeinate,
    /// Cached samples of the configured remote hosts; the queue only reads it.
    hosts: Arc<crate::remote::hostcache::HostCache>,
    /// A janitor run is in flight (it runs in its own task, off the scheduler).
    janitor_running: Arc<std::sync::atomic::AtomicBool>,
}

impl Sched {
    /// Start a janitor run in the background; dropped while one is already running.
    fn kick_janitor(&self, what: crate::janitor::Kick) {
        crate::janitor::kick(
            self.spawner.0.clone(),
            self.global.janitor.clone(),
            self.janitor_running.clone(),
            what,
            free_gb_fn(&self.paths),
            crate::janitor::default_probe(),
        );
    }

    /// One auto start pass over `only` (or every adopted project), merged into one report.
    /// The caller holds `auto_gate`.
    async fn auto_start(
        &self,
        only: Option<&str>,
        opts: crate::autostart::AutoOpts,
    ) -> crate::Result<crate::autostart::AutoReport> {
        let ctx = &self.spawner.0;
        let Some(opener) = ctx.tracker_opener.get() else {
            return Ok(crate::autostart::AutoReport::default());
        };
        let mut sample = None;
        let mut all = crate::autostart::AutoReport::default();
        for p in self.store.list_projects().await? {
            if only.is_some_and(|n| n != p.name) {
                continue;
            }
            self.roots
                .lock()
                .expect("roots lock")
                .insert(p.name.clone(), p.root.clone());
            if !crate::autostart::wants_pass(ctx, &p, opts).await? {
                continue;
            }
            // sampled once, and only when a project is enabled and due
            if sample.is_none() {
                sample = Some(
                    tokio::task::spawn_blocking(|| {
                        MacSampler.sample(&std::env::current_dir().unwrap_or_else(|_| "/".into()))
                    })
                    .await
                    .map_err(|e| crate::Error::Other(e.to_string()))??,
                );
            }
            let sample = sample.as_ref().expect("sampled above");
            let rep =
                crate::autostart::pass(ctx, &**opener, sample, &self.recent, &p, opts).await?;
            all.started.extend(rep.started);
            all.queued.extend(rep.queued);
            all.failed.extend(rep.failed);
            all.would.extend(rep.would);
            if let Some(why) = rep.skipped_reason {
                let note = format!("{}: {why}", p.name);
                all.skipped_reason = Some(match all.skipped_reason.take() {
                    Some(prev) => format!("{prev}; {note}"),
                    None => note,
                });
            }
        }
        Ok(all)
    }

    /// The tick's pass: skipped while another one runs.
    async fn auto_start_tick(&self) {
        let Ok(_one) = self.auto_gate.try_lock() else {
            return;
        };
        match self.auto_start(None, Default::default()).await {
            Ok(r) if !r.started.is_empty() || !r.queued.is_empty() || !r.failed.is_empty() => {
                tracing::info!(started = ?r.started, queued = ?r.queued, failed = ?r.failed, "auto start pass");
            }
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "auto start pass failed"),
        }
    }

    /// The timer pass: a failure is logged and the next tick retries.
    async fn pass(&self) {
        if let Err(e) = self.pass_report().await {
            tracing::warn!(error = %e, "queue pass failed");
        }
    }

    /// `fleet drain`: one queue pass now. With `project`, only that project's runs are
    /// reported; every decision goes to the `drain.log` of its own project.
    async fn drain(&self, project: Option<&str>) -> crate::Result<crate::protocol::DrainReply> {
        let report = self.pass_report().await;
        drain_reply(&*self.store, project, report).await
    }

    async fn pass_report(&self) -> crate::Result<queue::PassReport> {
        self.pass_with_spawner(&self.spawner).await
    }

    async fn pass_with_spawner(&self, spawner: &dyn Spawner) -> crate::Result<queue::PassReport> {
        let _one_at_a_time = self.gate.lock().await;
        // the hub places work on a worker host: nothing queued here is started
        if is_worker(&self.global) {
            self.sync_caffeinate().await;
            crate::link::leftover::explain_queued(&*self.store).await?;
            return Ok(queue::PassReport::default());
        }
        let mut per_project: HashMap<String, Config> = HashMap::new();
        match self.store.list_projects().await {
            Ok(projects) => {
                for p in projects {
                    self.roots
                        .lock()
                        .expect("roots lock")
                        .insert(p.name.clone(), p.root.clone());
                    // cached: a broken file warns once, not on every tick
                    let c = self.cfg_cache.get(&p.name, Some(p.root));
                    per_project.insert(p.name, c);
                }
            }
            Err(e) => tracing::warn!(error = %e, "list projects failed"),
        }
        let cfg_for = |name: &str| per_project.get(name).unwrap_or(&self.global).clone();
        let workers = self.worker_hosts().await;
        self.probe_for_pass().await;
        let outcome = queue::pass_placed(
            &*self.store,
            &LastNetSampler,
            &cfg_for,
            self.clock.as_ref(),
            spawner,
            &self.global.capacity,
            &self.recent,
            &*self.hosts,
            &|name| self.global.host(name).cloned(),
            &workers,
        )
        .await;
        match &outcome {
            Ok(r) => {
                if !r.started.is_empty() || !r.failed.is_empty() {
                    tracing::info!(started = ?r.started, failed = ?r.failed, "queue pass");
                }
                if crate::janitor::disk_refused(r) {
                    self.kick_janitor(crate::janitor::Kick::QueueDisk);
                }
                queue::log_decisions(&self.paths, self.clock.now(), &r.decisions);
            }
            Err(e) => tracing::debug!(error = %e, "queue pass failed"),
        }
        self.sync_caffeinate().await;
        outcome
    }

    /// The pass samples on a runtime thread, where a hung `route` or `pmset` would stall RPCs:
    /// wait for both here, off the runtime, and let the sample take the answers. Nothing is
    /// probed when nothing is queued (the pass then takes no sample).
    async fn probe_for_pass(&self) {
        let queued = self
            .store
            .list_runs(RunFilter {
                state: Some(RunState::Queued),
                ..Default::default()
            })
            .await;
        // on an error the pass reports it itself
        if queued.is_ok_and(|q| q.is_empty()) {
            return;
        }
        let _ =
            tokio::task::spawn_blocking(|| crate::power::network_up(&crate::power::route_bin()))
                .await;
        crate::power::read_power_bounded(
            crate::power::pmset_bin(),
            crate::power::POWER_READ_TIMEOUT,
        )
        .await;
    }

    /// The worker hosts with their load by now; none unless this machine is a coordinator.
    async fn worker_hosts(&self) -> Vec<crate::placement::WorkerHost> {
        let workers = match self.spawner.0.link.get() {
            Some(link) => link.hosts(),
            // the coordinator did not start: what needs a worker host waits
            None => crate::hosts::unlinked(worker_cfgs(&self.global)),
        };
        crate::hosts::loaded(&*self.store, workers).await
    }

    /// The once-per-tick battery reading: advances the no-spawn state with the global `[power]`
    /// settings, one event and one notification per entry.
    async fn power_tick(&self) {
        let (on_ac, pct) = crate::power::read_power_bounded(
            crate::power::pmset_bin(),
            crate::power::POWER_READ_TIMEOUT,
        )
        .await;
        match queue::sync_no_spawn(
            &*self.store,
            &self.spawner.0.hub,
            on_ac,
            pct,
            &self.global.power,
        )
        .await
        {
            Ok(Some(n)) => {
                if let Err(e) = self.spawner.0.notifier.notify("fleet", &n) {
                    tracing::warn!(error = %e, "spawn paused notification failed");
                }
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, "power tick failed"),
        }
    }

    /// Hold the machine awake while workers run on AC power (`power.caffeinate`).
    async fn sync_caffeinate(&self) {
        let live = match self
            .store
            .list_runs(RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await
        {
            Ok(open) => open.iter().filter(|r| queue::holds_slot(r)).count(),
            Err(e) => {
                tracing::warn!(error = %e, "caffeinate: list runs failed");
                return;
            }
        };
        let (on_ac, _) = crate::power::read_power_bounded(
            crate::power::pmset_bin(),
            crate::power::POWER_READ_TIMEOUT,
        )
        .await;
        self.caffeinate.sync(crate::power::caffeinate_wanted(
            self.global.power.caffeinate,
            on_ac,
            live,
        ));
    }
}

/// Runs started while the CLI had another name call that path from their hooks: repoint the
/// open ones at `fleet_bin`. A file that cannot be migrated is logged and skipped.
async fn migrate_hook_aliases(store: &dyn Store, fleet_bin: &Path) {
    if !fleet_bin.exists() {
        tracing::warn!(path = %fleet_bin.display(), "hook migration skipped: no CLI there");
        return;
    }
    let filter = RunFilter {
        open_only: true,
        ..Default::default()
    };
    let runs = match store.list_runs(filter).await {
        Ok(runs) => runs,
        Err(e) => {
            tracing::warn!(error = %e, "hook migration: cannot list runs");
            return;
        }
    };
    for run in runs {
        match crate::guard::migrate_hook_alias(Path::new(&run.run_dir), fleet_bin) {
            Ok(true) => tracing::info!(run_dir = %run.run_dir, "hooks moved to the current CLI"),
            Ok(false) => {}
            Err(e) => tracing::warn!(error = %e, "hook migration skipped"),
        }
    }
}

/// Run until shutdown; returns the process exit code.
pub async fn run(paths: Paths) -> anyhow::Result<i32> {
    // Claim the singleton before touching the store.
    let bound = server::bind(&paths)?;
    // Registered before the slow start-up work: a signal during it still shuts down cleanly.
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let store = Arc::new(TursoStore::open(&paths.db_path, clock.clone()).await?);
    let global = match config::load(&paths, None, &toml::Table::new()) {
        Ok((cfg, _)) => cfg,
        Err(e) => {
            tracing::warn!(error = %e, "config load failed, using defaults");
            config::embedded_default()?
        }
    };
    migrate_hook_aliases(&*store, &paths.fleet_bin).await;
    let tick = global.timers.tick;
    let hub = Hub::new(store.clone(), clock.clone());
    hub.set_state_dir(paths.state_dir.clone());
    hub.set_claude_home(paths.claude_home.clone());
    let notifier: Arc<dyn Notifier> = match global.notifications.backend {
        config::NotifyBackend::Rex => Arc::new(Rex::new(
            hub.dashes.clone(),
            Osascript::from_env(),
            global.notifications.macos,
        )),
        config::NotifyBackend::Osascript => Arc::new(Osascript::from_env()),
    };
    // Consumed by the reconcile wiring (NEEDS_OWNER); held for the daemon's lifetime.
    if let Err(e) = hub.check_reload(env!("CARGO_PKG_VERSION")).await {
        tracing::warn!(error = %e, "reload check failed");
    }
    let idle = DaemonIdle {
        store: store.clone(),
        paths: paths.clone(),
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    let roots: Roots = Arc::default();
    let cfg_roots = roots.clone();
    let worker = is_worker(&global);
    // a worker adopts nothing and runs no queue pass to learn roots: a project is under `hub.root`
    let hub_root = worker.then(|| crate::link::exec::hub_root(&global.hub, &paths.home));
    let cfg_cache = Arc::new(crate::cfgcache::ProjectCfgCache::new(
        paths.clone(),
        global.clone(),
    ));
    let sched_cache = cfg_cache.clone();
    let spawn_ctx = Arc::new(SpawnCtx {
        store: store.clone(),
        hub: hub.clone(),
        term: Arc::new(RexCli::new(paths.rex_bin.clone())),
        notifier: notifier.clone(),
        clock: clock.clone(),
        paths: paths.clone(),
        cfg_for: Arc::new(move |name| {
            let root = cfg_roots.lock().expect("roots lock").get(name).cloned();
            let root = root.or_else(|| {
                let plain = !name.is_empty() && !name.starts_with('.') && !name.contains('/');
                hub_root
                    .as_ref()
                    .filter(|_| plain)
                    .map(|r| r.join(name))
                    .filter(|dir| dir.is_dir())
            });
            cfg_cache.get(name, root)
        }),
        trust_poll: Duration::from_secs(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    });
    let cswap = Arc::new(crate::cswap::CommandSource::new(clock.clone()));
    let _ = spawn_ctx.cswap.set(cswap.clone());
    let opencode = Arc::new(crate::opencode::GoSource::new(clock.clone(), paths.clone()));
    let _ = spawn_ctx.opencode.set(opencode.clone());
    crate::power::set_power_ttl(global.power.cache_ttl);
    let sched = Arc::new(Sched {
        store: store.clone(),
        paths: paths.clone(),
        global: global.clone(),
        cfg_cache: sched_cache,
        recent: RecentSpawns::default(),
        spawner: StartSpawner(spawn_ctx.clone()),
        clock: clock.clone(),
        roots: roots.clone(),
        gate: tokio::sync::Mutex::new(()),
        auto_gate: tokio::sync::Mutex::new(()),
        caffeinate: crate::power::Caffeinate::default(),
        hosts: Arc::new(crate::remote::hostcache::HostCache::new(clock.clone())),
        janitor_running: Arc::default(),
    });
    // one 1Password alert for the checks runner and the tracker sync
    let op_alert = Arc::new(crate::tracker::sync::OpLockAlert::from_ctx(&spawn_ctx));
    // one 1Password cache too: two caches could disagree about the lock and raise it twice
    let op_cache = Arc::new(crate::secrets::Cached::new(
        crate::secrets::OpCli::from_env().with_sink(Arc::new(op_alert.clone())),
    ));
    let checks_runner = Arc::new(
        crate::checks::Runner::new()
            .with_shared_secrets(op_cache.clone(), Arc::new(op_alert.clone())),
    );
    let sync_runner = Arc::new(crate::tracker::sync::SyncRunner::new(op_alert.clone()));
    let tracker_opener: Arc<dyn crate::tracker::TrackerOpener> = Arc::new(
        crate::tracker::sync::RealOpener::new(op_cache.clone())
            .with_github_ref(global.github.token.clone()),
    );
    let _ = spawn_ctx.tracker_opener.set(tracker_opener.clone());
    let review_hook = Arc::new(ReviewHook {
        ctx: spawn_ctx.clone(),
        worker,
    });
    let replayer = Arc::new(Replayer {
        store: store.clone(),
        paths: paths.clone(),
        hook: review_hook.clone(),
        gate: tokio::sync::Mutex::new(()),
    });
    // Before reconcile, which sees only the tabs of this machine.
    if !worker && let Err(e) = crate::ops::repair_moves(&spawn_ctx).await {
        tracing::warn!(error = %e, "moves cut short not repaired");
    }
    // Reconcile with Rex once, then follow its events (which reconcile again on reconnect).
    // The scheduler waits for the first reconcile: it must not requeue a run the scheduler is
    // spawning right now, nor spawn over a tab it has not matched yet.
    let reconciled = Arc::new(tokio::sync::Notify::new());
    let reconciled_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let labels_pending = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rex_task = {
        let ctx = spawn_ctx.clone();
        let reconciled = reconciled.clone();
        let reconciled_once = reconciled_once.clone();
        let roots = roots.clone();
        let labels_pending = labels_pending.clone();
        tokio::spawn(async move {
            // `cfg_for` reads a project's own config through its root
            match ctx.store.list_projects().await {
                Ok(all) => roots
                    .lock()
                    .expect("roots lock")
                    .extend(all.into_iter().map(|p| (p.name, p.root))),
                Err(e) => tracing::warn!(error = %e, "listing projects failed"),
            }
            resolve_labels(&ctx, &labels_pending).await;
            match crate::reconcile::startup(&ctx.hub, &*ctx.notifier, &*ctx.term, &*ctx.clock).await
            {
                Ok(r) if r.deferred => {
                    tracing::warn!("startup reconcile deferred, rex unreachable")
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "startup reconcile failed"),
            }
            reconciled_once.store(true, std::sync::atomic::Ordering::Release);
            reconciled.notify_one();
            if let Err(e) =
                crate::reconcile::run_events(&ctx.hub, &*ctx.notifier, &*ctx.term, &*ctx.clock)
                    .await
            {
                tracing::warn!(error = %e, "rex event stream ended");
            }
        })
    };
    let locks: Arc<std::sync::Mutex<HashMap<u32, LockHold>>> = Arc::default();
    let ntfy = Arc::new(crate::ntfy::Ntfy::new(
        global.ntfy.clone(),
        Arc::new(crate::secrets::Cached::new(
            crate::secrets::OpCli::from_env(),
        )),
        Arc::new(crate::ntfy::IoregAway::from_env()),
    ));
    let last_tick: Arc<std::sync::atomic::AtomicI64> = Arc::default();
    let manage_gate = Arc::new(tokio::sync::Mutex::new(()));
    let handler: Arc<dyn Handler> = Arc::new(DaemonHandler {
        manage_gate: manage_gate.clone(),
        ntfy: ntfy.clone(),
        exit: tx,
        pending: std::sync::Mutex::new(None),
        store: store.clone(),
        paths: paths.clone(),
        locks: locks.clone(),
        hub: hub.clone(),
        spawn: spawn_ctx.clone(),
        checks: checks_runner.clone(),
        sched: sched.clone(),
        roots,
        enqueued: std::sync::Mutex::new(0),
        replayer: replayer.clone(),
        reconciled_once,
        tracker_opener: tracker_opener.clone(),
        sync_runner: sync_runner.clone(),
        started: std::time::Instant::now(),
        last_tick: last_tick.clone(),
    });
    let replay_every = crate::spool::replay_interval_env(global.timers.spool_replay)
        .max(Duration::from_millis(20));
    let tick_every = tick.max(Duration::from_millis(50));
    let liveness = Arc::new(crate::liveness::Liveness::new());
    let unseen = Arc::new(crate::supervise::unseen::Unseen::new());

    // Nothing slow runs in this task: every accept waits for the loop below, so the socket is
    // served from its own task and the periodic work from two more. Each of those loops runs
    // its passes one at a time, and a pass that overruns delays its next tick (never bursts).
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    if let Err(e) = crate::spawn::settle_inboxes(&spawn_ctx).await {
        tracing::warn!(error = %e, "placed inboxes not settled");
    }
    if let Err(e) = crate::link::start(&spawn_ctx, review_hook, stop_rx.clone()).await {
        tracing::warn!(error = %e, "link start failed");
    }
    let mut server_task = {
        let paths = paths.clone();
        tokio::spawn(async move { server::serve_bound(&paths, bound, handler).await })
    };
    // idle until the global config has a cswap account; added accounts are seen without a restart
    let cswap_task = {
        let (paths, global, mut stop) = (paths.clone(), global.clone(), stop_rx.clone());
        let opencode = opencode.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = tick.tick() => {
                        let cfg = config::load(&paths, None, &toml::Table::new())
                            .map_or_else(|_| global.clone(), |(c, _)| c);
                        cswap.poll(&cfg).await;
                        opencode.poll(&cfg).await;
                    }
                }
            }
        })
    };
    let replay_task = {
        let (ctx, replayer, mut stop) = (spawn_ctx.clone(), replayer.clone(), stop_rx.clone());
        tokio::spawn(async move {
            if !worker {
                // a host takes some seconds to connect to a new fleetd
                settle_left_over(&ctx, Duration::from_secs(60)).await;
            }
            replayer.run().await;
            let mut tick = tokio::time::interval(replay_every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = tick.tick() => replayer.run().await,
                }
            }
        })
    };
    // Own task: reading old transcripts delays neither the start nor a request.
    let backfill_task = {
        let (ctx, stop) = (spawn_ctx.clone(), stop_rx.clone());
        tokio::spawn(async move {
            if let Err(e) = crate::review::backfill_tokens(&ctx, &stop).await {
                tracing::warn!(error = %e, "review token backfill failed");
            }
        })
    };
    // Own task: the Rex/osascript path never waits on ntfy.
    let ntfy_task = global.ntfy.enabled.then(|| {
        tokio::spawn(crate::ntfy::run_listener(
            ntfy.clone(),
            store.clone(),
            clock.clone(),
            Duration::from_secs(1),
            stop_rx.clone(),
        ))
    });
    let tick_task = {
        let (ctx, sched, hub, mut stop) = (
            spawn_ctx.clone(),
            sched.clone(),
            hub.clone(),
            stop_rx.clone(),
        );
        let (store, db_path, clock) = (store.clone(), paths.db_path.clone(), clock.clone());
        let last_tick = last_tick.clone();
        let (locks, liveness, unseen) = (locks.clone(), liveness.clone(), unseen.clone());
        let (sync_runner, tracker_opener) = (sync_runner.clone(), tracker_opener.clone());
        let idle_every = global.timers.idle_every;
        let labels_pending = labels_pending.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = reconciled.notified() => {}
                _ = stop.changed() => return,
            }
            let prune_gate = Arc::new(tokio::sync::Mutex::new(()));
            let sweep_gate = Arc::new(tokio::sync::Mutex::new(()));
            let inbox_gate = Arc::new(tokio::sync::Mutex::new(()));
            let label_gate = Arc::new(tokio::sync::Mutex::new(()));
            let mut interval = tokio::time::interval(tick_every);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = interval.tick() => {}
                }
                last_tick.store(
                    clock.now().as_second(),
                    std::sync::atomic::Ordering::Relaxed,
                );
                // Liveness first: a dead worker is requeued with priority and the scheduler
                // places it before anything else.
                let held = {
                    let mut g = locks.lock().expect("locks lock");
                    g.retain(|_, h| crate::buildlock::pid_alive(h.pid));
                    crate::liveness::live_holder_dirs(
                        g.values().map(|h| (h.pid, h.run_dir.clone())),
                    )
                };
                if labels_pending.load(std::sync::atomic::Ordering::Acquire) {
                    resolve_labels(&ctx, &labels_pending).await;
                }
                // pending account switches; a deferred relaunch is retried by liveness
                if let Err(e) = crate::switch::tick(&ctx).await {
                    tracing::warn!(error = %e, "switch pass failed");
                }
                if let Err(e) = liveness.pass(&ctx, &held).await {
                    tracing::warn!(error = %e, "liveness pass failed");
                }
                if let Err(e) = unseen.pass(&ctx).await {
                    tracing::warn!(error = %e, "unseen pass failed");
                }
                sched.power_tick().await;
                sched.pass().await;
                {
                    // types into tabs: its own task, never the tick; hub and worker hosts alike
                    let (c, gate) = (ctx.clone(), inbox_gate.clone());
                    tokio::spawn(async move {
                        let Ok(_one) = gate.try_lock_owned() else {
                            return;
                        };
                        if let Err(e) = crate::inbox::pass(&c).await {
                            tracing::warn!(error = %e, "inbox pass failed");
                        }
                    });
                }
                {
                    // its own task: a slow Rex holds up no other work
                    let (c, gate) = (ctx.clone(), label_gate.clone());
                    tokio::spawn(async move {
                        let Ok(_one) = gate.try_lock_owned() else {
                            return;
                        };
                        if let Err(e) = crate::labels::pass(&c).await {
                            tracing::warn!(error = %e, "label pass failed");
                        }
                    });
                }
                // checks, tracker sync and automation belong to the hub
                if !worker {
                    {
                        // signals stored for a run that could not take them; the hook may open a
                        // tab: its own task, never the tick
                        let (c, gate) = (ctx.clone(), sweep_gate.clone());
                        tokio::spawn(async move {
                            let Ok(_one) = gate.try_lock_owned() else {
                                return;
                            };
                            if let Err(e) = crate::link::apply::periodic_sweep(&c).await {
                                tracing::warn!(error = %e, "stored signal pass failed");
                            }
                        });
                    }
                    {
                        let (r, c) = (checks_runner.clone(), ctx.clone());
                        tokio::spawn(async move { Box::pin(r.run_once(&c)).await });
                    }
                    {
                        let (r, c, o) = (sync_runner.clone(), ctx.clone(), tracker_opener.clone());
                        tokio::spawn(async move {
                            let net = tokio::task::spawn_blocking(|| {
                                crate::power::network_up(&crate::power::route_bin())
                            })
                            .await
                            .ok()
                            .flatten();
                            r.tick(&c, &*o, net).await;
                            if let Err(e) = crate::tracker::outbox::tick(&c, &*o, net, 50).await {
                                tracing::warn!(error = %e, "tracker outbox drain failed");
                            }
                        });
                    }
                    {
                        // auto start reads the mirror the sync keeps; its own task, never the tick
                        let s = sched.clone();
                        tokio::spawn(async move { s.auto_start_tick().await });
                    }
                    {
                        // reads the store and may open a tab: its own task, never the tick
                        let c = ctx.clone();
                        let gate = manage_gate.clone();
                        tokio::spawn(async move {
                            // one pass at a time: a slow Rex must not stack passes
                            let Ok(_one) = gate.try_lock_owned() else {
                                return;
                            };
                            if let Err(e) = crate::automanage::pass(&c).await {
                                tracing::warn!(error = %e, "auto manage pass failed");
                            }
                        });
                    }
                }
                {
                    // once a day: archive old closed runs, trim drain logs
                    let (c, gate, days) =
                        (ctx.clone(), prune_gate.clone(), sched.global.prune.days);
                    tokio::spawn(async move {
                        let Ok(_one) = gate.try_lock_owned() else {
                            return;
                        };
                        match crate::prune::daily(&c, days).await {
                            Ok(Some(lines)) if !lines.is_empty() => {
                                tracing::info!(archived = lines.len(), "daily prune");
                            }
                            Ok(_) => {}
                            Err(e) => tracing::warn!(error = %e, "daily prune failed"),
                        }
                    });
                }
                if let Err(e) = hub.idle_tick(&idle, idle_every).await {
                    tracing::warn!(error = %e, "idle tick failed");
                }
                if let Err(e) = crate::backup::nightly(&*store, &db_path, clock.as_ref()).await {
                    tracing::warn!(error = %e, "database backup failed");
                }
                sched.kick_janitor(crate::janitor::Kick::Tick);
            }
        })
    };
    // Remote host samples every 60 s, off the runtime threads; the queue only reads the cache.
    let hosts_task = {
        let (cache, rex, mut stop) = (sched.hosts.clone(), paths.rex_bin.clone(), stop_rx.clone());
        let host_cfgs = global.hosts.clone();
        tokio::spawn(async move {
            if host_cfgs.is_empty() {
                return;
            }
            // `FLEET_TEST_HOST_SAMPLE_MS` shortens the interval for tests.
            let period = std::env::var("FLEET_TEST_HOST_SAMPLE_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|ms| *ms > 0)
                .map_or(Duration::from_secs(60), Duration::from_millis);
            let mut every = tokio::time::interval(period);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = every.tick() => {}
                }
                let (c, h, r) = (cache.clone(), host_cfgs.clone(), rex.clone());
                if let Err(e) = tokio::task::spawn_blocking(move || c.refresh_all(&h, &r)).await {
                    tracing::warn!(error = %e, "host sampler failed");
                }
            }
        })
    };
    // biased, the RPC first: a deliberate stop wins over a signal that is ready with it.
    let (code, cause) = tokio::select! {
        biased;
        Some(code) = rx.recv() => {
            (code, if code == EXIT_RESTART { "restart" } else { "rpc shutdown" })
        }
        r = &mut server_task => {
            // serve only returns on a bind failure or accept error.
            r??;
            (0, "other")
        }
        _ = term.recv() => (EXIT_SIGTERM, "SIGTERM"),
        _ = int.recv() => (0, "SIGINT"),
    };
    rex_task.abort();
    cswap_task.abort();
    hosts_task.abort();
    if let Some(t) = &ntfy_task {
        t.abort();
    }
    // no pass starts another launch from here on
    spawn_ctx.run_locks.stop_launches();
    let _ = stop_tx.send(true);
    // Let a pass that is mid-spawn finish (a tab opened but not recorded is what startup then
    // has to untangle), then the launches left waiting for opencode: whatever is stuck beyond
    // that is dropped.
    let grace = test_grace().unwrap_or_else(|| shutdown_grace(code, cfg!(target_os = "macos")));
    let shared = tokio::time::Instant::now() + grace.shared;
    for t in [replay_task, tick_task, backfill_task] {
        let abort = t.abort_handle();
        if tokio::time::timeout_at(shared, t).await.is_err() {
            abort.abort();
        }
    }
    let launches = spawn_ctx.run_locks.launches.wait();
    let _ = tokio::time::timeout_at(shared + grace.launches, launches).await;
    server_task.abort();
    let _ = std::fs::remove_file(&paths.socket_path);
    tracing::info!(code, cause = %cause, "fleetd exiting");
    Ok(code)
}

/// The `drain` reply for one pass. A failed pass is an error the owner sees (the timer pass logs
/// it and retries instead). Only `project`'s runs are reported when it is given.
async fn drain_reply(
    store: &dyn crate::store::Store,
    project: Option<&str>,
    report: crate::Result<queue::PassReport>,
) -> crate::Result<crate::protocol::DrainReply> {
    let report = report?;
    let mut reply = crate::protocol::DrainReply::default();
    let mine = |p: &str| project.is_none_or(|want| want == p);
    for id in &report.started {
        let r = store.get_run(*id).await?;
        if mine(&r.project) {
            reply.started.push(format!("{}/{}", r.project, r.ticket));
        }
    }
    for (id, e) in &report.failed {
        let r = store.get_run(*id).await?;
        if mine(&r.project) {
            reply
                .failed
                .push(format!("{}/{}: {e}", r.project, r.ticket));
        }
    }
    let queued = store
        .list_runs(RunFilter {
            state: Some(RunState::Queued),
            ..Default::default()
        })
        .await?;
    for r in queued.into_iter().filter(|r| mine(&r.project)) {
        let why = r.waiting_reason.as_deref().unwrap_or("queued");
        reply
            .queued
            .push(format!("{}/{}: {why}", r.project, r.ticket));
    }
    Ok(reply)
}

#[cfg(test)]
mod drain_tests {
    use super::*;

    #[tokio::test]
    async fn drain_returns_the_pass_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let clock: Arc<dyn Clock> = Arc::new(crate::clock::FakeClock::new(
            "2020-01-01T00:00:00Z".parse().unwrap(),
        ));
        let store = TursoStore::open(&dir.path().join("fleet.db"), clock)
            .await
            .unwrap();
        let err = drain_reply(&store, None, Err(crate::Error::Other("store gone".into()))).await;
        assert!(err.unwrap_err().to_string().contains("store gone"));
        let ok = drain_reply(&store, None, Ok(queue::PassReport::default())).await;
        assert!(ok.unwrap().queued.is_empty());
    }
}

#[cfg(test)]
mod hook_migration_tests {
    use super::*;
    use crate::config::ExecLevel;
    use crate::paths::RunKind;
    use crate::store::NewRun;

    // never trade a hook that may work for one that names a missing binary
    #[tokio::test]
    async fn missing_cli_leaves_the_alias_hooks() {
        let t = tempfile::tempdir().unwrap();
        let store = TursoStore::open(&t.path().join("fleet.db"), Arc::new(SystemClock))
            .await
            .unwrap();
        let run_dir = t.path().join("work-1");
        std::fs::create_dir_all(&run_dir).unwrap();
        let settings = crate::hooks::settings_hooks(Path::new("/old/fleet-next"), &run_dir);
        let text = json!({"hooks": settings}).to_string();
        std::fs::write(run_dir.join("settings.json"), &text).unwrap();
        store
            .insert_run(NewRun {
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: run_dir.clone(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
                requires: Vec::new(),
            })
            .await
            .unwrap();

        migrate_hook_aliases(&store, &t.path().join("gone/fleet")).await;

        let now = std::fs::read_to_string(run_dir.join("settings.json")).unwrap();
        assert_eq!(now, text);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(g: Grace) -> (u64, u64) {
        (g.shared.as_secs(), g.launches.as_secs())
    }

    #[test]
    fn the_shutdown_grace_depends_on_who_asked_and_where() {
        for macos in [true, false] {
            // `shutdown` with and without restart (SIGINT exits 0 too)
            assert_eq!(secs(shutdown_grace(EXIT_RESTART, macos)), (10, 5));
            assert_eq!(secs(shutdown_grace(0, macos)), (10, 5));
        }
        assert_eq!(secs(shutdown_grace(EXIT_SIGTERM, true)), (3, 1));
        assert_eq!(secs(shutdown_grace(EXIT_SIGTERM, false)), (10, 5));
    }

    #[test]
    fn blocking_work_fits_under_the_launchd_kill() {
        let g = shutdown_grace(EXIT_SIGTERM, true);
        let whole = g.shared + g.launches + blocking_grace(EXIT_SIGTERM, true);
        assert!(whole < Duration::from_secs(5), "{whole:?}");
        for (code, macos) in [(EXIT_SIGTERM, false), (EXIT_RESTART, true), (0, true)] {
            assert_eq!(blocking_grace(code, macos), Duration::from_secs(2));
        }
    }

    #[test]
    fn a_client_outwaits_the_shutdown_of_the_daemon_it_replaces() {
        let g = shutdown_grace(EXIT_RESTART, true);
        let whole = g.shared + g.launches + blocking_grace(EXIT_RESTART, true);
        assert!(crate::rpc::client::RESTART_WAIT > whole);
    }

    #[test]
    fn host_errors_have_their_own_codes() {
        let text = || "host vm: x".to_string();
        for (e, code) in [
            (crate::Error::HostAway(text()), ERR_HOST_AWAY),
            (crate::Error::HostRefused(text()), ERR_HOST_REFUSED),
            (crate::Error::HostUnclear(text()), ERR_HOST_UNCLEAR),
        ] {
            let got = op_err(e);
            assert_eq!((got.code, got.message), (code, text()));
        }
    }
}
