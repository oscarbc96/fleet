mod fake_store;

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use fleet_orchestrator::Result;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::hooks;
use fleet_orchestrator::liveness::{Liveness, PassReport};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::RunRef;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunRow, Store, Verdict};
use tempfile::TempDir;

#[derive(Default)]
struct Rec {
    raised: Mutex<Vec<String>>,
    cleared: Mutex<Vec<String>>,
}

impl Notifier for Rec {
    fn notify(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    fn needs_owner(&self, _t: &str, reason: &str, _title: &str, _body: &str) -> Result<Handoff> {
        self.raised.lock().unwrap().push(reason.to_owned());
        Ok(Handoff::Delivered)
    }
    fn clear(&self, _t: &str, reason: &str) -> Result<()> {
        self.cleared.lock().unwrap().push(reason.to_owned());
        Ok(())
    }
}

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    rec: Arc<Rec>,
    live: Liveness,
    project: Project,
    cfg: Config,
}

const T0: &str = "2026-12-19T10:00:00Z";
const TICK: u64 = 5;

fn st(secs: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs as u64)
}

impl Fx {
    async fn new() -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state");
        let root = t.join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        for id in ["T-1", "T-2"] {
            fs::write(
                root.join(format!(".fleet/tickets/{id}.md")),
                format!("---\nid: {id}\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n"),
            )
            .unwrap();
        }
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        let state_s = state.display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BIN" => Some(t.join("bin/fleet-next").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            _ => None,
        });
        let cfg = config::embedded_default().unwrap();
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new(T0.parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let rec = Arc::new(Rec::default());
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: rec.clone(),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
        };
        Fx {
            dir,
            ctx,
            store,
            clock,
            rec,
            live: Liveness::default(),
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
        }
    }

    fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    fn run_dir(&self, ticket: &str) -> PathBuf {
        self.dir
            .path()
            .join(format!("state/runs/demo/{ticket}/work-1"))
    }

    /// Spawn a running run; every file the spawn wrote is back-dated to the fake clock.
    async fn spawn(&self, ticket: &str) -> RunRow {
        self.spawn_on(ticket, None).await
    }

    async fn spawn_on(&self, ticket: &str, runtime: Option<&str>) -> RunRow {
        let params = SpawnParams {
            project_root: self.project.root.display().to_string(),
            ticket: ticket.into(),
            runtime: runtime.map(str::to_owned),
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
        };
        let run = spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &params)
            .await
            .unwrap();
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        let status = self.run_dir(ticket).join("status");
        let f = fs::OpenOptions::new().write(true).open(status).unwrap();
        f.set_modified(st(self.now())).unwrap();
        self.store.get_run(run.id).await.unwrap()
    }

    async fn pass(&self, locks: &HashSet<String>) -> PassReport {
        self.live.pass(&self.ctx, locks).await.unwrap()
    }

    /// Advance in tick-sized steps (a bigger jump looks like a sleep) and pass at each one.
    async fn run_for(&self, secs: u64, locks: &HashSet<String>) -> Vec<PassReport> {
        let mut out = Vec::new();
        for _ in 0..secs / TICK {
            self.clock.advance(Duration::from_secs(TICK));
            out.push(self.pass(locks).await);
        }
        out
    }

    async fn row(&self, id: i64) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    fn windows(&self) -> usize {
        fs::read_to_string(self.dir.path().join("rex/calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }
}

fn none() -> HashSet<String> {
    HashSet::new()
}

fn flagged(rs: &[PassReport]) -> usize {
    rs.iter().map(|r| r.stalled.len()).sum()
}

#[tokio::test]
async fn quiet_run_flagged_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let rs = fx.run_for(9 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    let rs = fx.run_for(2 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1);
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["stalled".to_string()]);
    let rs = fx.run_for(60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert_eq!(fx.rec.raised.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn beat_clears_stall() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    hooks::touch(&fx.run_dir("T-1"), st(fx.now())).unwrap();
    let rs = fx.run_for(TICK, &none()).await;
    assert_eq!(rs.iter().map(|r| r.cleared.len()).sum::<usize>(), 1);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    assert_eq!(*fx.rec.cleared.lock().unwrap(), vec!["stalled".to_string()]);
}

#[tokio::test]
async fn blocked_run_never_stalls() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn long_tool_call_is_active() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let dir = fx.run_dir("T-1");
    hooks::beat(&dir, Some("gh run watch 1"), st(fx.now())).unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0, "a tool call 30 min old is one long call");
    let rs = fx.run_for(31 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1, "past tool_max the call no longer counts");
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test]
async fn lock_holder_is_active() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let locks: HashSet<String> = [run.run_dir.clone()].into();
    fx.pass(&locks).await;
    let rs = fx.run_for(30 * 60, &locks).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn sleep_gap_resets_stall_timers() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(TICK, &none()).await;
    fx.clock.sleep(Duration::from_secs(2 * 3600));
    let r = fx.pass(&none()).await;
    assert!(
        r.stalled.is_empty(),
        "the sleep is not the worker's silence"
    );
    let rs = fx.run_for(9 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    let rs = fx.run_for(2 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1);
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test]
async fn slow_pass_is_not_a_sleep() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(9 * 60, &none()).await;
    // a pass that took a minute (inline launches, a long gate wait): time really passed
    fx.clock.advance(Duration::from_secs(120));
    let r = fx.pass(&none()).await;
    assert_eq!(
        r.stalled,
        vec![run.id],
        "a slow tick must not reset the timers"
    );
}

#[tokio::test]
async fn sleep_never_clears_a_raised_stall() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.clock.sleep(Duration::from_secs(3600));
    let r = fx.pass(&none()).await;
    assert!(r.cleared.is_empty(), "a sleep is not activity");
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert!(fx.rec.cleared.lock().unwrap().is_empty());
    // real activity after the wake still clears it
    fx.clock.advance(Duration::from_secs(TICK));
    let f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(fx.run_dir("T-1").join("beat"))
        .unwrap();
    f.set_modified(st(fx.now())).unwrap();
    let r = fx.pass(&none()).await;
    assert_eq!(r.cleared, vec![run.id]);
}

#[tokio::test]
async fn restart_never_clears_a_raised_stall() {
    let mut fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.live = Liveness::new(); // fleetd restarted: its first pass counts as a wake
    fx.clock.advance(Duration::from_secs(TICK));
    let r = fx.pass(&none()).await;
    assert!(r.cleared.is_empty());
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

async fn kill(fx: &Fx, run: &RunRow) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let _ = fs::remove_file(
        fx.dir
            .path()
            .join("rex/alive")
            .join(l.block_id.as_deref().unwrap()),
    );
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
}

/// Stand-in for the scheduler: place a queued run.
async fn place(fx: &Fx, run: &RunRow) {
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
}

#[tokio::test]
async fn dead_worker_requeued_with_priority_then_relaunched() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let before = fx.windows();
    kill(&fx, &run).await;
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued, "goes through the queue");
    assert!(row.priority > 0, "placed first");
    assert_eq!(row.fail_kind, None);
    assert_eq!(fx.windows(), before, "liveness never spawns");
    place(&fx, &run).await;
    assert_eq!(fx.windows(), before + 1);
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
}

#[tokio::test]
async fn dead_worker_keeps_its_slot_until_requeued() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    assert!(fleet_orchestrator::queue::holds_slot(&fx.row(run.id).await));
    fx.pass(&none()).await;
    assert!(!fleet_orchestrator::queue::holds_slot(
        &fx.row(run.id).await
    ));
}

#[tokio::test]
async fn fourth_death_in_hour_raises_relaunch_cap() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    for _ in 0..3 {
        kill(&fx, &run).await;
        fx.clock.advance(Duration::from_secs(60));
        let r = fx.pass(&none()).await;
        assert_eq!(r.relaunched, vec![run.id]);
        place(&fx, &run).await;
    }
    kill(&fx, &run).await;
    fx.clock.advance(Duration::from_secs(60));
    let r = fx.pass(&none()).await;
    assert!(r.relaunched.is_empty());
    assert_eq!(r.capped, vec![run.id]);
    assert_eq!(
        fx.row(run.id).await.fail_kind.as_deref(),
        Some("relaunch_cap")
    );
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["relaunch_cap".to_string()]
    );
    let r = fx.pass(&none()).await;
    assert!(r.capped.is_empty() && r.relaunched.is_empty());
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 4);
}

#[tokio::test]
async fn relaunch_failing_before_a_launch_row_is_not_retried() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fs::remove_file(fx.run_dir("T-1").join("spawn.json")).unwrap();
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let _ = spawn::start(&fx.ctx, run.id).await;
    let mut attempts = 0;
    for _ in 0..20 {
        fx.clock.advance(Duration::from_secs(5));
        attempts += fx.pass(&none()).await.relaunched.len();
    }
    assert_eq!(attempts, 0, "a failed placement is the owner's to handle");
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn leaving_running_clears_the_stall_flag() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    let rs = fx.run_for(TICK, &none()).await;
    assert_eq!(rs.iter().map(|r| r.cleared.len()).sum::<usize>(), 1);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    assert_eq!(*fx.rec.cleared.lock().unwrap(), vec!["stalled".to_string()]);
}

#[tokio::test]
async fn review_and_closing_never_flagged() {
    let fx = Fx::new().await;
    let a = fx.spawn("T-1").await;
    let b = fx.spawn("T-2").await;
    fx.store
        .transition(a.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .transition(b.id, RunState::Closing, Cause::Worker, None)
        .await
        .unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
}

#[tokio::test]
async fn first_pass_after_start_resets_timers() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.clock.advance(Duration::from_secs(3 * 3600));
    let r = fx.pass(&none()).await;
    assert!(r.stalled.is_empty());
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn dead_lock_holders_are_dropped() {
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let dead = child.id();
    child.wait().unwrap();
    let held = fleet_orchestrator::liveness::live_holder_dirs([
        (std::process::id(), Some("/r/a".to_string())),
        (dead, Some("/r/b".to_string())),
        (std::process::id(), None),
    ]);
    assert_eq!(held, HashSet::from(["/r/a".to_string()]));
}

#[tokio::test]
async fn closing_a_requeued_dead_worker_takes_the_full_close_path() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fs::write(
        fx.run_dir("T-1").join("worker.log"),
        "token ghp_aaaaaaaaaaaaaaaaaaaa\n",
    )
    .unwrap();
    kill(&fx, &run).await;
    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Queued);
    let r = RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: run.kind,
    };
    ops::close(&fx.ctx, &r, Verdict::Stopped, None)
        .await
        .unwrap();
    assert_eq!(fx.row(run.id).await.state, RunState::Closed);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(fake_store::has_outcome(&fx.store, &l, run.id).await);
    let log = fs::read_to_string(fx.run_dir("T-1").join("worker.log")).unwrap();
    assert!(!log.contains("ghp_"), "{log}");
}

#[tokio::test]
async fn placement_closes_the_dead_tab_and_resets_priority() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fx.pass(&none()).await;
    assert!(fx.row(run.id).await.priority > 0);
    place(&fx, &run).await;
    let calls = fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap();
    assert!(
        calls.contains("close_window") && calls.contains("w1"),
        "{calls}"
    );
    assert_eq!(fx.row(run.id).await.priority, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requeued_run_is_never_claimable_with_its_old_params() {
    let fx = Arc::new(Fx::new().await);
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    let seen = Arc::new(Mutex::new(None::<i64>));
    let poller = {
        let (store, seen, id) = (fx.store.clone(), seen.clone(), run.id);
        tokio::spawn(async move {
            loop {
                let r = store.get_run(id).await.unwrap();
                if r.state == RunState::Queued {
                    *seen.lock().unwrap() = Some(r.priority);
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
    };
    fx.pass(&none()).await;
    poller.await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        Some(1000),
        "the first moment the run is queued, its params are already final"
    );
}

#[tokio::test]
async fn rate_limited_death_waits_out_the_limit() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 600))
        .await
        .unwrap();
    let r = fx.pass(&none()).await;
    assert!(r.relaunched.is_empty(), "not at once on the same model");
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    fx.clock.advance(Duration::from_secs(601));
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.limited_until, None);
}

#[tokio::test]
async fn runtime_without_hooks_is_never_flagged_stalled() {
    let mut fx = Fx::new().await;
    let plain = config::RuntimeCfg {
        command: "true".into(),
        args: vec![],
        model_flag: None,
        effort_flag: None,
        hooks: false,
    };
    fx.cfg.runtimes.insert("plain".into(), plain);
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = fx.spawn_on("T-1", Some("plain")).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0, "no hooks, no beats, no false stall");
    assert!(fx.row(run.id).await.stalled_at.is_none());
}
