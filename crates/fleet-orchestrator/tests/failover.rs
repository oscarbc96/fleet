mod fake_store;

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use fleet_orchestrator::Result;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::failover::{self, Class};
use fleet_orchestrator::liveness::{Liveness, PassReport};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::HookStatusParams;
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
    ctx: Arc<SpawnCtx>,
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
        Fx::with(|_| {}).await
    }

    async fn with(edit: impl FnOnce(&mut Config)) -> Fx {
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
        let mut cfg = config::embedded_default().unwrap();
        let claude = cfg.runtimes["claude"].clone();
        cfg.runtimes.insert("opencode".into(), claude);
        cfg.failover_chain.insert(
            "coder".into(),
            vec![
                "claude:sonnet".into(),
                "claude:opus".into(),
                "opencode:big".into(),
            ],
        );
        edit(&mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new(T0.parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let rec = Arc::new(Rec::default());
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: rec.clone(),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
        });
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

    fn rref(&self, ticket: &str) -> RunRef {
        RunRef {
            project: "demo".into(),
            ticket: ticket.into(),
            kind: fleet_orchestrator::paths::RunKind::Work,
        }
    }

    fn said(&self, text: &str) -> usize {
        fs::read_to_string(self.dir.path().join("rex/sent.log"))
            .unwrap_or_default()
            .matches(text)
            .count()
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
        self.spawn_with(ticket, Some("sonnet")).await
    }

    async fn spawn_with(&self, ticket: &str, model: Option<&str>) -> RunRow {
        let params = SpawnParams {
            project_root: self.project.root.display().to_string(),
            ticket: ticket.into(),
            runtime: None,
            persona: None,
            model: model.map(str::to_owned),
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
}

fn none() -> HashSet<String> {
    HashSet::new()
}

fn cfg_of(failover: &str, chain: &[&str]) -> Config {
    let mut cfg = config::embedded_default().unwrap();
    let steps = failover
        .split(',')
        .map(|s| match s {
            "account" => config::FailoverStep::Account,
            "model" => config::FailoverStep::Model,
            _ => config::FailoverStep::Runtime,
        })
        .collect();
    cfg.failover = steps;
    cfg.failover_chain.insert(
        "coder".into(),
        chain.iter().map(|s| s.to_string()).collect(),
    );
    cfg
}

const CHAIN: [&str; 3] = ["claude:sonnet", "claude:opus", "opencode:big"];

fn nx(cfg: &Config, rt: &str, model: Option<&str>) -> Option<(String, Option<String>)> {
    failover::next(cfg, "coder", rt, model)
}

fn pair(rt: &str, m: &str) -> Option<(String, Option<String>)> {
    Some((rt.into(), Some(m.into())))
}

#[test]
fn classify_table() {
    for k in ["billing_error", "authentication_failed", "server_error"] {
        assert_eq!(failover::classify(k), Class::Failover, "{k}");
    }
    assert_eq!(failover::classify("rate_limit"), Class::Limit);
    for k in ["", "unknown", "max_output_tokens", "invalid_request"] {
        assert_eq!(failover::classify(k), Class::Other, "{k}");
    }
}

#[test]
fn next_model_then_runtime() {
    let cfg = cfg_of("account,model,runtime", &CHAIN);
    assert_eq!(nx(&cfg, "claude", Some("sonnet")), pair("claude", "opus"));
    assert_eq!(nx(&cfg, "claude", Some("opus")), pair("opencode", "big"));
    assert_eq!(nx(&cfg, "opencode", Some("big")), None);
}

#[test]
fn runtime_only_steps_skip_models() {
    let cfg = cfg_of("runtime", &CHAIN);
    assert_eq!(nx(&cfg, "claude", Some("sonnet")), pair("opencode", "big"));
    assert_eq!(nx(&cfg, "opencode", Some("big")), None);
}

#[test]
fn run_outside_the_chain_starts_before_entry_zero() {
    let cfg = cfg_of("model,runtime", &CHAIN);
    assert_eq!(nx(&cfg, "claude", Some("haiku")), pair("claude", "sonnet"));
    assert_eq!(nx(&cfg, "claude", None), pair("claude", "sonnet"));
    let none_chain = cfg_of("model,runtime", &[]);
    assert_eq!(nx(&none_chain, "claude", Some("sonnet")), None);
}

#[tokio::test]
async fn on_exit_overrides_follow_prog_kind() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let cfg = cfg_of("model,runtime", &CHAIN);
    let row = error_status(&fx, &run, "billing_error").await;
    let o = failover::on_exit(&cfg, &row);
    assert_eq!(o.runtime.as_deref(), Some("claude"));
    assert_eq!(o.model.as_deref(), Some("opus"));
    let row = error_status(&fx, &run, "rate_limit").await;
    let o = failover::on_exit(&cfg, &row);
    assert!(o.runtime.is_none() && o.model.is_none());
}

fn events_of(all: Vec<fleet_orchestrator::store::EventRow>, kind: &str) -> usize {
    all.iter().filter(|e| e.kind == kind).count()
}

async fn error_status(fx: &Fx, run: &RunRow, kind: &str) -> RunRow {
    fx.store
        .set_program_status(run.id, Some("error"), Some(kind), Some("boom"))
        .await
        .unwrap();
    fx.row(run.id).await
}

#[tokio::test]
async fn billing_error_relaunches_next_entry() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
        .await
        .unwrap();
    let ls = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(ls.len(), 2);
    assert_eq!(ls[1].runtime.as_deref(), Some("claude"));
    assert_eq!(ls[1].model.as_deref(), Some("opus"));
    let evs = fx
        .store
        .events_after(0, Default::default(), 1000)
        .await
        .unwrap();
    assert_eq!(events_of(evs.clone(), "FAILOVER"), 1);
    let line = evs.iter().find(|e| e.kind == "FAILOVER").unwrap();
    assert!(!line.judgment);
    assert!(
        fleet_orchestrator::events::format_line(line)
            .contains("claude:sonnet -> claude:opus (billing_error)")
    );
    assert_eq!(fx.row(run.id).await.model.as_deref(), Some("opus"));
}

#[tokio::test]
async fn end_of_chain_fails_and_notifies_once() {
    let fx = Fx::with(|c| {
        c.failover_chain
            .insert("coder".into(), vec!["claude:opus".into()]);
    })
    .await;
    let run = fx.spawn_with("T-1", Some("opus")).await;
    let row = error_status(&fx, &run, "server_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("server_error"))
        .await
        .unwrap();
    failover::on_status(&fx.ctx, &row, "error", Some("server_error"))
        .await
        .unwrap();
    let after = fx.row(run.id).await;
    assert_eq!(after.state, RunState::Failed);
    assert_eq!(after.fail_kind.as_deref(), Some("failover_end"));
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["failover_end".to_string()]
    );
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn rate_limit_waits_and_continues() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    assert_eq!(fx.row(run.id).await.limited_until, Some(fx.now() + 30 * 60));
    let rs = fx.run_for(20 * 60, &none()).await;
    assert_eq!(rs.iter().map(|r| r.stalled.len()).sum::<usize>(), 0);
    assert_eq!(fx.said("continue"), 0);
    fx.run_for(11 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    assert_eq!(fx.row(run.id).await.limited_until, None);
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1, "once");
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn failing_continue_flags_stalled_after_three_attempts() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    fs::write(fx.dir.path().join("rex/fail"), "1").unwrap();
    // 30 min wait, then every pass tries `continue` and fails
    fx.run_for(31 * 60, &none()).await;
    let after = fx.row(run.id).await;
    assert!(after.stalled_at.is_some(), "flagged stalled");
    assert_eq!(after.limited_until, None, "stops retrying");
    assert_eq!(
        fx.rec.raised.lock().unwrap().as_slice(),
        ["stalled"],
        "raised once"
    );
    fs::remove_file(fx.dir.path().join("rex/fail")).unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0, "no more attempts");
}

#[tokio::test]
async fn continue_stall_flag_is_kept_until_activity_resumes() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    // a short wait: the three failed continues end well inside stale_after
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 30))
        .await
        .unwrap();
    fs::write(fx.dir.path().join("rex/fail"), "1").unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some(), "flagged stalled");
    // more quiet passes, still well inside stale_after: the flag stays
    fx.run_for(2 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some(), "flag must stay");
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
}

#[tokio::test]
async fn rate_limit_on_limit_failover_relaunches() {
    let fx = Fx::with(|c| c.on_limit = config::OnLimit::Failover).await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    assert_eq!(fx.row(run.id).await.limited_until, None);
}

#[tokio::test]
async fn other_kinds_and_states_do_nothing() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "idle", Some("billing_error"))
        .await
        .unwrap();
    failover::on_status(&fx.ctx, &row, "error", Some("invalid_request"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

fn status_params(run: &RunRow, launch: &str, kind: &str) -> HookStatusParams {
    HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: launch.into(),
        state: "error".into(),
        kind: Some(kind.into()),
        msg: None,
        entry: uuid::Uuid::new_v4().to_string(),
    }
}

struct Hook(Arc<SpawnCtx>);

#[async_trait::async_trait]
impl fleet_orchestrator::spool::SetHook for Hook {
    async fn after_set(&self, _: &fleet_orchestrator::protocol::SetParams, _: RunState) -> bool {
        true
    }
    async fn after_status(&self, p: &HookStatusParams) {
        failover::after_status(&self.0, p).await;
    }
}

#[tokio::test]
async fn stale_launch_error_does_not_fail_over() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    // a second launch starts (an owner relaunch)
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.rref("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    let hook = Hook(fx.ctx.clone());
    let p = status_params(&run, &l1.id, "billing_error");
    let res = fleet_orchestrator::spool::apply_op(
        &*fx.store,
        &p.entry,
        fleet_orchestrator::store::SpoolOp::Status(p.clone()),
        Some(&hook),
    )
    .await
    .unwrap();
    assert!(matches!(
        res,
        fleet_orchestrator::store::ApplyResult::Refused(_)
    ));
    // the daemon hook itself also checks the launch
    failover::after_status(&fx.ctx, &p).await;
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn current_launch_error_fails_over_through_the_hook() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let hook = Hook(fx.ctx.clone());
    let p = status_params(&run, &l1.id, "authentication_failed");
    fleet_orchestrator::spool::apply_op(
        &*fx.store,
        &p.entry,
        fleet_orchestrator::store::SpoolOp::Status(p.clone()),
        Some(&hook),
    )
    .await
    .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn outcome_books_launch_model() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.rref("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let mut outs = fx.store.list_outcomes(run.id).await.unwrap();
    outs.sort_by_key(|o| o.launches);
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[0].model.as_deref(), Some("sonnet"));
    assert_eq!(outs[0].runtime.as_deref(), Some("claude"));
    assert_eq!(outs[1].model.as_deref(), Some("opus"));
}

#[tokio::test]
async fn dead_worker_with_billing_error_requeues_on_next_model() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    error_status(&fx, &run, "billing_error").await;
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
    fx.pass(&none()).await;
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.model.as_deref(), Some("opus"), "stored on the run");
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    let ls = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(ls[1].model.as_deref(), Some("opus"));
}

/// Drive billing errors until the run stops failing over; returns how many relaunches ran.
async fn exhaust(fx: &Fx, id: i64) -> usize {
    for _ in 0..10 {
        let row = error_status(fx, &fx.row(id).await, "billing_error").await;
        failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
            .await
            .unwrap();
        if fx.row(id).await.state == RunState::Failed {
            break;
        }
    }
    fx.store.list_launches(id).await.unwrap().len() - 1
}

#[tokio::test]
async fn billing_error_relaunches_at_most_chain_length_then_ends() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    // sonnet -> opus -> big, then the end of the chain
    assert_eq!(exhaust(&fx, run.id).await, 2);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Failed);
    assert_eq!(row.fail_kind.as_deref(), Some("failover_end"));
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["failover_end".to_string()]
    );
}

#[tokio::test]
async fn looping_chain_never_reuses_an_entry_of_this_run() {
    // a chain that config validation rejects (an old config or DB): the run still ends
    let fx = Fx::with(|c| {
        c.failover_chain.insert(
            "coder".into(),
            vec![
                "claude:sonnet".into(),
                "opencode:big".into(),
                "claude:sonnet".into(),
            ],
        );
    })
    .await;
    let run = fx.spawn("T-1").await;
    let relaunches = exhaust(&fx, run.id).await;
    assert_eq!(relaunches, 1, "sonnet -> big, then nothing unused is left");
    assert_eq!(
        fx.row(run.id).await.fail_kind.as_deref(),
        Some("failover_end")
    );
}

async fn kill_and_requeue(fx: &Fx, id: i64) -> PassReport {
    let l = fx.store.latest_launch(id).await.unwrap().unwrap();
    let _ = fs::remove_file(
        fx.dir
            .path()
            .join("rex/alive")
            .join(l.block_id.as_deref().unwrap()),
    );
    fx.store
        .transition(id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(id, Some("process_exited"))
        .await
        .unwrap();
    let r = fx.pass(&none()).await;
    if r.relaunched.contains(&id)
        && let Some(t) = spawn::start(&fx.ctx, id).await.unwrap()
    {
        t.await.unwrap();
    }
    r
}

#[tokio::test]
async fn failover_launches_do_not_count_toward_the_dead_worker_cap() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    fx.store
        .set_program_status(run.id, None, None, None)
        .await
        .unwrap();
    for i in 0..3 {
        let r = kill_and_requeue(&fx, run.id).await;
        assert_eq!(r.relaunched, vec![run.id], "death {i} is within the cap");
    }
    let r = kill_and_requeue(&fx, run.id).await;
    assert_eq!(r.capped, vec![run.id]);
}

#[tokio::test]
async fn limited_until_is_cleared_by_relaunch_requeue_and_placement() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let until = Some(fx.now() + 1800);
    // owner relaunch
    fx.store.set_limited_until(run.id, until).await.unwrap();
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.rref("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.row(run.id).await.limited_until, None, "relaunch");
    // liveness requeue of a dead worker
    fx.store.set_limited_until(run.id, until).await.unwrap();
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
    // the limit wait is served first: not requeued at once on the same model
    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    fx.clock.advance(Duration::from_secs(1801));
    fx.pass(&none()).await;
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.limited_until, None, "requeue");
    // placement
    fx.store.set_limited_until(run.id, until).await.unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    assert_eq!(fx.row(run.id).await.limited_until, None, "placement");
}

#[tokio::test]
async fn blocked_run_finishes_its_wait() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 60))
        .await
        .unwrap();
    fx.pass(&none()).await;
    fx.run_for(120, &none()).await;
    assert_eq!(fx.row(run.id).await.limited_until, None);
}

#[tokio::test]
async fn used_entries_fall_back_to_the_runs_runtime_and_model() {
    let fx = Fx::new().await;
    let run = fx.spawn_with("T-1", Some("opus")).await;
    let row = fx.row(run.id).await;
    let mut ls = fx.store.list_launches(run.id).await.unwrap();
    // an old launch row with no recorded runtime/model
    ls[0].runtime = None;
    ls[0].model = None;
    let mut cfg = cfg_of("account,model,runtime", &CHAIN);
    cfg.defaults.model = Some("sonnet".into());
    let used = failover::used_entries(&cfg, &row, &ls);
    assert_eq!(
        used,
        vec![(
            row.runtime.clone().unwrap_or(cfg.defaults.runtime.clone()),
            Some("opus".to_string())
        )],
        "the run's own model, not the config default"
    );
}
