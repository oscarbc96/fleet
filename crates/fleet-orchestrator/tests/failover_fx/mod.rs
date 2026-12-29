// Shared by an owner test crate and `parity`; each crate uses a different subset.
#![allow(dead_code)]
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use fleet_orchestrator::Result;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::failover::{self};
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
use fleet_orchestrator::store::{RunRow, Store};
use tempfile::TempDir;

#[derive(Default)]
pub struct Rec {
    pub raised: Mutex<Vec<String>>,
    pub cleared: Mutex<Vec<String>>,
    pub notes: Mutex<Vec<String>>,
}

impl Notifier for Rec {
    fn notify(&self, _: &str, body: &str) -> Result<()> {
        self.notes.lock().unwrap().push(body.to_owned());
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

pub struct Fx {
    pub dir: TempDir,
    pub ctx: Arc<SpawnCtx>,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
    pub rec: Arc<Rec>,
    pub live: Liveness,
    pub project: Project,
    pub cfg: Config,
}

pub const T0: &str = "2026-12-19T10:00:00Z";
pub const TICK: u64 = 5;

pub fn st(secs: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs as u64)
}

impl Fx {
    pub async fn new() -> Fx {
        Fx::with(|_| {}).await
    }

    pub async fn with(edit: impl FnOnce(&mut Config)) -> Fx {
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
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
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
        let store = crate::fake_store::open(&state, clock.clone()).await;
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
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        });
        let fx = Fx {
            dir,
            ctx,
            store,
            clock,
            rec,
            live: Liveness::with_ps_bin(
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
            ),
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
        };
        fx.seed().await;
        fx
    }

    /// A ready seed db (one account), so no real opencode is ever run to build one.
    async fn seed(&self) {
        let kit = self
            .ctx
            .paths
            .clone()
            .with_oc_kit(&self.cfg.opencode.kit_dir);
        let p = fleet_orchestrator::opencode::seed_db_path(&kit);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        let db = crate::opencode_db::create(&p).await;
        crate::opencode_db::exec(
            &db,
            "INSERT INTO account VALUES ('a1','me@example.test','https://x.test','tok','ref',1,1,1)",
        )
        .await;
        db.finish().await;
    }

    pub fn rref(&self, ticket: &str) -> RunRef {
        RunRef {
            project: "demo".into(),
            ticket: ticket.into(),
            kind: fleet_orchestrator::paths::RunKind::Work,
        }
    }

    pub fn said(&self, text: &str) -> usize {
        fs::read_to_string(self.dir.path().join("rex/sent.log"))
            .unwrap_or_default()
            .matches(text)
            .count()
    }

    pub fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    pub fn run_dir(&self, ticket: &str) -> PathBuf {
        self.dir
            .path()
            .join(format!("state/runs/demo/{ticket}/work-1"))
    }

    /// Spawn a running run; every file the spawn wrote is back-dated to the fake clock.
    pub async fn spawn(&self, ticket: &str) -> RunRow {
        self.spawn_with(ticket, Some("sonnet")).await
    }

    pub async fn spawn_with(&self, ticket: &str, model: Option<&str>) -> RunRow {
        let params = SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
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
            rounds: None,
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

    pub async fn pass(&self, locks: &HashSet<String>) -> PassReport {
        self.live.pass(&self.ctx, locks).await.unwrap()
    }

    /// Advance in tick-sized steps (a bigger jump looks like a sleep) and pass at each one.
    pub async fn run_for(&self, secs: u64, locks: &HashSet<String>) -> Vec<PassReport> {
        let mut out = Vec::new();
        for _ in 0..secs / TICK {
            self.clock.advance(Duration::from_secs(TICK));
            out.push(self.pass(locks).await);
        }
        out
    }

    pub async fn row(&self, id: i64) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }
}

pub fn none() -> HashSet<String> {
    HashSet::new()
}

pub fn cfg_of(failover: &str, chain: &[&str]) -> Config {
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

pub const CHAIN: [&str; 3] = ["claude:sonnet", "claude:opus", "opencode:big"];

pub fn nx(cfg: &Config, rt: &str, model: Option<&str>) -> Option<(String, Option<String>)> {
    failover::next(cfg, "coder", rt, model)
}

pub fn pair(rt: &str, m: &str) -> Option<(String, Option<String>)> {
    Some((rt.into(), Some(m.into())))
}

#[allow(dead_code)] // used by the parity crate only
pub fn events_of(all: Vec<fleet_orchestrator::store::EventRow>, kind: &str) -> usize {
    all.iter().filter(|e| e.kind == kind).count()
}

pub async fn error_status(fx: &Fx, run: &RunRow, kind: &str) -> RunRow {
    fx.store
        .set_program_status(run.id, Some("error"), Some(kind), Some("boom"))
        .await
        .unwrap();
    fx.row(run.id).await
}

pub fn status_params(run: &RunRow, launch: &str, kind: &str) -> HookStatusParams {
    HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: launch.into(),
        state: "error".into(),
        kind: Some(kind.into()),
        msg: None,
        entry: uuid::Uuid::new_v4().to_string(),
    }
}

pub struct Hook(pub Arc<SpawnCtx>);

#[async_trait::async_trait]
impl fleet_orchestrator::spool::SetHook for Hook {
    async fn after_set(&self, _: &fleet_orchestrator::protocol::SetParams, _: RunState) -> bool {
        true
    }
    async fn after_status(&self, p: &HookStatusParams) {
        failover::after_status(&self.0, p).await;
    }
}

/// Drive billing errors until the run stops failing over; returns how many relaunches ran.
pub async fn exhaust(fx: &Fx, id: i64) -> usize {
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

pub async fn kill_and_requeue(fx: &Fx, id: i64) -> PassReport {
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

pub fn rex_down(fx: &Fx, down: bool) {
    let f = fx.dir.path().join("rex/down");
    if down {
        fs::write(f, "").unwrap();
    } else {
        let _ = fs::remove_file(f);
    }
}

pub async fn retry_of(fx: &Fx, id: i64) -> Option<String> {
    fx.store
        .meta_get(&ops::relaunch_retry_key(id))
        .await
        .unwrap()
}

pub async fn items(fx: &Fx) -> Vec<String> {
    fx.store
        .list_review_items(Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|i| i.reason)
        .collect()
}

pub async fn kill_and_requeue_no_start(fx: &Fx, id: i64) -> PassReport {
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
    fx.pass(&none()).await
}

pub fn route_fake(fx: &Fx) -> PathBuf {
    let bin = fx.dir.path().join("route");
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\n[ -f '{}' ] && exit 1\nexit 0\n",
            fx.down_flag().display()
        ),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    }
    bin
}

impl Fx {
    pub fn down_flag(&self) -> PathBuf {
        self.dir.path().join("net-down")
    }

    #[allow(dead_code)] // used by the parity crate only
    pub fn notes(&self) -> Vec<String> {
        self.rec.notes.lock().unwrap().clone()
    }

    #[allow(dead_code)] // used by the parity crate only
    pub async fn items(&self, reason: &str) -> usize {
        self.store
            .list_review_items(fleet_orchestrator::store::ReviewFilter {
                states: vec![fleet_orchestrator::store::ReviewState::Pending],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.reason == reason)
            .count()
    }

    pub async fn events(&self, kind: &str) -> Vec<fleet_orchestrator::store::EventRow> {
        self.store
            .events_after(0, Default::default(), 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }
}
