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
use fleet_orchestrator::liveness::{Liveness, PassReport};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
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

pub struct Fx {
    pub dir: TempDir,
    pub ctx: SpawnCtx,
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
        // these tests judge the stall flag itself; nudges have their own tests (supervise.rs)
        cfg.liveness.max_nudges = 0;
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new(T0.parse().unwrap()));
        let store = crate::fake_store::open(&state, clock.clone()).await;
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
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        Fx {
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
        }
    }

    pub fn rref(&self, ticket: &str) -> fleet_orchestrator::protocol::RunRef {
        fleet_orchestrator::protocol::RunRef {
            project: "demo".into(),
            ticket: ticket.into(),
            kind: fleet_orchestrator::paths::RunKind::Work,
        }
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
        self.spawn_on(ticket, None).await
    }

    /// A run prepared and queued, not yet launched.
    pub async fn queue(&self, ticket: &str) -> RunRow {
        let params = self.params(ticket, None);
        spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &params)
            .await
            .unwrap()
    }

    fn params(&self, ticket: &str, runtime: Option<&str>) -> SpawnParams {
        SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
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
            rounds: None,
        }
    }

    pub async fn spawn_on(&self, ticket: &str, runtime: Option<&str>) -> RunRow {
        let params = self.params(ticket, runtime);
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

    pub fn windows(&self) -> usize {
        fs::read_to_string(self.dir.path().join("rex/calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }
}

pub fn none() -> HashSet<String> {
    HashSet::new()
}

pub fn flagged(rs: &[PassReport]) -> usize {
    rs.iter().map(|r| r.stalled.len()).sum()
}

pub async fn kill(fx: &Fx, run: &RunRow) {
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
pub async fn place(fx: &Fx, run: &RunRow) {
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
}
