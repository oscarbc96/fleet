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
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, ReviewFilter, ReviewItem, ReviewState};
use fleet_orchestrator::store::{RunRow, Store};
use fleet_orchestrator::supervise::unseen::Unseen;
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
        Fx::with(|_| {}).await
    }

    pub async fn with(tweak: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let ps_bin = t.join("ps");
        fs::write(
            &ps_bin,
            format!("#!/bin/sh\ncat '{}'\n", t.join("ps.out").display()),
        )
        .unwrap();
        fs::write(t.join("ps.out"), "").unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&ps_bin, fs::Permissions::from_mode(0o755)).unwrap();
        }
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
        tweak(&mut cfg);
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
            live: Liveness::with_ps_bin(ps_bin),
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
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
        self.spawn_on(ticket, None, None).await
    }

    pub async fn spawn_on(
        &self,
        ticket: &str,
        runtime: Option<&str>,
        cwd: Option<&Path>,
    ) -> RunRow {
        let params = SpawnParams {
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
            cwd: cwd.map(|c| c.display().to_string()),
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

pub fn flagged(rs: &[PassReport]) -> usize {
    rs.iter().map(|r| r.stalled.len()).sum()
}

pub fn none() -> HashSet<String> {
    HashSet::new()
}

impl Fx {
    /// Write the fake process table `ps` prints.
    pub fn set_ps(&self, table: &str) {
        // only the data changes: a script rewritten right before its exec can fail ETXTBSY
        fs::write(self.dir.path().join("ps.out"), table).unwrap();
    }

    pub fn beat(&self, ticket: &str) {
        hooks::touch(&self.run_dir(ticket), st(self.now())).unwrap();
    }

    pub async fn events(&self, kind: &str) -> Vec<fleet_orchestrator::store::EventRow> {
        self.store
            .events_after(
                0,
                EventFilter {
                    kind: Some(kind.into()),
                    ..Default::default()
                },
                1000,
            )
            .await
            .unwrap()
    }

    pub async fn items(&self, reason: &str) -> Vec<ReviewItem> {
        self.store
            .list_review_items(ReviewFilter {
                states: vec![ReviewState::Pending],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.reason == reason)
            .collect()
    }

    pub fn said(&self) -> usize {
        fs::read_to_string(self.dir.path().join("rex/calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("Supervisor: no output or activity for"))
            .count()
    }

    #[allow(dead_code)] // used by the parity crate only
    /// The worker answers a nudge for real: output after the ignore window.
    pub async fn answer(&self, ticket: &str) {
        self.run_for(40, &none()).await;
        self.beat(ticket);
        self.run_for(TICK, &none()).await;
    }
}

pub const IDLE_TABLE: &str = "1 0 0.0 10:00 claude\n";

/// Nudge a quiet run, then let `table` stand for the worker's answer.
pub async fn nudged_then(table: &str, mins: u64) -> (Fx, Vec<PassReport>) {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    fx.run_for(10 * 60 + TICK, &none()).await;
    assert_eq!(fx.said(), 1);
    fx.set_ps(table);
    let rs = fx.run_for(mins * 60, &none()).await;
    (fx, rs)
}

#[allow(dead_code)] // used by the parity crate only
/// One nudge cycle: quiet past `stale_after`, then the worker answers.
pub async fn cycle(fx: &Fx) {
    fx.run_for(10 * 60 + TICK, &none()).await;
    fx.answer("T-1").await;
}

/// T-1 holds a build slot; T-2 waits for one.
pub async fn holder_fx(fx: &Fx) -> HashSet<String> {
    let holder = fx.spawn("T-1").await;
    fx.spawn("T-2").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    hooks::beat(
        &fx.run_dir("T-2"),
        Some("fleet lock cargo build"),
        st(fx.now()),
    )
    .unwrap();
    [holder.run_dir.clone()].into()
}

pub async fn set_state(fx: &Fx, id: i64, to: fleet_orchestrator::state::RunState) {
    fx.store
        .transition(
            id,
            to,
            fleet_orchestrator::state::Cause::Worker,
            Some("question".into()),
        )
        .await
        .unwrap();
}

/// A started unseen pass: the first tick is the warm-up that reports nothing.
pub async fn warm_unseen(fx: &Fx) -> Unseen {
    let u = Unseen::new();
    assert_eq!(u.pass(&fx.ctx).await.unwrap(), 0, "first tick after start");
    u
}

/// Two consecutive ticks of absence report; the second one files.
pub async fn unseen_ticks(fx: &Fx, u: &Unseen) -> usize {
    fx.clock.advance(Duration::from_secs(TICK));
    let a = u.pass(&fx.ctx).await.unwrap();
    fx.clock.advance(Duration::from_secs(TICK));
    a + u.pass(&fx.ctx).await.unwrap()
}
