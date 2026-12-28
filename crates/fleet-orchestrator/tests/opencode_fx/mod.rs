//! The opencode driver rig shared by `opencode_driver` and `parity`. The root declares
//! `mod fake_store;` and `mod opencode_db;`.
#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::opencode;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{HookStatusParams, RunRef, SpawnParams};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunRow, Store};
use tempfile::TempDir;
use uuid::Uuid;

pub struct Fx {
    pub dir: TempDir,
    pub ctx: SpawnCtx,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
    pub project: Project,
    pub cfg: Config,
}

pub fn host_fake(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/host-fakes")
        .join(name)
}

impl Fx {
    pub async fn new() -> Fx {
        Fx::with("opencode-tui", |_| {}).await
    }

    /// `oc` is the host fake fleetd runs as opencode.
    pub async fn with(oc: &str, edit: impl FnOnce(&mut Config)) -> Fx {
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
        let bin = host_fake(oc).display().to_string();
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            "FLEET_OPENCODE_BIN" => Some(bin.clone()),
            "FLEET_OPENCODE_HOME" => Some(t.join("ochome").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        cfg.opencode.default_model = "fake/model-a".into();
        cfg.liveness.max_nudges = 0;
        edit(&mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let store = crate::fake_store::open(&state, clock.clone()).await;
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(crate::fake_store::RecordingNotifier::default()),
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
        let fx = Fx {
            dir,
            ctx,
            store,
            clock,
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
        };
        fx.seed().await;
        fx
    }

    /// A ready seed db (one account, no sessions), so no opencode is run to build one.
    pub async fn seed(&self) {
        let kit = self
            .ctx
            .paths
            .clone()
            .with_oc_kit(&self.cfg.opencode.kit_dir);
        let p = opencode::seed_db_path(&kit);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        let db = crate::opencode_db::create(&p).await;
        crate::opencode_db::exec(
            &db,
            "INSERT INTO account VALUES ('a1','me@example.test','https://x.test','tok','ref',1,1,1)",
        )
        .await;
        db.finish().await;
    }

    pub fn rex(&self) -> PathBuf {
        self.dir.path().join("rex")
    }

    pub fn r(&self) -> RunRef {
        RunRef {
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Work,
        }
    }

    pub fn run_dir(&self) -> PathBuf {
        self.dir.path().join("state/runs/demo/T-1/work-1")
    }

    pub fn sent(&self) -> String {
        fs::read_to_string(self.rex().join("sent.log")).unwrap_or_default()
    }

    /// The texts pasted into tabs, oldest first.
    pub fn pastes(&self) -> Vec<String> {
        self.sent()
            .lines()
            .filter_map(|l| l.strip_prefix("block.event "))
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .filter_map(|v| Some(v["event"]["payload"]["text"].as_str()?.to_owned()))
            .collect()
    }

    pub fn windows(&self) -> usize {
        fs::read_to_string(self.rex().join("calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }

    pub fn params(&self, rounds: Option<u32>) -> SpawnParams {
        SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
            project_root: self.project.root.display().to_string(),
            ticket: "T-1".into(),
            runtime: Some("opencode".into()),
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
            rounds,
        }
    }

    pub async fn spawn(&self, rounds: Option<u32>) -> RunRow {
        let params = self.params(rounds);
        let run = spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &params)
            .await
            .unwrap();
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        self.store.get_run(run.id).await.unwrap()
    }

    pub async fn state(&self, run: &RunRow) -> RunState {
        self.store.get_run(run.id).await.unwrap().state
    }

    pub fn idle(&self, run: &RunRow, launch_id: &str) -> HookStatusParams {
        HookStatusParams {
            run_dir: run.run_dir.clone(),
            launch_id: launch_id.into(),
            state: "idle".into(),
            kind: None,
            msg: None,
            entry: Uuid::new_v4().to_string(),
        }
    }
}

/// The `K=V` words after `env -i` in a window's argv (a value may hold spaces: the window
/// file is the argv joined by spaces), and the words after the opencode binary.
pub fn split_window(win: &str) -> (Vec<(String, String)>, String) {
    let mut env: Vec<(String, String)> = Vec::new();
    let mut words = win.split_whitespace();
    let mut rest = Vec::new();
    for w in words.by_ref() {
        if w.ends_with("opencode-tui") {
            break;
        }
        let key = w.split_once('=').filter(|(k, _)| {
            !k.is_empty()
                && k.chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        });
        match (key, env.last_mut()) {
            (Some((k, v)), _) => env.push((k.to_owned(), v.to_owned())),
            (None, Some(last)) if w != "/usr/bin/env" && w != "-i" => {
                last.1.push(' ');
                last.1.push_str(w);
            }
            _ => {}
        }
    }
    rest.push("opencode-tui".to_owned());
    rest.extend(words.map(str::to_owned));
    (env, rest.join(" "))
}

pub async fn run_session(fx: &Fx, run: &RunRow) -> String {
    fx.store.get_run(run.id).await.unwrap().oc_session.unwrap()
}
