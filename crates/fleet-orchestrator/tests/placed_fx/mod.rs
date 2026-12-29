//! A hub with one worker host and runs placed on it, set up directly in the store.
#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, ExecLevel, HostCfg, HostRole};
use fleet_orchestrator::forge::FakeForge;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, PlacedRow, RunId, RunRow, Store};
use tempfile::TempDir;

use crate::fake_store::{self, RecordingNotifier};
use crate::support::fake_link::FakeLink;

pub const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

pub struct Fx {
    pub dir: TempDir,
    pub ctx: SpawnCtx,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
    pub notifier: Arc<RecordingNotifier>,
    pub link: Arc<FakeLink>,
    pub cfg: Config,
    pub project: Project,
    pub forge: FakeForge,
}

pub fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn vm() -> HostCfg {
    toml::from_str("name = \"vm\"\nrex = \"vm.example.com\"").map_or_else(
        |e| panic!("{e}"),
        |mut h: HostCfg| {
            h.role = HostRole::Worker;
            h
        },
    )
}

impl Fx {
    pub async fn new() -> Fx {
        Fx::with(|cfg| cfg.hosts.push(vm())).await
    }

    pub async fn with(edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path().to_path_buf();
        fs::create_dir_all(t.join("bin")).unwrap();
        fs::write(t.join("bin/fleet"), "").unwrap();
        fs::create_dir_all(t.join("rex")).unwrap();
        let root = t.join("demo");
        fs::create_dir_all(&root).unwrap();
        let state = t.join("state");
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state.display().to_string()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_OPENCODE_BIN" => Some(t.join("no-opencode").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", t.join("rex"));
        let clock = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let notifier = Arc::new(RecordingNotifier::default());
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: notifier.clone(),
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
        let link = FakeLink::new(Vec::new());
        assert!(ctx.link.set(link.clone()).is_ok());
        let project = Project {
            name: "demo".into(),
            root,
        };
        store.upsert_project(&project).await.unwrap();
        Fx {
            dir,
            ctx,
            store,
            clock,
            notifier,
            link,
            cfg,
            project,
            forge: FakeForge::new(),
        }
    }

    pub async fn insert(&self, ticket: &str, kind: RunKind, parent: Option<RunId>) -> NewRun {
        let run_dir = self.ctx.paths.run_dir("demo", ticket, kind, 1);
        fs::create_dir_all(&run_dir).unwrap();
        fs::write(run_dir.join("brief.md"), "the brief\n").unwrap();
        fs::write(run_dir.join("report.md"), "the report\n").unwrap();
        fs::write(run_dir.join("guard.json"), r#"{"exec":"local"}"#).unwrap();
        NewRun {
            requires: Vec::new(),
            project: "demo".into(),
            ticket: ticket.into(),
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
        }
    }

    /// A `running` run whose launch holds window `w1` and block `block` of `host` (`None`: the
    /// hub's own).
    pub async fn launched(&self, new: NewRun, host: Option<&str>, block: &str) -> RunRow {
        let run = self.store.insert_run(new).await.unwrap();
        // what the hub keeps for a reviewer it sends to a host
        if run.kind == RunKind::Review && host.is_some() {
            let key = format!("launch_sha:l-{}", run.id);
            let sha = run.review_sha.clone().unwrap_or_default();
            self.store.meta_set(&key, &sha).await.unwrap();
        }
        assert!(self.store.place_run(run.id, host).await.unwrap());
        assert!(self.store.claim_queued(run.id).await.unwrap());
        let id = format!("l-{}", run.id);
        self.store
            .insert_launch(NewLaunch {
                id: id.clone(),
                run_id: run.id,
                host: host.map(Into::into),
                ..Default::default()
            })
            .await
            .unwrap();
        self.store
            .set_launch_rex(&id, Some("w1"), block)
            .await
            .unwrap();
        self.store
            .transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap()
    }

    /// What the hub needs to launch `run` on its host again: its spawn file and a project
    /// with a GitHub origin.
    pub fn spawnable(&self, run: &RunRow) {
        let root = &self.project.root;
        git(root, &["init", "-q"]);
        git(
            root,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/demo/side.git",
            ],
        );
        let sf = serde_json::json!({"title": "t", "project_root": root});
        fs::write(self.run_dir(run).join("spawn.json"), sf.to_string()).unwrap();
    }

    pub async fn row(&self, run: &RunRow, host: &str, head: Option<&str>) {
        self.store
            .upsert_placed(&PlacedRow {
                run_id: run.id,
                host: host.into(),
                repo: Some("demo/side".into()),
                branch: Some("fleet/T-1".into()),
                head_sha: head.map(Into::into),
                host_cwd: Some("/host/wt".into()),
                rex_session: Some("S-host".into()),
                label: None,
                program_status: None,
                updated_at: self.clock_s(),
            })
            .await
            .unwrap();
    }

    pub fn clock_s(&self) -> i64 {
        use fleet_orchestrator::clock::Clock;
        self.clock.now().as_second()
    }

    /// A running work run placed on `vm`, with its row and head.
    pub async fn placed(&self, ticket: &str) -> RunRow {
        let new = self.insert(ticket, RunKind::Work, None).await;
        let run = self.launched(new, Some("vm"), "b1").await;
        self.row(&run, "vm", Some(HEAD)).await;
        run
    }

    pub async fn to_review(&self, run: &RunRow) -> RunRow {
        self.store
            .transition(run.id, RunState::Review, Cause::Worker, None)
            .await
            .unwrap()
    }

    pub async fn run(&self, id: RunId) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    pub async fn runs_of(&self, kind: RunKind) -> Vec<RunRow> {
        self.store
            .list_runs(fleet_orchestrator::store::RunFilter {
                kind: Some(kind),
                ..Default::default()
            })
            .await
            .unwrap()
    }

    pub fn rex_calls(&self) -> String {
        fs::read_to_string(self.dir.path().join("rex/calls.log")).unwrap_or_default()
    }

    pub fn rex_alive(&self, block: &str) {
        let d = self.dir.path().join("rex/alive");
        fs::create_dir_all(&d).unwrap();
        fs::write(d.join(block), "").unwrap();
    }

    pub fn run_dir(&self, run: &RunRow) -> PathBuf {
        PathBuf::from(&run.run_dir)
    }
}
