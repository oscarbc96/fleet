//! Fixture shared by the worker-host executor tests.
#![allow(dead_code)]
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use crate::fake_store::{self, RecordingNotifier};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, HubCfg};
use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::exec::Executor;
use fleet_orchestrator::link::wire::{HostCall, HostReply, LaunchRef, SpawnSpec, Spawned};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunRow, Store};
use tempfile::TempDir;

pub fn uuid(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

pub fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_owned()
}

/// `remotes/<slug>.git` with one commit on `main` and one more on `pr`.
pub fn bare(t: &Path, slug: &str) {
    let src = t.join("src").join(slug);
    fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-q", "-b", "main"]);
    git(&src, &["commit", "-q", "--allow-empty", "-m", "one"]);
    git(&src, &["checkout", "-q", "-b", "pr"]);
    git(&src, &["commit", "-q", "--allow-empty", "-m", "two"]);
    git(&src, &["checkout", "-q", "main"]);
    let dest = t.join("remotes").join(format!("{slug}.git"));
    git(
        &src,
        &["clone", "-q", "--bare", ".", dest.to_str().unwrap()],
    );
}

pub struct Fx {
    pub dir: TempDir,
    pub exec: Executor,
    pub store: Arc<TursoStore>,
    pub ctx: Arc<SpawnCtx>,
    pub notifier: Arc<RecordingNotifier>,
}

impl Fx {
    pub async fn new() -> Fx {
        Fx::with(&["work-app", "side-*"], |_| {}).await
    }

    pub async fn with(accept: &[&str], edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path().canonicalize().unwrap();
        bare(&t, "acme/work-app");
        for d in ["rex", "bin", "work", "config"] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        fs::write(t.join("bin/fleet"), "").unwrap();
        fs::write(t.join("config/config.toml"), "[machine]\nname = \"vm\"\n").unwrap();
        let state = t.join("state");
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state.display().to_string()),
            "FLEET_CONFIG_DIR" => Some(t.join("config").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .into(),
            ),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let clock = Arc::new(FakeClock::new("2026-12-23T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", t.join("rex"));
        let notifier = Arc::new(RecordingNotifier::default());
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: notifier.clone(),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            link: Default::default(),
        });
        let hub = HubCfg {
            accept: accept.iter().map(|s| (*s).to_owned()).collect(),
            root: Some(t.join("work").display().to_string()),
            ..Default::default()
        };
        let exec = Executor::new(ctx.clone(), hub)
            .with_gh(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/gh"));
        Fx {
            dir,
            exec,
            store,
            ctx,
            notifier,
        }
    }

    pub fn t(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap()
    }

    pub fn read(&self, rel: &str) -> String {
        fs::read_to_string(self.t().join(rel)).unwrap_or_default()
    }

    pub fn tabs(&self) -> usize {
        self.read("rex/calls.log")
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }

    pub async fn runs(&self) -> Vec<RunRow> {
        self.store.list_runs(Default::default()).await.unwrap()
    }

    pub async fn call(&self, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        self.exec.handle(call).await
    }

    pub async fn spawn(&self, s: SpawnSpec) -> fleet_orchestrator::Result<Spawned> {
        match self.call(HostCall::Spawn(Box::new(s))).await? {
            HostReply::Spawned(s) => Ok(s),
            other => panic!("unexpected reply {other:?}"),
        }
    }

    pub async fn err(&self, s: SpawnSpec) -> String {
        self.spawn(s).await.unwrap_err().to_string()
    }
}

pub fn at(run: i64, n: u32) -> LaunchRef {
    LaunchRef {
        run,
        launch_id: uuid(run as u32 * 100 + n),
        launch_n: n,
    }
}

pub fn spec(run: i64, n: u32) -> SpawnSpec {
    SpawnSpec {
        at: at(run, n),
        project: "work-app".into(),
        ticket: "T-1".into(),
        title: "Fix the thing".into(),
        kind: RunKind::Work,
        repo: "acme/work-app".into(),
        worktree: Some(WorktreeReq {
            branch: "feat/t-1".into(),
            base: Some("main".into()),
        }),
        reuse_run: None,
        review_sha: None,
        brief: "do it".into(),
        inbox: String::new(),
        goal: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        account: None,
        rounds: None,
        guard: GuardSpec::default(),
    }
}
