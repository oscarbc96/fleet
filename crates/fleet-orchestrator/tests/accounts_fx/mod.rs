//! Accounts rig shared by `spawn_accounts` and `queue`. The root declares `mod fake_store;`.
#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, AccountCfg, Config};
use fleet_orchestrator::cswap::{CswapAccount, CswapSource, CswapState};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SpawnOverrides, SpawnParams};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{LaunchRow, RunRow, Store};
use tempfile::TempDir;

/// 2026-12-19T10:00:00Z, the rig clock's start.
pub const NOW: i64 = 1_797_674_400;

pub struct AccFx {
    pub dir: TempDir,
    pub ctx: SpawnCtx,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
    pub project: Project,
    pub cfg: Config,
    pub notes: Arc<crate::fake_store::RecordingNotifier>,
}

/// A cswap reading that never changes.
pub struct FakeCswap(pub CswapState);

impl CswapSource for FakeCswap {
    fn snapshot(&self) -> CswapState {
        self.0.clone()
    }
}

/// A claude account with its own dir (`None`: the default home).
pub fn claude_account(dir: Option<PathBuf>, priority: i64) -> AccountCfg {
    AccountCfg {
        runtime: "claude".into(),
        config_dir: dir.map(|d| d.display().to_string()),
        priority,
        ..Default::default()
    }
}

impl AccFx {
    /// Accounts `a` (priority 1) and `b` (priority 2) with their own dirs.
    pub async fn two() -> AccFx {
        AccFx::with(|t, cfg| {
            for (name, prio) in [("a", 1), ("b", 2)] {
                cfg.accounts.insert(
                    name.into(),
                    claude_account(Some(t.join(format!("acc-{name}"))), prio),
                );
            }
        })
        .await
    }

    pub async fn with(edit: impl FnOnce(&Path, &mut Config)) -> AccFx {
        let dir = TempDir::new().unwrap();
        let t = dir.path().to_path_buf();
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
        fs::create_dir_all(t.join("bin")).unwrap();
        fs::write(t.join("bin/fleet"), "").unwrap();
        let fake = |n: &str| {
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/").to_owned() + n
        };
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(fake("opencode")),
            "FLEET_OP_BIN" => Some(fake("op")),
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state.display().to_string()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&t, &mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new(jiff::Timestamp::from_second(NOW).unwrap()));
        let store = crate::fake_store::open(&state, clock.clone()).await;
        let notes = Arc::new(crate::fake_store::RecordingNotifier::default());
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: notes.clone(),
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
        AccFx {
            dir,
            ctx,
            store,
            clock,
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
            notes,
        }
    }

    /// Give the daemon side this cswap reading (once).
    pub fn cswap_ok(&self, accounts: &[CswapAccount]) {
        let source = Arc::new(FakeCswap(CswapState::Ok(accounts.to_vec())));
        assert!(self.ctx.cswap.set(source).is_ok());
    }

    pub fn path(&self, rel: &str) -> PathBuf {
        self.dir.path().join(rel)
    }

    /// Rex goes away as the next tab opens: after the old one is closed, before the new one.
    pub fn lose_rex_at_next_window(&self) {
        use std::os::unix::fs::PermissionsExt;
        let hook = self.path("rex/on_window");
        fs::write(&hook, "#!/bin/sh\ntouch \"$FAKE_REX_DIR/down\"\n").unwrap();
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
    }

    pub fn restore_rex(&self) {
        fs::remove_file(self.path("rex/on_window")).unwrap();
        fs::remove_file(self.path("rex/down")).unwrap();
    }

    /// Past the first backoff, one liveness pass: the deferred relaunch is retried.
    pub async fn retry_pass(&self) {
        self.clock.advance(Duration::from_secs(61));
        let ps = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/ps");
        fleet_orchestrator::liveness::Liveness::with_ps_bin(ps.into())
            .pass(&self.ctx, &Default::default())
            .await
            .unwrap();
    }

    pub fn calls(&self) -> String {
        fs::read_to_string(self.path("rex/calls.log")).unwrap_or_default()
    }

    /// The `window new` lines of the fake Rex log.
    pub fn windows(&self) -> Vec<String> {
        self.calls()
            .lines()
            .filter(|l| l.contains("window new"))
            .map(str::to_owned)
            .collect()
    }

    pub fn params(&self, account: Option<&str>) -> SpawnParams {
        SpawnParams {
            manager: None,
            host: None,
            account: account.map(str::to_owned),
            requires: None,
            project_root: self.project.root.display().to_string(),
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
        }
    }

    pub async fn prepare(&self, account: Option<&str>) -> RunRow {
        spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &self.params(account))
            .await
            .unwrap()
    }

    pub async fn spawn(&self, account: Option<&str>) -> RunRow {
        let run = self.prepare(account).await;
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        self.run(run.id).await
    }

    pub async fn relaunch(&self, o: SpawnOverrides) {
        let r = RunRef {
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Work,
        };
        let task = fleet_orchestrator::ops::relaunch(&self.ctx, &r, true, false, &o)
            .await
            .unwrap();
        if let Some(t) = task {
            t.await.unwrap();
        }
    }

    /// Set the worker's program status, as its hooks would.
    pub async fn status(&self, id: i64, state: &str, kind: Option<&str>, msg: Option<&str>) {
        self.store
            .set_program_status(id, Some(state), kind, msg)
            .await
            .unwrap();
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

    pub async fn run(&self, id: i64) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    pub async fn launches(&self, id: i64) -> Vec<LaunchRow> {
        self.store.list_launches(id).await.unwrap()
    }

    pub async fn limit(&self, account: &str, until: i64) {
        fleet_orchestrator::accounts::mark_limited(&*self.store, account, until, "test", NOW)
            .await
            .unwrap();
    }

    /// A transcript of `session` under `home`, with `input`/`output` tokens.
    pub fn transcript(&self, home: &str, session: &str, input: u64, output: u64) {
        let dir = self.path(home).join("projects/-p");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(format!("{session}.jsonl")),
            format!(
                "{{\"message\":{{\"id\":\"m1\",\"usage\":{{\"input_tokens\":{input},\"output_tokens\":{output}}}}}}}\n"
            ),
        )
        .unwrap();
    }
}
