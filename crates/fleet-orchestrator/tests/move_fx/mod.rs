//! A hub with two worker hosts behind a scripted link, for runs that move between them.
#![allow(dead_code)]
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::fake_store::{self, RecordingNotifier};
use crate::link_fx::git;
use crate::queue_fx::{sample, vm_cfg};
use crate::support::fake_link::FakeLink;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, HostRole};
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::wire::{
    Beat, HostCall, HostReply, LaunchRef, OpState, Signal, SignalBody, SpawnSpec, Spawned,
};
use fleet_orchestrator::ops::{self, Relaunched};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::placement::{HostState as WorkerState, WorkerHost};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SpawnParams};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{LaunchRow, RunId, RunRow, Store};
use tempfile::TempDir;

fn worker(name: &str) -> WorkerHost {
    let mut s = sample(64.0, 0.0);
    s.ncpu = 16;
    WorkerHost {
        cfg: host_cfg(name),
        state: WorkerState::Up,
        draining: false,
        beat: Some(Beat {
            sample: s,
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

fn host_cfg(name: &str) -> config::HostCfg {
    let mut cfg = vm_cfg(Some(4));
    cfg.name = name.into();
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["side-*".into()];
    cfg
}

pub struct Moves {
    dir: TempDir,
    pub ctx: Arc<SpawnCtx>,
    pub store: Arc<TursoStore>,
    pub link: Arc<FakeLink>,
    pub project: Project,
    cfg: Arc<Mutex<Config>>,
}

impl Moves {
    pub async fn new() -> Moves {
        Moves::with(|_| {}).await
    }

    /// `edit` changes what the hub knows of `vm2`.
    pub async fn with(edit: impl FnOnce(&mut WorkerHost)) -> Moves {
        let dir = TempDir::new().unwrap();
        let t = dir.path().canonicalize().unwrap();
        let root = t.join("side-app");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/SIDE-1.md"),
            "---\nid: SIDE-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        // a github.com origin that answers from a bare repository next to it
        let bare = t.join("remote.git");
        git(
            &t,
            &["init", "-q", "--bare", "-b", "main", bare.to_str().unwrap()],
        );
        let ssh = t.join("ssh");
        fs::write(
            &ssh,
            format!("#!/bin/sh\nexec git upload-pack '{}'\n", bare.display()),
        )
        .unwrap();
        fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
        git(&root, &["init", "-q", "-b", "main"]);
        git(&root, &["config", "core.sshCommand", ssh.to_str().unwrap()]);
        git(&root, &["config", "ssh.variant", "simple"]);
        let origin = "git@github.com:example/side-app.git";
        git(&root, &["remote", "add", "origin", origin]);
        git(&root, &["commit", "-q", "--allow-empty", "-m", "init"]);
        git(&root, &["push", "-q", bare.to_str().unwrap(), "main"]);

        let state = t.join("state");
        fs::create_dir_all(t.join("rex")).unwrap();
        fs::create_dir_all(t.join("bin")).unwrap();
        fs::write(t.join("bin/fleet"), "").unwrap();
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state.display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        cfg.machine.name = Some("mac".into());
        cfg.hosts = vec![host_cfg("vm"), host_cfg("vm2")];
        cfg.requires.hosts = Some(vec!["vm".into(), "vm2".into(), "local".into()]);
        let cfg = Arc::new(Mutex::new(cfg));
        let seen = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", t.join("rex"));
        let clock = Arc::new(FakeClock::new("2026-12-24T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(RecordingNotifier::default()),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| seen.lock().unwrap().clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        });
        let mut vm2 = worker("vm2");
        edit(&mut vm2);
        let link = FakeLink::new(vec![worker("vm"), vm2]);
        assert!(ctx.link.set(link.clone() as Arc<dyn HostLink>).is_ok());
        Moves {
            dir,
            ctx,
            store,
            link,
            project: Project {
                name: "side-app".into(),
                root,
            },
            cfg,
        }
    }

    pub fn t(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap()
    }

    pub fn edit(&self, f: impl FnOnce(&mut Config)) {
        f(&mut self.cfg.lock().unwrap());
    }

    pub async fn queued(&self) -> RunRow {
        self.queued_with(|_| {}).await
    }

    pub async fn queued_with(&self, edit: impl FnOnce(&mut SpawnParams)) -> RunRow {
        let mut p = SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
            project_root: self.project.root.display().to_string(),
            ticket: "SIDE-1".into(),
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            exec: None,
            brief_path: None,
            goal: Some("ship it".into()),
            worktree: None,
            cwd: None,
            rex_session: Some("session:S-test".into()),
            force: false,
            rounds: None,
        };
        edit(&mut p);
        let cfg = self.cfg.lock().unwrap().clone();
        spawn::prepare_run(&self.ctx, &self.project, &cfg, &p)
            .await
            .unwrap()
    }

    /// Launch 1 runs on `vm`, on branch `feature-x`.
    pub async fn on_vm(&self) -> RunRow {
        self.link.answer("spawn", opened("/home/w/side-app"));
        let run = self.queued().await;
        self.start_on_vm(run).await
    }

    pub async fn start_on_vm(&self, run: RunRow) -> RunRow {
        assert!(self.store.place_run(run.id, Some("vm")).await.unwrap());
        spawn::start(&self.ctx, run.id).await.unwrap();
        self.state(run.id, RunState::Running).await
    }

    /// `branch` on the remote gets a commit with `file`; the hub's clone does not know it.
    pub fn push(&self, branch: &str, file: &str) {
        let work = self.t().join("pusher");
        let bare = self.t().join("remote.git");
        if !work.exists() {
            git(
                &self.t(),
                &[
                    "clone",
                    "-q",
                    bare.to_str().unwrap(),
                    work.to_str().unwrap(),
                ],
            );
        }
        git(&work, &["checkout", "-q", "-B", branch]);
        fs::write(work.join(file), file).unwrap();
        git(&work, &["add", file]);
        git(&work, &["commit", "-q", "-m", file]);
        git(&work, &["push", "-q", "origin", branch]);
    }

    pub async fn relaunch_to(
        &self,
        run: &RunRow,
        host: &str,
    ) -> fleet_orchestrator::Result<Relaunched> {
        let o = Default::default();
        ops::relaunch_to(&self.ctx, &run_ref(run), host, false, false, &o, false).await
    }

    pub async fn refused(&self, run: &RunRow, host: &str) -> String {
        match self.relaunch_to(run, host).await {
            Ok(r) => panic!("moved: {:?}", r.notes),
            Err(e) => e.to_string(),
        }
    }

    pub async fn run(&self, id: RunId) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    pub async fn launches(&self, id: RunId) -> Vec<LaunchRow> {
        self.store.list_launches(id).await.unwrap()
    }

    pub async fn state(&self, id: RunId, want: RunState) -> RunRow {
        for _ in 0..crate::support::polls(10) {
            let run = self.run(id).await;
            if run.state == want {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("run {id} is {:?}, not {want:?}", self.run(id).await.state);
    }

    pub async fn exited(&self, host: &str, at: LaunchRef) {
        let s = Signal {
            uuid: "55555555-5555-4555-8555-555555555555".into(),
            at,
            ts_ms: 1,
            body: SignalBody::Exited { tokens: None },
        };
        apply_batch(
            &self.ctx,
            None,
            Some(&*self.ctx),
            host,
            vec![s.try_into().unwrap()],
        )
        .await
        .unwrap();
    }

    pub fn file(&self, run: &RunRow, name: &str) -> String {
        fs::read_to_string(Path::new(&run.run_dir).join(name)).unwrap_or_default()
    }

    pub fn say_later(&self, run: &RunRow, text: &str) {
        fs::write(Path::new(&run.run_dir).join("inbox.md"), text).unwrap();
    }

    pub fn rex_calls(&self) -> String {
        fs::read_to_string(self.t().join("rex/calls.log")).unwrap_or_default()
    }

    pub async fn needs_owner(&self) -> Vec<String> {
        fake_store::events(&self.store)
            .await
            .into_iter()
            .filter(|e| e.kind == "NEEDS_OWNER")
            .map(|e| e.payload.unwrap()["detail"].as_str().unwrap().to_owned())
            .collect()
    }
}

pub fn opened(cwd: &str) -> fleet_orchestrator::Result<HostReply> {
    opened_on(cwd, "feature-x")
}

pub fn opened_on(cwd: &str, branch: &str) -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Spawned(Spawned {
        cwd: cwd.into(),
        branch: Some(branch.into()),
        session: "fleet".into(),
        window_id: "w7".into(),
        block_id: Some("b7".into()),
        label: "SIDE-1".into(),
        account: None,
        model: None,
    }))
}

pub fn run_ref(run: &RunRow) -> RunRef {
    RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    }
}

pub fn sent(call: &HostCall) -> &SpawnSpec {
    match call {
        HostCall::Spawn(s) => s,
        c => panic!("not a spawn: {c:?}"),
    }
}

pub fn at_of(run: &RunRow, l: &LaunchRow) -> LaunchRef {
    LaunchRef {
        run: run.id,
        launch_id: l.id.clone(),
        launch_n: l.n,
    }
}
