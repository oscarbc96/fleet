//! The hub launching and operating runs placed on worker hosts.

mod fake_store;
mod queue_fx;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, HostRole, HubCfg};
use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::exec::Executor;
use fleet_orchestrator::link::wire::{
    Beat, HostCall, HostReply, LaunchRef, OpState, SpawnSpec, Spawned,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::placement::{HostState as WorkerState, WorkerHost};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SpawnParams, WorktreeReq};
use fleet_orchestrator::queue::{Asked, RecentSpawns, SlotGate, Spawner, pass_placed};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    LaunchRow, NewLaunch, NewRun, PlacedRow, RunId, RunRow, Store, Tokens, Verdict,
};
use fleet_orchestrator::{Error, ops, switch};
use futures_util::FutureExt as _;
use queue_fx::{FakeSampler, clock, sample, vm_cfg};
use support::fake_link::FakeLink;
use tempfile::TempDir;

const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(["-C", &dir.display().to_string()])
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn worker(name: &str) -> WorkerHost {
    let mut cfg = vm_cfg(Some(4));
    cfg.name = name.into();
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["side-*".into()];
    let mut s = sample(64.0, 0.0);
    s.ncpu = 16;
    WorkerHost {
        cfg,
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

struct Fx {
    dir: TempDir,
    ctx: Arc<SpawnCtx>,
    store: Arc<TursoStore>,
    link: Arc<FakeLink>,
    clock: Arc<FakeClock>,
    project: Project,
    cfg: Config,
}

impl Fx {
    async fn new() -> Fx {
        let fx = Fx::unlinked().await;
        assert!(
            fx.ctx
                .link
                .set(fx.link.clone() as Arc<dyn HostLink>)
                .is_ok()
        );
        fx
    }

    async fn unlinked() -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state");
        let root = t.join("side-app");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        for n in 1..=3 {
            fs::write(
                root.join(format!(".fleet/tickets/SIDE-{n}.md")),
                format!("---\nid: SIDE-{n}\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n"),
            )
            .unwrap();
        }
        git(&root, &["init", "-q", "-b", "main"]);
        git(
            &root,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/example/side-app.git",
            ],
        );
        git(&root, &["commit", "-q", "--allow-empty", "-m", "init"]);
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        fs::create_dir_all(t.join("bin")).unwrap();
        fs::write(t.join("bin/fleet"), "").unwrap();
        let state_s = state.display().to_string();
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
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        cfg.hub.accept = vec!["side-*".into()];
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(RecordingNotifier::default()),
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
        let link = FakeLink::new(vec![worker("vm"), worker("vm2")]);
        Fx {
            dir,
            ctx,
            store,
            link,
            clock,
            project: Project {
                name: "side-app".into(),
                root,
            },
            cfg,
        }
    }

    async fn queued(&self, ticket: &str) -> RunRow {
        let p = SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
            project_root: self.project.root.display().to_string(),
            ticket: ticket.into(),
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
        spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &p)
            .await
            .unwrap()
    }

    async fn placed(&self, ticket: &str) -> RunRow {
        let run = self.queued(ticket).await;
        assert!(self.store.place_run(run.id, Some("vm")).await.unwrap());
        self.run(run.id).await
    }

    /// A review run of `work`, bound to `host`.
    async fn review(&self, work: &RunRow, host: Option<&str>, sha: &str) -> RunRow {
        let run_dir = self.dir.path().join(format!("review-{}", work.id));
        fs::create_dir_all(&run_dir).unwrap();
        fs::write(run_dir.join("brief.md"), "Review it.\n").unwrap();
        fs::write(run_dir.join("inbox.md"), "").unwrap();
        fs::write(run_dir.join("status"), "queued\n").unwrap();
        fs::write(
            run_dir.join("guard.json"),
            serde_json::to_string(&GuardSpec::default()).unwrap(),
        )
        .unwrap();
        fs::write(
            run_dir.join("spawn.json"),
            serde_json::json!({
                "title": "review",
                "goal": null,
                "project_root": self.project.root.display().to_string(),
                "worktree": null,
            })
            .to_string(),
        )
        .unwrap();
        let run = self
            .store
            .insert_run(NewRun {
                project: work.project.clone(),
                ticket: work.ticket.clone(),
                kind: RunKind::Review,
                parent_run: Some(work.id),
                exec: work.exec,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir,
                rex_session: Some("S-test".into()),
                priority: 0,
                review_sha: Some(sha.into()),
                rounds: None,
                oc_session: None,
                requires: vec![],
            })
            .await
            .unwrap();
        if let Some(h) = host {
            assert!(self.store.place_run(run.id, Some(h)).await.unwrap());
        }
        self.run(run.id).await
    }

    async fn run(&self, id: RunId) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    async fn launches(&self, id: RunId) -> Vec<LaunchRow> {
        self.store.list_launches(id).await.unwrap()
    }

    /// Wait for the background task that sends a launch.
    async fn state(&self, id: RunId, want: RunState) -> RunRow {
        for _ in 0..support::polls(10) {
            let run = self.run(id).await;
            if run.state == want {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("run {id} is {:?}, not {want:?}", self.run(id).await.state);
    }

    async fn calls(&self, n: usize) -> Vec<(String, HostCall)> {
        for _ in 0..support::polls(10) {
            if self.link.calls().len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let calls = self.link.calls();
        assert_eq!(calls.len(), n, "{calls:?}");
        calls
    }

    /// What the hub's own terminal was asked.
    fn rex_calls(&self) -> String {
        fs::read_to_string(self.dir.path().join("rex/calls.log")).unwrap_or_default()
    }

    fn inbox(&self, run: &RunRow) -> String {
        fs::read_to_string(Path::new(&run.run_dir).join("inbox.md")).unwrap_or_default()
    }

    fn say_later(&self, run: &RunRow, text: &str) {
        fs::write(Path::new(&run.run_dir).join("inbox.md"), text).unwrap();
    }

    async fn needs_owner(&self) -> Vec<String> {
        fake_store::events(&self.store)
            .await
            .into_iter()
            .filter(|e| e.kind == "NEEDS_OWNER")
            .map(|e| e.payload.unwrap()["detail"].as_str().unwrap().to_owned())
            .collect()
    }
}

fn spawned() -> Spawned {
    Spawned {
        cwd: "/home/w/side-app".into(),
        branch: Some("feature-x".into()),
        session: "fleet".into(),
        window_id: "w7".into(),
        block_id: Some("b7".into()),
        label: "SIDE-1".into(),
        account: Some("work".into()),
        model: Some("opus".into()),
    }
}

fn ok() -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Spawned(spawned()))
}

fn stopped() -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Stopped { tokens: None })
}

fn spec(call: &HostCall) -> &SpawnSpec {
    match call {
        HostCall::Spawn(s) => s,
        HostCall::Relaunch { spec, .. } => spec,
        c => panic!("not a launch: {c:?}"),
    }
}

fn run_ref(run: &RunRow) -> RunRef {
    RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    }
}

#[tokio::test]
async fn placed_start_sends_one_spawn() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.say_later(&run, "hello\n");
    fx.link.answer("spawn", ok());
    assert!(spawn::start(&fx.ctx, run.id).await.unwrap().is_none());
    let run = fx.state(run.id, RunState::Running).await;
    let calls = fx.calls(1).await;
    assert_eq!(calls[0].0, "vm");
    let s = spec(&calls[0].1);
    assert!(matches!(calls[0].1, HostCall::Spawn(_)));
    assert_eq!(s.repo, "example/side-app");
    assert_eq!(
        s.brief,
        fs::read_to_string(Path::new(&run.run_dir).join("brief.md")).unwrap()
    );
    assert!(s.inbox.contains("hello"), "{}", s.inbox);
    assert_eq!(s.goal.as_deref(), Some("ship it"));
    let l = fx.launches(run.id).await;
    assert_eq!(l.len(), 1);
    assert_eq!(l[0].id, s.at.launch_id);
    assert_eq!(l[0].host.as_deref(), Some("vm"));
    assert_eq!(l[0].window_id.as_deref(), Some("w7"));
    assert_eq!(l[0].account.as_deref(), Some("work"));
    assert_eq!(run.cwd, None);
    let p = fx.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!(p.host, "vm");
    assert_eq!(p.host_cwd.as_deref(), Some("/home/w/side-app"));
    assert_eq!(p.branch.as_deref(), Some("feature-x"));
    assert_eq!(p.label.as_deref(), Some("SIDE-1"));
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn placed_run_without_a_link_fails() {
    let fx = Fx::unlinked().await;
    let run = fx.placed("SIDE-1").await;
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);
    let want = format!(
        "run {} is placed on vm, but this machine has no link to worker hosts",
        run.id
    );
    assert!(fx.needs_owner().await[0].contains(&want));
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn same_host_relaunch_sends_host_relaunch() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    let key = ops::relaunch_retry_key(run.id);
    fx.store.meta_set(&key, "1:0").await.unwrap();
    fx.link.answer("relaunch", ok());
    spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    fx.state(run.id, RunState::Running).await;
    let calls = fx.calls(2).await;
    let HostCall::Relaunch { from, spec } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert_eq!(from.launch_id, self::spec(&calls[0].1).at.launch_id);
    assert_eq!(from.launch_n, 1);
    assert_eq!(spec.at.launch_n, 2);
    let l = fx.launches(run.id).await;
    assert_eq!(l[0].verdict, Some(Verdict::Relaunched));
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 1);
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn relaunch_after_a_refused_launch_sends_spawn() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link.answer(
        "spawn",
        Err(Error::HostRefused("host vm: refused: no".into())),
    );
    fx.link.answer("stop", stopped());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Failed).await;
    fx.calls(2).await;
    fx.link.answer("spawn", ok());
    spawn::launch(&fx.ctx, run.id, Cause::Relaunch)
        .await
        .unwrap();
    fx.state(run.id, RunState::Running).await;
    assert!(matches!(fx.calls(3).await[2].1, HostCall::Spawn(_)));
}

#[tokio::test]
async fn host_refusal_raises_needs_owner() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.say_later(&run, "hello\n");
    let text = "host vm: refused: vm does not accept side-app";
    fx.link
        .answer("spawn", Err(Error::HostRefused(text.into())));
    fx.link.answer("stop", stopped());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = fx.state(run.id, RunState::Failed).await;
    let calls = fx.calls(2).await;
    let HostCall::Stop { at, close, .. } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert_eq!(at.launch_id, spec(&calls[0].1).at.launch_id);
    assert_eq!(*close, Some(Verdict::Abandoned));
    let n = fx.needs_owner().await;
    assert_eq!(n.len(), 1, "{n:?}");
    assert_eq!(n[0], format!("spawn_failed: spawn failed: {text}"));
    assert!(fx.inbox(&run).contains("hello"));
    assert_eq!(
        fx.launches(run.id).await[0].verdict,
        Some(Verdict::Abandoned)
    );
}

#[tokio::test]
async fn spawn_timeout_stays_spawning() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link
        .answer("spawn", Err(Error::HostUnclear("spawn: timed out".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    for _ in 0..2 {
        fx.pass().await;
    }
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    assert_eq!(fx.launches(run.id).await[0].ended_at, None);
    assert_eq!(fx.needs_owner().await, Vec::<String>::new());
    fx.calls(1).await;
}

#[tokio::test]
async fn unanswered_launch_is_never_requeued() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link
        .answer("spawn", Err(Error::HostUnclear("spawn: timed out".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    // asked again while the host is away: the first send may have opened a tab
    fx.link.away("vm", "host vm down");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.launches(run.id).await[0].ended_at, None);
}

#[tokio::test]
async fn host_down_before_spawn_requeues() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.say_later(&run, "hello\n");
    fx.link.away("vm", "host vm down");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.waiting_reason.as_deref(), Some("waiting: host vm down"));
    assert_eq!(fx.launches(run.id).await.len(), 0);
    assert_eq!(fx.inbox(&run), "hello\n");
}

#[tokio::test]
async fn signals_apply_while_spawn_is_open() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let free = tokio::time::timeout(Duration::from_secs(1), lock.lock()).await;
    assert!(free.is_ok(), "the run lock is held while the call is open");
    drop(free);
    reply.send(ok()).ok();
    fx.state(run.id, RunState::Running).await;
}

#[tokio::test]
async fn close_while_spawning_stops_on_reply() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(fx.calls(1).await.len(), 1);
    fx.link.answer("stop", stopped());
    reply.send(ok()).ok();
    let calls = fx.calls(2).await;
    let HostCall::Stop { close, .. } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert_eq!(*close, Some(Verdict::Stopped));
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    assert_eq!(fx.rex_calls(), "");
}

/// Hide a table from the store, or bring it back: every read of it fails meanwhile.
async fn rename(fx: &Fx, from: &str, to: &str) {
    let conn = fx.store.raw_connection().unwrap();
    conn.execute(&format!("ALTER TABLE {from} RENAME TO {to}"), ())
        .await
        .unwrap();
}

/// A run closed while its spawn is open; then the worker's reply arrives with `table` unreadable
/// for `gone`. Its launch must be stopped all the same.
async fn stopped_without(table: &str, gone: Duration) {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Pass, None)
        .await
        .unwrap();
    fx.link.answer("stop", stopped());
    rename(&fx, table, "hidden").await;
    reply.send(ok()).ok();
    tokio::time::sleep(gone).await;
    rename(&fx, "hidden", table).await;
    let calls = fx.calls(2).await;
    let HostCall::Stop { close, .. } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert_eq!(*close, Some(Verdict::Stopped));
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn a_late_reply_waits_for_a_run_the_store_cannot_read() {
    stopped_without("runs", Duration::from_millis(400)).await;
}

#[tokio::test]
async fn a_late_reply_stops_its_launch_when_the_launches_cannot_be_read() {
    stopped_without("launches", Duration::from_millis(1500)).await;
}

#[tokio::test]
async fn text_during_spawn_is_said_after_it() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.say_later(&run, "one more thing\n");
    fx.link.answer(
        "say",
        Ok(HostReply::Said(ops::SayResult {
            outcome: ops::SayOutcome::Typed,
            message: "typed".into(),
        })),
    );
    reply.send(ok()).ok();
    let calls = fx.calls(2).await;
    let HostCall::Say { text, .. } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert!(text.contains("one more thing"), "{text}");
    fx.state(run.id, RunState::Running).await;
    assert_eq!(fx.inbox(&run), "");
}

#[tokio::test]
async fn review_on_other_host_uses_pr_branch() {
    let fx = Fx::new().await;
    let work = fx.placed("SIDE-1").await;
    fx.store
        .upsert_placed(&PlacedRow {
            run_id: work.id,
            host: "vm".into(),
            repo: Some("example/side-app".into()),
            branch: Some("feature-x".into()),
            head_sha: None,
            host_cwd: Some("/home/w/side-app".into()),
            rex_session: Some("fleet".into()),
            label: None,
            program_status: None,
            updated_at: 0,
        })
        .await
        .unwrap();
    let review = fx.review(&work, Some("vm2"), SHA).await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, review.id).await.unwrap();
    fx.state(review.id, RunState::Running).await;
    let calls = fx.calls(1).await;
    assert_eq!(calls[0].0, "vm2");
    let s = spec(&calls[0].1);
    assert_eq!(
        s.worktree,
        Some(WorktreeReq {
            branch: "review/SIDE-1-01234567".into(),
            base: Some("feature-x".into()),
        })
    );
    assert_eq!(s.review_sha.as_deref(), Some(SHA));
    assert_eq!(s.goal, None);
    assert_eq!(s.reuse_run, None);
    let sent = serde_json::to_string(s).unwrap();
    let hub = fx.dir.path().display().to_string();
    assert!(!sent.contains(&hub), "{sent}");
}

#[tokio::test]
async fn review_on_same_host_reuses_run() {
    let fx = Fx::new().await;
    let work = fx.placed("SIDE-1").await;
    let review = fx.review(&work, Some("vm"), SHA).await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, review.id).await.unwrap();
    fx.state(review.id, RunState::Running).await;
    let calls = fx.calls(1).await;
    let s = spec(&calls[0].1);
    assert_eq!(s.reuse_run, Some(work.id));
    assert_eq!(s.worktree, None);
}

#[tokio::test]
async fn hub_review_of_placed_work_uses_pr_branch() {
    let fx = Fx::new().await;
    let work = fx.placed("SIDE-1").await;
    git(&fx.project.root, &["branch", "feature-x"]);
    let head = git(&fx.project.root, &["rev-parse", "feature-x"]);
    fx.store
        .upsert_placed(&PlacedRow {
            run_id: work.id,
            host: "vm".into(),
            repo: None,
            branch: Some("feature-x".into()),
            head_sha: None,
            host_cwd: None,
            rex_session: None,
            label: None,
            program_status: None,
            updated_at: 0,
        })
        .await
        .unwrap();
    let review = fx.review(&work, None, &head).await;
    spawn::start(&fx.ctx, review.id).await.unwrap();
    let review = fx.run(review.id).await;
    assert_eq!(review.state, RunState::Running);
    let cwd = PathBuf::from(review.cwd.unwrap());
    assert_eq!(
        git(&cwd, &["rev-parse", "--abbrev-ref", "HEAD"]),
        format!("review/SIDE-1-{}", &head[..8])
    );
    assert_eq!(fx.link.calls().len(), 0);
}

#[tokio::test]
async fn hub_review_on_the_wrong_commit_fails() {
    let fx = Fx::new().await;
    let work = fx.placed("SIDE-1").await;
    git(&fx.project.root, &["branch", "feature-x"]);
    let head = git(&fx.project.root, &["rev-parse", "feature-x"]);
    fx.store
        .upsert_placed(&PlacedRow {
            run_id: work.id,
            host: "vm".into(),
            repo: None,
            branch: Some("feature-x".into()),
            head_sha: None,
            host_cwd: None,
            rex_session: None,
            label: None,
            program_status: None,
            updated_at: 0,
        })
        .await
        .unwrap();
    let review = fx.review(&work, None, SHA).await;
    spawn::start(&fx.ctx, review.id).await.unwrap();
    assert_eq!(fx.run(review.id).await.state, RunState::Failed);
    let want = format!("HEAD of review/SIDE-1-01234567 is {head}, not {SHA}");
    assert!(fx.needs_owner().await[0].contains(&want));
}

#[tokio::test]
async fn run_back_on_the_hub_starts_in_the_project_root() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    assert!(fx.store.place_run(run.id, None).await.unwrap());
    assert_eq!(fx.run(run.id).await.cwd, None);
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.cwd, Some(fx.project.root.display().to_string()));
}

impl Fx {
    /// One queue pass with `side-app` allowed on the worker only.
    async fn pass(&self) {
        let cfg = self.cfg.clone();
        let cfg_for = move |_: &str| {
            let mut c = cfg.clone();
            c.requires.hosts = Some(vec!["vm".into()]);
            c.machine.name = Some("mac".into());
            c
        };
        pass_placed(
            &*self.store,
            &FakeSampler(sample(64.0, 0.0)),
            &cfg_for,
            &clock(),
            &*self.ctx,
            &self.cfg.capacity,
            &RecentSpawns::default(),
            &NoHosts,
            &|_| None,
            &[worker("vm")],
        )
        .await
        .unwrap();
    }

    /// A queued run whose last launch is an open tab of the hub.
    async fn queued_with_hub_tab(&self) -> RunRow {
        let run = self.queued("SIDE-1").await;
        self.store
            .insert_launch(NewLaunch {
                id: "l-hub".into(),
                run_id: run.id,
                account: None,
                claude_home: None,
                runtime: Some("claude".into()),
                model: None,
                host: None,
            })
            .await
            .unwrap();
        self.store
            .set_launch_rex("l-hub", Some("w1"), "b1")
            .await
            .unwrap();
        self.run(run.id).await
    }
}

#[tokio::test]
async fn queued_run_with_live_hub_tab_is_not_placed() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    fs::create_dir_all(fx.dir.path().join("rex/alive")).unwrap();
    fs::write(fx.dir.path().join("rex/alive/b1"), "").unwrap();
    fx.pass().await;
    let run = fx.run(run.id).await;
    assert_eq!(run.host, None);
    assert_eq!(run.state, RunState::Running);
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.link.calls().len(), 0);
}

#[tokio::test]
async fn unreadable_rex_places_nothing() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    fs::write(fx.dir.path().join("rex/down"), "").unwrap();
    fx.pass().await;
    let run = fx.run(run.id).await;
    assert_eq!(run.host, None);
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(
        run.waiting_reason.as_deref(),
        Some("waiting: the tab of the last launch cannot be checked")
    );
    assert_eq!(fx.link.calls().len(), 0);
}

#[tokio::test]
async fn move_stops_the_old_host() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    let old = spec(&fx.calls(1).await[0].1).at.launch_id.clone();
    // back in the queue with the launch still open, then placed elsewhere
    fx.store
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    fx.store
        .transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await
        .unwrap();
    assert!(fx.store.place_run(run.id, Some("vm2")).await.unwrap());
    fx.link.answer("stop", stopped());
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    let calls = fx.calls(3).await;
    let stop = calls
        .iter()
        .find_map(|(h, c)| match c {
            HostCall::Stop { at, close, .. } => Some((h, at, close)),
            _ => None,
        })
        .unwrap();
    assert_eq!(stop.0, "vm");
    assert_eq!(stop.1.launch_id, old);
    assert_eq!(*stop.2, Some(Verdict::Relaunched));
    let spawn = calls
        .iter()
        .rfind(|(_, c)| matches!(c, HostCall::Spawn(_)))
        .unwrap();
    assert_eq!(spawn.0, "vm2");
    let l = fx.launches(run.id).await;
    assert_eq!(l[0].id, old);
    assert_eq!(l[0].verdict, Some(Verdict::Relaunched));
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 1);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn text_of_an_unanswered_launch_reaches_the_next_one() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.say_later(&run, "hello");
    fx.link
        .answer("spawn", Err(Error::HostUnclear("vm".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    // the run fails later; the host never reported the launch
    fx.store
        .transition(run.id, RunState::Failed, Cause::SpawnFailed, None)
        .await
        .unwrap();
    fx.link.answer("spawn", ok());
    ops::relaunch(&fx.ctx, &run_ref(&run), false, false, &Default::default())
        .await
        .unwrap();
    fx.calls(2).await;
    assert!(spec(&fx.link.calls()[1].1).inbox.contains("hello"));
}

// --- operating a placed run ---

fn said(outcome: ops::SayOutcome) -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Said(ops::SayResult {
        outcome,
        message: "from the host".into(),
    }))
}

fn tokens(input: u64) -> Tokens {
    Tokens {
        input,
        output: 2,
        cache_read: 3,
        cache_write: 4,
    }
}

impl Fx {
    /// The worker of the run's first launch exited and the run failed.
    async fn worker_exited(&self, run: &RunRow) {
        let id = self.launches(run.id).await[0].id.clone();
        self.store
            .end_launch(&id, Verdict::Abandoned, None)
            .await
            .unwrap();
        self.store
            .transition(run.id, RunState::Failed, Cause::Daemon, None)
            .await
            .unwrap();
    }

    /// A placed run whose first launch opened on `vm`: one `Spawn` call so far.
    async fn running(&self) -> RunRow {
        let run = self.placed("SIDE-1").await;
        self.link.answer("spawn", ok());
        spawn::start(&self.ctx, run.id).await.unwrap();
        self.state(run.id, RunState::Running).await
    }

    async fn to(&self, id: RunId, state: RunState) -> RunRow {
        self.store
            .transition(id, state, Cause::Worker, None)
            .await
            .unwrap()
    }

    /// The calls after the launch.
    fn after_spawn(&self) -> Vec<(String, HostCall)> {
        self.link.calls().split_off(1)
    }

    fn file(&self, run: &RunRow, name: &str) -> String {
        fs::read_to_string(Path::new(&run.run_dir).join(name)).unwrap_or_default()
    }

    async fn say(&self, run: &RunRow, text: &str) -> fleet_orchestrator::Result<ops::SayResult> {
        ops::say(&self.ctx, &run_ref(run), text).await
    }
}

#[tokio::test]
async fn ops_route_to_host() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    let r = fx.say(&run, "go on").await.unwrap();
    assert_eq!(r.message, "from the host");
    let screen = "one\n\ntoken ghp_0123456789abcdefghijABCDEFGHIJ012345\nlast\n";
    fx.link.answer(
        "peek",
        Ok(HostReply::Screen {
            text: screen.into(),
        }),
    );
    let seen = ops::peek(&fx.ctx, &run_ref(&run), 10).await.unwrap();
    assert_eq!(seen, ops::tail_redacted(screen, 10));
    assert!(!seen.contains("ghp_0123456789"), "{seen}");
    fx.link.answer("stop", stopped());
    ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    let other = fx.placed("SIDE-2").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, other.id).await.unwrap();
    fx.state(other.id, RunState::Running).await;
    fx.link.answer("stop", stopped());
    ops::close(&fx.ctx, &run_ref(&other), Verdict::Pass, None)
        .await
        .unwrap();
    let calls = fx.after_spawn();
    assert_eq!(calls.len(), 5, "{calls:?}");
    let launch = &fx.launches(run.id).await[0];
    assert!(calls.iter().all(|(h, _)| h == "vm"));
    let HostCall::Say { at, text } = &calls[0].1 else {
        panic!("{:?}", calls[0]);
    };
    assert_eq!(
        (at.launch_id.as_str(), text.as_str()),
        (launch.id.as_str(), "go on")
    );
    assert!(matches!(calls[1].1, HostCall::Peek { lines: 10, .. }));
    assert!(matches!(calls[2].1, HostCall::Stop { close: None, .. }));
    assert!(matches!(
        calls[4].1,
        HostCall::Stop {
            close: Some(Verdict::Pass),
            ..
        }
    ));
    assert_eq!(fx.file(&run, "inbox.md"), "");
    assert!(fx.file(&run, "inbox.delivered.md").contains("go on"));
    assert_eq!(launch.verdict, Some(Verdict::Stopped));
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn peek_without_an_open_launch_has_no_tab() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let e = ops::peek(&fx.ctx, &run_ref(&run), 10).await.unwrap_err();
    assert_eq!(e.to_string(), "SIDE-1 has no tab");
    assert_eq!(fx.link.calls().len(), 0);
}

#[tokio::test]
async fn say_passes_host_errors_through() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    for (reply, kind) in [
        (Error::HostUnclear("vm: timed out".into()), "unclear"),
        (Error::HostRefused("vm: no".into()), "refused"),
        (Error::HostAway("host vm: not sent, x".into()), "away"),
    ] {
        fx.link.answer("say", Err(reply));
        let e = fx.say(&run, "go on").await.unwrap_err();
        match kind {
            "unclear" => assert!(matches!(e, Error::HostUnclear(_)), "{e:?}"),
            "refused" => assert!(matches!(e, Error::HostRefused(_)), "{e:?}"),
            _ => assert!(matches!(e, Error::HostAway(_)), "{e:?}"),
        }
    }
    fx.link.away("vm", "host vm not connected");
    let e = fx.say(&run, "go on").await.unwrap_err();
    assert!(matches!(e, Error::HostAway(_)), "{e:?}");
    assert_eq!(e.to_string(), "host vm down");
    assert_eq!(fx.file(&run, "inbox.md"), "");
    assert_eq!(fx.file(&run, "inbox.delivered.md"), "");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn say_is_ok_when_the_hub_bookkeeping_fails() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    // the delivered log cannot be appended to
    fs::create_dir(Path::new(&run.run_dir).join("inbox.delivered.md")).unwrap();
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    let r = fx.say(&run, "go on").await.unwrap();
    assert_eq!(r.outcome, ops::SayOutcome::Typed);
}

#[tokio::test]
async fn inboxed_say_leaves_the_hub_inbox_alone() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let mut state = RunState::Running;
    for next in [RunState::Running, RunState::Blocked, RunState::Review] {
        if next != state {
            if state == RunState::Blocked {
                fx.to(run.id, RunState::Running).await;
            }
            fx.to(run.id, next).await;
            state = next;
        }
        fx.link.answer("say", said(ops::SayOutcome::Inboxed));
        let r = fx.say(&run, "later").await.unwrap();
        assert_eq!(r.outcome, ops::SayOutcome::Inboxed);
        assert_eq!(r.message, "from the host");
        assert_eq!(fx.run(run.id).await.state, next);
    }
    assert_eq!(fx.file(&run, "inbox.md"), "");
    assert_eq!(fx.file(&run, "inbox.delivered.md"), "");
}

#[tokio::test]
async fn say_sets_the_hub_program_status() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    for outcome in [ops::SayOutcome::Typed, ops::SayOutcome::InboxedRelaunched] {
        fx.store
            .set_program_status(run.id, Some("idle"), None, None)
            .await
            .unwrap();
        fx.link.answer("say", said(outcome));
        fx.say(&run, "go on").await.unwrap();
        assert_eq!(
            fx.run(run.id).await.prog_state.as_deref(),
            Some("working"),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn say_answers_a_blocked_run() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.to(run.id, RunState::Blocked).await;
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    fx.say(&run, "yes").await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert!(fx.file(&run, "status").starts_with("working\n"));
    assert_eq!(fx.launches(run.id).await[0].messages, 1);
}

#[tokio::test]
async fn changes_asked_reaches_host_as_say() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.to(run.id, RunState::Review).await;
    fx.store
        .set_run_verdict(run.id, Some(Verdict::Pass))
        .await
        .unwrap();
    let review = fx.review(&run, None, SHA).await;
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    fx.say(&run, "please change it").await.unwrap();
    let calls = fx.after_spawn();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(matches!(&calls[0].1, HostCall::Say { text, .. } if text == "please change it"));
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.verdict, None);
    let review = fx.run(review.id).await;
    assert_eq!(review.state, RunState::Closed);
    assert_eq!(review.verdict.as_deref(), Some("abandoned"));
}

#[tokio::test]
async fn direct_launch_paths_are_routed() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.worker_exited(&run).await;
    fx.link.answer("relaunch", ok());
    let r = fx.say(&run, "try again").await.unwrap();
    assert_eq!(r.outcome, ops::SayOutcome::InboxedRelaunched);
    fx.state(run.id, RunState::Running).await;
    let calls = fx.calls(2).await;
    assert!(spec(&calls[1].1).inbox.contains("try again"));
    // a manual relaunch, with the hub's battery gate closed
    fx.store
        .meta_set(fleet_orchestrator::queue::NO_SPAWN_KEY, "battery low")
        .await
        .unwrap();
    fx.link.answer("relaunch", ok());
    ops::relaunch_manual(
        &fx.ctx,
        &run_ref(&run),
        true,
        false,
        &Default::default(),
        false,
    )
    .await
    .unwrap();
    fx.state(run.id, RunState::Running).await;
    assert!(matches!(fx.calls(3).await[2].1, HostCall::Relaunch { .. }));
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn say_on_a_failed_run_with_the_host_down_writes_nothing() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.worker_exited(&run).await;
    fx.link.away("vm", "host vm skewed");
    let e = fx.say(&run, "try again").await.unwrap_err();
    assert!(matches!(e, Error::HostAway(_)), "{e:?}");
    assert_eq!(e.to_string(), "host vm skewed");
    assert_eq!(fx.file(&run, "inbox.md"), "");
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);
    assert_eq!(fx.launches(run.id).await.len(), 1);
}

#[tokio::test]
async fn say_while_spawning_waits_in_the_hub_inbox() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    let r = fx.say(&run, "one more thing").await.unwrap();
    assert_eq!(r.outcome, ops::SayOutcome::Inboxed);
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    reply.send(ok()).ok();
    let calls = fx.calls(2).await;
    assert!(matches!(&calls[1].1, HostCall::Say { text, .. } if text.contains("one more thing")));
}

#[tokio::test]
async fn relaunch_with_the_host_down_changes_nothing() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.to(run.id, RunState::Review).await;
    fx.say_later(&run, "keep me\n");
    fx.link.away("vm", "host vm down");
    let o = fleet_orchestrator::protocol::SpawnOverrides {
        model: Some("other".into()),
        ..Default::default()
    };
    let e = ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &o)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::HostAway(_)), "{e:?}");
    assert_eq!(e.to_string(), "host vm down");
    assert!(
        ops::relaunch_or_fail(&fx.ctx, &run_ref(&run), &o)
            .await
            .unwrap()
            .is_none()
    );
    let after = fx.run(run.id).await;
    assert_eq!(after.state, RunState::Review);
    assert_eq!(after.model, run.model);
    assert_eq!(fx.inbox(&run), "keep me\n");
    assert_eq!(fx.launches(run.id).await.len(), 1);
    let retry = fx.store.meta_get(&ops::relaunch_retry_key(run.id)).await;
    assert!(retry.unwrap().is_some());
}

#[tokio::test]
async fn relaunch_of_queued_placed_run_stays_queued() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let o = fleet_orchestrator::protocol::SpawnOverrides {
        model: Some("other".into()),
        account: Some("work".into()),
        ..Default::default()
    };
    ops::relaunch_manual(&fx.ctx, &run_ref(&run), false, false, &o, false)
        .await
        .unwrap();
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.host.as_deref(), Some("vm"));
    assert_eq!(run.model.as_deref(), Some("other"));
    assert_eq!(run.account.as_deref(), Some("work"));
    assert!(run.priority > 0);
    assert_eq!(fx.launches(run.id).await.len(), 0);
    assert_eq!(fx.link.calls().len(), 0);

    // asked for another machine and not placed yet
    let p = SpawnParams {
        manager: None,
        host: Some("vm".into()),
        account: None,
        requires: None,
        project_root: fx.project.root.display().to_string(),
        ticket: "SIDE-2".into(),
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
    };
    let mut cfg = fx.cfg.clone();
    cfg.requires.hosts = Some(vec!["vm".into()]);
    cfg.hosts = vec![worker("vm").cfg];
    let asked = spawn::prepare_run(&fx.ctx, &fx.project, &cfg, &p)
        .await
        .unwrap();
    assert_eq!(asked.host, None);
    ops::relaunch(&fx.ctx, &run_ref(&asked), false, false, &Default::default())
        .await
        .unwrap();
    let asked = fx.run(asked.id).await;
    assert_eq!(asked.state, RunState::Queued);
    assert!(asked.priority > 0);
    assert_eq!(fx.launches(asked.id).await.len(), 0);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn close_books_host_tokens() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let launch = fx.launches(run.id).await[0].id.clone();
    fx.store
        .raise_launch_tokens(&launch, tokens(1))
        .await
        .unwrap();
    fx.link.answer(
        "stop",
        Ok(HostReply::Stopped {
            tokens: Some(tokens(50)),
        }),
    );
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Pass, Some("done"))
        .await
        .unwrap();
    let calls = fx.after_spawn();
    assert_eq!(calls.len(), 1, "{calls:?}");
    let HostCall::Stop { at, close, note } = &calls[0].1 else {
        panic!("{:?}", calls[0]);
    };
    assert_eq!(at.launch_id, launch);
    assert_eq!(*close, Some(Verdict::Pass));
    assert_eq!(note.as_deref(), Some("done"));
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].tokens, Some(tokens(50)));
    assert_eq!(out[0].note.as_deref(), Some("done"));
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn close_with_host_down_closes_without_tokens() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.away("vm", "host vm not connected");
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].tokens, None);
    assert_eq!(out[0].note.as_deref(), Some(AWAY_NOTE));
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn close_stops_each_launch_on_its_own_machine() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    fx.store
        .insert_launch(NewLaunch {
            id: "l-vm".into(),
            run_id: run.id,
            account: None,
            claude_home: None,
            runtime: Some("claude".into()),
            model: None,
            host: Some("vm".into()),
        })
        .await
        .unwrap();
    fx.store
        .set_launch_rex("l-vm", Some("w7"), "b7")
        .await
        .unwrap();
    fx.link.answer("stop", stopped());
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Abandoned, None)
        .await
        .unwrap();
    let calls = fx.link.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(matches!(&calls[0].1, HostCall::Stop { at, .. } if at.launch_id == "l-vm"));
    let rex = fx.rex_calls();
    assert!(rex.contains("w1"), "{rex}");
    assert!(!rex.contains("w7"), "{rex}");
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 2);
}

/// The run was on a host before; a relaunch here ended the launch but could not close its tab.
#[tokio::test]
async fn close_takes_down_the_hub_tab_a_relaunch_left() {
    let fx = Fx::new().await;
    let run = fx.queued("SIDE-1").await;
    fx.open_launch(&run, "l-vm", "vm").await;
    let ended = fx.store.end_launch("l-vm", Verdict::Relaunched, None);
    ended.await.unwrap();
    fx.store
        .insert_launch(NewLaunch {
            id: "l-hub".into(),
            run_id: run.id,
            account: None,
            claude_home: None,
            runtime: Some("claude".into()),
            model: None,
            host: None,
        })
        .await
        .unwrap();
    let opened = fx.store.set_launch_rex("l-hub", Some("w1"), "b1");
    opened.await.unwrap();
    let rex = fx.dir.path().join("rex");
    fs::create_dir_all(rex.join("alive")).unwrap();
    fs::write(rex.join("alive/b1"), "").unwrap();
    for (state, cause) in [
        (RunState::Spawning, Cause::Scheduler),
        (RunState::Running, Cause::SpawnOk),
    ] {
        fx.store
            .transition(run.id, state, cause, None)
            .await
            .unwrap();
    }
    fs::write(rex.join("fail_close"), "").unwrap();
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .map(drop)
        .unwrap_err();
    let l = fx.launches(run.id).await.pop().unwrap();
    assert_eq!(
        (l.id.as_str(), l.verdict),
        ("l-hub", Some(Verdict::Relaunched))
    );
    assert!(rex.join("alive/b1").exists());

    fs::remove_file(rex.join("fail_close")).unwrap();
    fx.close(&run).await;
    assert!(
        !rex.join("alive/b1").exists(),
        "the worker outlived its run"
    );
}

#[tokio::test]
async fn stop_with_host_down_changes_nothing() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.away("vm", "host vm not connected");
    let e = ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap_err();
    assert_eq!(e.to_string(), "host vm down");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.launches(run.id).await[0].ended_at, None);
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 0);
}

#[tokio::test]
async fn stop_while_spawning_asks_to_retry() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let _reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    let e = ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap_err();
    assert_eq!(
        e.to_string(),
        "SIDE-1 is still starting on vm, retry in a moment"
    );
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    assert_eq!(fx.link.calls().len(), 1);
}

#[tokio::test]
async fn switch_refuses_placed_runs() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let e = switch::request(
        &fx.ctx,
        fleet_orchestrator::protocol::SwitchParams {
            run: "SIDE-1".into(),
            account: "work".into(),
            now: true,
            project: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(
        e.to_string(),
        "switch is not available for runs on a worker host yet"
    );
    fx.store.set_switch_to(run.id, Some("work")).await.unwrap();
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.run(run.id).await.switch_to, None);
    assert_eq!(fx.link.calls().len(), 1);
}

// --- open launches, whatever the run's state ---

impl Fx {
    /// A `Failed` run whose first launch is still open.
    async fn failed_with_a_worker(&self) -> RunRow {
        let run = self.running().await;
        self.store
            .transition(run.id, RunState::Failed, Cause::Daemon, None)
            .await
            .unwrap()
    }

    /// A `Queued` run whose first launch is still open: the relaunch never left the hub.
    async fn queued_with_a_worker(&self) -> RunRow {
        let run = self.running().await;
        self.link
            .answer("relaunch", Err(Error::HostAway("host vm down".into())));
        spawn::launch(&self.ctx, run.id, Cause::RelaunchReplace)
            .await
            .unwrap();
        self.calls(2).await;
        self.state(run.id, RunState::Queued).await
    }

    async fn open_launch(&self, run: &RunRow, id: &str, host: &str) {
        self.store
            .insert_launch(NewLaunch {
                id: id.into(),
                run_id: run.id,
                account: None,
                claude_home: None,
                runtime: Some("claude".into()),
                model: None,
                host: Some(host.into()),
            })
            .await
            .unwrap();
        self.store
            .set_launch_rex(id, Some("w9"), "b9")
            .await
            .unwrap();
    }

    fn stops(&self, after: usize) -> Vec<(String, String)> {
        let mut stops: Vec<_> = self
            .link
            .calls()
            .split_off(after)
            .into_iter()
            .map(|(h, c)| match c {
                HostCall::Stop { at, .. } => (h, at.launch_id),
                c => panic!("{c:?}"),
            })
            .collect();
        stops.sort();
        stops
    }
}

#[tokio::test]
async fn failed_run_with_an_open_launch_reaches_its_worker() {
    let fx = Fx::new().await;
    let run = fx.failed_with_a_worker().await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    let status = fx.file(&run, "status");
    fx.say(&run, "still there?").await.unwrap();
    let calls = fx.link.calls();
    assert!(
        matches!(&calls[1].1, HostCall::Say { at, .. } if at.launch_id == first),
        "{calls:?}"
    );
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);
    assert_eq!(fx.file(&run, "status"), status);
    fx.link.answer("stop", stopped());
    ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap();
    assert_eq!(fx.stops(2), [("vm".into(), first)]);
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 1);
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn close_of_a_failed_run_stops_its_open_launch() {
    let fx = Fx::new().await;
    let run = fx.failed_with_a_worker().await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.link.answer("stop", stopped());
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(fx.stops(1), [("vm".into(), first)]);
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn queued_run_with_an_open_launch_is_stopped_not_lost() {
    let fx = Fx::new().await;
    let run = fx.queued_with_a_worker().await;
    let first = fx.launches(run.id).await[0].id.clone();
    ops::relaunch(&fx.ctx, &run_ref(&run), false, false, &Default::default())
        .await
        .unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    assert_eq!(fx.launches(run.id).await[0].ended_at, None);
    fx.link.answer("stop", stopped());
    ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap();
    assert_eq!(fx.stops(2), [("vm".into(), first)]);
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn close_of_a_queued_run_stops_its_open_launch() {
    let fx = Fx::new().await;
    let run = fx.queued_with_a_worker().await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.link.answer("stop", stopped());
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(fx.stops(2), [("vm".into(), first)]);
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn close_stops_every_open_launch_on_every_host() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.open_launch(&run, "l-second", "vm").await;
    fx.open_launch(&run, "l-other", "vm2").await;
    for _ in 0..3 {
        fx.link.answer("stop", stopped());
    }
    ops::close(&fx.ctx, &run_ref(&run), Verdict::Abandoned, None)
        .await
        .unwrap();
    let mut want = vec![
        ("vm".to_owned(), first),
        ("vm".to_owned(), "l-second".to_owned()),
        ("vm2".to_owned(), "l-other".to_owned()),
    ];
    want.sort();
    assert_eq!(fx.stops(1), want);
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 3);
}

// --- a close while a launch is on its way ---

const AWAY_NOTE: &str = "host vm down: launch 1 not confirmed stopped, tokens not booked, \
                         it stops the worker when it is back";

impl Fx {
    async fn close(&self, run: &RunRow) {
        ops::close(&self.ctx, &run_ref(run), Verdict::Pass, None)
            .await
            .unwrap();
    }

    /// The note of the outcome of launch `n`, once it says `want`.
    async fn noted(&self, run: &RunRow, n: u32, want: &str) {
        let mut note = None;
        for _ in 0..support::polls(10) {
            let out = self.store.list_outcomes(run.id).await.unwrap();
            note = out
                .into_iter()
                .find(|o| o.launches == i64::from(n))
                .and_then(|o| o.note);
            let owner = self.needs_owner().await;
            if note.as_deref().is_some_and(|x| x.contains(want))
                && owner.iter().any(|x| x.contains(want))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "note {note:?}, needs owner {:?}: no {want:?}",
            self.needs_owner().await
        );
    }

    async fn silent(&self, run: &RunRow) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        for o in self.store.list_outcomes(run.id).await.unwrap() {
            assert_eq!(o.note, None, "launch {}", o.launches);
        }
        assert_eq!(self.needs_owner().await, Vec::<String>::new());
    }

    fn launch_ids(&self, launches: &[LaunchRow]) -> Vec<(String, String)> {
        let mut ids: Vec<_> = launches
            .iter()
            .map(|l| ("vm".to_owned(), l.id.clone()))
            .collect();
        ids.sort();
        ids
    }

    /// Launch 1 open, launch 2 in flight, then the run closed; launch 1's stop answered.
    async fn closed_while_relaunching(
        &self,
    ) -> (
        RunRow,
        tokio::sync::oneshot::Sender<fleet_orchestrator::Result<HostReply>>,
    ) {
        let run = self.running().await;
        let reply = self.link.hold("relaunch");
        spawn::launch(&self.ctx, run.id, Cause::RelaunchReplace)
            .await
            .unwrap();
        self.calls(2).await;
        self.link.answer("stop", stopped());
        self.close(&run).await;
        let first = self.launches(run.id).await[0].clone();
        assert_eq!(self.stops(2), self.launch_ids(&[first]));
        (run, reply)
    }

    /// The first launch in flight, then the run closed: nothing sent yet.
    async fn closed_while_spawning(
        &self,
    ) -> (
        RunRow,
        tokio::sync::oneshot::Sender<fleet_orchestrator::Result<HostReply>>,
    ) {
        let run = self.placed("SIDE-1").await;
        let reply = self.link.hold("spawn");
        spawn::start(&self.ctx, run.id).await.unwrap();
        self.calls(1).await;
        self.close(&run).await;
        self.calls(1).await;
        (run, reply)
    }

    async fn unanswered(&self) -> RunRow {
        let run = self.placed("SIDE-1").await;
        self.link.answer("spawn", unclear());
        spawn::start(&self.ctx, run.id).await.unwrap();
        self.calls(1).await;
        run
    }
}

fn unclear() -> fleet_orchestrator::Result<HostReply> {
    Err(Error::HostUnclear("spawn: timed out".into()))
}

fn refused(text: &str) -> fleet_orchestrator::Result<HostReply> {
    Err(Error::HostRefused(format!("host vm: {text}")))
}

#[tokio::test]
async fn close_while_relaunching_then_refused_stops_both() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_relaunching().await;
    fx.link.answer("stop", refused("busy"));
    reply.send(refused("no")).ok();
    fx.calls(4).await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(2), fx.launch_ids(&l));
    fx.noted(&run, 2, "host vm: launch 2 not confirmed stopped")
        .await;
}

#[tokio::test]
async fn close_while_relaunching_then_away_stops_the_open_one() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_relaunching().await;
    reply.send(Err(Error::HostAway("host vm down".into()))).ok();
    fx.silent(&run).await;
    fx.calls(3).await;
}

#[tokio::test]
async fn close_while_relaunching_then_unclear_stops_both() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_relaunching().await;
    fx.link.answer("stop", unclear());
    reply.send(unclear()).ok();
    fx.calls(4).await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(2), fx.launch_ids(&l));
    fx.noted(&run, 2, "host vm: launch 2 not confirmed stopped")
        .await;
}

#[tokio::test]
async fn close_while_spawning_then_unclear_stops_it() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_spawning().await;
    fx.link
        .answer("stop", Err(Error::HostAway("host vm down".into())));
    reply.send(unclear()).ok();
    fx.calls(2).await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(1), fx.launch_ids(&l));
    fx.noted(&run, 1, AWAY_NOTE).await;
}

#[tokio::test]
async fn close_while_spawning_notes_a_stop_that_fails_after_the_reply() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_spawning().await;
    fx.link.answer("stop", refused("busy"));
    reply.send(ok()).ok();
    fx.noted(&run, 1, "host vm: launch 1 not confirmed stopped")
        .await;
}

#[tokio::test]
async fn close_after_an_unclear_launch_stops_it() {
    let fx = Fx::new().await;
    let run = fx.unanswered().await;
    fx.link.answer("stop", stopped());
    fx.close(&run).await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(1), fx.launch_ids(&l));
    fx.silent(&run).await;
}

#[tokio::test]
async fn stop_after_an_unclear_launch_says_to_close() {
    let fx = Fx::new().await;
    let run = fx.unanswered().await;
    let e = ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap_err();
    assert_eq!(
        e.to_string(),
        "SIDE-1: vm did not say whether the worker started: use `fleet close`"
    );
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    fx.calls(1).await;
}

#[tokio::test]
async fn close_notes_a_refused_stop_but_not_a_stale_one() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.answer("stop", refused("busy"));
    fx.close(&run).await;
    fx.noted(&run, 1, "host vm: launch 1 not confirmed stopped")
        .await;

    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.answer("stop", refused("stale launch"));
    fx.close(&run).await;
    fx.silent(&run).await;
}

#[tokio::test]
async fn close_without_a_link_says_nothing_was_sent() {
    let fx = Fx::unlinked().await;
    let run = fx.placed("SIDE-1").await;
    fx.open_launch(&run, "l-vm", "vm").await;
    fx.close(&run).await;
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    let note = out[0].note.clone().unwrap();
    assert!(note.contains("no link to worker hosts"), "{note}");
    assert!(!note.contains("when it is back"), "{note}");
}

#[tokio::test]
async fn queued_close_puts_the_note_on_the_transition() {
    let fx = Fx::new().await;
    let run = fx.queued_with_a_worker().await;
    fx.link.away("vm", "host vm not connected");
    fx.close(&run).await;
    let closed: Vec<_> = fake_store::all_events(&fx.store)
        .await
        .into_iter()
        .filter_map(|e| e.payload)
        .filter(|p| p["to"] == "closed")
        .collect();
    assert_eq!(closed[0]["note"], AWAY_NOTE, "{closed:?}");
}

#[tokio::test]
async fn stop_keeps_the_tokens_of_the_host_that_answered() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.open_launch(&run, "l-vm2", "vm2").await;
    let tokens = Tokens {
        input: 7,
        ..Default::default()
    };
    fx.link.answer(
        "stop",
        Ok(HostReply::Stopped {
            tokens: Some(tokens),
        }),
    );
    fx.link.answer("stop", unclear());
    ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap_err();
    let l = fx.launches(run.id).await;
    assert_eq!(l[0].tokens, Some(tokens));
}

#[tokio::test]
async fn stop_reads_the_state_again_after_the_host_call() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let reply = fx.link.hold("stop");
    let (ctx, r) = (fx.ctx.clone(), run_ref(&run));
    let stop = tokio::spawn(async move { ops::stop(&ctx, &r).await });
    fx.calls(2).await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    reply.send(stopped()).ok();
    stop.await.unwrap().unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(out[0].final_state, "failed");
}

#[tokio::test]
async fn say_sets_the_placed_program_status() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.link.answer("say", said(ops::SayOutcome::Typed));
    fx.say(&run, "go on").await.unwrap();
    let row = fx.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!(row.program_status.as_deref(), Some("working"));
}

#[tokio::test]
async fn relaunch_with_a_bad_override_leaves_the_review() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    let o = fleet_orchestrator::protocol::SpawnOverrides {
        runtime: Some("nope".into()),
        ..Default::default()
    };
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &o)
        .await
        .unwrap_err();
    assert_eq!(fx.run(run.id).await.state, RunState::Review);
}

#[tokio::test]
async fn failed_say_creates_no_empty_inbox() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    let run = fx
        .store
        .transition(run.id, RunState::Failed, Cause::SpawnFailed, None)
        .await
        .unwrap();
    let inbox = Path::new(&run.run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fx.link.away_after_ready("vm", "host vm down");
    fx.say(&run, "hello").await.unwrap_err();
    assert!(!inbox.exists());
}

// --- stops the hub still owes a host ---

impl Fx {
    /// fleetd restarted: the store stays, what was only in memory is gone.
    fn restart(&mut self) {
        let mut ctx = (*self.ctx).clone();
        ctx.run_locks = Default::default();
        self.ctx = Arc::new(ctx);
    }

    async fn owed(&self) -> Vec<String> {
        let owed = ops::owed_stops(&self.ctx, "vm").await.unwrap();
        owed.into_iter().map(|o| o.launch).collect()
    }

    async fn no_owed(&self) {
        for _ in 0..support::polls(10) {
            if self.owed().await.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("still owed: {:?}", self.owed().await);
    }

    /// The host refused a relaunch after it recorded it, and the stop sent then was lost.
    async fn lost_stop_after_a_refusal(&self) -> RunRow {
        let run = self.running().await;
        self.link.answer("relaunch", refused("no"));
        self.link.answer("stop", unclear());
        spawn::launch(&self.ctx, run.id, Cause::RelaunchReplace)
            .await
            .unwrap();
        self.calls(3).await;
        self.state(run.id, RunState::Running).await
    }

    async fn send_owed(&self) {
        ops::send_owed_stops(&self.ctx, Duration::ZERO)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn close_after_a_restart_stops_the_launch_still_in_its_call() {
    let mut fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let _reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.restart();
    fx.link.answer("stop", refused("busy"));
    fx.close(&run).await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(1), fx.launch_ids(&l));
    fx.noted(&run, 1, "host vm: launch 1 not confirmed stopped")
        .await;
}

#[tokio::test]
async fn restart_after_a_close_sends_the_promised_stop() {
    let mut fx = Fx::new().await;
    let (run, _reply) = fx.closed_while_spawning().await;
    let first = fx.launches(run.id).await[0].id.clone();
    assert_eq!(fx.owed().await, vec![first]);
    fx.silent(&run).await;
    fx.restart();
    fx.link.answer("stop", stopped());
    fx.send_owed().await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(1), fx.launch_ids(&l));
    assert!(fx.owed().await.is_empty());
    fx.silent(&run).await;
}

#[tokio::test]
async fn an_owed_stop_that_fails_at_startup_is_told_and_kept() {
    let mut fx = Fx::new().await;
    let (run, _reply) = fx.closed_while_spawning().await;
    fx.restart();
    fx.link.away("vm", "host vm down");
    fx.send_owed().await;
    fx.noted(&run, 1, AWAY_NOTE).await;
    assert_eq!(fx.owed().await.len(), 1);
}

#[tokio::test]
async fn an_answered_close_owes_nothing() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_spawning().await;
    reply.send(Err(Error::HostAway("host vm down".into()))).ok();
    fx.no_owed().await;
    fx.silent(&run).await;

    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_spawning().await;
    fx.link.answer("stop", stopped());
    reply.send(ok()).ok();
    fx.calls(2).await;
    fx.no_owed().await;
    fx.silent(&run).await;
}

#[tokio::test]
async fn stop_after_a_restart_says_to_close() {
    let mut fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let _reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.restart();
    let e = ops::stop(&fx.ctx, &run_ref(&run)).await.unwrap_err();
    assert_eq!(
        e.to_string(),
        "SIDE-1: vm did not say whether the worker started: use `fleet close`"
    );
    fx.calls(1).await;
}

#[tokio::test]
async fn close_sends_the_stop_lost_after_a_refusal() {
    let fx = Fx::new().await;
    let run = fx.lost_stop_after_a_refusal().await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.owed().await, vec![l[1].id.clone()]);
    // the newest launch is asked first
    fx.link.answer("stop", stopped());
    fx.link.answer("stop", refused("stale launch"));
    fx.close(&run).await;
    assert_eq!(fx.stops(3), fx.launch_ids(&l));
    assert!(fx.owed().await.is_empty());
    for o in fx.store.list_outcomes(run.id).await.unwrap() {
        assert_eq!(o.note, None, "launch {}", o.launches);
    }
    // only the refused relaunch is told
    assert_eq!(
        fx.needs_owner().await,
        vec!["spawn_failed: spawn failed: host vm: no".to_owned()]
    );
}

#[tokio::test]
async fn close_tells_a_stale_stop_while_a_newer_one_is_unconfirmed() {
    let fx = Fx::new().await;
    let run = fx.lost_stop_after_a_refusal().await;
    // the newest launch is asked first
    fx.link.answer("stop", refused("busy"));
    fx.link.answer("stop", refused("stale launch"));
    fx.close(&run).await;
    fx.noted(&run, 1, "host vm: launch 2 not confirmed stopped")
        .await;
    fx.noted(&run, 1, "host vm: launch 1 not confirmed stopped")
        .await;
    assert_eq!(fx.owed().await.len(), 2);
}

#[tokio::test]
async fn startup_sends_the_stop_lost_after_a_refusal() {
    let mut fx = Fx::new().await;
    let run = fx.lost_stop_after_a_refusal().await;
    fx.restart();
    fx.link.answer("stop", stopped());
    fx.send_owed().await;
    let l = fx.launches(run.id).await;
    assert_eq!(fx.stops(3), fx.launch_ids(&l[1..]));
    assert!(fx.owed().await.is_empty());
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    // only the refusal: no close was interrupted here
    assert_eq!(fx.needs_owner().await.len(), 1);
}

#[tokio::test]
async fn stop_retries_when_a_relaunch_opened_meanwhile() {
    let fx = Arc::new(Fx::new().await);
    let run = fx.running().await;
    let held = fx.link.hold("stop");
    let stopping = {
        let (fx, run) = (fx.clone(), run.clone());
        tokio::spawn(async move { ops::stop(&fx.ctx, &run_ref(&run)).await })
    };
    fx.calls(2).await;
    fx.link.answer("relaunch", ok());
    spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    fx.calls(3).await;
    fx.state(run.id, RunState::Running).await;
    held.send(stopped()).ok();
    let e = stopping.await.unwrap().unwrap_err();
    assert_eq!(
        e.to_string(),
        "SIDE-1 is still starting on vm, retry in a moment"
    );
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.launches(run.id).await[1].ended_at, None);
}

#[tokio::test]
async fn a_restart_during_the_stop_of_a_close_keeps_it_owed() {
    let mut fx = Fx::new().await;
    let run = fx.unanswered().await;
    let _held = fx.link.hold("stop");
    let closing = {
        let (ctx, run) = (fx.ctx.clone(), run.clone());
        tokio::spawn(async move { ops::close(&ctx, &run_ref(&run), Verdict::Pass, None).await })
    };
    fx.calls(2).await;
    closing.abort();
    assert!(closing.await.unwrap_err().is_cancelled());
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
    let first = fx.launches(run.id).await[0].id.clone();
    assert_eq!(fx.owed().await, vec![first]);
    fx.restart();
    fx.link.answer("stop", refused("busy"));
    fx.send_owed().await;
    fx.calls(3).await;
    let owner = fx.needs_owner().await;
    assert!(
        owner[0].contains("host vm: launch 1 not confirmed stopped"),
        "{owner:?}"
    );
    assert_eq!(fx.owed().await.len(), 1);
}

#[tokio::test]
async fn every_stop_of_a_close_is_owed_before_the_first_call() {
    let mut fx = Fx::new().await;
    let run = fx.running().await;
    fx.open_launch(&run, "second", "vm2").await;
    let _held = fx.link.hold("stop");
    let closing = {
        let (ctx, run) = (fx.ctx.clone(), run.clone());
        tokio::spawn(async move { ops::close(&ctx, &run_ref(&run), Verdict::Pass, None).await })
    };
    fx.calls(2).await;
    closing.abort();
    fx.restart();
    assert_eq!(fx.owed().await.len(), 1);
    assert_eq!(ops::owed_stops(&fx.ctx, "vm2").await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_stale_stop_beside_a_launch_in_its_call_is_sent_again() {
    let fx = Fx::new().await;
    let run = fx.running().await;
    let reply = fx.link.hold("relaunch");
    spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    fx.calls(2).await;
    // the host knows launch 2 already, and refuses it afterwards
    fx.link.answer("stop", refused("stale launch"));
    fx.close(&run).await;
    assert_eq!(fx.owed().await.len(), 2);
    fx.link.answer("stop", stopped());
    fx.link.answer("stop", stopped());
    reply.send(refused("no")).ok();
    fx.no_owed().await;
    let l = fx.launches(run.id).await;
    let ids: Vec<String> = fx.link.calls()[2..]
        .iter()
        .map(|(_, c)| match c {
            HostCall::Stop { at, .. } => at.launch_id.clone(),
            c => panic!("{c:?}"),
        })
        .collect();
    assert_eq!(ids, [&l[0].id, &l[1].id, &l[0].id].map(String::clone));
    fx.silent(&run).await;
}

#[tokio::test]
async fn a_launch_that_was_never_sent_owes_no_stop() {
    let fx = Fx::new().await;
    let (run, reply) = fx.closed_while_spawning().await;
    assert_eq!(fx.owed().await.len(), 1);
    reply
        .send(Err(Error::Other("the call is too large".into())))
        .ok();
    fx.no_owed().await;
    fx.calls(1).await;
    fx.silent(&run).await;
}

#[tokio::test]
async fn an_owed_stop_cleared_during_the_wait_is_not_sent() {
    let mut fx = Fx::new().await;
    let (run, _reply) = fx.closed_while_spawning().await;
    fx.restart();
    fx.link.away("vm", "host vm down");
    let sending = {
        let ctx = fx.ctx.clone();
        tokio::spawn(async move { ops::send_owed_stops(&ctx, Duration::from_millis(400)).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let first = fx.launches(run.id).await[0].id.clone();
    ops::clear_owed_stop(&fx.ctx, &first).await.unwrap();
    sending.await.unwrap().unwrap();
    fx.silent(&run).await;
}

#[tokio::test]
async fn an_owed_stop_of_an_unknown_run_does_not_hold_the_others() {
    let mut fx = Fx::new().await;
    let (_run, _reply) = fx.closed_while_spawning().await;
    fx.restart();
    let lost = ops::OwedStop {
        run: 9999,
        host: "vm".into(),
        launch: "gone".into(),
        n: 9,
        close: Verdict::Pass,
    };
    fx.store
        .meta_set("stop_owed:gone", &serde_json::to_string(&lost).unwrap())
        .await
        .unwrap();
    fx.link.answer("stop", stopped());
    fx.send_owed().await;
    fx.calls(2).await;
    assert_eq!(fx.owed().await, vec!["gone".to_owned()]);
}

#[tokio::test]
async fn an_owed_stop_that_keeps_failing_is_told_once() {
    let mut fx = Fx::new().await;
    let (run, _reply) = fx.closed_while_spawning().await;
    fx.link.away("vm", "host vm down");
    for _ in 0..3 {
        fx.restart();
        fx.send_owed().await;
    }
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(out[0].note.as_deref(), Some(AWAY_NOTE));
    assert_eq!(
        fx.needs_owner().await,
        vec![format!("stop_unconfirmed: {AWAY_NOTE}")]
    );
    assert_eq!(fx.owed().await.len(), 1);

    // told by the close itself: a start does not repeat it
    let mut fx = Fx::new().await;
    let run = fx.unanswered().await;
    fx.link.away("vm", "host vm down");
    fx.close(&run).await;
    fx.restart();
    fx.send_owed().await;
    let out = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(out[0].note.as_deref(), Some(AWAY_NOTE));
    assert_eq!(fx.needs_owner().await.len(), 1);
}

#[tokio::test]
async fn a_stale_stop_waits_for_every_newer_launch_in_its_call() {
    // whatever the reply of launch 3 is, the stop of launch 2 is sent again after it
    let replies: [fn() -> fleet_orchestrator::Result<HostReply>; 5] = [
        ok,
        || refused("no"),
        unclear,
        || Err(Error::HostAway("host vm down".into())),
        || Err(Error::Other("the call is too large".into())),
    ];
    for (i, reply) in replies.into_iter().enumerate() {
        let mut fx = Fx::new().await;
        let run = fx.lost_stop_after_a_refusal().await;
        fx.restart();
        let held = fx.link.hold("relaunch");
        spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
            .await
            .unwrap();
        fx.calls(4).await;
        let second = fx.launches(run.id).await[1].id.clone();
        // launch 3 is owed no stop, but the host may know it already
        fx.link.answer("stop", refused("stale launch"));
        fx.send_owed().await;
        assert_eq!(fx.owed().await, vec![second.clone()], "reply {i}");
        for _ in 0..2 {
            fx.link.answer("stop", stopped());
        }
        held.send(reply()).ok();
        fx.no_owed().await;
        let asked = fx.link.calls()[5..]
            .iter()
            .filter(|(_, c)| matches!(c, HostCall::Stop { at, .. } if at.launch_id == second))
            .count();
        assert_eq!(asked, 1, "reply {i}");
    }
}

#[tokio::test]
async fn a_close_that_fails_to_close_owes_no_stop() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.store.fail_next_transition();
    let r = ops::close(&fx.ctx, &run_ref(&run), Verdict::Pass, None).await;
    assert!(r.is_err());
    assert!(fx.owed().await.is_empty());
    // the run goes on, and nothing stops its worker later
    reply.send(ok()).ok();
    fx.state(run.id, RunState::Running).await;
    fx.send_owed().await;
    fx.calls(1).await;
}

#[tokio::test]
async fn a_stop_confirmed_after_an_interrupted_close_asks_to_close_again() {
    let mut fx = Fx::new().await;
    let run = fx.unanswered().await;
    // fleetd died after the close recorded the stop and before the run was closed
    let l = fx.launches(run.id).await[0].clone();
    let owed = ops::OwedStop {
        run: run.id,
        host: "vm".into(),
        launch: l.id.clone(),
        n: l.n,
        close: Verdict::Pass,
    };
    fx.store
        .meta_set(
            &format!("stop_owed:{}", l.id),
            &serde_json::to_string(&owed).unwrap(),
        )
        .await
        .unwrap();
    fx.restart();
    fx.link.answer("stop", refused("busy"));
    fx.send_owed().await;
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    fx.link.answer("stop", stopped());
    fx.send_owed().await;
    assert!(fx.owed().await.is_empty());
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(
        told[1].contains("the close was interrupted, close it again"),
        "{told:?}"
    );
    fx.link.answer("stop", stopped());
    fx.close(&run).await;
}

// --- the hub and a real host side ---

/// What the next launch meets on the host.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Opens {
    Yes,
    /// Recorded, then refused: the tab of an older launch stays.
    Never,
    /// Refused once the tab of an older launch is gone.
    NeverAndRetires,
}

/// How its reply reaches the hub.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    Now,
    Lost,
    /// Done by the host, the reply held back.
    HeldAfter,
    /// Not done yet by the host.
    HeldBefore,
    /// Never sent.
    Away,
}

/// xorshift64: the same steps for the same seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

type Gate = tokio::sync::oneshot::Sender<()>;

/// Counts one call as under way while it lives, also when the call panics.
struct Busy<'a>(&'a AtomicUsize);

impl<'a> Busy<'a> {
    fn new(active: &'a AtomicUsize) -> Busy<'a> {
        active.fetch_add(1, Ordering::SeqCst);
        Busy(active)
    }
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Leaves a call out of the count while it waits, and puts it back also when the wait panics or
/// is dropped.
struct Idle<'a>(&'a AtomicUsize);

impl<'a> Idle<'a> {
    fn new(active: &'a AtomicUsize) -> Idle<'a> {
        active.fetch_sub(1, Ordering::SeqCst);
        Idle(active)
    }
}

impl Drop for Idle<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// The hub's link to an [`Executor`] in this process. A stop is lost while `lose_stops` is set,
/// or now and then when `lossy` is.
struct PairLink {
    exec: Executor,
    store: Arc<TursoStore>,
    plan: std::sync::Mutex<(Opens, Answer)>,
    held: std::sync::Mutex<Option<Gate>>,
    /// Calls of a hub that is gone: they are never answered.
    dead: std::sync::Mutex<Vec<Gate>>,
    lose_stops: AtomicBool,
    lossy: std::sync::Mutex<Option<Rng>>,
    /// The host dies after this many steps of the next launch.
    cut: std::sync::Mutex<Option<usize>>,
    /// The host died in a launch.
    died: AtomicBool,
    /// The host's checkout of the project.
    clone: PathBuf,
    stops: AtomicUsize,
    /// Calls on their way, but for the ones held at the gate or never answered.
    active: AtomicUsize,
    /// Restarts of the hub so far: a call of an earlier one is never answered.
    hubs: AtomicUsize,
    /// What calls panicked with: they run in tasks of their own, whose panics fail no test.
    panics: std::sync::Mutex<Vec<String>>,
    /// Launches the host refused: it may refuse the same one when it is sent again.
    refused: std::sync::Mutex<Vec<fleet_orchestrator::store::LaunchId>>,
}

impl PairLink {
    fn no_panics(&self) {
        // not under the lock's guard: that would poison it for the calls still to fail
        let panics = self.panics.lock().unwrap().clone();
        assert!(panics.is_empty(), "a harness call panicked: {panics:?}");
    }

    /// The host does `call` in full, also when the hub that sent it is gone.
    async fn host(&self, host: &str, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        let reply = self.exec.handle(call).await;
        reply.map_err(|e| Error::HostRefused(format!("host {host}: {e}")))
    }

    async fn gate(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.held.lock().unwrap() = Some(tx);
        let _idle = Idle::new(&self.active);
        rx.await.unwrap();
    }

    fn release(&self) {
        if let Some(tx) = self.held.lock().unwrap().take() {
            tx.send(()).unwrap();
        }
    }

    fn holds(&self) -> bool {
        self.held.lock().unwrap().is_some()
    }

    /// A spawn, or a relaunch in the run the host already has.
    async fn launch(&self, host: &str, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        let (mut from, mut spec) = match call {
            HostCall::Relaunch { from, spec } => (Some(from), spec),
            HostCall::Spawn(spec) => (None, spec),
            other => panic!("not a launch: {other:?}"),
        };
        let (opens, answer) =
            std::mem::replace(&mut *self.plan.lock().unwrap(), (Opens::Yes, Answer::Now));
        if answer == Answer::HeldBefore {
            self.gate().await;
        }
        let links = self.store.link_launches().await.unwrap();
        let mine = match links.iter().rev().find(|l| l.hub_run == spec.at.run) {
            Some(l) => Some(self.store.get_run(l.local_run).await.unwrap()),
            None => None,
        };
        let mut blocked = None;
        match (opens, mine.filter(|r| r.state != RunState::Closed)) {
            (Opens::Yes, _) => {}
            (Opens::Never, Some(run)) => {
                // the host records the launch, then cannot write its inbox
                let inbox = Path::new(&run.run_dir).join("inbox.md");
                let _ = fs::remove_file(&inbox);
                fs::create_dir(&inbox).unwrap();
                spec.inbox = "hello".into();
                blocked = Some(inbox);
            }
            _ => {
                // a relaunch takes no new worktree
                from = None;
                spec.worktree = Some(WorktreeReq {
                    branch: format!("never-{}", spec.at.launch_n),
                    base: Some(format!("nope-{}", spec.at.launch_n)),
                });
            }
        }
        let call = match from {
            Some(from) => HostCall::Relaunch { from, spec },
            None => HostCall::Spawn(spec),
        };
        let cut = self.cut.lock().unwrap().take();
        if let Some(steps) = cut {
            self.died.store(true, Ordering::SeqCst);
            let reply = steps_of(steps, self.exec.handle(call)).await;
            return match reply {
                Some(Ok(r)) => Ok(r),
                Some(Err(e)) => Err(Error::HostRefused(format!("host {host}: {e}"))),
                None => Err(Error::HostUnclear("spawn: the link closed".into())),
            };
        }
        let (n, id) = match &call {
            HostCall::Relaunch { spec, .. } | HostCall::Spawn(spec) => {
                (spec.at.launch_n, spec.at.launch_id.clone())
            }
            _ => unreachable!(),
        };
        let reply = self.host(host, call).await;
        if opens == Opens::NeverAndRetires {
            // the next launch finds the base
            git(&self.clone, &["branch", &format!("nope-{n}")]);
        }
        if let Some(inbox) = blocked {
            fs::remove_dir(&inbox).unwrap();
        }
        // the host started a newer one by itself
        let stale = matches!(&reply, Err(e) if e.to_string().ends_with("stale launch"));
        // a resend does not ask for what `opens` says: the host has the launch as it first came
        let missing = format!("base branch nope-{n} not found");
        let again = self.refused.lock().unwrap().contains(&id)
            && matches!(&reply, Err(e) if e.to_string().contains(&missing));
        if reply.is_err() {
            self.refused.lock().unwrap().push(id);
        }
        // a host that died in a launch may refuse the same one later
        if !stale && !again && !self.died.load(Ordering::SeqCst) {
            assert_eq!(reply.is_ok(), opens == Opens::Yes, "{opens:?}: {reply:?}");
        }
        match answer {
            Answer::HeldAfter => self.gate().await,
            Answer::Lost => return Err(Error::HostUnclear("spawn: timed out".into())),
            _ => {}
        }
        reply
    }
}

#[async_trait::async_trait]
impl HostLink for PairLink {
    async fn call(&self, host: &str, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        let hub = self.hubs.load(Ordering::SeqCst);
        let busy = Busy::new(&self.active);
        let answer = std::panic::AssertUnwindSafe(self.answer(host, call));
        let reply = answer.catch_unwind().await.unwrap_or_else(|panic| {
            let text = panic.downcast_ref::<String>().cloned();
            let text = text.or_else(|| panic.downcast_ref::<&str>().map(|t| t.to_string()));
            self.panics.lock().unwrap().push(text.unwrap_or_default());
            std::panic::resume_unwind(panic)
        });
        drop(busy);
        if hub != self.hubs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        reply
    }

    async fn ready(&self, _host: &str) -> fleet_orchestrator::Result<()> {
        Ok(())
    }

    fn hosts(&self) -> Vec<WorkerHost> {
        vec![worker("vm")]
    }
}

impl PairLink {
    async fn answer(&self, host: &str, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        let unclear = || Err(Error::HostUnclear("stop: timed out".into()));
        match call {
            HostCall::Relaunch { .. } | HostCall::Spawn(_) => {
                if self.plan.lock().unwrap().1 == Answer::Away {
                    *self.plan.lock().unwrap() = (Opens::Yes, Answer::Now);
                    return Err(Error::HostAway("host vm down".into()));
                }
                self.launch(host, call).await
            }
            call => {
                self.stops.fetch_add(1, Ordering::SeqCst);
                if self.lose_stops.load(Ordering::SeqCst) {
                    return unclear();
                }
                let luck = self.lossy.lock().unwrap().as_mut().map(|r| r.below(4));
                match luck {
                    Some(0) => unclear(),
                    Some(1) => {
                        let _ = self.host(host, call).await;
                        unclear()
                    }
                    _ => self.host(host, call).await,
                }
            }
        }
    }
}

/// A call that panics after the last wait fails the test too.
impl Drop for Pair {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.link.no_panics();
        }
    }
}

/// A hub and a host side with a store and a Rex each.
struct Pair {
    fx: Fx,
    link: Arc<PairLink>,
    host: Fx,
    run: RunRow,
}

impl Pair {
    async fn new() -> Pair {
        Pair::numbered(1).await
    }

    /// The run's id is `id`. The locks of a host go by it and are one set per process: pairs
    /// that run at the same time wait for each other when their ids are the same.
    async fn numbered(id: i64) -> Pair {
        let fx = Fx::unlinked().await;
        let host = Fx::unlinked().await;
        for n in 1..id {
            let other = NewRun {
                project: fx.project.name.clone(),
                ticket: format!("OLD-{n}"),
                kind: RunKind::Work,
                parent_run: None,
                exec: fleet_orchestrator::config::ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: "/nonexistent".into(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
                requires: vec![],
            };
            let other = fx.store.insert_run(other).await.unwrap();
            fx.store
                .transition(other.id, RunState::Closed, Cause::Cancel, None)
                .await
                .unwrap();
        }
        let top = host.dir.path().canonicalize().unwrap();
        let bare = top.join("remotes/example/side-app.git");
        fs::create_dir_all(&bare).unwrap();
        git(
            &fx.project.root,
            &["clone", "-q", "--bare", ".", bare.to_str().unwrap()],
        );
        let hub = HubCfg {
            accept: vec!["*".into()],
            root: Some(top.join("work").display().to_string()),
            ..Default::default()
        };
        let gh = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/gh");
        let link = Arc::new(PairLink {
            exec: Executor::new(host.ctx.clone(), hub).with_gh(gh),
            store: host.store.clone(),
            plan: std::sync::Mutex::new((Opens::Yes, Answer::Now)),
            held: Default::default(),
            dead: Default::default(),
            lose_stops: AtomicBool::new(false),
            lossy: Default::default(),
            cut: Default::default(),
            died: AtomicBool::new(false),
            clone: top.join("work/side-app"),
            stops: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            hubs: AtomicUsize::new(0),
            panics: Default::default(),
            refused: Default::default(),
        });
        assert!(fx.ctx.link.set(link.clone() as Arc<dyn HostLink>).is_ok());
        let run = fx.placed("SIDE-1").await;
        assert_eq!(run.id, id);
        Pair {
            fx,
            link,
            host,
            run,
        }
    }

    /// The tabs alive on the host.
    fn tabs(&self) -> Vec<String> {
        let Ok(dir) = fs::read_dir(self.host.dir.path().join("rex/alive")) else {
            return Vec::new();
        };
        let mut tabs: Vec<_> = dir
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        tabs.sort();
        tabs
    }

    /// Launch the run as its state asks for. False when it takes no launch now.
    async fn launch(&self, opens: Opens, answer: Answer) -> bool {
        let cause = match self.fx.run(self.run.id).await.state {
            RunState::Queued => None,
            RunState::Running => Some(Cause::RelaunchReplace),
            RunState::Failed => Some(Cause::Relaunch),
            _ => return false,
        };
        *self.link.plan.lock().unwrap() = (opens, answer);
        match cause {
            None => spawn::start(&self.fx.ctx, self.run.id).await.map(drop),
            Some(c) => spawn::launch(&self.fx.ctx, self.run.id, c).await.map(drop),
        }
        .unwrap();
        self.quiet().await;
        true
    }

    /// Wait until the host has nothing to do and the hub took its replies.
    async fn quiet(&self) {
        let busy = || self.link.active.load(Ordering::SeqCst) != 0;
        let mut calm = 0;
        while calm < 5 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            // the hub applies a reply under the run's lock, which it asks for as the call ends
            if !busy() {
                drop(self.fx.ctx.run_locks.lock_for(self.run.id).lock().await);
            }
            calm = if busy() { 0 } else { calm + 1 };
        }
        self.link.no_panics();
    }

    /// What each side has written down.
    async fn both(&self) -> String {
        let mut all = Vec::new();
        for l in self.fx.launches(self.run.id).await {
            all.push(format!(
                "hub {} {} {:?} ended {:?}",
                l.n, l.id, l.block_id, l.ended_at
            ));
        }
        for l in self.host.store.link_launches().await.unwrap() {
            all.push(format!("host {l:?}"));
        }
        for r in self.host.store.list_runs(Default::default()).await.unwrap() {
            let (state, why) = (r.state, r.waiting_reason);
            all.push(format!("host run {} {state:?} {why:?}", r.id));
        }
        all.push(format!("owed {:?}", self.fx.owed().await));
        all.push(format!("told {:?}", self.fx.needs_owner().await));
        all.join("\n")
    }

    /// A running run has its tab, or stops running: the reply of a launch may be on its way, and
    /// takes its time on a busy machine.
    async fn settles(&self) -> bool {
        for _ in 0..support::polls(100) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            // a relaunch that a late stop got in the way of is the next pass's work, and one
            // that waits for its backoff needs the time to pass
            self.host.clock.advance(Duration::from_secs(60));
            supervise(&self.host.ctx, self.host.dir.path()).await;
            self.signals().await;
            let state = self.fx.run(self.run.id).await.state;
            if state != RunState::Running || !self.tabs().is_empty() {
                return true;
            }
        }
        false
    }

    /// fleetd restarted: nobody waits for the held reply any more.
    async fn restart(&mut self) {
        if let Some(tx) = self.link.held.lock().unwrap().take() {
            self.link.dead.lock().unwrap().push(tx);
        }
        self.link.hubs.fetch_add(1, Ordering::SeqCst);
        self.fx.restart();
    }

    /// The owner knows of the launch whose tab is left: notices of older ones do not count. A
    /// tab the host opened by itself, which the hub has not heard of, goes by the launch it
    /// replaced: the stop of that one is the one still owed.
    async fn told(&self) -> bool {
        let alive = self.tabs();
        let known = self.fx.launches(self.run.id).await;
        let links = self.host.store.link_launches().await.unwrap();
        let left: Vec<u32> = links
            .iter()
            .filter(|l| {
                let tab = l.spawned.as_deref().map(serde_json::from_str::<Spawned>);
                tab.and_then(|t| t.unwrap().block_id)
                    .is_some_and(|b| alive.contains(&b))
            })
            .map(|l| match known.iter().find(|k| k.id == l.launch_id) {
                Some(k) => k.n,
                None => l.hub_n - 1,
            })
            .collect();
        let told = self.fx.needs_owner().await;
        !left.is_empty()
            && left.iter().all(|n| {
                let what = format!("launch {n} not confirmed stopped");
                told.iter().any(|t| t.contains(&what))
            })
    }
}

#[tokio::test]
async fn a_resent_stop_of_a_refused_relaunch_keeps_the_live_worker() {
    let mut p = Pair::new().await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    assert!(p.launch(Opens::Yes, Answer::Now).await);
    p.fx.state(p.run.id, RunState::Running).await;
    assert_eq!(p.tabs(), ["b1"]);
    p.launch(Opens::Never, Answer::Now).await;
    for _ in 0..support::polls(10) {
        if p.link.stops.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    p.fx.state(p.run.id, RunState::Running).await;
    let l = p.fx.launches(p.run.id).await;
    assert_eq!(l.len(), 2);
    assert_eq!(p.fx.owed().await, vec![l[1].id.clone()]);

    p.restart().await;
    p.link.lose_stops.store(false, Ordering::SeqCst);
    p.fx.send_owed().await;
    assert_eq!(p.tabs(), ["b1"], "the live worker was stopped");
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    assert_eq!(p.fx.launches(p.run.id).await[0].ended_at, None);
    assert!(p.fx.owed().await.is_empty());

    p.fx.close(&p.run).await;
    assert!(p.tabs().is_empty());
    let local = p.host.store.list_runs(Default::default()).await.unwrap();
    assert!(local.iter().all(|r| r.state == RunState::Closed));
    assert!(p.fx.owed().await.is_empty());
    for o in p.fx.store.list_outcomes(p.run.id).await.unwrap() {
        assert_eq!(o.note, None, "launch {}", o.launches);
    }
}

#[tokio::test]
async fn a_close_after_two_refused_relaunches_stops_the_first_worker() {
    let mut p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    assert_eq!(p.fx.owed().await.len(), 1);

    p.restart().await;
    p.link.lose_stops.store(false, Ordering::SeqCst);
    // the host knows launch 3 when the stop of launch 2 comes
    p.launch(Opens::Never, Answer::HeldAfter).await;
    assert!(p.link.holds());
    p.fx.send_owed().await;
    p.link.release();
    p.fx.state(p.run.id, RunState::Running).await;
    p.fx.no_owed().await;
    assert_eq!(p.tabs(), ["b1"]);

    p.fx.close(&p.run).await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
    assert!(p.fx.owed().await.is_empty());
}

/// Launch 2 is refused by the host, its stop is lost, then worker 1 dies there.
#[tokio::test]
async fn own_relaunch_after_a_refused_launch_is_known_to_the_hub() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let refused = p.fx.launches(p.run.id).await[1].id.clone();
    assert_eq!(p.fx.owed().await, vec![refused.clone()]);

    let local = p.host.store.list_runs(Default::default()).await.unwrap()[0].id;
    fs::remove_file(p.host.dir.path().join("rex/alive/b1")).unwrap();
    p.host
        .store
        .transition(local, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    p.host
        .store
        .set_fail_kind(local, Some("process_exited"))
        .await
        .unwrap();
    for _ in 0..2 {
        Liveness::new()
            .pass(&p.host.ctx, &Default::default())
            .await
            .unwrap();
    }
    assert_eq!(p.tabs(), ["b2"]);

    // what the host says reaches the hub, and the host does what the hub answers
    let out = p.host.store.link_outbox_head(100, usize::MAX).await;
    let signals = out.unwrap().into_iter().map(|e| e.body);
    let signals = signals.map(|b| serde_json::from_str(&b).unwrap()).collect();
    let hub = &p.fx.ctx;
    let reply = apply_batch(hub, None, Some(&**hub), "vm", signals)
        .await
        .unwrap();
    for l in p.host.store.link_launches().await.unwrap() {
        if reply.stop.contains(&l.launch_id) {
            let at = LaunchRef {
                run: l.hub_run,
                launch_id: l.launch_id,
                launch_n: l.hub_n,
            };
            let (close, note) = (None, None);
            let stop = HostCall::Stop { at, close, note };
            p.link.exec.handle(stop).await.unwrap();
        }
    }
    p.link.lose_stops.store(false, Ordering::SeqCst);
    p.fx.send_owed().await;

    assert_eq!(p.tabs(), ["b2"], "the new worker was stopped");
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    assert!(p.fx.owed().await.is_empty());
    let open: Vec<_> = p.fx.launches(p.run.id).await;
    let open: Vec<_> = open.iter().filter(|l| l.ended_at.is_none()).collect();
    let there = p.host.launches(local).await.pop().unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    assert_eq!((&open[0].id, open[0].n), (&there.id, 2));
    assert_ne!(open[0].id, refused);

    p.fx.close(&p.run).await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
}

impl Pair {
    /// The worker dies and its host starts another one by itself. False when there is none.
    async fn host_relaunches(&self) -> bool {
        let tabs = self.tabs();
        let [tab] = &tabs[..] else {
            return false;
        };
        let store = &self.host.store;
        let mut local = None;
        for run in store.list_runs(Default::default()).await.unwrap() {
            let l = store.latest_launch(run.id).await.unwrap();
            let here = l.is_some_and(|l| l.block_id.as_deref() == Some(tab));
            if here && run.state == RunState::Running {
                local = Some(run.id);
            }
        }
        let Some(local) = local else {
            return false;
        };
        fs::remove_file(self.host.dir.path().join("rex/alive").join(tab)).unwrap();
        let died = Some("died".into());
        store
            .transition(local, RunState::Failed, Cause::Daemon, died)
            .await
            .unwrap();
        store
            .set_fail_kind(local, Some("process_exited"))
            .await
            .unwrap();
        for _ in 0..2 {
            supervise(&self.host.ctx, self.host.dir.path()).await;
        }
        true
    }

    /// The host holds a launch of its own, not announced, and the hub has a newer one that never
    /// opened.
    async fn below_a_refused_one(&self) -> bool {
        let hub = self.fx.launches(self.run.id).await;
        let held = self.link.exec.held().await.unwrap();
        let below = |n| hub.iter().any(|l| l.n > n);
        held.iter()
            .any(|h| hub.iter().all(|l| l.id != h.at.launch_id) && below(h.at.launch_n))
    }

    async fn called_lost(&self) -> bool {
        let told = self.fx.needs_owner().await;
        told.iter().any(|t| t.contains("no longer knows"))
    }
}

/// The host replaced its dead worker, and says hello before the hub has the news.
#[tokio::test]
async fn hello_before_the_news_of_a_relaunch_below_two_refused_ones() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        p.launch(Opens::Never, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
    }
    assert!(p.host_relaunches().await);
    assert_eq!(p.tabs(), ["b2"]);
    assert!(p.below_a_refused_one().await);
    p.hello().await;
    assert!(!p.called_lost().await);
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    assert_eq!(p.tabs(), ["b2"]);
    p.link.lose_stops.store(false, Ordering::SeqCst);
    p.fx.close(&p.run).await;
    p.fx.send_owed().await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
}

/// The worker died and waits for its host to start it again when the stop of a refused launch
/// arrives. Found by `no_worker_outlives_its_run_unnoticed`.
#[tokio::test]
async fn a_stop_of_a_refused_launch_never_strands_a_dead_worker() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let links = p.host.store.link_launches().await.unwrap();
    let local = links[0].local_run;
    let [tab] = &p.tabs()[..] else {
        panic!("one worker");
    };
    fs::remove_file(p.host.dir.path().join("rex/alive").join(tab)).unwrap();
    let store = &p.host.store;
    store
        .transition(local, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    // what a supervision pass does before it starts the worker
    assert!(store.requeue_with_params(local, "{}", 1).await.unwrap());
    p.link.lose_stops.store(false, Ordering::SeqCst);
    p.fx.send_owed().await;
    p.quiet().await;
    let settled = p.settles().await;
    assert!(settled, "running without a worker\n{}", p.both().await);
}

/// Launch 2 was refused and stopped, and worker 1 lived on: its host still starts it again.
/// `ModelHost` in `link_failure` once did not.
#[tokio::test]
async fn a_worker_kept_after_a_refused_launch_is_started_again() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.fx.send_owed().await;
    let links = p.host.store.link_launches().await.unwrap();
    assert_eq!(links.len(), 2, "{links:?}");
    assert!(links[1].stopped_at.is_some(), "{links:?}");
    let old = p.tabs();
    assert_eq!(old.len(), 1);
    assert!(p.host_relaunches().await);
    let settled = p.settles().await;
    assert!(settled, "running without a worker\n{}", p.both().await);
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    assert_eq!(p.tabs().len(), 1, "{}", p.both().await);
    assert_ne!(p.tabs(), old, "{}", p.both().await);
}

/// The host took the hub's relaunch but did not open it, the hub had no answer, and then the
/// host replaced its dead worker under the same number.
#[tokio::test]
async fn hello_after_a_host_relaunch_next_to_an_unopened_one() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.launch(Opens::Never, Answer::Lost).await;
    assert!(p.host_relaunches().await);
    p.hello().await;
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    let held = p.link.exec.held().await.unwrap();
    let hub = p.fx.launches(p.run.id).await;
    let live = hub.iter().find(|l| l.ended_at.is_none()).unwrap();
    assert!(
        held.iter().any(|h| h.alive && h.at.launch_id == live.id),
        "the host stopped its live worker: {held:?}"
    );
    p.fx.close(&p.run).await;
    p.fx.send_owed().await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
}

impl Pair {
    /// Launch 1 runs, 2 was refused, 3 is on its way with a message when the host replaces its
    /// dead worker by itself.
    async fn own_relaunch_below_an_unanswered_one() -> Pair {
        let p = Pair::new().await;
        p.launch(Opens::Yes, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
        p.launch(Opens::Never, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
        fs::write(Path::new(&p.run.run_dir).join("inbox.md"), "one more\n").unwrap();
        p.launch(Opens::Yes, Answer::HeldBefore).await;
        assert!(p.host_relaunches().await);
        assert_eq!(p.tabs(), ["b2"]);
        p
    }

    /// The host's own worker is the run's, no stop is owed or told, and the message is there once.
    async fn keeps_its_worker(&self) {
        self.fx.state(self.run.id, RunState::Running).await;
        self.fx.no_owed().await;
        let state = self.both().await;
        assert!(self.has_worker().await, "no live worker\n{state}");
        assert_eq!(self.tabs(), ["b2"], "{state}");
        let hub = self.fx.launches(self.run.id).await;
        let open: Vec<_> = hub.iter().filter(|l| l.ended_at.is_none()).collect();
        assert_eq!(open.len(), 1, "{state}");
        let told = self.fx.needs_owner().await;
        let of = |what: &str| told.iter().any(|t| t.contains(what));
        assert!(!of("not confirmed") && !of("no longer knows"), "{told:?}");
        let text = ["", "now.", "carried."].map(|name| {
            let file = Path::new(&self.run.run_dir).join(format!("inbox.{name}md"));
            fs::read_to_string(file).unwrap_or_default()
        });
        assert_eq!(text.concat().matches("one more").count(), 1, "{text:?}");
        self.fx.close(&self.run).await;
        self.fx.send_owed().await;
        assert!(self.tabs().is_empty(), "the worker outlived its run");
    }

    /// The host's passes bring a running run its live worker, if it lacks one.
    async fn comes_to_work(&self) -> bool {
        for _ in 0..50 {
            self.quiet().await;
            self.host.clock.advance(Duration::from_secs(60));
            supervise(&self.host.ctx, self.host.dir.path()).await;
            self.signals().await;
            if self.has_worker().await {
                return true;
            }
        }
        false
    }

    /// The hub hears what became of the launch it is spawning.
    async fn leaves_spawning(&self) -> bool {
        for _ in 0..50 {
            self.quiet().await;
            if self.fx.run(self.run.id).await.state != RunState::Spawning {
                return true;
            }
            self.host.clock.advance(Duration::from_secs(60));
            supervise(&self.host.ctx, self.host.dir.path()).await;
            self.signals().await;
        }
        false
    }

    /// A running run has a live worker on the host, under a launch that is open on the hub.
    async fn has_worker(&self) -> bool {
        if self.fx.run(self.run.id).await.state != RunState::Running {
            return true;
        }
        let hub = self.fx.launches(self.run.id).await;
        let held = self.link.exec.held().await.unwrap();
        held.iter().any(|h| {
            let mine = |l: &&LaunchRow| l.id == h.at.launch_id && l.ended_at.is_none();
            h.alive && hub.iter().find(mine).is_some()
        })
    }
}

/// Found by `no_worker_outlives_its_run_unnoticed`, seed 1.
#[tokio::test]
async fn news_of_a_host_relaunch_before_the_answer_of_a_newer_one_keeps_the_worker() {
    let p = Pair::own_relaunch_below_an_unanswered_one().await;
    p.signals().await;
    p.link.release();
    p.quiet().await;
    p.signals().await;
    p.keeps_its_worker().await;
}

#[tokio::test]
async fn news_of_a_host_relaunch_after_the_answer_of_a_newer_one_keeps_the_worker() {
    let p = Pair::own_relaunch_below_an_unanswered_one().await;
    p.link.release();
    p.fx.state(p.run.id, RunState::Running).await;
    p.quiet().await;
    p.signals().await;
    p.keeps_its_worker().await;
}

/// The host has the hub's launch 3 but did not open it. Its own relaunch is the run's by now when
/// a resend of 3 arrives.
#[tokio::test]
async fn a_late_resend_never_replaces_the_hosts_own_relaunch() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.launch(Opens::Never, Answer::Lost).await;
    assert!(p.host_relaunches().await);
    *p.link.plan.lock().unwrap() = (Opens::Yes, Answer::HeldBefore);
    p.hello().await;
    assert!(p.link.holds(), "nothing was sent again");
    assert!(p.has_worker().await, "{}", p.both().await);
    p.link.release();
    p.quiet().await;
    p.signals().await;
    p.fx.state(p.run.id, RunState::Running).await;
    assert_eq!(p.tabs(), ["b2"]);
    assert!(p.has_worker().await, "{}", p.both().await);
}

impl Pair {
    /// A relaunch typed on the host and then `hub`, a launch from the hub, both wait for the lock
    /// of the host's run `local`, in this order, and get it.
    async fn local_relaunch_then(&self, local: RunId, cause: Cause, hub: impl Future<Output = ()>) {
        let lock = self.host.ctx.run_locks.lock_for(local);
        let guard = lock.lock().await;
        let free = Arc::strong_count(&lock);
        let waiting = async |n: usize| {
            for _ in 0..support::polls(10) {
                if Arc::strong_count(&lock) == free + n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{n} launches never waited for the run's lock");
        };
        let ctx = self.host.ctx.clone();
        let own = tokio::spawn(async move { spawn::launch(&ctx, local, cause).await.map(drop) });
        waiting(1).await;
        // together: a hello ends only once the host has done its launch
        let release = async {
            waiting(2).await;
            drop(guard);
            own.await.unwrap().unwrap();
        };
        tokio::join!(hub, release);
    }

    /// Launch 1 runs, 2 was refused, and 3, with a message, was past the host's stale checks when
    /// the host's own relaunch opened. The answer to 3 is held back.
    async fn own_relaunch_ahead_of_a_waiting_one() -> Pair {
        let p = Pair::new().await;
        p.launch(Opens::Yes, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
        p.launch(Opens::Never, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
        p.fx.no_owed().await;
        fs::write(Path::new(&p.run.run_dir).join("inbox.md"), "one more\n").unwrap();
        let links = p.host.store.link_launches().await.unwrap();
        *p.link.plan.lock().unwrap() = (Opens::Yes, Answer::HeldAfter);
        p.local_relaunch_then(links[0].local_run, Cause::RelaunchReplace, async {
            spawn::launch(&p.fx.ctx, p.run.id, Cause::RelaunchReplace)
                .await
                .map(drop)
                .unwrap();
        })
        .await;
        for _ in 0..support::polls(10) {
            if p.link.holds() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(p.link.holds(), "launch 3 has no answer");
        p
    }

    /// The host kept nothing of the hub's launch 3.
    async fn left_nothing_of_3(&self) {
        let links = self.host.store.link_launches().await.unwrap();
        assert!(links.iter().all(|l| l.hub_n != 3), "{links:?}");
        let local = links[0].local_run;
        assert_eq!(self.host.launches(local).await.len(), 2);
        let inbox = self.host.inbox(&self.host.run(local).await);
        assert!(!inbox.contains("one more"), "{inbox}");
    }
}

/// The hub hears of the host's own worker before the answer to its launch.
#[tokio::test]
async fn a_relaunch_that_waited_for_the_hosts_own_never_replaces_it() {
    let p = Pair::own_relaunch_ahead_of_a_waiting_one().await;
    p.signals().await;
    p.link.release();
    p.quiet().await;
    p.signals().await;
    p.keeps_its_worker().await;
    p.left_nothing_of_3().await;
}

/// As above, with the answer first.
#[tokio::test]
async fn a_relaunch_refused_behind_the_hosts_own_ends_with_that_worker() {
    let p = Pair::own_relaunch_ahead_of_a_waiting_one().await;
    p.link.release();
    p.fx.state(p.run.id, RunState::Running).await;
    p.quiet().await;
    p.signals().await;
    p.keeps_its_worker().await;
    p.left_nothing_of_3().await;
}

/// A relaunch typed on the host opens the hub's own launch 2, which had failed there in a new run
/// of the host, while a resend of 2 waits: the resend is answered with that worker.
#[tokio::test]
async fn a_resend_that_waited_while_its_launch_opened_gets_that_worker() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let first = p.fx.launches(p.run.id).await[0].clone();
    p.launch(Opens::NeverAndRetires, Answer::Lost).await;
    let at = LaunchRef {
        run: p.run.id,
        launch_id: first.id,
        launch_n: first.n,
    };
    let (close, note) = (Some(Verdict::Stopped), None);
    let stop = HostCall::Stop { at, close, note };
    p.link.exec.handle(stop).await.unwrap();
    git(&p.link.clone, &["branch", "-D", "nope-2"]);
    *p.link.plan.lock().unwrap() = (Opens::NeverAndRetires, Answer::Lost);
    p.hello().await;
    p.quiet().await;
    assert!(p.tabs().is_empty());
    let second = p.fx.launches(p.run.id).await[1].id.clone();
    let link = p.host.store.link_launch(&second).await.unwrap().unwrap();
    let there = p.host.run(link.local_run).await.state;
    assert_eq!(there, RunState::Failed, "{}", p.both().await);
    p.local_relaunch_then(link.local_run, Cause::Relaunch, async {
        p.hello().await;
    })
    .await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.quiet().await;
    p.signals().await;
    assert_eq!(p.tabs().len(), 1, "{}", p.both().await);
    assert!(p.has_worker().await, "{}", p.both().await);
    p.fx.no_owed().await;
    p.fx.close(&p.run).await;
    p.fx.send_owed().await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
}

/// The host closed its run after launch 2 closed the worker and failed there. The resend of 2
/// opens in a new run of the host, and the hub still reaches it. Found by
/// `no_worker_outlives_its_run_unnoticed`, seeds 7, 24 and 26.
#[tokio::test]
async fn a_launch_sent_again_after_its_host_run_closed_can_be_stopped() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let first = p.fx.launches(p.run.id).await[0].clone();
    p.launch(Opens::NeverAndRetires, Answer::Lost).await;
    assert!(p.tabs().is_empty());
    let at = LaunchRef {
        run: p.run.id,
        launch_id: first.id,
        launch_n: first.n,
    };
    let (close, note) = (Some(Verdict::Stopped), None);
    let stop = HostCall::Stop { at, close, note };
    p.link.exec.handle(stop).await.unwrap();
    p.hello().await;
    p.fx.state(p.run.id, RunState::Running).await;
    assert_eq!(p.tabs().len(), 1);
    assert!(p.has_worker().await, "{}", p.both().await);
    p.fx.close(&p.run).await;
    p.fx.send_owed().await;
    assert!(p.tabs().is_empty(), "the worker outlived its run");
}

/// The host's worker died, its own relaunch waits for a passing error, and the answer to the
/// hub's relaunch is lost. The hello stops the host's own one, which closes the host run, and the
/// resend is refused: the hub must not go on with the dead worker.
#[tokio::test]
async fn a_hello_that_stops_a_waiting_host_relaunch_leaves_no_silent_run() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let host_run = p.host.store.list_runs(Default::default()).await.unwrap()[0].clone();
    let inbox = Path::new(&host_run.run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fs::create_dir(&inbox).unwrap();
    assert!(p.host_relaunches().await);
    fs::remove_dir(&inbox).unwrap();
    let there = p.host.run(host_run.id).await.state;
    assert_eq!(there, RunState::Queued, "{}", p.both().await);
    assert!(p.tabs().is_empty());
    p.launch(Opens::Never, Answer::Lost).await;
    // the resend reaches the host after the stop, whatever the machine does
    *p.link.plan.lock().unwrap() = (Opens::Never, Answer::HeldBefore);
    p.hello().await;
    assert!(p.link.holds());
    p.link.release();
    p.quiet().await;
    p.signals().await;
    // past every backoff of the host's own relaunch
    for _ in 0..5 {
        p.host.clock.advance(Duration::from_secs(3600));
        supervise(&p.host.ctx, p.host.dir.path()).await;
        p.quiet().await;
        p.signals().await;
    }
    assert!(p.has_worker().await, "no live worker\n{}", p.both().await);
    // the hub asks again for the stops: nothing more is said
    let told = p.fx.needs_owner().await;
    for l in p.host.store.link_launches().await.unwrap() {
        if l.stopped_at.is_some() {
            let at = LaunchRef {
                run: l.hub_run,
                launch_id: l.launch_id,
                launch_n: l.hub_n,
            };
            let (close, note) = (None, None);
            let _ = p.link.exec.handle(HostCall::Stop { at, close, note }).await;
        }
    }
    p.signals().await;
    assert_eq!(p.fx.needs_owner().await, told);
}

/// The same waiting relaunch, stopped as a launch the hub saw refused: the run it closes on the
/// host had a dead worker, which the hub must hear of.
#[tokio::test]
async fn an_abandoned_stop_of_a_waiting_host_relaunch_leaves_no_silent_run() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let host_run = p.host.store.list_runs(Default::default()).await.unwrap()[0].clone();
    let inbox = Path::new(&host_run.run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fs::create_dir(&inbox).unwrap();
    assert!(p.host_relaunches().await);
    fs::remove_dir(&inbox).unwrap();
    let there = p.host.run(host_run.id).await.state;
    assert_eq!(there, RunState::Queued, "{}", p.both().await);
    let links = p.host.store.link_launches().await.unwrap();
    let own = links.into_iter().find(|l| l.hub_n == 2).unwrap();
    let at = LaunchRef {
        run: own.hub_run,
        launch_id: own.launch_id,
        launch_n: own.hub_n,
    };
    let (close, note) = (Some(Verdict::Abandoned), None);
    let stop = HostCall::Stop { at, close, note };
    p.link.exec.handle(stop).await.unwrap();
    p.signals().await;
    assert!(p.has_worker().await, "no live worker\n{}", p.both().await);
}

/// Random launches, host relaunches, hellos, lost replies, lost stops, resends and restarts of one run on one host, then
/// a close. A tab that outlives the close is told to the owner, and once the owed stops get
/// through no tab is left.
/// `Ok((below, held))`: a hello named a host relaunch the hub had not heard of, below a refused
/// launch; the run was closed with a reply held at the gate.
async fn random_run(seed: u64) -> Result<(bool, bool), String> {
    let mut below = false;
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut p = Pair::numbered(seed as i64).await;
    *p.link.lossy.lock().unwrap() = Some(Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1));
    let mut steps = Vec::new();
    p.launch(Opens::Yes, Answer::Now).await;
    for _ in 0..8 {
        match rng.below(9) {
            0..=3 => {
                let opens = [
                    Opens::Yes,
                    Opens::Never,
                    Opens::Never,
                    Opens::NeverAndRetires,
                ][rng.below(4) as usize];
                let answer = [
                    Answer::Now,
                    Answer::Now,
                    Answer::HeldAfter,
                    Answer::HeldAfter,
                    Answer::HeldBefore,
                    Answer::Lost,
                    Answer::Away,
                ][rng.below(7) as usize];
                if p.launch(opens, answer).await {
                    steps.push(format!("launch {opens:?} {answer:?}"));
                }
            }
            4 => {
                p.link.release();
                steps.push("release".into());
            }
            5 => {
                p.fx.send_owed().await;
                steps.push("resend".into());
            }
            6 | 7 if !p.link.holds() => {
                if rng.below(2) == 0 {
                    for _ in 0..2 {
                        if p.launch(Opens::Never, Answer::Now).await {
                            steps.push("launch Never Now".into());
                        }
                    }
                }
                let again = p.host_relaunches().await;
                let (there, lost) = (!p.tabs().is_empty(), p.called_lost().await);
                below |= again && p.below_a_refused_one().await;
                steps.push(format!("host relaunch {again}, hello"));
                p.hello().await;
                if there && !lost && p.called_lost().await {
                    return Err(format!("seed {seed}: a live launch called lost: {steps:?}"));
                }
            }
            _ => {
                p.restart().await;
                p.fx.send_owed().await;
                steps.push("restart".into());
            }
        }
        p.quiet().await;
        p.signals().await;
        let tabs = p.tabs();
        if tabs.len() > 1 {
            return Err(format!("seed {seed}: two workers {tabs:?}: {steps:?}"));
        }
        let state = p.fx.run(p.run.id).await.state;
        if state == RunState::Running && tabs.is_empty() && !p.settles().await {
            let state = p.both().await;
            return Err(format!(
                "seed {seed}: running without a tab: {steps:?}\n{state}"
            ));
        }
    }
    // without a hello, which would find out
    let mut works = p.comes_to_work().await;
    // a run still spawning says nothing yet: for some seeds a hello decides it, and then it has to
    // hold as above; the others close with the launch unanswered
    if works && p.fx.run(p.run.id).await.state == RunState::Spawning && rng.below(2) == 0 {
        p.link.release();
        p.quiet().await;
        p.hello().await;
        steps.push("hello".into());
        if !p.leaves_spawning().await {
            let state = p.both().await;
            return Err(format!("seed {seed}: still spawning: {steps:?}\n{state}"));
        }
        works = p.comes_to_work().await;
    }
    if !works {
        let state = p.both().await;
        return Err(format!(
            "seed {seed}: running without a live worker: {steps:?}\n{state}"
        ));
    }
    let state = p.fx.run(p.run.id).await.state;
    steps.push(format!("close {state:?}"));
    ops::close(&p.fx.ctx, &run_ref(&p.run), Verdict::Pass, None)
        .await
        .map_err(|e| format!("seed {seed}: close: {e}: {steps:?}"))?;
    let held = p.link.holds();
    if held {
        if rng.below(2) == 0 {
            p.link.release();
            steps.push("release".into());
        } else {
            p.restart().await;
            p.fx.send_owed().await;
            steps.push("restart".into());
        }
    }
    let mut known = false;
    for _ in 0..300 {
        p.quiet().await;
        known = p.tabs().is_empty() || p.told().await;
        if known {
            break;
        }
    }
    if !known {
        let state = p.both().await;
        return Err(format!(
            "seed {seed}: a worker nobody knows of: {steps:?}\n{state}"
        ));
    }
    *p.link.lossy.lock().unwrap() = None;
    p.restart().await;
    for _ in 0..3 {
        p.fx.send_owed().await;
        p.quiet().await;
    }
    let (tabs, owed) = (p.tabs(), p.fx.owed().await);
    if !tabs.is_empty() || !owed.is_empty() {
        return Err(format!(
            "seed {seed}: left {tabs:?}, owed {owed:?}: {steps:?}"
        ));
    }
    Ok((below, held))
}

#[tokio::test(flavor = "multi_thread")]
async fn no_worker_outlives_its_run_unnoticed() {
    let mut runs = tokio::task::JoinSet::new();
    // 38, 62 and 64 close with a reply held, as only 25 does below them
    for seed in (1..=32).chain([38, 62, 64]) {
        runs.spawn(random_run(seed));
    }
    let mut bad = Vec::new();
    let (mut below, mut held) = (0, 0);
    while let Some(r) = runs.join_next().await {
        match r.unwrap() {
            Ok((b, h)) => {
                below += usize::from(b);
                held += usize::from(h);
            }
            Err(e) => bad.push(e),
        }
    }
    bad.sort();
    assert!(bad.is_empty(), "{} runs:\n{}", bad.len(), bad.join("\n"));
    assert!(below > 0, "no run had a relaunch below a refused launch");
    assert!(held > 0, "no run was closed with a reply held");
}

// --- a crash of either side, then a hello ---

#[tokio::test]
#[should_panic(expected = "a harness call panicked")]
async fn a_panic_in_a_link_call_fails_the_test() {
    let p = Pair::new().await;
    // the host cannot clone, so it refuses a launch the harness expects to open
    let bare = p.host.dir.path().join("remotes/example/side-app.git");
    fs::remove_dir_all(bare).unwrap();
    p.launch(Opens::Yes, Answer::Now).await;
}

#[tokio::test]
#[should_panic(expected = "a harness call panicked")]
async fn a_panic_after_the_last_wait_fails_the_test() {
    let p = Pair::new().await;
    p.link.panics.lock().unwrap().push("late".into());
}

#[tokio::test]
async fn a_call_dropped_at_the_gate_leaves_the_count_right() {
    let p = Pair::new().await;
    let call = async {
        let _busy = Busy::new(&p.link.active);
        p.link.gate().await;
    };
    assert!(steps_of(1, call).await.is_none());
    assert_eq!(p.link.active.load(Ordering::SeqCst), 0);
}

/// Drive `f` for at most `steps` polls; dropped then, as when its process dies.
async fn steps_of<T>(steps: usize, f: impl Future<Output = T>) -> Option<T> {
    let mut f = std::pin::pin!(f);
    let mut left = steps;
    std::future::poll_fn(move |cx| {
        if left == 0 {
            return std::task::Poll::Ready(None);
        }
        left -= 1;
        f.as_mut().poll(cx).map(Some)
    })
    .await
}

struct Nobody;

#[async_trait::async_trait]
impl fleet_orchestrator::link::tailnet::Tailnet for Nobody {
    async fn ips(&self) -> fleet_orchestrator::Result<Vec<std::net::IpAddr>> {
        Ok(vec![])
    }
    async fn whois(&self, _peer: std::net::SocketAddr) -> fleet_orchestrator::Result<String> {
        Ok(String::new())
    }
}

impl fleet_orchestrator::secrets::SecretSource for Nobody {
    fn read(&self, _r: &str) -> Result<String, fleet_orchestrator::secrets::SecretError> {
        Err(fleet_orchestrator::secrets::SecretError::Locked)
    }
}

#[async_trait::async_trait]
impl fleet_orchestrator::link::coordinator::Prober for Nobody {
    async fn probe(&self, _host: &config::HostCfg) -> bool {
        false
    }
}

#[async_trait::async_trait]
impl fleet_orchestrator::spool::SetHook for Nobody {
    async fn after_set(
        &self,
        _p: &fleet_orchestrator::protocol::SetParams,
        _was: RunState,
    ) -> bool {
        true
    }
}

async fn supervise(ctx: &SpawnCtx, dir: &Path) {
    fleet_orchestrator::liveness::Liveness::with_ps_bin(dir.join("no-ps"))
        .pass(ctx, &Default::default())
        .await
        .unwrap();
}

impl Pair {
    /// The host connects: it names what it holds and does what the hub answers.
    async fn hello(&self) -> Vec<String> {
        use fleet_orchestrator::link::conn::Inbound;
        use fleet_orchestrator::link::coordinator::{Coordinator, Deps};
        use fleet_orchestrator::link::wire::{HelloParams, HelloReply};
        let mut cfg = vm_cfg(Some(4));
        cfg.name = "vm".into();
        cfg.role = HostRole::Worker;
        cfg.key_ref = Some("op://vault/item/key".into());
        cfg.tailnet = Some("vm.example.ts.net".into());
        let coord = Coordinator::load(Deps {
            store: self.fx.store.clone(),
            hub: self.fx.ctx.hub.clone(),
            notifier: self.fx.ctx.notifier.clone(),
            clock: self.fx.clock.clone(),
            hosts: vec![cfg],
            secrets: Arc::new(Nobody),
            net: Arc::new(Nobody),
            probe: Arc::new(Nobody),
            apply: Some((self.fx.ctx.clone(), Arc::new(Nobody))),
            strand_after: Duration::from_secs(1800),
        })
        .await
        .unwrap();
        let held = self.link.exec.held().await.unwrap();
        let p = HelloParams {
            host: "vm".into(),
            version: "0.6.0".into(),
            link: (1, 0),
            launches: held.clone(),
        };
        let reply = coord
            .open("vm")
            .on("vm", "host.hello", serde_json::to_value(p).unwrap())
            .await
            .unwrap();
        let reply: HelloReply = serde_json::from_value(reply).unwrap();
        for id in &reply.stop {
            let at = &held.iter().find(|h| h.at.launch_id == *id).unwrap().at;
            let _ = self
                .link
                .exec
                .handle(HostCall::Stop {
                    at: at.clone(),
                    close: None,
                    note: None,
                })
                .await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.quiet().await;
        self.signals().await;
        reply.stop
    }

    /// What waits in the host's outbox reaches the hub, and the host stops what the hub answers.
    async fn signals(&self) {
        let out = self.host.store.link_outbox_head(100, 1 << 20).await;
        let out = out.unwrap();
        let signals = out.iter().filter(|e| e.kind == "signal");
        let signals: Vec<_> = signals
            .map(|e| serde_json::from_str(&e.body).unwrap())
            .collect();
        let ctx = &self.fx.ctx;
        let reply = apply_batch(ctx, None, Some(&**ctx), "vm", signals)
            .await
            .unwrap();
        let ids: Vec<_> = out.into_iter().map(|e| e.uuid).collect();
        self.host.store.link_outbox_ack(&ids).await.unwrap();
        for id in reply.stop {
            // as the worker's link does
            let link = self.host.store.link_launch(&id).await.unwrap();
            let Some(l) = link.filter(|l| l.stopped_at.is_none()) else {
                continue;
            };
            let at = LaunchRef {
                run: l.hub_run,
                launch_id: l.launch_id,
                launch_n: l.hub_n,
            };
            let (close, note) = (None, None);
            let stop = HostCall::Stop { at, close, note };
            let _ = self.link.exec.handle(stop).await;
        }
    }

    /// Both sides are up again after a crash. `Err` when the run stays stuck, has two tabs, or
    /// is not running and nobody was told.
    async fn recovers(&self) -> Result<(), String> {
        let mut seen = Vec::new();
        for _ in 0..6 {
            supervise(&self.host.ctx, self.host.dir.path()).await;
            self.hello().await;
            let (run, tabs) = (self.fx.run(self.run.id).await, self.tabs());
            seen.push(format!("{:?} {tabs:?}", run.state));
            if tabs.len() > 1 {
                return Err(format!("two tabs: {seen:?}"));
            }
            match run.state {
                RunState::Running if tabs.len() == 1 => return self.ends().await,
                RunState::Failed if !self.fx.needs_owner().await.is_empty() => {
                    return self.ends().await;
                }
                // what the hub's queue does
                RunState::Queued => drop(spawn::start(&self.fx.ctx, run.id).await),
                _ => {}
            }
            self.quiet().await;
            self.fx.clock.advance(Duration::from_secs(301));
            self.host.clock.advance(Duration::from_secs(1));
            supervise(&self.fx.ctx, self.fx.dir.path()).await;
        }
        let told = self.fx.needs_owner().await;
        let l = self.fx.launches(self.run.id).await;
        Err(format!("stuck: {seen:?}, told {told:?}, {l:#?}"))
    }

    /// The run can be closed, and leaves nothing behind.
    async fn ends(&self) -> Result<(), String> {
        ops::close(&self.fx.ctx, &run_ref(&self.run), Verdict::Pass, None)
            .await
            .map_err(|e| format!("close: {e}"))?;
        for _ in 0..3 {
            self.fx.send_owed().await;
            self.hello().await;
        }
        match self.tabs() {
            t if t.is_empty() => Ok(()),
            t => Err(format!("left after the close: {t:?}")),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Dies {
    Host,
    Hub,
}

async fn crash(dies: Dies, relaunch: bool, steps: usize) -> Result<(), String> {
    let mut p = Pair::new().await;
    if relaunch {
        p.launch(Opens::Yes, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
    }
    match dies {
        Dies::Host => {
            *p.link.cut.lock().unwrap() = Some(steps);
            p.launch(Opens::Yes, Answer::Now).await;
            // what the dead host had started may still end
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Dies::Hub => {
            *p.link.plan.lock().unwrap() = (Opens::Yes, Answer::HeldAfter);
            let (ctx, id) = (p.fx.ctx.clone(), p.run.id);
            let _ = match relaunch {
                true => {
                    let f = spawn::launch(&ctx, id, Cause::RelaunchReplace);
                    steps_of(steps, f).await.map(drop)
                }
                false => steps_of(steps, spawn::start(&ctx, id)).await.map(drop),
            };
            p.quiet().await;
            p.restart().await;
            *p.link.plan.lock().unwrap() = (Opens::Yes, Answer::Now);
        }
    }
    p.recovers()
        .await
        .map_err(|e| format!("{dies:?} relaunch {relaunch} after {steps} steps: {e}"))
}

async fn crashes(dies: Dies, last: usize) {
    let mut runs = tokio::task::JoinSet::new();
    let mut steps = 1;
    while steps <= last {
        for relaunch in [false, true] {
            runs.spawn(crash(dies, relaunch, steps));
        }
        steps += 1 + steps / 8;
    }
    let mut bad = Vec::new();
    while let Some(r) = runs.join_next().await {
        bad.extend(r.unwrap().err());
    }
    bad.sort();
    assert!(bad.is_empty(), "{} cases:\n{}", bad.len(), bad.join("\n"));
}

#[tokio::test]
async fn a_host_that_dies_at_any_step_of_a_launch_leaves_one_tab() {
    crashes(Dies::Host, 250).await;
}

#[tokio::test]
async fn a_hub_that_dies_at_any_step_of_a_launch_leaves_one_tab() {
    crashes(Dies::Hub, 80).await;
}

/// The run on the hub is `spawning` and its reply lost, on the host the tab is open.
#[tokio::test]
async fn a_lost_reply_is_adopted_from_the_real_host_side() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Lost).await;
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Spawning);
    let stops = p.link.stops.load(Ordering::SeqCst);
    assert!(p.hello().await.is_empty());
    p.fx.state(p.run.id, RunState::Running).await;
    assert_eq!(p.tabs().len(), 1);
    assert_eq!(p.link.stops.load(Ordering::SeqCst), stops);
}

/// When the notice that a host gave the worker of launch 1 up reaches the hub.
#[derive(Debug, Clone, Copy, PartialEq)]
enum GivenUp {
    /// The answer is lost and the notice comes before the hello.
    BeforeHello,
    /// The same, and the hello still names the worker as alive.
    BeforeStaleHello,
    AfterHello,
    /// The answer comes last.
    BeforeAnswer,
}

impl Pair {
    /// The host says it gave the worker of the hub's launch `l` up.
    async fn gives_up(&self, l: &LaunchRow, reason: &str, id: u32) {
        use fleet_orchestrator::link::wire::{SignalBody, SignalEnvelope};
        let body = SignalBody::NeedsOwner {
            reason: reason.into(),
            text: "it keeps dying".into(),
        };
        let s = SignalEnvelope {
            uuid: format!("0b0e2a52-6b3c-4c57-9d0e-{id:012}"),
            at: LaunchRef {
                run: self.run.id,
                launch_id: l.id.clone(),
                launch_n: l.n,
            },
            ts_ms: 1,
            body: serde_json::to_value(body).unwrap(),
        };
        let ctx = &self.fx.ctx;
        let done = apply_batch(ctx, None, Some(&**ctx), "vm", vec![s]);
        assert_eq!(done.await.unwrap().acked.len(), 1);
    }

    /// Launch 1 took a message along, and its host gave it up.
    async fn given_up(when: GivenUp, reason: &str) -> Pair {
        let p = Pair::new().await;
        fs::write(Path::new(&p.run.run_dir).join("inbox.md"), "one more\n").unwrap();
        let answer = match when {
            GivenUp::BeforeAnswer => Answer::HeldAfter,
            _ => Answer::Lost,
        };
        p.launch(Opens::Yes, answer).await;
        assert_eq!(p.fx.run(p.run.id).await.state, RunState::Spawning);
        let l = p.fx.launches(p.run.id).await[0].clone();
        if when == GivenUp::AfterHello {
            p.hello().await;
            p.fx.state(p.run.id, RunState::Running).await;
        }
        let tab = p.host.dir.path().join("rex/alive/b1");
        if when != GivenUp::BeforeStaleHello {
            fs::remove_file(&tab).unwrap();
        }
        p.gives_up(&l, reason, 1).await;
        p.link.release();
        p.quiet().await;
        p.hello().await;
        p.quiet().await;
        p.fx.no_owed().await;
        let _ = fs::remove_file(&tab);
        p
    }

    fn messages(&self) -> usize {
        let text = ["", "now.", "carried."].map(|name| {
            let file = Path::new(&self.run.run_dir).join(format!("inbox.{name}md"));
            fs::read_to_string(file).unwrap_or_default()
        });
        text.concat().matches("one more").count()
    }
}

/// The run ends the same whatever the order of the notice, the answer and the hello, and the
/// owner can start it again.
#[tokio::test]
async fn a_run_its_host_gave_up_never_stays_running() {
    let orders = [
        GivenUp::AfterHello,
        GivenUp::BeforeHello,
        GivenUp::BeforeStaleHello,
        GivenUp::BeforeAnswer,
    ];
    for when in orders {
        for reason in ["relaunch_cap", "spawn_failed", "closed_on_host"] {
            // of a launch without an answer this one may also say that it never opened: only a
            // hello that names it as opened and dead decides
            let open = matches!(when, GivenUp::BeforeStaleHello | GivenUp::BeforeAnswer);
            if reason == "spawn_failed" && open {
                continue;
            }
            let p = Pair::given_up(when, reason).await;
            let state = format!("{when:?} {reason}\n{}", p.both().await);
            let run = p.fx.run(p.run.id).await;
            assert_eq!(run.state, RunState::Failed, "{state}");
            let kind = (reason == "relaunch_cap").then_some("relaunch_cap");
            assert_eq!(run.fail_kind.as_deref(), kind, "{state}");
            let l = p.fx.launches(p.run.id).await[0].clone();
            assert!(l.ended_at.is_some(), "{state}");
            assert!(p.tabs().is_empty(), "{state}");
            let told = p.fx.needs_owner().await;
            assert_eq!(told, [format!("{reason}: it keeps dying")], "{state}");
            assert_eq!(p.messages(), 1, "{state}");

            assert!(p.launch(Opens::Yes, Answer::Now).await);
            p.fx.state(p.run.id, RunState::Running).await;
            // said again, or late: the new worker is not the one given up
            p.gives_up(&l, reason, 1).await;
            p.gives_up(&l, reason, 2).await;
            p.hello().await;
            let state = format!("{when:?} {reason}\n{}", p.both().await);
            assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running, "{state}");
            assert_eq!(p.tabs().len(), 1, "{state}");
            assert!(p.has_worker().await, "{state}");
            assert_eq!(p.fx.needs_owner().await.len(), 1, "{state}");
            assert_eq!(p.messages(), 1, "{state}");
            p.fx.close(&p.run).await;
            p.fx.send_owed().await;
            assert!(p.tabs().is_empty(), "the worker outlived its run\n{state}");
        }
    }
}

/// The notice that a launch never opened is late: the launch was sent again meanwhile, and opens.
#[tokio::test]
async fn an_old_failure_never_fails_the_launch_sent_again() {
    let p = Pair::new().await;
    p.launch(Opens::NeverAndRetires, Answer::Lost).await;
    let l = p.fx.launches(p.run.id).await[0].clone();
    *p.link.plan.lock().unwrap() = (Opens::Yes, Answer::HeldAfter);
    // its signals, the notice among them, arrive while the call is open
    let hello = p.hello();
    let answer = async {
        for _ in 0..support::polls(10) {
            if p.link.holds() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(p.link.holds(), "nothing was sent again");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        p.link.release();
    };
    tokio::join!(hello, answer);
    p.fx.state(p.run.id, RunState::Running).await;
    p.quiet().await;
    let state = p.both().await;
    assert_eq!(p.fx.needs_owner().await.len(), 1, "{state}");
    assert_eq!(p.fx.launches(p.run.id).await[0].id, l.id, "{state}");
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running, "{state}");
    assert_eq!(p.tabs().len(), 1, "{state}");
    assert!(p.has_worker().await, "{state}");
}

/// These leave the launch open for a later stop.
#[tokio::test]
async fn a_run_its_host_failed_is_not_adopted_as_running() {
    for reason in ["process_exited", "tab_missing", "spawn_interrupted"] {
        let p = Pair::given_up(GivenUp::BeforeHello, reason).await;
        let state = format!("{reason}\n{}", p.both().await);
        assert_eq!(p.fx.run(p.run.id).await.state, RunState::Failed, "{state}");
        let l = p.fx.launches(p.run.id).await[0].clone();
        assert!(l.ended_at.is_none(), "{state}");
        assert_eq!(p.fx.needs_owner().await.len(), 1, "{state}");
        assert_eq!(p.messages(), 1, "{state}");
        assert!(p.launch(Opens::Yes, Answer::Now).await);
        p.fx.state(p.run.id, RunState::Running).await;
        assert!(p.has_worker().await, "{}", p.both().await);
        p.fx.close(&p.run).await;
        p.fx.send_owed().await;
        assert!(p.tabs().is_empty(), "the worker outlived its run");
    }
}

/// Somebody starts the worker again on its host after that host gave it up.
#[tokio::test]
async fn a_relaunch_by_the_host_itself_brings_a_given_up_run_back() {
    let p = Pair::new().await;
    fs::write(Path::new(&p.run.run_dir).join("inbox.md"), "one more\n").unwrap();
    p.launch(Opens::Yes, Answer::Lost).await;
    let l = p.fx.launches(p.run.id).await[0].clone();
    p.gives_up(&l, "relaunch_cap", 1).await;
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Failed);
    assert!(p.host_relaunches().await);
    assert_eq!(p.tabs(), ["b2"]);
    p.signals().await;
    p.quiet().await;
    // late, and about the worker before
    p.gives_up(&l, "relaunch_cap", 2).await;
    p.hello().await;
    p.keeps_its_worker().await;
}

/// The host closed the last worker for a launch that then failed: the run does not stay
/// `running`, whichever of the notice and the refusal arrives first.
#[tokio::test]
async fn a_worker_closed_for_a_failed_launch_leaves_running() {
    for answer in [Answer::Now, Answer::HeldAfter] {
        let p = Pair::new().await;
        p.launch(Opens::Yes, Answer::Now).await;
        p.fx.state(p.run.id, RunState::Running).await;
        p.launch(Opens::NeverAndRetires, answer).await;
        assert!(p.tabs().is_empty());
        p.signals().await;
        p.link.release();
        p.fx.state(p.run.id, RunState::Failed).await;
        assert!(!p.fx.needs_owner().await.is_empty(), "{answer:?}");
        assert!(p.launch(Opens::Yes, Answer::Now).await);
        p.fx.state(p.run.id, RunState::Running).await;
        assert_eq!(p.tabs().len(), 1);
    }
}

#[tokio::test]
async fn silent_rex_on_the_host_loses_nothing() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let down = p.host.dir.path().join("rex/down");
    fs::write(&down, "").unwrap();
    // no list at all: an empty one would say the worker is lost
    assert!(p.link.exec.held().await.is_err());
    fs::remove_file(&down).unwrap();
    assert!(p.hello().await.is_empty());
    assert_eq!(p.fx.run(p.run.id).await.state, RunState::Running);
    assert!(p.fx.needs_owner().await.is_empty());
}

#[tokio::test]
async fn hello_names_a_launch_the_host_did_not_open() {
    let p = Pair::new().await;
    p.launch(Opens::Yes, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    p.link.lose_stops.store(true, Ordering::SeqCst);
    p.launch(Opens::Never, Answer::Now).await;
    p.fx.state(p.run.id, RunState::Running).await;
    let l = p.fx.launches(p.run.id).await;
    let held = p.link.exec.held().await.unwrap();
    let ids: Vec<&str> = held.iter().map(|h| h.at.launch_id.as_str()).collect();
    assert_eq!(ids, [&l[0].id, &l[1].id]);
    assert!(!held[1].alive && held[1].spawned.is_none());
    // the stop that was lost comes with the hello, and the worker stays
    p.link.lose_stops.store(false, Ordering::SeqCst);
    assert_eq!(p.hello().await, [l[1].id.clone()]);
    p.fx.no_owed().await;
    assert_eq!(p.tabs(), ["b1"]);
    assert_eq!(p.link.exec.held().await.unwrap().len(), 1);
}

/// The host works on a spawn when its stop comes: the stop waits and finds the launch.
#[tokio::test]
async fn a_stop_right_behind_its_spawn_leaves_no_tab() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let calls = fx.calls(1).await;
    let p = Pair::new().await;
    let at = spec(&calls[0].1).at.clone();
    // without a verdict the tab is only interrupted, and stays
    let stop = HostCall::Stop {
        at,
        close: Some(Verdict::Stopped),
        note: None,
    };
    let (spawned, stopped) = tokio::join!(
        p.link.exec.handle(calls[0].1.clone()),
        p.link.exec.handle(stop)
    );
    spawned.unwrap();
    stopped.unwrap();
    p.quiet().await;
    assert!(p.tabs().is_empty(), "{:?}", p.tabs());
}

/// The daemon's slot gate with both workers, `vm` with `vm_live` of its 4 slots taken.
struct Workers<'a>(&'a Fx, u32);

impl Workers<'_> {
    async fn pass_with(&self, spawner: &dyn Spawner) {
        let mut vm = worker("vm");
        vm.live = self.1;
        let cfg = self.0.cfg.clone();
        let cfg_for = move |_: &str| {
            let mut c = cfg.clone();
            c.requires.hosts = Some(vec!["vm".into(), "vm2".into()]);
            c.machine.name = Some("mac".into());
            c
        };
        pass_placed(
            &*self.0.store,
            &FakeSampler(sample(64.0, 0.0)),
            &cfg_for,
            &clock(),
            spawner,
            &self.0.cfg.capacity,
            &RecentSpawns::default(),
            &NoHosts,
            &|_| None,
            &[vm, worker("vm2")],
        )
        .await
        .unwrap();
    }
}

#[async_trait::async_trait]
impl SlotGate for Workers<'_> {
    async fn claim(&self, run: RunId) -> fleet_orchestrator::Result<bool> {
        let asked = Asked::new(&*self.0.ctx, run, ops::ASKED);
        self.pass_with(&asked).await;
        Ok(asked.claimed())
    }
}

/// A relaunch that waits for a slot stays on the host that has the work, however free the others
/// are; only a move goes elsewhere.
#[tokio::test]
async fn gated_relaunch_waits_for_the_host_of_the_work() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    let old = fx.launches(run.id).await[0].id.clone();
    fx.store
        .end_launch(&old, Verdict::Stopped, None)
        .await
        .unwrap();
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();

    let gate = Workers(&fx, 4);
    let r = run_ref(&run);
    let o = Default::default();
    let done = ops::relaunch_gated(&fx.ctx, &r, false, false, &o, false, None, Some(&gate))
        .await
        .unwrap();
    let why = done.queued.expect("waits for vm");
    assert!(why.contains("host vm"), "{why}");
    // the next pass, also the first of a restarted daemon, keeps it there
    Workers(&fx, 4).pass_with(&*fx.ctx).await;
    let row = fx.run(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.host.as_deref(), Some("vm"));
    fx.calls(1).await;

    fx.link.answer("relaunch", ok());
    Workers(&fx, 0).pass_with(&*fx.ctx).await;
    fx.state(run.id, RunState::Running).await;
    let calls = fx.calls(2).await;
    assert_eq!(calls[1].0, "vm");
    let HostCall::Relaunch { from, .. } = &calls[1].1 else {
        panic!("{:?}", calls[1]);
    };
    assert_eq!(from.launch_id, old);
    let n = fx
        .store
        .count_scheduler_relaunches(run.id, 0)
        .await
        .unwrap();
    assert_eq!(n, 0, "the owner's relaunch");
}
