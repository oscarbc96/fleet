//! The launch of a placed run: host failures, moves between machines and launch facts.

mod fake_store;
mod queue_fx;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, HostRole};
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::wire::{
    Beat, HostCall, HostReply, LaunchRef, OpState, Signal, SignalBody, SignalEnvelope, SignalReply,
    SpawnSpec, Spawned,
};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::placement::{HostState as WorkerState, WorkerHost};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{AskParams, RunRef, SetParams, SpawnOverrides, SpawnParams};
use fleet_orchestrator::queue::{RecentSpawns, pass_placed};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::spool::SpoolOp;
use fleet_orchestrator::state::{Cause, RunState, WorkerState as SetState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{LaunchRow, NewLaunch, RunId, RunRow, Store, Verdict};
use fleet_orchestrator::{Error, ops};
use queue_fx::{FakeSampler, clock, sample, vm_cfg};
use support::fake_link::FakeLink;
use tempfile::TempDir;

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
        let cfg = config::embedded_default().unwrap();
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

fn refusal() -> fleet_orchestrator::Result<HostReply> {
    Err(Error::HostRefused("host vm: refused: no".into()))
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

impl Fx {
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

fn said() -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Said(ops::SayResult {
        outcome: ops::SayOutcome::Typed,
        message: "typed".into(),
    }))
}

fn signal(at: &LaunchRef, body: SignalBody) -> SignalEnvelope {
    SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: at.clone(),
        ts_ms: 1_766_138_400_000,
        body,
    })
    .unwrap()
}

fn program(at: &LaunchRef) -> SignalEnvelope {
    signal(
        at,
        SignalBody::Program {
            status: "idle".into(),
        },
    )
}

fn asks(at: &LaunchRef) -> SignalEnvelope {
    let op = SpoolOp::Ask(AskParams {
        run_dir: "/host/run".into(),
        launch_id: "host-launch".into(),
        question: "why?".into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    signal(at, SignalBody::Spool { op, git: None })
}

/// A worker the host relaunched on its own: launch `n`, replacing `replaces`.
fn launched(run: RunId, replaces: &LaunchRef, id: &str, n: u32) -> SignalEnvelope {
    let at = LaunchRef {
        run,
        launch_id: id.into(),
        launch_n: n,
    };
    signal(
        &at,
        SignalBody::Launched {
            replaces: replaces.launch_id.clone(),
            spawned: spawned(),
        },
    )
}

const HOSTS_OWN: &str = "44444444-4444-4444-8444-444444444444";

impl Fx {
    async fn send(&self, host: &str, signals: Vec<SignalEnvelope>) -> SignalReply {
        apply_batch(&self.ctx, None, Some(&*self.ctx), host, signals)
            .await
            .unwrap()
    }

    /// A run `running` on vm, and its launch.
    async fn running(&self) -> (RunRow, LaunchRef) {
        let run = self.placed("SIDE-1").await;
        self.link.answer("spawn", ok());
        spawn::start(&self.ctx, run.id).await.unwrap();
        let run = self.state(run.id, RunState::Running).await;
        let at = spec(&self.calls(1).await[0].1).at.clone();
        (run, at)
    }

    async fn replace(&self, run: &RunRow) {
        spawn::launch(&self.ctx, run.id, Cause::RelaunchReplace)
            .await
            .unwrap();
    }

    /// Queue passes with the given `requires.hosts` and worker views.
    async fn pass_on(&self, hosts: &[&str], workers: &[WorkerHost]) {
        let cfg = self.cfg.clone();
        let list: Vec<String> = hosts.iter().map(|h| (*h).to_owned()).collect();
        let cfg_for = move |_: &str| {
            let mut c = cfg.clone();
            c.requires.hosts = Some(list.clone());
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
            workers,
        )
        .await
        .unwrap();
    }

    fn stops(&self) -> Vec<(String, String, Option<Verdict>)> {
        self.link
            .calls()
            .into_iter()
            .filter_map(|(h, c)| match c {
                HostCall::Stop { at, close, .. } => Some((h, at.launch_id, close)),
                _ => None,
            })
            .collect()
    }

    fn file(&self, run: &RunRow, name: &str) -> PathBuf {
        Path::new(&run.run_dir).join(name)
    }

    async fn program(&self, id: RunId) -> Option<String> {
        self.store
            .placed(id)
            .await
            .unwrap()
            .and_then(|p| p.program_status)
    }

    /// An open launch of a host, as a spawn that was opened and never stopped leaves it.
    async fn open_launch(&self, run: &RunRow, id: &str, host: &str) {
        self.store
            .insert_launch(NewLaunch {
                id: id.into(),
                run_id: run.id,
                host: Some(host.into()),
                ..Default::default()
            })
            .await
            .unwrap();
        self.store
            .set_launch_rex(id, Some("w1"), "b1")
            .await
            .unwrap();
    }
}

// --- I6: the spawn reply

#[tokio::test]
async fn spawn_reply_fields_are_validated() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let mut s = spawned();
    s.account = Some("wo\u{1b}rk".into());
    s.model = Some("m\nx".into());
    s.label = "x".repeat(2000);
    s.branch = Some("-evil".into());
    fx.link.answer("spawn", Ok(HostReply::Spawned(s)));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    let l = &fx.launches(run.id).await[0];
    assert_eq!((&l.account, &l.model), (&None, &None));
    let p = fx.store.placed(run.id).await.unwrap().unwrap();
    assert_eq!((p.label, p.branch), (None, None));
}

#[tokio::test]
async fn spawn_reply_without_a_block_is_unclear() {
    for block in [None, Some(String::new())] {
        let fx = Fx::new().await;
        let run = fx.placed("SIDE-1").await;
        let mut s = spawned();
        s.block_id = block;
        fx.link.answer("spawn", Ok(HostReply::Spawned(s)));
        spawn::start(&fx.ctx, run.id).await.unwrap();
        fx.calls(1).await;
        assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
        let l = &fx.launches(run.id).await[0];
        assert_eq!((&l.block_id, &l.ended_at), (&None, &None));
    }
}

// --- I2: a refusal always stops

#[tokio::test]
async fn refusal_after_a_close_still_stops() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let at = spec(&fx.calls(1).await[0].1).at.clone();
    fx.store
        .transition(run.id, RunState::Closed, Cause::Stop, None)
        .await
        .unwrap();
    fx.link.answer("stop", stopped());
    assert!(reply.send(refusal()).is_ok());
    fx.calls(2).await;
    assert_eq!(
        fx.stops(),
        [("vm".into(), at.launch_id, Some(Verdict::Abandoned))]
    );
    assert_eq!(fx.run(run.id).await.state, RunState::Closed);
}

// --- I1, I3: a refused relaunch keeps the old worker

#[tokio::test]
async fn refused_relaunch_keeps_the_old_launch_live() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    fx.replace(&run).await;
    let calls = fx.calls(3).await;
    let refused = spec(&calls[1].1).at.clone();
    assert_eq!(
        fx.stops(),
        [(
            "vm".into(),
            refused.launch_id.clone(),
            Some(Verdict::Abandoned)
        )]
    );
    fx.state(run.id, RunState::Running).await;
    let l = fx.launches(run.id).await;
    assert_eq!(
        (&l[0].ended_at, l[0].id.as_str()),
        (&None, at.launch_id.as_str())
    );
    assert_eq!(l[1].verdict, Some(Verdict::Abandoned));
    let n = fx.needs_owner().await;
    assert_eq!(n.len(), 1, "{n:?}");
    assert!(n[0].starts_with("spawn_failed: "), "{n:?}");
    let latest = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(latest.n, 2);
    let reply = fx.send("vm", vec![program(&at), asks(&at)]).await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (2, 0));
    assert_eq!(fx.program(run.id).await.as_deref(), Some("idle"));
    assert_eq!(fx.run(run.id).await.state, RunState::Blocked);
}

#[tokio::test]
async fn refused_relaunch_of_a_reviewed_run_returns_to_review() {
    let fx = Fx::new().await;
    let (run, _) = fx.running().await;
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .unwrap();
    fx.calls(3).await;
    fx.state(run.id, RunState::Review).await;
}

#[tokio::test]
async fn host_launch_with_the_refused_number_is_adopted() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    fx.replace(&run).await;
    fx.calls(3).await;
    fx.state(run.id, RunState::Running).await;
    let reply = fx
        .send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (1, 0));
    let latest = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!((latest.id.as_str(), latest.n), (HOSTS_OWN, 2));
    assert!(fx.launches(run.id).await[0].ended_at.is_some());
}

#[tokio::test]
async fn adoption_runs_a_failed_run() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    fx.send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

// --- I7: adoption before the spawn reply

#[tokio::test]
async fn adoption_before_the_reply_runs_the_run() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    let _reply = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let at = spec(&fx.calls(1).await[0].1).at.clone();
    let reply = fx
        .send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (1, 0));
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

// --- I4: the old worker stays while its relaunch is unanswered

#[tokio::test]
async fn old_signals_apply_while_a_relaunch_is_unanswered() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    let answer = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(2).await;
    let reply = fx.send("vm", vec![program(&at)]).await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (1, 0));
    assert_eq!(fx.program(run.id).await.as_deref(), Some("idle"));
    fx.link.answer("stop", stopped());
    assert!(answer.send(refusal()).is_ok());
    fx.state(run.id, RunState::Running).await;
    let reply = fx.send("vm", vec![asks(&at)]).await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (1, 0));
    assert_eq!(fx.run(run.id).await.state, RunState::Blocked);
}

#[tokio::test]
async fn a_launch_with_the_unanswered_number_is_not_stopped() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    let answer = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(2).await;
    let reply = fx
        .send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (1, 0));
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    fx.link.answer("stop", stopped());
    assert!(answer.send(refusal()).is_ok());
    fx.calls(3).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    let latest = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!((latest.id.as_str(), latest.ended_at), (HOSTS_OWN, None));
}

#[tokio::test]
async fn an_unanswered_relaunch_does_not_hold_other_runs_back() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    let other = fx.placed("SIDE-2").await;
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, other.id).await.unwrap();
    fx.state(other.id, RunState::Running).await;
    let other_at = spec(&fx.calls(2).await[1].1).at.clone();
    let answer = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(3).await;
    let signals = vec![asks(&at), program(&other_at), asks(&other_at)];
    let all: Vec<String> = signals.iter().map(|s| s.uuid.clone()).collect();
    let reply = fx.send("vm", signals).await;
    assert!(reply.stop.is_empty(), "{:?}", reply.stop);
    assert_eq!(reply.acked, all);
    assert_eq!(fx.run(other.id).await.state, RunState::Blocked);
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    fx.link.answer("stop", stopped());
    assert!(answer.send(refusal()).is_ok());
    fx.state(run.id, RunState::Blocked).await;
}

// --- N1, N4: a signal for a run that cannot take it yet is stored, never held

impl Fx {
    async fn kept(&self, at: &LaunchRef) -> bool {
        let key = format!("kept_signal:{}", at.launch_id);
        self.store.meta_get(&key).await.unwrap().is_some()
    }

    /// Wait until the stored signal of a launch is applied or dropped.
    async fn settled(&self, at: &LaunchRef) {
        for _ in 0..support::polls(10) {
            if !self.kept(at).await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the signal of {} is still stored", at.launch_id);
    }

    async fn asked(&self) -> usize {
        let all = self.needs_owner().await;
        all.iter().filter(|n| n.contains("why?")).count()
    }
}

fn sets_review(at: &LaunchRef) -> SignalEnvelope {
    let op = SpoolOp::Set(SetParams {
        run_dir: "/host/run".into(),
        launch_id: "host-launch".into(),
        state: SetState::Review,
        note: None,
        verdict: None,
        entry: uuid::Uuid::new_v4().to_string(),
    });
    signal(at, SignalBody::Spool { op, git: None })
}

#[tokio::test]
async fn an_ask_and_its_launched_in_one_batch_are_both_acked() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link
        .answer("spawn", Err(Error::HostUnclear("vm".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let at = spec(&fx.calls(1).await[0].1).at.clone();
    let batch = vec![asks(&at), launched(run.id, &at, HOSTS_OWN, 2)];
    let reply = fx.send("vm", batch).await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (2, 0));
    // another launch took over: what the first one asked is dropped
    fx.settled(&at).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.asked().await, 1);
}

#[tokio::test]
async fn an_ask_while_queued_blocks_after_a_refused_relaunch_and_a_restart() {
    let mut fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.link
        .answer("relaunch", Err(Error::HostAway("vm down".into())));
    fx.replace(&run).await;
    fx.state(run.id, RunState::Queued).await;
    let reply = fx.send("vm", vec![asks(&at), asks(&at)]).await;
    assert_eq!((reply.acked.len(), reply.stop.len()), (2, 0));
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    assert_eq!(fx.asked().await, 1);
    fx.restart();
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    fx.pass_on(&["vm"], &[worker("vm")]).await;
    fx.state(run.id, RunState::Blocked).await;
    fx.settled(&at).await;
    assert_eq!(fx.asked().await, 1);
}

#[tokio::test]
async fn a_review_set_while_spawning_applies_after_a_refusal() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    let answer = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(2).await;
    fs::write(fx.file(&run, "report.md"), "Result: ok\n- `true` -> ok\n").unwrap();
    let reply = fx.send("vm", vec![sets_review(&at)]).await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    fx.link.answer("stop", stopped());
    assert!(answer.send(refusal()).is_ok());
    fx.state(run.id, RunState::Review).await;
}

#[tokio::test]
async fn a_stored_ask_is_dropped_when_the_relaunch_opens() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    let answer = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(2).await;
    fx.send("vm", vec![asks(&at)]).await;
    assert!(fx.kept(&at).await);
    assert!(answer.send(ok()).is_ok());
    fx.state(run.id, RunState::Running).await;
    fx.settled(&at).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

// --- "was in review" is kept in the store

impl Fx {
    /// The hub restarted: the same store, nothing kept in memory.
    fn restart(&mut self) {
        let mut ctx = (*self.ctx).clone();
        ctx.run_locks = Default::default();
        ctx.link = Arc::default();
        assert!(ctx.link.set(self.link.clone() as Arc<dyn HostLink>).is_ok());
        self.ctx = Arc::new(ctx);
    }

    async fn reviewed(&self) -> RunRow {
        let (run, _) = self.running().await;
        self.store
            .transition(run.id, RunState::Review, Cause::Worker, None)
            .await
            .unwrap();
        run
    }

    async fn review_mark(&self, id: RunId) -> Option<String> {
        let key = format!("launch_from_review:{id}");
        self.store.meta_get(&key).await.unwrap()
    }
}

#[tokio::test]
async fn a_late_refusal_returns_the_run_to_review() {
    let fx = Fx::new().await;
    let run = fx.reviewed().await;
    let answer = fx.link.hold("relaunch");
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .unwrap();
    fx.calls(2).await;
    assert!(fx.review_mark(run.id).await.is_some());
    fx.link.answer("stop", stopped());
    assert!(answer.send(refusal()).is_ok());
    fx.state(run.id, RunState::Review).await;
    fx.calls(3).await;
    assert_eq!(fx.review_mark(run.id).await, None);
}

#[tokio::test]
async fn a_reviewed_run_requeued_over_a_restart_returns_to_review() {
    let mut fx = Fx::new().await;
    let run = fx.reviewed().await;
    fx.link
        .answer("relaunch", Err(Error::HostAway("vm".into())));
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .unwrap();
    fx.state(run.id, RunState::Queued).await;
    fx.restart();
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    fx.pass_on(&["vm"], &[worker("vm")]).await;
    fx.state(run.id, RunState::Review).await;
}

// --- I8: an unanswered launch is never claimed

#[tokio::test]
async fn requeued_unanswered_run_waits_in_the_queue() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.link
        .answer("spawn", Err(Error::HostUnclear("vm".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.store
        .transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await
        .unwrap();
    fx.pass_on(&["vm"], &[worker("vm")]).await;
    let got = fx.run(run.id).await;
    assert_eq!(got.state, RunState::Queued);
    assert_eq!(
        got.waiting_reason.as_deref(),
        Some("waiting: host vm has not answered the last launch")
    );
    // a direct start claims nothing either
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    fx.calls(1).await;
}

// --- I5: nothing after the claim strands the run

#[tokio::test]
async fn rex_down_at_the_old_hub_tab_requeues() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    fx.say_later(&run, "hello\n");
    fs::write(fx.dir.path().join("rex/down"), "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let got = fx.run(run.id).await;
    assert_eq!(got.state, RunState::Queued);
    assert!(got.waiting_reason.unwrap().contains("Rex"));
    assert!(fx.inbox(&run).contains("hello"));
    assert_eq!(fx.link.calls().len(), 0);
}

#[tokio::test]
async fn failure_after_the_inbox_moved_keeps_the_text() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    fx.say_later(&run, "hello\n");
    // a launch id that exists: the launch row cannot be written
    let o = SpawnOverrides {
        launch_id: Some(at.launch_id.clone()),
        ..Default::default()
    };
    let res = ops::relaunch(&fx.ctx, &run_ref(&run), false, false, &o).await;
    assert!(res.is_err());
    assert_ne!(fx.run(run.id).await.state, RunState::Spawning);
    assert!(fx.inbox(&run).contains("hello"));
}

#[tokio::test]
async fn text_left_aside_is_not_overwritten() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fs::write(fx.file(&run, "inbox.now.md"), "kept\n").unwrap();
    fx.link.answer("spawn", ok());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    assert!(spec(&fx.calls(1).await[0].1).inbox.contains("kept"));
    assert!(!fx.file(&run, "inbox.now.md").exists());
}

// --- C1: one live worker

#[tokio::test]
async fn relaunch_answered_away_stays_with_its_host() {
    let fx = Fx::new().await;
    let (run, _) = fx.running().await;
    fx.link
        .answer("relaunch", Err(Error::HostAway("vm down".into())));
    fx.replace(&run).await;
    fx.state(run.id, RunState::Queued).await;
    let mut down = worker("vm");
    down.state = WorkerState::Down;
    fx.pass_on(&["vm", "mac"], &[down, worker("vm2")]).await;
    let got = fx.run(run.id).await;
    assert_eq!(got.state, RunState::Queued);
    assert_eq!(got.host.as_deref(), Some("vm"));
    assert_eq!(got.waiting_reason.as_deref(), Some("waiting: host vm down"));
    // the project no longer lists it: still nowhere else
    fx.pass_on(&["mac"], &[worker("vm")]).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    assert_eq!(fx.rex_calls(), "");
    // and back on its host once it is up
    fx.link.answer("relaunch", ok());
    fx.pass_on(&["vm2", "vm"], &[worker("vm2"), worker("vm")])
        .await;
    fx.state(run.id, RunState::Running).await;
    assert_eq!(fx.calls(3).await[2].0, "vm");
}

#[tokio::test]
async fn a_move_to_the_hub_stops_every_old_launch() {
    let fx = Fx::new().await;
    let (run, at) = fx.running().await;
    fx.open_launch(&run, "l-vm2", "vm2").await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    fx.store
        .transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await
        .unwrap();
    assert!(fx.store.place_run(run.id, None).await.unwrap());
    // the stops are lost on the way
    fx.link.answer("stop", Err(Error::HostUnclear("vm".into())));
    fx.link
        .answer("stop", Err(Error::HostUnclear("vm2".into())));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    fx.calls(3).await;
    let mut stops = fx.stops();
    stops.sort_by(|a, b| a.0.cmp(&b.0));
    let relaunched = Some(Verdict::Relaunched);
    assert_eq!(
        stops,
        [
            ("vm".into(), at.launch_id.clone(), relaunched),
            ("vm2".into(), "l-vm2".into(), relaunched),
        ]
    );
    for l in fx.launches(run.id).await {
        assert_eq!(l.ended_at.is_some(), !l.on_hub(), "{l:?}");
    }
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 2);
    // the host still signals for it: told to stop
    let reply = fx.send("vm", vec![program(&at)]).await;
    assert_eq!(reply.stop, std::slice::from_ref(&at.launch_id));
    let reply = fx
        .send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!(reply.stop, [HOSTS_OWN.to_owned()]);
    // a host the launch never belonged to is told nothing
    let reply = fx.send("vm2", vec![program(&at)]).await;
    assert!(reply.stop.is_empty());
}

// --- M1, M2: the late say

/// Start a run whose inbox gets `text` while the spawn is open; the late say gets `reply`.
async fn late(fx: &Fx, reply: fleet_orchestrator::Result<HostReply>) -> RunRow {
    let run = fx.placed("SIDE-1").await;
    let answer = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.say_later(&run, "more\n");
    fx.link.answer("say", reply);
    assert!(answer.send(ok()).is_ok());
    fx.calls(2).await;
    run
}

#[tokio::test]
async fn late_say_sets_the_program_to_working() {
    let fx = Fx::new().await;
    let run = late(&fx, said()).await;
    assert_eq!(fx.inbox(&run), "");
    assert_eq!(fx.program(run.id).await.as_deref(), Some("working"));
}

#[tokio::test]
async fn unclear_late_say_is_not_sent_again() {
    let fx = Fx::new().await;
    let run = late(&fx, Err(Error::HostUnclear("vm".into()))).await;
    assert_eq!(fx.inbox(&run), "");
    let n = fx.needs_owner().await;
    assert!(n.len() == 1 && n[0].contains("may have arrived"), "{n:?}");
}

#[tokio::test]
async fn refused_late_say_stays_for_the_next_launch() {
    let fx = Fx::new().await;
    let run = late(&fx, refusal()).await;
    assert_eq!(fx.inbox(&run), "more\n");
    assert_eq!(fx.needs_owner().await.len(), 1);
}

/// A late say that has no answer yet: `more` is inside the call.
async fn held_say(fx: &Fx) -> (RunRow, Reply) {
    let run = fx.placed("SIDE-1").await;
    let answer = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.calls(1).await;
    fx.say_later(&run, "more\n");
    let say = fx.link.hold("say");
    assert!(answer.send(ok()).is_ok());
    fx.calls(2).await;
    (run, say)
}

impl Fx {
    fn text(&self, run: &RunRow, name: &str) -> String {
        fs::read_to_string(self.file(run, name)).unwrap_or_default()
    }

    /// Wait for a file of the run to read `want`.
    async fn reads(&self, run: &RunRow, name: &str, want: &str) {
        for _ in 0..support::polls(10) {
            if self.text(run, name) == want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(self.text(run, name), want, "{name}");
    }
}

#[tokio::test]
async fn a_late_say_holds_its_text_until_the_reply() {
    let replies = [
        (said(), true),
        (Err(Error::HostUnclear("vm".into())), true),
        (refusal(), false),
        (Err(Error::HostAway("asleep".into())), false),
    ];
    for (reply, gone) in replies {
        let fx = Fx::new().await;
        let (run, say) = held_say(&fx).await;
        assert_eq!(fx.text(&run, "inbox.now.md"), "more\n");
        assert_eq!(fx.inbox(&run), "");
        assert!(say.send(reply).is_ok());
        let (left, carried) = if gone { ("", "more\n") } else { ("more\n", "") };
        fx.reads(&run, "inbox.md", left).await;
        fx.reads(&run, "inbox.carried.md", carried).await;
        fx.reads(&run, "inbox.now.md", "").await;
        assert_eq!(fx.text(&run, "inbox.delivered.md"), carried);
    }
}

/// [`held_say`], then a relaunch, not answered yet, that took `more` and `newer`.
async fn held_say_and_relaunch(fx: &Fx) -> (RunRow, Reply, Reply) {
    let (run, say) = held_say(fx).await;
    fx.say_later(&run, "newer\n");
    let launch = fx.link.hold("relaunch");
    fx.replace(&run).await;
    fx.calls(3).await;
    assert_eq!(fx.text(&run, "inbox.now.md"), "more\nnewer\n");
    (run, say, launch)
}

type Reply = tokio::sync::oneshot::Sender<fleet_orchestrator::Result<HostReply>>;

/// Time for a reply that must change nothing to be applied.
async fn applied() {
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn a_late_say_reply_moves_only_the_text_it_sent() {
    let fx = Fx::new().await;
    let (run, say, launch) = held_say_and_relaunch(&fx).await;
    assert!(say.send(said()).is_ok());
    fx.reads(&run, "inbox.now.md", "newer\n").await;
    fx.reads(&run, "inbox.carried.md", "more\n").await;
    assert_eq!(fx.inbox(&run), "");
    drop(launch);
}

#[tokio::test]
async fn a_refused_say_leaves_its_text_to_the_launch_that_took_it() {
    let all = "more\nnewer\n";
    for refused in [refusal, || Err(Error::HostAway("asleep".into()))] {
        for (reply, opens) in [
            (ok(), true),
            (refusal(), false),
            (Err(Error::HostAway("asleep".into())), false),
        ] {
            let fx = Fx::new().await;
            let (run, say, launch) = held_say_and_relaunch(&fx).await;
            assert!(say.send(refused()).is_ok());
            applied().await;
            assert_eq!(fx.text(&run, "inbox.now.md"), all);
            assert_eq!(fx.inbox(&run), "");
            assert!(launch.send(reply).is_ok());
            fx.reads(&run, "inbox.now.md", "").await;
            let (left, carried) = if opens { ("", all) } else { (all, "") };
            fx.reads(&run, "inbox.md", left).await;
            fx.reads(&run, "inbox.carried.md", carried).await;
        }
    }
}

#[tokio::test]
async fn a_late_say_reply_leaves_the_text_of_a_later_say() {
    for reply in [said(), refusal()] {
        let fx = Fx::new().await;
        let (run, first, launch) = held_say_and_relaunch(&fx).await;
        fx.say_later(&run, "last\n");
        let second = fx.link.hold("say");
        assert!(launch.send(ok()).is_ok());
        fx.reads(&run, "inbox.now.md", "last\n").await;
        fx.calls(4).await;
        assert!(first.send(reply).is_ok());
        applied().await;
        assert_eq!(fx.text(&run, "inbox.now.md"), "last\n");
        assert_eq!(fx.text(&run, "inbox.carried.md"), "more\nnewer\n");
        assert!(second.send(refusal()).is_ok());
        fx.reads(&run, "inbox.now.md", "").await;
        assert_eq!(fx.inbox(&run), "last\n");
    }
}

impl Fx {
    /// The run waits in the queue again, placed on `host`.
    async fn requeue_on(&self, run: &RunRow, host: Option<&str>) {
        for (to, why) in [
            (RunState::Spawning, Cause::RelaunchReplace),
            (RunState::Queued, Cause::SpawnAborted),
        ] {
            self.store.transition(run.id, to, why, None).await.unwrap();
        }
        assert!(self.store.place_run(run.id, host).await.unwrap());
        self.link.answer("stop", stopped());
        self.link.answer("stop", stopped());
    }
}

#[tokio::test]
async fn the_text_of_a_late_say_moves_to_the_hub_with_the_run() {
    for reply in [
        said(),
        refusal(),
        Err(Error::HostUnclear("vm".into())),
        Err(Error::HostAway("asleep".into())),
    ] {
        let fx = Fx::new().await;
        let (run, say) = held_say(&fx).await;
        fx.requeue_on(&run, None).await;
        spawn::start(&fx.ctx, run.id).await.unwrap();
        assert_eq!(fx.run(run.id).await.state, RunState::Running);
        assert_eq!(fx.text(&run, "inbox.now.md"), "more\n");
        // the worker on the hub reads that file: the old host's reply is not about it
        assert!(say.send(reply).is_ok());
        applied().await;
        assert_eq!(fx.text(&run, "inbox.now.md"), "more\n");
        assert_eq!(fx.inbox(&run), "");
    }
}

#[tokio::test]
async fn the_text_of_a_late_say_moves_to_another_host_with_the_run() {
    for (reply, opens) in [(ok(), true), (Err(Error::HostAway("vm2".into())), false)] {
        let fx = Fx::new().await;
        let (run, say) = held_say(&fx).await;
        fx.requeue_on(&run, Some("vm2")).await;
        let launch = fx.link.hold("spawn");
        spawn::start(&fx.ctx, run.id).await.unwrap();
        fx.reads(&run, "inbox.now.md", "more\n").await;
        // said to the worker that is stopped, not to the new one
        assert!(say.send(said()).is_ok());
        applied().await;
        assert_eq!(fx.text(&run, "inbox.now.md"), "more\n");
        assert!(launch.send(reply).is_ok());
        fx.reads(&run, "inbox.now.md", "").await;
        let (left, carried) = if opens {
            ("", "more\n")
        } else {
            ("more\n", "")
        };
        fx.reads(&run, "inbox.md", left).await;
        fx.reads(&run, "inbox.carried.md", carried).await;
    }
}

fn said_with(outcome: ops::SayOutcome) -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Said(ops::SayResult {
        outcome,
        message: "said".into(),
    }))
}

#[tokio::test]
async fn a_say_the_old_host_took_after_the_run_moved_goes_to_the_new_worker() {
    for target in [None, Some("vm2")] {
        for (reply, unclear) in [
            (said_with(ops::SayOutcome::Inboxed), false),
            (said_with(ops::SayOutcome::Typed), false),
            (Err(Error::HostUnclear("vm".into())), true),
        ] {
            let fx = Fx::new().await;
            let (run, say) = held_say(&fx).await;
            fx.requeue_on(&run, target).await;
            // before the new launch
            assert!(say.send(reply).is_ok());
            applied().await;
            fx.reads(&run, "inbox.md", "more\n").await;
            fx.reads(&run, "inbox.now.md", "").await;
            assert_eq!(fx.text(&run, "inbox.carried.md"), "");
            let told = fx.needs_owner().await;
            if unclear {
                assert_eq!(told.len(), 1, "{told:?}");
                assert!(told[0].contains("goes to its new worker"), "{told:?}");
                assert!(!told[0].contains("not sent again"), "{told:?}");
            } else {
                assert!(told.is_empty(), "{told:?}");
            }

            fx.link.answer("spawn", ok());
            spawn::start(&fx.ctx, run.id).await.unwrap();
            fx.state(run.id, RunState::Running).await;
            fx.reads(&run, "inbox.md", "").await;
            if target.is_none() {
                assert_eq!(fx.text(&run, "inbox.now.md"), "more\n");
            } else {
                let calls = fx.link.calls();
                let sent: Vec<_> = calls
                    .iter()
                    .filter(|(h, c)| h == "vm2" && !matches!(c, HostCall::Stop { .. }))
                    .collect();
                assert_eq!(sent.len(), 1, "{calls:?}");
                assert_eq!(spec(&sent[0].1).inbox, "more\n");
                fx.reads(&run, "inbox.carried.md", "more\n").await;
                assert_eq!(fx.text(&run, "inbox.now.md"), "");
            }
        }
    }
}

#[tokio::test]
async fn the_notice_of_a_refused_say_says_where_the_text_is() {
    let fx = Fx::new().await;
    let (run, say) = held_say(&fx).await;
    assert!(say.send(refusal()).is_ok());
    fx.reads(&run, "inbox.md", "more\n").await;
    applied().await;
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("stays in the inbox for the next launch"));

    let fx = Fx::new().await;
    let (_run, say, launch) = held_say_and_relaunch(&fx).await;
    assert!(say.send(refusal()).is_ok());
    applied().await;
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("a newer launch took it"), "{told:?}");
    assert!(!told[0].contains("stays in the inbox"), "{told:?}");
    drop(launch);
}

// --- a daemon restart

#[tokio::test]
async fn a_restart_puts_the_text_of_a_late_say_back() {
    for moved in [false, true] {
        let fx = Fx::new().await;
        let (run, _say) = held_say(&fx).await;
        if moved {
            fx.requeue_on(&run, None).await;
        }
        fx.say_later(&run, "newer\n");
        spawn::settle_inboxes(&fx.ctx).await.unwrap();
        assert_eq!(fx.inbox(&run), "more\nnewer\n");
        assert!(!fx.file(&run, "inbox.now.md").exists());
        assert_eq!(fx.text(&run, "inbox.carried.md"), "");
    }
}

#[tokio::test]
async fn a_restart_leaves_the_text_of_an_unanswered_launch_to_its_host() {
    let fx = Fx::new().await;
    let run = fx.placed("SIDE-1").await;
    fx.say_later(&run, "hello\n");
    let _launch = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let at = spec(&fx.calls(1).await[0].1).at.clone();
    spawn::settle_inboxes(&fx.ctx).await.unwrap();
    assert_eq!(fx.text(&run, "inbox.now.md"), "hello\n");
    assert_eq!(fx.inbox(&run), "");
    // the host had opened it, and says so by the launch that replaced it
    fx.send("vm", vec![launched(run.id, &at, HOSTS_OWN, 2)])
        .await;
    assert_eq!(fx.text(&run, "inbox.now.md"), "");
    assert_eq!(fx.text(&run, "inbox.carried.md"), "hello\n");
}

#[tokio::test]
async fn a_restart_leaves_the_message_file_of_a_hub_launch() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    fs::write(fx.file(&run, "inbox.now.md"), "read me\n").unwrap();
    spawn::settle_inboxes(&fx.ctx).await.unwrap();
    assert_eq!(fx.text(&run, "inbox.now.md"), "read me\n");
    assert_eq!(fx.inbox(&run), "");
}

#[tokio::test]
async fn fleetd_settles_the_inboxes_when_it_starts() {
    let fx = Fx::new().await;
    let (run, _) = fx.running().await;
    fs::write(fx.file(&run, "inbox.now.md"), "more\n").unwrap();
    // the database has one user at a time
    let Fx {
        dir, ctx, store, ..
    } = fx;
    drop((ctx, store));
    let env = support::TestEnv::new();
    let child = env
        .fleetd_command()
        .env("PATH", std::env::var("PATH").unwrap())
        .env("FLEET_STATE_DIR", dir.path().join("state"))
        .env(
            "FLEET_REX_BIN",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", dir.path().join("rex"))
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let _fleetd = support::Fleetd {
        child,
        socket: dir.path().join("state/fleetd.sock"),
    };
    let text =
        |name: &str| fs::read_to_string(Path::new(&run.run_dir).join(name)).unwrap_or_default();
    for _ in 0..3000 {
        // fleetd writes the one before it removes the other
        if text("inbox.md") == "more\n" && text("inbox.now.md").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let log = fs::read_to_string(dir.path().join("state/fleetd.log")).unwrap_or_default();
    assert_eq!(text("inbox.md"), "more\n", "{log}");
    assert_eq!(text("inbox.now.md"), "");
}

#[tokio::test]
async fn text_the_hub_worker_had_is_not_put_back_by_a_failed_move() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    fs::write(fx.file(&run, "inbox.now.md"), "read before\n").unwrap();
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    fx.say_later(&run, "hello\n");
    fs::write(fx.dir.path().join("rex/down"), "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    assert_eq!(fx.inbox(&run), "hello\n");
}

// --- N2: the queue pass keeps a run whose worker is alive

#[tokio::test]
async fn a_queue_failure_before_the_send_keeps_the_live_worker() {
    let fx = Fx::new().await;
    let (run, _) = fx.running().await;
    fx.link
        .answer("relaunch", Err(Error::HostAway("vm down".into())));
    fx.replace(&run).await;
    fx.state(run.id, RunState::Queued).await;
    fs::remove_file(fx.file(&run, "spawn.json")).unwrap();
    fx.pass_on(&["vm"], &[worker("vm")]).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    let n = fx.needs_owner().await;
    assert!(n.iter().any(|n| n.starts_with("spawn_failed: ")), "{n:?}");
}

// --- N3: only the command that relaunches says where the run came from

#[tokio::test]
async fn a_run_reviewed_earlier_stays_working_after_a_refused_replace() {
    let fx = Fx::new().await;
    let (run, _) = fx.running().await;
    for (to, why) in [
        (RunState::Review, Cause::Worker),
        (RunState::Running, Cause::ChangesAsked),
    ] {
        fx.store.transition(run.id, to, why, None).await.unwrap();
    }
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .unwrap();
    fx.calls(3).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

#[tokio::test]
async fn a_relaunch_refused_before_its_claim_leaves_no_review_origin() {
    let fx = Fx::new().await;
    let run = fx.reviewed().await;
    let spawn_file = fx.file(&run, "spawn.json");
    let kept = fs::read(&spawn_file).unwrap();
    fs::remove_file(&spawn_file).unwrap();
    let launched = ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default()).await;
    assert!(launched.is_err(), "no spawn file");
    assert!(fx.review_mark(run.id).await.is_none());
    fs::write(&spawn_file, kept).unwrap();
    fx.link.answer("relaunch", refusal());
    fx.link.answer("stop", stopped());
    ops::relaunch(&fx.ctx, &run_ref(&run), true, false, &Default::default())
        .await
        .unwrap();
    fx.calls(3).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

// --- N5: the old hub tab goes before the host launch, however long Rex is down

#[tokio::test]
async fn the_old_hub_tab_is_closed_once_rex_is_back() {
    let fx = Fx::new().await;
    let run = fx.queued_with_hub_tab().await;
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    let down = fx.dir.path().join("rex/down");
    fs::write(&down, "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    fs::remove_file(&down).unwrap();
    let _ = fs::remove_file(fx.dir.path().join("rex/calls.log"));
    let _answer = fx.link.hold("spawn");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert!(fx.rex_calls().contains("w1"), "{:?}", fx.rex_calls());
    fx.calls(1).await;
    let booked = fx.store.list_outcomes(run.id).await.unwrap();
    assert!(booked.iter().any(|o| o.launch_id == "l-hub"), "{booked:?}");
}
