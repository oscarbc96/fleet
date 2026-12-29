mod fake_store;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, ExecLevel};
use fleet_orchestrator::events::format_line;
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SetParams, SpawnParams};
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with};
use fleet_orchestrator::review;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{ApplyResult, RunId, RunRow, SpoolOp, Store, Verdict};
use tempfile::TempDir;

const REPORT: &str = "Result: ok\n- `cargo test` -> pass\n";

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    project: Project,
    cfg: Config,
}

fn git(dir: &Path, args: &[&str]) -> String {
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

impl Fx {
    async fn new() -> Fx {
        Fx::with(|_| {}).await
    }

    async fn with(edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let root = t.join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        git(&root, &["init", "-q"]);
        fs::write(root.join("f.txt"), "x").unwrap();
        git(&root, &["add", "f.txt"]);
        git(&root, &["commit", "-q", "-m", "init"]);
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        let state = t.join("state");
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
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        // old clock: report files written now are newer than every launch
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(RecordingNotifier::default()),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: std::time::Duration::from_millis(1),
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
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
        }
    }

    fn rex(&self) -> PathBuf {
        self.dir.path().join("rex")
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.rex().join("calls.log")).unwrap_or_default()
    }

    fn windows(&self) -> usize {
        self.calls()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }

    fn head(&self) -> String {
        git(&self.project.root, &["rev-parse", "HEAD"])
    }

    async fn start(&self, id: RunId) -> RunRow {
        if let Some(t) = spawn::start(&self.ctx, id).await.unwrap() {
            t.await.unwrap();
        }
        self.store.get_run(id).await.unwrap()
    }

    /// T-1 running in the demo root.
    async fn work(&self) -> RunRow {
        self.work_at(&self.project.root).await
    }

    async fn work_at(&self, cwd: &Path) -> RunRow {
        let p = SpawnParams {
            manager: None,
            host: None,
            account: None,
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
            cwd: Some(cwd.display().to_string()),
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        };
        let run = spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &p)
            .await
            .unwrap();
        self.start(run.id).await
    }

    async fn set(
        &self,
        run: &RunRow,
        state: WorkerState,
        verdict: Option<Verdict>,
        note: &str,
    ) -> ApplyResult {
        let rd = PathBuf::from(&run.run_dir);
        fs::write(rd.join("report.md"), REPORT).unwrap();
        let meta: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(rd.join("meta.json")).unwrap()).unwrap();
        let p = SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: meta["launch_id"].as_str().unwrap().into(),
            state,
            note: Some(note.into()),
            verdict,
            entry: uuid::Uuid::new_v4().to_string(),
        };
        let was = self.store.get_run(run.id).await.unwrap().state;
        let r = self
            .store
            .apply_spool_once(&p.entry, SpoolOp::Set(p.clone()))
            .await
            .unwrap();
        if r == ApplyResult::Applied {
            review::after_set(&self.ctx, &self.cfg, &p, was)
                .await
                .unwrap();
        }
        r
    }

    async fn review_runs(&self) -> Vec<RunRow> {
        let mut v = self
            .store
            .list_runs(fleet_orchestrator::store::RunFilter {
                kind: Some(RunKind::Review),
                ..Default::default()
            })
            .await
            .unwrap();
        v.sort_by_key(|r| r.attempt);
        v
    }
}

#[tokio::test]
async fn review_run_spawned_on_review() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    assert_eq!(fx.windows(), 1);
    assert_eq!(
        fx.set(&work, WorkerState::Review, None, "ready").await,
        ApplyResult::Applied
    );
    let rv = fx.review_runs().await;
    assert_eq!(rv.len(), 1);
    let rv = &rv[0];
    assert_eq!(rv.state, RunState::Queued);
    assert_eq!((rv.attempt, rv.parent_run), (1, Some(work.id)));
    assert_eq!(rv.exec, ExecLevel::Light);
    let sha = fx.head();
    assert_eq!(rv.review_sha.as_deref(), Some(sha.as_str()));
    fx.start(rv.id).await;
    assert_eq!(fx.windows(), 2);
    let calls = fx.calls();
    for want in ["--agent reviewer", "--model opus", "--env FLEET_EXEC=light"] {
        assert!(calls.contains(want), "missing {want:?} in {calls}");
    }
    assert!(
        fs::read_to_string(fx.rex().join("labels/w2"))
            .unwrap()
            .starts_with("T-1 running")
    );
    let brief = fs::read_to_string(PathBuf::from(&rv.run_dir).join("brief.md")).unwrap();
    assert!(brief.contains(&sha), "{brief}");
    assert!(brief.contains("Do it."), "work brief missing: {brief}");
    assert!(
        brief.contains("`cargo test` -> pass"),
        "work report missing: {brief}"
    );
    assert!(brief.contains("$FLEET_BIN set done --verdict pass|fail \"<one line>\""));
    // the work run is untouched
    assert_eq!(
        fx.store.get_run(work.id).await.unwrap().state,
        RunState::Review
    );
}

#[tokio::test]
async fn review_auto_off() {
    let fx = Fx::with(|c| c.review.auto = false).await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    assert!(fx.review_runs().await.is_empty());
    assert_eq!(fx.windows(), 1);
}

#[tokio::test]
async fn one_review_at_a_time() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let first = fx.review_runs().await[0].clone();
    fx.start(first.id).await;
    // a second request while the first is open adds nothing
    assert_eq!(
        review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
            .await
            .unwrap(),
        None
    );
    // changes asked: the open review run is abandoned
    fx.set(&work, WorkerState::Working, None, "fixing").await;
    let first = fx.store.get_run(first.id).await.unwrap();
    assert_eq!(first.state, RunState::Closed);
    assert_eq!(first.verdict.as_deref(), Some("abandoned"));
    let l = fx.store.list_launches(first.id).await.unwrap();
    assert_eq!(l[0].verdict, Some(Verdict::Abandoned));
    // back to review: now a second review run, attempt 2
    fx.set(&work, WorkerState::Review, None, "again").await;
    let all = fx.review_runs().await;
    assert_eq!(all.len(), 2);
    assert_eq!((all[1].attempt, all[1].state), (2, RunState::Queued));
}

#[tokio::test]
async fn reviewer_must_give_verdict() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    for v in [None, Some(Verdict::Abandoned)] {
        match fx.set(&rv, WorkerState::Done, v, "x").await {
            ApplyResult::Refused(w) => {
                assert!(
                    w.contains("review runs must give --verdict pass|fail"),
                    "{w}"
                )
            }
            other => panic!("expected Refused, got {other:?}"),
        }
    }
    assert_eq!(
        fx.store.get_run(rv.id).await.unwrap().state,
        RunState::Running
    );
}

#[tokio::test]
async fn verdict_emits_review_done() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    assert_eq!(
        fx.set(&rv, WorkerState::Done, Some(Verdict::Fail), "2 items")
            .await,
        ApplyResult::Applied
    );
    let ev: Vec<String> = fake_store::all_events(&fx.store)
        .await
        .iter()
        .filter(|e| e.kind == "REVIEW_DONE")
        .map(format_line)
        .collect();
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert!(
        ev[0].starts_with("REVIEW_DONE T-1 fail 2 items"),
        "{}",
        ev[0]
    );
    let rv = fx.store.get_run(rv.id).await.unwrap();
    assert_eq!(
        (rv.state, rv.verdict.as_deref()),
        (RunState::Closed, Some("fail"))
    );
    let l = fx.store.list_launches(rv.id).await.unwrap();
    assert_eq!(l[0].verdict, Some(Verdict::Fail));
    assert!(l[0].ended_at.is_some());
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(
        (w.state, w.verdict.as_deref()),
        (RunState::Review, Some("fail"))
    );
    assert_eq!(w.review_sha.as_deref(), Some(fx.head().as_str()));
}

#[tokio::test]
async fn pass_copies_verdict_and_sha_to_work_run() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    fx.set(&rv, WorkerState::Done, Some(Verdict::Pass), "ok")
        .await;
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(w.verdict.as_deref(), Some("pass"));
    assert_eq!(w.review_sha.as_deref(), Some(fx.head().as_str()));
    assert_eq!(w.state, RunState::Review);
}

#[tokio::test]
async fn failed_review_run_is_replaced() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let first = fx.review_runs().await[0].clone();
    fx.start(first.id).await;
    fx.store
        .transition(
            first.id,
            RunState::Failed,
            Cause::Daemon,
            Some("boom".into()),
        )
        .await
        .unwrap();
    // a failed reviewer is not open: the next request closes it and queues attempt 2
    let id = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap();
    assert!(id.is_some());
    let all = fx.review_runs().await;
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].state, RunState::Closed);
    assert_eq!((all[1].attempt, all[1].state), (2, RunState::Queued));
}

#[tokio::test]
async fn failed_review_run_closed_when_changes_asked() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let first = fx.review_runs().await[0].clone();
    fx.start(first.id).await;
    fx.store
        .transition(
            first.id,
            RunState::Failed,
            Cause::Daemon,
            Some("boom".into()),
        )
        .await
        .unwrap();
    fx.set(&work, WorkerState::Working, None, "fixing").await;
    let first = fx.store.get_run(first.id).await.unwrap();
    assert_eq!(first.state, RunState::Closed);
    assert_eq!(first.verdict.as_deref(), Some("abandoned"));
}

#[tokio::test]
async fn no_git_head_raises_needs_owner() {
    let fx = Fx::new().await;
    let plain = fx.dir.path().join("plain");
    fs::create_dir_all(&plain).unwrap();
    let work = fx.work_at(&plain).await;
    // the set itself applied; after_set must not fail
    assert_eq!(
        fx.set(&work, WorkerState::Review, None, "ready").await,
        ApplyResult::Applied
    );
    assert!(fx.review_runs().await.is_empty());
    let ev = fake_store::events(&fx.store).await;
    assert_eq!(ev.len(), 1, "{ev:?}");
    let line = format_line(&ev[0]);
    assert!(
        line.starts_with("NEEDS_OWNER T-1 review: no reviewer queued: "),
        "{line}"
    );
    assert_eq!(
        fx.store.get_run(work.id).await.unwrap().state,
        RunState::Review
    );
}

#[tokio::test]
async fn refused_exec_level_raises_needs_owner() {
    let fx = Fx::with(|c| c.exec = "ci".parse().unwrap()).await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    assert!(fx.review_runs().await.is_empty());
    let ev = fake_store::events(&fx.store).await;
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert!(
        format_line(&ev[0]).contains("looser"),
        "{}",
        format_line(&ev[0])
    );
}

#[tokio::test]
async fn review_brief_template_override() {
    let fx = Fx::with(|c| {
        c.templates.0.insert(
            "review_brief".into(),
            "CUSTOM {ticket} at {sha} {nope}".into(),
        );
    })
    .await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let brief = fs::read_to_string(PathBuf::from(&rv.run_dir).join("brief.md")).unwrap();
    assert_eq!(brief, format!("CUSTOM T-1 at {} {{nope}}", fx.head()));
}

struct FakeSampler(SystemSample);
impl Sampler for FakeSampler {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(self.0.clone())
    }
}

#[derive(Default)]
struct Rec(Mutex<Vec<RunId>>);
#[async_trait]
impl Spawner for Rec {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.0.lock().unwrap().push(run);
        Ok(())
    }
}

#[tokio::test]
async fn reviewer_takes_light_slot() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    // load at the cap: no local slot, light slots from memory only
    let s = SystemSample {
        free_gb: 7.5,
        load1: 7.5,
        ncpu: 8,
        disk_free_gb: 100.0,
        swap_used_gb: 0.0,
        pressure: Pressure::Normal,
        thermal: Thermal::Nominal,
        ..Default::default()
    };
    let cfg = fx.cfg.clone();
    let sp = Rec::default();
    pass_with(
        &*fx.store,
        &FakeSampler(s),
        &|_| cfg.clone(),
        fx.ctx.clock.as_ref(),
        &sp,
        &cfg.capacity,
        &RecentSpawns::default(),
        &fleet_orchestrator::remote::hostcache::NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(*sp.0.lock().unwrap(), vec![rv.id]);
}

fn work_ref() -> RunRef {
    RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    }
}

/// Work run in review with a started (running) reviewer.
async fn review_with_reviewer(fx: &Fx) -> (RunRow, RunRow) {
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    (work, rv)
}

#[tokio::test]
async fn say_to_review_run_abandons_the_reviewer() {
    let fx = Fx::new().await;
    let (work, rv) = review_with_reviewer(&fx).await;
    fs::write(fx.rex().join("screen.b1"), "out\n\u{276f} \n").unwrap();
    let out = ops::say(&fx.ctx, &work_ref(), "also fix X").await.unwrap();
    assert_eq!(out.outcome, ops::SayOutcome::Typed);
    assert_eq!(
        fx.store.get_run(work.id).await.unwrap().state,
        RunState::Running
    );
    let rv = fx.store.get_run(rv.id).await.unwrap();
    assert_eq!(rv.state, RunState::Closed);
    assert_eq!(rv.verdict.as_deref(), Some("abandoned"));
    // the next review is queued as a fresh reviewer
    fx.set(&work, WorkerState::Review, None, "again").await;
    let all = fx.review_runs().await;
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(all[1].state, RunState::Queued);
}

#[tokio::test]
async fn say_to_review_run_with_dead_worker_relaunches_it() {
    let fx = Fx::new().await;
    let (work, rv) = review_with_reviewer(&fx).await;
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    let out = ops::say(&fx.ctx, &work_ref(), "also fix X").await.unwrap();
    assert_eq!(out.outcome, ops::SayOutcome::InboxedRelaunched);
    assert_eq!(
        fx.store.get_run(work.id).await.unwrap().state,
        RunState::Running
    );
    assert_eq!(fx.store.latest_launch(work.id).await.unwrap().unwrap().n, 2);
    assert_eq!(
        fx.store.get_run(rv.id).await.unwrap().state,
        RunState::Closed
    );
}

#[tokio::test]
async fn failed_verdict_leaves_a_parked_worker_until_the_manager_says_what_to_fix() {
    use std::os::unix::fs::PermissionsExt;
    let fx = Fx::new().await;
    let (work, rv) = review_with_reviewer(&fx).await;
    let old = fx.store.latest_launch(work.id).await.unwrap().unwrap();
    let projects = fx.ctx.paths.claude_home.join("projects/-p");
    fs::create_dir_all(&projects).unwrap();
    fs::write(projects.join(format!("{}.jsonl", old.id)), "{}\n").unwrap();
    fx.store
        .set_program_status(work.id, Some("idle"), Some("review"), None)
        .await
        .unwrap();
    let ps = fx.rex().join("ps");
    fs::write(&ps, "#!/bin/sh\necho '1 0 0.0 01:00 claude'\n").unwrap();
    fs::set_permissions(&ps, fs::Permissions::from_mode(0o755)).unwrap();
    let open = [fx.store.get_run(work.id).await.unwrap()];
    let parked = fleet_orchestrator::park::park_one(&fx.ctx, &open, &ps).await;
    assert_eq!(parked.unwrap(), Some(work.id));

    fx.set(&rv, WorkerState::Done, Some(Verdict::Fail), "2 items")
        .await;
    let view = ops::get(&fx.ctx, &work_ref()).await.unwrap();
    assert!(view.parked && view.verdict == Some(Verdict::Fail));
    ops::say(&fx.ctx, &work_ref(), "fix the 2 items")
        .await
        .unwrap();
    let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap();
    let win = calls.lines().rfind(|l| l.contains("window new")).unwrap();
    assert!(win.contains(&format!("--resume {}", old.id)), "{win}");
    let now = fs::read_to_string(PathBuf::from(&work.run_dir).join("inbox.now.md")).unwrap();
    assert_eq!(now.matches("fix the 2 items").count(), 1, "{now}");
}

#[tokio::test]
async fn relaunch_replace_of_a_review_run_is_allowed() {
    let fx = Fx::new().await;
    let (work, _rv) = review_with_reviewer(&fx).await;
    let o = fleet_orchestrator::protocol::SpawnOverrides::default();
    assert!(
        ops::relaunch(&fx.ctx, &work_ref(), false, false, &o)
            .await
            .is_err()
    );
    ops::relaunch(&fx.ctx, &work_ref(), true, false, &o)
        .await
        .unwrap();
    assert_eq!(fx.store.latest_launch(work.id).await.unwrap().unwrap().n, 2);
}

#[tokio::test]
async fn close_cancels_a_queued_reviewer() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    assert_eq!(rv.state, RunState::Queued);
    ops::close(&fx.ctx, &work_ref(), Verdict::Unverified, None)
        .await
        .unwrap();
    let rv = fx.store.get_run(rv.id).await.unwrap();
    assert_eq!(rv.state, RunState::Closed);
    assert_eq!(rv.verdict.as_deref(), Some("abandoned"));
}

#[tokio::test]
async fn stop_cancels_a_running_reviewer() {
    let fx = Fx::new().await;
    let (_work, rv) = review_with_reviewer(&fx).await;
    ops::stop(&fx.ctx, &work_ref()).await.unwrap();
    let rv = fx.store.get_run(rv.id).await.unwrap();
    assert_eq!(rv.state, RunState::Closed);
    assert_eq!(rv.verdict.as_deref(), Some("abandoned"));
}

#[tokio::test]
async fn late_verdict_never_lands_on_a_closed_work_run() {
    let fx = Fx::new().await;
    let (work, rv) = review_with_reviewer(&fx).await;
    // a closed parent whose reviewer was not cancelled (daemon restart, old data)
    fx.store
        .transition(work.id, RunState::Closed, Cause::Stop, None)
        .await
        .unwrap();
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Stopped))
        .await
        .unwrap();
    review::on_reviewer_done(&fx.ctx, rv.id, Verdict::Pass, None)
        .await
        .unwrap();
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(w.verdict.as_deref(), Some("stopped"));
}

#[tokio::test]
async fn second_review_round_starts_without_old_verdict() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    fx.start(rv.id).await;
    fx.set(&rv, WorkerState::Done, Some(Verdict::Fail), "1 item")
        .await;
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(w.verdict.as_deref(), Some("fail"));
    assert!(w.review_sha.is_some());
    // changes asked: the worker goes back to work, round 1's verdict is gone
    fx.set(&work, WorkerState::Working, None, "fixing").await;
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(w.verdict, None);
    assert_eq!(w.review_sha, None);
    // back to review: no verdict until round 2 lands, so the dash sees it as pending
    fx.set(&work, WorkerState::Review, None, "ready again")
        .await;
    let w = fx.store.get_run(work.id).await.unwrap();
    assert_eq!((w.state, w.verdict), (RunState::Review, None));
}

#[tokio::test]
async fn worker_failed_raises_needs_owner() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    assert_eq!(
        fx.set(&work, WorkerState::Failed, None, "disk full").await,
        ApplyResult::Applied
    );
    let run = fx.store.get_run(work.id).await.unwrap();
    assert_eq!(run.state, RunState::Failed);
    assert_eq!(run.fail_kind.as_deref(), Some("worker_failed"));
    assert!(fx.review_runs().await.is_empty());
    // like failover_end, it files an owner decision item
    let items = fx
        .store
        .list_review_items(fleet_orchestrator::store::ReviewFilter {
            ticket: Some("T-1".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0].reason, "worker_failed");
    assert_eq!(items[0].run_id, Some(work.id));
    let ev = fake_store::events(&fx.store).await;
    let lines: Vec<String> = ev.iter().map(format_line).collect();
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("NEEDS_OWNER T-1 worker_failed: disk full")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn review_run_keeps_ticket_guard() {
    let fx = Fx::with(|c| c.guards.secrets_allow = vec!["op://Dev/demo".into()]).await;
    let work = fx.work().await;
    // the work run was narrowed by its ticket: ci exec, one secret, one more blocked command
    let rd = PathBuf::from(&work.run_dir);
    let mut g: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("guard.json")).unwrap()).unwrap();
    g["secrets_allow"] = serde_json::json!(["op://Dev/demo/token"]);
    g["exec"] = serde_json::json!("ci");
    g["block"]
        .as_array_mut()
        .unwrap()
        .push("make deploy".into());
    fs::write(rd.join("guard.json"), g.to_string()).unwrap();
    fx.store
        .update_run_params(
            work.id,
            fleet_orchestrator::store::RunParams {
                exec: Some(ExecLevel::Ci),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await;
    assert_eq!(rv.len(), 1);
    assert_eq!(rv[0].exec, ExecLevel::Ci, "never wider than the work run");
    let rg: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(PathBuf::from(&rv[0].run_dir).join("guard.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        rg["secrets_allow"],
        serde_json::json!(["op://Dev/demo/token"])
    );
    assert!(
        rg["block"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b == "make deploy")
    );
}

#[tokio::test]
async fn review_refused_without_work_guard() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fs::remove_file(PathBuf::from(&work.run_dir).join("guard.json")).unwrap();
    fx.set(&work, WorkerState::Review, None, "ready").await;
    assert!(fx.review_runs().await.is_empty());
    let ev = fake_store::events(&fx.store).await;
    assert!(
        ev.iter().any(|e| format_line(e).contains("no guard file")),
        "{ev:?}"
    );
}

/// The Claude transcript of a launch: one message, `used` = input, output, cache read, cache write.
fn write_transcript(fx: &Fx, session: &str, used: [u64; 4]) {
    let dir = fx.ctx.paths.claude_home.join("projects/-demo");
    assert!(dir.starts_with(fx.dir.path()), "never the real home");
    fs::create_dir_all(&dir).unwrap();
    let [i, o, r, w] = used;
    let line = serde_json::json!({"message": {"id": "m1", "usage": {
        "input_tokens": i, "output_tokens": o,
        "cache_read_input_tokens": r, "cache_creation_input_tokens": w,
    }}});
    fs::write(dir.join(format!("{session}.jsonl")), line.to_string()).unwrap();
}

/// T-1 in review with its reviewer running, whose transcript holds `USED`.
async fn reviewer_with_transcript(fx: &Fx) -> (RunRow, RunRow) {
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    let launch = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    assert!(launch.tokens.is_none(), "a Claude launch stores no usage");
    write_transcript(fx, &launch.id, USED);
    (work, rv)
}

const USED: [u64; 4] = [7, 11, 1, 2];

/// The one outcome and the launch of the reviewer hold `verdict` and the transcript's usage.
async fn assert_booked(fx: &Fx, rv: &RunRow, verdict: Verdict) {
    let outs = fx.store.list_outcomes(rv.id).await.unwrap();
    assert_eq!(outs.len(), 1, "one outcome per launch");
    assert_eq!(outs[0].verdict, Some(verdict));
    let used = |t: Option<fleet_orchestrator::store::Tokens>| {
        t.map(|t| [t.input, t.output, t.cache_read, t.cache_write])
    };
    assert_eq!(used(outs[0].tokens), Some(USED), "outcome tokens");
    let l = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    assert_eq!(used(l.tokens), Some(USED), "launch tokens");
}

#[tokio::test]
async fn reviewer_verdict_books_transcript_tokens() {
    for verdict in [Verdict::Pass, Verdict::Fail] {
        let fx = Fx::new().await;
        let (_, rv) = reviewer_with_transcript(&fx).await;
        fx.set(&rv, WorkerState::Done, Some(verdict), "read it")
            .await;
        assert_booked(&fx, &rv, verdict).await;
    }
}

#[tokio::test]
async fn abandoned_reviewer_books_transcript_tokens() {
    let fx = Fx::new().await;
    let (work, rv) = reviewer_with_transcript(&fx).await;
    fx.set(&work, WorkerState::Working, None, "fixing").await;
    assert_booked(&fx, &rv, Verdict::Abandoned).await;
}

#[tokio::test]
async fn replaced_failed_reviewer_is_booked() {
    let fx = Fx::new().await;
    let (work, rv) = reviewer_with_transcript(&fx).await;
    fx.store
        .transition(rv.id, RunState::Failed, Cause::Daemon, Some("boom".into()))
        .await
        .unwrap();
    review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a fresh reviewer");
    assert_booked(&fx, &rv, Verdict::Abandoned).await;
}

/// A reviewer closed before fleetd read transcripts: no tokens, and its transcript `used`.
async fn old_review(fx: &Fx, used: Option<[u64; 4]>) -> RunRow {
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review, None, "ready").await;
    let rv = fx.review_runs().await[0].clone();
    let rv = fx.start(rv.id).await;
    fx.set(&rv, WorkerState::Done, Some(Verdict::Pass), "read it")
        .await;
    let launch = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    assert!(launch.tokens.is_none(), "closed without a transcript");
    if let Some(used) = used {
        write_transcript(fx, &launch.id, used);
    }
    rv
}

async fn backfill(fx: &Fx, stopped: bool) {
    let (_tx, rx) = tokio::sync::watch::channel(stopped);
    review::backfill_tokens(&fx.ctx, &rx).await.unwrap();
}

/// The launch and outcome tokens of the reviewer.
async fn booked(fx: &Fx, rv: &RunRow) -> [Option<[u64; 4]>; 2] {
    let used = |t: Option<fleet_orchestrator::store::Tokens>| {
        t.map(|t| [t.input, t.output, t.cache_read, t.cache_write])
    };
    let l = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    let outs = fx.store.list_outcomes(rv.id).await.unwrap();
    assert_eq!(outs.len(), 1);
    [used(l.tokens), used(outs[0].tokens)]
}

#[tokio::test]
async fn backfill_books_launch_and_outcome() {
    let fx = Fx::new().await;
    let rv = old_review(&fx, Some(USED)).await;
    backfill(&fx, false).await;
    assert_eq!(booked(&fx, &rv).await, [Some(USED); 2]);
}

#[tokio::test]
async fn backfill_runs_once() {
    let fx = Fx::new().await;
    let rv = old_review(&fx, None).await;
    backfill(&fx, false).await;
    assert_eq!(booked(&fx, &rv).await, [None; 2], "missing transcript");
    // a second start does not read it again
    let l = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    write_transcript(&fx, &l.id, USED);
    backfill(&fx, false).await;
    assert_eq!(booked(&fx, &rv).await, [None; 2]);
}

#[tokio::test]
async fn backfill_never_lowers_booked_tokens() {
    let fx = Fx::new().await;
    let (_, rv) = reviewer_with_transcript(&fx).await;
    fx.set(&rv, WorkerState::Done, Some(Verdict::Pass), "read it")
        .await;
    let l = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    write_transcript(&fx, &l.id, [1, 1, 0, 0]);
    backfill(&fx, false).await;
    assert_eq!(booked(&fx, &rv).await, [Some(USED); 2]);
}

#[tokio::test]
async fn backfill_stops_on_shutdown_and_resumes_on_the_next_start() {
    let fx = Fx::new().await;
    let rv = old_review(&fx, Some(USED)).await;
    backfill(&fx, true).await;
    assert_eq!(booked(&fx, &rv).await, [None; 2]);
    backfill(&fx, false).await;
    assert_eq!(booked(&fx, &rv).await, [Some(USED); 2]);
}
