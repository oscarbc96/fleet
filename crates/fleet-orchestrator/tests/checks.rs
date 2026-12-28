mod fake_store;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::checks::{self, Checker};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, Merge};
use fleet_orchestrator::events::format_line;
use fleet_orchestrator::forge::{
    CheckRun, CheckState, FakeForge, PrInfo, RepoRef, Review, summarize,
};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{SetParams, SpawnParams, WorktreeReq};
use fleet_orchestrator::review;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{RunState, WorkerState};
use fleet_orchestrator::store::{ApplyResult, RunFilter, RunId, RunRow, SpoolOp, Store, Verdict};
use tempfile::TempDir;

const REPORT: &str = "Result: ok\n- `cargo test` -> pass\n";

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<fleet_orchestrator::store::turso::TursoStore>,
    project: Project,
    cfg: Config,
    clock: Arc<FakeClock>,
    notifier: Arc<RecordingNotifier>,
    forge: FakeForge,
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

fn cr(id: u64, name: &str, status: &str, conclusion: Option<&str>) -> CheckRun {
    CheckRun {
        id,
        name: name.into(),
        state: CheckRun::classify(status, conclusion),
        conclusion: conclusion.map(str::to_owned),
        job_id: Some(id),
        workflow_run_id: Some(1000 + id),
    }
}

impl Fx {
    async fn new() -> Fx {
        Fx::with("git@github.com:demo/side.git", |_| {}).await
    }

    async fn with(origin: &str, edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let root = t.join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        git(&root, &["init", "-q", "-b", "main"]);
        fs::write(root.join("f.txt"), "x\n").unwrap();
        git(&root, &["add", "f.txt"]);
        git(&root, &["commit", "-q", "-m", "init"]);
        git(&root, &["checkout", "-q", "-b", "fleet/T-1"]);
        git(&root, &["remote", "add", "origin", origin]);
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
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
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
        Fx {
            dir,
            ctx,
            store,
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
            clock,
            notifier,
            forge: FakeForge::new(),
        }
    }

    fn rex(&self) -> PathBuf {
        self.dir.path().join("rex")
    }

    fn windows(&self) -> usize {
        fs::read_to_string(self.rex().join("calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }

    fn sent(&self) -> String {
        fs::read_to_string(self.rex().join("sent.log")).unwrap_or_default()
    }

    fn head(&self) -> String {
        git(&self.project.root, &["rev-parse", "HEAD"])
    }

    fn pr(&self, sha: &str) {
        self.forge.set_pr(Some(PrInfo {
            number: 7,
            head_sha: sha.into(),
            base: "main".into(),
            merged: false,
            open: true,
        }));
    }

    async fn start(&self, id: RunId) -> RunRow {
        if let Some(t) = spawn::start(&self.ctx, id).await.unwrap() {
            t.await.unwrap();
        }
        self.store.get_run(id).await.unwrap()
    }

    async fn work(&self) -> RunRow {
        self.work_in(None).await
    }

    /// T-1 started in the project root, or in its own worktree on `branch`.
    async fn work_in(&self, branch: Option<&str>) -> RunRow {
        self.work_on("T-1", branch).await
    }

    async fn work_on(&self, ticket: &str, branch: Option<&str>) -> RunRow {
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
            goal: None,
            worktree: branch.map(|b| WorktreeReq {
                branch: b.into(),
                base: Some("main".into()),
            }),
            cwd: match branch {
                Some(_) => None,
                None => Some(self.project.root.display().to_string()),
            },
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        };
        let run = spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &p)
            .await
            .unwrap();
        self.start(run.id).await
    }

    async fn set(&self, run: &RunRow, state: WorkerState) {
        let rd = PathBuf::from(&run.run_dir);
        fs::write(rd.join("report.md"), REPORT).unwrap();
        let meta: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(rd.join("meta.json")).unwrap()).unwrap();
        let p = SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: meta["launch_id"].as_str().unwrap().into(),
            state,
            note: Some("x".into()),
            verdict: None,
            entry: uuid::Uuid::new_v4().to_string(),
        };
        let was = self.store.get_run(run.id).await.unwrap().state;
        let r = self
            .store
            .apply_spool_once(&p.entry, SpoolOp::Set(p.clone()))
            .await
            .unwrap();
        assert_eq!(r, ApplyResult::Applied);
        review::after_set(&self.ctx, &self.cfg, &p, was)
            .await
            .unwrap();
    }

    async fn tick(&self) -> checks::TickReport {
        checks::tick(&self.ctx, &self.forge).await.unwrap()
    }

    /// One pass of the daemon's runner. Only for a config that reaches no forge: checks off or
    /// [`no_forge`].
    async fn pass(&self) {
        checks::Runner::new().run_once(&self.ctx).await;
    }

    async fn run(&self, id: RunId) -> RunRow {
        self.store.get_run(id).await.unwrap()
    }

    async fn events(&self, kind: &str) -> Vec<String> {
        fake_store::all_events(&self.store)
            .await
            .iter()
            .filter(|e| e.kind == kind)
            .map(format_line)
            .collect()
    }

    async fn n_events(&self) -> usize {
        fake_store::all_events(&self.store).await.len()
    }

    /// A passed review of the current HEAD.
    async fn passed(&self, run: &RunRow) {
        self.store
            .set_run_verdict(run.id, Some(Verdict::Pass))
            .await
            .unwrap();
        self.store
            .set_review_sha(run.id, Some(&self.head()))
            .await
            .unwrap();
    }

    async fn review_runs(&self) -> Vec<RunRow> {
        self.store
            .list_runs(RunFilter {
                kind: Some(RunKind::Review),
                ..Default::default()
            })
            .await
            .unwrap()
    }
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

#[test]
fn summarize_table() {
    use CheckState::*;
    let ok = cr(1, "build", "completed", Some("success"));
    let neutral = cr(2, "lint", "completed", Some("neutral"));
    let skipped = cr(3, "docs", "completed", Some("skipped"));
    let red = cr(4, "test", "completed", Some("failure"));
    let action = cr(5, "gate", "completed", Some("action_required"));
    let pend = cr(6, "slow", "in_progress", None);
    let null = cr(7, "queued", "completed", None);
    let timed = cr(8, "tm", "completed", Some("timed_out"));
    let canc = cr(9, "cn", "completed", Some("cancelled"));
    let none: Vec<String> = vec![];
    assert_eq!(
        summarize(&[ok.clone(), neutral, skipped], None, &none),
        Green
    );
    assert_eq!(summarize(&[ok.clone(), red.clone()], None, &none), Red);
    assert_eq!(summarize(&[ok.clone(), action], None, &none), Red);
    assert_eq!(summarize(&[ok.clone(), pend.clone()], None, &none), Pending);
    assert_eq!(summarize(&[ok.clone(), null], None, &none), Pending);
    // red beats pending
    assert_eq!(summarize(&[red.clone(), pend], None, &none), Red);
    // infrastructure failures: cancelled summary
    assert_eq!(
        summarize(&[ok.clone(), timed.clone()], None, &none),
        Cancelled
    );
    assert_eq!(summarize(&[canc, timed], None, &none), Cancelled);
    // no checks yet is pending
    assert_eq!(summarize(&[], None, &none), Pending);
    // required Some: extra red optional check does not count, None counts it
    let req = names(&["build"]);
    assert_eq!(
        summarize(&[ok.clone(), red.clone()], Some(&req), &none),
        Green
    );
    assert_eq!(summarize(&[ok.clone(), red.clone()], None, &none), Red);
    // a required name with no run yet is pending
    assert_eq!(
        summarize(std::slice::from_ref(&red), Some(&req), &none),
        Pending
    );
    // ignored red check
    assert_eq!(
        summarize(&[ok.clone(), red.clone()], None, &names(&["test"])),
        Green
    );
    // protection with an empty required list says nothing: every check counts
    assert_eq!(summarize(&[], Some(&[]), &none), Pending);
    assert_eq!(summarize(&[ok.clone(), red.clone()], Some(&[]), &none), Red);
    // a required check is never ignored
    assert_eq!(
        summarize(&[red], Some(&names(&["test"])), &names(&["test"])),
        Red
    );
}

#[test]
fn repo_ref_from_remote() {
    let r = RepoRef::from_remote("git@github.com:demo/side.git").unwrap();
    assert_eq!((r.owner.as_str(), r.name.as_str()), ("demo", "side"));
    assert!(RepoRef::from_remote("https://github.com/demo/side").is_some());
    assert!(RepoRef::from_remote("https://example.com/demo/side.git").is_none());
}

#[tokio::test]
async fn non_github_remote_not_watched() {
    let fx = Fx::with("https://example.com/demo/side.git", |_| {}).await;
    fx.work().await;
    fx.pr("abc");
    let rep = fx.tick().await;
    assert_eq!(rep.watched, 0);
    assert!(fx.forge.calls().is_empty());
}

#[tokio::test]
async fn red_infra_reruns_once() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(11, "build", "completed", Some("timed_out"))]);
    let rep = fx.tick().await;
    assert_eq!(rep.reruns, 1);
    assert_eq!(fx.forge.count("rerun_failed"), 1);
    assert_eq!(fx.events("CI_RERUN").await.len(), 1);
    assert_eq!(fx.run(work.id).await.fix_rounds, 0);
    // still timed out on the same sha: no second rerun, a fix round starts
    let rep = fx.tick().await;
    assert_eq!((rep.reruns, rep.fixes), (0, 1));
    assert_eq!(fx.forge.count("rerun_failed"), 1);
    assert_eq!(fx.run(work.id).await.fix_rounds, 1);
}

#[tokio::test]
async fn red_running_says_with_log() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "error[E0308]: mismatched types\n");
    let rep = fx.tick().await;
    assert_eq!(rep.fixes, 1);
    let md = fs::read_to_string(PathBuf::from(&work.run_dir).join("ci-failure.md")).unwrap();
    assert!(md.contains("# test"), "{md}");
    assert!(md.contains("error[E0308]: mismatched types"), "{md}");
    assert!(fx.sent().contains("ci-failure.md"), "{}", fx.sent());
    let run = fx.run(work.id).await;
    assert_eq!(run.fix_rounds, 1);
    assert_eq!(run.checks.as_deref(), Some("red"));
    assert_eq!(run.pr, Some(7));
    assert_eq!(fx.events("CI_FIX").await.len(), 1);
    assert_eq!(fx.events("CI_RED").await.len(), 1);
    // the same sha again: no second round, no second CI_RED
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.fix_rounds, 1);
    assert_eq!(fx.events("CI_RED").await.len(), 1);
    // the tab label carries the suffix
    let label = fs::read_to_string(fx.rex().join("labels/w1")).unwrap();
    assert!(label.ends_with(" ci:red"), "{label}");
}

#[tokio::test]
async fn red_in_review_relaunches() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    let rv = fx.review_runs().await[0].clone();
    fx.start(rv.id).await;
    assert_eq!(fx.windows(), 2);
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    fx.tick().await;
    let rv = fx.run(rv.id).await;
    assert_eq!(rv.state, RunState::Closed);
    assert_eq!(rv.verdict.as_deref(), Some("abandoned"));
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
    assert_eq!(fx.windows(), 3);
    // the relaunch moved the inbox into the new launch's `inbox.now.md`
    let now = fs::read_to_string(PathBuf::from(&work.run_dir).join("inbox.now.md")).unwrap();
    assert!(now.contains("ci-failure.md"), "{now}");
}

/// An inbox pass while the reviewer tab closes, before the relaunch, leaves the note to it.
#[tokio::test]
async fn an_inbox_pass_before_the_relaunch_leaves_the_ci_note_to_it() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    let rv = fx.review_runs().await[0].clone();
    fx.start(rv.id).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    // the old worker is idle at an empty prompt
    fs::create_dir_all(fx.rex().join("status")).unwrap();
    let status = r#"{"records":[{"state":"done"}]}"#;
    fs::write(fx.rex().join("status/b1.json"), status).unwrap();
    let hold = fx.rex().join("hold.session.close_window");
    fs::write(&hold, "").unwrap();
    let pass = async {
        let held = fx.rex().join("held.session.close_window");
        while !held.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        fs::remove_file(&hold).unwrap();
    };
    tokio::join!(fx.tick(), pass);
    let now = fs::read_to_string(PathBuf::from(&work.run_dir).join("inbox.now.md")).unwrap();
    assert_eq!(now.matches("then set review again").count(), 1, "{now}");
    assert_eq!(now.matches("see ").count(), 1, "{now}");
}

#[tokio::test]
async fn red_check_wakes_a_parked_worker() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    let old = fx.store.latest_launch(work.id).await.unwrap().unwrap();
    let projects = fx.ctx.paths.claude_home.join("projects/-p");
    fs::create_dir_all(&projects).unwrap();
    fs::write(projects.join(format!("{}.jsonl", old.id)), "{}\n").unwrap();
    fx.set(&work, WorkerState::Review).await;
    park(&fx, &work).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
    let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap();
    let win = calls.lines().rfind(|l| l.contains("window new")).unwrap();
    assert!(win.contains(&format!("--resume {}", old.id)), "{win}");
    let now = fs::read_to_string(PathBuf::from(&work.run_dir).join("inbox.now.md")).unwrap();
    // the pointer to the log and the request to fix it are two notes, as for any red check
    assert_eq!(now.matches("then set review again").count(), 1, "{now}");
    assert_eq!(now.matches("see ").count(), 1, "{now}");
}

/// Make the work run's tab busy or idle.
async fn busy(fx: &Fx, run: &RunRow, on: bool) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let dir = fx.rex().join("status");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join(format!("{}.json", l.block_id.unwrap()));
    if on {
        fs::write(file, r#"{"records":[{"state":"working"}]}"#).unwrap();
    } else {
        let _ = fs::remove_file(file);
    }
}

fn run_ref() -> fleet_orchestrator::protocol::RunRef {
    fleet_orchestrator::protocol::RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    }
}

fn kept(run: &RunRow) -> String {
    fs::read_to_string(PathBuf::from(&run.run_dir).join("inbox.md")).unwrap_or_default()
}

/// A busy worker on red CI, sha `s1`: the note waits in its inbox.
async fn red_while_busy() -> (Fx, RunRow) {
    let fx = Fx::new().await;
    let work = fx.work().await;
    busy(&fx, &work, true).await;
    fx.pr("s1");
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    fx.tick().await;
    assert!(kept(&work).contains("CI is red on"), "{}", kept(&work));
    (fx, work)
}

#[tokio::test]
async fn a_red_note_is_written_once_while_the_worker_is_busy() {
    let (fx, work) = red_while_busy().await;
    for _ in 0..3 {
        fx.tick().await;
    }
    let inbox = kept(&work);
    assert_eq!(inbox.matches("CI is red on s1: see ").count(), 1, "{inbox}");
    assert_eq!(inbox.matches("then set review again").count(), 1, "{inbox}");
    busy(&fx, &work, false).await;
    fx.tick().await;
    fx.tick().await;
    assert_eq!(
        fx.sent().matches("then set review again").count(),
        1,
        "{}",
        fx.sent()
    );
    assert!(kept(&work).is_empty(), "{}", kept(&work));
}

#[tokio::test]
async fn a_red_note_goes_when_the_sha_changes() {
    let (fx, work) = red_while_busy().await;
    fx.pr("s2");
    fx.forge
        .set_checks(vec![cr(13, "test", "in_progress", None)]);
    fx.tick().await;
    assert!(kept(&work).trim().is_empty(), "{}", kept(&work));
}

#[tokio::test]
async fn a_red_note_goes_when_ci_goes_green() {
    let (fx, work) = red_while_busy().await;
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("success"))]);
    fx.tick().await;
    assert!(kept(&work).trim().is_empty(), "{}", kept(&work));
}

#[tokio::test]
async fn a_red_note_goes_when_the_run_enters_review() {
    let (fx, work) = red_while_busy().await;
    fx.set(&work, WorkerState::Review).await;
    assert!(kept(&work).trim().is_empty(), "{}", kept(&work));
}

/// The note the worker never took is dropped on review: the same red sha is told again through
/// the normal path, and the round it had is not spent twice.
#[tokio::test]
async fn a_red_note_dropped_on_review_is_told_again_for_one_round() {
    let (fx, work) = red_while_busy().await;
    fx.set(&work, WorkerState::Review).await;
    fx.tick().await;
    fx.tick().await;
    let run = fx.run(work.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.fix_rounds, 1);
    let now = fs::read_to_string(PathBuf::from(&run.run_dir).join("inbox.now.md")).unwrap();
    assert!(now.contains("CI is red on s1"), "{now}");
}

/// The round was the last one allowed: the run is still told.
#[tokio::test]
async fn a_dropped_red_note_of_the_last_round_is_still_told() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| c.checks.fix_max = 1).await;
    let work = fx.work().await;
    busy(&fx, &work, true).await;
    fx.pr("s1");
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    fx.tick().await;
    fx.set(&work, WorkerState::Review).await;
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
    assert_eq!(fx.run(work.id).await.fix_rounds, 1);
    assert!(fx.events("NEEDS_OWNER").await.is_empty());
}

/// A note that a say delivered is not typed again by the retry, and a review after it stands.
#[tokio::test]
async fn a_red_note_a_say_delivered_is_not_told_again() {
    let (fx, work) = red_while_busy().await;
    busy(&fx, &work, false).await;
    fleet_orchestrator::ops::say(&fx.ctx, &run_ref(), "owner words")
        .await
        .unwrap();
    fx.tick().await;
    fx.tick().await;
    let sent = fx.sent();
    assert_eq!(sent.matches("then set review again").count(), 1, "{sent}");
    fx.set(&work, WorkerState::Review).await;
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.state, RunState::Review);
}

#[tokio::test]
async fn a_run_without_a_note_is_not_locked_for_it() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr("s1");
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("success"))]);
    fx.tick().await;
    let lock = fx.ctx.run_locks.lock_for(work.id);
    let _held = lock.lock().await;
    tokio::time::timeout(Duration::from_secs(5), fx.tick())
        .await
        .expect("the tick waited for the run lock");
}

/// Park the idle worker, as the queue pass does.
async fn park(fx: &Fx, work: &RunRow) {
    use std::os::unix::fs::PermissionsExt;
    fx.store
        .set_program_status(work.id, Some("idle"), Some("review"), None)
        .await
        .unwrap();
    let ps = fx.rex().join("ps");
    fs::write(&ps, "#!/bin/sh\necho '1 0 0.0 01:00 claude'\n").unwrap();
    fs::set_permissions(&ps, fs::Permissions::from_mode(0o755)).unwrap();
    let open = [fx.run(work.id).await];
    let parked = fleet_orchestrator::park::park_one(&fx.ctx, &open, &ps).await;
    assert_eq!(parked.unwrap(), Some(work.id));
}

#[tokio::test]
async fn fix_cap_raises_needs_owner_once() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    for sha in ["s1", "s2", "s3"] {
        fx.pr(sha);
        fx.tick().await;
    }
    assert_eq!(fx.run(work.id).await.fix_rounds, 3);
    fx.pr("s4");
    fx.tick().await;
    fx.tick().await;
    fx.pr("s5");
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.fix_rounds, 3);
    let ev = fx.events("NEEDS_OWNER").await;
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert!(ev[0].contains("CI red after 3 fix rounds: test"), "{ev:?}");
    assert_eq!(fx.notifier.0.lock().unwrap().len(), 1);
    assert_eq!(fx.events("CI_FIX").await.len(), 3);
}

#[tokio::test]
async fn log_is_redacted() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    let token = format!("ghp_{}", "a1B2".repeat(9));
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge
        .set_log(12, &format!("pushing with {token} failed"));
    fx.tick().await;
    let md = fs::read_to_string(PathBuf::from(&work.run_dir).join("ci-failure.md")).unwrap();
    assert!(!md.contains(&token), "{md}");
    assert!(md.contains("pushing with"), "{md}");
}

#[tokio::test]
async fn green_pass_never_merge_adds_review_item() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    fx.tick().await;
    fx.tick().await;
    let items = fx
        .store
        .list_review_items(Default::default())
        .await
        .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].note, "ready to merge: PR #7");
    assert_eq!(items[0].reason, "ready_to_merge");
    assert_eq!(
        items[0].kind,
        fleet_orchestrator::store::ReviewKind::Decision
    );
    assert_eq!(items[0].url, "https://github.com/demo/side/pull/7");
    assert_eq!(fx.forge.count("merge"), 0);
    assert_eq!(fx.run(work.id).await.state, RunState::Review);
    assert_eq!(fx.events("CI_GREEN").await.len(), 1);
}

#[tokio::test]
async fn green_pass_on_green_merges() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| c.merge = Merge::OnGreen).await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.passed(&work).await;
    let head = fx.head();
    fx.pr(&head);
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    let rep = fx.tick().await;
    assert_eq!(rep.merged, 1);
    assert_eq!(
        fx.forge
            .calls()
            .iter()
            .filter(|c| c.starts_with("merge"))
            .count(),
        1
    );
    assert!(
        fx.forge
            .calls()
            .contains(&format!("merge demo/side 7 {head}")),
        "{:?}",
        fx.forge.calls()
    );
    assert_eq!(fx.events("MERGED").await.len(), 1);
    let run = fx.run(work.id).await;
    assert_eq!(run.state, RunState::Closed);
    assert_eq!(run.verdict.as_deref(), Some("pass"));
    assert!(run.merged_at.is_some());
    // a closed run is not watched again
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 1);
}

#[tokio::test]
async fn running_run_with_stale_pass_is_left_alone() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| c.merge = Merge::OnGreen).await;
    let work = fx.work().await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 0);
    assert!(
        fx.store
            .list_review_items(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
}

#[tokio::test]
async fn no_merge_on_pending_or_stale_verdict() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| c.merge = Merge::OnGreen).await;
    let work = fx.work().await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "in_progress", None)]);
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 0);
    // green, but the verdict covers another sha
    fx.store
        .set_review_sha(work.id, Some("0000000"))
        .await
        .unwrap();
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 0);
    // green, right sha, but no pass verdict
    fx.store
        .set_review_sha(work.id, Some(&fx.head()))
        .await
        .unwrap();
    fx.store.set_run_verdict(work.id, None).await.unwrap();
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 0);
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
}

#[tokio::test]
async fn forge_error_changes_nothing() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_failing(true);
    let before = fx.n_events().await;
    let rep = fx.tick().await;
    assert_eq!(rep.fixes, 0);
    let run = fx.run(work.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!((run.fix_rounds, run.ci_reruns), (0, 0));
    assert_eq!(run.checks, None);
    assert_eq!(fx.n_events().await, before);
    assert!(fx.sent().is_empty());
}

#[tokio::test]
async fn only_a_typed_401_flags_a_stale_token() {
    let fx = Fx::new().await;
    fx.work().await;
    fx.pr(&fx.head());
    fx.forge.set_failing(true);
    assert!(!fx.tick().await.auth_failed);
    fx.forge.set_failing(false);
    fx.forge.set_unauthorized(true);
    assert!(fx.tick().await.auth_failed);
}

fn commit_lines(fx: &Fx, n: usize) {
    let body: String = (0..n).map(|i| format!("line {i}\n")).collect();
    fs::write(fx.project.root.join("fix.txt"), body).unwrap();
    git(&fx.project.root, &["add", "fix.txt"]);
    git(&fx.project.root, &["commit", "-q", "-m", "fix"]);
}

#[tokio::test]
async fn carry_over_small_fix() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.passed(&work).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(&fx, 5);
    git(
        &fx.project.root,
        &["update-ref", "refs/remotes/origin/fleet/T-1", "HEAD"],
    );
    fx.set(&work, WorkerState::Review).await;
    assert!(fx.review_runs().await.is_empty());
    assert_eq!(fx.windows(), 1);
    let ev = fx.events("REVIEW_DONE").await;
    assert!(
        ev.iter()
            .any(|l| l.starts_with("REVIEW_DONE T-1 pass carried over (5 lines)")),
        "{ev:?}"
    );
    let run = fx.run(work.id).await;
    assert_eq!(run.verdict.as_deref(), Some("pass"));
    assert_eq!(run.review_sha.as_deref(), Some(fx.head().as_str()));
}

#[tokio::test]
async fn carry_over_large_fix_spawns_reviewer() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.passed(&work).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(&fx, 30);
    git(
        &fx.project.root,
        &["update-ref", "refs/remotes/origin/fleet/T-1", "HEAD"],
    );
    fx.set(&work, WorkerState::Review).await;
    assert_eq!(fx.review_runs().await.len(), 1);
    assert!(fx.events("REVIEW_DONE").await.is_empty());
}

#[tokio::test]
async fn carry_over_waits_for_push() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.passed(&work).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(&fx, 4);
    // not pushed: no reviewer, no carry over yet
    fx.set(&work, WorkerState::Review).await;
    assert!(fx.review_runs().await.is_empty());
    assert!(fx.events("REVIEW_DONE").await.is_empty());
    // the PR head reaches HEAD: the tick finishes the carry over
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "in_progress", None)]);
    fx.tick().await;
    let ev = fx.events("REVIEW_DONE").await;
    assert!(
        ev.iter().any(|l| l.contains("pass carried over (4 lines)")),
        "{ev:?}"
    );
    assert!(fx.review_runs().await.is_empty());
    assert_eq!(
        fx.run(work.id).await.review_sha.as_deref(),
        Some(fx.head().as_str())
    );
}

#[tokio::test]
async fn poll_interval_respected() {
    let fx = Fx::new().await;
    fx.work().await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "in_progress", None)]);
    let checker = Checker::new();
    checker.tick(&fx.ctx, &fx.forge).await.unwrap();
    fx.clock.advance(Duration::from_secs(10));
    checker.tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.forge.count("checks"), 1);
    fx.clock.advance(Duration::from_secs(60));
    checker.tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.forge.count("checks"), 2);
}

#[tokio::test]
async fn merged_pr_found_open_is_not_closed_by_daemon() {
    // F53: a PR merged by someone else is not a merge this daemon made
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    fx.tick().await;
    assert_eq!(fx.run(work.id).await.state, RunState::Running);
    assert_eq!(fx.forge.count("checks"), 0);
}

#[tokio::test]
async fn refused_merge_raises_one_owner_item_and_stops_retrying() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| c.merge = Merge::OnGreen).await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    fx.forge
        .set_merge_refused(Some("github merge: 405 not mergeable"));
    fx.tick().await;
    fx.clock.advance(Duration::from_secs(120));
    fx.tick().await;
    assert_eq!(fx.forge.count("merge"), 1, "no retry on the same sha");
    let ev = fx.events("NEEDS_OWNER").await;
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert!(ev[0].contains("cannot be merged"), "{ev:?}");
    assert_eq!(fx.run(work.id).await.state, RunState::Review);
}

fn side_repo() -> RepoRef {
    RepoRef::from_remote("git@github.com:demo/side.git").unwrap()
}

fn review_of(id: u64, user: &str, state: fleet_orchestrator::forge::ReviewState) -> Review {
    Review {
        id,
        user: user.into(),
        user_is_bot: false,
        state,
        body: String::new(),
        commit_id: "abc".into(),
        submitted_at: Some(jiff::Timestamp::from_second(1_577_836_800 + id as i64).unwrap()),
        url: String::new(),
    }
}

/// A passed review, green CI, `merge = on_green` and `approvals` needed.
async fn ready_for_merge(approvals: u32) -> (Fx, RunRow) {
    let fx = Fx::with("git@github.com:demo/side.git", |c| {
        c.merge = Merge::OnGreen;
        c.pr.approvals = approvals;
    })
    .await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge.set_viewer("fleet-bot");
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    (fx, work)
}

#[tokio::test]
async fn on_green_waits_for_approval() {
    use fleet_orchestrator::forge::ReviewState::*;
    let (fx, work) = ready_for_merge(1).await;
    assert_eq!(fx.tick().await.merged, 0);
    assert_eq!(fx.forge.count("merge"), 0);
    assert_eq!(fx.run(work.id).await.approvals, 0);
    fx.forge
        .set_reviews(&side_repo(), 7, vec![review_of(1, "alice", Approved)]);
    assert_eq!(fx.tick().await.merged, 1);
    assert_eq!(fx.run(work.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn latest_review_per_user_wins() {
    use fleet_orchestrator::forge::ReviewState::*;
    let (fx, _) = ready_for_merge(1).await;
    fx.forge.set_reviews(
        &side_repo(),
        7,
        vec![
            review_of(1, "alice", Approved),
            review_of(2, "alice", ChangesRequested),
        ],
    );
    assert_eq!(fx.tick().await.merged, 0);
    fx.forge.set_reviews(
        &side_repo(),
        7,
        vec![
            review_of(1, "alice", Approved),
            review_of(2, "alice", ChangesRequested),
            review_of(3, "alice", Approved),
        ],
    );
    assert_eq!(fx.tick().await.merged, 1);
}

#[tokio::test]
async fn comment_after_approval_keeps_it() {
    use fleet_orchestrator::forge::ReviewState::*;
    let (fx, _) = ready_for_merge(1).await;
    fx.forge.set_reviews(
        &side_repo(),
        7,
        vec![
            review_of(1, "alice", Approved),
            review_of(2, "alice", Commented),
        ],
    );
    assert_eq!(fx.tick().await.merged, 1);
}

#[tokio::test]
async fn dismissed_approval_blocks() {
    use fleet_orchestrator::forge::ReviewState::*;
    let (fx, _) = ready_for_merge(1).await;
    fx.forge.set_reviews(
        &side_repo(),
        7,
        vec![
            review_of(1, "alice", Approved),
            review_of(2, "alice", Dismissed),
        ],
    );
    assert_eq!(fx.tick().await.merged, 0);
    assert_eq!(fx.forge.count("merge"), 0);
}

#[tokio::test]
async fn fresh_change_request_blocks_same_tick() {
    use fleet_orchestrator::forge::ReviewState::*;
    let (fx, work) = ready_for_merge(0).await;
    fx.forge
        .set_reviews(&side_repo(), 7, vec![review_of(1, "bob", ChangesRequested)]);
    assert_eq!(fx.tick().await.merged, 0);
    assert_eq!(fx.forge.count("merge"), 0);
    assert!(fx.run(work.id).await.changes_requested);
}

#[tokio::test]
async fn merge_skipped_when_reviews_unreadable() {
    let (fx, work) = ready_for_merge(0).await;
    fx.forge.fail_reviews(
        &side_repo(),
        7,
        fleet_orchestrator::Error::Other("boom".into()),
    );
    assert_eq!(fx.tick().await.merged, 0);
    assert_eq!(fx.forge.count("merge"), 0);
    assert!(fx.events("NEEDS_OWNER").await.is_empty());
    // a rate limit is quiet too
    fx.forge.fail_reviews(
        &side_repo(),
        7,
        fleet_orchestrator::Error::RateLimited { until: 1 },
    );
    assert_eq!(fx.tick().await.merged, 0);
    assert!(fx.events("NEEDS_OWNER").await.is_empty());
    fx.forge.clear_fail_reviews(&side_repo(), 7);
    assert_eq!(fx.tick().await.merged, 1);
    assert_eq!(fx.run(work.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn approvals_zero_keeps_m4_behaviour() {
    let (fx, _) = ready_for_merge(0).await;
    assert_eq!(fx.tick().await.merged, 1);
}

#[tokio::test]
async fn merge_skipped_when_comments_unreadable() {
    let (fx, work) = ready_for_merge(0).await;
    fx.forge
        .fail_notes(Some(fleet_orchestrator::Error::Other("bad page".into())));
    for _ in 0..5 {
        assert_eq!(fx.tick().await.merged, 0);
    }
    assert_eq!(fx.forge.count("merge"), 0);
    // one owner alert after three failed polls, never more
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    // a rate limit skips the merge too, quietly
    fx.forge
        .fail_notes(Some(fleet_orchestrator::Error::RateLimited { until: 1 }));
    assert_eq!(fx.tick().await.merged, 0);
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    fx.forge.fail_notes(None);
    assert_eq!(fx.tick().await.merged, 1);
    assert_eq!(fx.run(work.id).await.state, RunState::Closed);
}

#[tokio::test]
async fn no_merge_after_fix_cap_with_new_trusted_comment() {
    let fx = Fx::with("git@github.com:demo/side.git", |c| {
        c.merge = Merge::OnGreen;
        c.pr.trusted = vec!["alice".into()];
        c.pr.fix_max = 0;
    })
    .await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.passed(&work).await;
    fx.pr(&fx.head());
    fx.forge.set_viewer("fleet-bot");
    fx.forge
        .set_checks(vec![cr(1, "build", "completed", Some("success"))]);
    fx.forge.push_note(
        &side_repo(),
        7,
        fleet_orchestrator::forge::PrNote {
            id: 1,
            kind: fleet_orchestrator::forge::NoteKind::IssueComment,
            user: "alice".into(),
            user_is_bot: false,
            body: "please fix".into(),
            created_at: jiff::Timestamp::from_second(1_577_836_810).unwrap(),
            url: "https://github.com/demo/side/pull/7#c1".into(),
            commit_id: None,
            path: None,
            line: None,
        },
    );
    for _ in 0..3 {
        assert_eq!(fx.tick().await.merged, 0);
    }
    assert_eq!(fx.forge.count("merge"), 0);
    // the held comment is pending and has a pr_comment item pointing at it
    let held = fx
        .store
        .pr_comments(work.id, Some("pending"))
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    let items: Vec<_> = fx
        .store
        .list_review_items(Default::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|i| i.reason == "pr_comment")
        .collect();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].url, "https://github.com/demo/side/pull/7#c1");
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    assert_eq!(fx.run(work.id).await.state, RunState::Review);
}

/// The worktree of T-1 now holds another ticket's branch, whose PR is red. That PR is not
/// T-1's: nothing is recorded on T-1, no fix round starts and its worker is not relaunched.
#[tokio::test]
async fn another_branch_in_the_worktree_is_not_this_runs_pr() {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    fx.set(&work, WorkerState::Review).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    git(&wt, &["checkout", "-q", "-b", "feat/2-second"]);
    git(&wt, &["commit", "-q", "--allow-empty", "-m", "second"]);
    let info = |number, sha: String, merged| PrInfo {
        number,
        head_sha: sha,
        base: "main".into(),
        merged,
        open: !merged,
    };
    fx.forge.set_branch_pr(
        "feat/1-first",
        info(7, git(&wt, &["rev-parse", "feat/1-first"]), true),
    );
    fx.forge.set_branch_pr(
        "feat/2-second",
        info(8, git(&wt, &["rev-parse", "HEAD"]), false),
    );
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    let rep = fx.tick().await;
    let run = fx.run(work.id).await;
    assert_ne!(run.pr, Some(8), "recorded the PR of feat/2-second");
    assert_eq!(rep.fixes, 0, "started a fix round for feat/2-second");
    assert_eq!(run.state, RunState::Review);
    // whoever is on the other branch keeps it
    assert_eq!(
        git(&wt, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "feat/2-second"
    );
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 0, "7 is merged");
}

/// The run's own red PR while its worktree is elsewhere: its state is recorded, one owner item
/// says so, and the fix round starts once the branch is back.
async fn red_elsewhere(leave: &[&str]) {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    fx.set(&work, WorkerState::Review).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    let sha = git(&wt, &["rev-parse", "HEAD"]);
    git(&wt, leave);
    let there = git(&wt, &["rev-parse", "--abbrev-ref", "HEAD"]);
    fx.forge.set_branch_pr(
        "feat/1-first",
        PrInfo {
            number: 7,
            head_sha: sha,
            base: "main".into(),
            merged: false,
            open: true,
        },
    );
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    for _ in 0..2 {
        assert_eq!(fx.tick().await.fixes, 0);
    }
    let run = fx.run(work.id).await;
    assert_eq!((run.pr, run.checks.as_deref()), (Some(7), Some("red")));
    assert_eq!(run.state, RunState::Review);
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    assert_eq!(git(&wt, &["rev-parse", "--abbrev-ref", "HEAD"]), there);
}

#[tokio::test]
async fn red_pr_with_the_worktree_on_another_branch_asks_the_owner_once() {
    red_elsewhere(&["checkout", "-q", "-b", "feat/2-second"]).await;
}

#[tokio::test]
async fn detached_head_is_not_the_runs_branch() {
    red_elsewhere(&["checkout", "-q", "--detach"]).await;
}

/// Only the old name is known: the renamed branch is not followed, the owner is told.
#[tokio::test]
async fn renamed_branch_asks_the_owner() {
    red_elsewhere(&["branch", "-m", "feat/1-renamed"]).await;
}

#[tokio::test]
async fn merge_of_a_branch_deleted_here_is_still_seen() {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    let sha = git(&wt, &["rev-parse", "HEAD"]);
    git(&wt, &["checkout", "-q", "--detach"]);
    git(&wt, &["branch", "-q", "-D", "feat/1-first"]);
    fx.store
        .set_checks(work.id, Some(7), None, Some(&sha))
        .await
        .unwrap();
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: sha,
        base: "main".into(),
        merged: true,
        open: false,
    }));
    fx.tick().await;
    assert!(fx.run(work.id).await.merged_at.is_some());
}

fn open_pr(sha: &str) -> PrInfo {
    PrInfo {
        number: 7,
        head_sha: sha.into(),
        base: "main".into(),
        merged: false,
        open: true,
    }
}

/// T-1 in its own worktree on `feat/1-first`, its PR 7 red with a failing `test` job.
async fn red_on_own_branch(fx: &Fx) -> (RunRow, PathBuf) {
    let work = fx.work_in(Some("feat/1-first")).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    let sha = git(&wt, &["rev-parse", "HEAD"]);
    fx.forge.set_branch_pr("feat/1-first", open_pr(&sha));
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    fx.forge.set_log(12, "boom");
    (work, wt)
}

fn new_head(fx: &Fx, wt: &Path) {
    git(wt, &["commit", "-q", "--allow-empty", "-m", "again"]);
    fx.forge
        .set_branch_pr("feat/1-first", open_pr(&git(wt, &["rev-parse", "HEAD"])));
}

async fn spend_fix_rounds(fx: &Fx, run: RunId) {
    for _ in 0..fx.cfg.checks.fix_max {
        fx.store.bump_fix_round(run).await.unwrap();
    }
}

/// Telling the owner about a detour does not use up the fix cap alert, and a second detour is
/// told again once the branch was back.
#[tokio::test]
async fn a_detour_alert_leaves_the_other_alerts_alone() {
    let fx = Fx::new().await;
    let (work, wt) = red_on_own_branch(&fx).await;
    fx.set(&work, WorkerState::Review).await;
    git(&wt, &["checkout", "-q", "--detach"]);
    fx.tick().await;
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    git(&wt, &["checkout", "-q", "feat/1-first"]);
    spend_fix_rounds(&fx, work.id).await;
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 2, "cap alert lost");
    new_head(&fx, &wt);
    git(&wt, &["checkout", "-q", "--detach"]);
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 3, "second detour");
}

/// An earlier cap alert does not silence a later detour.
#[tokio::test]
async fn an_earlier_cap_alert_does_not_silence_a_detour() {
    let fx = Fx::new().await;
    let (work, wt) = red_on_own_branch(&fx).await;
    fx.set(&work, WorkerState::Review).await;
    spend_fix_rounds(&fx, work.id).await;
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    new_head(&fx, &wt);
    git(&wt, &["checkout", "-q", "--detach"]);
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 2);
}

/// Stops `git rebase` of `branch` on a conflict, leaving a detached HEAD.
fn stop_in_rebase(wt: &Path, branch: &str, apply: bool) {
    git(wt, &["checkout", "-q", branch]);
    fs::write(wt.join("f.txt"), "mine\n").unwrap();
    git(wt, &["commit", "-qam", "mine"]);
    git(wt, &["checkout", "-q", "-b", "up", "main"]);
    fs::write(wt.join("f.txt"), "theirs\n").unwrap();
    git(wt, &["commit", "-qam", "theirs"]);
    git(wt, &["checkout", "-q", branch]);
    let how = if apply { "--apply" } else { "--merge" };
    let out = Command::new("git")
        .arg("-C")
        .arg(wt)
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(["rebase", how, "up"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    assert_eq!(git(wt, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");
}

async fn rebase_of_the_runs_branch(apply: bool) {
    let fx = Fx::new().await;
    let (work, wt) = red_on_own_branch(&fx).await;
    stop_in_rebase(&wt, "feat/1-first", apply);
    // the branch is where the PR's head was: the fix round goes to its worker
    fx.forge.set_branch_pr(
        "feat/1-first",
        open_pr(&git(&wt, &["rev-parse", "feat/1-first"])),
    );
    assert_eq!(fx.tick().await.fixes, 1);
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 0);
    assert_eq!(fx.run(work.id).await.pr, Some(7));
}

/// A worker stopped on a conflict in its own rebase is still on its branch.
#[tokio::test]
async fn mid_rebase_is_still_the_runs_branch() {
    rebase_of_the_runs_branch(false).await;
}

#[tokio::test]
async fn mid_apply_rebase_is_still_the_runs_branch() {
    rebase_of_the_runs_branch(true).await;
}

#[tokio::test]
async fn rebase_of_another_branch_is_elsewhere() {
    let fx = Fx::new().await;
    let (_, wt) = red_on_own_branch(&fx).await;
    git(&wt, &["branch", "feat/2-second"]);
    stop_in_rebase(&wt, "feat/2-second", false);
    assert_eq!(fx.tick().await.fixes, 0);
    let owner = fx.events("NEEDS_OWNER").await;
    assert_eq!(owner.len(), 1);
    assert!(owner[0].contains("is on feat/2-second"), "{owner:?}");
}

/// A run in review relaunches for a fix round, which a stopped rebase refuses: it is elsewhere.
#[tokio::test]
async fn mid_rebase_in_review_starts_nothing() {
    let fx = Fx::new().await;
    let (work, wt) = red_on_own_branch(&fx).await;
    fx.set(&work, WorkerState::Review).await;
    stop_in_rebase(&wt, "feat/1-first", false);
    fx.forge.set_branch_pr(
        "feat/1-first",
        open_pr(&git(&wt, &["rev-parse", "feat/1-first"])),
    );
    for _ in 0..2 {
        assert_eq!(fx.tick().await.fixes, 0);
    }
    assert_eq!(fx.run(work.id).await.state, RunState::Review);
    let owner = fx.events("NEEDS_OWNER").await;
    assert_eq!(owner.len(), 1);
    assert!(owner[0].contains("stopped rebase"), "{owner:?}");
}

/// The detached commit of a stopped rebase is nobody's reviewed code.
#[tokio::test]
async fn carry_over_waits_out_a_stopped_rebase() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.passed(&work).await;
    let reviewed = fx.head();
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(&fx, 4);
    let root = fx.project.root.clone();
    stop_in_rebase(&root, "fleet/T-1", false);
    git(&root, &["update-ref", "refs/remotes/origin/HEAD", "HEAD"]);
    fx.set(&work, WorkerState::Review).await;
    assert!(fx.review_runs().await.is_empty());
    assert!(fx.events("REVIEW_DONE").await.is_empty());
    let run = fx.run(work.id).await;
    assert_eq!(run.review_sha.as_deref(), Some(reviewed.as_str()));
    // the rebase is over and the branch pushed: the carry over finishes
    git(&root, &["rebase", "--abort"]);
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(1, "build", "in_progress", None)]);
    fx.tick().await;
    let run = fx.run(work.id).await;
    assert_eq!(run.review_sha.as_deref(), Some(fx.head().as_str()));
}

/// A passed T-1 after a CI fix round, back in review with its own rebase stopped.
async fn carry_stopped(fx: &Fx) -> RunRow {
    let work = fx.work().await;
    fx.passed(&work).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(fx, 4);
    stop_in_rebase(&fx.project.root, "fleet/T-1", false);
    // the fix is the PR's head, and the round of its sha is spent
    let sha = git(&fx.project.root, &["rev-parse", "fleet/T-1"]);
    fx.pr(&sha);
    fx.forge
        .set_checks(vec![cr(1, "build", "in_progress", None)]);
    fx.set(&work, WorkerState::Review).await;
    work
}

#[tokio::test]
async fn a_waiting_carry_over_tells_the_owner_once() {
    let fx = Fx::new().await;
    carry_stopped(&fx).await;
    for _ in 0..3 {
        fx.tick().await;
    }
    let owner = fx.events("NEEDS_OWNER").await;
    assert_eq!(owner.len(), 1, "{owner:?}");
    assert!(owner[0].contains("worktree_elsewhere"), "{owner:?}");
    assert!(owner[0].contains("stopped rebase"), "{owner:?}");
}

/// The slot is cleared once the branch is back, so a second wait is told again.
#[tokio::test]
async fn a_second_waiting_carry_over_is_told_again() {
    let fx = Fx::new().await;
    let work = carry_stopped(&fx).await;
    let root = fx.project.root.clone();
    git(&root, &["rebase", "--abort"]);
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    fx.set(&work, WorkerState::Working).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    git(&root, &["branch", "-q", "-D", "up"]);
    git(&root, &["reset", "-q", "--hard", "HEAD~1"]);
    stop_in_rebase(&root, "fleet/T-1", false);
    fx.set(&work, WorkerState::Review).await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 2);
}

/// A token reference that is not one: no forge, and nothing is run to find a token.
fn no_forge(cfg: &mut Config) {
    cfg.github.token = Some("not-a-reference".into());
}

fn checks_off(cfg: &mut Config) {
    cfg.checks.enabled = false;
}

async fn waiting_review_without_a_poll(edit: fn(&mut Config)) {
    let fx = Fx::with("git@github.com:demo/side.git", edit).await;
    let work = fx.work().await;
    let root = fx.project.root.clone();
    stop_in_rebase(&root, "fleet/T-1", false);
    fx.set(&work, WorkerState::Review).await;
    let told = async || {
        fx.store
            .was_notified(work.id, "worktree_elsewhere")
            .await
            .unwrap()
    };
    for _ in 0..3 {
        fx.pass().await;
    }
    assert!(fx.review_runs().await.is_empty());
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 1);
    assert!(told().await);
    git(&root, &["rebase", "--abort"]);
    for _ in 0..3 {
        fx.pass().await;
    }
    let reviews = fx.review_runs().await;
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].review_sha.as_deref(), Some(fx.head().as_str()));
    assert!(!told().await, "the next wait is told again");
}

#[tokio::test]
async fn a_waiting_review_starts_with_checks_off() {
    waiting_review_without_a_poll(checks_off).await;
}

#[tokio::test]
async fn a_waiting_review_starts_without_a_forge() {
    waiting_review_without_a_poll(no_forge).await;
}

/// The carry over is the PR poll's to finish, whatever the size of the fix.
#[tokio::test]
async fn a_waiting_carry_over_is_not_resumed_without_the_poll() {
    let fx = Fx::with("git@github.com:demo/side.git", no_forge).await;
    let work = fx.work().await;
    fx.passed(&work).await;
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    commit_lines(&fx, 30);
    let root = fx.project.root.clone();
    stop_in_rebase(&root, "fleet/T-1", false);
    fx.set(&work, WorkerState::Review).await;
    git(&root, &["rebase", "--abort"]);
    fx.pass().await;
    assert!(fx.review_runs().await.is_empty());
}

/// A rebase of another branch in the run's own worktree is reviewed as any detached HEAD.
#[tokio::test]
async fn a_rebase_of_another_branch_does_not_hold_the_review() {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    git(&wt, &["branch", "feat/2-second"]);
    stop_in_rebase(&wt, "feat/2-second", false);
    fx.set(&work, WorkerState::Review).await;
    assert_eq!(fx.review_runs().await.len(), 1);
}

#[tokio::test]
async fn a_waiting_review_wants_the_runs_own_branch_back() {
    let fx = Fx::with("git@github.com:demo/side.git", no_forge).await;
    let work = fx.work_in(Some("feat/1-first")).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    stop_in_rebase(&wt, "feat/1-first", false);
    fx.set(&work, WorkerState::Review).await;
    git(&wt, &["rebase", "--abort"]);
    git(&wt, &["checkout", "-q", "-b", "feat/2-second"]);
    fx.pass().await;
    assert!(fx.review_runs().await.is_empty());
    git(&wt, &["checkout", "-q", "feat/1-first"]);
    fx.pass().await;
    assert_eq!(fx.review_runs().await.len(), 1);
}

#[tokio::test]
async fn a_waiting_review_adds_nothing_to_a_taken_slot() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    stop_in_rebase(&fx.project.root, "fleet/T-1", false);
    fx.store
        .notify_once(work.id, "worktree_elsewhere")
        .await
        .unwrap();
    fx.set(&work, WorkerState::Review).await;
    assert!(fx.events("NEEDS_OWNER").await.is_empty());
}

/// The reviewer reads the worktree: a half rebased one is not reviewed until the rebase is over,
/// also with no PR to poll.
#[tokio::test]
async fn a_review_waits_out_a_stopped_rebase() {
    let fx = Fx::with("git@github.com:demo/side.git", no_forge).await;
    let work = fx.work().await;
    let root = fx.project.root.clone();
    stop_in_rebase(&root, "fleet/T-1", false);
    fx.set(&work, WorkerState::Review).await;
    fx.pass().await;
    assert!(fx.review_runs().await.is_empty());
    git(&root, &["rebase", "--abort"]);
    // off the branch is not back on it
    git(&root, &["checkout", "-q", "--detach"]);
    fx.pass().await;
    assert!(fx.review_runs().await.is_empty());
    git(&root, &["checkout", "-q", "fleet/T-1"]);
    fx.pass().await;
    let reviews = fx.review_runs().await;
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].review_sha.as_deref(), Some(fx.head().as_str()));
    fx.pass().await;
    assert_eq!(fx.review_runs().await.len(), 1);
}

/// A real failure is fixed while the rerun of an infrastructure one is still refused.
#[tokio::test]
async fn a_refused_rerun_does_not_hold_back_a_real_failure() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    fx.forge.set_checks(vec![
        cr(11, "test", "completed", Some("failure")),
        cr(12, "lint", "completed", Some("timed_out")),
    ]);
    fx.forge.set_log(11, "boom");
    fx.forge.set_rerun_running(true);
    let rep = fx.tick().await;
    assert_eq!((rep.reruns, rep.fixes), (0, 1));
    assert_eq!(fx.run(work.id).await.ci_reruns, 0);
}

#[tokio::test]
async fn no_detour_alert_once_the_sha_had_its_fix_round() {
    let fx = Fx::new().await;
    let (_, wt) = red_on_own_branch(&fx).await;
    assert_eq!(fx.tick().await.fixes, 1);
    git(&wt, &["checkout", "-q", "--detach"]);
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 0);
}

/// The PR was opened from a renamed branch: it is not followed, the owner is told once.
#[tokio::test]
async fn a_pr_on_another_branch_of_the_worktree_is_told_once() {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    fx.set(&work, WorkerState::Review).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    git(&wt, &["branch", "-m", "feat/1-renamed"]);
    fx.forge
        .set_branch_pr("feat/1-renamed", open_pr(&git(&wt, &["rev-parse", "HEAD"])));
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("failure"))]);
    for _ in 0..2 {
        assert_eq!(fx.tick().await.fixes, 0);
    }
    let owner = fx.events("NEEDS_OWNER").await;
    assert_eq!(owner.len(), 1);
    assert!(owner[0].contains("feat/1-renamed"), "{owner:?}");
    assert_eq!(fx.run(work.id).await.pr, None);
    // told: nothing more is asked about the other branch
    let asked = |c: &String| c.starts_with("pr_for_branch") && c.contains("renamed");
    assert_eq!(fx.forge.calls().iter().filter(|c| asked(c)).count(), 1);
}

#[tokio::test]
async fn another_branch_without_a_pr_is_not_told() {
    let fx = Fx::new().await;
    let work = fx.work_in(Some("feat/1-first")).await;
    let wt = PathBuf::from(work.cwd.as_deref().unwrap());
    git(&wt, &["checkout", "-q", "-b", "scratch"]);
    fx.tick().await;
    assert_eq!(fx.events("NEEDS_OWNER").await.len(), 0);
}

/// GitHub refuses a rerun while another job of the workflow run is going: nothing is spent.
#[tokio::test]
async fn a_rerun_refused_while_running_is_tried_again() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.pr(&fx.head());
    fx.forge
        .set_checks(vec![cr(12, "test", "completed", Some("timed_out"))]);
    fx.forge.set_rerun_running(true);
    for _ in 0..3 {
        let rep = fx.tick().await;
        assert_eq!((rep.reruns, rep.fixes), (0, 0));
    }
    assert_eq!(fx.events("CI_RERUN").await.len(), 0);
    assert_eq!(fx.run(work.id).await.ci_reruns, 0);
    fx.forge.set_rerun_running(false);
    assert_eq!(fx.tick().await.reruns, 1);
    assert_eq!(fx.events("CI_RERUN").await.len(), 1);
    assert_eq!(fx.run(work.id).await.ci_reruns, 1);
}

/// A spawn.json that is missing, or from a version without the field: the checked out branch.
#[tokio::test]
async fn without_a_recorded_branch_the_checked_out_one_is_watched() {
    for old in [None, Some(r#"{"title":"Fix the thing"}"#)] {
        let fx = Fx::new().await;
        let work = fx.work_in(Some("feat/1-first")).await;
        let wt = PathBuf::from(work.cwd.as_deref().unwrap());
        git(&wt, &["checkout", "-q", "-b", "feat/2-second"]);
        let file = PathBuf::from(&work.run_dir).join("spawn.json");
        match old {
            Some(text) => fs::write(&file, text).unwrap(),
            None => fs::remove_file(&file).unwrap(),
        }
        fx.pr(&git(&wt, &["rev-parse", "HEAD"]));
        fx.tick().await;
        assert!(
            fx.forge
                .calls()
                .iter()
                .any(|c| c == "pr_for_branch demo/side feat/2-second"),
            "{old:?}: {:?}",
            fx.forge.calls()
        );
    }
}

/// GitHub has no log for the red job (404 BlobNotFound). The check is red all the same: the
/// worker gets its fix round, with a note where the log would be.
#[tokio::test]
async fn missing_job_log_still_starts_a_fix_round() {
    use fleet_orchestrator::forge::GithubForge;
    use serde_json::{Value, json};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let fx = Fx::new().await;
    let work = fx.work().await;
    let sha = fx.head();
    let gh = MockServer::start().await;
    let get = |at: String, status: u16, body: Value| {
        Mock::given(method("GET"))
            .and(path(format!("/repos/demo/side/{at}")))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&gh)
    };
    get(
        "pulls".into(),
        200,
        json!([{
            "number": 7, "state": "open", "merged_at": null,
            "head": {"sha": sha, "ref": "fleet/T-1"}, "base": {"ref": "main"},
        }]),
    )
    .await;
    get(
        format!("commits/{sha}/check-runs"),
        200,
        json!({"total_count": 1, "check_runs": [{
            "id": 12, "name": "test", "status": "completed", "conclusion": "failure",
            "details_url": "https://github.com/demo/side/actions/runs/500/job/12",
        }]}),
    )
    .await;
    get(
        format!("commits/{sha}/status"),
        200,
        json!({"statuses": []}),
    )
    .await;
    get(
        "branches/main/protection/required_status_checks".into(),
        404,
        json!({"message": "Branch not protected"}),
    )
    .await;
    get(
        "actions/jobs/12/logs".into(),
        404,
        json!({"message": "BlobNotFound"}),
    )
    .await;
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    let rep = checks::tick(&fx.ctx, &forge).await.unwrap();
    assert_eq!(rep.red, 1);
    assert_eq!(rep.fixes, 1, "no fix round for a red check without a log");
    let md = fs::read_to_string(PathBuf::from(&work.run_dir).join("ci-failure.md")).unwrap();
    assert!(md.contains("# test"), "{md}");
    assert_eq!(fx.run(work.id).await.fix_rounds, 1);
}

struct LogBuf(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Runs of a closed ticket, watched by the daemon's runner against a mocked GitHub.
mod closed_watch {
    use super::*;
    use fleet_orchestrator::ops;
    use fleet_orchestrator::protocol::RunRef;
    use fleet_orchestrator::tracker::TicketState;
    use fleet_orchestrator::tracker::outbox::OutboxOp;
    use serde_json::json;
    use std::sync::atomic::Ordering::SeqCst;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const DAY: u64 = 24 * 3600;

    async fn github() -> MockServer {
        let gh = MockServer::start().await;
        // SAFETY: nextest runs each test in its own process, before the runner starts threads.
        unsafe {
            std::env::set_var("FLEET_GITHUB_TOKEN", "t");
            std::env::set_var("FLEET_GITHUB_API", gh.uri());
        }
        gh
    }

    async fn pr_is(gh: &MockServer, merged: bool) {
        gh.reset().await;
        Mock::given(method("GET"))
            .and(path("/repos/demo/side/pulls/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "number": 7,
                "title": "t",
                "state": if merged { "closed" } else { "open" },
                "merged_at": merged.then_some("2020-01-01T00:00:00Z"),
            })))
            .mount(gh)
            .await;
    }

    async fn calls(gh: &MockServer) -> usize {
        gh.received_requests().await.unwrap().len()
    }

    /// The only run: its PR was seen open, then it was closed with `verdict`.
    async fn closed(fx: &Fx, verdict: Verdict) -> RunRow {
        closed_on(fx, "T-1", verdict).await
    }

    async fn closed_on(fx: &Fx, ticket: &str, verdict: Verdict) -> RunRow {
        std::fs::write(
            fx.project.root.join(format!(".fleet/tickets/{ticket}.md")),
            format!("---\nid: {ticket}\ntitle: Another thing\nstate: ready\n---\n\nDo it.\n"),
        )
        .unwrap();
        let work = fx.work_on(ticket, None).await;
        fx.pr(&fx.head());
        fx.tick().await;
        assert_eq!(fx.run(work.id).await.pr, Some(7));
        let run = RunRef {
            project: work.project.clone(),
            ticket: work.ticket.clone(),
            kind: work.kind,
        };
        ops::close(&fx.ctx, &run, verdict, Some("done"))
            .await
            .unwrap();
        let run = fx.run(work.id).await;
        assert_eq!(run.state, RunState::Closed);
        run
    }

    async fn dones(fx: &Fx) -> usize {
        let done = OutboxOp::SetState(TicketState::Done).to_row();
        fx.store
            .outbox_due(i64::MAX, 100)
            .await
            .unwrap()
            .into_iter()
            .filter(|r| (r.op.clone(), r.payload.clone()) == done)
            .count()
    }

    async fn pass_after_poll(fx: &Fx, runner: &checks::Runner) {
        fx.clock.advance(fx.cfg.checks.poll);
        runner.run_once(&fx.ctx).await;
    }

    #[tokio::test]
    async fn a_merge_just_before_the_close_is_done_once() {
        let gh = github().await;
        let fx = Fx::new().await;
        let work = closed(&fx, Verdict::Pass).await;
        pr_is(&gh, true).await;
        let runner = checks::Runner::new();
        runner.run_once(&fx.ctx).await;
        assert_eq!(dones(&fx).await, 1);
        assert!(fx.run(work.id).await.merged_at.is_some());
        let seen = calls(&gh).await;
        pass_after_poll(&fx, &runner).await;
        pass_after_poll(&fx, &checks::Runner::new()).await;
        assert_eq!(dones(&fx).await, 1);
        assert_eq!(calls(&gh).await, seen, "the watch ended with the merge");
    }

    #[tokio::test]
    async fn a_merge_after_the_close_and_a_restart_is_done_once() {
        let gh = github().await;
        let fx = Fx::new().await;
        closed(&fx, Verdict::Pass).await;
        pr_is(&gh, false).await;
        let runner = checks::Runner::new();
        runner.run_once(&fx.ctx).await;
        assert_eq!(calls(&gh).await, 1);
        runner.run_once(&fx.ctx).await;
        assert_eq!(calls(&gh).await, 1, "one read per poll");
        assert_eq!(dones(&fx).await, 0);
        pr_is(&gh, true).await;
        // a restarted daemon has only the store
        let runner = checks::Runner::new();
        pass_after_poll(&fx, &runner).await;
        assert_eq!(dones(&fx).await, 1);
        pass_after_poll(&fx, &runner).await;
        pass_after_poll(&fx, &checks::Runner::new()).await;
        assert_eq!(dones(&fx).await, 1);
    }

    #[tokio::test]
    async fn a_pr_that_never_merges_is_dropped_after_a_week() {
        let gh = github().await;
        let fx = Fx::new().await;
        closed(&fx, Verdict::Pass).await;
        pr_is(&gh, false).await;
        let runner = checks::Runner::new();
        runner.run_once(&fx.ctx).await;
        fx.clock.advance(Duration::from_secs(6 * DAY));
        runner.run_once(&fx.ctx).await;
        assert_eq!(calls(&gh).await, 2);
        fx.clock.advance(Duration::from_secs(DAY + 1));
        runner.run_once(&fx.ctx).await;
        pass_after_poll(&fx, &checks::Runner::new()).await;
        assert_eq!(calls(&gh).await, 2, "nothing left to watch");
        assert_eq!(dones(&fx).await, 0);
    }

    #[tokio::test]
    async fn with_nothing_to_watch_github_is_not_called() {
        let gh = github().await;
        let fx = Fx::new().await;
        closed(&fx, Verdict::Fail).await;
        pr_is(&gh, true).await;
        let runner = checks::Runner::new();
        runner.run_once(&fx.ctx).await;
        pass_after_poll(&fx, &runner).await;
        assert_eq!(calls(&gh).await, 0);
    }

    #[tokio::test]
    async fn a_stale_token_in_the_closed_watch_is_reported() {
        let fx = Fx::new().await;
        closed(&fx, Verdict::Pass).await;
        fx.forge.set_unauthorized(true);
        assert!(fx.tick().await.auth_failed);
    }

    /// A fake `gh` in place of the environment token: it prints `t<n>` on its n-th call, or
    /// fails while the file `fail` exists.
    struct Gh(PathBuf);

    impl Gh {
        fn install(fx: &Fx) -> Gh {
            use std::os::unix::fs::PermissionsExt;
            let dir = fx.dir.path().join("gh");
            std::fs::create_dir_all(&dir).unwrap();
            let bin = dir.join("gh");
            std::fs::write(
                &bin,
                format!(
                    "#!/bin/sh\n[ \"$1\" = auth ] || exit 0\necho x >> '{d}/calls'\n[ -e '{d}/fail' ] && exit 1\nprintf 't%s\\n' $(($(wc -l < '{d}/calls')))\n",
                    d = dir.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            // SAFETY: nextest runs each test in its own process.
            unsafe {
                std::env::remove_var("FLEET_GITHUB_TOKEN");
                std::env::set_var("FLEET_GH_BIN", &bin);
            }
            Gh(dir)
        }

        fn calls(&self) -> usize {
            std::fs::read_to_string(self.0.join("calls"))
                .unwrap_or_default()
                .lines()
                .count()
        }

        fn fail(&self, on: bool) {
            if on {
                std::fs::write(self.0.join("fail"), "").unwrap();
            } else {
                std::fs::remove_file(self.0.join("fail")).unwrap();
            }
        }
    }

    /// Several ticks of the daemon within one poll.
    async fn ticks(fx: &Fx, runner: &checks::Runner) {
        for _ in 0..4 {
            runner.run_once(&fx.ctx).await;
            fx.clock.advance(Duration::from_secs(5));
        }
    }

    #[tokio::test]
    async fn a_stale_token_is_renewed_once_per_poll() {
        let gh = github().await;
        let fx = Fx::new().await;
        closed_on(&fx, "T-1", Verdict::Pass).await;
        closed_on(&fx, "T-2", Verdict::Pass).await;
        let token = Gh::install(&fx);
        Mock::given(method("GET"))
            .and(path("/repos/demo/side/pulls/7"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&gh)
            .await;
        let runner = checks::Runner::new();
        ticks(&fx, &runner).await;
        assert_eq!(calls(&gh).await, 1, "a 401 ends the poll for every run");
        assert_eq!(token.calls(), 2, "one renewal");
        fx.clock.advance(fx.cfg.checks.poll);
        ticks(&fx, &runner).await;
        assert_eq!(calls(&gh).await, 2);
        assert_eq!(token.calls(), 3);
        // the renewed token is the one sent
        pr_is(&gh, true).await;
        fx.clock.advance(fx.cfg.checks.poll);
        runner.run_once(&fx.ctx).await;
        let sent = gh.received_requests().await.unwrap();
        assert!(
            sent.iter().all(|r| r.headers["authorization"]
                .to_str()
                .unwrap()
                .ends_with(" t3")),
            "{sent:?}"
        );
        assert_eq!(dones(&fx).await, 2, "both tickets");
    }

    #[tokio::test]
    async fn a_failed_token_lookup_is_tried_again_after_a_pause() {
        let gh = github().await;
        let fx = Fx::new().await;
        closed(&fx, Verdict::Pass).await;
        pr_is(&gh, true).await;
        let token = Gh::install(&fx);
        token.fail(true);
        let runner = checks::Runner::new();
        ticks(&fx, &runner).await;
        assert_eq!(token.calls(), 1, "not on every tick");
        token.fail(false);
        fx.clock.advance(fx.cfg.checks.poll);
        runner.run_once(&fx.ctx).await;
        assert_eq!(dones(&fx).await, 1);
    }

    #[tokio::test]
    async fn a_project_without_a_token_does_not_stop_the_others() {
        let gh = github().await;
        let mut fx = Fx::new().await;
        fx.project.name = "other".into();
        let other = closed_on(&fx, "T-2", Verdict::Pass).await;
        fx.project.name = "demo".into();
        let demo = closed_on(&fx, "T-1", Verdict::Pass).await;
        pr_is(&gh, true).await;
        Gh::install(&fx);
        // SAFETY: nextest runs each test in its own process.
        unsafe { std::env::set_var("FLEET_OP_BIN", "/nonexistent/op") };
        let good = fx.cfg.clone();
        let mut bad = fx.cfg.clone();
        bad.github.token = Some("op://vault/item/field".into());
        fx.ctx.cfg_for = Arc::new(move |p| {
            if p == "other" {
                bad.clone()
            } else {
                good.clone()
            }
        });
        checks::Runner::new().run_once(&fx.ctx).await;
        assert!(fx.run(other.id).await.merged_at.is_some());
        assert!(fx.run(demo.id).await.merged_at.is_some());
    }

    #[derive(Default)]
    struct Sink {
        locked: std::sync::atomic::AtomicUsize,
        unlocked: std::sync::atomic::AtomicUsize,
    }

    impl fleet_orchestrator::secrets::LockSink for Sink {
        fn op_locked(&self) {
            self.locked.fetch_add(1, SeqCst);
        }
        fn op_missing(&self) {}
        fn op_unlocked(&self) {
            self.unlocked.fetch_add(1, SeqCst);
        }
    }

    const REF: &str = "op://vault/item/field";

    /// Project `other` reads its token with a fake `op`, project `demo` asks a fake `gh`; both
    /// have a closed run to watch, `other`'s first.
    struct Two {
        fx: Fx,
        gh: MockServer,
        cli: Gh,
        op: PathBuf,
        sink: Arc<Sink>,
    }

    impl Two {
        async fn new() -> Two {
            let gh = github().await;
            let mut fx = Fx::new().await;
            fx.project.name = "other".into();
            closed_on(&fx, "T-2", Verdict::Pass).await;
            fx.project.name = "demo".into();
            closed_on(&fx, "T-1", Verdict::Pass).await;
            pr_is(&gh, false).await;
            let cli = Gh::install(&fx);
            let op = fx.dir.path().join("op");
            std::fs::create_dir_all(op.join("items")).unwrap();
            // SAFETY: nextest runs each test in its own process.
            unsafe {
                std::env::set_var("FAKE_OP_DIR", &op);
                std::env::set_var(
                    "FLEET_OP_BIN",
                    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/op"),
                );
            }
            let good = fx.cfg.clone();
            let mut own = fx.cfg.clone();
            own.github.token = Some(REF.into());
            fx.ctx.cfg_for = Arc::new(move |p| {
                if p == "other" {
                    own.clone()
                } else {
                    good.clone()
                }
            });
            Two {
                fx,
                gh,
                cli,
                op,
                sink: Arc::default(),
            }
        }

        /// A runner whose cache holds no lock, as if its 60 s had passed.
        fn runner(&self) -> checks::Runner {
            use fleet_orchestrator::secrets::{Cached, OpCli};
            let cache = Cached::with_ttls(
                OpCli::from_env().with_sink(self.sink.clone()),
                Duration::from_secs(600),
                Duration::ZERO,
            );
            checks::Runner::new().with_shared_secrets(Arc::new(cache), self.sink.clone())
        }

        fn item(&self) {
            std::fs::write(self.op.join("items/op:__vault_item_field"), "own-token").unwrap();
        }

        fn op_calls(&self) -> usize {
            std::fs::read_to_string(self.op.join("calls.log"))
                .unwrap_or_default()
                .lines()
                .count()
        }

        async fn last_token(&self) -> String {
            let sent = self.gh.received_requests().await.unwrap();
            let auth = sent.last().unwrap().headers["authorization"]
                .to_str()
                .unwrap();
            auth.rsplit(' ').next().unwrap().to_owned()
        }

        /// The fallback serves until `repair`, then `other`'s own token does.
        async fn recovers(&self, runner: &checks::Runner, repair: impl FnOnce(&Two)) {
            ticks(&self.fx, runner).await;
            assert_eq!(self.last_token().await, "t1", "the fallback");
            assert_eq!(self.op_calls(), 1, "one lookup per pause");
            self.fx.clock.advance(self.fx.cfg.checks.poll);
            ticks(&self.fx, runner).await;
            assert_eq!(self.op_calls(), 2, "one lookup per pause");
            repair(self);
            self.fx.clock.advance(self.fx.cfg.checks.poll);
            ticks(&self.fx, runner).await;
            assert_eq!(self.last_token().await, "own-token");
            self.fx.clock.advance(self.fx.cfg.checks.poll);
            ticks(&self.fx, runner).await;
            assert_eq!(self.op_calls(), 3, "settled");
            assert_eq!(self.cli.calls(), 1);
        }
    }

    #[tokio::test]
    async fn a_locked_project_gets_its_own_token_after_the_unlock() {
        let two = Two::new().await;
        std::fs::write(two.op.join("locked"), "").unwrap();
        two.item();
        let runner = two.runner();
        two.recovers(&runner, |t| {
            assert_eq!(t.sink.unlocked.load(SeqCst), 0);
            std::fs::remove_file(t.op.join("locked")).unwrap();
        })
        .await;
        assert_eq!(two.sink.unlocked.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn a_project_with_a_repaired_reference_gets_its_own_token() {
        let two = Two::new().await;
        let runner = two.runner();
        two.recovers(&runner, Two::item).await;
    }

    #[tokio::test]
    async fn a_missing_reference_is_warned_about_once_while_another_token_works() {
        let two = Two::new().await;
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let buf = logs.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || LogBuf(buf.clone()))
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(sub);
        let runner = two.runner();
        let (own, fallback) = ((two.fx.ctx.cfg_for)("other"), two.fx.cfg.clone());
        for now in [0, 60, 120] {
            runner.token_step(&own, now).await;
            runner.token_step(&fallback, now).await;
        }
        let text = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
        assert_eq!(text.matches("token reference failed").count(), 1, "{text}");
    }

    #[tokio::test]
    async fn one_locked_lookup_pauses_every_op_reference() {
        let two = Two::new().await;
        std::fs::write(two.op.join("locked"), "").unwrap();
        let mut ctx = two.fx.ctx.clone();
        let base = two.fx.cfg.clone();
        ctx.cfg_for = Arc::new(move |p| {
            let mut c = base.clone();
            c.github.token = Some(format!("op://vault/{p}/field"));
            c
        });
        let runner = two.runner();
        assert!(runner.forge(&ctx, "other", None).await.is_none());
        assert!(runner.forge(&ctx, "demo", None).await.is_none());
        assert_eq!(two.op_calls(), 1);
    }

    #[tokio::test]
    async fn after_an_open_run_gets_a_401_closed_runs_are_not_read() {
        let fx = Fx::new().await;
        closed_on(&fx, "T-2", Verdict::Pass).await;
        fx.work().await;
        fx.forge.set_unauthorized(true);
        let before = fx.forge.count("pr_state");
        assert!(fx.tick().await.auth_failed);
        assert_eq!(fx.forge.count("pr_state"), before);
    }
}
