//! Tracker write outbox: what each run event queues, and how the drain delivers it.
//! Real store in a temp dir, fake clock, fake tracker, fake forge, no network.
mod fake_store;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::checks;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config, Merge};
use fleet_orchestrator::forge::{CheckRun, FakeForge, PrInfo, PrState};
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SetParams, SpawnParams, WorktreeReq};
use fleet_orchestrator::review;
use fleet_orchestrator::reviewq::{self, ItemRef, SetOp};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::secrets::SecretError;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::WorkerState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    ApplyResult, OutboxRow, ReviewState, RunRow, SpoolOp, Store, Verdict,
};
use fleet_orchestrator::tracker::outbox::{self, DrainReport, Explicit, OutboxOp};
use fleet_orchestrator::tracker::{
    FakeTracker, FixedOpener, LocalTracker, Ticket, TicketState, Tracker, TrackerError,
};
use tempfile::TempDir;

const REPORT: &str = "Result: ok\n- `cargo test` -> pass\n";

struct Fx {
    _dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    project: Project,
    cfg: Config,
    clock: Arc<FakeClock>,
    forge: FakeForge,
    tracker: Arc<FakeTracker>,
    opener: FixedOpener,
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

fn ticket(id: &str) -> Ticket {
    Ticket {
        id: id.into(),
        title: format!("tracked {id}"),
        state: TicketState::Ready,
        labels: vec![],
        body: "from the tracker".into(),
        url: format!("fake://{id}"),
        updated_at: None,
    }
}

fn http() -> TrackerError {
    TrackerError::Http {
        status: 502,
        msg: "bad gateway".into(),
    }
}

/// An opener that never answers (a 1Password prompt nobody clicks).
struct HangOpener;

#[async_trait::async_trait]
impl fleet_orchestrator::tracker::TrackerOpener for HangOpener {
    async fn open(
        &self,
        _: &fleet_orchestrator::config::TrackerCfg,
        _: &Path,
    ) -> Result<Arc<dyn fleet_orchestrator::tracker::Tracker>, TrackerError> {
        std::future::pending().await
    }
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
        git(&root, &["init", "-q", "-b", "main"]);
        fs::write(root.join("f.txt"), "x\n").unwrap();
        git(&root, &["add", "f.txt"]);
        git(&root, &["commit", "-q", "-m", "init"]);
        git(&root, &["checkout", "-q", "-b", "fleet/T-1"]);
        git(
            &root,
            &["remote", "add", "origin", "git@github.com:demo/side.git"],
        );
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
        let ctx = SpawnCtx {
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
        };
        let tracker = Arc::new(FakeTracker::with(vec![ticket("T-1")]));
        let opener = FixedOpener(tracker.clone());
        let project = Project {
            name: "demo".into(),
            root,
        };
        store.upsert_project(&project).await.unwrap();
        Fx {
            _dir: dir,
            ctx,
            store,
            project,
            cfg,
            clock,
            forge: FakeForge::new(),
            tracker,
            opener,
        }
    }

    fn head(&self) -> String {
        git(&self.project.root, &["rev-parse", "HEAD"])
    }

    fn params(&self) -> SpawnParams {
        SpawnParams {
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
            cwd: Some(self.project.root.display().to_string()),
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        }
    }

    /// T-1 enqueued and started.
    async fn work(&self) -> RunRow {
        self.work_with(self.params()).await
    }

    async fn work_with(&self, p: SpawnParams) -> RunRow {
        let run = spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &p)
            .await
            .unwrap();
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        self.store.get_run(run.id).await.unwrap()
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

    fn pr(&self, sha: &str) {
        self.forge.set_pr(Some(PrInfo {
            number: 7,
            head_sha: sha.into(),
            base: "main".into(),
            merged: false,
            open: true,
        }));
    }

    async fn rows(&self) -> Vec<OutboxRow> {
        self.store.outbox_due(i64::MAX, 100).await.unwrap()
    }

    /// Open rows as `op payload`.
    async fn queued(&self) -> Vec<String> {
        self.rows()
            .await
            .iter()
            .map(|r| format!("{} {}", r.op, r.payload))
            .collect()
    }

    async fn drain(&self) -> DrainReport {
        outbox::drain(&self.ctx, &self.opener, 50).await.unwrap()
    }

    fn run_ref(&self) -> RunRef {
        RunRef {
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Work,
        }
    }

    async fn push(&self, op: OutboxOp) -> i64 {
        outbox::enqueue(&*self.store, &*self.clock, "demo", "T-1", op)
            .await
            .unwrap()
    }

    async fn push_for(&self, ticket: &str, op: OutboxOp) {
        outbox::enqueue(&*self.store, &*self.clock, "demo", ticket, op)
            .await
            .unwrap();
    }

    async fn items(&self) -> Vec<fleet_orchestrator::store::ReviewItem> {
        self.store
            .list_review_items(Default::default())
            .await
            .unwrap()
    }
}

#[test]
fn op_round_trips_through_the_row() {
    for op in [
        OutboxOp::SetState(TicketState::InProgress),
        OutboxOp::LinkPr("https://x/pull/1".into()),
        OutboxOp::Comment("a \"quoted\" note".into()),
    ] {
        let (name, payload) = op.to_row();
        assert_eq!(OutboxOp::from_row(&name, &payload).unwrap(), op);
    }
    assert_eq!(
        OutboxOp::SetState(TicketState::InProgress).to_row(),
        ("set_state".into(), "\"in_progress\"".into())
    );
    assert!(OutboxOp::from_row("nope", "{}").is_err());
}

#[tokio::test]
async fn spawn_enqueues_in_progress() {
    let fx = Fx::new().await;
    fx.work().await;
    assert_eq!(fx.queued().await, ["set_state \"in_progress\""]);
    let rep = fx.drain().await;
    assert_eq!(rep.done, 1);
    assert_eq!(fx.tracker.writes(), ["set_state T-1 in_progress"]);
    assert!(fx.rows().await.is_empty());
}

#[tokio::test]
async fn spawn_reads_the_title_through_the_opener() {
    let fx = Fx::new().await;
    fx.ctx
        .tracker_opener
        .set(Arc::new(FixedOpener(fx.tracker.clone())))
        .ok()
        .unwrap();
    let mut p = fx.params();
    p.ticket = "T-1".into();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    let brief = fs::read_to_string(Path::new(&run.run_dir).join("brief.md")).unwrap();
    assert!(
        brief.contains("tracked T-1") && brief.contains("from the tracker"),
        "{brief}"
    );
}

#[tokio::test]
async fn review_enqueues_review() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    assert_eq!(
        fx.queued().await,
        ["set_state \"in_progress\"", "set_state \"review\""]
    );
}

#[tokio::test]
async fn close_pass_without_pr_enqueues_done() {
    let fx = Fx::new().await;
    fx.work().await;
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(
        fx.queued().await,
        ["set_state \"in_progress\"", "set_state \"done\""]
    );
}

#[tokio::test]
async fn close_pass_with_open_pr_waits_for_merge() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.store
        .set_checks(work.id, Some(7), None, Some("abc"))
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(fx.queued().await, ["set_state \"in_progress\""]);
}

#[tokio::test]
async fn merge_enqueues_done() {
    let fx = Fx::with(|c| c.merge = Merge::OnGreen).await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.store
        .set_review_sha(work.id, Some(&fx.head()))
        .await
        .unwrap();
    fx.pr(&fx.head());
    fx.forge.set_checks(vec![CheckRun {
        id: 1,
        name: "build".into(),
        state: CheckRun::classify("completed", Some("success")),
        conclusion: Some("success".into()),
        job_id: Some(1),
        workflow_run_id: Some(1001),
    }]);
    let rep = checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(rep.merged, 1);
    let q = fx.queued().await;
    assert_eq!(
        q.iter().filter(|r| *r == "set_state \"done\"").count(),
        1,
        "one done even though checks and close both queue it: {q:?}"
    );
}

#[tokio::test]
async fn close_abandoned_enqueues_cancelled() {
    let fx = Fx::new().await;
    fx.work().await;
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(
        fx.queued().await,
        ["set_state \"in_progress\"", "set_state \"cancelled\""]
    );
}

#[tokio::test]
async fn close_fail_leaves_the_ticket_alone() {
    let fx = Fx::new().await;
    fx.work().await;
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Fail, None)
        .await
        .unwrap();
    assert_eq!(fx.queued().await, ["set_state \"in_progress\""]);
}

#[tokio::test]
async fn pr_found_enqueues_link() {
    let fx = Fx::new().await;
    fx.work().await;
    fx.pr(&fx.head());
    fx.forge.set_checks(vec![]);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    let q = fx.queued().await;
    assert_eq!(
        q.iter()
            .filter(|r| *r == "link_pr \"https://github.com/demo/side/pull/7\"")
            .count(),
        1,
        "{q:?}"
    );
}

#[tokio::test]
async fn outage_never_blocks_spawn() {
    let fx = Fx::new().await;
    fx.ctx
        .tracker_opener
        .set(Arc::new(FixedOpener(fx.tracker.clone())))
        .ok()
        .unwrap();
    fx.tracker.fail_next(TrackerError::Network("down".into()));
    let run = fx.work().await;
    assert_eq!(run.state, fleet_orchestrator::state::RunState::Running);
    // the write waits in the outbox; the tracker is down for the drain too
    fx.tracker.fail_next(TrackerError::Network("down".into()));
    let rep = fx.drain().await;
    assert_eq!((rep.done, rep.retried), (0, 1));
    assert_eq!(fx.rows().await.len(), 1);
}

#[tokio::test]
async fn order_kept_per_ticket() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    fx.push(OutboxOp::SetState(TicketState::Review)).await;
    fx.tracker.fail_next(http());
    let rep = fx.drain().await;
    assert_eq!(rep.retried, 1);
    assert!(fx.tracker.writes().is_empty(), "the second write waits");
    // the retry is not due yet
    assert_eq!(fx.drain().await, DrainReport::default());
    fx.clock.advance(Duration::from_secs(31));
    // the second write goes in the same pass, after the first
    assert_eq!(fx.drain().await.done, 2);
    assert_eq!(
        fx.tracker.writes(),
        ["set_state T-1 in_progress", "set_state T-1 review"]
    );
}

#[tokio::test]
async fn gives_up_with_one_review_item() {
    let fx = Fx::with(|c| c.tracker.write_retries = 2).await;
    fx.push(OutboxOp::SetState(TicketState::Done)).await;
    fx.tracker.fail_next(http());
    assert_eq!(fx.drain().await.retried, 1);
    fx.clock.advance(Duration::from_secs(61));
    fx.tracker.fail_next(http());
    let rep = fx.drain().await;
    assert_eq!(rep.failed, 1);
    assert!(fx.rows().await.is_empty());
    let items = fx.items().await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].reason, "tracker_write_failed");
    assert!(items[0].note.contains("set_state T-1"), "{}", items[0].note);
    // a later write of the same ticket that also gives up adds no second item
    fx.push(OutboxOp::Comment("again".into())).await;
    fx.tracker.fail_next(http());
    fx.drain().await;
    fx.clock.advance(Duration::from_secs(61));
    fx.tracker.fail_next(http());
    assert_eq!(fx.drain().await.failed, 1);
    assert_eq!(fx.items().await.len(), 1);
}

#[tokio::test]
async fn unknown_ticket_dropped_quietly() {
    let fx = Fx::new().await;
    outbox::enqueue(
        &*fx.store,
        &*fx.clock,
        "demo",
        "T-404",
        OutboxOp::SetState(TicketState::Done),
    )
    .await
    .unwrap();
    let rep = fx.drain().await;
    assert_eq!(rep.dropped, 1);
    assert!(fx.rows().await.is_empty());
    assert!(fx.items().await.is_empty());
}

#[tokio::test]
async fn rate_limit_does_not_count_attempt() {
    let fx = Fx::new().await;
    let id = fx.push(OutboxOp::SetState(TicketState::Done)).await;
    let now = fx.clock.now().as_second();
    fx.tracker.fail_next(TrackerError::RateLimited {
        retry_at: now + 100,
    });
    assert_eq!(fx.drain().await.retried, 1);
    let row = fx.rows().await.remove(0);
    assert_eq!((row.id, row.attempts, row.next_at), (id, 0, now + 100));
    assert_eq!(fx.drain().await, DrainReport::default());
    fx.clock.advance(Duration::from_secs(101));
    assert_eq!(fx.drain().await.done, 1);
}

#[tokio::test]
async fn locked_stops_the_pass_without_an_attempt() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::Done)).await;
    fx.tracker.fail_next(TrackerError::Locked);
    assert_eq!(fx.drain().await, DrainReport::default());
    let row = fx.rows().await.remove(0);
    assert_eq!(row.attempts, 0);
    assert!(fx.items().await.is_empty());
    assert_eq!(fx.drain().await.done, 1);
}

#[tokio::test]
async fn a_missing_op_keeps_the_row_past_write_retries() {
    let fx = Fx::with(|c| c.tracker.write_retries = 2).await;
    fx.push(OutboxOp::SetState(TicketState::Done)).await;
    for _ in 0..4 {
        fx.tracker
            .fail_next(TrackerError::from(SecretError::OpMissing));
        assert_eq!(fx.drain().await, DrainReport::default());
        fx.clock.advance(Duration::from_secs(61));
    }
    let row = fx.rows().await.remove(0);
    assert_eq!(row.attempts, 0);
    assert!(fx.items().await.is_empty());
    assert_eq!(fx.drain().await.done, 1);
}

#[tokio::test]
async fn enqueue_is_idempotent_while_open() {
    let fx = Fx::new().await;
    let a = fx.push(OutboxOp::SetState(TicketState::Done)).await;
    let b = fx.push(OutboxOp::SetState(TicketState::Done)).await;
    assert_eq!(a, b);
    assert_eq!(fx.rows().await.len(), 1);
}

#[tokio::test]
async fn hand_merge_of_an_open_run_enqueues_done_once() {
    let fx = Fx::new().await; // merge = never
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.drain().await.done, 3);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(
        fx.tracker
            .writes()
            .iter()
            .filter(|w| w.ends_with("done"))
            .count(),
        1
    );
    assert!(fx.rows().await.is_empty(), "no second done after delivery");
}

#[tokio::test]
async fn hand_merge_after_close_enqueues_done() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.store
        .set_checks(work.id, Some(7), None, Some("abc"))
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(fx.queued().await, ["set_state \"in_progress\""]);
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    fx.forge.set_pr_state(7, PrState::Merged);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(
        fx.queued().await,
        ["set_state \"in_progress\"", "set_state \"done\""]
    );
    // seen once: the run is marked merged and not watched again
    fx.drain().await;
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert!(fx.rows().await.is_empty());
}

#[tokio::test]
async fn respawn_keeps_write_order() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    fx.push(OutboxOp::SetState(TicketState::Cancelled)).await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    assert_eq!(fx.rows().await.len(), 3, "not folded onto the older row");
    fx.drain().await;
    assert_eq!(
        fx.tracker.writes(),
        [
            "set_state T-1 in_progress",
            "set_state T-1 cancelled",
            "set_state T-1 in_progress"
        ]
    );
}

#[tokio::test]
async fn offline_never_gives_up() {
    let fx = Fx::with(|c| c.tracker.write_retries = 2).await;
    fx.push(OutboxOp::SetState(TicketState::Done)).await;
    // the daemon skips the pass while the network is down
    let rep = outbox::tick(&fx.ctx, &fx.opener, Some(false), 50)
        .await
        .unwrap();
    assert_eq!(rep, DrainReport::default());
    // transport errors that get through wait without counting
    for _ in 0..5 {
        fx.tracker.fail_next(TrackerError::Network("down".into()));
        assert_eq!(fx.drain().await.retried, 1);
        fx.clock.advance(Duration::from_secs(61));
    }
    let row = fx.rows().await.remove(0);
    assert_eq!(row.attempts, 0);
    assert!(fx.items().await.is_empty());
    assert_eq!(fx.drain().await.done, 1);
}

#[tokio::test]
async fn spawn_does_not_wait_for_a_hung_opener() {
    // SAFETY: nextest runs each test in its own process
    unsafe { std::env::set_var("FLEET_TRACKER_TIMEOUT_MS", "200") };
    let fx = Fx::new().await;
    fx.ctx
        .tracker_opener
        .set(Arc::new(HangOpener))
        .ok()
        .unwrap();
    let run = fx.work().await;
    assert_eq!(run.state, fleet_orchestrator::state::RunState::Running);
    let brief = fs::read_to_string(Path::new(&run.run_dir).join("brief.md")).unwrap();
    assert!(brief.contains("Fix the thing"), "local fallback: {brief}");
}

#[tokio::test]
async fn old_merged_pr_on_a_reused_branch_does_not_close_the_new_run() {
    // A-I1: the branch's newest PR is an older attempt's merged PR
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: "0000000old".into(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert!(fx.store.get_run(work.id).await.unwrap().merged_at.is_none());
    assert!(
        !fx.queued().await.iter().any(|q| q.contains("done")),
        "{:?}",
        fx.queued().await
    );
}

#[tokio::test]
async fn hand_merge_then_close_queues_one_done() {
    let fx = Fx::new().await;
    let work = fx.work().await;
    fx.set(&work, WorkerState::Review).await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert!(fx.store.get_run(work.id).await.unwrap().merged_at.is_some());
    // the first done is delivered before the close
    assert_eq!(fx.drain().await.done, 3);
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    fx.store
        .set_checks(work.id, Some(7), None, Some("abc"))
        .await
        .unwrap();
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    fx.drain().await;
    let dones = fx
        .tracker
        .writes()
        .iter()
        .filter(|w| w.ends_with("done"))
        .count();
    assert_eq!(dones, 1, "{:?}", fx.tracker.writes());
}

async fn yield_a_lot() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn explicit_status_not_overwritten_by_stale_drain() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    let gate = fx.tracker.gate_next_set_state();
    let explicit = async {
        gate.entered.notified().await;
        // the drain is mid-send: `fleet ticket status T-1 done` arrives now, and the
        // send is released only after it had every chance to run
        let mut write = Box::pin(outbox::set_state_explicit(
            &fx.ctx,
            "demo",
            fx.tracker.clone(),
            "T-1",
            TicketState::Done,
        ));
        // poll once so the task exists, give it every chance to run, then look
        assert!(futures_util::FutureExt::now_or_never(&mut write).is_none());
        yield_a_lot().await;
        assert!(
            futures_util::FutureExt::now_or_never(&mut write).is_none(),
            "the explicit write waits for the drain's send"
        );
        assert!(
            fx.tracker.writes().is_empty(),
            "nothing landed while the gate is held"
        );
        gate.release.notify_one();
        write.await.unwrap();
    };
    let (rep, ()) = tokio::join!(
        async { outbox::drain(&fx.ctx, &fx.opener, 50).await.unwrap() },
        explicit
    );
    assert_eq!(rep.done, 1, "{rep:?}");
    assert_eq!(
        fx.tracker.writes(),
        ["set_state T-1 in_progress", "set_state T-1 done"]
    );
    assert_eq!(
        fx.tracker.get("T-1").await.unwrap().state,
        TicketState::Done
    );
}

#[tokio::test]
async fn failed_explicit_write_keeps_queued_rows() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    // a definite failure (not a transport one, which queues the explicit write)
    fx.tracker.fail_next(http());
    let r = outbox::set_state_explicit(
        &fx.ctx,
        "demo",
        fx.tracker.clone(),
        "T-1",
        TicketState::Done,
    )
    .await;
    assert!(r.is_err());
    assert_eq!(fx.queued().await.len(), 1, "the queued write stays open");
    assert_eq!(fx.drain().await.done, 1);
    assert_eq!(fx.tracker.writes(), ["set_state T-1 in_progress"]);
}

#[tokio::test]
async fn superseded_in_flight_row_never_aborts_the_drain() {
    for err in [
        TrackerError::Network("down".into()),
        TrackerError::RateLimited { retry_at: 99 },
        http(),
    ] {
        let fx = Fx::new().await;
        fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
        let gate = fx.tracker.gate_next_set_state();
        let hit = async {
            gate.entered.notified().await;
            fx.store
                .outbox_supersede("demo", "T-1", "set_state", 5, "superseded by ticket status")
                .await
                .unwrap();
            // the send fails after the row was superseded
            fx.tracker.fail_next(err.clone());
            gate.release.notify_one();
        };
        let (rep, ()) = tokio::join!(
            async { outbox::drain(&fx.ctx, &fx.opener, 50).await.unwrap() },
            hit
        );
        assert_eq!(rep.dropped, 1, "{err:?} {rep:?}");
        assert!(fx.rows().await.is_empty());
    }
}

#[tokio::test]
async fn timed_out_explicit_status_still_supersedes() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    let gate = fx.tracker.gate_next_set_state();
    // the tracker is slow: the caller gives up (drops its future, as a timeout does) before
    // the write is accepted; no tokio timer is involved
    let mut write = Box::pin(outbox::set_state_explicit(
        &fx.ctx,
        "demo",
        fx.tracker.clone(),
        "T-1",
        TicketState::Done,
    ));
    assert!(futures_util::FutureExt::now_or_never(&mut write).is_none());
    drop(write);
    gate.entered.notified().await;
    assert_eq!(fx.queued().await.len(), 1, "write not accepted yet");
    gate.release.notify_one();
    // the write completes and supersedes although nobody waits for it
    for _ in 0..10_000 {
        if fx.queued().await.is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(fx.queued().await.is_empty(), "queued row superseded");
    assert_eq!(fx.tracker.writes(), ["set_state T-1 done"]);
    assert_eq!(fx.drain().await, DrainReport::default());
}

/// Paused time: the inner write limit is the only tokio timer in this test and firing it is
/// the point, so auto-advance (even while a store call waits on another thread) cannot fire
/// it early relative to anything else.
#[tokio::test(start_paused = true)]
async fn hung_explicit_write_releases_the_drain_lock() {
    let fx = Fx::new().await;
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    // the tracker call never returns
    let _gate = fx.tracker.gate_next_set_state();
    let r = outbox::set_state_explicit(
        &fx.ctx,
        "demo",
        fx.tracker.clone(),
        "T-1",
        TicketState::Done,
    )
    .await;
    assert_eq!(
        r,
        Ok(Explicit::Queued),
        "the bounded write gave up and queued"
    );
    // the lock is free again: a later drain runs; the stale state write was superseded and
    // the explicit one goes first
    fx.push(OutboxOp::Comment("hello".into())).await;
    assert_eq!(fx.drain().await.done, 2);
    assert_eq!(fx.tracker.writes().len(), 2, "{:?}", fx.tracker.writes());
    assert_eq!(fx.tracker.writes()[0], "set_state T-1 done");
    assert!(fx.tracker.writes()[1].starts_with("comment T-1"));
}

/// Paused time: the inner write limit is the only tokio timer in this test and firing it is
/// the point, so auto-advance (even while a store call waits on another thread) cannot fire
/// it early relative to anything else; the outbox schedule runs on the fake clock.
#[tokio::test(start_paused = true)]
async fn timed_out_explicit_status_is_queued_and_delivered() {
    let fx = Fx::new().await;
    // the owner closed T-1: a run-driven write leaves it closed
    fx.tracker.push_change(Ticket {
        state: TicketState::Done,
        ..ticket("T-1")
    });
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    assert_eq!(fx.drain().await.done, 1);
    assert_eq!(
        fx.tracker.get("T-1").await.unwrap().state,
        TicketState::Done,
        "a queued run write never reopens"
    );
    // another run write is queued, then `fleet ticket status T-1 review` meets a tracker
    // that never answers
    fx.push(OutboxOp::SetState(TicketState::InProgress)).await;
    let _gate = fx.tracker.gate_next_set_state();
    let r = outbox::set_state_explicit(
        &fx.ctx,
        "demo",
        fx.tracker.clone(),
        "T-1",
        TicketState::Review,
    )
    .await;
    assert_eq!(r, Ok(Explicit::Queued));
    assert_eq!(
        fx.queued().await,
        ["set_state_explicit \"review\""],
        "stale row superseded, explicit intent queued ({r:?})"
    );
    assert_eq!(fx.drain().await.done, 1);
    assert!(fx.queued().await.is_empty());
    assert_eq!(
        fx.tracker.get("T-1").await.unwrap().state,
        TicketState::Review,
        "the queued explicit write reopens"
    );
}

const BROKEN: &str = "# No front matter\n";
const FIXED: &str = "---\ntitle: ok\nstatus: todo\n---\n";

/// Local tickets in the project's folder and a `review` write queued for each.
async fn queue_local(fx: &Fx, ids: &[&str], text: &str) -> FixedOpener {
    let dir = fx.project.root.join(".fleet/tickets");
    for id in ids {
        fs::write(dir.join(format!("{id}.md")), text).unwrap();
        outbox::enqueue(
            &*fx.store,
            &*fx.clock,
            "demo",
            id,
            OutboxOp::SetState(TicketState::Review),
        )
        .await
        .unwrap();
    }
    FixedOpener(Arc::new(LocalTracker::new(dir)))
}

/// `(state, note)` of every review item, oldest first.
async fn item_notes(fx: &Fx) -> Vec<(ReviewState, String)> {
    let mut items = fx.items().await;
    items.sort_by_key(|i| i.id);
    items.into_iter().map(|i| (i.state, i.note)).collect()
}

/// Three ticket files fleet cannot read are one problem of the project, not three items.
#[tokio::test]
async fn unreadable_tickets_raise_one_item_for_the_project() {
    let fx = Fx::with(|c| c.tracker.write_retries = 2).await;
    let local = queue_local(&fx, &["T-11", "T-12", "T-13"], BROKEN).await;
    let rep = outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    assert_eq!((rep.failed, rep.retried), (3, 0), "no retry: {rep:?}");
    assert!(fx.rows().await.is_empty());
    let notes = item_notes(&fx).await;
    assert_eq!(notes.len(), 1, "{notes:#?}");
    for id in ["T-11", "T-12", "T-13"] {
        assert!(notes[0].1.contains(id), "{notes:#?}");
    }
}

#[tokio::test]
async fn a_fixed_ticket_leaves_the_unreadable_item() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11", "T-12"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();

    queue_local(&fx, &["T-11"], FIXED).await;
    assert_eq!(outbox::drain(&fx.ctx, &local, 50).await.unwrap().done, 1);
    let notes = item_notes(&fx).await;
    assert_eq!(notes[0].0, ReviewState::Pending, "{notes:#?}");
    assert!(!notes[0].1.contains("T-11"), "{notes:#?}");
    assert!(notes[0].1.contains("T-12"), "{notes:#?}");

    queue_local(&fx, &["T-12"], FIXED).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let notes = item_notes(&fx).await;
    assert_eq!(notes[0].0, ReviewState::Closed, "{notes:#?}");
}

#[tokio::test]
async fn an_outage_after_the_item_cleared_is_raised_again() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    queue_local(&fx, &["T-11"], FIXED).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let states: Vec<ReviewState> = item_notes(&fx).await.into_iter().map(|n| n.0).collect();
    assert_eq!(states, [ReviewState::Closed, ReviewState::Pending]);
}

#[tokio::test]
async fn the_unreadable_item_lists_a_bounded_number_of_tickets() {
    let fx = Fx::new().await;
    let ids: Vec<String> = (10..35).map(|n| format!("T-{n}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let local = queue_local(&fx, &ids, BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let notes = item_notes(&fx).await;
    assert_eq!(notes.len(), 1, "{notes:#?}");
    assert!(notes[0].1.contains("and 5 more"), "{notes:#?}");
    assert!(!notes[0].1.contains("T-34,"), "{notes:#?}");
}

/// The owner resolves the project's unreadable item by hand.
async fn resolve_item(fx: &Fx) {
    let item = fx
        .items()
        .await
        .into_iter()
        .find(|i| i.state == ReviewState::Pending)
        .unwrap();
    reviewq::set(
        &fx.ctx.hub,
        Some(&ItemRef::Id(item.id)),
        SetOp::Done("seen".into()),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_ticket_broken_again_after_the_item_was_resolved_raises_a_new_one() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    queue_local(&fx, &["T-11"], FIXED).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    // resolving an already closed item is the owner's call too
    let id = fx.items().await[0].id;
    reviewq::set(
        &fx.ctx.hub,
        Some(&ItemRef::Id(id)),
        SetOp::Done("ok".into()),
    )
    .await
    .unwrap();
    queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let states: Vec<ReviewState> = item_notes(&fx).await.into_iter().map(|n| n.0).collect();
    assert_eq!(states, [ReviewState::Reviewed, ReviewState::Pending]);
}

#[tokio::test]
async fn a_write_lost_after_the_item_was_resolved_is_raised_again() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    resolve_item(&fx).await;
    queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let states: Vec<ReviewState> = item_notes(&fx).await.into_iter().map(|n| n.0).collect();
    assert_eq!(states, [ReviewState::Reviewed, ReviewState::Pending]);
}

#[tokio::test]
async fn a_deleted_ticket_does_not_come_back_after_the_item_was_resolved() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    fs::remove_file(fx.project.root.join(".fleet/tickets/T-11.md")).unwrap();
    resolve_item(&fx).await;
    queue_local(&fx, &["T-12"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    let notes = item_notes(&fx).await;
    assert!(notes[1].1.contains("T-12"), "{notes:#?}");
    assert!(!notes[1].1.contains("T-11"), "{notes:#?}");
    queue_local(&fx, &["T-12"], FIXED).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    assert_eq!(item_notes(&fx).await[1].0, ReviewState::Closed);
}

/// A crash after the ticket was recorded and before its item was filed.
#[tokio::test]
async fn a_recorded_ticket_without_an_item_is_raised() {
    let fx = Fx::new().await;
    fx.store
        .meta_set("tracker_unreadable:demo/T-11", "half done")
        .await
        .unwrap();
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    assert_eq!(item_notes(&fx).await.len(), 1);
}

#[tokio::test]
async fn a_ticket_found_deleted_leaves_the_unreadable_item() {
    let fx = Fx::new().await;
    let local = queue_local(&fx, &["T-11"], BROKEN).await;
    outbox::drain(&fx.ctx, &local, 50).await.unwrap();
    fs::remove_file(fx.project.root.join(".fleet/tickets/T-11.md")).unwrap();
    fx.push_for("T-11", OutboxOp::Comment("late".into())).await;
    assert_eq!(outbox::drain(&fx.ctx, &local, 50).await.unwrap().dropped, 1);
    assert_eq!(item_notes(&fx).await[0].0, ReviewState::Closed);
}

/// The worktree is removed right after a passing run closes, before anyone saw the merge:
/// the ticket is still done once its PR is merged.
#[tokio::test]
async fn merge_seen_after_the_worktree_is_gone_enqueues_done() {
    let fx = Fx::new().await;
    let mut p = fx.params();
    p.cwd = None;
    p.worktree = Some(WorktreeReq {
        branch: "feat/1-first".into(),
        base: Some("main".into()),
    });
    let work = fx.work_with(p).await;
    // the PR is seen while the worktree is there
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: false,
        open: true,
    }));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.store.get_run(work.id).await.unwrap().pr, Some(7));
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    git(
        &fx.project.root,
        &[
            "worktree",
            "remove",
            "--force",
            work.cwd.as_deref().unwrap(),
        ],
    );
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: fx.head(),
        base: "main".into(),
        merged: true,
        open: false,
    }));
    fx.forge.set_pr_state(7, PrState::Merged);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(
        fx.queued().await,
        [
            "set_state \"in_progress\"",
            "link_pr \"https://github.com/demo/side/pull/7\"",
            "set_state \"done\""
        ]
    );
}

/// A run started with `--cwd` in another repo: its PR number belongs to that repo, also after
/// the directory is gone.
#[tokio::test]
async fn closed_run_in_another_repo_is_asked_about_there() {
    let fx = Fx::new().await;
    let other = fx.project.root.parent().unwrap().join("other");
    fs::create_dir_all(&other).unwrap();
    git(&other, &["init", "-q", "-b", "feat/x"]);
    git(&other, &["commit", "-q", "--allow-empty", "-m", "i"]);
    let origin = "git@github.com:demo/other.git";
    git(&other, &["remote", "add", "origin", origin]);
    let mut p = fx.params();
    p.cwd = Some(other.display().to_string());
    let work = fx.work_with(p).await;
    fx.forge.set_pr(Some(PrInfo {
        number: 7,
        head_sha: git(&other, &["rev-parse", "HEAD"]),
        base: "main".into(),
        merged: false,
        open: true,
    }));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.store.get_run(work.id).await.unwrap().pr, Some(7));
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    fs::remove_dir_all(&other).unwrap();
    fx.forge.set_pr_state(7, PrState::Merged);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    let asked: Vec<String> = fx
        .forge
        .calls()
        .into_iter()
        .filter(|c| c.starts_with("pr_state"))
        .collect();
    assert_eq!(asked, ["pr_state demo/other 7"]);
}

/// A PR number whose repo was never recorded and whose directory is gone: no `done`.
#[tokio::test]
async fn closed_run_with_an_unknown_repo_is_left_alone() {
    let fx = Fx::new().await;
    let other = fx.project.root.parent().unwrap().join("other");
    fs::create_dir_all(&other).unwrap();
    git(&other, &["init", "-q", "-b", "feat/x"]);
    let mut p = fx.params();
    p.cwd = Some(other.display().to_string());
    let work = fx.work_with(p).await;
    fx.store
        .set_checks(work.id, Some(7), None, Some("abc"))
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.run_ref(), Verdict::Pass, None)
        .await
        .unwrap();
    fs::remove_dir_all(&other).unwrap();
    fx.forge.set_pr_state(7, PrState::Merged);
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert!(fx.store.get_run(work.id).await.unwrap().merged_at.is_none());
}
