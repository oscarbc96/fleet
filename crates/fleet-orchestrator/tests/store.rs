use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::Error;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{AskParams, HookStatusParams, ReportParams, SetParams};
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::*;

fn clock() -> Arc<FakeClock> {
    Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()))
}

async fn open() -> (tempfile::TempDir, Arc<TursoStore>, Arc<FakeClock>) {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let s = TursoStore::open(&dir.path().join("fleet.db"), c.clone())
        .await
        .unwrap();
    s.upsert_project(&Project {
        name: "demo".into(),
        root: PathBuf::from("/x"),
    })
    .await
    .unwrap();
    (dir, Arc::new(s), c)
}

fn new_run(ticket: &str) -> NewRun {
    NewRun {
        project: "demo".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: Some("claude".into()),
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: PathBuf::from("/x/run"),
        rex_session: None,
        priority: 0,
        review_sha: None,
    }
}

fn outcome(launch: &str, run: RunId) -> Outcome {
    Outcome {
        launch_id: launch.into(),
        run_id: run,
        ts: 1,
        project: "demo".into(),
        ticket: "T-1".into(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        started: 1,
        closed: 2,
        duration_s: 1,
        final_state: "closed".into(),
        verdict: Some(Verdict::Pass),
        launches: 1,
        messages: 0,
        note: None,
        tokens: None,
    }
}

#[tokio::test]
async fn second_open_run_refused() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert_eq!(r.attempt, 1);
    assert!(matches!(
        s.insert_run(new_run("T-1")).await,
        Err(Error::RunExists)
    ));
    s.transition(r.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    let r2 = s.insert_run(new_run("T-1")).await.unwrap();
    assert_eq!(r2.attempt, 2);
    let found = s
        .find_run("demo", "T-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.id, r2.id);
}

#[tokio::test]
async fn transition_writes_event() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    let r = s
        .transition(r.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    assert_eq!(r.state, RunState::Spawning);
    let ev = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    let sc: Vec<_> = ev.iter().filter(|e| e.kind == "state_changed").collect();
    assert_eq!(sc.len(), 1);
    assert!(!sc[0].judgment);
    assert_eq!(sc[0].run_id, Some(r.id));
}

#[tokio::test]
async fn refused_transition_leaves_state() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    s.transition(r.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    s.transition(r.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    let before = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap()
        .len();
    assert!(
        s.transition(r.id, RunState::Spawning, Cause::Relaunch, None)
            .await
            .is_err()
    );
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
    assert_eq!(
        s.events_after(0, EventFilter::default(), 100)
            .await
            .unwrap()
            .len(),
        before
    );
}

#[tokio::test]
async fn same_state_worker_set_is_noop() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    s.transition(r.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    s.transition(r.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    let before = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap()
        .len();
    let r = s
        .transition(r.id, RunState::Running, Cause::Worker, None)
        .await
        .unwrap();
    assert_eq!(r.state, RunState::Running);
    assert_eq!(
        s.events_after(0, EventFilter::default(), 100)
            .await
            .unwrap()
            .len(),
        before
    );
}

#[tokio::test]
async fn claim_is_single_owner() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    let (a, b) = tokio::join!(s.claim_queued(r.id), s.claim_queued(r.id));
    let wins = [a.unwrap(), b.unwrap()].iter().filter(|x| **x).count();
    assert_eq!(wins, 1);
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Spawning);
}

#[tokio::test]
async fn outcome_booked_once() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(s.insert_outcome(outcome("l1", r.id)).await.unwrap());
    assert!(!s.insert_outcome(outcome("l1", r.id)).await.unwrap());
    assert!(s.insert_outcome(outcome("l2", r.id)).await.unwrap());
}

#[tokio::test]
async fn cursor_roundtrip() {
    let (_d, s, _) = open().await;
    assert_eq!(s.cursor("dash").await.unwrap(), 0);
    s.set_cursor("dash", 7).await.unwrap();
    assert_eq!(s.cursor("dash").await.unwrap(), 7);
    s.set_cursor("dash", 9).await.unwrap();
    assert_eq!(s.cursor("dash").await.unwrap(), 9);
    assert_eq!(s.cursor("other").await.unwrap(), 0);
}

#[tokio::test]
async fn queue_order() {
    let (_d, s, c) = open().await;
    let a = s.insert_run(new_run("A")).await.unwrap();
    c.advance(Duration::from_secs(5));
    let b = s.insert_run(new_run("B")).await.unwrap();
    c.advance(Duration::from_secs(5));
    let mut hi = new_run("C");
    hi.priority = 5;
    let hi = s.insert_run(hi).await.unwrap();
    let q = s
        .list_runs(RunFilter {
            state: Some(RunState::Queued),
            ..Default::default()
        })
        .await
        .unwrap();
    let ids: Vec<_> = q.iter().map(|r| r.id).collect();
    assert_eq!(ids, vec![hi.id, a.id, b.id]);
}

#[tokio::test]
async fn notify_once_dedupes() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(s.notify_once(r.id, "blocked").await.unwrap());
    assert!(!s.notify_once(r.id, "blocked").await.unwrap());
    assert!(s.notify_once(r.id, "review").await.unwrap());
}

#[tokio::test]
async fn clear_notified_reopens_the_slot() {
    let (_d, s, _) = open().await;
    assert!(s.notify_once(0, "disk_low").await.unwrap());
    s.clear_notified(0, "disk_low").await.unwrap();
    assert!(!s.was_notified(0, "disk_low").await.unwrap());
    assert!(s.notify_once(0, "disk_low").await.unwrap());
    // clearing a slot that is not there is fine
    s.clear_notified(0, "nope").await.unwrap();
}

#[tokio::test]
async fn launch_lifecycle() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    let l = s
        .insert_launch(NewLaunch {
            id: "u1".into(),
            run_id: r.id,
            account: None,
            runtime: None,
            model: None,
        })
        .await
        .unwrap();
    assert_eq!(l.n, 1);
    s.set_launch_rex("u1", Some("w1"), "b1").await.unwrap();
    s.end_launch(
        "u1",
        Verdict::Pass,
        Some(Tokens {
            input: 1,
            output: 2,
            cache_read: 3,
            cache_write: 4,
        }),
    )
    .await
    .unwrap();
    let l2 = s
        .insert_launch(NewLaunch {
            id: "u2".into(),
            run_id: r.id,
            account: None,
            runtime: None,
            model: None,
        })
        .await
        .unwrap();
    assert_eq!(l2.n, 2);
}

/// Store whose clock starts at `at`.
async fn open_at(at: &str) -> (tempfile::TempDir, Arc<TursoStore>, Arc<FakeClock>) {
    let dir = tempfile::tempdir().unwrap();
    let c = Arc::new(FakeClock::new(at.parse().unwrap()));
    let s = TursoStore::open(&dir.path().join("fleet.db"), c.clone())
        .await
        .unwrap();
    s.upsert_project(&Project {
        name: "demo".into(),
        root: PathBuf::from("/x"),
    })
    .await
    .unwrap();
    (dir, Arc::new(s), c)
}

/// A running run of `kind` with one launch; its run dir is a real directory.
async fn running(
    d: &tempfile::TempDir,
    s: &TursoStore,
    ticket: &str,
    kind: RunKind,
    launch: &str,
) -> RunRow {
    let dir = d.path().join("runs").join(ticket);
    std::fs::create_dir_all(&dir).unwrap();
    let mut nr = new_run(ticket);
    nr.kind = kind;
    nr.run_dir = dir;
    let r = s.insert_run(nr).await.unwrap();
    s.transition(r.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    s.transition(r.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    s.insert_launch(NewLaunch {
        id: launch.into(),
        run_id: r.id,
        account: None,
        runtime: None,
        model: None,
    })
    .await
    .unwrap();
    r
}

fn write_report(r: &RunRow, body: &str) {
    std::fs::write(PathBuf::from(&r.run_dir).join("report.md"), body).unwrap();
}

fn set_op(r: &RunRow, launch: &str, state: WorkerState, verdict: Option<Verdict>) -> SpoolOp {
    SpoolOp::Set(SetParams {
        run_dir: r.run_dir.clone(),
        launch_id: launch.into(),
        state,
        note: Some("n".into()),
        verdict,
        entry: uuid::Uuid::new_v4().to_string(),
    })
}

fn refused(r: ApplyResult) -> String {
    match r {
        ApplyResult::Refused(w) => w,
        other => panic!("expected Refused, got {other:?}"),
    }
}

const GOOD_REPORT: &str = "Result: ok\n- `cargo test` -> pass\n";

#[tokio::test]
async fn spool_applied_once() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    write_report(&r, GOOD_REPORT);
    let op = set_op(&r, "l1", WorkerState::Review, None);
    assert_eq!(
        s.apply_spool_once("u-1", op.clone()).await.unwrap(),
        ApplyResult::Applied
    );
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Review);
    assert_eq!(
        s.apply_spool_once("u-1", op).await.unwrap(),
        ApplyResult::AlreadyApplied
    );
}

#[tokio::test]
async fn concurrent_apply_of_one_uuid_applies_once() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let ask = SpoolOp::Ask(AskParams {
        run_dir: r.run_dir.clone(),
        launch_id: "l1".into(),
        question: "q".into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    let (a, b) = tokio::join!(
        s.apply_spool_once("same", ask.clone()),
        s.apply_spool_once("same", ask)
    );
    let mut got = vec![a.unwrap(), b.unwrap()];
    got.sort_by_key(|x| matches!(x, ApplyResult::AlreadyApplied));
    assert_eq!(got, vec![ApplyResult::Applied, ApplyResult::AlreadyApplied]);
    let blocked = s
        .events_after(
            0,
            EventFilter {
                kind: Some("BLOCKED".into()),
                ..Default::default()
            },
            10,
        )
        .await
        .unwrap();
    assert_eq!(blocked.len(), 1);
}

#[tokio::test]
async fn spool_refusals_are_stored_and_replayed() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let w = refused(
        s.apply_spool_once("u-a", set_op(&r, "nope", WorkerState::Working, None))
            .await
            .unwrap(),
    );
    assert_eq!(w, "unknown launch nope");
    s.insert_launch(NewLaunch {
        id: "l2".into(),
        run_id: r.id,
        account: None,
        runtime: None,
        model: None,
    })
    .await
    .unwrap();
    let w = refused(
        s.apply_spool_once("u-b", set_op(&r, "l1", WorkerState::Blocked, None))
            .await
            .unwrap(),
    );
    assert_eq!(w, "stale launch l1, current l2");
    // wrong run_dir for the launch
    let mut other = r.clone();
    other.run_dir = "/elsewhere".into();
    let w = refused(
        s.apply_spool_once("u-c", set_op(&other, "l2", WorkerState::Blocked, None))
            .await
            .unwrap(),
    );
    assert!(w.contains("does not belong"), "{w}");
    // illegal transition: running -> running is a no-op, closing then working is refused
    write_report(&r, GOOD_REPORT);
    s.apply_spool_once("u-d", set_op(&r, "l2", WorkerState::Done, None))
        .await
        .unwrap();
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Closing);
    let op = set_op(&r, "l2", WorkerState::Working, None);
    let first = s.apply_spool_once("u-e", op.clone()).await.unwrap();
    assert!(matches!(first, ApplyResult::Refused(_)), "{first:?}");
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Closing);
    assert_eq!(s.apply_spool_once("u-e", op).await.unwrap(), first);
    assert_eq!(
        s.apply_spool_once("u-a", set_op(&r, "nope", WorkerState::Working, None))
            .await
            .unwrap(),
        ApplyResult::Refused("unknown launch nope".into())
    );
}

#[tokio::test]
async fn spool_same_state_set_is_noop_without_event() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let before = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap()
        .len();
    let res = s
        .apply_spool_once("u-1", set_op(&r, "l1", WorkerState::Working, None))
        .await
        .unwrap();
    assert_eq!(res, ApplyResult::Applied);
    let ev = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    assert_eq!(
        ev.len(),
        before,
        "a same-state set must not emit events: {ev:?}"
    );
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
}

#[tokio::test]
async fn spool_report_gate_refuses() {
    let (d, s, c) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    // missing report
    let w = refused(
        s.apply_spool_once("u-1", set_op(&r, "l1", WorkerState::Review, None))
            .await
            .unwrap(),
    );
    assert!(
        w.starts_with("cannot set review: ") && w.contains("is missing or empty"),
        "{w}"
    );
    // no backtick command
    write_report(&r, "Result: fine, no commands quoted\n");
    let w = refused(
        s.apply_spool_once("u-2", set_op(&r, "l1", WorkerState::Done, None))
            .await
            .unwrap(),
    );
    assert!(
        w.starts_with("cannot set done: ") && w.contains("no backtick-quoted command"),
        "{w}"
    );
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
    // report older than the launch: a later launch starts after the file was written
    write_report(&r, GOOD_REPORT);
    c.advance(Duration::from_secs(60 * 60 * 24 * 365 * 100));
    s.insert_launch(NewLaunch {
        id: "l2".into(),
        run_id: r.id,
        account: None,
        runtime: None,
        model: None,
    })
    .await
    .unwrap();
    let w = refused(
        s.apply_spool_once("u-3", set_op(&r, "l2", WorkerState::Review, None))
            .await
            .unwrap(),
    );
    assert!(w.contains("is older than this launch"), "{w}");
    // a good report passes (launch started in 2020)
    let (d2, s2, _) = open_at("2020-01-01T00:00:00Z").await;
    let r2 = running(&d2, &s2, "T-1", RunKind::Work, "l1").await;
    write_report(&r2, GOOD_REPORT);
    assert_eq!(
        s2.apply_spool_once("u-4", set_op(&r2, "l1", WorkerState::Review, None))
            .await
            .unwrap(),
        ApplyResult::Applied
    );
}

#[tokio::test]
async fn spool_review_done_needs_verdict_and_work_must_not_have_one() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let rv = running(&d, &s, "R-1", RunKind::Review, "l1").await;
    write_report(&rv, GOOD_REPORT);
    let w = refused(
        s.apply_spool_once("u-1", set_op(&rv, "l1", WorkerState::Done, None))
            .await
            .unwrap(),
    );
    assert!(w.contains("verdict"), "{w}");
    assert_eq!(s.get_run(rv.id).await.unwrap().state, RunState::Running);
    let ok = s
        .apply_spool_once(
            "u-2",
            set_op(&rv, "l1", WorkerState::Done, Some(Verdict::Pass)),
        )
        .await
        .unwrap();
    assert_eq!(ok, ApplyResult::Applied);
    let row = s.get_run(rv.id).await.unwrap();
    assert_eq!(
        (row.state, row.verdict.as_deref()),
        (RunState::Closing, Some("pass"))
    );
    // a work run may not carry a verdict
    let wk = running(&d, &s, "W-1", RunKind::Work, "l9").await;
    write_report(&wk, GOOD_REPORT);
    let w = refused(
        s.apply_spool_once(
            "u-3",
            set_op(&wk, "l9", WorkerState::Done, Some(Verdict::Pass)),
        )
        .await
        .unwrap(),
    );
    assert!(w.contains("verdict"), "{w}");
}

#[tokio::test]
async fn spool_blocked_emits_state_changed_then_blocked_judgment() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let start = s.max_event_id().await.unwrap().unwrap();
    let ask = SpoolOp::Ask(AskParams {
        run_dir: r.run_dir.clone(),
        launch_id: "l1".into(),
        question: "which db?".into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    assert_eq!(
        s.apply_spool_once("u-1", ask).await.unwrap(),
        ApplyResult::Applied
    );
    let row = s.get_run(r.id).await.unwrap();
    assert_eq!(row.state, RunState::Blocked);
    assert_eq!(row.waiting_reason.as_deref(), Some("which db?"));
    let ev = s
        .events_after(start, EventFilter::default(), 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 2, "{ev:?}");
    assert_eq!(ev[0].kind, "state_changed");
    assert_eq!(ev[0].payload.as_ref().unwrap()["note"], "which db?");
    assert!(!ev[0].judgment);
    assert_eq!(ev[1].kind, "BLOCKED");
    assert!(ev[1].judgment);
    assert_eq!(ev[1].payload.as_ref().unwrap()["detail"], "which db?");
    assert!(ev[0].id < ev[1].id);
    // a set to blocked behaves the same
    let r2 = running(&d, &s, "T-2", RunKind::Work, "m1").await;
    let start = s.max_event_id().await.unwrap().unwrap();
    s.apply_spool_once("u-2", set_op(&r2, "m1", WorkerState::Blocked, None))
        .await
        .unwrap();
    let kinds: Vec<_> = s
        .events_after(start, EventFilter::default(), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert_eq!(kinds, vec!["state_changed", "BLOCKED"]);
}

fn ask_op(r: &RunRow, launch: &str, q: &str) -> SpoolOp {
    SpoolOp::Ask(AskParams {
        run_dir: r.run_dir.clone(),
        launch_id: launch.into(),
        question: q.into(),
        entry: uuid::Uuid::new_v4().to_string(),
    })
}

#[tokio::test]
async fn ask_on_blocked_run_raises_blocked_only_for_a_new_question() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    s.apply_spool_once("u-1", ask_op(&r, "l1", "which db?"))
        .await
        .unwrap();
    // identical question: nothing emitted
    let start = s.max_event_id().await.unwrap().unwrap();
    s.apply_spool_once("u-2", ask_op(&r, "l1", "which db?"))
        .await
        .unwrap();
    assert!(
        s.events_after(start, EventFilter::default(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    // different question: BLOCKED only, no state_changed, waiting_reason updated
    s.apply_spool_once("u-3", ask_op(&r, "l1", "which host?"))
        .await
        .unwrap();
    let ev = s
        .events_after(start, EventFilter::default(), 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1, "{ev:?}");
    assert_eq!(ev[0].kind, "BLOCKED");
    assert!(ev[0].judgment);
    assert_eq!(ev[0].payload.as_ref().unwrap()["detail"], "which host?");
    let row = s.get_run(r.id).await.unwrap();
    assert_eq!(row.state, RunState::Blocked);
    assert_eq!(row.waiting_reason.as_deref(), Some("which host?"));
}

#[tokio::test]
async fn same_state_done_with_verdict_is_a_noop() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "R-1", RunKind::Review, "l1").await;
    write_report(&r, GOOD_REPORT);
    s.apply_spool_once(
        "u-1",
        set_op(&r, "l1", WorkerState::Done, Some(Verdict::Pass)),
    )
    .await
    .unwrap();
    let start = s.max_event_id().await.unwrap().unwrap();
    let res = s
        .apply_spool_once(
            "u-2",
            set_op(&r, "l1", WorkerState::Done, Some(Verdict::Fail)),
        )
        .await
        .unwrap();
    assert_eq!(res, ApplyResult::Applied);
    let row = s.get_run(r.id).await.unwrap();
    assert_eq!(
        (row.state, row.verdict.as_deref()),
        (RunState::Closing, Some("pass"))
    );
    assert!(
        s.events_after(start, EventFilter::default(), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn spool_report_emits_report_event() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let start = s.max_event_id().await.unwrap().unwrap();
    let rep = SpoolOp::Report(ReportParams {
        run_dir: r.run_dir.clone(),
        launch_id: "l1".into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    assert_eq!(
        s.apply_spool_once("u-1", rep).await.unwrap(),
        ApplyResult::Applied
    );
    let ev = s
        .events_after(start, EventFilter::default(), 10)
        .await
        .unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].kind, "report");
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
}

#[tokio::test]
async fn f9_readers_and_setters() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Review, "l1").await;
    s.insert_launch(NewLaunch {
        id: "l2".into(),
        run_id: r.id,
        account: None,
        runtime: None,
        model: None,
    })
    .await
    .unwrap();
    let ls = s.list_launches(r.id).await.unwrap();
    assert_eq!(
        ls.iter().map(|l| l.id.as_str()).collect::<Vec<_>>(),
        vec!["l1", "l2"]
    );
    s.bump_launch_messages("l2", 2).await.unwrap();
    s.bump_launch_messages("l2", 3).await.unwrap();
    assert_eq!(s.latest_launch(r.id).await.unwrap().unwrap().messages, 5);
    assert!(matches!(
        s.bump_launch_messages("zz", 1).await,
        Err(Error::NotFound(_))
    ));
    let found = s.run_by_dir(&r.run_dir).await.unwrap().unwrap();
    assert_eq!(found.id, r.id);
    assert!(s.run_by_dir("/nowhere").await.unwrap().is_none());
    s.set_run_verdict(r.id, Some(Verdict::Fail)).await.unwrap();
    assert_eq!(
        s.get_run(r.id).await.unwrap().verdict.as_deref(),
        Some("fail")
    );
    s.set_run_verdict(r.id, None).await.unwrap();
    assert!(s.get_run(r.id).await.unwrap().verdict.is_none());
    let ps = s.list_projects().await.unwrap();
    assert_eq!(ps.len(), 1);
    assert_eq!(ps[0].name, "demo");
    assert!(ps[0].adopted_at.is_some());
    s.touch_consumer("dash", 42).await.unwrap();
    s.set_cursor("dash", 9).await.unwrap();
    s.touch_consumer("dash", 99).await.unwrap();
    assert_eq!(s.cursor("dash").await.unwrap(), 9);
    assert_eq!(s.list_consumers().await.unwrap(), vec!["dash"]);
    let raw = s.raw_connection().unwrap();
    let mut rows = raw
        .query("SELECT seen_at FROM consumers WHERE name='dash'", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get_value(0).unwrap(),
        ::turso::Value::Integer(99)
    );
}

#[tokio::test]
async fn was_notified_reads_notify_once() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(!s.was_notified(r.id, "blocked").await.unwrap());
    assert!(s.notify_once(r.id, "blocked").await.unwrap());
    assert!(s.was_notified(r.id, "blocked").await.unwrap());
    assert!(!s.was_notified(r.id, "review").await.unwrap());
}

#[tokio::test]
async fn event_row_serde_roundtrip() {
    let (_d, s, _) = open().await;
    s.append_event(NewEvent {
        project: Some("demo".into()),
        run_id: None,
        ticket: None,
        kind: "k".into(),
        judgment: true,
        payload: Some(serde_json::json!({"a": 1})),
    })
    .await
    .unwrap();
    let ev = s
        .events_after(0, EventFilter::default(), 10)
        .await
        .unwrap()
        .remove(0);
    let back: EventRow = serde_json::from_str(&serde_json::to_string(&ev).unwrap()).unwrap();
    assert_eq!(back, ev);
}

#[tokio::test]
async fn reopen_keeps_data_and_schema_version() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    {
        let s = TursoStore::open(&p, clock()).await.unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: PathBuf::from("/x"),
        })
        .await
        .unwrap();
        s.insert_run(new_run("T-1")).await.unwrap();
    }
    let s = TursoStore::open(&p, clock()).await.unwrap();
    assert_eq!(s.list_runs(RunFilter::default()).await.unwrap().len(), 1);
    // a fresh database and an up to date one need no backup
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(!names.iter().any(|n| n.ends_with(".bak")), "{names:?}");
}

#[tokio::test]
async fn backup_is_readable() {
    let (d, s, _) = open().await;
    s.insert_run(new_run("A")).await.unwrap();
    s.insert_run(new_run("B")).await.unwrap();
    let dest = d.path().join("backup.db");
    s.backup(&dest).await.unwrap();
    let ro = TursoStore::open_read_only(&dest).await.unwrap();
    let a = s.list_runs(RunFilter::default()).await.unwrap();
    let b = ro.list_runs(RunFilter::default()).await.unwrap();
    assert_eq!(a.len(), 2);
    assert_eq!(
        a.iter().map(|r| r.id).collect::<Vec<_>>(),
        b.iter().map(|r| r.id).collect::<Vec<_>>()
    );
    assert!(ro.insert_run(new_run("C")).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vacuum_into_during_open_write_tx() {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    let (d, s, _) = open().await;
    let wc = s.raw_connection().unwrap();
    wc.execute(
        "CREATE TABLE IF NOT EXISTS scratch(id INTEGER PRIMARY KEY, grp INTEGER)",
        (),
    )
    .await
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicI64::new(0));
    let (st, cm) = (stop.clone(), committed.clone());
    // tx_open is true between BEGIN and COMMIT; tx_gen counts BEGINs.
    let tx_open = Arc::new(AtomicBool::new(false));
    let tx_gen = Arc::new(AtomicI64::new(0));
    let (to, tg) = (tx_open.clone(), tx_gen.clone());
    // `hold` asks the writer to park inside its next transaction (two of its three rows
    // written, uncommitted); it sets `parked` there and waits until `hold` is cleared. The
    // backup then runs inside an open write transaction by construction, however long it
    // takes: a fixed window (three 30 ms sleeps) was outlasted by the backup under load.
    let hold = Arc::new(AtomicBool::new(false));
    let parked = Arc::new(AtomicBool::new(false));
    let (ho, pa) = (hold.clone(), parked.clone());
    // Each transaction inserts exactly 3 rows with sleeps in between, so a snapshot
    // that is not a multiple of 3 would mean a partial transaction was copied.
    let writer = tokio::spawn(async move {
        let mut errors = 0u32;
        let mut g = 0;
        while !st.load(Ordering::SeqCst) {
            g += 1;
            let r: Result<(), ::turso::Error> = async {
                wc.execute("BEGIN", ()).await?;
                tg.fetch_add(1, Ordering::SeqCst);
                to.store(true, Ordering::SeqCst);
                for i in 0..3 {
                    wc.execute("INSERT INTO scratch(grp) VALUES (?1)", ::turso::params!(g))
                        .await?;
                    if i == 1 && ho.load(Ordering::SeqCst) {
                        pa.store(true, Ordering::SeqCst);
                        while ho.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        pa.store(false, Ordering::SeqCst);
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                wc.execute("COMMIT", ()).await?;
                to.store(false, Ordering::SeqCst);
                Ok(())
            }
            .await;
            match r {
                Ok(()) => {
                    cm.fetch_add(1, Ordering::SeqCst);
                }
                Err(_) => {
                    errors += 1;
                    let _ = wc.execute("ROLLBACK", ()).await;
                }
            }
        }
        errors
    });
    // Start the backup while a write transaction is open and still open when it returns.
    while committed.load(Ordering::SeqCst) < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    hold.store(true, Ordering::SeqCst);
    while !parked.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let gen_before = tx_gen.load(Ordering::SeqCst);
    let dest = d.path().join("snap.db");
    // the writer stays parked until the backup returns: a backup that waited for the open
    // transaction to finish would never return, so the timeout only turns that into a failure
    tokio::time::timeout(Duration::from_secs(60), s.backup(&dest))
        .await
        .expect("backup waited for the open write transaction")
        .unwrap();
    assert!(
        tx_open.load(Ordering::SeqCst) && tx_gen.load(Ordering::SeqCst) == gen_before,
        "the writer transaction was not open for the whole backup"
    );
    hold.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.store(true, Ordering::SeqCst);
    let errors = writer.await.unwrap();
    assert_eq!(errors, 0, "writer saw errors");

    let snap = ::turso::Builder::new_local(dest.to_str().unwrap())
        .experimental_vacuum(true)
        .build()
        .await
        .unwrap()
        .connect()
        .unwrap();
    let scalar = |sql: &'static str| {
        let snap = snap.clone();
        async move {
            let mut rows = snap.query(sql, ()).await.unwrap();
            rows.next().await.unwrap().unwrap().get_value(0).unwrap()
        }
    };
    assert_eq!(
        scalar("PRAGMA integrity_check").await,
        ::turso::Value::Text("ok".into())
    );
    let ::turso::Value::Integer(n) = scalar("SELECT count(*) FROM scratch").await else {
        panic!()
    };
    let ::turso::Value::Integer(groups) = scalar("SELECT count(DISTINCT grp) FROM scratch").await
    else {
        panic!()
    };
    let ::turso::Value::Integer(max_grp) = scalar("SELECT max(grp) FROM scratch").await else {
        panic!()
    };
    assert!(n > 0, "backup is empty");
    assert_eq!(groups, n / 3, "groups are not whole");
    assert_eq!(max_grp, n / 3, "a committed group is missing");
    assert_eq!(n % 3, 0, "backup holds a partial transaction ({n} rows)");
    assert!(
        n <= 3 * committed.load(Ordering::SeqCst),
        "backup has uncommitted rows"
    );
}

#[tokio::test]
async fn dropped_write_future_rolls_back() {
    let (_d, s, _) = open().await;
    let r = tokio::time::timeout(Duration::from_millis(50), s.stall_in_write_tx()).await;
    assert!(r.is_err(), "the stalled write should have timed out");
    // The next write succeeds and the uncommitted event is not visible.
    let run = s.insert_run(new_run("T-1")).await.unwrap();
    let ev = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    assert!(
        ev.iter().all(|e| e.kind != "stalled"),
        "uncommitted row leaked: {ev:?}"
    );
    assert!(ev.iter().any(|e| e.run_id == Some(run.id)));
    // Reads after a dropped write also see committed state only.
    let r = tokio::time::timeout(Duration::from_millis(50), s.stall_in_write_tx()).await;
    assert!(r.is_err());
    let ev = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    assert!(ev.iter().all(|e| e.kind != "stalled"));
}

#[tokio::test]
async fn program_status_set_and_clear() {
    let (_d, s, c) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(r.prog_state.is_none() && r.prog_at.is_none());
    s.set_program_status(r.id, Some("running"), Some("build"), Some("compiling"))
        .await
        .unwrap();
    let r = s.get_run(r.id).await.unwrap();
    assert_eq!(r.prog_state.as_deref(), Some("running"));
    assert_eq!(r.prog_kind.as_deref(), Some("build"));
    assert_eq!(r.prog_msg.as_deref(), Some("compiling"));
    assert_eq!(r.prog_at, Some(c.now().as_second()));
    s.set_program_status(r.id, None, None, None).await.unwrap();
    let r = s.get_run(r.id).await.unwrap();
    assert!(
        r.prog_state.is_none()
            && r.prog_kind.is_none()
            && r.prog_msg.is_none()
            && r.prog_at.is_none()
    );
    assert!(matches!(
        s.set_program_status(999, None, None, None).await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn waiting_reason_set_and_clear() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(r.waiting_reason.is_none());
    s.set_waiting_reason(r.id, Some("limit".into()))
        .await
        .unwrap();
    assert_eq!(
        s.get_run(r.id).await.unwrap().waiting_reason.as_deref(),
        Some("limit")
    );
    s.set_waiting_reason(r.id, None).await.unwrap();
    assert!(s.get_run(r.id).await.unwrap().waiting_reason.is_none());
    assert!(matches!(
        s.set_waiting_reason(999, None).await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn latest_launch_is_highest_n() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    assert!(s.latest_launch(r.id).await.unwrap().is_none());
    for id in ["u1", "u2"] {
        s.insert_launch(NewLaunch {
            id: id.into(),
            run_id: r.id,
            account: None,
            runtime: None,
            model: None,
        })
        .await
        .unwrap();
    }
    let l = s.latest_launch(r.id).await.unwrap().unwrap();
    assert_eq!((l.id.as_str(), l.n), ("u2", 2));
}

#[tokio::test]
async fn index_violation_maps_to_run_exists_other_constraints_do_not() {
    let (_d, s, _) = open().await;
    s.insert_run(new_run("T-1")).await.unwrap();
    let raw = s.raw_connection().unwrap();
    let ins = "INSERT INTO runs(project,ticket,kind,attempt,state,exec,run_dir) VALUES ('demo','T-1','work',?1,'queued','local','/x')";
    // different attempt: only the partial unique index fires
    let e = raw.execute(ins, ::turso::params!(2)).await.unwrap_err();
    eprintln!("index violation message: {e}");
    // same attempt closed: only the (project,ticket,kind,attempt) constraint fires
    let ins2 = "INSERT INTO runs(project,ticket,kind,attempt,state,exec,run_dir) VALUES ('demo','T-1','work',1,'closed','local','/x')";
    let e2 = raw.execute(ins2, ()).await.unwrap_err();
    eprintln!("attempt violation message: {e2}");
    assert!(fleet_orchestrator::store::turso::is_one_open_run_violation(
        &e.to_string()
    ));
    assert!(!fleet_orchestrator::store::turso::is_one_open_run_violation(&e2.to_string()));
}

#[tokio::test]
async fn meta_roundtrip() {
    let (_d, s, _) = open().await;
    assert_eq!(s.meta_get("k").await.unwrap(), None);
    s.meta_set("k", "v1").await.unwrap();
    s.meta_set("k", "v2").await.unwrap();
    assert_eq!(s.meta_get("k").await.unwrap().as_deref(), Some("v2"));
    assert_eq!(s.meta_get("other").await.unwrap(), None);
}

#[tokio::test]
async fn list_consumers_sorted() {
    let (_d, s, _) = open().await;
    assert!(s.list_consumers().await.unwrap().is_empty());
    s.set_cursor("zeta", 1).await.unwrap();
    s.set_cursor("alpha", 2).await.unwrap();
    assert_eq!(s.list_consumers().await.unwrap(), vec!["alpha", "zeta"]);
}

#[tokio::test]
async fn mark_adopted_sets_time_and_upsert_keeps_it() {
    let (_d, s, c) = open().await;
    c.advance(Duration::from_secs(60));
    s.mark_adopted("demo").await.unwrap();
    let t = c.now().as_second();
    c.advance(Duration::from_secs(60));
    s.upsert_project(&Project {
        name: "demo".into(),
        root: PathBuf::from("/y"),
    })
    .await
    .unwrap();
    let raw = s.raw_connection().unwrap();
    let mut rows = raw
        .query(
            "SELECT adopted_at, root FROM projects WHERE name='demo'",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get_value(0).unwrap(), ::turso::Value::Integer(t));
    assert_eq!(row.get_value(1).unwrap(), ::turso::Value::Text("/y".into()));
    assert!(matches!(
        s.mark_adopted("nope").await,
        Err(Error::NotFound(_))
    ));
}

#[tokio::test]
async fn max_event_id_tracks_appends() {
    let (_d, s, _) = open().await;
    assert_eq!(s.max_event_id().await.unwrap(), None);
    let ev = |k: &str| NewEvent {
        project: None,
        run_id: None,
        ticket: None,
        kind: k.into(),
        judgment: false,
        payload: None,
    };
    let a = s.append_event(ev("a")).await.unwrap();
    assert_eq!(s.max_event_id().await.unwrap(), Some(a));
    let b = s.append_event(ev("b")).await.unwrap();
    assert!(b > a);
    assert_eq!(s.max_event_id().await.unwrap(), Some(b));
}

#[tokio::test]
async fn check_columns_default_empty() {
    let (_d, s, _c) = open().await;
    let run = s.insert_run(new_run("T-1")).await.unwrap();
    assert_eq!(run.pr, None);
    assert_eq!(run.checks, None);
    assert_eq!(run.checks_sha, None);
    assert_eq!((run.ci_reruns, run.fix_rounds), (0, 0));
    assert_eq!(run.merged_at, None);
}

#[tokio::test]
async fn set_checks_and_counters() {
    use fleet_orchestrator::forge::CheckState;
    let (_d, s, c) = open().await;
    let run = s.insert_run(new_run("T-1")).await.unwrap();
    s.set_checks(run.id, Some(7), Some(CheckState::Red), Some("aaa"))
        .await
        .unwrap();
    let r = s.get_run(run.id).await.unwrap();
    assert_eq!(r.pr, Some(7));
    assert_eq!(r.checks.as_deref(), Some("red"));
    assert_eq!(r.checks_sha.as_deref(), Some("aaa"));
    // rerun counter: counts per sha, resets on a new one
    assert_eq!(s.bump_ci_rerun(run.id, "aaa").await.unwrap(), 1);
    assert_eq!(s.bump_ci_rerun(run.id, "aaa").await.unwrap(), 2);
    assert_eq!(s.bump_ci_rerun(run.id, "bbb").await.unwrap(), 1);
    s.set_checks(run.id, None, Some(CheckState::Pending), Some("ccc"))
        .await
        .unwrap();
    let r = s.get_run(run.id).await.unwrap();
    assert_eq!(r.pr, Some(7), "None keeps the column");
    assert_eq!((r.checks.as_deref(), r.ci_reruns), (Some("pending"), 0));
    assert_eq!(s.bump_fix_round(run.id).await.unwrap(), 1);
    assert_eq!(s.bump_fix_round(run.id).await.unwrap(), 2);
    c.advance(Duration::from_secs(5));
    s.set_merged_at(run.id).await.unwrap();
    assert!(s.get_run(run.id).await.unwrap().merged_at.is_some());
}

#[tokio::test]
async fn review_items_listed_per_project() {
    let (_d, s, _c) = open().await;
    let run = s.insert_run(new_run("T-1")).await.unwrap();
    s.add_review_item("demo", run.id, "ready-to-merge", "ready to merge: PR #7")
        .await
        .unwrap();
    let all = s.list_review_items(None).await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].text, "ready to merge: PR #7");
    assert_eq!(all[0].run_id, run.id);
    assert!(s.list_review_items(Some("other")).await.unwrap().is_empty());
}

#[tokio::test]
async fn reopening_keeps_check_columns() {
    use fleet_orchestrator::forge::CheckState;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("fleet.db");
    let id = {
        let s = TursoStore::open(&db, clock()).await.unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: PathBuf::from("/x"),
        })
        .await
        .unwrap();
        let run = s.insert_run(new_run("T-1")).await.unwrap();
        s.set_checks(run.id, Some(3), Some(CheckState::Green), Some("abc"))
            .await
            .unwrap();
        run.id
    };
    // the migration runs again on open and does not fail or lose the columns
    let s = TursoStore::open(&db, clock()).await.unwrap();
    let r = s.get_run(id).await.unwrap();
    assert_eq!((r.pr, r.checks.as_deref()), (Some(3), Some("green")));
}

#[tokio::test]
async fn replayed_op_older_than_the_last_state_change_is_refused() {
    let (d, s, c) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let t0 = c.now().as_second();
    c.advance(Duration::from_secs(10));
    s.apply_spool_once("live-1", set_op(&r, "l1", WorkerState::Blocked, None))
        .await
        .unwrap();
    c.advance(Duration::from_secs(10));
    // the owner answered and the worker went back to work, live, at t0 + 20
    s.apply_spool_once("live-2", set_op(&r, "l1", WorkerState::Working, None))
        .await
        .unwrap();
    c.advance(Duration::from_secs(100));
    // a `blocked` spooled at t0 + 15 (before the live working) must not rewind the run
    let stale = s
        .apply_spool_at(
            "old-1",
            set_op(&r, "l1", WorkerState::Blocked, None),
            Some((t0 + 15) * 1000),
        )
        .await
        .unwrap();
    assert!(refused(stale).starts_with("stale op"), "stale set");
    let stale_ask = SpoolOp::Ask(AskParams {
        run_dir: r.run_dir.clone(),
        launch_id: "l1".into(),
        question: "still there?".into(),
        entry: "old-2".into(),
    });
    let stale_ask = s
        .apply_spool_at("old-2", stale_ask, Some((t0 + 15) * 1000))
        .await
        .unwrap();
    assert!(refused(stale_ask).starts_with("stale op"), "stale ask");
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
    // a refusal is stored like any other: replaying it again says the same
    assert!(matches!(
        s.apply_spool_at(
            "old-1",
            set_op(&r, "l1", WorkerState::Blocked, None),
            Some((t0 + 15) * 1000)
        )
        .await
        .unwrap(),
        ApplyResult::Refused(_)
    ));
}

#[tokio::test]
async fn replay_in_file_order_keeps_every_entry_that_followed_the_last_change() {
    let (d, s, c) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let t0 = c.now().as_second();
    // fleetd was away for an hour; two entries were spooled in order, replayed now
    c.advance(Duration::from_secs(3600));
    let first = s
        .apply_spool_at(
            "e-1",
            set_op(&r, "l1", WorkerState::Blocked, None),
            Some((t0 + 5) * 1000),
        )
        .await
        .unwrap();
    assert_eq!(first, ApplyResult::Applied);
    let second = s
        .apply_spool_at(
            "e-2",
            set_op(&r, "l1", WorkerState::Working, None),
            Some((t0 + 9) * 1000),
        )
        .await
        .unwrap();
    assert_eq!(second, ApplyResult::Applied);
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
}

struct Recording(std::sync::Mutex<Vec<(String, RunState)>>);

#[async_trait::async_trait]
impl fleet_orchestrator::spool::SetHook for Recording {
    async fn after_set(&self, p: &SetParams, was: RunState) -> bool {
        self.0.lock().unwrap().push((p.entry.clone(), was));
        true
    }
}

#[tokio::test]
async fn hook_lost_to_a_crash_runs_when_the_entry_is_replayed() {
    use fleet_orchestrator::spool::apply_op_at;
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    write_report(&r, GOOD_REPORT);
    let hook = Recording(Default::default());
    // live: applied, then fleetd died before the hook ran (the hook is simply not called)
    let op = set_op(&r, "l1", WorkerState::Review, None);
    assert_eq!(
        s.apply_spool_once("lost", op.clone()).await.unwrap(),
        ApplyResult::Applied
    );
    // the worker got no answer and spooled the same entry: its replay is a duplicate, and
    // the missing hook runs now
    let res = apply_op_at(&*s, "lost", op.clone(), None, Some(&hook))
        .await
        .unwrap();
    assert_eq!(res, ApplyResult::AlreadyApplied);
    assert_eq!(hook.0.lock().unwrap().len(), 1);
    // and only once
    apply_op_at(&*s, "lost", op, None, Some(&hook))
        .await
        .unwrap();
    assert_eq!(hook.0.lock().unwrap().len(), 1);
}

// ---- schema v4 ----

async fn user_version(p: &std::path::Path) -> i64 {
    let db = ::turso::Builder::new_local(&p.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    let mut rows = c.query("PRAGMA user_version", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get_value(0).unwrap().as_integer().copied().unwrap()
}

#[tokio::test]
async fn migrates_v3_to_v4() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    {
        // a v3 file: the three M1 migrations applied by hand
        let db = ::turso::Builder::new_local(&p.to_string_lossy())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        for sql in [
            include_str!("../src/store/schema.sql"),
            include_str!("../src/store/schema_v2.sql"),
            include_str!("../src/store/schema_v3.sql"),
        ] {
            for stmt in sql.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
                c.execute(stmt, ()).await.unwrap();
            }
        }
        c.execute("PRAGMA user_version = 3", ()).await.unwrap();
        c.execute("INSERT INTO projects(name, root) VALUES ('demo', '/x')", ())
            .await
            .unwrap();
        c.execute(
            "INSERT INTO runs(project, ticket, kind, attempt, state, exec, run_dir, priority) \
             VALUES ('demo', 'T-1', 'work', 1, 'queued', 'local', '/x/run', 0)",
            (),
        )
        .await
        .unwrap();
        c.execute(
            "INSERT INTO launches(id, run_id, n, started_at) VALUES ('l0', 1, 1, 5)",
            (),
        )
        .await
        .unwrap();
    }
    assert_eq!(user_version(&p).await, 3);
    let s = TursoStore::open(&p, clock()).await.unwrap();
    drop(s);
    assert_eq!(user_version(&p).await, 4);
    // the pre-migration copy is what a downgrade restores
    let bak = dir.path().join("fleet.db.v3.bak");
    assert!(bak.exists(), "backup of the v3 file");
    assert_eq!(user_version(&bak).await, 3);
    let s = TursoStore::open(&p, clock()).await.unwrap();
    let r = s.list_runs(RunFilter::default()).await.unwrap().remove(0);
    assert_eq!(
        (r.exec_host, r.stalled_at, r.limited_until, r.fail_kind),
        (None, None, None, None)
    );
    let l = s.list_launches(r.id).await.unwrap().remove(0);
    assert_eq!((l.runtime, l.model), (None, None));
    assert!(s.list_janitor_actions(10).await.unwrap().is_empty());
}

#[tokio::test]
async fn remote_exec_round_trip() {
    let (_d, s, _) = open().await;
    let mut nr = new_run("T-1");
    nr.exec = ExecLevel::Remote;
    nr.exec_host = Some("vm".into());
    let r = s.insert_run(nr).await.unwrap();
    assert_eq!(
        (r.exec, r.exec_host.as_deref()),
        (ExecLevel::Remote, Some("vm"))
    );
    let back = s.get_run(r.id).await.unwrap();
    assert_eq!(back.exec, ExecLevel::Remote);
    assert_eq!(back.exec_host.as_deref(), Some("vm"));
}

#[tokio::test]
async fn stalled_and_limited_set_and_clear() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    s.set_stalled(r.id, Some(111)).await.unwrap();
    s.set_limited_until(r.id, Some(222)).await.unwrap();
    s.set_fail_kind(r.id, Some("billing_error")).await.unwrap();
    let g = s.get_run(r.id).await.unwrap();
    assert_eq!(
        (g.stalled_at, g.limited_until, g.fail_kind.as_deref()),
        (Some(111), Some(222), Some("billing_error"))
    );
    s.set_stalled(r.id, None).await.unwrap();
    s.set_limited_until(r.id, None).await.unwrap();
    s.set_fail_kind(r.id, None).await.unwrap();
    let g = s.get_run(r.id).await.unwrap();
    assert_eq!(
        (g.stalled_at, g.limited_until, g.fail_kind),
        (None, None, None)
    );
    assert!(s.set_stalled(999, Some(1)).await.is_err());
}

#[tokio::test]
async fn launch_books_runtime_and_model() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    let l = s
        .insert_launch(NewLaunch {
            id: "u1".into(),
            run_id: r.id,
            account: None,
            runtime: Some("claude".into()),
            model: Some("opus".into()),
        })
        .await
        .unwrap();
    assert_eq!(
        (l.runtime.as_deref(), l.model.as_deref()),
        (Some("claude"), Some("opus"))
    );
    let again = s.list_launches(r.id).await.unwrap().remove(0);
    assert_eq!(again, l);
}

#[tokio::test]
async fn janitor_actions_newest_first() {
    let (_d, s, _) = open().await;
    for (i, kind) in ["worktree", "target", "log"].into_iter().enumerate() {
        let id = s
            .insert_janitor_action(JanitorAction {
                id: 0,
                ts: 100 + i as i64,
                kind: kind.into(),
                path: format!("/x/{kind}"),
                bytes: 1000 * (i as u64 + 1),
                dry_run: i == 1,
                result: "ok".into(),
            })
            .await
            .unwrap();
        assert!(id > 0);
    }
    let all = s.list_janitor_actions(10).await.unwrap();
    assert_eq!(
        all.iter().map(|a| a.kind.as_str()).collect::<Vec<_>>(),
        ["log", "target", "worktree"]
    );
    assert!(all[1].dry_run && !all[0].dry_run);
    assert_eq!(all[0].bytes, 3000);
    assert_eq!(s.list_janitor_actions(2).await.unwrap().len(), 2);
}

fn status_op(r: &RunRow, launch: &str, entry: &str, msg: Option<&str>) -> SpoolOp {
    SpoolOp::Status(HookStatusParams {
        run_dir: r.run_dir.clone(),
        launch_id: launch.into(),
        state: "error".into(),
        kind: Some("billing_error".into()),
        msg: msg.map(Into::into),
        entry: entry.into(),
    })
}

#[tokio::test]
async fn status_op_sets_program_status() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let op = status_op(
        &r,
        "l1",
        "e1",
        Some("key sk-abcdefghijklmnopqrstuvwxyz0123456789 rejected"),
    );
    assert_eq!(
        s.apply_spool_once("e1", op).await.unwrap(),
        ApplyResult::Applied
    );
    let g = s.get_run(r.id).await.unwrap();
    assert_eq!(g.state, RunState::Running, "no run transition");
    assert_eq!(g.prog_state.as_deref(), Some("error"));
    assert_eq!(g.prog_kind.as_deref(), Some("billing_error"));
    let msg = g.prog_msg.unwrap();
    assert!(
        msg.contains("[redacted]") && !msg.contains("sk-abc"),
        "{msg}"
    );
}

#[tokio::test]
async fn status_op_from_stale_launch_refused() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    s.insert_launch(NewLaunch {
        id: "l2".into(),
        run_id: r.id,
        account: None,
        runtime: None,
        model: None,
    })
    .await
    .unwrap();
    let res = s
        .apply_spool_once("e1", status_op(&r, "l1", "e1", None))
        .await
        .unwrap();
    assert!(refused(res).starts_with("stale launch"));
    assert_eq!(s.get_run(r.id).await.unwrap().prog_state, None);
}

#[tokio::test]
async fn status_op_replayed_once() {
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let op = status_op(&r, "l1", "e1", Some("one"));
    assert_eq!(
        s.apply_spool_once("e1", op.clone()).await.unwrap(),
        ApplyResult::Applied
    );
    s.set_program_status(r.id, None, None, None).await.unwrap();
    assert_eq!(
        s.apply_spool_once("e1", op).await.unwrap(),
        ApplyResult::AlreadyApplied
    );
    assert_eq!(
        s.get_run(r.id).await.unwrap().prog_state,
        None,
        "not re-applied"
    );
}

#[tokio::test]
async fn close_failed_single_transaction() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    s.transition(r.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    s.transition(r.id, RunState::Failed, Cause::SpawnFailed, None)
        .await
        .unwrap();
    // a second step that is refused rolls the first back: never stuck on `closing`
    let bad = s
        .transition_chain(
            r.id,
            &[
                (RunState::Closing, Cause::Close),
                (RunState::Running, Cause::Close),
            ],
            None,
        )
        .await;
    assert!(bad.is_err());
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Failed);
    let done = s
        .transition_chain(
            r.id,
            &[
                (RunState::Closing, Cause::Close),
                (RunState::Closed, Cause::Close),
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(done.state, RunState::Closed);
}

#[tokio::test]
async fn replayed_op_in_the_same_second_as_a_newer_change_is_refused() {
    let (d, s, c) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    c.advance(Duration::from_secs(10));
    let t_ms = c.now().as_millisecond();
    c.advance(Duration::from_millis(300));
    s.apply_spool_once("live-1", set_op(&r, "l1", WorkerState::Blocked, None))
        .await
        .unwrap();
    c.advance(Duration::from_secs(5));
    // spooled 200 ms before the live change, inside the same wall-clock second
    let stale = s
        .apply_spool_at(
            "old-1",
            set_op(&r, "l1", WorkerState::Working, None),
            Some(t_ms + 100),
        )
        .await
        .unwrap();
    assert!(refused(stale).starts_with("stale op"));
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Blocked);
}

struct NoHook(std::sync::Mutex<u32>);

#[async_trait::async_trait]
impl fleet_orchestrator::spool::SetHook for NoHook {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        *self.0.lock().unwrap() += 1;
        true
    }
}

#[tokio::test]
async fn set_review_refused_by_the_report_gate_never_reaches_the_hook() {
    use fleet_orchestrator::spool::apply_op_at;
    let (d, s, _) = open_at("2020-01-01T00:00:00Z").await;
    let r = running(&d, &s, "T-1", RunKind::Work, "l1").await;
    let hook = NoHook(Default::default());
    // no report.md: the gate refuses, so no reviewer is queued and nothing is marked done
    let op = set_op(&r, "l1", WorkerState::Review, None);
    let res = apply_op_at(&*s, "gate-1", op, None, Some(&hook))
        .await
        .unwrap();
    assert!(refused(res).starts_with("cannot set review: "));
    assert_eq!(*hook.0.lock().unwrap(), 0);
    assert_eq!(s.get_run(r.id).await.unwrap().state, RunState::Running);
    assert!(s.meta_get("set_hook_done/gate-1").await.unwrap().is_none());
}

#[tokio::test]
async fn scheduler_relaunch_count_uses_stable_cause_and_skips_null() {
    let (_d, s, _) = open().await;
    let r = s.insert_run(new_run("T-1")).await.unwrap();
    for id in ["u1", "u2", "u3", "u4"] {
        s.insert_launch(NewLaunch {
            id: id.into(),
            run_id: r.id,
            account: None,
            runtime: None,
            model: None,
        })
        .await
        .unwrap();
    }
    assert_eq!(Cause::Scheduler.as_str(), "scheduler");
    s.set_launch_cause("u2", Cause::Scheduler.as_str())
        .await
        .unwrap();
    s.set_launch_cause("u3", Cause::Relaunch.as_str())
        .await
        .unwrap();
    // u4 keeps a NULL cause: it must not count
    assert_eq!(s.count_scheduler_relaunches(r.id, 0).await.unwrap(), 1);
}
