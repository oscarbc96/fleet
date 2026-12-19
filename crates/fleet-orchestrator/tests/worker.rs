mod support;

use std::fs;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::protocol::SetParams;
use fleet_orchestrator::spool::{ApplyResult, SpoolOp};
use fleet_orchestrator::state::{RunState, WorkerState};
use fleet_orchestrator::store::Store;
use fleet_orchestrator::worker::{handle_rpc, report_gate, write_status};
use jiff::Timestamp;
use support::TestEnv;
use support::fake_store::FakeStore;
use uuid::Uuid;

fn long_ago() -> Timestamp {
    Timestamp::from_second(1_000_000_000).unwrap()
}

#[test]
fn gate_missing_report() {
    let d = tempfile::tempdir().unwrap();
    let e = report_gate(d.path(), long_ago()).unwrap_err();
    assert!(e.to_string().contains("missing or empty"), "{e}");
    fs::write(d.path().join("report.md"), "").unwrap();
    assert!(
        report_gate(d.path(), long_ago())
            .unwrap_err()
            .to_string()
            .contains("missing or empty")
    );
}

#[test]
fn gate_old_report() {
    let d = tempfile::tempdir().unwrap();
    fs::write(d.path().join("report.md"), "ran `cargo test` -> ok").unwrap();
    let future = Timestamp::try_from(SystemTime::now() + Duration::from_secs(3600)).unwrap();
    let e = report_gate(d.path(), future).unwrap_err();
    assert!(e.to_string().contains("older than this launch"), "{e}");
}

#[test]
fn gate_needs_backtick() {
    let d = tempfile::tempdir().unwrap();
    let rp = d.path().join("report.md");
    fs::write(&rp, "Result: done").unwrap();
    assert!(
        report_gate(d.path(), long_ago())
            .unwrap_err()
            .to_string()
            .contains("no backtick-quoted command")
    );
    fs::write(&rp, "ran `cargo nextest run` -> ok").unwrap();
    report_gate(d.path(), long_ago()).unwrap();
}

#[test]
fn status_file_format() {
    let d = tempfile::tempdir().unwrap();
    write_status(
        d.path(),
        WorkerState::Blocked,
        "need a decision",
        Timestamp::now(),
    )
    .unwrap();
    let text = fs::read_to_string(d.path().join("status")).unwrap();
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("blocked"));
    let l2 = lines.next().unwrap();
    let (stamp, note) = l2.split_at(19);
    assert_eq!(note, " need a decision");
    let b = stamp.as_bytes();
    assert!(
        b[4] == b'-' && b[7] == b'-' && b[10] == b' ' && b[13] == b':' && b[16] == b':',
        "{stamp}"
    );
    assert_eq!(lines.next(), None);
}

#[test]
fn outside_worker_refused() {
    let env = TestEnv::new();
    env.fleet(&["set", "working"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains(
            "FLEET_RUN unset (only inside a fleet worker)",
        ));
}

#[test]
fn set_review_without_report_exits_1_and_spools_nothing() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    env.fleet(&["set", "review"])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .code(1)
        .stderr(predicates::str::contains("missing or empty"));
    assert!(!env.temp.path().join("state/spool.jsonl").exists());
    assert!(!run.join("status").exists());
}

#[tokio::test]
async fn ask_emits_blocked_event() {
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let params = serde_json::json!({"run_dir": "/r", "launch_id": "l1", "question": "which db?", "entry": Uuid::new_v4()});
    handle_rpc(&store.s, "ask", params).await.unwrap();
    assert_eq!(store.state("/r").await, RunState::Blocked);
    let ev = store.events().await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].kind, "BLOCKED");
    assert_eq!(ev[0].payload.as_ref().unwrap()["detail"], "which db?");
    assert!(ev[0].judgment);
}

fn set_params(launch: &str, state: WorkerState) -> SetParams {
    SetParams {
        run_dir: "/r".into(),
        launch_id: launch.into(),
        state,
        note: None,
        verdict: None,
        entry: Uuid::new_v4().to_string(),
    }
}

#[tokio::test]
async fn set_review_live() {
    let dir = tempfile::tempdir().unwrap();
    let rd = dir.path().to_str().unwrap();
    let store = FakeStore::with_run(rd, RunState::Running, "l1").await;
    std::fs::write(
        dir.path().join("report.md"),
        "Acceptance: `cargo test` -> ok\n",
    )
    .unwrap();
    let mut p = set_params("l1", WorkerState::Review);
    p.run_dir = rd.into();
    handle_rpc(&store.s, "set", serde_json::to_value(p).unwrap())
        .await
        .unwrap();
    assert_eq!(store.state(rd).await, RunState::Review);
}

#[tokio::test]
async fn stale_launch_set_is_refused() {
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let run = store.s.run_by_dir("/r").await.unwrap().unwrap();
    store
        .s
        .insert_launch(fleet_orchestrator::store::NewLaunch {
            id: "l2".into(),
            run_id: run.id,
            account: None,
        })
        .await
        .unwrap();
    let p = set_params("l1", WorkerState::Blocked);
    let err = handle_rpc(&store.s, "set", serde_json::to_value(p).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code, 1003, "{}", err.message);
    assert!(
        err.message.contains("stale launch l1, current l2"),
        "{}",
        err.message
    );
    assert_eq!(store.state("/r").await, RunState::Running);
}

#[tokio::test]
async fn live_call_then_replay_applies_once() {
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let p = set_params("l1", WorkerState::Blocked);
    let v = serde_json::to_value(&p).unwrap();
    handle_rpc(&store.s, "set", v.clone()).await.unwrap();
    let again = store
        .s
        .apply_spool_once(&p.entry.to_string(), SpoolOp::Set(p))
        .await
        .unwrap();
    assert_eq!(again, ApplyResult::AlreadyApplied);
}
