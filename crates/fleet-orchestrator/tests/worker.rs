mod support;

use std::fs;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::spool::{ApplyResult, SpoolOp};
use fleet_orchestrator::state::{RunState, WorkerState};
use fleet_orchestrator::store::Store;
use fleet_orchestrator::worker::{handle_rpc, report_gate, write_status};
use jiff::Timestamp;
use support::TestEnv;
use support::fake_store::{FakeStore, set_params};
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
            claude_home: None,
            id: "l2".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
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

use fleet_orchestrator::state::Cause;

/// A running run moved to `spawning` (a relaunch), as a worker of the new launch sees it.
async fn spawning_store() -> FakeStore {
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let run = store.s.run_by_dir("/r").await.unwrap().unwrap();
    store
        .s
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    store
}

#[tokio::test]
async fn worker_ask_on_a_spawning_run_waits_for_running() {
    let store = spawning_store().await;
    let run = store.s.run_by_dir("/r").await.unwrap().unwrap();
    let params = serde_json::json!({"run_dir": "/r", "launch_id": "l1", "question": "which db?", "entry": Uuid::new_v4()});
    let (res, ()) = tokio::join!(handle_rpc(&store.s, "ask", params), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        store
            .s
            .transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
    res.expect("the set waits, it is not refused");
    assert_eq!(store.state("/r").await, RunState::Blocked);
}

#[tokio::test]
async fn worker_set_done_on_a_spawning_run_waits_for_running() {
    let dir = tempfile::tempdir().unwrap();
    let rd = dir.path().to_str().unwrap();
    let store = FakeStore::with_run(rd, RunState::Running, "l1").await;
    // written after the launch exists: the report gate refuses a report older than the launch
    fs::write(dir.path().join("report.md"), "ran `cargo test` -> ok\n").unwrap();
    let run = store.s.run_by_dir(rd).await.unwrap().unwrap();
    store
        .s
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    let mut p = set_params("l1", WorkerState::Done);
    p.run_dir = rd.into();
    let (res, ()) = tokio::join!(
        handle_rpc(&store.s, "set", serde_json::to_value(p).unwrap()),
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            store
                .s
                .transition(run.id, RunState::Running, Cause::SpawnOk, None)
                .await
                .unwrap();
        }
    );
    res.expect("the set waits, it is not refused");
    assert_eq!(store.state(rd).await, RunState::Closing);
}

#[tokio::test]
async fn spawning_wait_is_bounded() {
    let store = spawning_store().await;
    let params = serde_json::json!({"run_dir": "/r", "launch_id": "l1", "question": "q", "entry": Uuid::new_v4()});
    let t0 = std::time::Instant::now();
    let e = fleet_orchestrator::worker::handle_rpc_waiting(
        &store.s,
        "ask",
        params,
        None,
        Duration::from_millis(300),
    )
    .await
    .unwrap_err();
    assert!(t0.elapsed() >= Duration::from_millis(300));
    assert!(t0.elapsed() < Duration::from_secs(5));
    assert!(e.message.contains("not allowed"), "{}", e.message);
    assert_eq!(store.state("/r").await, RunState::Spawning);
}

/// A daemon handler that serves `handle_rpc_waiting` over the real socket.
struct Held(std::sync::Arc<FakeStore>);

#[async_trait::async_trait]
impl fleet_orchestrator::rpc::server::Handler for Held {
    async fn handle(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, fleet_orchestrator::protocol::RpcError> {
        fleet_orchestrator::worker::handle_rpc_waiting(
            &self.0.s,
            method,
            params,
            None,
            Duration::from_secs(20),
        )
        .await
    }
}

#[test]
fn live_set_waits_out_a_spawning_run_past_the_default_read_timeout() {
    use fleet_orchestrator::spool::SpoolEntry;
    use fleet_orchestrator::state::Cause;
    use fleet_orchestrator::worker::{SET_TIMEOUT, Sent, submit_within};
    let state = tempfile::tempdir().unwrap();
    let sd = state.path().to_str().unwrap().to_owned();
    let paths = fleet_orchestrator::paths::Paths::from_lookup(|k| {
        (k == "FLEET_STATE_DIR").then(|| sd.clone())
    });
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (store, run_id) = rt.block_on(async {
        let s = spawning_store().await;
        let id = s.s.run_by_dir("/r").await.unwrap().unwrap().id;
        (std::sync::Arc::new(s), id)
    });
    let bound = {
        let _g = rt.enter();
        fleet_orchestrator::rpc::server::bind(&paths).unwrap()
    };
    let h: std::sync::Arc<dyn fleet_orchestrator::rpc::server::Handler> =
        std::sync::Arc::new(Held(store.clone()));
    let p2 = paths.clone();
    rt.spawn(async move {
        let _ = fleet_orchestrator::rpc::server::serve_bound(&p2, bound, h).await;
    });
    // the run leaves `spawning` after 3 s: longer than the 2 s socket read timeout
    let s2 = store.clone();
    rt.spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        s2.s.transition(run_id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
    let uuid = Uuid::new_v4();
    let entry = SpoolEntry {
        uuid,
        ts: Timestamp::now(),
        op: SpoolOp::Ask(fleet_orchestrator::protocol::AskParams {
            run_dir: "/r".into(),
            launch_id: "l1".into(),
            question: "which db?".into(),
            entry: uuid.to_string(),
        }),
    };
    let sent = submit_within(&paths, entry, SET_TIMEOUT).unwrap();
    assert_eq!(sent, Sent::Live, "held by the daemon, not timed out");
    assert!(!paths.spool_path.exists(), "nothing was spooled");
    let st = rt.block_on(store.state("/r"));
    assert_eq!(st, RunState::Blocked, "the transition applied once running");
}

#[tokio::test]
async fn set_failed_needs_no_report() {
    let dir = tempfile::tempdir().unwrap();
    let rd = dir.path().to_str().unwrap();
    let store = FakeStore::with_run(rd, RunState::Running, "l1").await;
    assert!(!dir.path().join("report.md").exists());
    let mut p = set_params("l1", WorkerState::Failed);
    p.run_dir = rd.into();
    handle_rpc(&store.s, "set", serde_json::to_value(p).unwrap())
        .await
        .unwrap();
    assert_eq!(store.state(rd).await, RunState::Failed);
}

#[test]
fn gate_names_a_linked_report() {
    let d = tempfile::tempdir().unwrap();
    let real = d.path().join("real.md");
    fs::write(&real, "ran `ls` -> ok").unwrap();
    std::os::unix::fs::symlink(&real, d.path().join("report.md")).unwrap();
    let e = report_gate(d.path(), long_ago()).unwrap_err().to_string();
    assert!(
        e.contains("report.md is a link, write a regular file"),
        "{e}"
    );
}
