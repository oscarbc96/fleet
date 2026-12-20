mod support;

use std::fs;
use std::path::Path;

use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::protocol::{AskParams, SetParams};
use fleet_orchestrator::spool::{
    self, SpoolEntry, SpoolOp, replay, replay_interval, replay_interval_env,
};
use fleet_orchestrator::state::{RunState, WorkerState};
use fleet_orchestrator::store::Store as _;
use support::TestEnv;
use support::fake_store::FakeStore;
use uuid::Uuid;

fn paths(dir: &Path) -> Paths {
    let dir = dir.to_path_buf();
    Paths::from_lookup(move |k| {
        (k == "FLEET_STATE_DIR").then(|| dir.to_string_lossy().into_owned())
    })
}

fn set_entry(state: WorkerState) -> SpoolEntry {
    let uuid = Uuid::new_v4();
    SpoolEntry {
        uuid,
        ts: jiff::Timestamp::now(),
        op: SpoolOp::Set(SetParams {
            run_dir: "/r".into(),
            launch_id: "l1".into(),
            state,
            note: Some("q".into()),
            verdict: None,
            entry: uuid.to_string(),
        }),
    }
}

fn ask_entry() -> SpoolEntry {
    let uuid = Uuid::new_v4();
    SpoolEntry {
        uuid,
        ts: jiff::Timestamp::now(),
        op: SpoolOp::Ask(AskParams {
            run_dir: "/r".into(),
            launch_id: "l1".into(),
            question: "why?".into(),
            entry: uuid.to_string(),
        }),
    }
}

fn replaying(dir: &Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("spool.replaying."))
        .collect()
}

#[test]
fn daemon_down_spools_and_exits_0() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    env.fleet(&["set", "blocked", "q"])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .env("FLEET_TICKET", "T-1")
        .assert()
        .success()
        .stdout(predicates::str::contains("fleetd down: saved to spool"));
    let spool = fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    assert_eq!(spool.lines().count(), 1);
    let e: SpoolEntry = serde_json::from_str(spool.lines().next().unwrap()).unwrap();
    assert!(
        matches!(e.op, SpoolOp::Set(ref p) if p.state == WorkerState::Blocked && p.note.as_deref() == Some("q"))
    );
    assert!(
        fs::read_to_string(run.join("status"))
            .unwrap()
            .starts_with("blocked\n")
    );
}

#[tokio::test]
async fn replay_applies_and_removes_spool() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    spool::append(&p.spool_path, &ask_entry()).unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (1, 0, 0));
    assert!(!p.spool_path.exists());
    assert!(replaying(t.path()).is_empty());
    assert_eq!(store.state("/r").await, RunState::Blocked);
    assert_eq!(
        store
            .events()
            .await
            .iter()
            .filter(|e| e.kind == "BLOCKED")
            .count(),
        1
    );
}

#[tokio::test]
async fn replay_twice_is_noop() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let e = ask_entry();
    spool::append(&p.spool_path, &e).unwrap();
    replay(&p, &store.s).await.unwrap();
    spool::append(&p.spool_path, &e).unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (0, 1, 0));
    assert_eq!(store.events().await.len(), 1);
}

#[tokio::test]
async fn replay_refused_entry_is_consumed() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Closed, "l1").await;
    spool::append(&p.spool_path, &set_entry(WorkerState::Working)).unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (0, 0, 1));
    assert!(!p.spool_path.exists());
    assert!(replaying(t.path()).is_empty());
    let r2 = replay(&p, &store.s).await.unwrap();
    assert_eq!((r2.applied, r2.skipped, r2.refused), (0, 0, 0));
}

#[tokio::test]
async fn bad_line_counts_refused_and_continues() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    fs::create_dir_all(t.path()).unwrap();
    spool::append(&p.spool_path, &ask_entry()).unwrap();
    let mut s = fs::read_to_string(&p.spool_path).unwrap();
    s.insert_str(0, "not json\n");
    fs::write(&p.spool_path, s).unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (1, 0, 1));
}

#[tokio::test]
async fn crash_between_apply_and_truncate_applies_once() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let (first, second) = (ask_entry(), set_entry(WorkerState::Working));
    let mut body = String::new();
    for e in [&first, &second] {
        body.push_str(&serde_json::to_string(e).unwrap());
        body.push('\n');
    }
    fs::write(t.path().join("spool.replaying.1.x"), body).unwrap();
    // the first entry was applied before the crash: the run is blocked, one BLOCKED event
    // (applied as the replay would have: at the instant the worker made the entry)
    store
        .s
        .apply_spool_at(
            &first.uuid.to_string(),
            first.op.clone(),
            Some(first.ts.as_millisecond()),
        )
        .await
        .unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (1, 1, 0));
    assert_eq!(store.state("/r").await, RunState::Running);
    let blocked = store
        .events()
        .await
        .iter()
        .filter(|e| e.kind == "BLOCKED")
        .count();
    assert_eq!(blocked, 1, "first entry must not re-emit");
    assert!(replaying(t.path()).is_empty());
}

#[test]
fn concurrent_appends_keep_lines_whole() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    let note = "x".repeat(2000);
    let kids: Vec<_> = (0..50)
        .map(|_| {
            let mut c = std::process::Command::new(assert_cmd::cargo::cargo_bin("fleet-next"));
            c.env_clear()
                .args(["set", "blocked", &note])
                .env("FLEET_RUN", &run)
                .env("FLEET_LAUNCH", "l1");
            for (k, v) in env.env_vars() {
                c.env(k, v);
            }
            c.stdout(std::process::Stdio::null()).spawn().unwrap()
        })
        .collect();
    for mut k in kids {
        assert!(k.wait().unwrap().success());
    }
    let spool = fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    assert_eq!(spool.lines().count(), 50);
    for l in spool.lines() {
        serde_json::from_str::<SpoolEntry>(l).expect("whole line");
    }
}

#[test]
fn timer_replay_interval_override() {
    let d = std::time::Duration::from_secs(10);
    assert_eq!(replay_interval(d, None), d);
    assert_eq!(
        replay_interval(d, Some("100")),
        std::time::Duration::from_millis(100)
    );
    assert_eq!(replay_interval(d, Some("junk")), d);
    // Only test in this binary touching the variable (nextest runs one process per test).
    assert_eq!(replay_interval_env(d), d);
    unsafe { std::env::set_var("FLEET_TEST_REPLAY_MS", "100") };
    assert_eq!(
        replay_interval_env(d),
        std::time::Duration::from_millis(100)
    );
}

#[tokio::test]
async fn resent_refused_uuid_returns_refused() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Closed, "l1").await;
    let e = set_entry(WorkerState::Working);
    for _ in 0..2 {
        spool::append(&p.spool_path, &e).unwrap();
        let r = replay(&p, &store.s).await.unwrap();
        assert_eq!((r.applied, r.skipped, r.refused), (0, 0, 1));
    }
}

#[tokio::test]
async fn trailing_partial_line_is_counted() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    spool::append(&p.spool_path, &ask_entry()).unwrap();
    let mut s = fs::read_to_string(&p.spool_path).unwrap();
    s.push_str("{\"uuid\":\"abc");
    fs::write(&p.spool_path, s).unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    assert_eq!((r.applied, r.skipped, r.refused), (1, 0, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replays_at_once_apply_once() {
    for _ in 0..20 {
        let t = tempfile::tempdir().unwrap();
        let p = paths(t.path());
        let store = std::sync::Arc::new(FakeStore::with_run("/r", RunState::Running, "l1").await);
        for _ in 0..5 {
            spool::append(&p.spool_path, &ask_entry()).unwrap();
        }
        let mut hs = vec![];
        for _ in 0..2 {
            let (p, s) = (p.clone(), store.clone());
            hs.push(tokio::spawn(async move { replay(&p, &s.s).await.unwrap() }));
        }
        let mut applied = 0;
        for h in hs {
            applied += h.await.unwrap().applied;
        }
        assert_eq!(applied, 5);
        assert!(replaying(t.path()).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_racing_rotation_loses_nothing() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let writer = {
        let p = p.clone();
        std::thread::spawn(move || {
            for _ in 0..200 {
                spool::append(&p.spool_path, &ask_entry()).unwrap();
            }
        })
    };
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let mut seen = 0;
    while !writer.is_finished() {
        let r = replay(&p, &store.s).await.unwrap();
        seen += r.applied + r.skipped + r.refused;
    }
    writer.join().unwrap();
    let r = replay(&p, &store.s).await.unwrap();
    seen += r.applied + r.skipped + r.refused;
    assert_eq!(seen, 200);
}

/// A socket that accepts and never replies.
fn hanging_socket(path: &Path) -> std::thread::JoinHandle<()> {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let l = std::os::unix::net::UnixListener::bind(path).unwrap();
    std::thread::spawn(move || {
        let mut keep = vec![];
        for s in l.incoming().take(2) {
            keep.push(s);
        }
        std::thread::sleep(std::time::Duration::from_secs(8));
    })
}

#[test]
fn hung_daemon_spools_and_exits_0() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    let _h = hanging_socket(&env.temp.path().join("state/fleetd.sock"));
    let t0 = std::time::Instant::now();
    env.fleet(&["set", "blocked", "q"])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .success()
        .stdout(predicates::str::contains("fleetd down: saved to spool"));
    assert!(t0.elapsed() < std::time::Duration::from_secs(6));
    let spool = fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    assert_eq!(spool.lines().count(), 1);
    assert!(
        fs::read_to_string(run.join("status"))
            .unwrap()
            .starts_with("blocked\n")
    );
}

/// A socket that answers every request with a 1003 stale launch error.
fn refusing_socket(path: &Path) {
    erroring_socket(path, 1003, "stale launch l1, current l2");
}

/// A socket that answers every request with the given RPC error.
fn erroring_socket(path: &Path, code: i64, message: &'static str) {
    use std::io::{BufRead, BufReader, Write};
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let l = std::os::unix::net::UnixListener::bind(path).unwrap();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let mut w = s.try_clone().unwrap();
            let mut r = BufReader::new(s);
            let mut line = String::new();
            while r.read_line(&mut line).unwrap_or(0) > 0 {
                let req = serde_json::from_str::<serde_json::Value>(&line).unwrap();
                let id = req["id"].clone();
                let reply = if req["method"] == "hello" {
                    serde_json::json!({"jsonrpc":"2.0","id":id,"result":{"daemon_version":"t","protocol":[1,0],"pid":1,"socket":"s"}})
                } else {
                    serde_json::json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
                };
                writeln!(w, "{reply}").unwrap();
                line.clear();
            }
        }
    });
}

#[test]
fn refused_set_exits_1_and_leaves_status_and_spool_alone() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    fs::write(run.join("status"), "working\nold\n").unwrap();
    refusing_socket(&env.temp.path().join("state/fleetd.sock"));
    env.fleet(&["set", "blocked", "q"])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .code(1)
        .stderr(predicates::str::contains("stale launch l1, current l2"));
    assert_eq!(
        fs::read_to_string(run.join("status")).unwrap(),
        "working\nold\n"
    );
    assert!(!env.temp.path().join("state/spool.jsonl").exists());
}

#[test]
fn non_refusal_rpc_errors_spool() {
    for (code, msg) in [(-32601, "unknown method set"), (-32000, "store exploded")] {
        let env = TestEnv::new();
        let run = env.temp.path().join("run");
        fs::create_dir_all(&run).unwrap();
        erroring_socket(&env.temp.path().join("state/fleetd.sock"), code, msg);
        env.fleet(&["set", "blocked", "q"])
            .env("FLEET_RUN", &run)
            .env("FLEET_LAUNCH", "l1")
            .assert()
            .success()
            .stdout(predicates::str::contains("fleetd down: saved to spool"));
        let spool = fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
        assert_eq!(spool.lines().count(), 1, "{code}");
        assert!(
            fs::read_to_string(run.join("status"))
                .unwrap()
                .starts_with("blocked\n")
        );
    }
}

#[test]
fn refused_report_leaves_no_report_file() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    refusing_socket(&env.temp.path().join("state/fleetd.sock"));
    let src = env.temp.path().join("r.md");
    fs::write(&src, "ran `x`").unwrap();
    env.fleet(&["report", src.to_str().unwrap()])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .code(1);
    assert!(!run.join("report.md").exists());
    assert_eq!(
        fs::read_dir(&run).unwrap().count(),
        0,
        "temp file left behind"
    );
}

#[test]
fn spooled_report_becomes_report_file() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    let src = env.temp.path().join("r.md");
    fs::write(&src, "ran `x`").unwrap();
    env.fleet(&["report", src.to_str().unwrap()])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .success();
    assert_eq!(
        fs::read_to_string(run.join("report.md")).unwrap(),
        "ran `x`"
    );
}

struct CountHook(std::sync::Mutex<Vec<(String, RunState)>>);

#[async_trait::async_trait]
impl spool::SetHook for CountHook {
    async fn after_set(&self, p: &SetParams, was: RunState) -> bool {
        self.0.lock().unwrap().push((p.entry.clone(), was));
        true
    }
}

#[tokio::test]
async fn set_hook_runs_once_for_an_applied_set_never_for_a_replayed_one() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    // spooled after the run reached its state, as a worker would
    let e = set_entry(WorkerState::Blocked);
    spool::append(&p.spool_path, &e).unwrap();
    let hook = CountHook(Default::default());
    spool::replay_with(&p, &store.s, Some(&hook)).await.unwrap();
    spool::append(&p.spool_path, &e).unwrap();
    spool::replay_with(&p, &store.s, Some(&hook)).await.unwrap();
    let seen = hook.0.lock().unwrap().clone();
    assert_eq!(seen, vec![(e.uuid.to_string(), RunState::Running)]);
}

struct StatusHookCount(std::sync::Mutex<Vec<(String, String)>>);

#[async_trait::async_trait]
impl spool::SetHook for StatusHookCount {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        true
    }
    async fn after_status(&self, p: &fleet_orchestrator::protocol::HookStatusParams) {
        self.0
            .lock()
            .unwrap()
            .push((p.entry.clone(), p.state.clone()));
    }
}

fn status_entry() -> SpoolEntry {
    let uuid = Uuid::new_v4();
    SpoolEntry {
        uuid,
        ts: jiff::Timestamp::now(),
        op: SpoolOp::Status(fleet_orchestrator::protocol::HookStatusParams {
            run_dir: "/r".into(),
            launch_id: "l1".into(),
            state: "error".into(),
            kind: Some("rate_limit".into()),
            msg: None,
            entry: uuid.to_string(),
        }),
    }
}

#[tokio::test]
async fn after_status_runs_for_replayed_status_once_never_for_duplicates() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path());
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let e = status_entry();
    spool::append(&p.spool_path, &e).unwrap();
    let hook = StatusHookCount(Default::default());
    spool::replay_with(&p, &store.s, Some(&hook)).await.unwrap();
    spool::append(&p.spool_path, &e).unwrap();
    spool::replay_with(&p, &store.s, Some(&hook)).await.unwrap();
    let seen = hook.0.lock().unwrap().clone();
    assert_eq!(seen, vec![(e.uuid.to_string(), "error".to_string())]);
}

#[tokio::test]
async fn after_status_runs_for_live_apply_once() {
    let store = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let e = status_entry();
    let hook = StatusHookCount(Default::default());
    for _ in 0..2 {
        spool::apply_op(&store.s, &e.uuid.to_string(), e.op.clone(), Some(&hook))
            .await
            .unwrap();
    }
    assert_eq!(hook.0.lock().unwrap().len(), 1);
}
