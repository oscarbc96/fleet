mod support;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;

use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::protocol::*;
use fleet_orchestrator::rpc::client::{Client, ConnectError};
use serde_json::{Value, json};
use support::TestEnv;

fn paths(env: &TestEnv) -> Paths {
    env.paths()
}

fn raw(socket: &std::path::Path, line: &str) -> Value {
    let mut s = UnixStream::connect(socket).unwrap();
    s.write_all(line.as_bytes()).unwrap();
    s.write_all(b"\n").unwrap();
    let mut out = String::new();
    BufReader::new(s).read_line(&mut out).unwrap();
    serde_json::from_str(&out).unwrap()
}

#[test]
fn hello_roundtrip() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let c = Client::connect(&paths(&env)).expect("connect");
    assert_eq!(c.hello.protocol.0, 1);
}

#[test]
fn major_mismatch_says_restart() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let v = raw(
        &d.socket,
        r#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client_version":"x","protocol":[2,0]}}"#,
    );
    assert_eq!(v["error"]["code"], 1005);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("fleet daemon restart")
    );
    env.fleet(&["ls"])
        .env("FLEET_TEST_PROTOCOL", "2.0")
        .assert()
        .failure()
        .code(1)
        .stderr(predicates::str::contains("restart fleetd"));
}

#[test]
fn unknown_method() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let e = c.call::<_, Value>("nope", &json!({})).unwrap_err();
    assert!(
        matches!(e, fleet_orchestrator::rpc::client::ClientError::Rpc(ref r) if r.code == -32601)
    );
    drop(d);
}

#[test]
fn long_line_is_rejected_not_fatal() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let mut s = UnixStream::connect(&d.socket).unwrap();
    let big = vec![b'a'; 2 << 20];
    let _ = s.write_all(&big);
    let _ = s.write_all(b"\n");
    let mut out = String::new();
    // The server closes the connection: EOF or reset, never a reply.
    let n = BufReader::new(s).read_line(&mut out).unwrap_or(0);
    assert_eq!(n, 0);
    Client::connect(&paths(&env)).expect("new connection still works");
}

#[test]
fn socket_mode_0600() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    assert_eq!(
        std::fs::metadata(&d.socket).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn second_fleetd_exits() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let out = env.fleetd_command().output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("fleetd already running"));
    Client::connect(&paths(&env)).expect("first still answers");
}

#[test]
fn stale_socket_removed_after_failed_connect() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    d.kill9();
    assert!(d.socket.exists());
    let _d2 = env.start_fleetd();
    Client::connect(&paths(&env)).expect("hello after restart");
}

#[test]
fn nc_style_line() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let v = raw(
        &d.socket,
        r#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client_version":"nc","protocol":[1,0]}}"#,
    );
    assert_eq!(v["result"]["protocol"], json!([1, 7]));
}

/// The last exit line says what stopped fleetd. It is written before the process exits, and
/// detached tasks may still log after it.
fn assert_exit_logged(env: &TestEnv, line: &str) {
    let log = std::fs::read_to_string(env.temp.path().join("state/fleetd.log")).unwrap();
    let last = log.lines().rfind(|l| l.contains("fleetd exiting"));
    assert!(
        last.is_some_and(|l| l.ends_with(line)),
        "exit line: {last:?}"
    );
}

#[test]
fn daemon_restart_exits_75() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    env.fleet(&["daemon", "restart"])
        .assert()
        .success()
        .stdout(predicates::str::contains("fleetd restarting (pid "));
    assert_eq!(d.wait_exit().code(), Some(75));
    assert!(!d.socket.exists());
    assert_exit_logged(&env, "fleetd exiting code=75 cause=restart");

    let mut d2 = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let _: Value = c
        .call("shutdown", &ShutdownParams { restart: false })
        .unwrap();
    assert_eq!(d2.wait_exit().code(), Some(0));
    assert_exit_logged(&env, "fleetd exiting code=0 cause=rpc shutdown");
}

/// An unannounced SIGTERM is a failure to the service manager, which then restarts fleetd.
#[test]
fn sigterm_exits_143_and_removes_socket() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    let st = d.stop();
    assert_eq!(st.code(), Some(143), "{:?}", st.signal());
    assert!(!d.socket.exists());
    assert_exit_logged(&env, "fleetd exiting code=143 cause=SIGTERM");
}

#[test]
fn sigint_exits_clean_and_removes_socket() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    // SAFETY: plain signal to our own child.
    unsafe { libc::kill(d.child.id() as i32, libc::SIGINT) };
    let st = d.wait_exit();
    assert_eq!(st.code(), Some(0), "{:?}", st.signal());
    assert!(!d.socket.exists());
    assert_exit_logged(&env, "fleetd exiting code=0 cause=SIGINT");
}

#[test]
fn daemon_status() {
    let env = TestEnv::new();
    env.fleet(&["daemon", "status"])
        .assert()
        .failure()
        .code(1)
        .stderr(predicates::str::contains("fleetd is not running"));
    let d = env.start_fleetd();
    let out = env.fleet(&["daemon", "status"]).output().unwrap();
    assert!(out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains(&d.socket.display().to_string()), "{text}");
    assert!(text.contains(&format!("pid: {}", d.child.id())), "{text}");
    assert!(
        text.contains(&format!("version: {}", env!("CARGO_PKG_VERSION"))),
        "{text}"
    );
}

#[test]
fn connect_down_when_no_daemon() {
    let env = TestEnv::new();
    assert!(matches!(
        Client::connect(&paths(&env)),
        Err(ConnectError::Down)
    ));
}

/// Send several lines on one connection, collecting one reply per line.
fn session(socket: &std::path::Path, lines: &[&str]) -> Vec<Value> {
    let s = UnixStream::connect(socket).unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut w = s;
    lines
        .iter()
        .map(|l| {
            w.write_all(l.as_bytes()).unwrap();
            w.write_all(b"\n").unwrap();
            let mut out = String::new();
            r.read_line(&mut out).unwrap();
            serde_json::from_str(&out).unwrap()
        })
        .collect()
}

#[test]
fn mismatch_then_status_and_restart_still_work() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    let v = session(
        &d.socket,
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client_version":"x","protocol":[2,0]}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"ls","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"status","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":4,"method":"shutdown","params":{"restart":true,"future_field":1}}"#,
        ],
    );
    assert_eq!(v[0]["error"]["code"], 1005);
    assert_eq!(v[1]["error"]["code"], -32600);
    assert_eq!(v[2]["result"]["pid"], d.child.id());
    assert_eq!(v[2]["result"]["daemon_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(v[3]["result"]["pid"], d.child.id());
    assert_eq!(d.wait_exit().code(), Some(75));
}

#[test]
fn shutdown_with_empty_params_means_no_restart() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    let v = session(
        &d.socket,
        &[r#"{"jsonrpc":"2.0","id":1,"method":"shutdown","params":{}}"#],
    );
    assert!(v[0]["result"].is_object());
    assert_eq!(d.wait_exit().code(), Some(0));
}

#[test]
fn wire_shapes_are_pinned() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let v = session(
        &d.socket,
        &[r#"{"jsonrpc":"2.0","id":1,"method":"status","params":{}}"#],
    );
    let r = v[0]["result"].as_object().unwrap();
    let mut keys: Vec<_> = r.keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["daemon_version", "pid", "protocol", "socket"]);
    assert_eq!(r["protocol"], json!([1, 7]));
    assert_eq!(
        serde_json::to_value(ShutdownParams { restart: true }).unwrap(),
        json!({"restart": true})
    );
    let p: ShutdownParams = serde_json::from_value(json!({})).unwrap();
    assert!(!p.restart);
}

#[test]
fn silent_server_times_out_instead_of_hanging() {
    let env = TestEnv::new();
    let p = paths(&env);
    std::fs::create_dir_all(&p.state_dir).unwrap();
    let _l = std::os::unix::net::UnixListener::bind(&p.socket_path).unwrap();
    let mut c = Client::connect_raw(&p)
        .unwrap()
        .with_timeout(std::time::Duration::from_millis(200));
    let start = std::time::Instant::now();
    let e = c.call::<_, Value>("status", &json!({})).unwrap_err();
    assert!(matches!(
        e,
        fleet_orchestrator::rpc::client::ClientError::Timeout
    ));
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn held_lock_fails_fast_without_touching_socket() {
    use std::os::fd::AsRawFd;
    let env = TestEnv::new();
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let lock = std::fs::File::create(state.join("fleetd.lock")).unwrap();
    // SAFETY: flock on a valid fd.
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    let sock = env.socket_path();
    std::fs::write(&sock, b"keep").unwrap();
    let out = env.fleetd_command().output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("fleetd already running"));
    assert_eq!(std::fs::read(&sock).unwrap(), b"keep");
}

#[test]
fn writes_fleetd_log() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let path = env.temp.path().join("state/fleetd.log");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let log = std::fs::read_to_string(&path).unwrap_or_default();
        if log.contains("fleetd started") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "no start line: {log}");
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

#[test]
fn first_call_must_be_hello_and_jsonrpc_checked() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let v = raw(
        &d.socket,
        r#"{"jsonrpc":"2.0","id":1,"method":"ls","params":{}}"#,
    );
    assert_eq!(v["error"]["code"], -32600);
    let v = raw(
        &d.socket,
        r#"{"jsonrpc":"1.0","id":1,"method":"hello","params":{}}"#,
    );
    assert_eq!(v["error"]["code"], -32600);
    let v = raw(
        &d.socket,
        r#"{"jsonrpc":"2.0","id":1,"method":"status","params":{}}"#,
    );
    assert!(v["result"]["pid"].is_number());
}

#[test]
fn missing_jsonrpc_field_is_parse_error() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let v = raw(&d.socket, r#"{"id":1,"method":"status","params":{}}"#);
    assert_eq!(v["error"]["code"], -32700);
}

#[test]
fn run_view_optional_fields_default() {
    let v = json!({
        "id": 1, "project": "p", "ticket": "T-1", "kind": "work", "attempt": 1,
        "state": "running", "exec": "local", "runtime": "claude",
        "launch_n": 1, "run_dir": "/x", "updated_at": 0
    });
    let r: RunView = serde_json::from_value(v).unwrap();
    assert!(r.question.is_none() && r.verdict.is_none() && r.tokens.is_none());
    assert!(r.rex_session.is_none() && r.waiting_reason.is_none() && r.checks.is_none());
}

#[test]
fn capacity_and_ls_rpcs() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let cap: CapacityReply = c.call("capacity", &json!({})).unwrap();
    assert!(cap.free_gb > 0.0);
    let runs: Vec<RunView> = c
        .call(
            "ls",
            &ListParams {
                project: None,
                all: false,
            },
        )
        .unwrap();
    assert!(runs.is_empty());
}

#[test]
fn lock_release_before_acquire_and_adopt_bad_root() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let rel = |slot| LockParams {
        event: LockEvent::Release,
        slot,
        pid: 1,
        run_dir: None,
        cmd: None,
    };
    let _: Value = c
        .call("lock", &rel(0))
        .expect("release before acquire is fine");
    let e = c.call::<_, Value>("lock", &rel(9)).unwrap_err();
    assert!(
        matches!(e, fleet_orchestrator::rpc::client::ClientError::Rpc(r) if r.code == ERR_BAD_PARAMS)
    );
    let acq = LockParams {
        event: LockEvent::Acquire,
        cmd: Some("cargo build".into()),
        ..rel(1)
    };
    let _: Value = c.call("lock", &acq).unwrap();
}

#[test]
fn subscribe_is_served_by_the_hub() {
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let mut s = UnixStream::connect(&d.socket).unwrap();
    s.set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let hello = r#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client_version":"x","protocol":[1,0]}}"#;
    let sub = r#"{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"consumer":"manager:p","since":null}}"#;
    s.write_all(format!("{hello}\n{sub}\n").as_bytes()).unwrap();
    let mut r = BufReader::new(s);
    let mut l = String::new();
    r.read_line(&mut l).unwrap();
    assert!(l.contains("\"result\""), "{l}");
    l.clear();
    r.read_line(&mut l).unwrap();
    let v: Value = serde_json::from_str(&l).unwrap();
    assert_eq!(v["id"], 2, "{l}");
    assert_eq!(v["result"]["subscribed"], true, "{l}");
}

/// Seed `<state>/fleet.db` through the real store: T-1 running with launch `L-1`.
fn seed_running(env: &TestEnv) -> String {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::project::Project;
    use fleet_orchestrator::state::{Cause, RunState};
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{NewLaunch, NewRun, Store};
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: env.temp.path().join("demo"),
        })
        .await
        .unwrap();
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: "/r/T-1".into(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        assert!(s.claim_queued(run.id).await.unwrap());
        s.insert_launch(NewLaunch {
            claude_home: None,
            id: "L-1".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
    "/r/T-1".into()
}

fn status_entry(run_dir: &str) -> fleet_orchestrator::spool::SpoolEntry {
    use fleet_orchestrator::store::SpoolOp;
    let uuid = uuid::Uuid::new_v4();
    fleet_orchestrator::spool::SpoolEntry {
        uuid,
        ts: jiff::Timestamp::now(),
        op: SpoolOp::Status(HookStatusParams {
            run_dir: run_dir.into(),
            launch_id: "L-1".into(),
            state: "error".into(),
            kind: Some("billing_error".into()),
            msg: Some("out of credit".into()),
            entry: uuid.to_string(),
        }),
    }
}

#[test]
fn hook_status_is_applied_live() {
    use fleet_orchestrator::worker::{Sent, submit_within};
    let env = TestEnv::new();
    let dir = seed_running(&env);
    let mut d = env.start_fleetd();
    let sent = submit_within(
        &paths(&env),
        status_entry(&dir),
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(sent, Sent::Live);
    assert!(!env.temp.path().join("state/spool.jsonl").exists());
    d.stop();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let run = rt.block_on(async {
        use fleet_orchestrator::store::Store;
        use fleet_orchestrator::store::turso::TursoStore;
        let s = TursoStore::open_read_only(&env.temp.path().join("state/fleet.db"))
            .await
            .unwrap();
        s.run_by_dir(&dir).await.unwrap().unwrap()
    });
    assert_eq!(run.prog_state.as_deref(), Some("error"));
    assert_eq!(run.prog_kind.as_deref(), Some("billing_error"));
}

#[test]
fn hook_status_is_spooled_for_a_1_0_daemon() {
    use fleet_orchestrator::worker::{Sent, submit_within};
    let env = TestEnv::new();
    let sock = env.temp.path().join("state/fleetd.sock");
    std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let l = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let mut w = s.try_clone().unwrap();
            let mut r = BufReader::new(s);
            let mut line = String::new();
            while r.read_line(&mut line).unwrap_or(0) > 0 {
                let req: Value = serde_json::from_str(&line).unwrap();
                log.lock()
                    .unwrap()
                    .push(req["method"].as_str().unwrap().into());
                let reply = json!({"jsonrpc":"2.0","id":req["id"],"result":{"daemon_version":"0.1.0","protocol":[1,0],"pid":1,"socket":"s"}});
                writeln!(w, "{reply}").unwrap();
                line.clear();
            }
        }
    });
    let sent = submit_within(
        &paths(&env),
        status_entry("/r/T-1"),
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(sent, Sent::Spooled);
    let spool = std::fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    assert_eq!(spool.lines().count(), 1);
    assert_eq!(
        *seen.lock().unwrap(),
        ["hello"],
        "no hook_status sent to a 1.0 daemon"
    );
}

#[test]
fn outcomes_rpc_answers_with_an_empty_list() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let v: Vec<OutcomeView> = c
        .call(
            "outcomes",
            &OutcomesParams {
                project: Some("demo".into()),
                limit: 5,
            },
        )
        .unwrap();
    assert!(v.is_empty());
}

#[test]
fn account_rpc_roundtrip() {
    let env = TestEnv::new();
    let config = env.temp.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    let dir = |n: &str| env.temp.path().join(n).display().to_string();
    std::fs::write(
        config.join("config.toml"),
        format!(
            "[accounts.a]\nruntime = \"claude\"\nconfig_dir = \"{}\"\n\
             [accounts.b]\nruntime = \"claude\"\nconfig_dir = \"{}\"\npriority = 2\n",
            dir("acc-a"),
            dir("acc-b")
        ),
    )
    .unwrap();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&paths(&env)).unwrap();
    let ls = |c: &mut Client| -> Vec<AccountView> { c.call("account.ls", &json!({})).unwrap() };
    let rows = ls(&mut c);
    assert_eq!(
        rows.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
    let _: Value = c
        .call(
            "account.use",
            &AccountUseParams {
                name: Some("b".into()),
                project: None,
            },
        )
        .unwrap();
    assert_eq!(ls(&mut c)[1].pins, ["*"]);
    let a = AccountNameParams { name: "a".into() };
    let _: Value = c.call("account.pause", &a).unwrap();
    assert!(ls(&mut c)[0].paused);
    let _: Value = c.call("account.resume", &a).unwrap();
    assert!(!ls(&mut c)[0].paused);
    let p = SwitchParams {
        run: "T-9".into(),
        account: "a".into(),
        now: false,
        project: None,
    };
    let e = c.call::<_, Value>("switch", &p).unwrap_err();
    assert!(e.to_string().contains("no open run T-9"), "{e}");
}

#[test]
fn a_daemon_that_never_answers_is_not_left_running() {
    let env = TestEnv::new();
    let pid_file = env.temp.path().join("pid");
    let mut cmd = std::process::Command::new("/bin/sh");
    cmd.args(["-c", "echo $$ > \"$1\"; exec sleep 30", "sh"])
        .arg(&pid_file);
    let socket = env.temp.path().join("no.sock");
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        support::start_daemon(cmd, socket, std::time::Duration::from_secs(1));
    }));
    assert!(failed.is_err());
    let pid: i32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // SAFETY: signal 0 only asks whether the process exists.
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    if alive {
        // SAFETY: the process this test started.
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    assert!(!alive, "pid {pid} outlived the failed start");
}

#[test]
fn a_bound_socket_without_an_answered_hello_is_not_started() {
    // fleetd binds before it opens the store: a connect alone says nothing
    let env = TestEnv::new();
    let socket = env.temp.path().join("mute.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let mut cmd = std::process::Command::new("/bin/sleep");
    cmd.arg("30");
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        support::start_daemon(cmd, socket, std::time::Duration::from_secs(1));
    }));
    let panic = failed.expect_err("a socket nobody answers on counted as started");
    let text = panic.downcast_ref::<String>().cloned().unwrap_or_default();
    assert!(text.contains("no hello answer"), "{text}");
}
