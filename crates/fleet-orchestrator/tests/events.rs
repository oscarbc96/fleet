mod events_support;
mod support;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use events_support::{MemStore, Probe, idle_count, mem, serve};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::protocol::{AskParams, SubscribeParams};
use fleet_orchestrator::spool::SpoolOp;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{EventRow, Store};
use support::fake_store::FakeStore;
use support::{ChildGuard, TestEnv};

fn hub(store: &Arc<MemStore>) -> Arc<Hub> {
    Hub::new(
        store.clone(),
        Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap())),
    )
}

fn setup() -> (TestEnv, Paths) {
    let env = TestEnv::new();
    let paths = Paths::from_lookup(|k| {
        env.env_vars()
            .into_iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v)
    });
    std::fs::create_dir_all(&paths.state_dir).unwrap();
    (env, paths)
}

/// Run `fleet events ...`, read the first stdout line, kill the CLI.
async fn first_line(env: &TestEnv, args: &[&str], extra: &[(&str, &str)]) -> String {
    spawn_first_line(env, args, extra).await.0
}

/// Run `fleet events ...` and read the first stdout line; the CLI lives until the guard drops.
async fn spawn_first_line(
    env: &TestEnv,
    args: &[&str],
    extra: &[(&str, &str)],
) -> (String, ChildGuard) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleet"));
    cmd.env_clear()
        .arg("events")
        .args(args)
        .stdout(Stdio::piped());
    for (k, v) in env.env_vars() {
        cmd.env(k, v);
    }
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let mut child = ChildGuard(cmd.spawn().unwrap());
    let out = child.stdout.take().unwrap();
    let line = tokio::task::spawn_blocking(move || {
        let mut l = String::new();
        BufReader::new(out).read_line(&mut l).unwrap();
        l
    })
    .await
    .unwrap();
    (line.trim_end().to_owned(), child)
}

/// First line of a `manager:demo` follower, killed only once its ack moved the cursor to `want`:
/// the CLI acks after it prints, so an earlier kill can lose the ack.
async fn acked_line(env: &TestEnv, store: &MemStore, want: i64) -> String {
    let (line, _child) = spawn_first_line(env, &ARGS, &[]).await;
    wait_cursor(store, "manager:demo", want).await;
    line
}

async fn wait_cursor(store: &MemStore, consumer: &str, want: i64) {
    for _ in 0..100 {
        if store.cursor(consumer).await.unwrap() == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("cursor {consumer} never reached {want}");
}

async fn blocked(h: &Hub, text: &str) {
    h.emit(EventKind::Blocked.new_event(Some("demo"), Some(1), Some("T-1"), text))
        .await
        .unwrap();
}

const ARGS: [&str; 3] = ["--project", "demo", "--follow"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follow_prints_judgment_only() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    h.emit(EventKind::StateChanged.new_event(
        Some("demo"),
        Some(1),
        Some("T-1"),
        "queued -> spawning",
    ))
    .await
    .unwrap();
    blocked(&h, "which region?").await;
    let _s = serve(&paths.socket_path, h.clone());
    assert_eq!(
        first_line(&env, &ARGS, &[]).await,
        "BLOCKED T-1 which region? (#2)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursor_survives_cli_restart() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    let _s = serve(&paths.socket_path, h.clone());
    blocked(&h, "one").await;
    assert_eq!(acked_line(&env, &store, 1).await, "BLOCKED T-1 one (#1)");
    blocked(&h, "two").await;
    assert_eq!(first_line(&env, &ARGS, &[]).await, "BLOCKED T-1 two (#2)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursor_survives_fleetd_restart() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    let s = serve(&paths.socket_path, h.clone());
    blocked(&h, "one").await;
    assert_eq!(acked_line(&env, &store, 1).await, "BLOCKED T-1 one (#1)");
    s.abort();
    let h2 = hub(&store);
    blocked(&h2, "two").await;
    let _s2 = serve(&paths.socket_path, h2);
    assert_eq!(first_line(&env, &ARGS, &[]).await, "BLOCKED T-1 two (#2)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unacked_event_is_redelivered() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    let _s = serve(&paths.socket_path, h.clone());
    blocked(&h, "one").await;
    assert_eq!(
        first_line(&env, &ARGS, &[("FLEET_TEST_NO_ACK", "1")]).await,
        "BLOCKED T-1 one (#1)"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(store.cursor("manager:demo").await.unwrap(), 0);
    assert_eq!(first_line(&env, &ARGS, &[]).await, "BLOCKED T-1 one (#1)");
}

#[tokio::test]
async fn dash_consumer_stores_no_cursor() {
    let store = mem().await;
    let h = hub(&store);
    for consumer in [Some("dash".to_owned()), None] {
        let (mut rx, acks) = h.subscribe(SubscribeParams {
            consumer,
            project: None,
            judgment_only: true,
            tail: None,
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let id = h
            .emit(EventKind::Blocked.new_event(Some("demo"), None, Some("T-1"), "x"))
            .await
            .unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg["method"], "event");
        assert_eq!(msg["params"]["id"], id);
        acks.send(id).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(store.list_consumers().await.unwrap().is_empty());
}

#[tokio::test]
async fn reload_on_version_change() {
    let store = mem().await;
    store.set_cursor("manager:demo", 0).await.unwrap();
    store.set_cursor("dash", 0).await.unwrap();
    let h = hub(&store);
    assert_eq!(
        h.check_reload("0.1.0").await.unwrap(),
        0,
        "first start only records the version"
    );
    assert_eq!(h.check_reload("0.1.0").await.unwrap(), 0);
    assert_eq!(h.check_reload("0.2.0").await.unwrap(), 1);
    let rows: Vec<EventRow> = store.events_after(0, Default::default(), 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0].kind.as_str(), rows[0].project.as_deref()),
        ("RELOAD", Some("demo"))
    );
    assert_eq!(
        store.meta_get("last_version").await.unwrap().as_deref(),
        Some("0.2.0")
    );
}

#[tokio::test]
async fn reload_mentions_plugin_update() {
    let store = mem().await;
    store.set_cursor("manager:demo", 0).await.unwrap();
    let h = hub(&store);
    h.check_reload("0.1.0").await.unwrap();
    h.check_reload("0.2.0").await.unwrap();
    let rows: Vec<EventRow> = store.events_after(0, Default::default(), 10).await.unwrap();
    assert_eq!(
        rows[0].payload.as_ref().unwrap()["detail"],
        "fleet 0.1.0 -> 0.2.0; update the Claude plugin: claude plugin update fleet@fleet"
    );
}

#[test]
fn account_events_not_judgment() {
    for (kind, wire) in [
        (EventKind::AccountLimited, "ACCOUNT_LIMITED"),
        (EventKind::Switched, "SWITCHED"),
    ] {
        assert_eq!(kind.wire(), wire);
        assert!(!kind.judgment());
        assert!(!kind.new_event(None, None, None, "x").judgment);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_backlog_drains_and_cursor_reaches_end() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    for i in 0..1000 {
        blocked(&h, &format!("e{i}")).await;
    }
    let _s = serve(&paths.socket_path, h.clone());
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleet"));
    cmd.env_clear()
        .arg("events")
        .args(ARGS)
        .stdout(Stdio::piped());
    for (k, v) in env.env_vars() {
        cmd.env(k, v);
    }
    let mut child = ChildGuard(cmd.spawn().unwrap());
    let out = child.stdout.take().unwrap();
    let reader =
        tokio::task::spawn_blocking(move || BufReader::new(out).lines().take(1000).count());
    let n = tokio::time::timeout(Duration::from_secs(20), reader)
        .await
        .expect("drain stalled")
        .unwrap();
    assert_eq!(n, 1000);
    wait_cursor(&store, "manager:demo", 1000).await;
}

#[tokio::test]
async fn acks_are_applied_while_the_backlog_is_blocked() {
    let store = mem().await;
    let h = hub(&store);
    for i in 0..1000 {
        blocked(&h, &format!("e{i}")).await;
    }
    let (mut rx, acks) = h.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    // Take one message and stop reading: the output channel fills and the sender blocks.
    rx.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    acks.send(1).unwrap();
    wait_cursor(&store, "manager:demo", 1).await;
}

#[tokio::test]
async fn subscribed_manager_is_listed_without_an_ack() {
    let store = mem().await;
    let h = hub(&store);
    let (_rx, _acks) = h.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        store.list_consumers().await.unwrap(),
        vec!["manager:demo".to_owned()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_off_read_is_read_only() {
    let (env, paths) = setup();
    let store = mem().await;
    let h = hub(&store);
    store.set_cursor("manager:demo", 0).await.unwrap();
    blocked(&h, "one").await;
    blocked(&h, "two").await;
    let _s = serve(&paths.socket_path, h.clone());
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleet"));
    cmd.env_clear()
        .args(["events", "--project", "demo", "--last", "1"]);
    for (k, v) in env.env_vars() {
        cmd.env(k, v);
    }
    let out = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "BLOCKED T-1 two (#2)"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(store.cursor("manager:demo").await.unwrap(), 0);
    assert_eq!(
        store.list_consumers().await.unwrap(),
        vec!["manager:demo".to_owned()]
    );
}

#[tokio::test]
async fn idle_fires_at_once_after_the_condition_returns() {
    let store = mem().await;
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let h = Hub::new(store.clone(), clock.clone());
    let (_rx, _acks) = h.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    let probe = Probe(std::sync::Mutex::new((0, 2)));
    let every = Duration::from_secs(30 * 60);
    h.idle_tick(&probe, every).await.unwrap();
    clock.advance(Duration::from_secs(5 * 60));
    *probe.0.lock().unwrap() = (1, 2);
    h.idle_tick(&probe, every).await.unwrap();
    clock.advance(Duration::from_secs(60));
    *probe.0.lock().unwrap() = (0, 2);
    h.idle_tick(&probe, every).await.unwrap();
    assert_eq!(idle_count(&store).await, 2);
}

#[test]
fn events_major_mismatch_says_restart() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    env.fleet(&["events", "--follow"])
        .env("FLEET_TEST_PROTOCOL", "2.0")
        .assert()
        .failure()
        .code(2)
        .stderr(predicates::str::contains("restart fleetd"));
}

#[test]
fn events_garbled_or_empty_hello_reply_is_an_error() {
    use std::io::Write;
    use std::os::unix::net::UnixListener;
    for reply in [Some("not json\n"), None] {
        let env = TestEnv::new();
        std::fs::create_dir_all(env.socket_path().parent().unwrap()).unwrap();
        let l = UnixListener::bind(env.socket_path()).unwrap();
        let t = std::thread::spawn(move || {
            let mut s = support::accept_timeout(&l, Duration::from_secs(20)).expect("no client");
            let mut line = String::new();
            BufReader::new(s.try_clone().unwrap())
                .read_line(&mut line)
                .unwrap();
            if let Some(r) = reply {
                s.write_all(r.as_bytes()).unwrap();
            }
            // dropping the stream closes it: the empty reply
        });
        env.fleet(&["events", "--last", "5"])
            .assert()
            .failure()
            .code(1);
        t.join().unwrap();
    }
}

#[tokio::test]
async fn events_without_follow_starts_at_tail() {
    let store = mem().await;
    let h = hub(&store);
    for i in 1..=10 {
        // a noise event between every judgment event
        h.emit(EventKind::Spawned.new_event(Some("demo"), None, Some("T-1"), "n"))
            .await
            .unwrap();
        h.emit(EventKind::Blocked.new_event(Some("demo"), None, Some("T-1"), &format!("q{i}")))
            .await
            .unwrap();
    }
    let (mut rx, _acks) = h.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: None,
        judgment_only: true,
        tail: Some(3),
    });
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
        got.push(
            m["params"]["payload"]["detail"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    assert_eq!(got, ["q8", "q9", "q10"]);
    // a look is read-only: no cursor, no consumer row (no write racing a real follower's ack)
    assert_eq!(store.cursor("manager:demo").await.unwrap(), 0);
    assert!(store.list_consumers().await.unwrap().is_empty());
}

#[tokio::test]
async fn hub_seen_ignores_throwaway_consumers() {
    let store = mem().await;
    let h = hub(&store);
    for i in 0..50 {
        let _s = h.subscribe(SubscribeParams {
            consumer: Some(format!("look:{i}")),
            project: None,
            judgment_only: true,
            tail: None,
        });
    }
    assert_eq!(h.seen_len(), 0);
}

#[test]
fn child_guard_kills_its_child_when_the_test_panics() {
    let pid_cell = std::sync::Mutex::new(0u32);
    let r = std::panic::catch_unwind(|| {
        let child = ChildGuard(Command::new("sleep").arg("60").spawn().unwrap());
        *pid_cell.lock().unwrap() = child.id();
        panic!("assertion failed mid-test");
    });
    assert!(r.is_err());
    let pid = *pid_cell.lock().unwrap();
    assert_ne!(pid, 0);
    // the guard waited for the child, so the pid is gone (no zombie either)
    assert!(!support::pid_alive(pid), "child {pid} outlived its guard");
}

/// Kills a pid we spawned through a shell, only if it is still alive.
struct Reap(u32);

impl Drop for Reap {
    fn drop(&mut self) {
        if support::pid_alive(self.0) {
            // SAFETY: kills only the pid this test spawned.
            unsafe { libc::kill(self.0 as i32, libc::SIGKILL) };
        }
    }
}

/// Run `script` (with `$1` = the CLI) in a shell with the test env; returns the echoed pid.
fn shell_spawn(env: &TestEnv, script: &str) -> Reap {
    let out = Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .arg("sh")
        .arg(env!("CARGO_BIN_EXE_fleet"))
        .env_clear()
        .envs(env.env_vars())
        .output()
        .unwrap();
    Reap(String::from_utf8_lossy(&out.stdout).trim().parse().unwrap())
}

/// The follower retries forever, so it must exit by itself once its parent is gone. The shell
/// stays alive for a second so the follower records it as its parent first.
#[test]
fn follow_exits_when_its_parent_dies() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let r = shell_spawn(
        &env,
        r#""$1" events --follow --all >/dev/null 2>&1 </dev/null & echo $!; sleep 1"#,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while support::pid_alive(r.0) {
        assert!(
            std::time::Instant::now() < deadline,
            "orphaned follower {} still running",
            r.0
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Started already orphaned (parent 1, as under launchd): nothing changed, so it keeps running.
#[test]
fn follow_started_under_pid_1_keeps_running() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    // the subshell outlives its parent shell, is reparented to 1, then becomes the follower
    let r = shell_spawn(
        &env,
        r#"( sleep 1; exec "$1" events --follow --all >/dev/null 2>&1 </dev/null ) & echo $!"#,
    );
    std::thread::sleep(Duration::from_millis(3000));
    assert!(support::pid_alive(r.0), "follower under pid 1 exited");
}

/// No state dir at start: the watch must not treat that as "removed". The follower fails with
/// its own not-running error, not the watch's line.
#[test]
fn follow_without_a_state_dir_does_not_trip_the_watch() {
    let env = TestEnv::new();
    let out = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .args(["events", "--follow", "--all"])
        .env_clear()
        .envs(env.env_vars())
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(!err.contains("state dir removed"), "{err}");
    assert!(!err.contains("parent process gone"), "{err}");
}

#[test]
fn follow_exits_when_the_state_dir_is_removed() {
    let env = TestEnv::new();
    let mut d = env.start_fleetd();
    let mut follow = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_fleet"))
            .args(["events", "--follow", "--all"])
            .env_clear()
            .envs(env.env_vars())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    std::thread::sleep(Duration::from_millis(500));
    d.kill9();
    std::fs::remove_dir_all(env.temp.path().join("state")).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(st) = follow.try_wait().unwrap() {
            assert_eq!(st.code(), Some(1));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "follower kept running"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

// #30: the event is written inside the store, no `Hub::emit` follows it
#[tokio::test]
async fn worker_ask_wakes_subscribers_without_another_emit() {
    let fx = FakeStore::with_run("/r", RunState::Running, "l1").await;
    let store = Arc::new(fx.s);
    let h = Hub::new(
        store.clone(),
        Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap())),
    );
    let (mut rx, _acks) = h.subscribe(SubscribeParams {
        consumer: None,
        project: None,
        judgment_only: true,
        tail: None,
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    store
        .apply_spool_once(
            "e1",
            SpoolOp::Ask(AskParams {
                run_dir: "/r".into(),
                launch_id: "l1".into(),
                question: "which region?".into(),
                entry: Default::default(),
            }),
        )
        .await
        .unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("no wake for BLOCKED")
        .unwrap();
    assert_eq!(msg["params"]["kind"], EventKind::Blocked.wire());
}
