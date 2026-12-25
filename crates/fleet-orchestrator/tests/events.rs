mod events_support;
mod support;

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use events_support::{Lanes, MemStore, Probe, idle_count, lanes, mem, serve};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::events::{EventKind, Hub, LANE_GRACE_SECS, LANE_HANDOFF};
use fleet_orchestrator::manager::{base_consumer, lane_consumer, shared_consumer};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::protocol::{AskParams, SubscribeParams};
use fleet_orchestrator::spool::SpoolOp;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::LogRead;
use fleet_orchestrator::store::{EventRow, Store};
use fleet_orchestrator::top;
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
            lanes: false,
            consumer,
            project: None,
            judgment_only: true,
            tail: None,
            manager: None,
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
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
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
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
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
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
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
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: None,
        judgment_only: true,
        tail: Some(3),
        manager: None,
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
            lanes: false,
            consumer: Some(format!("look:{i}")),
            project: None,
            judgment_only: true,
            tail: None,
            manager: None,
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
        lanes: false,
        consumer: None,
        project: None,
        judgment_only: true,
        tail: None,
        manager: None,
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

const ALPHA: Option<&str> = Some("alpha");
const BETA: Option<&str> = Some("beta");
const NONE: [i64; 0] = [];

#[test]
fn handover_is_a_judgment_event() {
    assert_eq!(EventKind::Handover.wire(), "HANDOVER");
    assert!(EventKind::Handover.judgment());
}

#[tokio::test(start_paused = true)]
async fn two_named_followers_get_only_their_events() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    let mut alpha = f.follow(ALPHA).await;
    let mut beta = f.follow(BETA).await;
    let on_alpha = f.event(ALPHA).await;
    let on_beta = f.event(BETA).await;
    let power = f.plain(EventKind::NoSpawn, None).await;
    assert_eq!(alpha.got().await, [on_alpha, power]);
    assert_eq!(beta.got().await, [on_beta, power]);
    assert_eq!(base.got().await, [power]);
}

#[tokio::test(start_paused = true)]
async fn named_cursor_survives_a_restart() {
    let mut f = lanes().await;
    let first = f.event(ALPHA).await;
    let second = f.event(ALPHA).await;
    let mut alpha = f.follow(ALPHA).await;
    assert_eq!(alpha.got().await, [first, second]);
    alpha.ack(first).await;
    alpha.leave().await;
    f.hub = Hub::new(f.store.clone(), f.clock.clone());
    assert_eq!(f.follow(ALPHA).await.got().await, [second]);
}

#[tokio::test(start_paused = true)]
async fn detached_lane_reaches_default_once() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    let id = f.event(ALPHA).await;
    assert_eq!(base.got().await, NONE);
    f.tick_after(61).await;
    assert_eq!(base.got().await, [id]);
    assert_eq!(
        f.hub.detached_lanes("demo").await.unwrap(),
        ["alpha", "beta"]
    );
    assert!(f.hub.detached_lanes("side-app").await.unwrap().is_empty());
    base.ack(id).await;
    f.tick_after(1).await;
    assert_eq!(base.got().await, NONE);
    base.leave().await;
    assert_eq!(f.follow(None).await.got().await, NONE);
    assert_eq!(f.follow(ALPHA).await.got().await, NONE);
}

#[tokio::test(start_paused = true)]
async fn lane_waits_for_the_grace() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    let alpha = f.follow(ALPHA).await;
    // long after the daemon started: only the drop counts
    f.tick_after(1000).await;
    alpha.leave().await;
    let id = f.event(ALPHA).await;
    f.tick_after(59).await;
    assert_eq!(base.got().await, NONE);
    f.tick_after(2).await;
    assert_eq!(base.got().await, [id]);
}

#[tokio::test(start_paused = true)]
async fn attach_waits_for_unacked() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let five = f.event(ALPHA).await;
    assert_eq!(base.got().await, [five]);
    let mut alpha = f.follow(ALPHA).await;
    assert!(f.hub.is_attached(&lane_consumer("demo", "alpha")));
    assert_eq!(alpha.got().await, NONE);
    base.ack(five).await;
    let six = f.event(ALPHA).await;
    assert_eq!(alpha.got().await, [six]);
    assert_eq!(base.got().await, NONE);
}

#[tokio::test(start_paused = true)]
async fn attach_after_default_died_unacked() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let five = f.event(ALPHA).await;
    assert_eq!(base.got().await, [five]);
    let mut alpha = f.follow(ALPHA).await;
    assert_eq!(alpha.got().await, NONE);
    base.leave().await;
    assert_eq!(alpha.got().await, [five]);
}

/// An ack that arrives right before the connection ends still counts.
#[tokio::test(start_paused = true)]
async fn last_ack_of_a_leaving_default_counts() {
    let f = lanes().await;
    for _ in 0..20 {
        let mut base = f.follow(None).await;
        f.tick_after(61).await;
        let id = f.event(ALPHA).await;
        assert_eq!(base.got().await, [id]);
        base.send_ack(id);
        base.leave().await;
        assert_eq!(f.cursor(ALPHA).await, id);
    }
}

#[tokio::test(start_paused = true)]
async fn late_ack_never_rewinds_a_lane() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let five = f.event(ALPHA).await;
    assert_eq!(base.got().await, [five]);
    let mut alpha = f.follow(ALPHA).await;
    let six = f.event(ALPHA).await;
    assert_eq!(alpha.got().await, NONE);
    tokio::time::sleep(LANE_HANDOFF).await;
    assert_eq!(alpha.got().await, [five, six]);
    alpha.ack(six).await;
    base.ack(five).await;
    assert_eq!(f.cursor(ALPHA).await, six);
    assert_eq!(f.cursor(None).await, 0);
}

#[tokio::test(start_paused = true)]
async fn lane_ack_leaves_the_base_cursor() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let four = f.event(None).await;
    let nine = f.event(ALPHA).await;
    assert_eq!(base.got().await, [four, nine]);
    base.ack(nine).await;
    // a second ack of the same id is no base event either
    base.ack(nine).await;
    assert_eq!(f.cursor(ALPHA).await, nine);
    assert!(f.cursor(None).await < four);
    base.ack(four).await;
    assert_eq!(f.cursor(None).await, four);
}

/// The default follower was stuck while the named one came, read and left again.
#[tokio::test(start_paused = true)]
async fn stuck_default_does_not_repeat_what_the_named_one_acked() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let mut ids = Vec::new();
    for _ in 0..400 {
        ids.push(f.event(ALPHA).await);
    }
    events_support::settle().await;
    let mut alpha = f.follow(ALPHA).await;
    tokio::time::sleep(LANE_HANDOFF).await;
    assert_eq!(alpha.got().await, ids);
    alpha.ack(*ids.last().unwrap()).await;
    assert_eq!(alpha.got().await, NONE);
    alpha.leave().await;
    f.tick_after(61).await;
    // only what had filled its output before
    assert_eq!(base.got().await, ids[..256]);
}

/// [`FakeClock`] that gives an earlier time once, as after a step of the wall clock.
struct Glitch {
    inner: Arc<FakeClock>,
    once: std::sync::Mutex<Option<jiff::Timestamp>>,
}

impl Clock for Glitch {
    fn now(&self) -> jiff::Timestamp {
        let once = self.once.lock().unwrap().take();
        once.unwrap_or_else(|| self.inner.now())
    }

    fn boot_time(&self) -> jiff::Timestamp {
        self.inner.boot_time()
    }

    fn monotonic(&self) -> Duration {
        self.inner.monotonic()
    }
}

/// An event the default follower could not take keeps the later ones of its lane behind it.
#[tokio::test(start_paused = true)]
async fn failed_claim_holds_back_the_rest_of_the_lane() {
    let mut f = lanes().await;
    let start = f.clock.now();
    let clock = Arc::new(Glitch {
        inner: f.clock.clone(),
        once: Default::default(),
    });
    f.hub = Hub::new(f.store.clone(), clock.clone());
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let mut ids = Vec::new();
    for _ in 0..400 {
        ids.push(f.event(ALPHA).await);
    }
    events_support::settle().await;
    // the output is full: the next reading of the clock is the claim of the 257th event
    *clock.once.lock().unwrap() = Some(start);
    assert_eq!(base.got().await, ids);
}

#[tokio::test(start_paused = true)]
async fn old_follower_gets_every_event() {
    let f = lanes().await;
    let ids = [
        f.event(ALPHA).await,
        f.event(None).await,
        f.event(ALPHA).await,
        f.plain(EventKind::NoSpawn, None).await,
        f.event(BETA).await,
    ];
    let base = base_consumer("demo");
    let mut old = f.follow_as(&base, Some("demo"), false).await;
    let _alpha = f.follow(ALPHA).await;
    assert_eq!(old.got().await, ids);
    old.ack(ids[4]).await;
    assert_eq!(f.cursor(None).await, ids[4]);
    f.tick_after(61).await;
    assert_eq!(old.got().await, NONE);
}

/// `--consumer manager:demo` without a project reads every project, on its one cursor.
#[tokio::test(start_paused = true)]
async fn base_consumer_without_its_project_has_no_lanes() {
    let f = lanes().await;
    let ids = [
        f.event(ALPHA).await,
        f.plain(EventKind::Reload, Some("side-app")).await,
    ];
    let mut all = f.follow_as(&base_consumer("demo"), None, true).await;
    f.tick_after(61).await;
    assert_eq!(all.got().await, ids);
    all.ack(ids[1]).await;
    assert_eq!(f.cursor(None).await, ids[1]);
    assert_eq!(f.cursor(ALPHA).await, 0);
}

#[tokio::test(start_paused = true)]
async fn idle_and_new_issue_go_to_default_only() {
    let f = lanes().await;
    let mut alpha = f.follow(ALPHA).await;
    let free = || Probe(std::sync::Mutex::new((0, 2)));
    f.tick(free()).await;
    assert_eq!(idle_count(&f.store).await, 0);
    let mut base = f.follow(None).await;
    f.tick(free()).await;
    assert_eq!(idle_count(&f.store).await, 1);
    let idle = f.store.max_event_id().await.unwrap().unwrap();
    let issue = f.plain(EventKind::NewIssue, Some("demo")).await;
    assert_eq!(base.got().await, [idle, issue]);
    assert_eq!(alpha.got().await, NONE);
}

#[tokio::test(start_paused = true)]
async fn reload_once_per_project() {
    let f = lanes().await;
    let mut names = vec![base_consumer("demo")];
    for m in ["alpha", "beta"] {
        names.extend([lane_consumer("demo", m), shared_consumer("demo", m)]);
    }
    for n in &names {
        f.store.set_cursor(n, 0).await.unwrap();
    }
    f.hub.check_reload("0.6.0").await.unwrap();
    assert_eq!(f.hub.check_reload("0.6.1").await.unwrap(), 1);
    let id = f.store.max_event_id().await.unwrap().unwrap();
    for manager in [None, ALPHA, BETA] {
        assert_eq!(f.follow(manager).await.got().await, [id], "{manager:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn shared_starts_at_the_latest_event() {
    let f = lanes().await;
    f.plain(EventKind::NoSpawn, None).await;
    let mut alpha = f.follow(ALPHA).await;
    assert_eq!(alpha.got().await, NONE);
    let cleared = f.plain(EventKind::NoSpawnCleared, None).await;
    assert_eq!(alpha.got().await, [cleared]);
    alpha.ack(cleared).await;
    let shared = shared_consumer("demo", "alpha");
    assert_eq!(f.store.cursor(&shared).await.unwrap(), cleared);
    assert_eq!((f.cursor(ALPHA).await, f.cursor(None).await), (0, 0));
    // what happens while it is away waits for it
    alpha.leave().await;
    let again = f.plain(EventKind::NoSpawn, None).await;
    assert_eq!(f.follow(ALPHA).await.got().await, [again]);
}

/// `top`'s state and last-seen time of `alpha`, as if nothing was attached.
async fn alpha_in_top(f: &Lanes) -> (String, Option<i64>) {
    let now = f.clock.now().as_second();
    let t = top::build(&*f.store, &|_| false, now, false).await.unwrap();
    let row = t.managers.into_iter().find(|m| m.name.as_deref() == ALPHA);
    let row = row.expect("no row of alpha");
    (row.state, row.last_seen_s)
}

/// Only the manager's own acks say when it was last seen.
#[tokio::test(start_paused = true)]
async fn lane_acks_refresh_the_last_seen_time() {
    let f = lanes().await;
    let shared = shared_consumer("demo", "alpha");
    let mut alpha = f.follow(ALPHA).await;
    let start = f.store.cursor(&shared).await.unwrap();
    // an event every manager reads stays unacked: its cursor must not move
    let power = f.plain(EventKind::NoSpawn, None).await;
    assert_eq!(alpha.got().await, [power]);
    for _ in 0..5 {
        f.tick_after(300).await;
        let id = f.event(ALPHA).await;
        assert_eq!(alpha.got().await, [id]);
        alpha.ack(id).await;
    }
    alpha.leave().await;
    f.tick_after(61).await;
    assert_eq!(alpha_in_top(&f).await, ("stale".into(), Some(61)));
    assert_eq!(f.store.cursor(&shared).await.unwrap(), start);

    let mut base = f.follow(None).await;
    assert_eq!(base.got().await, [power]);
    let id = f.event(ALPHA).await;
    assert_eq!(base.got().await, [id]);
    base.ack(id).await;
    assert_eq!(f.cursor(ALPHA).await, id);
    f.tick_after(9).await;
    assert_eq!(alpha_in_top(&f).await, ("stale".into(), Some(70)));
    assert_eq!(f.store.cursor(&shared).await.unwrap(), start);
}

/// What was logged while the guard lived.
#[derive(Clone, Default)]
struct Logged(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logged {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn failed_last_seen_refresh_keeps_the_subscription() {
    let logged = Logged::default();
    let writer = logged.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .finish(),
    );
    let f = lanes().await;
    let mut alpha = f.follow(ALPHA).await;
    let first = f.event(ALPHA).await;
    assert_eq!(alpha.got().await, [first]);
    f.store.fail_next_advance(&shared_consumer("demo", "alpha"));
    alpha.ack(first).await;
    let next = f.event(ALPHA).await;
    assert_eq!(alpha.got().await, [next]);
    alpha.ack(next).await;
    assert_eq!(f.cursor(ALPHA).await, next);
    let text = String::from_utf8(logged.0.lock().unwrap().clone()).unwrap();
    assert!(
        text.contains("WARN") && text.contains("last seen not refreshed"),
        "{text}"
    );
}

#[tokio::test(start_paused = true)]
async fn empty_lanes_do_not_read_the_log_again() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    f.tick_after(61).await;
    let mut last = 0;
    for _ in 0..20 {
        last = f.event(None).await;
    }
    assert_eq!(base.got().await.len(), 20);
    f.store.take_event_reads();
    let next = f.event(None).await;
    assert_eq!(base.got().await, [next]);
    let reads = f.store.take_event_reads();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|at| *at >= last), "{reads:?} from {last}");
    // the stored cursors stay where the last ack left them
    assert_eq!((f.cursor(ALPHA).await, f.cursor(BETA).await), (0, 0));
    let id = f.event(ALPHA).await;
    assert_eq!(base.got().await, [id]);
}

/// An event written while a follower finds its lane empty still arrives, once.
#[tokio::test(start_paused = true)]
async fn event_written_during_an_empty_read_is_not_lost() {
    for read in [LogRead::MaxId, LogRead::Empty] {
        for manager in [None, ALPHA] {
            let f = lanes().await;
            let mut follower = f.follow(manager).await;
            assert_eq!(follower.got().await, NONE);
            f.store.write_after_next(read, f.new_event(manager));
            let other = f.event(BETA).await;
            assert_eq!(
                follower.got().await,
                [other + 1],
                "{manager:?} after {read:?}"
            );
            assert_eq!(f.store.max_event_id().await.unwrap(), Some(other + 1));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn two_default_followers_share_a_lane() {
    let f = lanes().await;
    let mut one = f.follow(None).await;
    let mut two = f.follow(None).await;
    f.tick_after(61).await;
    let id = f.event(ALPHA).await;
    assert_eq!(one.got().await, [id]);
    assert_eq!(two.got().await, [id]);
    one.ack(id).await;
    f.tick_after(1).await;
    assert_eq!(one.got().await, NONE);
    assert_eq!(two.got().await, NONE);
    // the second one ends without an ack of its own
    two.leave().await;
    assert_eq!(f.follow(None).await.got().await, NONE);
    let next = f.event(ALPHA).await;
    assert_eq!(one.got().await, [next]);
}

/// A named manager reconnects before its first connection ended.
#[tokio::test(start_paused = true)]
async fn second_connection_of_a_named_manager() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    let mut first = f.follow(ALPHA).await;
    let acked = f.event(ALPHA).await;
    let open = f.event(ALPHA).await;
    assert_eq!(first.got().await, [acked, open]);
    first.ack(acked).await;
    let mut second = f.follow(ALPHA).await;
    assert_eq!(second.got().await, [open]);
    let both = f.event(ALPHA).await;
    assert_eq!(first.got().await, [both]);
    assert_eq!(second.got().await, [both]);
    first.leave().await;
    f.tick_after(61).await;
    let last = f.event(ALPHA).await;
    assert_eq!(second.got().await, [last]);
    second.ack(both).await;
    second.leave().await;
    assert_eq!(f.follow(ALPHA).await.got().await, [last]);
    assert_eq!(base.got().await, NONE);
}

#[test]
fn grace_outlasts_a_reconnect() {
    assert_eq!(LANE_GRACE_SECS, 60);
    assert_eq!(LANE_HANDOFF, Duration::from_secs(5));
}

#[test]
fn client_prints_older_ids() {
    use std::io::{Read, Write};
    let (env, paths) = setup();
    let listener = std::os::unix::net::UnixListener::bind(&paths.socket_path).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleet"));
    cmd.env_clear()
        .envs(env.env_vars())
        .arg("events")
        .args(ARGS)
        .stdout(Stdio::piped());
    let mut child = ChildGuard(cmd.spawn().unwrap());
    let mut conn = support::accept_timeout(&listener, Duration::from_secs(20)).expect("no client");
    conn.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut lines = BufReader::new(conn.try_clone().unwrap()).lines();
    let mut read = || -> serde_json::Value {
        serde_json::from_str(&lines.next().expect("client left").unwrap()).unwrap()
    };
    assert_eq!(read()["method"], "hello");
    let hello = serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
        "daemon_version": "t", "protocol": [1, 0], "pid": 1, "socket": "s"}});
    writeln!(conn, "{hello}").unwrap();
    let sub = read();
    assert_eq!(sub["method"], "subscribe");
    let mut acks = Vec::new();
    for id in [9, 4, 9] {
        let row = serde_json::json!({"jsonrpc": "2.0", "method": "event", "params": {
            "id": id, "ts": 0, "project": "demo", "run_id": null, "ticket": "T-1",
            "kind": "BLOCKED", "judgment": true, "payload": {"detail": "x"}}});
        writeln!(conn, "{row}").unwrap();
        acks.push(read()["params"]["id"].as_i64().unwrap());
    }
    // every line is printed before its ack
    child.kill().unwrap();
    let mut out = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut out)
        .unwrap();
    assert_eq!(out, "BLOCKED T-1 x (#9)\nBLOCKED T-1 x (#4)\n");
    assert_eq!(acks, [9, 4, 9]);
    assert_eq!(sub["params"]["lanes"], true);
    assert_eq!(sub["params"]["consumer"], "manager:demo");
}

#[tokio::test]
async fn a_look_for_a_manager_shows_what_its_follower_would_get() {
    let f = lanes().await;
    let default = f.event(None).await;
    let alpha = f.event(Some("alpha")).await;
    f.event(Some("beta")).await;
    let global = f.plain(EventKind::NoSpawn, None).await;
    for (name, want) in [("alpha", [alpha, global]), ("default", [default, global])] {
        let (mut rx, _acks) = f.hub.subscribe(SubscribeParams {
            consumer: Some("look:1".into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: Some(10),
            lanes: false,
            manager: Some(name.into()),
        });
        let mut ids = Vec::new();
        while let Ok(Some(v)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
            ids.push(v["params"]["id"].as_i64().unwrap());
        }
        assert_eq!(ids, want, "{name}");
    }
}

/// A notice about a host that did not reach the owner has no project and no run: every manager
/// that follows with a project gets it. With a project or a run it goes where it always did.
#[tokio::test(start_paused = true)]
async fn lost_host_notices_reach_followers_with_a_project() {
    let f = lanes().await;
    let mut base = f.follow(None).await;
    let mut alpha = f.follow(ALPHA).await;
    let lost = f
        .hub
        .emit(EventKind::Undelivered.new_event(None, None, Some("vm"), "x"))
        .await
        .unwrap();
    assert_eq!(base.got().await, [lost]);
    assert_eq!(alpha.got().await, [lost]);

    f.plain(EventKind::Undelivered, Some("side-app")).await;
    let own = f.plain(EventKind::Undelivered, Some("demo")).await;
    let mut run = f.new_event(BETA);
    run.kind = EventKind::Undelivered.wire().into();
    run.project = None;
    f.hub.emit(run).await.unwrap();
    assert_eq!(base.got().await, [own]);
    assert_eq!(alpha.got().await, NONE);
}
