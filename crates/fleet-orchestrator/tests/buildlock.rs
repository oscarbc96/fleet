mod support;

use std::fs;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command as Std, Stdio};
use std::time::{Duration, SystemTime};

use fleet_orchestrator::buildlock::{is_stale, release, try_take};
use fleet_orchestrator::clock::Clock;
use jiff::Timestamp;
use support::TestEnv;

struct TestClock {
    boot: i64,
}

impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }
    fn boot_time(&self) -> Timestamp {
        Timestamp::from_second(self.boot).unwrap()
    }
}

/// Kills the child on drop so a failing assertion never leaks sleepers.
struct Guard(std::process::Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn old_boot() -> TestClock {
    TestClock { boot: 1_000_000 }
}

fn set_age(dir: &Path, secs: u64) {
    let f = fs::File::open(dir).unwrap();
    f.set_modified(SystemTime::now() - Duration::from_secs(secs))
        .unwrap();
}

fn dead_pid() -> u32 {
    let mut c = Std::new("true").spawn().unwrap();
    let pid = c.id();
    c.wait().unwrap();
    pid
}

#[test]
fn takes_first_free_slot() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    let cmd = "x".repeat(200);
    assert!(try_take(&slot, &cmd, std::process::id(), &old_boot()).unwrap());
    assert_eq!(
        fs::read_to_string(slot.join("cmd")).unwrap(),
        "x".repeat(120)
    );
    assert_eq!(
        fs::read_to_string(slot.join("pid")).unwrap(),
        std::process::id().to_string()
    );
}

#[test]
fn second_holder_takes_slot_two() {
    let t = tempfile::tempdir().unwrap();
    let bl = t.path().to_path_buf();
    let me = std::process::id();
    let c = old_boot();
    assert!(try_take(&bl.join("buildlock.d"), "a", me, &c).unwrap());
    assert!(!try_take(&bl.join("buildlock.d"), "b", me + 1, &c).unwrap());
    assert!(try_take(&bl.join("buildlock.d.2"), "b", me, &c).unwrap());
}

#[test]
fn third_waits() {
    let env = TestEnv::new();
    let bl = env.temp.path().join("buildlock");
    fs::create_dir_all(&bl).unwrap();
    let c = old_boot();
    let mut sleepers = Vec::new();
    for slot in ["buildlock.d", "buildlock.d.2"] {
        let s = Guard(Std::new("sleep").arg("30").spawn().unwrap());
        assert!(try_take(&bl.join(slot), "sleeper", s.0.id(), &c).unwrap());
        sleepers.push(s);
    }
    let mut std_cmd = Std::new(assert_cmd::cargo::cargo_bin("fleet-next"));
    std_cmd.args(["lock", "true"]).env_clear();
    for (k, v) in env.env_vars() {
        std_cmd.env(k, v);
    }
    std_cmd
        .env("FLEET_LOCK_RETRY_MS", "50")
        .env("PATH", std::env::var("PATH").unwrap())
        .stderr(Stdio::piped());
    let mut run = Guard(std_cmd.spawn().unwrap());
    // wait until the child reports the busy slots (it may start slowly under load)
    let stderr = run.0.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut all = String::new();
        for line in std::io::BufRead::lines(std::io::BufReader::new(stderr)).map_while(Result::ok) {
            all.push_str(&line);
            all.push('\n');
            let _ = tx.send(all.clone());
        }
    });
    let first = rx
        .recv_timeout(Duration::from_secs(20))
        .expect("busy message");
    assert!(run.0.try_wait().unwrap().is_none(), "third must wait");
    sleepers[0].0.kill().unwrap();
    sleepers[0].0.wait().unwrap();
    // dead pid makes slot one stale; the waiter reclaims it
    let st = run.0.wait().unwrap();
    assert!(st.success());
    assert!(
        first.contains("fleet lock: both slots busy (sleeper;sleeper)"),
        "stderr: {first}"
    );
}

#[test]
fn hung_fleetd_does_not_block_lock() {
    let env = TestEnv::new();
    let state = env.temp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    // never accepts nor replies: connects land in the backlog and every call hangs
    let listener = std::os::unix::net::UnixListener::bind(state.join("fleetd.sock")).unwrap();
    // Accept the acquire connection only to timestamp it, then hold it without a reply. The
    // limit is timed from there: how long the child takes to start (process launch under
    // load) is not the lock blocking.
    let (tx, accepted) = std::sync::mpsc::channel();
    {
        let l = listener.try_clone().unwrap();
        std::thread::spawn(move || {
            if let Ok((conn, _)) = l.accept() {
                let _ = tx.send((std::time::Instant::now(), conn));
            }
        });
    }
    let start = std::time::Instant::now();
    let out = env
        .fleet(&["lock", "sh", "-c", "exit 5"])
        .env("PATH", std::env::var("PATH").unwrap())
        .output()
        .unwrap();
    let end = std::time::Instant::now();
    assert_eq!(out.status.code(), Some(5));
    // the connect happened at least 2 s before the exit; this only guards a missing one
    let (connected, _held) = accepted
        .recv_timeout(Duration::from_secs(10))
        .expect("acquire never connected");
    let took = end - connected;
    assert!(
        took < Duration::from_secs(7),
        "lock blocked on hung fleetd: {took:?} after the acquire connected"
    );
    let total = end - start;
    assert!(
        total >= Duration::from_secs(2),
        "timeout not exercised: {total:?}"
    );
    // the acquire event timed out, so the release event must not try (and pay 2 s) again
    listener.set_nonblocking(true).unwrap();
    let again = listener.accept();
    assert!(
        again
            .as_ref()
            .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock),
        "release retried a hung fleetd"
    );
}

#[test]
fn slot_from_before_boot_is_reclaimed() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    // live pid: our parent
    let parent = std::os::unix::process::parent_id();
    assert!(try_take(&slot, "old", parent, &old_boot()).unwrap());
    set_age(&slot, 100);
    let boot = TestClock {
        boot: Timestamp::now().as_second() - 50,
    };
    assert!(is_stale(&slot, &boot));
    assert!(try_take(&slot, "new", std::process::id(), &boot).unwrap());
    assert_eq!(fs::read_to_string(slot.join("cmd")).unwrap(), "new");
}

#[test]
fn dead_pid_reclaimed() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    assert!(try_take(&slot, "old", dead_pid(), &old_boot()).unwrap());
    assert!(try_take(&slot, "new", std::process::id(), &old_boot()).unwrap());
    assert_eq!(fs::read_to_string(slot.join("cmd")).unwrap(), "new");
    assert!(
        !t.path()
            .join(format!("buildlock.d.stale.{}", std::process::id()))
            .exists()
    );
}

#[test]
fn no_pid_younger_than_60s_kept() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    fs::create_dir(&slot).unwrap();
    set_age(&slot, 10);
    assert!(!try_take(&slot, "x", std::process::id(), &old_boot()).unwrap());
    assert!(slot.exists());
}

#[test]
fn no_pid_older_than_60s_reclaimed() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    fs::create_dir(&slot).unwrap();
    set_age(&slot, 120);
    assert!(try_take(&slot, "x", std::process::id(), &old_boot()).unwrap());
}

#[test]
fn release_only_own() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    fs::create_dir(&slot).unwrap();
    fs::write(slot.join("pid"), "12345").unwrap();
    release(&slot, 999);
    assert!(slot.exists());
    release(&slot, 12345);
    assert!(!slot.exists());
}

#[test]
fn child_env_capped() {
    let env = TestEnv::new();
    let out = env
        .fleet(&[
            "lock",
            "sh",
            "-c",
            "echo $GOFLAGS $GOMAXPROCS $CARGO_BUILD_JOBS; exit 7",
        ])
        .env("PATH", std::env::var("PATH").unwrap())
        .env("GOFLAGS", "-mod=mod")
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "-mod=mod -p=4 4 4"
    );
    assert_eq!(out.status.code(), Some(7));
    // slot released
    assert!(!env.temp.path().join("buildlock/buildlock.d").exists());
}

#[test]
fn light_refused_exit_3() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    fs::write(run.join("guard.json"), r#"{"exec":"light"}"#).unwrap();
    env.fleet(&["lock", "true"])
        .env("FLEET_RUN", &run)
        .assert()
        .code(3)
        .stderr(predicates::str::contains(
            "fleet lock: light worker: no local builds or tests; push and let CI run them",
        ));
    let bash = env.temp.path().join("bashrun");
    fs::create_dir_all(&bash).unwrap();
    fs::write(bash.join("meta.json"), r#"{"light":true}"#).unwrap();
    env.fleet(&["lock", "true"])
        .env("FLEET_RUN", &bash)
        .assert()
        .code(3);
}

#[test]
fn bash_and_rust_exclude_each_other() {
    let Some(real) = std::env::var_os("FLEET_BASH_HOME_REAL") else {
        eprintln!("skipped: FLEET_BASH_HOME_REAL not set");
        return;
    };
    let bash_lock = Path::new(&real).join("bin/buildlock");
    let env = TestEnv::new();
    let home = env.temp.path().join("home");
    fs::create_dir_all(home.join(".cache")).unwrap();
    let path = std::env::var("PATH").unwrap();
    let bash = |n: &str| {
        Std::new(&bash_lock)
            .env_remove("FLEET_RUN")
            .env_remove("FLEET_LIGHT")
            .args(["sleep", n])
            .env("HOME", &home)
            .env("FLEET_HOME", &real)
            .env("PATH", &path)
            .process_group(0)
            .spawn()
            .unwrap()
    };
    let rust = |args: &[&str]| {
        let mut c = Std::new(assert_cmd::cargo::cargo_bin("fleet-next"));
        c.arg("lock")
            .args(args)
            .env_clear()
            .env("HOME", &home)
            .env("PATH", &path);
        c.env("FLEET_BUILDLOCK_DIR", home.join(".cache"))
            .env("FLEET_LOCK_RETRY_MS", "100");
        c
    };
    // bash holds both slots, rust waits
    let mut b1 = Guard(bash("3"));
    let mut b2 = Guard(bash("3"));
    std::thread::sleep(Duration::from_millis(800));
    let start = std::time::Instant::now();
    assert!(rust(&["true"]).status().unwrap().success());
    assert!(
        start.elapsed() >= Duration::from_millis(1000),
        "rust must have waited"
    );
    b1.0.wait().unwrap();
    b2.0.wait().unwrap();
    // rust holds both, bash waits
    let mut r1 = Guard(rust(&["sleep", "3"]).spawn().unwrap());
    let mut r2 = Guard(rust(&["sleep", "3"]).spawn().unwrap());
    std::thread::sleep(Duration::from_millis(800));
    let start = std::time::Instant::now();
    let st = Std::new(&bash_lock)
        .arg("true")
        .env_remove("FLEET_RUN")
        .env_remove("FLEET_LIGHT")
        .env("HOME", &home)
        .env("FLEET_HOME", &real)
        .env("PATH", &path)
        .status()
        .unwrap();
    assert!(st.success());
    assert!(
        start.elapsed() >= Duration::from_millis(1000),
        "bash must have waited"
    );
    r1.0.wait().unwrap();
    r2.0.wait().unwrap();
}

#[test]
fn non_numeric_pid_is_stale_at_once() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    fs::create_dir(&slot).unwrap();
    fs::write(slot.join("pid"), "junk").unwrap();
    assert!(is_stale(&slot, &old_boot()));
}

/// A winner that just made the slot has created `pid` but not written it yet (bash
/// `echo $$ > pid` truncates first). A waiter that looks in that instant must see a fresh slot,
/// not a stale one, or it moves the winner's slot aside and two builds hold it.
#[test]
fn fresh_slot_with_empty_pid_is_not_stale() {
    let t = tempfile::tempdir().unwrap();
    let slot = t.path().join("buildlock.d");
    fs::create_dir(&slot).unwrap();
    fs::write(slot.join("pid"), "").unwrap();
    assert!(!is_stale(&slot, &old_boot()));
    assert!(!try_take(&slot, "new", std::process::id(), &old_boot()).unwrap());
    // with no pid for longer than the grace it is reclaimable, like bash
    set_age(&slot, 100);
    assert!(is_stale(&slot, &old_boot()));
}

#[test]
fn run_dir_without_files_falls_back_to_fleet_light() {
    use fleet_orchestrator::buildlock::refusal_with;
    let t = tempfile::tempdir().unwrap();
    let run = t.path().to_string_lossy().into_owned();
    let get = |light: bool| {
        let run = run.clone();
        move |k: &str| match k {
            "FLEET_RUN" => Some(run.clone()),
            "FLEET_LIGHT" if light => Some("1".into()),
            _ => None,
        }
    };
    assert!(refusal_with(get(true)).is_some());
    assert!(refusal_with(get(false)).is_none());
}

/// Several waiters see the same stale owner at once: exactly one of them gets the slot, the
/// others never move the winner's fresh slot aside.
#[test]
fn concurrent_stale_reclaim_gives_one_winner() {
    use std::sync::{Arc, Barrier};
    let sleepers: Vec<Guard> = (0..6)
        .map(|_| Guard(Std::new("sleep").arg("30").spawn().unwrap()))
        .collect();
    let pids: Vec<u32> = sleepers.iter().map(|s| s.0.id()).collect();
    // FLEET_TEST_RECLAIM_ROUNDS raises the rounds for a stress run
    let rounds = std::env::var("FLEET_TEST_RECLAIM_ROUNDS")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(60);
    for round in 0..rounds {
        let t = tempfile::tempdir().unwrap();
        let slot = t.path().join("buildlock.d");
        assert!(try_take(&slot, "old", dead_pid(), &old_boot()).unwrap());
        let gate = Arc::new(Barrier::new(pids.len()));
        let handles: Vec<_> = pids
            .iter()
            .map(|&pid| {
                let (slot, gate) = (slot.clone(), gate.clone());
                std::thread::spawn(move || {
                    gate.wait();
                    try_take(&slot, "new", pid, &old_boot()).unwrap()
                })
            })
            .collect();
        let winners = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|w| *w)
            .count();
        assert_eq!(winners, 1, "round {round}");
        assert!(
            !t.path().join("buildlock.d.reclaim").exists(),
            "reclaim lock left behind"
        );
    }
}

#[test]
fn remote_env_refuses_with_vm_hint() {
    use fleet_orchestrator::buildlock::refusal_with;
    use fleet_orchestrator::config::ExecLevel;
    let get = |k: &str| (k == "FLEET_EXEC").then(|| "remote".to_string());
    assert_eq!(refusal_with(get), Some(ExecLevel::Remote));
}

#[test]
fn fleet_lock_remote_prints_vm_hint() {
    let env = support::TestEnv::new();
    let out = env
        .fleet(&["lock", "true"])
        .env("FLEET_EXEC", "remote")
        .env("FLEET_HOST", "vm")
        .assert()
        .code(3);
    let err = String::from_utf8_lossy(&out.get_output().stderr).to_string();
    assert!(
        err.contains("remote:vm worker: run builds and tests on the host"),
        "{err}"
    );
}
