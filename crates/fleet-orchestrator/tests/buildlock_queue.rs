//! `fleet lock` hands its slots to waiters oldest first.

mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as Std, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant, SystemTime};

use fleet_orchestrator::buildlock::try_take;
use fleet_orchestrator::clock::SystemClock;
use support::TestEnv;

const LIMIT: Duration = Duration::from_secs(20);

/// Kills the child on drop so a failing assertion never leaks processes.
struct Guard(Child);

impl Guard {
    /// Kill and reap, so its pid is dead for the waiters.
    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.kill();
    }
}

fn set_age(file: &Path, secs: u64) {
    fs::File::open(file)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(secs))
        .unwrap();
}

/// Both slots held by `sleep` processes; killing one frees its slot.
struct Fixture {
    env: TestEnv,
    holders: Vec<Guard>,
}

struct Waiter {
    proc: Guard,
    lines: Receiver<String>,
}

impl Fixture {
    fn new() -> Self {
        let env = TestEnv::new();
        fs::create_dir_all(env.temp.path().join("buildlock")).unwrap();
        let holders = ["buildlock.d", "buildlock.d.2"]
            .iter()
            .map(|slot| {
                let s = Guard(Std::new("sleep").arg("120").spawn().unwrap());
                let dir = env.temp.path().join("buildlock").join(slot);
                assert!(try_take(&dir, "sleeper", s.0.id(), &SystemClock).unwrap());
                s
            })
            .collect();
        Self { env, holders }
    }

    fn queue(&self) -> PathBuf {
        self.env.temp.path().join("buildlock/buildlock.queue")
    }

    fn queued(&self) -> usize {
        fs::read_dir(self.queue()).map_or(0, |d| d.count())
    }

    /// The file of the one waiter in the queue.
    fn only_file(&self) -> PathBuf {
        let mut files = fs::read_dir(self.queue()).unwrap();
        let file = files.next().unwrap().unwrap().path();
        assert!(files.next().is_none());
        file
    }

    /// The file of a killed waiter, first in the queue, last renewed `secs` ago. Its pid now
    /// belongs to a live process: this test.
    fn leftover(&self, secs: u64) -> PathBuf {
        fs::create_dir_all(self.queue()).unwrap();
        let file = self
            .queue()
            .join(format!("{:020}-{}", 1, std::process::id()));
        fs::write(&file, "").unwrap();
        set_age(&file, secs);
        file
    }

    /// Names in the order the waiters ran.
    fn ran(&self) -> Vec<String> {
        fs::read_to_string(self.env.temp.path().join("ran"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Start `fleet lock` with a command that logs `name`, polling every `retry_ms`.
    fn start(&self, name: &str, retry_ms: u32, extra: &[(&str, &str)]) -> Waiter {
        let mut cmd = Std::new(env!("CARGO_BIN_EXE_fleet"));
        cmd.args(["lock", "sh", "-c", "echo \"$1\" >> \"$2\"", "sh", name])
            .arg(self.env.temp.path().join("ran"))
            .env_clear()
            .envs(self.env.env_vars())
            .env("PATH", std::env::var("PATH").unwrap())
            .env("FLEET_LOCK_RETRY_MS", retry_ms.to_string())
            .envs(extra.iter().copied())
            .stderr(Stdio::piped());
        let mut proc = Guard(cmd.spawn().unwrap());
        let stderr = proc.0.stderr.take().unwrap();
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for l in std::io::BufRead::lines(std::io::BufReader::new(stderr)).map_while(Result::ok)
            {
                let _ = tx.send(l);
            }
        });
        Waiter { proc, lines }
    }

    /// Start a waiter and return once it reported the busy slots, so it is in the queue.
    fn waiting(&self, name: &str, retry_ms: u32) -> Waiter {
        let w = self.start(name, retry_ms, &[]);
        let l = w.line();
        assert!(l.contains("both slots busy (sleeper;sleeper)"), "{l}");
        w
    }
}

impl Waiter {
    fn line(&self) -> String {
        self.lines.recv_timeout(LIMIT).expect("a stderr line")
    }

    fn code(&mut self) -> Option<i32> {
        let end = Instant::now() + LIMIT;
        while Instant::now() < end {
            if let Some(st) = self.proc.0.try_wait().unwrap() {
                return st.code();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the waiter never finished");
    }

    fn signal(&self, sig: libc::c_int) {
        // SAFETY: signals our own, not yet reaped child.
        assert_eq!(unsafe { libc::kill(self.proc.0.id() as i32, sig) }, 0);
    }
}

#[test]
fn a_freed_slot_goes_to_the_oldest_waiter() {
    let mut fx = Fixture::new();
    // the oldest polls slowest: without an order both others overtake it
    let mut a = fx.waiting("a", 1500);
    let mut b = fx.waiting("b", 20);
    fx.holders[0].kill();
    let mut c = fx.start("c", 20, &[]);
    assert_eq!(a.code(), Some(0));
    assert_eq!(b.code(), Some(0));
    assert_eq!(c.code(), Some(0));
    assert_eq!(fx.ran(), ["a", "b", "c"]);
    assert_eq!(fx.queued(), 0, "waiter files left behind");
}

#[test]
fn both_slots_freed_serve_the_first_two() {
    let mut fx = Fixture::new();
    let _a = fx.waiting("a", 60_000);
    let mut b = fx.waiting("b", 20);
    fx.holders[0].kill();
    fx.holders[1].kill();
    // one slot stays for the older waiter, the second one is b's without waiting for it
    assert_eq!(b.code(), Some(0));
    assert_eq!(fx.ran(), ["b"]);
}

#[test]
fn a_killed_waiter_does_not_block_the_next() {
    let mut fx = Fixture::new();
    let mut a = fx.waiting("a", 20);
    let mut b = fx.waiting("b", 20);
    assert_eq!(fx.queued(), 2);
    a.proc.kill();
    fx.holders[0].kill();
    assert_eq!(b.code(), Some(0));
    assert_eq!(fx.ran(), ["b"]);
    assert_eq!(fx.queued(), 0, "the dead waiter is cleaned up");
}

#[test]
fn a_waiter_from_before_the_boot_is_dropped() {
    let mut fx = Fixture::new();
    // recent enough that only the boot time tells it is old
    let old = fx.leftover(10);
    let boot = jiff::Timestamp::now().as_second() - 5;
    fx.holders[0].kill();
    let mut a = fx.start("a", 20, &[("FLEET_BOOT_TIME", &boot.to_string())]);
    assert_eq!(a.code(), Some(0));
    assert!(!old.exists());
}

#[test]
fn a_leftover_file_with_a_reused_pid_does_not_block() {
    let mut fx = Fixture::new();
    let old = fx.leftover(60);
    fx.holders[0].kill();
    let mut a = fx.start("a", 20, &[]);
    assert_eq!(a.code(), Some(0));
    assert!(!old.exists());
}

#[test]
fn a_waiter_renews_its_file_between_long_polls() {
    let fx = Fixture::new();
    let _a = fx.waiting("a", 60_000);
    let file = fx.only_file();
    fs::remove_file(&file).unwrap();
    let end = Instant::now() + LIMIT;
    while !file.exists() {
        assert!(Instant::now() < end, "the file never came back");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(fx.queued(), 1);
}

#[test]
fn a_suspended_waiter_does_not_block_and_resumes() {
    let mut fx = Fixture::new();
    let mut a = fx.waiting("a", 200);
    let file = fx.only_file();
    a.signal(libc::SIGSTOP);
    std::thread::sleep(Duration::from_millis(100));
    set_age(&file, 60);
    fx.holders[0].kill();
    let mut b = fx.start("b", 20, &[]);
    assert_eq!(b.code(), Some(0));
    a.signal(libc::SIGCONT);
    assert_eq!(a.code(), Some(0));
    assert_eq!(fx.ran(), ["b", "a"]);
}

#[test]
fn a_signalled_waiter_leaves_the_queue() {
    let fx = Fixture::new();
    for (sig, code) in [(libc::SIGINT, 130), (libc::SIGTERM, 143)] {
        // a long poll must not delay the exit
        let mut a = fx.waiting("a", 60_000);
        assert_eq!(fx.queued(), 1);
        a.signal(sig);
        assert_eq!(a.code(), Some(code));
        assert_eq!(fx.queued(), 0);
    }
    assert!(fx.ran().is_empty(), "a cancelled command must not run");
}

#[test]
fn the_position_counts_down_and_prints_only_on_change() {
    let mut fx = Fixture::new();
    let mut a = fx.waiting("a", 20);
    let mut b = fx.waiting("b", 20);
    let mut c = fx.start("c", 20, &[]);
    let busy = |p: &str| format!("fleet lock: both slots busy (sleeper;sleeper), {p}");
    assert_eq!(c.line(), busy("position 3 of 3"));
    a.proc.kill();
    assert_eq!(c.line(), busy("position 2 of 2"));
    b.signal(libc::SIGTERM);
    b.code();
    assert_eq!(c.line(), busy("position 1 of 1"));
    // many polls later nothing more was printed
    std::thread::sleep(Duration::from_millis(300));
    fx.holders[0].kill();
    assert_eq!(c.code(), Some(0));
    assert_eq!(c.lines.iter().collect::<Vec<_>>(), Vec::<String>::new());
}

#[test]
fn an_unusable_queue_dir_never_blocks() {
    let mut fx = Fixture::new();
    fs::write(fx.queue(), "not a directory").unwrap();
    let mut a = fx.waiting("a", 20);
    fx.holders[0].kill();
    assert_eq!(a.code(), Some(0));
    assert_eq!(fx.ran(), ["a"]);
}
