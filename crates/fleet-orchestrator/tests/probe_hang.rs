//! Hung `pmset`, `route` and `osascript` are killed at a fixed limit (one process per test under
//! nextest: the probes keep process-wide state).
mod support;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fleet_orchestrator::notify::{Notifier, Osascript};
use fleet_orchestrator::power::{PowerCache, network_up, read_power_cached, set_power_ttl};

/// Far above the probe limit, far below the fake's 60 s hang.
const BOUND: Duration = Duration::from_secs(30);

/// A fake tool: logs each call; while `<dir>/hang` exists it records its pid and hangs,
/// else it runs `answer`.
fn fake(dir: &Path, answer: &str) -> PathBuf {
    let path = dir.join("tool");
    let d = dir.display();
    let body = format!(
        "#!/bin/sh\n/usr/bin/perl -e 'syswrite STDOUT, \"@ARGV\\n\"' -- call >> '{d}/calls'\n\
         if [ -f '{d}/hang' ]; then echo $$ > '{d}/pid'; exec sleep 60; fi\n{answer}\n"
    );
    std::fs::write(&path, body).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn hang(dir: &Path, on: bool) {
    if on {
        std::fs::write(dir.join("hang"), "").unwrap();
    } else {
        std::fs::remove_file(dir.join("hang")).unwrap();
    }
}

fn calls(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("calls"))
        .unwrap()
        .lines()
        .count()
}

/// The hung child is gone, also as a zombie.
fn assert_reaped(dir: &Path) {
    let pid: u32 = std::fs::read_to_string(dir.join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(!support::pid_alive(pid), "pid {pid} still there");
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn capture() -> (Logs, tracing::subscriber::DefaultGuard) {
        let logs = Logs::default();
        let w = logs.clone();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || w.clone())
            .finish();
        (logs, tracing::subscriber::set_default(sub))
    }

    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .matches(needle)
            .count()
    }
}

#[test]
fn hung_pmset_is_killed_keeps_the_last_reading_and_is_probed_again() {
    let t = tempfile::tempdir().unwrap();
    let pmset = fake(t.path(), "echo \"Now drawing from 'Battery Power'\"");
    let (logs, _g) = Logs::capture();
    set_power_ttl(Duration::ZERO);
    let known = (Some(false), None);
    assert_eq!(read_power_cached(&pmset), known);

    hang(t.path(), true);
    let t0 = Instant::now();
    assert_eq!(read_power_cached(&pmset), known);
    assert!(t0.elapsed() < BOUND, "{:?}", t0.elapsed());
    assert_reaped(t.path());
    assert_eq!(read_power_cached(&pmset), known);
    assert_eq!(calls(t.path()), 3, "the next read probes again");
    assert_eq!(logs.count("pmset timed out"), 1);

    hang(t.path(), false);
    assert_eq!(read_power_cached(&pmset), known);
    assert_eq!(logs.count("pmset answers again"), 1);
}

#[test]
fn hung_route_is_killed_and_keeps_the_last_answer() {
    let t = tempfile::tempdir().unwrap();
    let route = fake(t.path(), "exit 1");
    let (logs, _g) = Logs::capture();
    assert_eq!(network_up(&route), Some(false));

    hang(t.path(), true);
    let t0 = Instant::now();
    // still down: an unknown answer here would read as "the network is back"
    assert_eq!(network_up(&route), Some(false));
    assert!(t0.elapsed() < BOUND, "{:?}", t0.elapsed());
    assert_reaped(t.path());
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(calls(t.path()), 3);
    assert_eq!(logs.count("route timed out"), 1);

    hang(t.path(), false);
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(logs.count("route answers again"), 1);
}

#[test]
fn hung_osascript_is_killed_and_reports_a_failure() {
    let t = tempfile::tempdir().unwrap();
    let osascript = Osascript::new(fake(t.path(), "exit 0"));
    hang(t.path(), true);
    let t0 = Instant::now();
    let err = osascript.notify("fleet", "hello").unwrap_err();
    assert!(t0.elapsed() < BOUND, "{:?}", t0.elapsed());
    assert!(err.to_string().contains("did not finish"), "{err}");
    assert_reaped(t.path());
}

#[test]
fn power_cache_probes_again_after_a_panicking_read() {
    let cache = PowerCache::new(Duration::ZERO);
    let now = Instant::now();
    let r = std::panic::catch_unwind(|| cache.get_at(now, || panic!("boom")));
    assert!(r.is_err());
    assert_eq!(cache.get_at(now, || (Some(true), None)), (Some(true), None));
}
