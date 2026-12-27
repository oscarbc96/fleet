//! Hung `pmset`, `route` and `osascript` are killed at a fixed limit (one process per test under
//! nextest: the probes keep process-wide state).
mod support;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fleet_orchestrator::notify::{Notifier, Osascript};
use fleet_orchestrator::power::{
    PowerCache, network_up, read_power_bounded, read_power_cached, route_joins, set_power_ttl,
    set_probe_backoff, set_probe_limit,
};

/// Far above the short limit, far below the fake's 60 s hang.
const BOUND: Duration = Duration::from_secs(30);
/// The limit for a fake that hangs: enough for it to record itself first.
const SHORT: Duration = Duration::from_secs(2);
/// A back off no test outlasts.
const LONG: Duration = Duration::from_secs(3600);

/// A healthy fake gets the wide limit, a hanging one the short one.
fn set_hang(dir: &Path, on: bool) {
    hang(dir, on);
    set_probe_limit(if on { SHORT } else { support::WAIT });
}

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
fn hung_pmset_backs_off_then_is_probed_again_and_recovers() {
    let t = tempfile::tempdir().unwrap();
    let pmset = fake(t.path(), "echo \"Now drawing from 'Battery Power'\"");
    let (logs, _g) = Logs::capture();
    set_power_ttl(Duration::ZERO);
    set_probe_limit(support::WAIT);
    set_probe_backoff(LONG);
    let known = (Some(false), None);
    assert_eq!(read_power_cached(&pmset), known);

    set_hang(t.path(), true);
    let t0 = Instant::now();
    assert_eq!(read_power_cached(&pmset), known);
    assert!(t0.elapsed() < BOUND, "{:?}", t0.elapsed());
    assert_reaped(t.path());
    let t1 = Instant::now();
    assert_eq!(read_power_cached(&pmset), known);
    assert!(t1.elapsed() < SHORT, "{:?}", t1.elapsed());
    assert_eq!(calls(t.path()), 2, "nothing is spawned during the back off");

    set_probe_backoff(Duration::ZERO);
    assert_eq!(read_power_cached(&pmset), known);
    assert_eq!(calls(t.path()), 3, "probed again after the back off");
    assert_eq!(logs.count("pmset timed out"), 1);

    set_hang(t.path(), false);
    assert_eq!(read_power_cached(&pmset), known);
    assert_eq!(calls(t.path()), 4);
    assert_eq!(logs.count("pmset answers again"), 1);
}

#[test]
fn hung_route_backs_off_and_keeps_the_last_answer() {
    let t = tempfile::tempdir().unwrap();
    let route = fake(t.path(), "exit 1");
    let (logs, _g) = Logs::capture();
    set_probe_limit(support::WAIT);
    set_probe_backoff(LONG);
    assert_eq!(network_up(&route), Some(false));

    set_hang(t.path(), true);
    let t0 = Instant::now();
    // still down: an unknown answer here would read as "the network is back"
    assert_eq!(network_up(&route), Some(false));
    assert!(t0.elapsed() < BOUND, "{:?}", t0.elapsed());
    assert_reaped(t.path());
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(calls(t.path()), 2, "nothing is spawned during the back off");

    set_probe_backoff(Duration::ZERO);
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(calls(t.path()), 3);
    assert_eq!(logs.count("route timed out"), 1);

    set_hang(t.path(), false);
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(calls(t.path()), 4);
    assert_eq!(logs.count("route answers again"), 1);
}

#[test]
fn a_route_that_cannot_start_keeps_the_last_answer() {
    let t = tempfile::tempdir().unwrap();
    let route = fake(t.path(), "exit 1");
    let missing = t.path().join("missing");
    let (logs, _g) = Logs::capture();
    let warned = "route cannot be run, keeping the last answer";
    set_probe_limit(support::WAIT);
    // no answer yet: unknown, and nothing backs off the next call
    assert_eq!(network_up(&missing), None);
    assert_eq!(logs.count(&format!("{warned}: unknown")), 1);
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(network_up(&missing), Some(false));
    assert_eq!(network_up(&missing), Some(false));
    assert_eq!(
        logs.count(&format!("{warned}: offline")),
        1,
        "once a streak"
    );
    assert_eq!(network_up(&route), Some(false));
    assert_eq!(calls(t.path()), 2, "a failed start backs nothing off");
    assert_eq!(logs.count(warned), 2);
}

/// A fake `route` that, while `<dir>/hold` exists, waits for it to go, then answers: up only
/// while `<dir>/up` exists.
fn held_route(dir: &Path) -> PathBuf {
    let d = dir.display();
    fake(
        dir,
        &format!("while [ -f '{d}/hold' ]; do sleep 0.02; done\n[ -f '{d}/up' ]"),
    )
}

/// Starts a `route` read that stays held, then a second caller, and opens the gate once the
/// second waits for that read, or has returned without it. Both answers.
fn join_a_held_route(dir: &Path, route: &Path) -> (Option<bool>, Option<bool>) {
    let asked = calls_or_none(dir) + 1;
    std::fs::write(dir.join("hold"), "").unwrap();
    std::thread::scope(|s| {
        let first = s.spawn(|| network_up(route));
        let t0 = Instant::now();
        while calls_or_none(dir) < asked {
            assert!(t0.elapsed() < BOUND, "the held probe never started");
            std::thread::yield_now();
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let joins = route_joins();
        s.spawn(move || tx.send(network_up(route)).unwrap());
        let t1 = Instant::now();
        let mut early = None;
        while route_joins() == joins && early.is_none() && t1.elapsed() < BOUND {
            early = rx.try_recv().ok();
            std::thread::yield_now();
        }
        let waited = route_joins() > joins || early.is_some();
        std::fs::remove_file(dir.join("hold")).unwrap();
        assert!(waited, "the second caller neither joined nor returned");
        let second = early.unwrap_or_else(|| rx.recv_timeout(BOUND).unwrap());
        (first.join().unwrap(), second)
    })
}

fn calls_or_none(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("calls")).map_or(0, |c| c.lines().count())
}

#[test]
fn a_second_first_caller_joins_the_route_read_in_flight() {
    let t = tempfile::tempdir().unwrap();
    let route = held_route(t.path());
    set_probe_limit(support::WAIT);
    assert_eq!(
        join_a_held_route(t.path(), &route),
        (Some(false), Some(false))
    );
    assert_eq!(calls(t.path()), 1);
}

#[test]
fn a_joining_caller_gets_the_new_answer_not_the_old_one() {
    let t = tempfile::tempdir().unwrap();
    let route = held_route(t.path());
    set_probe_limit(support::WAIT);
    std::fs::write(t.path().join("up"), "").unwrap();
    assert_eq!(network_up(&route), Some(true));
    std::fs::remove_file(t.path().join("up")).unwrap();
    assert_eq!(
        join_a_held_route(t.path(), &route),
        (Some(false), Some(false))
    );
    assert_eq!(calls(t.path()), 2);
}

/// Callers of a hung `route` wait for the one read and return together.
#[test]
fn concurrent_route_callers_share_one_hung_probe() {
    let t = tempfile::tempdir().unwrap();
    let route = fake(t.path(), "exit 1");
    set_probe_limit(support::WAIT);
    set_probe_backoff(LONG);
    assert_eq!(network_up(&route), Some(false));
    set_hang(t.path(), true);
    let t0 = Instant::now();
    std::thread::scope(|s| {
        let first = s.spawn(|| network_up(&route));
        while !t.path().join("pid").exists() {
            assert!(t0.elapsed() < BOUND, "the hung probe never started");
            std::thread::yield_now();
        }
        let others: Vec<_> = (0..5).map(|_| s.spawn(|| network_up(&route))).collect();
        for h in others.into_iter().chain([first]) {
            assert_eq!(h.join().unwrap(), Some(false));
        }
    });
    // one limit and some slack, far from one limit per caller
    assert!(t0.elapsed() < SHORT * 3, "{:?}", t0.elapsed());
    assert_eq!(calls(t.path()), 2);
}

/// The reads one tick of the daemon makes, with both tools hung: liveness, the power tick, the
/// queue sampler, caffeinate, then an idle check per project.
#[tokio::test]
async fn a_tick_with_both_tools_hung_probes_each_once() {
    let (p, r) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let pmset = fake(p.path(), "exit 0");
    let route = fake(r.path(), "exit 0");
    set_probe_backoff(LONG);
    // a first exec can be slow: run both once before the clock matters
    set_probe_limit(support::WAIT);
    read_power_cached(&pmset);
    network_up(&route);
    set_power_ttl(Duration::ZERO);
    set_hang(p.path(), true);
    set_hang(r.path(), true);
    let sampler = || {
        read_power_cached(&pmset);
        network_up(&route);
    };
    network_up(&route);
    read_power_bounded(pmset.clone(), support::WAIT).await;
    sampler();
    read_power_bounded(pmset.clone(), support::WAIT).await;
    for _project in 0..3 {
        sampler();
    }
    let spawned = (calls(p.path()) - 1, calls(r.path()) - 1);
    assert_eq!(spawned, (1, 1));
}

#[test]
fn hung_osascript_is_killed_and_reports_a_failure() {
    let t = tempfile::tempdir().unwrap();
    let bin = fake(t.path(), "exit 0");
    Osascript::new(&bin)
        .with_limit(support::WAIT)
        .notify("fleet", "warm")
        .unwrap();
    hang(t.path(), true);
    let t0 = Instant::now();
    let err = Osascript::new(&bin)
        .with_limit(SHORT)
        .notify("fleet", "hello")
        .unwrap_err();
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
