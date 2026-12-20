use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use fleet_orchestrator::power::{Caffeinate, network_up, parse_pmset};

#[test]
fn parse_pmset_ac() {
    let t = "Now drawing from 'AC Power'\n -InternalBattery-0 (id=1)\t100%; charged; 0:00 remaining present: true\n";
    assert_eq!(parse_pmset(t), (Some(true), Some(100.0)));
}

#[test]
fn parse_pmset_battery_15() {
    let t = "Now drawing from 'Battery Power'\n -InternalBattery-0 (id=1)\t15%; discharging; 1:02 remaining present: true\n";
    assert_eq!(parse_pmset(t), (Some(false), Some(15.0)));
    assert_eq!(parse_pmset("garbage"), (None, None));
    assert_eq!(
        parse_pmset("Now drawing from 'AC Power'\n"),
        (Some(true), None)
    );
}

fn script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

/// The checked-in caffeinate stand-in, linked into `dir`: it writes `dir/args` and `dir/pid`.
fn recorder(dir: &Path) -> std::path::PathBuf {
    let p = dir.join("caffeinate");
    std::os::unix::fs::symlink(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/caffeinate-recorder"
        ),
        &p,
    )
    .unwrap();
    p
}

fn alive(pid: i32) -> bool {
    // SAFETY: signal 0 only probes.
    unsafe { libc::kill(pid, 0) == 0 }
}

fn wait_for(f: impl Fn() -> bool) -> bool {
    let end = Instant::now() + Duration::from_secs(5);
    while Instant::now() < end {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    f()
}

#[test]
fn caffeinate_started_on_ac_with_workers_and_stopped() {
    let t = tempfile::tempdir().unwrap();
    let pidfile = t.path().join("pid");
    let args = t.path().join("args");
    let bin = recorder(t.path());
    let c = Caffeinate::with_bin(bin);
    c.sync(true);
    assert!(wait_for(|| std::fs::read_to_string(&args)
        .is_ok_and(|a| a.starts_with("-i -w ") && a.trim().len() > 6)));
    let pid: i32 = std::fs::read_to_string(&pidfile)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(alive(pid));
    // started once: a second sync keeps the same process
    c.sync(true);
    assert!(alive(pid));
    c.sync(false);
    assert!(wait_for(|| !alive(pid)));
    // and can start again
    std::fs::remove_file(&pidfile).unwrap();
    c.sync(true);
    assert!(wait_for(|| pidfile.exists()));
    c.sync(false);
}

#[test]
fn network_probe_uses_route_exit_status() {
    let t = tempfile::tempdir().unwrap();
    let up = script(t.path(), "route-up", "exit 0");
    let down = script(t.path(), "route-down", "exit 1");
    assert_eq!(network_up(&up), Some(true));
    assert_eq!(network_up(&down), Some(false));
    assert_eq!(network_up(&t.path().join("missing")), None);
}

#[test]
fn power_cache_reads_once_per_ttl() {
    use fleet_orchestrator::power::PowerCache;
    let c = PowerCache::new(Duration::from_secs(30));
    let t0 = std::time::Instant::now();
    let reads = std::cell::Cell::new(0);
    let read = || {
        reads.set(reads.get() + 1);
        (Some(true), Some(80.0))
    };
    assert_eq!(c.get_at(t0, read), (Some(true), Some(80.0)));
    c.get_at(t0 + Duration::from_secs(29), read);
    assert_eq!(reads.get(), 1, "within the ttl");
    c.get_at(t0 + Duration::from_secs(31), read);
    assert_eq!(reads.get(), 2, "after the ttl");
}

#[test]
fn caffeinate_stops_when_the_last_live_run_ends() {
    use fleet_orchestrator::power::caffeinate_wanted;
    let t = tempfile::tempdir().unwrap();
    let pidfile = t.path().join("pid");
    let bin = recorder(t.path());
    let c = Caffeinate::with_bin(bin);
    c.sync(caffeinate_wanted(true, Some(true), 2));
    assert!(wait_for(|| pidfile.exists()));
    let pid: i32 = std::fs::read_to_string(&pidfile)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(alive(pid));
    c.sync(caffeinate_wanted(true, Some(true), 0));
    assert!(wait_for(|| !alive(pid)), "no live runs: the holder stops");
}
