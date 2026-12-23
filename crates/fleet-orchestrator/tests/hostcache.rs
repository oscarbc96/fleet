use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::HostCfg;
use fleet_orchestrator::remote::hostcache::{HostCache, HostProbe, HostState};

fn host(name: &str, rex: &str) -> HostCfg {
    HostCfg {
        name: name.into(),
        rex: rex.into(),
        root: "/tmp".into(),
        slots: 1,
        max_runs: None,
        tags: vec![],
        session: "fleet".into(),
        tmp: "/tmp".into(),
        run_gb: 4.0,
        role: Default::default(),
        key_ref: None,
        key_ref_next: None,
        tailnet: None,
        accept: Vec::new(),
    }
}

/// A fake rex: `slow.example.com` hangs, any other host fails at once.
#[test]
fn hung_host_times_out_and_does_not_stall_others() {
    let dir = tempfile::tempdir().unwrap();
    let rex = dir.path().join("rex");
    std::fs::write(
        &rex,
        "#!/bin/sh\n[ \"$2\" = slow.example.com ] && exec sleep 30\necho down >&2\nexit 4\n",
    )
    .unwrap();
    std::fs::set_permissions(&rex, std::fs::Permissions::from_mode(0o755)).unwrap();
    let clock = Arc::new(FakeClock::new(
        jiff::Timestamp::from_second(1_800_000_000).unwrap(),
    ));
    let cache = HostCache::new(clock).with_timeout(Duration::from_millis(1500));
    let start = Instant::now();
    cache.refresh_all(
        &[
            host("slow", "slow.example.com"),
            host("fast", "fast.example.com"),
        ],
        &rex,
    );
    assert!(start.elapsed() < Duration::from_secs(10), "round bounded");
    match cache.get("slow") {
        HostState::Unreachable(m) => assert_eq!(m, "timeout"),
        other => panic!("slow: {other:?}"),
    }
    // the other host got its own result (not left unsampled); a loaded machine may even push
    // it to its own timeout, which is still a recorded result
    assert!(matches!(cache.get("fast"), HostState::Unreachable(_)));
}
