//! A hung pmset must not stall any reader of the power state (own process: it sets the env).
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use fleet_orchestrator::power::{pmset_bin, read_power_bounded, read_power_cached};

#[tokio::test]
async fn hung_pmset_does_not_stall_other_readers() {
    let t = tempfile::tempdir().unwrap();
    let hung = t.path().join("pmset");
    std::fs::write(&hung, "#!/bin/sh\nexec sleep 3\n").unwrap();
    std::fs::set_permissions(&hung, std::fs::Permissions::from_mode(0o755)).unwrap();
    // SAFETY: the only test of this binary, set before any other thread reads the env.
    unsafe { std::env::set_var("FLEET_PMSET_BIN", &hung) };
    let first = read_power_bounded(pmset_bin(), Duration::from_millis(200)).await;
    assert_eq!(first, (None, None));
    // the read is still hanging: the queue pass sampler and capacity_now read it via this path
    let t1 = Instant::now();
    assert_eq!(read_power_cached(&pmset_bin()), (None, None));
    assert!(t1.elapsed() < Duration::from_millis(500));
}
