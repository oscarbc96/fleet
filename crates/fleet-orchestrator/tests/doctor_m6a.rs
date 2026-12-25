//! What a worker host checks about itself: bounded, and with the same `gh` as the clones.

mod support;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use fleet_orchestrator::remote::doctor::{LocalBins, local_checks};
use support::script;
use tempfile::TempDir;

#[test]
fn a_child_left_holding_stdout_does_not_block_a_check() {
    let dir = TempDir::new().unwrap();
    for name in ["op", "gh", "git", "tailscale"] {
        script(&dir.path().join(name), "sleep 30 &\necho key\n");
    }
    let bins = LocalBins {
        op: dir.path().join("op"),
        gh: dir.path().join("gh"),
        git: dir.path().join("git"),
        tailscale: dir.path().join("tailscale"),
        home: dir.path().to_path_buf(),
    };
    let start = Instant::now();
    let checks = local_checks(&bins, 0.0);
    assert!(
        start.elapsed() < Duration::from_secs(20),
        "{:?}",
        start.elapsed()
    );
    // the tools exited 0 and said what they had to say
    assert!(checks.iter().all(|c| c.ok), "{checks:?}");
}

#[test]
fn local_checks_use_the_gh_override() {
    // SAFETY: nextest runs each test in its own process
    unsafe { std::env::set_var("FLEET_GH_BIN", "/nonexistent/gh") };
    assert_eq!(LocalBins::from_env().gh, PathBuf::from("/nonexistent/gh"));
    unsafe { std::env::remove_var("FLEET_GH_BIN") };
    assert_eq!(LocalBins::from_env().gh, PathBuf::from("gh"));
}
