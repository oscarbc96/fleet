mod support;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::paths::{Paths, RunKind, stable_bin};
use support::TestEnv;

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let m: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |k| m.get(k).cloned()
}

#[test]
fn paths_honour_env_overrides() {
    let p = Paths::from_lookup(lookup(&[
        ("HOME", "/h"),
        ("FLEET_STATE_DIR", "/x/s"),
        ("FLEET_CONFIG_DIR", "/x/c"),
        ("FLEET_BUILDLOCK_DIR", "/x/b"),
        ("FLEET_BASH_HOME", "/x/bash"),
        ("FLEET_CLAUDE_HOME", "/x/cl"),
        ("FLEET_REX_BIN", "/x/rex"),
        ("FLEET_LOG_DIR", "/x/logs"),
    ]));
    assert_eq!(p.log_dir, PathBuf::from("/x/logs"));
    assert_eq!(p.db_path, PathBuf::from("/x/s/fleet.db"));
    assert_eq!(p.socket_path, PathBuf::from("/x/s/fleetd.sock"));
    assert_eq!(p.spool_path, PathBuf::from("/x/s/spool.jsonl"));
    assert_eq!(p.buildlock_dir, PathBuf::from("/x/b"));
    assert_eq!(p.config_dir, PathBuf::from("/x/c"));
    assert_eq!(p.bash_home, PathBuf::from("/x/bash"));
    assert_eq!(p.claude_home, PathBuf::from("/x/cl"));
    assert_eq!(p.rex_bin, PathBuf::from("/x/rex"));
    assert_eq!(
        p.run_dir("demo", "T-1", RunKind::Work, 1),
        PathBuf::from("/x/s/runs/demo/T-1/work-1")
    );
    assert_eq!(
        p.run_dir("demo", "T-1", RunKind::Review, 2),
        PathBuf::from("/x/s/runs/demo/T-1/review-2")
    );
}

#[test]
fn paths_defaults() {
    let p = Paths::from_lookup(lookup(&[("HOME", "/h")]));
    assert_eq!(
        p.state_dir,
        PathBuf::from("/h/Library/Application Support/fleet")
    );
    assert_eq!(p.config_dir, PathBuf::from("/h/.config/fleet"));
    assert_eq!(p.buildlock_dir, PathBuf::from("/h/.cache"));
    assert_eq!(p.bash_home, PathBuf::from("/h/.claude/fleet"));
    assert_eq!(p.claude_home, PathBuf::from("/h/.claude"));
    assert_eq!(p.log_dir, PathBuf::from("/h/Library/Logs"));
    assert_eq!(p.rex_bin, PathBuf::from("rex"));
    assert_eq!(p.fleet_bin.file_name().unwrap(), "fleet");
    assert_eq!(
        p.fleet_bin.parent().unwrap(),
        std::env::current_exe().unwrap().parent().unwrap()
    );
}

/// `fleet_bin` resolved with `FLEET_BIN=<bin>`, plus the fallback for the same home.
fn resolve_fleet_bin(home: &Path, bin: &Path) -> (PathBuf, PathBuf) {
    let p = Paths::from_lookup(lookup(&[
        ("HOME", home.to_str().unwrap()),
        ("FLEET_BIN", bin.to_str().unwrap()),
    ]));
    let exe = std::env::current_exe().unwrap();
    (p.fleet_bin, stable_bin(Some(&exe), home))
}

fn touch(path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, "").unwrap();
}

#[test]
fn fleet_bin_env_alias_ignored() {
    let t = tempfile::tempdir().unwrap();
    let alias = t.path().join("shims/fleet-next");
    touch(&alias);
    let (got, fallback) = resolve_fleet_bin(t.path(), &alias);
    assert_eq!(got, fallback);
    assert_eq!(got.file_name().unwrap(), "fleet");
}

#[test]
fn fleet_bin_env_missing_ignored() {
    let t = tempfile::tempdir().unwrap();
    let (got, fallback) = resolve_fleet_bin(t.path(), &t.path().join("bin/fleet"));
    assert_eq!(got, fallback);
}

#[test]
fn fleet_bin_env_valid_kept() {
    let t = tempfile::tempdir().unwrap();
    let bin = t.path().join("bin/fleet");
    touch(&bin);
    let (got, _) = resolve_fleet_bin(t.path(), &bin);
    assert_eq!(got, bin);
}

#[test]
fn boot_time_override() {
    assert_eq!(SystemClock::boot_time_with(Some("1000")).as_second(), 1000);
}

#[test]
fn boot_time_malformed_override_uses_kernel() {
    let ts = SystemClock::boot_time_with(Some("nope"));
    assert!(
        ts.as_second() > 1_000_000_000,
        "expected a real boot time, got {ts}"
    );
}

#[test]
fn cli_prints_version() {
    let env = TestEnv::new();
    env.fleet(&["--version"])
        .assert()
        .success()
        .stdout(predicates::str::contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn fleet_bin_prefers_stable_shim_over_versioned_install() {
    let home = std::path::Path::new("/h");
    let versioned =
        std::path::Path::new("/h/.local/share/mise/installs/github-oscarbc96-fleet/0.1.0/fleetd");
    assert_eq!(
        stable_bin(Some(versioned), home),
        PathBuf::from("/h/.local/share/mise/shims/fleet")
    );
    let other = std::path::Path::new("/opt/bin/fleetd");
    assert_eq!(
        stable_bin(Some(other), home),
        PathBuf::from("/opt/bin/fleet")
    );
}

#[test]
fn opencode_config_dir_env_and_default() {
    let p = Paths::from_lookup(lookup(&[("HOME", "/h")]));
    assert_eq!(p.opencode_config_dir, PathBuf::from("/h/.config/opencode"));
    let p = Paths::from_lookup(lookup(&[
        ("HOME", "/h"),
        ("FLEET_OPENCODE_CONFIG_DIR", "/x/oc"),
    ]));
    assert_eq!(p.opencode_config_dir, PathBuf::from("/x/oc"));
    let env = TestEnv::new();
    assert_eq!(
        env.paths().opencode_config_dir,
        env.temp.path().join("opencode-config")
    );
}
