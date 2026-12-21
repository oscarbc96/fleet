//! Guard: no test fixture may resolve a real `opencode` (a real account) from PATH.
//! Every file that builds `Paths` must pin `FLEET_OPENCODE_BIN` (or use `TestEnv::env_vars`),
//! unless it is listed as a pure path/state test that never launches a worker.

use std::fs;
use std::path::{Path, PathBuf};

/// Files that build `Paths` only to read state paths; none launches opencode.
const NO_LAUNCH: &[&str] = &[
    "autorestart.rs",
    "opencode_env.rs",
    "parity.rs",
    "paths.rs",
    "queue.rs",
    "reviewq.rs",
    "worker.rs",
];

fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            if p.file_name().is_some_and(|n| n != "fixtures") {
                rs_files(&p, out);
            }
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

#[test]
fn every_paths_fixture_pins_a_fake_opencode() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut files = Vec::new();
    rs_files(&root, &mut files);
    let mut bad = Vec::new();
    for f in files {
        let name = f.file_name().unwrap().to_string_lossy().into_owned();
        if name == "no_real_binaries.rs" || NO_LAUNCH.contains(&name.as_str()) {
            continue;
        }
        let src = fs::read_to_string(&f).unwrap();
        let uses = src.contains("Paths::from_lookup") || src.contains("Paths::from_env");
        let pinned = src.contains("FLEET_OPENCODE_BIN") || src.contains("env_vars()");
        if uses && !pinned {
            bad.push(name);
        }
    }
    assert!(
        bad.is_empty(),
        "fixtures build Paths without pinning FLEET_OPENCODE_BIN to a fake: {bad:?}"
    );
}

#[test]
fn tests_never_spawn_real_agents_by_name() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut files = Vec::new();
    rs_files(&root, &mut files);
    let banned = [
        "Command::new(\"opencode\")",
        "Command::new(\"claude\")",
        "Command::new(\"op\")",
        "Command::new(\"gh\")",
    ];
    for f in files {
        if f.ends_with("no_real_binaries.rs") {
            continue;
        }
        let src = fs::read_to_string(&f).unwrap();
        for b in banned {
            assert!(
                !src.contains(b),
                "{} spawns a real binary: {b}",
                f.display()
            );
        }
    }
}
