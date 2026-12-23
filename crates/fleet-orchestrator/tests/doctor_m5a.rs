use std::path::{Path, PathBuf};

use fleet_orchestrator::config;
use fleet_orchestrator::doctor::{self, Status};

fn with_allow(allow: &[&str]) -> config::Config {
    let mut c = config::embedded_default().unwrap();
    c.guards.secrets_allow = allow.iter().map(|s| s.to_string()).collect();
    c
}

#[test]
fn doctor_warns_empty_secrets_allow() {
    let checks = doctor::secrets_allow_checks(&[
        ("demo".to_string(), with_allow(&[])),
        ("side".to_string(), with_allow(&["op://Dev/side"])),
    ]);
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].status, Status::Warn);
    assert_eq!(
        checks[0].detail,
        "project demo: secrets_allow is empty, every op:// reference is denied; set [guards] secrets_allow = [\"op://\"] to allow all, or narrower prefixes such as \"op://Dev/demo\""
    );
}

#[test]
fn doctor_quiet_when_listed() {
    let checks = doctor::secrets_allow_checks(&[("demo".to_string(), with_allow(&["op://"]))]);
    assert!(checks.is_empty(), "{checks:?}");
}

#[test]
fn doctor_warns_when_another_fleet_comes_first_on_path_in_a_run() {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::TempDir::new().unwrap();
    let exe = |dir: &str| {
        let p = t.path().join(dir).join("fleet");
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    };
    let (old, new) = (exe("old"), exe("new"));
    let path = format!(
        "{}:{}",
        old.parent().unwrap().display(),
        new.parent().unwrap().display()
    );
    let check = |run: Option<&str>, bin: &std::path::Path| {
        doctor::fleet_on_path_check(&|k| match k {
            "FLEET_RUN" => run.map(str::to_string),
            "FLEET_BIN" => Some(bin.display().to_string()),
            "PATH" => Some(path.clone()),
            _ => None,
        })
    };
    let warned = check(Some("/runs/x"), &new).expect("a warning");
    assert_eq!(warned.status, Status::Warn);
    assert!(
        warned.detail.contains(&old.display().to_string()),
        "{warned}"
    );
    assert!(
        warned.detail.contains(&new.display().to_string()),
        "{warned}"
    );
    assert!(check(Some("/runs/x"), &old).is_none());
    assert!(check(None, &new).is_none());
}

fn script(path: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("#!/bin/bash\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path.to_path_buf()
}

/// Doctor's answer inside a run, with `first` ahead on PATH and `bin` as `$FLEET_BIN`.
fn on_path(first: &Path, bin: &Path) -> Option<doctor::Check> {
    let path = format!("{}:/usr/bin:/bin", first.parent().unwrap().display());
    doctor::fleet_on_path_check(&|k| match k {
        "FLEET_RUN" => Some("/runs/x".to_string()),
        "FLEET_BIN" => Some(bin.display().to_string()),
        "PATH" => Some(path.clone()),
        _ => None,
    })
}

#[test]
fn doctor_quiet_for_a_mise_shim_and_its_install() {
    let t = tempfile::TempDir::new().unwrap();
    let mise = script(&t.path().join("bin/mise"), "echo mise");
    let shim = t.path().join("mise/shims/fleet");
    std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&mise, &shim).unwrap();
    let install = script(
        &t.path().join("mise/installs/fleet/1.0.0/fleet"),
        "echo fleet 1.0.0",
    );
    assert!(on_path(&install, &shim).is_none());
    assert!(on_path(&shim, &install).is_none());
}

#[test]
fn doctor_compares_versions_of_two_fleet_programs() {
    let t = tempfile::TempDir::new().unwrap();
    let bin = script(&t.path().join("new/fleet"), "echo fleet 1.0.0");
    let copy = script(&t.path().join("copy/fleet"), "echo fleet 1.0.0");
    let old = script(&t.path().join("old/fleet"), "echo fleet 0.9.0");
    let foreign = script(&t.path().join("foreign/fleet"), "exit 0");
    assert!(on_path(&copy, &bin).is_none());
    for first in [old, foreign] {
        let warned = on_path(&first, &bin).expect("a warning");
        assert_eq!(warned.status, Status::Warn);
    }
}

#[test]
fn doctor_does_not_wait_for_a_fleet_that_hangs() {
    let t = tempfile::TempDir::new().unwrap();
    let bin = script(&t.path().join("new/fleet"), "echo fleet 1.0.0");
    let hangs = script(&t.path().join("hangs/fleet"), "sleep 30");
    let t0 = std::time::Instant::now();
    assert!(on_path(&hangs, &bin).is_some());
    assert!(t0.elapsed() < std::time::Duration::from_secs(5));
}
