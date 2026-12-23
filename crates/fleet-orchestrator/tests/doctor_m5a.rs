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
