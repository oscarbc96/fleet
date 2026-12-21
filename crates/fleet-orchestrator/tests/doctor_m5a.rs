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
