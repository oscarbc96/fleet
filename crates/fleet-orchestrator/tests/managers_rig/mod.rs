//! What `cli_managers` and `e2e_managers` share on top of `manage_rig`: spawned runs and their
//! workers.
#![allow(dead_code)]

use std::process::Output;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::manage_rig::Rig;

pub const PROJECT_TOML: &str = "rex_session = \"S-test\"\n";

pub fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// `fleet` in the repo with extra variables.
pub fn run(rig: &Rig, env: &[(&str, &str)], args: &[&str]) -> Output {
    let mut c = rig.cli(&rig.repo, args);
    for (k, v) in env {
        c.env(k, v);
    }
    c.output().unwrap()
}

pub fn text(o: &[u8]) -> String {
    String::from_utf8_lossy(o).into_owned()
}

/// Stdout of a command that must succeed.
pub fn ok(rig: &Rig, env: &[(&str, &str)], args: &[&str]) -> String {
    let o = run(rig, env, args);
    assert!(o.status.success(), "{args:?}: {}", text(&o.stderr));
    text(&o.stdout)
}

pub fn json(rig: &Rig, env: &[(&str, &str)], args: &[&str]) -> Value {
    serde_json::from_str(&ok(rig, env, args)).unwrap()
}

pub fn state_of(rig: &Rig, ticket: &str) -> String {
    text(&run(rig, &[], &["state", ticket]).stdout)
        .trim()
        .to_owned()
}

/// Spawn `ticket` (with `--manager` when named) and wait until it runs.
pub fn spawn(rig: &Rig, ticket: &str, manager: Option<&str>) {
    rig.brief(ticket);
    let mut args = vec!["spawn", ticket];
    if let Some(m) = manager {
        args.extend(["--manager", m]);
    }
    ok(rig, &[], &args);
    wait_for(ticket, || state_of(rig, ticket) == "running");
}

/// `fleet <args>` as the worker of `ticket`, with the environment its tab was opened with.
pub fn as_worker(rig: &Rig, ticket: &str, args: &[&str]) {
    let dir = ok(rig, &[], &["dir", ticket]).trim().to_owned();
    let env = rig
        .windows()
        .iter()
        .map(|call| {
            let words: Vec<&str> = call.split_whitespace().collect();
            words
                .windows(2)
                .filter(|w| w[0] == "--env")
                .filter_map(|w| w[1].split_once('='))
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect::<Vec<_>>()
        })
        .rfind(|env| env.iter().any(|(k, v)| k == "FLEET_RUN" && *v == dir))
        .unwrap_or_else(|| panic!("no tab of {ticket}"));
    let mut c = rig.cli(&rig.repo, args);
    for (k, v) in env {
        if ["FLEET_RUN", "FLEET_LAUNCH", "FLEET_BIN"].contains(&k.as_str()) {
            c.env(k, v);
        }
    }
    c.assert().success();
}
