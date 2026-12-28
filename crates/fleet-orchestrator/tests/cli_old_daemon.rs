//! A manager name and a fleetd from before named managers (protocol 1.6).
mod support;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::TestEnv;

/// Methods the stub was asked for. It answers `hello` and `status`; every other call gets an error.
fn old_daemon(env: &TestEnv) -> Arc<Mutex<Vec<String>>> {
    stub(env, env!("CARGO_PKG_VERSION"))
}

/// [`old_daemon`] that says it is `version`.
fn stub(env: &TestEnv, version: &'static str) -> Arc<Mutex<Vec<String>>> {
    let paths = env.paths();
    std::fs::create_dir_all(&paths.state_dir).unwrap();
    // the commands run here, as inside a project
    let git = Command::new("git")
        .args(["init", "-q"])
        .current_dir(&paths.state_dir)
        .status()
        .unwrap();
    assert!(git.success());
    let listener = UnixListener::bind(&paths.socket_path).unwrap();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut w = stream.try_clone().unwrap();
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let method = req["method"].as_str().unwrap().to_owned();
                    let mut reply = json!({"jsonrpc": "2.0", "id": req["id"]});
                    if method == "hello" || method == "status" {
                        reply["result"] = json!({"daemon_version": version,
                            "protocol": [1, 6], "pid": 1, "socket": "x"});
                    } else {
                        reply["error"] = json!({"code": 1, "message": "stub"});
                        seen.lock().unwrap().push(method);
                    }
                    let _ = writeln!(w, "{reply}");
                }
            });
        }
    });
    asked
}

fn fleet(env: &TestEnv, var: Option<&str>, args: &[&str]) -> (bool, String) {
    let mut c = env.fleet(args);
    c.current_dir(env.paths().state_dir);
    if let Some(v) = var {
        c.env("FLEET_MANAGER", v);
    }
    let o = c.output().unwrap();
    (
        o.status.success(),
        String::from_utf8_lossy(&o.stderr).into(),
    )
}

#[test]
fn a_name_is_refused() {
    let env = TestEnv::new();
    let asked = old_daemon(&env);
    let cases: [(Option<&str>, &[&str]); 14] = [
        (None, &["spawn", "T-1", "--manager", "alpha"]),
        (Some("alpha"), &["spawn", "T-1"]),
        (None, &["manage", "--name", "alpha"]),
        (None, &["handover", "T-1", "--to", "alpha"]),
        (Some("alpha"), &["say", "T-1", "hi"]),
        (Some("alpha"), &["relaunch", "T-1"]),
        (Some("alpha"), &["close", "T-1"]),
        (Some("alpha"), &["ls", "--mine"]),
        (None, &["top", "--mine", "--manager", "alpha"]),
        (Some("alpha"), &["review", "ls", "--mine"]),
        (Some("alpha"), &["dash", "--mine"]),
        (None, &["events", "--project", "demo", "--manager", "alpha"]),
        (Some("alpha"), &["events", "--project", "demo"]),
        (Some("alpha"), &["events", "--project", "demo", "--follow"]),
    ];
    for (var, args) in cases {
        let (ok, err) = fleet(&env, var, args);
        assert!(!ok, "{args:?}: {err}");
        assert!(
            err.contains("1.7") && err.contains("daemon restart"),
            "{args:?}: {err}"
        );
    }
    assert_eq!(*asked.lock().unwrap(), [] as [&str; 0]);
}

#[test]
fn no_name_reaches_the_old_daemon() {
    let env = TestEnv::new();
    let asked = old_daemon(&env);
    let cases: [(Option<&str>, &[&str], &str); 6] = [
        (None, &["ls", "--mine"], "ls"),
        // a name that no filter uses
        (Some("alpha"), &["ls"], "ls"),
        (Some("default"), &["ls", "--mine"], "ls"),
        (None, &["manage", "--name", "default"], "manage"),
        (None, &["handover", "T-1", "--to", "default"], "handover"),
        (
            None,
            &["events", "--project", "demo", "--manager", "default"],
            "subscribe",
        ),
    ];
    for (var, args, method) in cases {
        let (_, err) = fleet(&env, var, args);
        assert!(!err.contains("1.7"), "{args:?}: {err}");
        assert_eq!(
            asked.lock().unwrap().pop().as_deref(),
            Some(method),
            "{args:?}: {err}"
        );
    }
}

/// Like the other named commands, a named look first has an older fleetd restarted.
#[test]
fn a_named_look_tries_the_restart_first() {
    let env = TestEnv::new();
    let asked = stub(&env, "0.0.1");
    let (ok, err) = fleet(&env, None, &["events", "--project", "demo"]);
    assert!(ok || !err.is_empty());
    assert_eq!(asked.lock().unwrap().split_off(0), ["subscribe"], "{err}");
    let args = ["events", "--project", "demo", "--manager", "alpha"];
    let (ok, err) = fleet(&env, None, &args);
    assert!(!ok, "{err}");
    assert_eq!(*asked.lock().unwrap(), ["shutdown"], "{err}");
}

/// The dashboard waits for a fleetd that is down, with a name as without one.
#[test]
fn a_named_dash_does_not_give_up_without_a_daemon() {
    let env = TestEnv::new();
    std::fs::create_dir_all(env.paths().state_dir).unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
    c.args(["dash", "--mine", "--manager", "alpha"])
        .env_clear()
        .envs(env.env_vars())
        .current_dir(env.paths().state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = c.spawn().unwrap();
    // with a terminal it stays; without one it ends when the screen cannot open
    let end = Instant::now() + Duration::from_secs(3);
    while child.try_wait().unwrap().is_none() && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let err = String::from_utf8_lossy(&child.wait_with_output().unwrap().stderr).into_owned();
    assert!(!err.contains("is not running"), "{err}");
}

/// `fleet doctor` against a fleetd that says it is `version`, with `$FLEET_BIN` as `bin`.
fn doctor_line(version: &'static str, bin: Option<&std::path::Path>) -> String {
    let env = TestEnv::new();
    stub(&env, version);
    let mut c = env.fleet(&["doctor"]);
    c.current_dir(env.paths().state_dir);
    if let Some(b) = bin {
        c.env("FLEET_BIN", b);
    }
    let o = c.output().unwrap();
    let out = String::from_utf8_lossy(&o.stdout).into_owned();
    out.lines()
        .find(|l| l.contains("fleetd"))
        .unwrap_or_else(|| panic!("no fleetd line: {out}"))
        .to_owned()
}

#[test]
fn doctor_says_this_cli_is_old() {
    let exe = env!("CARGO_BIN_EXE_fleet");
    let mine = env!("CARGO_PKG_VERSION");
    let line = doctor_line("999.0.0", None);
    for want in [
        "this CLI is old",
        exe,
        mine,
        "999.0.0",
        "open a new shell",
        "upgrade or rebuild",
    ] {
        assert!(line.contains(want), "{want}: {line}");
    }
    assert!(!line.contains("daemon restart"), "{line}");
}

/// The `fleetd` line with `$FLEET_BIN` a program whose `--version` says `says`.
fn doctor_line_with_bin(says: &str) -> (String, String) {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::TempDir::new().unwrap();
    let bin = t.path().join("fleet");
    std::fs::write(&bin, format!("#!/bin/sh\necho '{says}'\n")).unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let line = doctor_line("999.0.0", Some(&bin));
    (line, bin.display().to_string())
}

#[test]
fn doctor_names_the_newer_binary_for_an_old_cli() {
    for says in ["fleet 999.0.0", "fleet 999.0.1"] {
        let (line, bin) = doctor_line_with_bin(says);
        assert!(line.contains(&format!("or run {bin}")), "{says}: {line}");
        assert!(!line.contains("rebuild"), "{says}: {line}");
    }
}

#[test]
fn doctor_does_not_name_a_binary_that_is_not_known_to_be_newer() {
    for says in ["fleet 998.0.0", "no version here"] {
        let (line, bin) = doctor_line_with_bin(says);
        assert!(!line.contains(&bin), "{says}: {line}");
        assert!(line.contains("upgrade or rebuild"), "{says}: {line}");
    }
}

#[test]
fn doctor_restarts_an_older_fleetd() {
    for older in ["0.0.1", "not-a-version"] {
        let line = doctor_line(older, None);
        assert!(line.contains("daemon restart"), "{line}");
        assert!(!line.contains("CLI is old"), "{line}");
    }
}
