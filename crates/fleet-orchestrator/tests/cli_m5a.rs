//! M5a CLI surface: `spawn --requires`, `config show --ticket --explain`.
mod support;

use std::fs;
use support::TestEnv;

fn project(env: &TestEnv, front: &str) -> std::path::PathBuf {
    let root = env.temp.path().join("demo");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    fs::write(
        root.join(".fleet/tickets/T-1.md"),
        format!("---\nid: T-1\ntitle: Fix it\nstate: ready\n{front}---\n\nDo it.\n"),
    )
    .unwrap();
    let ok = std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
    root
}

fn personal(env: &TestEnv, toml: &str) {
    let dir = env.temp.path().join("config/projects");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("demo.toml"), toml).unwrap();
}

fn explain(env: &TestEnv, root: &std::path::Path, key: &str) -> String {
    let out = env
        .fleet(&["config", "show", "--ticket", "T-1", "--explain", key])
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn spawn_requires_flag_forwarded() {
    use std::io::{BufRead, BufReader, Write};
    let env = TestEnv::new();
    let root = project(&env, "");
    let sock = env.socket_path();
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let t = std::thread::spawn(move || {
        let stream = support::accept_timeout(&listener, std::time::Duration::from_secs(20))
            .expect("no client");
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = stream;
        let mut seen = None;
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            line.clear();
            let id = v["id"].clone();
            let reply = match v["method"].as_str().unwrap() {
                "hello" => serde_json::json!({"jsonrpc":"2.0","id":id,"result":{
                    "daemon_version": env!("CARGO_PKG_VERSION"),
                    "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION,
                    "pid": 1, "socket": "x"}}),
                "spawn" => {
                    seen = Some(v["params"]["requires"].clone());
                    serde_json::json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"stop"}})
                }
                _ => serde_json::json!({"jsonrpc":"2.0","id":id,"result":{}}),
            };
            writeln!(w, "{reply}").unwrap();
        }
        seen
    });
    env.fleet(&[
        "spawn",
        "T-1",
        "--session",
        "S-test",
        "--requires",
        "cpu<60,ac",
    ])
    .current_dir(&root)
    .assert()
    .failure();
    let seen = t.join().unwrap();
    assert_eq!(seen, Some(serde_json::json!("cpu<60,ac")));
}

#[test]
fn spawn_requires_bad_token_exit_2() {
    let env = TestEnv::new();
    let root = project(&env, "");
    env.fleet(&["spawn", "T-1", "--requires", "cpu<60,bogus"])
        .current_dir(&root)
        .assert()
        .code(2)
        .stderr(predicates::str::contains("bogus"));
}

#[test]
fn explain_exec_names_ticket() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.exec: light\n");
    personal(&env, "exec = \"local\"\n");
    let out = explain(&env, &root, "exec");
    assert!(out.contains("ticket T-1"), "{out}");
    assert!(out.contains("fleet:exec"), "{out}");
}

#[test]
fn explain_requires_noop_note() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.requires.cpu_max_pct: 95\n");
    personal(&env, "[requires]\ncpu_max_pct = 60\n");
    let out = explain(&env, &root, "requires.cpu_max_pct");
    assert!(out.contains("no effect: project is stricter"), "{out}");
    assert!(out.contains("* "), "{out}");
}

#[test]
fn show_ticket_masks_secrets() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.model: fake/model-b\n");
    personal(&env, "[github]\ntoken = \"op://Dev/demo/token\"\n");
    let out = env
        .fleet(&["config", "show", "--ticket", "T-1"])
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("[ticket]"), "{text}");
    assert!(text.contains("fake/model-b"), "{text}");
    assert!(text.contains("op://Dev/demo/token"), "{text}");
}

#[test]
fn explain_unset_key() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let out = explain(&env, &root, "requires.cpu_max_pct");
    assert!(out.contains("requires.cpu_max_pct is not set"), "{out}");
}

#[test]
fn explain_without_daemon_local_tracker_works() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.model: fake/model-b\n");
    let out = explain(&env, &root, "model");
    assert!(
        out.contains("* ticket T-1 (label fleet:model): fake/model-b"),
        "{out}"
    );
}

#[test]
fn explain_runtime_alias_shows_effective_default() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let out = explain(&env, &root, "runtime");
    assert!(out.contains("* built-in: claude"), "{out}");
    let root2 = project(&env, "fleet.runtime: opencode\n");
    let out = explain(&env, &root2, "defaults.runtime");
    assert!(out.contains("  built-in: claude"), "{out}");
    assert!(
        out.contains("* ticket T-1 (label fleet:runtime): opencode"),
        "{out}"
    );
}

#[test]
fn explain_exec_widening_refused() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.exec: local\n");
    personal(&env, "exec = \"light\"\n");
    let out = explain(&env, &root, "exec");
    assert!(out.contains("(refused:"), "{out}");
    assert!(out.contains("spawn would be refused"), "{out}");
    assert!(!out.contains("* ticket"), "{out}");
    assert!(out.contains("* project"), "{out}");
}

#[test]
fn explain_block_label_shows_merged_list() {
    let env = TestEnv::new();
    let root = project(&env, "fleet.guards.exec.light.block: zzz-tool\n");
    let out = explain(&env, &root, "guards.exec.light.block");
    let ticket = out.lines().find(|l| l.contains("ticket T-1")).expect(&out);
    assert!(
        ticket.contains("cargo build") && ticket.contains("zzz-tool"),
        "{out}"
    );
    assert!(ticket.contains("added to the project list"), "{out}");
}

#[test]
fn explain_remote_not_found_falls_back_to_local_file() {
    use std::io::{BufRead, BufReader, Write};
    let env = TestEnv::new();
    let root = project(&env, "fleet.model: fake/model-b\n");
    personal(&env, "[tracker]\nbackend = \"github\"\n");
    let sock = env.socket_path();
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let t = std::thread::spawn(move || {
        let stream = support::accept_timeout(&listener, std::time::Duration::from_secs(20))
            .expect("no client");
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = stream;
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            line.clear();
            let id = v["id"].clone();
            let reply = match v["method"].as_str().unwrap() {
                "hello" => serde_json::json!({"jsonrpc":"2.0","id":id,"result":{
                    "daemon_version": env!("CARGO_PKG_VERSION"),
                    "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION,
                    "pid": 1, "socket": "x"}}),
                _ => serde_json::json!({"jsonrpc":"2.0","id":id,"error":{
                    "code": fleet_orchestrator::protocol::ERR_NOT_FOUND, "message":"no such ticket"}}),
            };
            writeln!(w, "{reply}").unwrap();
        }
    });
    let out = explain(&env, &root, "model");
    t.join().unwrap();
    assert!(
        out.contains("* ticket T-1 (label fleet:model): fake/model-b"),
        "{out}"
    );
}

/// A fake fleetd that answers `hello`, then `method` with `result` (or `err`), and records params.
fn fake_daemon(
    env: &TestEnv,
    method: &'static str,
    reply: Result<serde_json::Value, &'static str>,
) -> std::thread::JoinHandle<Option<serde_json::Value>> {
    use std::io::{BufRead, BufReader, Write};
    let sock = env.socket_path();
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    std::thread::spawn(move || {
        let stream = support::accept_timeout(&listener, std::time::Duration::from_secs(20))
            .expect("no client");
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = stream;
        let mut seen = None;
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            line.clear();
            let id = v["id"].clone();
            let out = match v["method"].as_str().unwrap() {
                "hello" => serde_json::json!({"jsonrpc":"2.0","id":id,"result":{
                    "daemon_version": env!("CARGO_PKG_VERSION"),
                    "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION,
                    "pid": 1, "socket": "x"}}),
                m if m == method => {
                    seen = Some(v["params"].clone());
                    match &reply {
                        Ok(r) => serde_json::json!({"jsonrpc":"2.0","id":id,"result":r}),
                        Err(e) => serde_json::json!({"jsonrpc":"2.0","id":id,"error":{
                            "code": fleet_orchestrator::protocol::ERR_BAD_PARAMS, "message": e}}),
                    }
                }
                _ => serde_json::json!({"jsonrpc":"2.0","id":id,"result":{}}),
            };
            writeln!(w, "{out}").unwrap();
        }
        seen
    })
}

fn view_json() -> serde_json::Value {
    serde_json::json!([{
        "run": 1, "ticket": "T-1", "pr": 12, "checks": "green", "approvals": 0,
        "approvals_needed": 1, "changes_requested": false, "pr_rounds": 1, "fix_max": 3,
        "comments": [{
            "run_id": 1, "comment_id": "ic:345", "kind": "issue", "author": "bob",
            "author_class": "other", "state": "pending", "body": "first line\nsecond",
            "url": null, "sha": null, "created_at": 1, "handled_at": null
        }]
    }])
}

#[test]
fn pr_ls_shows_counts_and_pending() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let t = fake_daemon(&env, "pr.ls", Ok(view_json()));
    let out = env
        .fleet(&["pr", "ls"])
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("T-1 #12 checks green  approvals 0/1  changes requested: no  pr rounds 1/3"),
        "{text}"
    );
    assert!(
        text.contains("  ic:345 bob (other, pending) first line"),
        "{text}"
    );
    assert!(!text.contains("second"), "{text}");
    let seen = t.join().unwrap().unwrap();
    assert_eq!(seen["run"], "");
}

#[test]
fn pr_follow_runs_fix_round() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let t = fake_daemon(&env, "pr.follow", Ok(serde_json::json!({})));
    env.fleet(&["pr", "follow", "T-1", "ic:345"])
        .current_dir(&root)
        .assert()
        .success();
    let seen = t.join().unwrap().unwrap();
    assert_eq!(seen["run"], "T-1");
    assert_eq!(seen["comment_id"], "ic:345");
}

#[test]
fn pr_follow_unknown_id_errors() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let t = fake_daemon(&env, "pr.follow", Err("no comment ic:9 on T-1"));
    env.fleet(&["pr", "follow", "T-1", "ic:9"])
        .current_dir(&root)
        .assert()
        .failure()
        .stderr(predicates::str::contains("no comment ic:9 on T-1"));
    t.join().unwrap();
}

#[test]
fn pr_dismiss_marks_item_done() {
    let env = TestEnv::new();
    let root = project(&env, "");
    let t = fake_daemon(&env, "pr.dismiss", Ok(serde_json::json!({})));
    env.fleet(&["pr", "dismiss", "T-1", "ic:345"])
        .current_dir(&root)
        .assert()
        .success()
        .stdout(predicates::str::contains("dismissed ic:345"));
    let seen = t.join().unwrap().unwrap();
    assert_eq!(seen["comment_id"], "ic:345");
}
