mod support;

use std::path::Path;
use std::time::{Duration, Instant, SystemTime};

use fleet_orchestrator::hooks::{badge, beat, map_status, settings_hooks};
use serde_json::{Value, json};
use support::TestEnv;

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[test]
fn settings_json_registers_m2_hooks() {
    let v = settings_hooks(Path::new("/bin/fleet"), Path::new("/r/run"));
    for k in [
        "PreToolUse",
        "PostToolUse",
        "PostToolUseFailure",
        "SessionStart",
        "Notification",
        "Stop",
        "StopFailure",
        "SessionEnd",
    ] {
        assert!(v.get(k).is_some(), "missing {k}");
    }
    let pre = v["PreToolUse"].as_array().unwrap();
    assert_eq!(pre[0]["matcher"], "Bash");
    assert!(
        pre[0]["hooks"][0]["command"]
            .as_str()
            .unwrap()
            .contains("hook guard --run '/r/run'")
    );
    assert_eq!(pre[1]["matcher"], "*");
    assert_eq!(
        pre[1]["hooks"][0]["command"],
        "'/bin/fleet' hook beat --pre --run '/r/run'"
    );
    assert_eq!(
        v["Stop"][0]["hooks"][0]["command"],
        "'/bin/fleet' hook status --run '/r/run'"
    );
}

#[test]
fn beat_touches_file_and_tool_marker() {
    let d = tempfile::tempdir().unwrap();
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let long = "x".repeat(300);
    beat(d.path(), Some(&long), now).unwrap();
    assert!(d.path().join("beat").exists());
    let t = std::fs::read_to_string(d.path().join("tool")).unwrap();
    assert_eq!(t, format!("1000000 {}", "x".repeat(200)));
    assert_eq!(
        std::fs::metadata(d.path().join("beat"))
            .unwrap()
            .modified()
            .unwrap(),
        now
    );
    beat(d.path(), None, now).unwrap();
    assert!(!d.path().join("tool").exists());
    assert!(d.path().join("beat").exists());
}

#[test]
fn map_status_table() {
    let m = |v: Value| map_status(&v);
    assert_eq!(
        m(json!({"hook_event_name":"SessionStart"})),
        Some(("working".into(), s("session_start"), None))
    );
    assert_eq!(
        m(json!({"hook_event_name":"Stop"})),
        Some(("idle".into(), s("turn_ended"), None))
    );
    assert_eq!(
        m(json!({"hook_event_name":"Notification","notification_type":"idle_prompt"})),
        Some(("idle".into(), s("idle_prompt"), None))
    );
    assert_eq!(
        m(json!({"hook_event_name":"Notification","notification_type":"permission_prompt"})),
        Some(("blocked".into(), s("permission"), None))
    );
    assert_eq!(
        m(json!({"hook_event_name":"Notification","notification_type":"elicitation_dialog"})),
        Some(("blocked".into(), s("elicitation"), None))
    );
    assert_eq!(
        m(
            json!({"hook_event_name":"StopFailure","error":"rate_limit","error_details":"slow down"})
        ),
        Some(("error".into(), s("rate_limit"), s("slow down")))
    );
    assert_eq!(
        m(json!({"hook_event_name":"SessionEnd"})),
        Some(("idle".into(), s("session_end"), None))
    );
    assert_eq!(m(json!({"hook_event_name":"Other"})), None);
    assert_eq!(
        m(json!({"hook_event_name":"Notification","notification_type":"auth_success"})),
        None
    );
}

#[test]
fn badge_table() {
    assert!(
        badge("working", None, "T-1")
            .unwrap()
            .contains("state=running")
    );
    assert!(
        badge("blocked", Some("permission"), "T-1")
            .unwrap()
            .contains("state=blocked")
    );
    assert!(
        badge("idle", Some("review"), "T-1")
            .unwrap()
            .contains("state=done")
    );
    assert!(
        badge("idle", Some("turn_ended"), "T-1")
            .unwrap()
            .contains("state=clear")
    );
    assert!(
        badge("error", Some("x"), "T-1")
            .unwrap()
            .contains("state=failed")
    );
    assert!(badge("weird", None, "T-1").is_none());
}

struct Rig {
    env: TestEnv,
    run: std::path::PathBuf,
}

fn rig() -> Rig {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    Rig { env, run }
}

fn status_cmd(r: &Rig, stdin: &str) -> assert_cmd::assert::Assert {
    r.env
        .fleet(&["hook", "status", "--run", r.run.to_str().unwrap()])
        .env("FLEET_RUN", &r.run)
        .env("FLEET_LAUNCH", "L-1")
        .env("FLEET_TICKET", "T-1")
        .write_stdin(stdin.to_string())
        .assert()
        .code(0)
}

fn stdout(a: assert_cmd::assert::Assert) -> String {
    String::from_utf8(a.get_output().stdout.clone()).unwrap()
}

#[test]
fn status_daemon_down_spools_exit_0_fast() {
    let r = rig();
    let t = Instant::now();
    let out = stdout(status_cmd(&r, r#"{"hook_event_name":"Stop"}"#));
    assert!(t.elapsed() < Duration::from_secs(3));
    assert!(out.contains("terminalSequence"), "{out}");
    let spool = std::fs::read_to_string(r.env.temp.path().join("state/spool.jsonl")).unwrap();
    assert_eq!(spool.lines().count(), 1);
    assert!(spool.contains("\"status\""), "{spool}");
}

#[test]
fn bad_stdin_exit_0_silent() {
    let r = rig();
    for input in ["not json", "", r#"{"hook_event_name":"Nope"}"#] {
        assert_eq!(stdout(status_cmd(&r, input)), "");
    }
    assert!(!r.env.temp.path().join("state/spool.jsonl").exists());
}

#[test]
fn badge_printed_once_per_change() {
    let r = rig();
    let first = stdout(status_cmd(&r, r#"{"hook_event_name":"Stop"}"#));
    let v: Value = serde_json::from_str(first.trim()).unwrap();
    assert!(
        v["terminalSequence"]
            .as_str()
            .unwrap()
            .starts_with("\x1b]7501;")
    );
    assert_eq!(stdout(status_cmd(&r, r#"{"hook_event_name":"Stop"}"#)), "");
    let third = stdout(status_cmd(&r, r#"{"hook_event_name":"SessionStart"}"#));
    assert!(third.contains("terminalSequence"));
}

#[test]
fn beat_cli_exits_0_and_touches() {
    let r = rig();
    r.env
        .fleet(&["hook", "beat", "--pre", "--run", r.run.to_str().unwrap()])
        .write_stdin(r#"{"tool_input":{"command":"ls -la"}}"#)
        .assert()
        .code(0);
    assert!(r.run.join("beat").exists());
    assert!(
        std::fs::read_to_string(r.run.join("tool"))
            .unwrap()
            .ends_with(" ls -la")
    );
    r.env
        .fleet(&["hook", "beat", "--run", r.run.to_str().unwrap()])
        .write_stdin("garbage")
        .assert()
        .code(0);
    assert!(!r.run.join("tool").exists());
}

fn seed(env: &TestEnv) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::project::Project;
    use fleet_orchestrator::state::{Cause, RunState};
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{NewLaunch, NewRun, Store};
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: "/tmp/demo".into(),
        })
        .await
        .unwrap();
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: env.temp.path().join("run"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        assert!(s.claim_queued(run.id).await.unwrap());
        s.insert_launch(NewLaunch {
            claude_home: None,
            id: "L-1".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
}

fn read_run(env: &TestEnv) -> fleet_orchestrator::store::RunRow {
    use fleet_orchestrator::store::Store;
    use fleet_orchestrator::store::turso::TursoStore;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open_read_only(&env.temp.path().join("state/fleet.db"))
            .await
            .unwrap();
        s.run_by_dir(env.temp.path().join("run").to_str().unwrap())
            .await
            .unwrap()
            .unwrap()
    })
}

#[test]
fn status_live_sets_program_status() {
    let r = rig();
    seed(&r.env);
    let mut d = r.env.start_fleetd();
    status_cmd(&r, r#"{"hook_event_name":"Stop"}"#);
    assert!(!r.env.temp.path().join("state/spool.jsonl").exists());
    d.stop();
    let run = read_run(&r.env);
    assert_eq!(run.prog_state.as_deref(), Some("idle"));
    assert_eq!(run.prog_kind.as_deref(), Some("turn_ended"));
}

#[test]
fn stopfailure_msg_redacted() {
    let r = rig();
    seed(&r.env);
    let mut d = r.env.start_fleetd();
    let tok = format!("ghp_{}", "a1B2c3D4e5".repeat(4));
    let payload = json!({"hook_event_name":"StopFailure","error":"billing_error",
        "error_details": format!("token {tok} rejected")});
    status_cmd(&r, &payload.to_string());
    d.stop();
    let run = read_run(&r.env);
    assert_eq!(run.prog_state.as_deref(), Some("error"));
    let msg = run.prog_msg.unwrap();
    assert!(!msg.contains(&tok), "{msg}");
}

fn beat_cmd(r: &Rig, pre: bool) -> assert_cmd::assert::Assert {
    let run = r.run.to_str().unwrap();
    let args: Vec<&str> = if pre {
        vec!["hook", "beat", "--pre", "--run", run]
    } else {
        vec!["hook", "beat", "--run", run]
    };
    r.env
        .fleet(&args)
        .env("FLEET_RUN", &r.run)
        .env("FLEET_LAUNCH", "L-1")
        .env("FLEET_TICKET", "T-1")
        .write_stdin(r#"{"tool_input":{"command":"ls"}}"#)
        .assert()
        .code(0)
}

fn spool_states(r: &Rig) -> Vec<String> {
    std::fs::read_to_string(r.env.temp.path().join("state/spool.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            v["params"]["state"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

#[test]
fn beat_restores_working_after_blocked() {
    let r = rig();
    status_cmd(
        &r,
        r#"{"hook_event_name":"Notification","notification_type":"permission_prompt"}"#,
    );
    assert!(
        std::fs::read_to_string(r.run.join("badge"))
            .unwrap()
            .contains("state=blocked")
    );
    let out = stdout(beat_cmd(&r, true));
    assert!(out.contains("terminalSequence"), "{out}");
    assert!(
        std::fs::read_to_string(r.run.join("badge"))
            .unwrap()
            .contains("state=running")
    );
    assert_eq!(spool_states(&r), ["blocked", "working"]);
    // already running: only touches beat, no further status
    assert_eq!(stdout(beat_cmd(&r, false)), "");
    assert_eq!(spool_states(&r).len(), 2);
}

#[test]
fn beat_restores_working_after_clear() {
    let r = rig();
    status_cmd(&r, r#"{"hook_event_name":"Stop"}"#);
    assert!(
        std::fs::read_to_string(r.run.join("badge"))
            .unwrap()
            .contains("state=clear")
    );
    beat_cmd(&r, false);
    assert!(
        std::fs::read_to_string(r.run.join("badge"))
            .unwrap()
            .contains("state=running")
    );
    assert_eq!(spool_states(&r), ["idle", "working"]);
}

#[test]
fn hung_fleetd_status_exits_0_within_2s_and_spools() {
    let r = rig();
    // warm the binary so exec cost is not counted
    r.env.fleet(&["--help"]).assert().success();
    let sock = r.env.socket_path();
    std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let l = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let h = std::thread::spawn(move || {
        let conn = l.accept();
        std::thread::sleep(Duration::from_secs(4));
        drop(conn);
    });
    let t = Instant::now();
    status_cmd(&r, r#"{"hook_event_name":"Stop"}"#);
    let el = t.elapsed();
    assert!(el < Duration::from_secs(2), "{el:?}");
    assert_eq!(spool_states(&r), ["idle"]);
    drop(h);
}

#[test]
fn badge_id_differs_per_project_and_kind() {
    let env = TestEnv::new();
    let mut ids = Vec::new();
    for (proj, kind) in [("a", "work-1"), ("b", "work-1"), ("a", "review-1")] {
        let run = env
            .temp
            .path()
            .join("runs")
            .join(proj)
            .join("T-1")
            .join(kind);
        std::fs::create_dir_all(&run).unwrap();
        env.fleet(&["hook", "status", "--run", run.to_str().unwrap()])
            .env("FLEET_TICKET", "T-1")
            .env("FLEET_LAUNCH", "L-1")
            .write_stdin(r#"{"hook_event_name":"SessionStart"}"#)
            .assert()
            .code(0);
        let b = std::fs::read_to_string(run.join("badge")).unwrap();
        let id = b
            .split(":id=")
            .nth(1)
            .unwrap()
            .split(':')
            .next()
            .unwrap()
            .to_string();
        assert!(id.ends_with(".T-1"), "{id}");
        ids.push(id);
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3);
}

#[test]
fn ticket_fallback_is_the_ticket_dir_and_tool_marker_redacted() {
    let env = TestEnv::new();
    let run = env.temp.path().join("runs/a/T-9/work-1");
    std::fs::create_dir_all(&run).unwrap();
    env.fleet(&["hook", "status", "--run", run.to_str().unwrap()])
        .write_stdin(r#"{"hook_event_name":"SessionStart"}"#)
        .assert()
        .code(0);
    let b = std::fs::read_to_string(run.join("badge")).unwrap();
    assert!(b.contains(".T-9:"), "{b}");
    let tok = format!("ghp_{}", "a1B2c3D4e5".repeat(4));
    env.fleet(&["hook", "beat", "--pre", "--run", run.to_str().unwrap()])
        .write_stdin(
            json!({"tool_input": {"command": format!("export GH_TOKEN={tok}")}}).to_string(),
        )
        .assert()
        .code(0);
    assert!(
        !std::fs::read_to_string(run.join("tool"))
            .unwrap()
            .contains(&tok)
    );
}

#[test]
fn stop_after_set_blocked_keeps_blocked_badge() {
    let r = rig();
    r.env
        .fleet(&["set", "blocked", "need a decision"])
        .env("FLEET_RUN", &r.run)
        .env("FLEET_LAUNCH", "L-1")
        .env("FLEET_TICKET", "T-1")
        .assert()
        .success();
    let out = stdout(status_cmd(&r, r#"{"hook_event_name":"Stop"}"#));
    let seq = serde_json::from_str::<Value>(out.trim()).unwrap()["terminalSequence"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        seq.contains("state=blocked") && seq.contains("kind=question"),
        "{seq}"
    );
}

#[test]
fn beat_on_missing_run_dir_does_nothing() {
    let env = TestEnv::new();
    let run = env.temp.path().join("gone/T-1/work-1");
    env.fleet(&["hook", "beat", "--run", run.to_str().unwrap()])
        .env("FLEET_LAUNCH", "L-1")
        .assert()
        .code(0)
        .stdout("");
    assert!(!env.temp.path().join("state/spool.jsonl").exists());
}

fn tty_status(r: &Rig, tty: &std::path::Path, stdin: &str) -> String {
    stdout(
        r.env
            .fleet(&["hook", "status", "--run", r.run.to_str().unwrap()])
            .env("FLEET_RUN", &r.run)
            .env("FLEET_LAUNCH", "L-1")
            .env("FLEET_TICKET", "T-1")
            .env("FLEET_BADGE_TTY", tty)
            .write_stdin(stdin.to_string())
            .assert()
            .code(0),
    )
}

#[test]
fn badge_change_writes_osc_to_tty_once() {
    let r = rig();
    let tty = r.env.temp.path().join("tty.out");
    let out = tty_status(&r, &tty, r#"{"hook_event_name":"Stop"}"#);
    let v: Value = serde_json::from_str(out.trim()).unwrap();
    let seq = v["terminalSequence"].as_str().unwrap().to_string();
    assert_eq!(std::fs::read_to_string(&tty).unwrap(), seq);
    // unchanged badge: nothing more is written
    assert_eq!(tty_status(&r, &tty, r#"{"hook_event_name":"Stop"}"#), "");
    assert_eq!(std::fs::read_to_string(&tty).unwrap(), seq);
}

#[test]
fn unwritable_badge_tty_does_not_fail_the_hook() {
    let r = rig();
    let tty = r.env.temp.path().join("no/such/dir/tty");
    let out = tty_status(&r, &tty, r#"{"hook_event_name":"Stop"}"#);
    assert!(out.contains("terminalSequence"), "{out}");
}
