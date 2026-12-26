mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use fleet_orchestrator::rex::{
    OpenWindow, ProcState, ProgStatus, RexCli, RexError, RexEvent, Terminal, classify, parse_event,
    parse_events,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn fake_bin() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex")
}

fn schema(name: &str) -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/rex-schemas")
        .join(format!("{name}.json"));
    serde_json::from_str(&fs::read_to_string(p).unwrap()).unwrap()
}

struct Fx {
    dir: TempDir,
}

impl Fx {
    fn new() -> Fx {
        let dir = TempDir::new().unwrap();
        for sub in ["resume", "status", "labels", "alive", "exit"] {
            fs::create_dir_all(dir.path().join(sub)).unwrap();
        }
        Fx { dir }
    }
    fn path(&self) -> &Path {
        self.dir.path()
    }
    fn cli(&self) -> RexCli {
        RexCli::new(fake_bin())
            .with_env("FAKE_REX_DIR", self.path())
            .with_backoff(Duration::from_millis(50), Duration::from_millis(200))
    }
    fn read(&self, f: &str) -> String {
        fs::read_to_string(self.path().join(f)).unwrap_or_default()
    }
    fn raw(&self, args: &[&str]) -> String {
        let out = Command::new(fake_bin())
            .env("FAKE_REX_DIR", self.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }
}

fn open(label: &str) -> OpenWindow {
    OpenWindow {
        session: "S-test".into(),
        label: label.into(),
        cwd: "/tmp".into(),
        env: vec![("FLEET_RUN".into(), "/r".into())],
        keep_open: false,
        argv: vec!["claude".into()],
    }
}

fn valid(schema_part: &Value, inst: &str) {
    let v = jsonschema::validator_for(schema_part).unwrap();
    let inst: Value = serde_json::from_str(inst).unwrap();
    assert!(v.is_valid(&inst), "{inst} does not match {schema_part}");
}

#[test]
fn fake_outputs_match_schemas() {
    let fx = Fx::new();
    fx.raw(&["window", "new", "-s", "S", "lbl", "--json", "--", "x"]);
    let call = |m: &str, a: &str| fx.raw(&["api", "call", "-s", "S", m, a]);
    valid(
        &schema("session.set_window_label")["output"],
        &call(
            "session.set_window_label",
            r#"{"window_id":"w1","label":"a"}"#,
        ),
    );
    valid(
        &schema("session.focus_window")["output"],
        &call("session.focus_window", r#"{"window_id":"w1"}"#),
    );
    valid(
        &schema("session.list_blocks")["output"],
        &call("session.list_blocks", "{}"),
    );
    valid(
        &schema("client.perform")["output"],
        &call("client.perform", r#"{"action":"session.select"}"#),
    );
    valid(&schema("client.list")["output"], &call("client.list", "{}"));
    valid(
        &schema("session.list")["output"],
        &call("session.list", "{}"),
    );
    valid(
        &schema("block.event")["output"],
        &call("block.event", r#"{"block_id":"b1"}"#),
    );
    let bo = &schema("block.method")["block_outputs"];
    for (m, key) in [
        ("process", "process"),
        ("program_resume_records", "program_resume_records"),
        ("program_status", "program_status"),
    ] {
        valid(
            &bo[key],
            &call(
                "block.method",
                &format!(r#"{{"block_id":"b1","method":"{m}"}}"#),
            ),
        );
    }
    valid(&bo["process"], &{
        call("session.close_window", r#"{"window_id":"w1"}"#);
        call("block.method", r#"{"block_id":"b1","method":"process"}"#)
    });
    valid(
        &schema("session.close_window")["output"],
        r#"{"revision":1}"#,
    );
}

#[tokio::test]
async fn whoami_returns_session() {
    let fx = Fx::new();
    assert_eq!(fx.cli().whoami().await.unwrap(), "S-test");
}

#[tokio::test]
async fn open_window_passes_env_and_argv() {
    let fx = Fx::new();
    let w = fx.cli().open_window(open("T-1 demo")).await.unwrap();
    assert_eq!((w.window_id.as_str(), w.block_id.as_str()), ("w1", "b1"));
    let calls = fx.read("calls.log");
    assert!(
        calls.contains("--env FLEET_RUN=/r --focus=false --json -- claude"),
        "{calls}"
    );
    assert!(calls.contains("-c /tmp"), "{calls}");
}

#[tokio::test]
async fn label_truncated_to_128() {
    let fx = Fx::new();
    let cli = fx.cli();
    let w = cli.open_window(open("x")).await.unwrap();
    cli.set_label("S-test", &w.window_id, &"a".repeat(300))
        .await
        .unwrap();
    assert_eq!(fx.read("labels/w1").chars().count(), 128);
    let blocks = cli.list_blocks(Some("S-test")).await.unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].label.len(), 128);
    assert_eq!(blocks[0].block_id, "b1");
    assert_eq!(blocks[0].session, "S-test");
}

#[tokio::test]
async fn process_exited() {
    let fx = Fx::new();
    let cli = fx.cli();
    let w = cli.open_window(open("x")).await.unwrap();
    assert_eq!(
        cli.process("S-test", &w.block_id).await.unwrap(),
        ProcState::Running { pid: 1 }
    );
    cli.close_window("S-test", &w.window_id).await.unwrap();
    assert_eq!(
        cli.process("S-test", &w.block_id).await.unwrap(),
        ProcState::Exited { code: 0 }
    );
}

#[tokio::test]
async fn resume_records_parsed() {
    let fx = Fx::new();
    fs::write(
        fx.path().join("resume/b1.json"),
        json!({"records":[{"owner":{"pid":2,"name":"claude"},"program":"claude","chosen":true,"trusted":true,
            "command":["claude","--x"],"env":["FLEET_RUN=/r"]}]}).to_string(),
    )
    .unwrap();
    let recs = fx.cli().resume_records("S-test", "b1").await.unwrap();
    assert_eq!(recs.len(), 1);
    assert!(recs[0].trusted && recs[0].chosen);
    assert_eq!(recs[0].env["FLEET_RUN"], "/r");
    assert_eq!(recs[0].command, vec!["claude", "--x"]);
}

#[tokio::test]
async fn program_status_and_capture_and_paste() {
    let fx = Fx::new();
    let cli = fx.cli();
    fs::write(
        fx.path().join("status/b1.json"),
        r#"{"records":[{"state":"blocked","kind":"question","msg":"hi"}]}"#,
    )
    .unwrap();
    let st = cli.program_status("S-test", "b1").await.unwrap();
    assert_eq!(st[0].state, ProgStatus::Blocked);
    let screen = cli.capture("S-test", "b1", 5).await.unwrap();
    assert!(screen.contains("\n❯ \n"), "{screen}");
    fs::write(fx.path().join("screen.b1"), "1\n2\n3\n4\n").unwrap();
    assert_eq!(cli.capture("S-test", "b1", 2).await.unwrap(), "3\n4\n");
    fs::write(fx.path().join("cursor.b1"), "19;6").unwrap();
    assert_eq!(cli.cursor("S-test", "b1").await.unwrap(), Some((19, 6)));
    fs::write(fx.path().join("cursor.b1"), "hidden 19;6").unwrap();
    assert_eq!(cli.cursor("S-test", "b1").await.unwrap(), None);
    fs::write(fx.path().join("alive/b1"), "").unwrap();
    cli.paste("S-test", "b1", "hello").await.unwrap();
    let sent = fx.read("sent.log");
    assert!(
        sent.contains("block.event") && sent.contains("paste") && sent.contains("hello"),
        "{sent}"
    );
}

#[tokio::test]
async fn focus_calls_both() {
    let fx = Fx::new();
    fx.cli().focus("S-test", "w1").await.unwrap();
    let sent = fx.read("sent.log");
    let a = sent.find("session.focus_window").expect(&sent);
    let b = sent.find("client.perform").expect(&sent);
    assert!(a < b);
    assert!(sent.contains("session.select"), "{sent}");
}

fn append(fx: &Fx, line: &str) {
    use std::io::Write;
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(fx.path().join("events.jsonl"))
        .unwrap();
    writeln!(f, "{line}").unwrap();
}

fn closed(block: &str) -> String {
    json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_closed","payload":{"block_id":block}}}}).to_string()
}

async fn next_matching(
    rx: &mut tokio::sync::mpsc::Receiver<RexEvent>,
    f: impl Fn(&RexEvent) -> bool,
) -> RexEvent {
    tokio::time::timeout(support::WAIT, async {
        loop {
            let e = rx.recv().await.expect("stream closed");
            if f(&e) {
                return e;
            }
        }
    })
    .await
    .expect("timed out waiting for event")
}

#[tokio::test]
async fn events_stream_and_reconnect() {
    let fx = Fx::new();
    append(&fx, &closed("b1"));
    let mut rx = fx.cli().events().await.unwrap();
    let e = next_matching(&mut rx, |e| matches!(e, RexEvent::BlockClosed { .. })).await;
    assert_eq!(
        e,
        RexEvent::BlockClosed {
            session: Some("S-test".into()),
            block_id: "b1".into()
        }
    );

    let pid: i32 = loop {
        if let Ok(p) = fs::read_to_string(fx.path().join("events.pid")) {
            break p.trim().parse().unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    Command::new("kill").arg(pid.to_string()).status().unwrap();
    next_matching(&mut rx, |e| matches!(e, RexEvent::Disconnected)).await;
    append(&fx, &closed("b2"));
    next_matching(
        &mut rx,
        |e| matches!(e, RexEvent::BlockClosed { block_id, .. } if block_id == "b2"),
    )
    .await;
}

#[test]
fn parse_event_shapes() {
    let wrap = |t: &str, p: Value| {
        json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":t,"payload":p}}}).to_string()
    };
    assert_eq!(
        parse_event(&wrap("window_closed", json!({"window_id":"w1"}))),
        Some(RexEvent::WindowClosed {
            session: Some("S-test".into()),
            window_id: "w1".into()
        })
    );
    assert_eq!(
        parse_event(&wrap(
            "block_event",
            json!({"block_id":"b1","name":"program_resume_changed","payload":{}})
        )),
        Some(RexEvent::ResumeChanged {
            session: Some("S-test".into()),
            block_id: "b1".into()
        })
    );
    assert_eq!(
        parse_event(&wrap(
            "block_event",
            json!({"block_id":"b1","name":"process_changed","payload":{}})
        )),
        Some(RexEvent::ProcessChanged {
            session: Some("S-test".into()),
            block_id: "b1".into()
        })
    );
    assert!(matches!(
        parse_event(&wrap(
            "block_event",
            json!({"block_id":"b1","name":"size_changed"})
        )),
        Some(RexEvent::Other(_))
    ));
    assert!(matches!(
        parse_event(r#"{"type":"client_left","payload":{}}"#),
        Some(RexEvent::Other(_))
    ));
    assert_eq!(parse_event("  "), None);
}

#[tokio::test]
async fn rex_down_is_not_process_dead() {
    let fx = Fx::new();
    let cli = fx.cli();
    cli.open_window(open("x")).await.unwrap();
    fs::write(fx.path().join("down"), "").unwrap();
    let r = cli.process("S-test", "b1").await;
    assert!(matches!(r, Err(RexError::Unreachable(_))), "{r:?}");
}

#[test]
fn error_classification() {
    let nf = "Error: x failed: window not found (status=404 code=not_found)";
    let bad = "Error: x failed: decoding input (status=400 code=bad_request)";
    assert!(matches!(
        classify("m", Some(3), nf),
        RexError::NotFound { .. }
    ));
    assert!(matches!(classify("m", Some(1), bad), RexError::Call { .. }));
    assert!(matches!(
        classify("m", Some(3), "Error: session target \"x\" not found"),
        RexError::NotFound { .. }
    ));
    assert!(matches!(
        classify("m", Some(4), "Error: no Rex server is running"),
        RexError::Unreachable(_)
    ));
    assert!(matches!(
        classify("m", None, "killed"),
        RexError::Unreachable(_)
    ));
}

#[tokio::test]
async fn error_classification_through_cli() {
    let fx = Fx::new();
    let cli = fx.cli();
    fs::write(fx.path().join("fail"), "3").unwrap();
    assert!(matches!(
        cli.process("S-test", "b9").await,
        Err(RexError::NotFound { .. })
    ));
    fs::write(fx.path().join("fail"), "1").unwrap();
    assert!(matches!(
        cli.process("S-test", "b9").await,
        Err(RexError::Call { .. })
    ));
}

#[tokio::test]
async fn label_starting_with_dash_rejected() {
    let fx = Fx::new();
    let r = fx.cli().open_window(open("-rf")).await;
    assert!(matches!(r, Err(RexError::Call { .. })), "{r:?}");
    assert!(fx.read("calls.log").is_empty());
}

#[tokio::test]
async fn events_backoff_doubles_and_caps() {
    // events child exits at once (rex down): gaps are about 250, 500, 500, 500, 500 ms.
    let fx = Fx::new();
    fs::write(fx.path().join("down"), "").unwrap();
    let cli = fx
        .cli()
        .with_backoff(Duration::from_millis(250), Duration::from_millis(500));
    let start = std::time::Instant::now();
    let mut rx = cli.events().await.unwrap();
    let mut stamps = Vec::new();
    for _ in 0..6 {
        next_matching(&mut rx, |e| matches!(e, RexEvent::Disconnected)).await;
        stamps.push(std::time::Instant::now());
    }
    let gaps: Vec<u128> = stamps
        .windows(2)
        .map(|w| (w[1] - w[0]).as_millis())
        .collect();
    // 250 ms (initial), then doubled to the 500 ms cap and held there. A stamp can be late
    // under load, never early, so bound the time since the start: a single gap may look short
    // after a late stamp
    for (n, (stamp, min)) in stamps
        .iter()
        .zip([0, 250, 750, 1250, 1750, 2250])
        .enumerate()
    {
        let at = (*stamp - start).as_millis();
        assert!(at + 25 >= min, "disconnect {n} after {at} ms: {gaps:?}");
    }
    // without the cap every gap from the third on is 1 s or more, so one gap under 1 s proves it
    assert!(
        gaps[2..].iter().any(|g| *g < 1000),
        "cap not applied: {gaps:?}"
    );
}

#[tokio::test]
async fn requests_match_recorded_input_schemas() {
    let fx = Fx::new();
    let cli = fx.cli();
    let w = cli.open_window(open("x")).await.unwrap();
    cli.set_label("S-test", &w.window_id, "y").await.unwrap();
    cli.focus("S-test", &w.window_id).await.unwrap();
    cli.process("S-test", &w.block_id).await.unwrap();
    cli.resume_records("S-test", &w.block_id).await.unwrap();
    cli.program_status("S-test", &w.block_id).await.unwrap();
    cli.list_blocks(None).await.unwrap();
    cli.paste("S-test", &w.block_id, "t").await.unwrap();
    cli.close_window("S-test", &w.window_id).await.unwrap();
    let mut checked = 0;
    for line in fx.read("calls.log").lines() {
        let Some(rest) = line
            .strip_prefix("--timeout 10s --autostart=false api call ")
            .or_else(|| line.strip_prefix("api call "))
        else {
            continue;
        };
        let rest = rest.strip_prefix("-s S-test ").unwrap_or(rest);
        let (method, json_args) = rest.split_once(' ').unwrap();
        let args: Value = serde_json::from_str(json_args).unwrap();
        let sch = schema(method)["input"].clone();
        let mut sch = sch;
        sch["additionalProperties"] = json!(false);
        let v = jsonschema::validator_for(&sch).unwrap();
        assert!(v.is_valid(&args), "{method}: {args} vs {sch}");
        if method == "client.perform" {
            let sel = schema("session.select")["input"].clone();
            assert!(
                jsonschema::validator_for(&sel)
                    .unwrap()
                    .is_valid(&args["args"]),
                "{args}"
            );
            assert_eq!(args["client_id"], "client:fake");
        }
        checked += 1;
    }
    assert!(checked >= 10, "only {checked} requests checked");
}

#[tokio::test]
async fn key_uses_send_key_cli() {
    let fx = Fx::new();
    fx.cli().key("S-test", "b1", "ctrl+c").await.unwrap();
    assert!(
        fx.read("calls.log")
            .contains("send-key -s S-test -b b1 -- ctrl+c")
    );
    assert!(fx.read("sent.log").contains("send-key"));
}

fn status_line(rec: Value) -> String {
    json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","creator_name":"com.superlogical.terminal","name":"program_status_changed",
        "payload":{"id":"","record":rec,"reason":"report"}}}}}).to_string()
}

#[test]
fn parse_program_status() {
    for (st, want) in [
        ("working", ProgStatus::Working),
        ("blocked", ProgStatus::Blocked),
        ("error", ProgStatus::Error),
        ("done", ProgStatus::Done),
        ("weird", ProgStatus::Idle),
    ] {
        let ev = parse_event(&status_line(
            json!({"state":st,"kind":"question","app":"a","effective_app":"claude-code","msg":"hello"}),
        ));
        assert_eq!(
            ev,
            Some(RexEvent::ProgramStatus {
                session: Some("S-test".into()),
                block_id: "b1".into(),
                id: None,
                state: want,
                kind: Some("question".into()),
                app: Some("claude-code".into()),
                msg: Some("hello".into()),
            })
        );
    }
}

#[test]
fn fleet_badge_events_are_dropped() {
    // by app, and by the `fleet/` id of the badge record
    assert!(
        parse_events(&status_line(
            json!({"state":"blocked","kind":"question","app":"fleet"})
        ))
        .is_empty()
    );
    let line = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","name":"program_status_changed",
        "payload":{"id":"fleet/abc.T-1","record":{"state":"blocked"},"reason":"report"}}}}}).to_string();
    assert!(parse_events(&line).is_empty());
    let line = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","name":"program_status_removed","payload":{"ids":["fleet/abc.T-1"],"reason":"clear"}}}}}).to_string();
    assert!(parse_events(&line).is_empty());
}

#[tokio::test]
async fn program_status_drops_fleet_badge_records() {
    let fx = Fx::new();
    fs::write(
        fx.path().join("status/b1.json"),
        r#"{"records":[{"state":"done","app":"claude-code"},{"id":"fleet/4.T-1","state":"blocked","kind":"question","app":"fleet"}]}"#,
    )
    .unwrap();
    let st = fx.cli().program_status("S-test", "b1").await.unwrap();
    assert_eq!(st.len(), 1);
    assert_eq!(st[0].state, ProgStatus::Done);
}

#[test]
fn parse_program_status_removed() {
    let line = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","name":"program_status_removed","payload":{"ids":["x","y"],"reason":"clear"}}}}}).to_string();
    assert_eq!(
        parse_events(&line),
        vec![
            RexEvent::ProgramStatusRemoved {
                session: Some("S-test".into()),
                block_id: "b1".into(),
                id: Some("x".into())
            },
            RexEvent::ProgramStatusRemoved {
                session: Some("S-test".into()),
                block_id: "b1".into(),
                id: Some("y".into())
            },
        ]
    );
}

#[test]
fn parse_captured_rex_lines() {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/rex-schemas/events-captured.jsonl");
    let evs: Vec<RexEvent> = fs::read_to_string(p)
        .unwrap()
        .lines()
        .flat_map(parse_events)
        .collect();
    let s = Some("session:S1".to_string());
    assert!(evs.contains(&RexEvent::WindowOpened {
        session: s.clone(),
        window_id: "window:W3".into()
    }));
    assert!(evs.contains(&RexEvent::WindowClosed {
        session: s.clone(),
        window_id: "window:W3".into()
    }));
    assert!(evs.contains(&RexEvent::BlockClosed {
        session: s.clone(),
        block_id: "block:B4".into()
    }));
    assert!(evs.contains(&RexEvent::BlockExited {
        session: s.clone(),
        block_id: "block:B4".into(),
        code: 0
    }));
    assert!(evs.contains(&RexEvent::LabelChanged {
        session: s.clone(),
        window_id: "window:W5".into(),
        label: "pw2b".into()
    }));
    assert!(evs.contains(&RexEvent::ProcessChanged {
        session: s.clone(),
        block_id: "block:B2".into()
    }));
    assert!(
        !evs.iter()
            .any(|e| matches!(e, RexEvent::Other(v) if v["type"] == "session_event")),
        "{evs:?}"
    );
}

#[test]
fn removed_without_ids_is_dropped_and_unknown_kind_is_none() {
    let line = json!({"type":"session_event","payload":{"session_id":"S-test","event":{"type":"block_event","payload":{
        "block_id":"b1","name":"program_status_removed","payload":{"ids":[],"reason":"clear"}}}}}).to_string();
    assert!(parse_events(&line).is_empty());
    let ev = parse_event(&status_line(json!({"state":"blocked","kind":"mystery"})));
    assert!(
        matches!(ev, Some(RexEvent::ProgramStatus { kind: None, .. })),
        "{ev:?}"
    );
}

#[test]
fn classify_status_and_exit_rules() {
    let five = "Error: x failed: boom (status=500 code=internal)";
    assert!(matches!(
        classify("m", Some(1), five),
        RexError::Call { .. }
    ));
    // status parsed from the structured tail, not an earlier mention in the message
    let tricky = "Error: x failed: text says status=404 here (status=400 code=bad_request)";
    assert!(matches!(
        classify("m", Some(1), tricky),
        RexError::Call { .. }
    ));
}

#[tokio::test]
async fn focus_skips_lost_clients_and_prefers_session_match() {
    let fx = Fx::new();
    fs::write(
        fx.path().join("clients.json"),
        json!({"clients":[
            {"client_id":"client:lost","info":{"kind":"app"},"principal":{"kind":"peer","transport":"unix","display":"u"},"connected_at":"2026-01-01T00:00:00Z","connection_state":"lost","session_ids":["S-test"]},
            {"client_id":"client:other","info":{"kind":"app"},"principal":{"kind":"peer","transport":"unix","display":"u"},"connected_at":"2026-01-01T00:00:00Z","connection_state":"connected","session_ids":["S-x"]},
            {"client_id":"client:match","info":{"kind":"app"},"principal":{"kind":"peer","transport":"unix","display":"u"},"connected_at":"2026-01-01T00:00:00Z","connection_state":"connected","session_ids":["S-test"]},
            {"client_id":"client:cli","info":{"kind":"cli"},"principal":{"kind":"peer","transport":"unix","display":"u"},"connected_at":"2026-01-01T00:00:00Z","session_ids":["S-test"]}
        ]}).to_string(),
    )
    .unwrap();
    fx.cli().focus("S-test", "w1").await.unwrap();
    assert!(fx.read("sent.log").contains("client:match"));
}

#[tokio::test]
async fn every_call_passes_autostart_false() {
    let fx = Fx::new();
    let cli = fx.cli();
    cli.whoami().await.unwrap();
    let _ = cli.events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    for line in fx.read("calls.log").lines() {
        assert!(line.contains("--autostart=false"), "{line}");
    }
}
