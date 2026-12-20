use std::fs;
use std::path::{Path, PathBuf};

use fleet_orchestrator::capacity::Capacity;
use fleet_orchestrator::dash::{
    Alerts, Model, OscRecord, Row, focus_selected, osc7501, record_for_row, render,
};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::RunView;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::EventRow;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use serde_json::json;

fn row(ticket: &str, state: &str, since: i64, text: &str) -> Row {
    let mut r = Row::new("demo", ticket);
    r.state = state.into();
    r.since = since;
    r.text = text.into();
    r.signal = since;
    r.worker = "coder".into();
    r
}

fn sample() -> Model {
    Model {
        needs_you: vec![row("T-1", "blocked", 900, "which region?")],
        running: vec![
            row("T-2", "running", 950, ""),
            row("T-3", "running", 960, ""),
        ],
        queue: vec![row("T-4", "queued", 0, "waiting: light slot")],
        capacity: Capacity {
            slots: 2,
            light_slots: 1,
            live: 2,
            light_live: 0,
            ..Default::default()
        },
        free_gb: 7.5,
        now: 1000,
        down: false,
        notice: None,
        auto_review: false,
        hosts: Vec::new(),
    }
}

fn draw(model: &Model, sel: usize) -> String {
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| render(f, model, sel)).unwrap();
    t.backend()
        .buffer()
        .content()
        .chunks(100)
        .map(|r| r.iter().map(|c| c.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

fn ev(kind: &str, ticket: &str, ts: i64, payload: serde_json::Value) -> EventRow {
    EventRow {
        id: 1,
        ts,
        project: Some("demo".into()),
        run_id: None,
        ticket: Some(ticket.into()),
        kind: kind.into(),
        judgment: true,
        payload: Some(payload),
    }
}

#[test]
fn render_sections() {
    let s = draw(&sample(), 0);
    assert!(s.contains("NEEDS YOU (1)"), "{s}");
    assert!(s.contains("RUNNING (2)"), "{s}");
    assert!(s.contains("QUEUE (1)"), "{s}");
    assert!(s.contains("which region?"), "{s}");
    assert!(s.contains("waiting: light slot"), "{s}");
    assert!(s.contains("local 2/4  light 0/1  mem 7.5 GB free"), "{s}");
}

#[test]
fn fleetd_down_banner() {
    let m = Model {
        down: true,
        ..Model::default()
    };
    assert!(draw(&m, 0).contains("fleetd down"));
}

#[test]
fn needs_you_sorted_by_age() {
    let mut m = Model::default();
    m.apply(&ev("BLOCKED", "T-new", 900, json!({"detail": "b"})));
    m.apply(&ev("BLOCKED", "T-old", 100, json!({"detail": "a"})));
    m.apply(&ev("REVIEW_DONE", "T-mid", 500, json!({"detail": "pass"})));
    let order: Vec<_> = m.needs_you.iter().map(|r| r.ticket.as_str()).collect();
    assert_eq!(order, ["T-old", "T-mid", "T-new"]);
}

#[test]
fn apply_state_change_moves_row() {
    let mut m2 = Model::default();
    m2.running.push(row("T-1", "running", 1, ""));
    m2.apply(&ev(
        "BLOCKED",
        "T-1",
        990,
        json!({"detail": "which region?"}),
    ));
    assert!(m2.running.is_empty());
    assert_eq!(m2.needs_you.len(), 1);
    assert_eq!(m2.needs_you[0].text, "which region?");
    m2.apply(&ev(
        "state_changed",
        "T-1",
        995,
        json!({"from":"blocked","to":"running"}),
    ));
    assert!(m2.needs_you.is_empty());
    assert_eq!(m2.running.len(), 1);
    m2.apply(&ev("state_changed", "T-1", 996, json!({"to":"closed"})));
    assert!(m2.is_empty());
}

struct Fx {
    dir: tempfile::TempDir,
}

impl Fx {
    fn cli(&self) -> RexCli {
        let bin: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
        RexCli::new(bin).with_env("FAKE_REX_DIR", self.dir.path())
    }
}

#[tokio::test]
async fn enter_focuses() {
    let dir = tempfile::tempdir().unwrap();
    for sub in ["labels", "alive"] {
        fs::create_dir_all(dir.path().join(sub)).unwrap();
    }
    fs::write(dir.path().join("alive/b1"), "").unwrap();
    fs::write(dir.path().join("labels/w1"), "T-2").unwrap();
    let fx = Fx { dir };
    let mut m = sample();
    m.running[0].window_id = Some("w1".into());
    // needs_you has 1 row, so index 1 is the first running row
    assert!(focus_selected(&m, 1, &fx.cli()).await);
    let sent = fs::read_to_string(fx.dir.path().join("sent.log")).unwrap();
    assert!(sent.contains("session.focus_window"), "{sent}");
    assert!(sent.contains("w1"), "{sent}");
    // a row without a window does nothing
    assert!(!focus_selected(&m, 0, &fx.cli()).await);
}

#[test]
fn osc7501_format() {
    let rec = OscRecord::new("T-1", "blocked", Some("question"), "T-1", "which region?");
    assert_eq!(
        osc7501(&rec),
        "\x1b]7501;state=blocked:id=fleet/T-1:app=fleet:kind=question:title=VC0x:msg=d2hpY2ggcmVnaW9uPw\x1b\\"
    );
}

#[test]
fn osc7501_strips_control_chars() {
    let rec = OscRecord::new("T-1", "blocked", None, "T-1", "a\nb\tc");
    let s = osc7501(&rec);
    assert!(s.contains("msg=YWJj"), "{s}"); // "abc"
    let long = OscRecord::new("T-1", "blocked", None, "T-1", &"x".repeat(500));
    let s = osc7501(&long);
    let msg = s.split("msg=").nth(1).unwrap().trim_end_matches("\x1b\\");
    use base64::Engine;
    let dec = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(msg)
        .unwrap();
    assert_eq!(dec.len(), 200);
    let secret = OscRecord::new(
        "T-1",
        "blocked",
        None,
        "T-1",
        "key ghp_abcdefghijklmnopqrstuvwxyz0123456789",
    );
    assert!(!osc7501(&secret).contains("Z2hwX"), "secret leaked");
}

#[test]
fn osc7501_bad_id_chars_replaced() {
    let rec = OscRecord::new("T 1:x;y/z", "blocked", None, "t", "m");
    assert!(
        osc7501(&rec).contains("id=fleet/T_1_x_y_z:"),
        "{}",
        osc7501(&rec)
    );
    let rec = OscRecord::new(&"a".repeat(80), "blocked", None, "t", "m");
    let s = osc7501(&rec);
    let id = s
        .split("id=fleet/")
        .nth(1)
        .unwrap()
        .split(':')
        .next()
        .unwrap();
    assert_eq!(id.len(), 32);
}

fn out(a: Alerts<Vec<u8>>) -> String {
    String::from_utf8(a.into_inner()).unwrap()
}

#[test]
fn blocked_event_raises_one_record_and_move_out_clears() {
    let mut m = Model::default();
    let mut a = Alerts::new(Vec::<u8>::new());
    m.apply(&ev(
        "BLOCKED",
        "T-1",
        10,
        json!({"detail": "which region?"}),
    ));
    a.sync(&m).unwrap();
    a.sync(&m).unwrap(); // idempotent
    m.apply(&ev(
        "state_changed",
        "T-1",
        20,
        json!({"from":"blocked","to":"running"}),
    ));
    a.sync(&m).unwrap();
    let o = out(a);
    assert_eq!(o.matches("\x1b]7501;").count(), 2, "{o:?}");
    assert!(o.starts_with(
        "\x1b]7501;state=blocked:id=fleet/8768d2.T-1:app=fleet:kind=question:title=VC0x:msg=d2hpY2ggcmVnaW9uPw"
    ), "{o:?}");
    assert!(
        o.ends_with("state=clear:id=fleet/8768d2.T-1:app=fleet\x1b\\"),
        "{o:?}"
    );
}

#[test]
fn review_uses_done_and_needs_owner_has_no_kind() {
    let mut m = Model::default();
    m.apply(&ev("REVIEW_DONE", "T-5", 1, json!({"detail": "pass"})));
    m.apply(&ev(
        "NEEDS_OWNER",
        "T-6",
        2,
        json!({"detail": "process_exited"}),
    ));
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    let o = out(a);
    assert!(
        o.contains("state=done:id=fleet/8768d2.T-5:app=fleet:title="),
        "{o:?}"
    );
    assert!(
        o.contains("state=blocked:id=fleet/8768d2.T-6:app=fleet:title="),
        "{o:?}"
    );
    assert_eq!(o.matches("kind=").count(), 0, "{o:?}");
}

#[test]
fn same_ticket_in_two_projects_gets_two_ids() {
    let mut m = Model::default();
    m.apply(&ev("BLOCKED", "T-1", 1, json!({"detail": "a"})));
    let mut other = ev("BLOCKED", "T-1", 2, json!({"detail": "b"}));
    other.project = Some("other".into());
    m.apply(&other);
    assert_eq!(m.needs_you.len(), 2);
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    let o = out(a);
    assert!(
        o.contains("fleet/8768d2.T-1") && o.contains("fleet/c75f16.T-1"),
        "{o:?}"
    );
}

#[test]
fn notify_blocked_dedupes_against_model() {
    let mut m = Model::default();
    m.apply(&ev(
        "NEEDS_OWNER",
        "T-1",
        1,
        json!({"detail": "process_exited"}),
    ));
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    a.on_notify(
        &m,
        &json!({"ticket":"T-1","reason":"process_exited","state":"blocked"}),
    )
    .unwrap();
    assert_eq!(out(a).matches("\x1b]7501;").count(), 1);
}

#[test]
fn notify_blocked_for_unknown_ticket_is_ignored() {
    let mut a = Alerts::new(Vec::<u8>::new());
    a.on_notify(
        &Model::default(),
        &json!({"ticket":"T-9","reason":"x","state":"blocked"}),
    )
    .unwrap();
    assert_eq!(out(a), "");
}

#[test]
fn notify_clear_clears_tracked_item_once() {
    let mut m = Model::default();
    m.apply(&ev("NEEDS_OWNER", "T-1", 1, json!({"detail": "x"})));
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    // fleetd clears before the dash saw the state change
    let gone = Model::default();
    a.on_notify(&gone, &json!({"ticket":"T-1","reason":"x","state":"clear"}))
        .unwrap();
    a.sync(&gone).unwrap();
    let o = out(a);
    assert_eq!(o.matches("state=clear").count(), 1, "{o:?}");
}

#[test]
fn resync_diff_clears_vanished_records() {
    let mut m = Model::default();
    m.apply(&ev("BLOCKED", "T-1", 1, json!({"detail": "q"})));
    m.apply(&ev("BLOCKED", "T-2", 2, json!({"detail": "q"})));
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    // reconnect: the new ls only has T-2 blocked
    m.needs_you.retain(|r| r.ticket == "T-2");
    a.sync(&m).unwrap();
    let o = out(a);
    assert!(
        o.contains("state=clear:id=fleet/8768d2.T-1:app=fleet"),
        "{o:?}"
    );
    assert!(!o.contains("state=clear:id=fleet/8768d2.T-2"), "{o:?}");
}

#[test]
fn start_reemits_open_items() {
    let mut m = Model::default();
    m.needs_you.push(row("T-1", "blocked", 1, "q"));
    m.needs_you.push(row("T-2", "review", 2, "pass"));
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    let o = out(a);
    assert_eq!(o.matches("\x1b]7501;").count(), 2);
    assert_eq!(record_for_row(&m.needs_you[1]).state, "done");
}

#[test]
fn failed_needs_you_only_with_needs_owner() {
    let mut m = Model::default();
    m.apply(&ev(
        "state_changed",
        "T-1",
        1,
        json!({"from":"running","to":"failed"}),
    ));
    assert!(m.is_empty());
    m.apply(&ev(
        "NEEDS_OWNER",
        "T-1",
        2,
        json!({"detail": "process_exited"}),
    ));
    assert_eq!(m.needs_you.len(), 1);
}

#[test]
fn closing_stays_visible_closed_goes() {
    let mut m = Model::default();
    m.apply(&ev("state_changed", "T-1", 1, json!({"to":"closing"})));
    assert_eq!(m.running.len(), 1);
    m.apply(&ev("state_changed", "T-1", 2, json!({"to":"closed"})));
    assert!(m.is_empty());
}

#[test]
fn noise_events_do_not_resync_but_update_signal() {
    let mut m = Model::default();
    m.running.push(row("T-1", "running", 1, ""));
    assert!(!m.apply(&ev("lock", "T-1", 77, json!({}))));
    assert!(!m.apply(&ev("spawned", "T-1", 78, json!({}))));
    assert_eq!(m.running[0].signal, 78);
    assert!(m.apply(&ev("BLOCKED", "T-1", 80, json!({"detail": "q"}))));
}

#[tokio::test]
async fn enter_prefers_row_session_over_list_blocks() {
    let dir = tempfile::tempdir().unwrap(); // no live blocks: lookup would fail
    let fx = Fx { dir };
    let mut m = sample();
    m.running[0].window_id = Some("w1".into());
    m.running[0].session = Some("S-test".into());
    assert!(focus_selected(&m, 1, &fx.cli()).await);
    let sent = fs::read_to_string(fx.dir.path().join("sent.log")).unwrap();
    assert!(sent.contains("session.focus_window"), "{sent}");
}

fn view(id: i64, ticket: &str, kind: RunKind, state: RunState) -> RunView {
    RunView {
        id,
        project: "demo".into(),
        ticket: ticket.into(),
        kind,
        attempt: 1,
        state,
        exec: "local".into(),
        runtime: "claude".into(),
        persona: Some("coder".into()),
        model: None,
        launch_n: 1,
        window_id: None,
        block_id: None,
        waiting_reason: None,
        run_dir: "/r".into(),
        updated_at: 100,
        question: None,
        verdict: None,
        tokens: None,
        rex_session: None,
        checks: None,
        pr: None,
        merged: false,
        stalled: false,
        host: None,
        review_auto: false,
        badge: None,
        fail_kind: None,
    }
}

fn with_run(mut e: EventRow, id: i64) -> EventRow {
    e.run_id = Some(id);
    e
}

#[test]
fn real_order_state_changed_then_blocked_has_text() {
    let mut m = Model::default();
    let mut a = Alerts::new(Vec::<u8>::new());
    m.apply(&ev(
        "state_changed",
        "T-1",
        10,
        json!({"from":"running","to":"blocked","note":"which region?"}),
    ));
    a.sync(&m).unwrap();
    m.apply(&ev(
        "BLOCKED",
        "T-1",
        11,
        json!({"detail": "which region?"}),
    ));
    a.sync(&m).unwrap();
    let o = out(a);
    // the first alert already has the question; the identical BLOCKED does not repeat it
    assert_eq!(o.matches("\x1b]7501;").count(), 1, "{o:?}");
    assert!(o.contains("msg=d2hpY2ggcmVnaW9uPw"), "{o:?}");
}

#[test]
fn changed_text_resends_alert() {
    let mut m = Model::default();
    let mut a = Alerts::new(Vec::<u8>::new());
    m.apply(&ev("state_changed", "T-1", 10, json!({"to":"review"})));
    a.sync(&m).unwrap();
    m.apply(&ev("REVIEW_DONE", "T-1", 11, json!({"detail": "pass"})));
    a.sync(&m).unwrap();
    let o = out(a);
    assert_eq!(o.matches("\x1b]7501;").count(), 2, "{o:?}");
    assert!(
        o.contains("state=done") && o.contains("msg=cGFzcw"),
        "{o:?}"
    );
}

#[test]
fn work_and_review_run_on_one_ticket_stay_apart() {
    let mut m = Model::default();
    m.running.push({
        let mut r = row("T-1", "running", 1, "");
        r.run_id = 1;
        r
    });
    m.running.push({
        let mut r = row("T-1", "running", 1, "");
        r.run_id = 2;
        r.kind = RunKind::Review;
        r
    });
    m.apply(&with_run(
        ev("BLOCKED", "T-1", 5, json!({"detail": "q"})),
        2,
    ));
    assert_eq!(m.needs_you.len(), 1);
    assert_eq!(m.needs_you[0].run_id, 2);
    assert_eq!(m.running.len(), 1);
    assert_eq!(m.running[0].run_id, 1);
}

#[test]
fn needs_owner_on_running_run_survives_resync() {
    let mut m = Model::default();
    m.running.push({
        let mut r = row("T-1", "running", 1, "");
        r.run_id = 7;
        r
    });
    m.apply(&with_run(
        ev("NEEDS_OWNER", "T-1", 5, json!({"detail": "program_error"})),
        7,
    ));
    assert_eq!(m.needs_you.len(), 1);
    assert!(m.needs_you[0].owner);
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    // the store keeps the reason on the run: resync keeps the row, no clear
    let mut v = view(7, "T-1", RunKind::Work, RunState::Running);
    v.question = Some("program_error".into());
    m = Model::from_runs(&[v], &m);
    assert_eq!(m.needs_you.len(), 1);
    a.sync(&m).unwrap();
    // a later state change keeps it too
    m.apply(&with_run(
        ev("state_changed", "T-1", 6, json!({"to":"running"})),
        7,
    ));
    assert_eq!(m.needs_you.len(), 1);
    a.sync(&m).unwrap();
    // reason cleared in the store: now it leaves
    m = Model::from_runs(&[view(7, "T-1", RunKind::Work, RunState::Running)], &m);
    assert!(m.needs_you.is_empty());
    a.sync(&m).unwrap();
    let o = out(a);
    assert_eq!(o.matches("state=blocked").count(), 1, "{o:?}");
    assert_eq!(o.matches("state=clear").count(), 1, "{o:?}");
    assert!(!o.contains("kind="), "{o:?}");
}

#[test]
fn similar_project_names_get_different_ids() {
    let mut a = Row::new("demo", "T-1");
    a.state = "blocked".into();
    let mut b = Row::new("demo-wt", "T-1");
    b.state = "blocked".into();
    let (ia, ib) = (record_for_row(&a).id, record_for_row(&b).id);
    assert_ne!(ia, ib);
    assert!(ia.len() <= 32 + 6 && ia.starts_with("fleet/"));
}

#[test]
fn stale_resync_does_not_undo_a_blocked_event() {
    let mut m = Model::default();
    let mut v = view(1, "T-1", RunKind::Work, RunState::Running);
    v.updated_at = 1;
    m = Model::from_runs(std::slice::from_ref(&v), &m);
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    // resync starts here (snapshot: T-1 running); BLOCKED lands while ls is in flight
    let blocked = with_run(
        ev("BLOCKED", "T-1", 50, json!({"detail": "which region?"})),
        1,
    );
    m.apply(&blocked);
    a.sync(&m).unwrap();
    // the stale ls result arrives, replayed with the pending event
    let fresh = Model::from_runs(&[v], &m);
    assert!(fresh.needs_you.is_empty());
    m = Model::merge_resync(fresh, &[blocked]);
    a.sync(&m).unwrap();
    assert_eq!(m.needs_you.len(), 1);
    let o = out(a);
    assert_eq!(o.matches("state=blocked").count(), 1, "{o:?}");
    assert_eq!(o.matches("state=clear").count(), 0, "{o:?}");
}

#[test]
fn question_beats_owner_flag_and_flag_ends_on_state_change() {
    let mut m = Model::default();
    m.apply(&with_run(
        ev("NEEDS_OWNER", "T-1", 1, json!({"detail": "program_error"})),
        3,
    ));
    assert!(m.needs_you[0].owner);
    m.apply(&with_run(
        ev("BLOCKED", "T-1", 2, json!({"detail": "which region?"})),
        3,
    ));
    assert_eq!(record_for_row(&m.needs_you[0]).kind, Some("question"));
    m.apply(&with_run(
        ev(
            "state_changed",
            "T-1",
            3,
            json!({"from":"blocked","to":"running"}),
        ),
        3,
    ));
    assert!(
        m.needs_you.is_empty(),
        "owner flag should end when leaving blocked"
    );
}

#[test]
fn run_id_is_adopted_by_idless_row() {
    let mut m = Model::default();
    m.apply(&ev("BLOCKED", "T-1", 1, json!({"detail": "q"})));
    assert_eq!(m.needs_you[0].run_id, 0);
    m.apply(&with_run(
        ev("BLOCKED", "T-1", 2, json!({"detail": "q2"})),
        9,
    ));
    assert_eq!(m.needs_you.len(), 1);
    assert_eq!(m.needs_you[0].run_id, 9);
}

#[test]
fn checks_column_from_view() {
    let mut v = view(1, "T-1", RunKind::Work, RunState::Running);
    let mut m = Model::from_runs(std::slice::from_ref(&v), &Model::default());
    assert_eq!(m.running[0].checks, "-");
    for (state, want) in [("pending", "pend"), ("red", "red"), ("green", "green")] {
        v.checks = Some(state.into());
        m = Model::from_runs(std::slice::from_ref(&v), &Model::default());
        assert_eq!(m.running[0].checks, want);
    }
    v.merged = true;
    m = Model::from_runs(std::slice::from_ref(&v), &Model::default());
    assert_eq!(m.running[0].checks, "merged");
    let text = draw(&m, 0);
    assert!(text.contains("merged"), "{text}");
}

#[test]
fn auto_review_without_verdict_is_running_and_silent() {
    let mut m = Model {
        auto_review: true,
        ..Model::default()
    };
    let mut a = Alerts::new(Vec::<u8>::new());
    m.apply(&ev("state_changed", "T-1", 10, json!({"to":"review"})));
    a.sync(&m).unwrap();
    assert!(m.needs_you.is_empty());
    assert_eq!(m.running.len(), 1);
    // the verdict lands: one alert, row moves to NEEDS YOU
    m.apply(&ev("REVIEW_DONE", "T-1", 11, json!({"detail": "pass"})));
    a.sync(&m).unwrap();
    let o = out(a);
    assert_eq!(o.matches("\x1b]7501;").count(), 1, "{o:?}");
    assert_eq!(m.needs_you.len(), 1);
}

#[test]
fn resync_keeps_pending_review_running() {
    let m = Model {
        auto_review: true,
        ..Model::default()
    };
    let mut v = view(1, "T-1", RunKind::Work, RunState::Review);
    v.review_auto = true;
    let m = Model::from_runs(std::slice::from_ref(&v), &m);
    assert!(m.needs_you.is_empty() && m.running.len() == 1);
    let mut done = v;
    done.verdict = Some(fleet_orchestrator::store::Verdict::Pass);
    let m = Model::from_runs(&[done], &m);
    assert_eq!(m.needs_you.len(), 1);
}

#[test]
fn needs_you_rows_show_checks_and_tokens() {
    let mut m = Model::default();
    let mut r = row("T-1", "review", 900, "pass");
    r.checks = "green".into();
    r.tokens = "12.3k".into();
    m.needs_you.push(r);
    m.now = 1000;
    let s = draw(&m, 0);
    assert!(s.contains("green 12.3k"), "{s}");
}

#[test]
fn dash_peek_text_is_redacted() {
    let screen = "ok\n\n  \nexport TOKEN=ghp_abcdefghijklmnopqrstuvwxyz0123456789\nlast";
    let out = fleet_orchestrator::ops::tail_redacted(screen, 40);
    assert!(!out.contains("ghp_abcdefghij"), "{out}");
    assert!(out.starts_with("ok\n"), "{out}");
}

#[test]
fn dash_shows_remote_tag_and_stall() {
    let mut v = view(1, "T-1", RunKind::Work, RunState::Running);
    v.exec = "remote".into();
    v.host = Some("vm".into());
    v.stalled = true;
    let m = Model::from_runs(&[v], &Model::default());
    // a stalled run needs the owner
    assert_eq!(m.needs_you.len(), 1);
    let s = draw(&m, 0);
    assert!(s.contains("remote:vm"), "{s}");
    assert!(s.contains("running STALL"), "{s}");
    assert!(s.contains("stalled"), "{s}");
    // a healthy remote run stays in RUNNING with the tag
    let mut v = view(2, "T-2", RunKind::Work, RunState::Running);
    v.exec = "remote".into();
    v.host = Some("vm".into());
    let m = Model::from_runs(&[v], &Model::default());
    assert_eq!(m.running.len(), 1);
    assert!(draw(&m, 0).contains("remote:vm"));
}

#[test]
fn dash_needs_you_has_relaunch_cap_and_failover_end() {
    for (kind, want) in [
        ("relaunch_cap", "relaunch cap reached"),
        ("failover_end", "failover chain exhausted"),
    ] {
        let mut v = view(1, "T-1", RunKind::Work, RunState::Failed);
        v.fail_kind = Some(kind.into());
        let m = Model::from_runs(&[v], &Model::default());
        assert_eq!(m.needs_you.len(), 1, "{kind}");
        assert_eq!(m.needs_you[0].text, want);
    }
    // a plain dead-worker failure is the liveness pass's to relaunch, not the owner's
    let mut v = view(1, "T-1", RunKind::Work, RunState::Failed);
    v.fail_kind = Some("process_exited".into());
    assert!(
        Model::from_runs(&[v], &Model::default())
            .needs_you
            .is_empty()
    );
}

#[test]
fn dash_review_auto_per_project() {
    let mut manual = view(1, "T-1", RunKind::Work, RunState::Review);
    manual.review_auto = false;
    let mut auto = view(2, "T-2", RunKind::Work, RunState::Review);
    auto.project = "side".into();
    auto.review_auto = true;
    // the global default says auto, the project of T-1 says manual
    let old = Model {
        auto_review: true,
        ..Model::default()
    };
    let mut live = view(3, "T-3", RunKind::Work, RunState::Running);
    live.review_auto = false;
    let m = Model::from_runs(&[manual, auto, live], &old);
    assert_eq!(m.needs_you.len(), 1);
    assert_eq!(m.needs_you[0].ticket, "T-1");
    assert_eq!(m.needs_you[0].text, "review: manual");
    assert_eq!(m.running.len(), 2);
    // a live state change keeps each project's own setting: T-2 (auto) stays out of NEEDS YOU,
    // T-3 (demo, manual) enters it although the global default says auto
    let mut m = m;
    m.apply(&ev("state_changed", "T-3", 5, json!({"to":"review"})));
    assert!(m.needs_you.iter().any(|r| r.ticket == "T-3"));
    assert!(m.needs_you.iter().all(|r| r.ticket != "T-2"));
}

#[test]
fn dash_header_shows_hosts_and_battery_warning() {
    use fleet_orchestrator::capacity::HostCapacity;
    let mut m = sample();
    m.hosts = vec![HostCapacity {
        name: "vm".into(),
        state: "up".into(),
        runs: 1,
        max_runs: 2,
        free_gb: Some(30.0),
        disk_free_gb: Some(150.0),
    }];
    m.capacity.battery_warn = Some("on battery, 18% left".into());
    let s = draw(&m, 0);
    assert!(s.contains("host vm: runs 1/2"), "{s}");
    assert!(s.contains("on battery, 18% left"), "{s}");
}

#[test]
fn blocked_to_running_keeps_owner_flag() {
    let mut m = Model::default();
    m.running.push({
        let mut r = row("T-1", "running", 1, "");
        r.run_id = 7;
        r
    });
    m.apply(&with_run(
        ev("NEEDS_OWNER", "T-1", 2, json!({"detail": "program_error"})),
        7,
    ));
    // the worker asks a question, gets an answer, goes back to work
    m.apply(&with_run(
        ev("BLOCKED", "T-1", 3, json!({"detail": "q?"})),
        7,
    ));
    m.apply(&with_run(
        ev(
            "state_changed",
            "T-1",
            4,
            json!({"from":"blocked","to":"running"}),
        ),
        7,
    ));
    assert_eq!(
        m.needs_you.len(),
        1,
        "the flag raised while running survives"
    );
    assert!(m.needs_you[0].owner);
}

#[test]
fn textless_state_changed_then_blocked_leaves_one_row() {
    let mut m = Model::default();
    m.apply(&with_run(
        ev("state_changed", "T-1", 1, json!({"to":"blocked"})),
        4,
    ));
    m.apply(&with_run(
        ev("BLOCKED", "T-1", 2, json!({"detail": "which region?"})),
        4,
    ));
    assert_eq!(m.needs_you.len(), 1);
    assert_eq!(m.needs_you[0].text, "which region?");
}
