use std::fs;
use std::path::{Path, PathBuf};

use fleet_orchestrator::capacity::Capacity;
use fleet_orchestrator::dash::{
    Alerts, Handled, HostsUi, Model, OscRecord, ReviewCall, ReviewInput, ReviewRow, Row, SelKey,
    closed_windows, focus_selected, handle_line, handle_review_key, osc7501, record_for_row,
    render, render_hosts, run_loop,
};
use fleet_orchestrator::hosts::HostView;
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::ReviewItemView;
use fleet_orchestrator::protocol::RunView;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::EventRow;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::crossterm::event::KeyCode;
use serde_json::json;
use std::cell::RefCell;
use std::sync::Arc;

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
        fyi: 0,
        workers: Vec::new(),
        scope: Default::default(),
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
        manager: None,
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
        manager: None,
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
        parked: false,
        host: None,
        placed_on: None,
        host_state: None,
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
        ..Default::default()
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

fn item(id: i64, ticket: &str, state: &str, created: i64) -> ReviewItemView {
    ReviewItemView {
        manager: None,
        id,
        project: "demo".into(),
        ticket: ticket.into(),
        kind: "pr".into(),
        url: format!("https://example.test/pr/{id}"),
        title: format!("title {id}"),
        note: String::new(),
        state: state.into(),
        review_note: String::new(),
        reason: String::new(),
        created_at: created,
        updated_at: created,
    }
}

fn key(
    m: &Model,
    sel: usize,
    c: KeyCode,
    input: &mut ReviewInput,
    opened: &RefCell<Vec<String>>,
) -> Handled {
    handle_review_key(m, sel, c, input, &|u| {
        opened.borrow_mut().push(u.into());
        true
    })
}

fn set(op: &'static str, r: Option<&str>, n: Option<&str>) -> Handled {
    Handled::Set(ReviewCall {
        op,
        reference: r.map(Into::into),
        note: n.map(Into::into),
    })
}

fn review_model() -> Model {
    let mut m = sample();
    m.set_review(&[
        item(7, "T-9", "pending", 800),
        item(8, "T-10", "changes", 950),
        item(9, "T-11", "fyi", 700),
    ]);
    m
}

#[test]
fn pending_items_in_needs_you() {
    let s = draw(&review_model(), 0);
    assert!(s.contains("NEEDS YOU (3)"), "{s}");
    assert!(s.contains("#7 T-9 pr title 7"), "{s}");
    assert!(s.contains("#8 T-10 pr title 8"), "{s}");
    assert!(!s.contains("T-11"), "{s}");
    // the run row first, then the review items by age
    let (a, b, c) = (
        s.find("T-1 ").unwrap(),
        s.find("#7").unwrap(),
        s.find("#8").unwrap(),
    );
    assert!(a < b && b < c, "{s}");
    assert!(s.contains("3m"), "{s}");
}

#[test]
fn fyi_count_line() {
    let s = draw(&review_model(), 0);
    let lines: Vec<&str> = s.lines().collect();
    assert!(lines[0].contains("NEEDS YOU"), "{s}");
    assert!(lines[1].contains("FYI 1"), "{s}");
    assert!(!draw(&sample(), 0).contains("FYI"));
}

#[test]
fn d_marks_done() {
    let m = review_model();
    let (opened, mut input) = (RefCell::default(), ReviewInput::default());
    // slot 0 is the FYI line, 1 is T-1, 2 is #7
    assert_eq!(
        key(&m, 2, KeyCode::Char('d'), &mut input, &opened),
        set("done", Some("#7"), None)
    );
    // a run row is not ours
    assert_eq!(
        key(&m, 1, KeyCode::Char('d'), &mut input, &opened),
        Handled::No
    );
}

#[test]
fn c_prompts_and_sends_note() {
    let m = review_model();
    let (opened, mut input) = (RefCell::default(), ReviewInput::default());
    key(&m, 2, KeyCode::Char('c'), &mut input, &opened);
    assert!(input.prompt.is_some());
    // empty note: the prompt stays open
    assert_eq!(
        key(&m, 2, KeyCode::Enter, &mut input, &opened),
        Handled::Yes
    );
    assert!(input.prompt.is_some());
    // while prompting, `d` is text, not done
    for c in "fix d".chars() {
        assert_eq!(
            key(&m, 2, KeyCode::Char(c), &mut input, &opened),
            Handled::Yes
        );
    }
    assert_eq!(
        key(&m, 2, KeyCode::Enter, &mut input, &opened),
        set("changes", Some("#7"), Some("fix d"))
    );
    assert!(input.prompt.is_none());
}

#[test]
fn esc_cancels_prompt() {
    let m = review_model();
    let (opened, mut input) = (RefCell::default(), ReviewInput::default());
    key(&m, 2, KeyCode::Char('c'), &mut input, &opened);
    key(&m, 2, KeyCode::Char('x'), &mut input, &opened);
    assert_eq!(key(&m, 2, KeyCode::Esc, &mut input, &opened), Handled::Yes);
    assert!(input.prompt.is_none());
}

#[test]
fn o_opens_url() {
    let m = review_model();
    let (opened, mut input) = (RefCell::default(), ReviewInput::default());
    key(&m, 2, KeyCode::Char('o'), &mut input, &opened);
    assert_eq!(opened.borrow().as_slice(), ["https://example.test/pr/7"]);
}

#[test]
fn shift_s_on_fyi_line_seen_all() {
    let m = review_model();
    let (opened, mut input) = (RefCell::default(), ReviewInput::default());
    assert_eq!(
        key(&m, 0, KeyCode::Char('S'), &mut input, &opened),
        set("seen_all", None, None)
    );
    assert_eq!(
        key(&m, 2, KeyCode::Char('S'), &mut input, &opened),
        set("seen", Some("#7"), None)
    );
}

#[test]
fn review_events_schedule_a_resync_and_close_clears() {
    for kind in ["review_added", "review_changed"] {
        let mut m = sample();
        let mut a = Alerts::new(Vec::new());
        m.set_review(&[item(7, "T-9", "pending", 800)]);
        a.sync(&m).unwrap();
        let mut e = ev(kind, "T-9", 1000, json!({"detail": "x"}));
        e.ticket = None;
        e.judgment = false;
        let line = json!({"jsonrpc":"2.0","method":"event","params":e}).to_string();
        assert!(handle_line(&line, &mut m, &mut a, None), "{kind}");
        // the resync finds the item closed from outside
        m.set_review(&[]);
        a.sync(&m).unwrap();
        let out = String::from_utf8(a.into_inner()).unwrap();
        assert_eq!(
            out.matches("state=clear:id=fleet/review-7").count(),
            1,
            "{out:?}"
        );
    }
}

#[test]
fn selection_follows_identity_when_fyi_line_appears() {
    let mut m = sample();
    m.set_review(&[item(7, "T-9", "pending", 800)]);
    let key = m.sel_key(1).unwrap();
    assert_eq!(key, SelKey::Review(7));
    m.set_review(&[item(7, "T-9", "pending", 800), item(9, "T-11", "fyi", 700)]);
    assert_eq!(m.index_of(&key), Some(2));
    m.set_review(&[]);
    assert_eq!(m.index_of(&key), None);
}

#[test]
fn osc_done_then_clear_once() {
    let mut m = sample();
    let mut a = Alerts::new(Vec::new());
    m.set_review(&[item(7, "T-9", "pending", 800)]);
    a.sync(&m).unwrap();
    a.sync(&m).unwrap();
    m.set_review(&[item(7, "T-9", "done", 800)]);
    a.sync(&m).unwrap();
    a.sync(&m).unwrap();
    let out = String::from_utf8(a.into_inner()).unwrap();
    let done = "\x1b]7501;state=done:id=fleet/review-7:app=fleet";
    assert_eq!(out.matches(done).count(), 1, "{out:?}");
    let clear = "\x1b]7501;state=clear:id=fleet/review-7:app=fleet";
    assert_eq!(out.matches(clear).count(), 1, "{out:?}");
    assert!(out.find(done) < out.find(clear));
}

// ---- Task 21: palette, say, relaunch, close, filter, outcomes ----

use fleet_orchestrator::dash::{
    Keyed, RunCall, Ui, call_footer, handle_key, outcome_stats, palette_items, render_outcomes,
    render_ui,
};
use fleet_orchestrator::protocol::{OutcomeView, RunRef};
use fleet_orchestrator::store::Verdict;

/// A model whose rows carry run ids, so run keys apply: T-1 blocked (sel 0), T-2, T-3.
fn run_model() -> Model {
    let mut m = sample();
    for (i, r) in m
        .needs_you
        .iter_mut()
        .chain(m.running.iter_mut())
        .chain(m.queue.iter_mut())
        .enumerate()
    {
        r.run_id = i as i64 + 1;
    }
    m
}

fn run_ref_of(ticket: &str) -> RunRef {
    RunRef {
        project: "demo".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
    }
}

fn press(m: &Model, sel: usize, code: KeyCode, ui: &mut Ui, ri: &mut ReviewInput) -> Keyed {
    handle_key(m, sel, code, ui, ri, &|_| true)
}

fn type_str(m: &Model, sel: usize, s: &str, ui: &mut Ui, ri: &mut ReviewInput) {
    for c in s.chars() {
        assert_eq!(press(m, sel, KeyCode::Char(c), ui, ri), Keyed::Yes, "{c}");
    }
}

#[test]
fn palette_lists_run_actions() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    assert_eq!(
        press(&m, 0, KeyCode::Char(':'), &mut ui, &mut ri),
        Keyed::Yes
    );
    assert!(ui.palette.is_some());
    let ids: Vec<_> = palette_items(&m, 0, "").iter().map(|a| a.id).collect();
    for want in ["focus", "peek", "say", "relaunch", "close"] {
        assert!(ids.contains(&want), "{ids:?}");
    }
    assert!(!ids.contains(&"review-done"), "{ids:?}");
    // actions that need no row do nothing here and are not listed
    assert!(
        !ids.contains(&"dashboard") && !ids.contains(&"needs-you"),
        "{ids:?}"
    );
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| render_ui(f, &m, 0, &ui)).unwrap();
    let s: String = t
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|c| c.symbol())
        .collect();
    assert!(s.contains("close with verdict"), "{s}");
    // ctrl+p opens it too, esc closes
    press(&m, 0, KeyCode::Esc, &mut ui, &mut ri);
    assert!(ui.palette.is_none());
    press(&m, 0, fleet_orchestrator::dash::CTRL_P, &mut ui, &mut ri);
    assert!(ui.palette.is_some());
}

#[test]
fn palette_filter_narrows() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 0, KeyCode::Char(':'), &mut ui, &mut ri);
    type_str(&m, 0, "rel", &mut ui, &mut ri);
    let ids: Vec<_> = palette_items(&m, 0, &ui.palette.as_ref().unwrap().filter)
        .iter()
        .map(|a| a.id)
        .collect();
    assert_eq!(ids, ["relaunch"]);
    // enter runs it: the y/n confirm opens
    assert_eq!(press(&m, 0, KeyCode::Enter, &mut ui, &mut ri), Keyed::Yes);
    assert!(ui.palette.is_none());
    assert_eq!(ui.confirm, Some((run_ref_of("T-1"), true)));
}

#[test]
fn palette_runs_peek() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 0, KeyCode::Char(':'), &mut ui, &mut ri);
    type_str(&m, 0, "peek", &mut ui, &mut ri);
    assert_eq!(
        press(&m, 0, KeyCode::Enter, &mut ui, &mut ri),
        Keyed::Run(RunCall::Peek)
    );
    // a review row gets the review actions, not the run ones
    let mut r = run_model();
    r.set_review(&[item(7, "T-9", "pending", 800)]);
    let ids: Vec<_> = palette_items(&r, 1, "").iter().map(|a| a.id).collect();
    assert!(
        ids.contains(&"review-done") && !ids.contains(&"peek"),
        "{ids:?}"
    );
    press(&r, 1, KeyCode::Char(':'), &mut ui, &mut ri);
    type_str(&r, 1, "review: done", &mut ui, &mut ri);
    match press(&r, 1, KeyCode::Enter, &mut ui, &mut ri) {
        Keyed::Review(c) => assert_eq!((c.op, c.reference.as_deref()), ("done", Some("#7"))),
        k => panic!("{k:?}"),
    }
}

#[test]
fn s_prompts_and_says() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    assert_eq!(
        press(&m, 1, KeyCode::Char('s'), &mut ui, &mut ri),
        Keyed::Yes
    );
    // an empty message keeps the prompt open
    assert_eq!(press(&m, 1, KeyCode::Enter, &mut ui, &mut ri), Keyed::Yes);
    assert!(ui.say.is_some());
    // while prompting, keys are text, not commands
    type_str(&m, 1, "go on x", &mut ui, &mut ri);
    assert_eq!(
        press(&m, 1, KeyCode::Enter, &mut ui, &mut ri),
        Keyed::Run(RunCall::Say {
            run: run_ref_of("T-2"),
            text: "go on x".into()
        })
    );
    assert!(ui.say.is_none());
    // esc cancels
    press(&m, 1, KeyCode::Char('s'), &mut ui, &mut ri);
    assert_eq!(press(&m, 1, KeyCode::Esc, &mut ui, &mut ri), Keyed::Yes);
    assert!(ui.say.is_none());
    // no run under the selection: not ours
    let mut r = run_model();
    r.set_review(&[item(7, "T-9", "pending", 800)]);
    assert_eq!(
        press(&r, 1, KeyCode::Char('s'), &mut ui, &mut ri),
        Keyed::No
    );
}

#[test]
fn r_confirms_relaunch() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 1, KeyCode::Char('r'), &mut ui, &mut ri);
    assert_eq!(
        press(&m, 1, KeyCode::Char('y'), &mut ui, &mut ri),
        Keyed::Run(RunCall::Relaunch {
            run: run_ref_of("T-2"),
            replace: true
        })
    );
    // n cancels, nothing sent
    press(&m, 1, KeyCode::Char('r'), &mut ui, &mut ri);
    assert_eq!(
        press(&m, 1, KeyCode::Char('n'), &mut ui, &mut ri),
        Keyed::Yes
    );
    assert!(ui.confirm.is_none());
}

#[test]
fn x_picks_verdict_and_closes() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 2, KeyCode::Char('x'), &mut ui, &mut ri);
    assert_eq!(
        press(&m, 2, KeyCode::Char('f'), &mut ui, &mut ri),
        Keyed::Run(RunCall::Close {
            run: run_ref_of("T-3"),
            verdict: Verdict::Fail
        })
    );
    // arrows then enter
    press(&m, 2, KeyCode::Char('x'), &mut ui, &mut ri);
    press(&m, 2, KeyCode::Down, &mut ui, &mut ri);
    press(&m, 2, KeyCode::Down, &mut ui, &mut ri);
    assert_eq!(
        press(&m, 2, KeyCode::Enter, &mut ui, &mut ri),
        Keyed::Run(RunCall::Close {
            run: run_ref_of("T-3"),
            verdict: Verdict::Abandoned
        })
    );
    // esc closes the picker without a call
    press(&m, 2, KeyCode::Char('x'), &mut ui, &mut ri);
    assert_eq!(press(&m, 2, KeyCode::Esc, &mut ui, &mut ri), Keyed::Yes);
    assert!(ui.verdict.is_none());
}

#[test]
fn slash_filters_rows() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 0, KeyCode::Char('/'), &mut ui, &mut ri);
    type_str(&m, 0, "t-3", &mut ui, &mut ri);
    press(&m, 0, KeyCode::Enter, &mut ui, &mut ri);
    assert!(!ui.filtering);
    let v = m.filtered(&ui.filter);
    let s = draw(&v, 0);
    assert!(
        s.contains("T-3") && !s.contains("T-2") && !s.contains("T-1 "),
        "{s}"
    );
    assert_eq!(v.len(), 1);
    // project substring matches every row; a miss shows none
    assert_eq!(m.filtered("dem").len(), m.len());
    assert_eq!(m.filtered("zzz").len(), 0);
    // esc while typing clears the filter
    press(&m, 0, KeyCode::Char('/'), &mut ui, &mut ri);
    press(&m, 0, KeyCode::Esc, &mut ui, &mut ri);
    assert!(ui.filter.is_empty());
}

fn outc(ticket: &str, verdict: Option<Verdict>, dur: i64) -> OutcomeView {
    OutcomeView {
        ticket: ticket.into(),
        project: "demo".into(),
        persona: Some("coder".into()),
        model: Some("m1".into()),
        verdict,
        duration_s: dur,
        closed: 1000,
    }
}

#[test]
fn tab_shows_outcomes_and_stats() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    assert_eq!(
        press(&m, 0, KeyCode::Tab, &mut ui, &mut ri),
        Keyed::Outcomes(true)
    );
    assert!(ui.outcomes);
    // run keys do nothing in the outcomes view
    assert_eq!(
        press(&m, 0, KeyCode::Char('s'), &mut ui, &mut ri),
        Keyed::Yes
    );
    assert!(ui.say.is_none());
    let list = vec![
        outc("T-1", Some(Verdict::Pass), 60),
        outc("T-2", Some(Verdict::Pass), 600),
        outc("T-3", Some(Verdict::Fail), 120),
        outc("T-4", None, 300),
    ];
    let st = outcome_stats(&list);
    assert_eq!(st.total, 4);
    assert_eq!(st.by_verdict["pass"], 2);
    assert_eq!(st.by_verdict["fail"], 1);
    assert_eq!(st.median_s, 210);
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| render_outcomes(f, &list, None)).unwrap();
    let s: String = t
        .backend()
        .buffer()
        .content()
        .chunks(100)
        .map(|r| r.iter().map(|c| c.symbol()).collect::<String>() + "\n")
        .collect();
    assert!(s.contains("OUTCOMES (4)"), "{s}");
    assert!(s.contains("pass 2") && s.contains("fail 1"), "{s}");
    assert!(s.contains("median 3m"), "{s}");
    assert!(
        s.contains("T-3") && s.contains("coder") && s.contains("m1"),
        "{s}"
    );
    // tab goes back
    assert_eq!(
        press(&m, 0, KeyCode::Tab, &mut ui, &mut ri),
        Keyed::Outcomes(false)
    );
    assert!(!ui.outcomes);
}

fn bottom_line(m: &Model, ui: &Ui) -> String {
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| render_ui(f, m, 0, ui)).unwrap();
    t.backend()
        .buffer()
        .content()
        .chunks(100)
        .last()
        .unwrap()
        .iter()
        .map(|c| c.symbol())
        .collect()
}

#[test]
fn relaunch_confirm_depends_on_liveness() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    // running row: the confirm says it replaces the worker and sends replace
    press(&m, 1, KeyCode::Char('r'), &mut ui, &mut ri);
    assert!(bottom_line(&m, &ui).contains("replaces the live worker (y/n)"));
    // queued row: plain confirm, no replace
    press(&m, 1, KeyCode::Esc, &mut ui, &mut ri);
    press(&m, 3, KeyCode::Char('r'), &mut ui, &mut ri);
    let b = bottom_line(&m, &ui);
    assert!(
        b.contains("relaunch T-4? (y/n)") && !b.contains("replaces"),
        "{b}"
    );
    assert_eq!(
        press(&m, 3, KeyCode::Char('y'), &mut ui, &mut ri),
        Keyed::Run(RunCall::Relaunch {
            run: run_ref_of("T-4"),
            replace: false
        })
    );
}

#[test]
fn run_call_reply_reaches_the_footer() {
    let busy = call_footer("say", &Ok(Some("busy: message saved to inbox".into())));
    assert_eq!(busy.as_deref(), Some("say: busy: message saved to inbox"));
    let err = call_footer("relaunch", &Err("T-2 is running".into()));
    assert_eq!(err.as_deref(), Some("relaunch: T-2 is running"));
    assert_eq!(call_footer("close", &Ok(None)), None);
    let m = run_model();
    let ui = Ui {
        flash: busy,
        ..Ui::default()
    };
    assert!(bottom_line(&m, &ui).contains("say: busy: message saved to inbox"));
}

#[test]
fn outcomes_error_is_shown_in_the_tab_view() {
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| render_outcomes(f, &[], Some("unknown method")))
        .unwrap();
    let s: String = t
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|c| c.symbol())
        .collect();
    assert!(
        s.contains("outcomes: unknown method") && !s.contains("none"),
        "{s}"
    );
}

#[test]
fn esc_clears_a_kept_filter_before_quitting() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 0, KeyCode::Char('/'), &mut ui, &mut ri);
    type_str(&m, 0, "t-3", &mut ui, &mut ri);
    press(&m, 0, KeyCode::Enter, &mut ui, &mut ri);
    assert_eq!(press(&m, 0, KeyCode::Esc, &mut ui, &mut ri), Keyed::Yes);
    assert!(ui.filter.is_empty());
    assert_eq!(press(&m, 0, KeyCode::Esc, &mut ui, &mut ri), Keyed::No);
}

#[test]
fn control_chars_never_enter_text_and_ctrl_chords_are_inert() {
    use ratatui::crossterm::event::{KeyEvent, KeyModifiers};
    let ctrl = |c| {
        fleet_orchestrator::dash::key_code(&KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL))
    };
    assert_eq!(ctrl('p'), fleet_orchestrator::dash::CTRL_P);
    assert_eq!(ctrl('s'), KeyCode::Null);
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    assert_eq!(press(&m, 0, KeyCode::Null, &mut ui, &mut ri), Keyed::No);
    press(&m, 1, KeyCode::Char('s'), &mut ui, &mut ri);
    press(&m, 1, fleet_orchestrator::dash::CTRL_P, &mut ui, &mut ri);
    assert_eq!(ui.say.as_ref().unwrap().text, "");
}

#[test]
fn palette_keeps_the_row_it_opened_on() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 2, KeyCode::Char(':'), &mut ui, &mut ri);
    // a resync moved the row: T-3 is now at index 0, and the selection index points elsewhere
    let mut moved = run_model();
    moved.running.retain(|r| r.ticket == "T-3");
    type_str(&moved, 0, "close", &mut ui, &mut ri);
    press(&moved, 0, KeyCode::Enter, &mut ui, &mut ri);
    assert_eq!(ui.verdict.as_ref().unwrap().0, run_ref_of("T-3"));
    // when the row is gone the palette just closes
    press(&m, 2, KeyCode::Esc, &mut ui, &mut ri);
    ui.verdict = None;
    press(&m, 2, KeyCode::Char(':'), &mut ui, &mut ri);
    let mut gone = run_model();
    gone.running.retain(|r| r.ticket != "T-3");
    assert_eq!(
        press(&gone, 2, KeyCode::Enter, &mut ui, &mut ri),
        Keyed::Yes
    );
    assert!(ui.palette.is_none() && ui.verdict.is_none());
}

#[test]
fn outcomes_params_limit_defaults() {
    let p: fleet_orchestrator::protocol::OutcomesParams =
        serde_json::from_value(json!({"project": "demo"})).unwrap();
    assert_eq!(p.limit, 50);
}

fn review_row(url: &str) -> Row {
    let mut r = Row::new("demo", "T-9");
    r.state = "pending".into();
    r.review = Some(ReviewRow {
        id: 4,
        url: url.into(),
        kind: "decision".into(),
        state: "pending".into(),
    });
    r
}

/// Enter on `row`: the handler result, the footer flash and the opened URLs.
fn press_enter(row: Row) -> (Keyed, Option<String>, Vec<String>) {
    let m = Model {
        needs_you: vec![row],
        ..Model::default()
    };
    let opened = RefCell::new(Vec::new());
    let mut ui = Ui::default();
    let k = handle_key(
        &m,
        0,
        KeyCode::Enter,
        &mut ui,
        &mut ReviewInput::default(),
        &|u| {
            opened.borrow_mut().push(u.to_string());
            true
        },
    );
    (k, ui.flash, opened.into_inner())
}

#[test]
fn enter_opens_review_item_url() {
    let (k, flash, opened) = press_enter(review_row("https://example.com/pr/1"));
    assert_eq!(k, Keyed::Yes);
    assert_eq!(flash, None);
    assert_eq!(opened, ["https://example.com/pr/1"]);
}

#[test]
fn enter_with_nothing_to_focus_flashes_a_hint() {
    let (k, flash, opened) = press_enter(review_row(""));
    assert_eq!(k, Keyed::Yes);
    assert_eq!(
        flash.as_deref(),
        Some("review item: o open, d done, S seen, c changes")
    );
    assert!(opened.is_empty());

    let (k, flash, _) = press_enter(row("T-1", "running", 1, ""));
    assert_eq!(k, Keyed::Yes);
    assert_eq!(flash.as_deref(), Some("no tab for this run"));

    // a run with a tab still falls through to the focus action
    let mut r = row("T-1", "running", 1, "");
    r.window_id = Some("w1".into());
    let (k, flash, _) = press_enter(r);
    assert_eq!(k, Keyed::No);
    assert_eq!(flash, None);
}

#[test]
fn footer_follows_the_selected_row() {
    let mut m = sample();
    m.needs_you = vec![review_row("")];
    let s = draw(&m, 0);
    assert!(s.contains("o open  d done  S seen  c changes"), "{s}");
    assert!(!s.contains("enter jump"), "{s}");
    let s = draw(&m, 1);
    assert!(s.contains("enter jump"), "{s}");
    assert!(!s.contains("o open  d done  S seen  c changes"), "{s}");
}

#[test]
fn palette_focus_flashes_the_same_hint_as_enter() {
    let mut run = row("T-1", "running", 1, "");
    run.run_id = 1;
    let m = Model {
        running: vec![run],
        ..Model::default()
    };
    let mut ui = Ui::default();
    let mut review = ReviewInput::default();
    let mut press = |code| handle_key(&m, 0, code, &mut ui, &mut review, &|_| true);
    press(KeyCode::Char(':'));
    for c in "focus".chars() {
        press(KeyCode::Char(c));
    }
    assert_eq!(press(KeyCode::Enter), Keyed::Yes);
    assert_eq!(ui.flash.as_deref(), Some("no tab for this run"));
}

#[test]
fn blocked_and_failed_runs_come_before_old_review_items() {
    let mut m = Model::default();
    m.set_review(&[item(7, "T-9", "pending", 10)]);
    m.apply(&ev("BLOCKED", "T-1", 900, json!({"detail": "b"})));
    m.apply(&ev("NEEDS_OWNER", "T-2", 950, json!({"detail": "f"})));
    let order: Vec<_> = m.needs_you.iter().map(|r| r.ticket.as_str()).collect();
    assert_eq!(order, ["T-1", "T-2", "T-9"]);
    // a later review.ls keeps the order
    m.set_review(&[item(7, "T-9", "pending", 10)]);
    let order: Vec<_> = m.needs_you.iter().map(|r| r.ticket.as_str()).collect();
    assert_eq!(order, ["T-1", "T-2", "T-9"]);
}

#[test]
fn rows_without_a_tab_are_marked() {
    let mut tabbed = row("T-5", "running", 950, "");
    tabbed.window_id = Some("w1".into());
    let mut m = sample();
    m.running.push(tabbed);
    m.set_review(&[item(7, "T-9", "pending", 800)]);
    let s = draw(&m, 0);
    let line = |t: &str| s.lines().find(|l| l.contains(t)).unwrap().to_owned();
    for t in ["T-1 ", "T-2 ", "T-4 "] {
        assert!(line(t).contains("[no tab]"), "{s}");
    }
    // a review item has no tab to miss: enter opens its URL
    for t in ["#7 T-9", "T-5 "] {
        assert!(!line(t).contains("[no tab]"), "{s}");
    }
}

/// A rex with one window, `w1`.
fn one_window_rex() -> Fx {
    let dir = tempfile::tempdir().unwrap();
    for sub in ["labels", "alive"] {
        fs::create_dir_all(dir.path().join(sub)).unwrap();
    }
    fs::write(dir.path().join("alive/b1"), "").unwrap();
    Fx { dir }
}

#[tokio::test]
async fn rows_whose_tab_was_closed_are_marked() {
    let fx = one_window_rex();
    let mut m = sample();
    for (r, w) in [(&mut m.needs_you[0], "w9"), (&mut m.running[0], "w1")] {
        r.window_id = Some(w.into());
        r.block_id = Some("b9".into());
    }
    m.queue[0].window_id = Some("w8".into());
    let closed = closed_windows(m.window_ids(), &fx.cli()).await.unwrap();
    // a run launched after the snapshot was taken is not in the answer
    let mut late = row("T-6", "queued", 999, "");
    late.window_id = Some("w7".into());
    m.queue.push(late);
    m.unset_tabs(&closed);
    assert_eq!(m.needs_you[0].window_id, None);
    assert_eq!(m.running[0].window_id.as_deref(), Some("w1"));
    assert_eq!(m.queue[0].window_id, None);
    assert_eq!(m.queue[1].window_id.as_deref(), Some("w7"));
    let (k, flash, _) = press_enter(m.needs_you[0].clone());
    assert_eq!(k, Keyed::Yes);
    assert_eq!(flash.as_deref(), Some("no tab for this run"));
}

#[tokio::test]
async fn an_unreachable_rex_says_nothing_about_tabs() {
    let fx = one_window_rex();
    fs::write(fx.dir.path().join("down"), "").unwrap();
    let shown = ["w1".to_string()].into();
    assert_eq!(closed_windows(shown, &fx.cli()).await, None);
}

#[tokio::test]
async fn enter_says_why_it_could_not_jump() {
    for (file, body, said) in [
        ("fail", "3", "tab is gone"),
        ("down", "", "rex unreachable"),
    ] {
        drive(async |d| {
            fs::write(d.dir.join(file), body).unwrap();
            d.press(KeyCode::Enter);
            d.until("the error", |s| s.contains(said)).await;
            // about the selected row: no ticket in front
            assert!(!d.saw(&format!("T-1: {said}")));
        })
        .await;
    }
}

#[tokio::test]
async fn enter_on_the_fyi_line_says_nothing_about_a_tab() {
    drive_with(&["fyi"], None, async |d| {
        d.press(KeyCode::Char('k'));
        d.until("the fyi line", |s| selected(s, "FYI 1")).await;
        d.press(KeyCode::Enter);
        d.press(KeyCode::Char('p'));
        d.press(KeyCode::Char('j'));
        d.until("off the fyi line", |s| selected(s, "T-1")).await;
        assert!(!d.saw("waiting for rex"));
        assert!(!d.saw("tab is gone") && !d.saw("rex unreachable"));
    })
    .await;
}

/// The dashboard with its footer overlays, as the loop draws it.
fn screen(m: &Model, sel: usize, ui: &Ui) -> Vec<String> {
    let mut t = Terminal::new(TestBackend::new(100, 30)).unwrap();
    t.draw(|f| {
        render(f, m, sel);
        render_ui(f, m, sel, ui);
    })
    .unwrap();
    t.backend()
        .buffer()
        .content()
        .chunks(100)
        .map(|r| r.iter().map(|c| c.symbol()).collect())
        .collect()
}

fn forty_items() -> Model {
    let items: Vec<_> = (1..=40)
        .map(|i| item(i, &format!("R-{i}"), "pending", i))
        .collect();
    let mut m = Model::default();
    m.set_review(&items);
    m
}

#[test]
fn the_notice_stays_above_a_scrolled_list() {
    let mut m = forty_items();
    m.notice = Some("review: boom".into());
    let s = screen(&m, 39, &Ui::default());
    assert!(s[0].contains("review: boom"), "{s:#?}");
}

#[test]
fn the_palette_names_its_row() {
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 1, KeyCode::Char(':'), &mut ui, &mut ri);
    let s = screen(&m, 1, &ui);
    assert!(
        s.iter().any(|l| l.contains("T-2: type to filter")),
        "{s:#?}"
    );
}

#[test]
fn an_active_filter_keeps_the_key_help() {
    let m = forty_items();
    let ui = Ui {
        filter: "R-".into(),
        ..Ui::default()
    };
    let s = screen(&m, 39, &ui);
    assert!(s.iter().any(|l| l.contains("d done")), "{s:#?}");
    assert!(s.last().unwrap().contains("filter: R-"), "{s:#?}");
}

/// A fleetd with one running run, T-1. Events are live only, as in the real one: 200 ms
/// after the dash subscribes it blocks T-1 and tells whoever is subscribed then. `appears` is
/// a file written before the second sync is answered.
fn fake_fleetd(sock: &Path, appears: Option<PathBuf>) {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    let listener = UnixListener::bind(sock).unwrap();
    // a file next to the socket adds a second run, T-2
    let two = sock.with_extension("two").exists();
    let fyi = sock.with_extension("fyi").exists();
    // once this file appears T-1 is closed
    let close = sock.with_extension("close");
    let subs: Arc<Mutex<Vec<UnixStream>>> = Arc::default();
    let blocked = Arc::new(AtomicBool::new(false));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let stream = stream.unwrap();
            let (subs, blocked) = (subs.clone(), blocked.clone());
            let appears = appears.clone();
            let close = close.clone();
            std::thread::spawn(move || {
                let mut out = stream.try_clone().unwrap();
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                    let method = req["method"].as_str().unwrap_or_default().to_string();
                    let result = match method.as_str() {
                        "hello" => json!({"daemon_version": "0", "protocol": [1, 5],
                            "pid": 1, "socket": ""}),
                        "ls" => {
                            if blocked.load(Ordering::SeqCst)
                                && let Some(f) = &appears
                            {
                                // long enough for the first listing to have answered
                                std::thread::sleep(std::time::Duration::from_millis(500));
                                fs::write(f, "").unwrap();
                            }
                            let state = if blocked.load(Ordering::SeqCst) {
                                "blocked"
                            } else {
                                "running"
                            };
                            let run = |id: i64, state: &str| {
                                json!({"id": id, "project": "demo", "ticket": format!("T-{id}"),
                                    "kind": "work", "attempt": 1, "state": state,
                                    "exec": "local", "runtime": "claude", "launch_n": 1,
                                    "window_id": format!("w{id}"), "block_id": format!("b{id}"),
                                    "run_dir": "/nowhere", "updated_at": 1})
                            };
                            let mut runs = Vec::new();
                            if !close.exists() {
                                runs.push(run(1, state));
                            }
                            if two {
                                runs.push(run(2, "running"));
                            }
                            json!(runs)
                        }
                        "capacity" => json!({"slots": 1, "light_slots": 1, "limit": null,
                            "light_limit": null, "live": 1, "light_live": 0, "free_gb": 1.0}),
                        "review.ls" if fyi => json!({"items": [item(9, "T-9", "fyi", 1)]}),
                        "review.ls" => json!({"items": []}),
                        _ => json!({}),
                    };
                    let reply = json!({"jsonrpc": "2.0", "id": req["id"], "result": result});
                    let _ = writeln!(out, "{reply}");
                    if method == "subscribe" {
                        subs.lock().unwrap().push(out.try_clone().unwrap());
                        let (mut sub, close) = (out.try_clone().unwrap(), close.clone());
                        std::thread::spawn(move || {
                            for _ in 0..600 {
                                if close.exists() {
                                    let event = json!({"jsonrpc": "2.0", "method": "event",
                                        "params": ev("state_changed", "T-1", 3,
                                            json!({"to": "closed"}))});
                                    let _ = writeln!(sub, "{event}");
                                    return;
                                }
                                std::thread::sleep(std::time::Duration::from_millis(20));
                            }
                        });
                    }
                    if method == "subscribe" && !blocked.load(Ordering::SeqCst) {
                        let (subs, blocked) = (subs.clone(), blocked.clone());
                        std::thread::spawn(move || {
                            std::thread::sleep(std::time::Duration::from_millis(200));
                            blocked.store(true, Ordering::SeqCst);
                            let event = json!({"jsonrpc": "2.0", "method": "event",
                            "params": ev("state_changed", "T-1", 2, json!({"to": "blocked"}))});
                            for s in subs.lock().unwrap().iter_mut() {
                                let _ = writeln!(s, "{event}");
                            }
                        });
                    }
                }
            });
        }
    });
}

#[tokio::test]
async fn a_hung_rex_delays_no_key_and_loses_no_event() {
    let fx = one_window_rex();
    fs::write(fx.dir.path().join("hang"), "").unwrap();
    let t = fx.dir.path().to_path_buf();
    let paths = Paths::from_lookup(|k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
        "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some("/nonexistent".into()),
        _ => None,
    });
    fs::create_dir_all(paths.socket_path.parent().unwrap()).unwrap();
    fake_fleetd(&paths.socket_path, None);
    let (keys, key_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut screen = Terminal::new(TestBackend::new(100, 30)).unwrap();
    let dash = run_loop(&paths, Arc::new(fx.cli()), &mut screen, Vec::new(), key_rx);
    let quit = async {
        // the first tick syncs at once; by now it is applied and Rex is still being asked
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        keys.send(KeyCode::Char('q')).unwrap();
        std::time::Instant::now()
    };
    let (done, sent) = tokio::join!(dash, quit);
    done.unwrap();
    let waited = sent.elapsed();
    assert!(waited.as_millis() < 500, "q took {waited:?}");
    let s: String = screen
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|c| c.symbol())
        .collect();
    assert!(
        s.contains("blocked"),
        "the event after the sync is lost: {s}"
    );
}

#[tokio::test]
async fn a_window_one_listing_misses_is_unmarked_by_the_next() {
    let fx = one_window_rex();
    let window = fx.dir.path().join("alive/b1");
    fs::remove_file(&window).unwrap();
    let t = fx.dir.path().to_path_buf();
    let paths = Paths::from_lookup(|k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
        "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some("/nonexistent".into()),
        _ => None,
    });
    fs::create_dir_all(paths.socket_path.parent().unwrap()).unwrap();
    fake_fleetd(&paths.socket_path, Some(window));
    let (keys, key_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut screen = Terminal::new(TestBackend::new(100, 30)).unwrap();
    let dash = run_loop(&paths, Arc::new(fx.cli()), &mut screen, Vec::new(), key_rx);
    let quit = async {
        tokio::time::sleep(std::time::Duration::from_millis(3000)).await;
        keys.send(KeyCode::Char('q')).unwrap();
    };
    let (done, ()) = tokio::join!(dash, quit);
    done.unwrap();
    let s = screen
        .backend()
        .buffer()
        .content()
        .chunks(100)
        .map(|r| r.iter().map(|c| c.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    let line = s.lines().find(|l| l.contains("T-1")).unwrap();
    assert!(line.contains("blocked"), "{s}");
    assert!(!line.contains("[no tab]"), "{s}");
}

/// A [`TestBackend`] that publishes every frame, so a test can wait for what is on screen
/// while the loop runs.
struct Watched {
    inner: TestBackend,
    frames: tokio::sync::watch::Sender<Vec<String>>,
}

impl ratatui::backend::Backend for Watched {
    type Error = std::convert::Infallible;

    fn draw<'a, I>(&mut self, content: I) -> Result<(), Self::Error>
    where
        I: Iterator<Item = (u16, u16, &'a ratatui::buffer::Cell)>,
    {
        self.inner.draw(content)
    }
    fn hide_cursor(&mut self) -> Result<(), Self::Error> {
        self.inner.hide_cursor()
    }
    fn show_cursor(&mut self) -> Result<(), Self::Error> {
        self.inner.show_cursor()
    }
    fn get_cursor_position(&mut self) -> Result<ratatui::layout::Position, Self::Error> {
        self.inner.get_cursor_position()
    }
    fn set_cursor_position<P: Into<ratatui::layout::Position>>(
        &mut self,
        p: P,
    ) -> Result<(), Self::Error> {
        self.inner.set_cursor_position(p)
    }
    fn clear(&mut self) -> Result<(), Self::Error> {
        self.inner.clear()
    }
    fn clear_region(&mut self, t: ratatui::backend::ClearType) -> Result<(), Self::Error> {
        self.inner.clear_region(t)
    }
    fn size(&self) -> Result<ratatui::layout::Size, Self::Error> {
        self.inner.size()
    }
    fn window_size(&mut self) -> Result<ratatui::backend::WindowSize, Self::Error> {
        self.inner.window_size()
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        let text: Vec<String> = self
            .inner
            .buffer()
            .content()
            .chunks(100)
            .map(|r| r.iter().map(|c| c.symbol()).collect())
            .collect();
        self.frames.send_modify(|f| f.push(text.join("\n")));
        self.inner.flush()
    }
}

const WAIT: std::time::Duration = std::time::Duration::from_secs(8);

/// What a script sees of a running dashboard.
struct Driver {
    dir: PathBuf,
    keys: tokio::sync::mpsc::UnboundedSender<KeyCode>,
    frames: tokio::sync::watch::Receiver<Vec<String>>,
}

impl Driver {
    fn press(&self, code: KeyCode) {
        self.keys.send(code).unwrap();
    }

    /// Wait until the newest frame satisfies `p`.
    async fn until(&mut self, what: &str, p: impl Fn(&str) -> bool) {
        let seen = tokio::time::timeout(
            WAIT,
            self.frames.wait_for(|f| f.last().is_some_and(|s| p(s))),
        )
        .await
        .is_ok();
        let last = self.frames.borrow().last().cloned().unwrap_or_default();
        assert!(seen, "never saw {what}:\n{last}");
    }

    /// Rex calls made so far that mention `what`.
    fn calls(&self, what: &str) -> usize {
        let log = fs::read_to_string(self.dir.join("calls.log")).unwrap_or_default();
        log.lines().filter(|l| l.contains(what)).count()
    }

    async fn called(&self, what: &str, n: usize) {
        tokio::time::timeout(WAIT, async {
            while self.calls(what) < n {
                tokio::task::yield_now().await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("rex never got {what} {n} times"));
    }

    /// Wait until a rex call is held on `name` and has recorded its pid.
    async fn held(&self, name: &str) {
        let file = self.dir.join(format!("held.{name}"));
        tokio::time::timeout(WAIT, async {
            while !fs::read_to_string(&file).is_ok_and(|p| p.ends_with('\n')) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no rex call held on {name}"));
    }

    /// Wait until every rex process held on `name` has been killed: its call was cancelled.
    async fn killed(&self, name: &str) {
        let pids = fs::read_to_string(self.dir.join(format!("held.{name}"))).unwrap();
        let alive = |pid: &str| {
            std::process::Command::new("kill")
                .args(["-0", pid])
                .stderr(std::process::Stdio::null())
                .status()
                .unwrap()
                .success()
        };
        tokio::time::timeout(WAIT, async {
            while pids.lines().any(alive) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the held {name} call was not cancelled"));
    }

    /// Wait until a jump reached the app client, its last call.
    async fn jumped(&self) {
        tokio::time::timeout(WAIT, async {
            while !fs::read_to_string(self.dir.join("sent.log"))
                .is_ok_and(|l| l.contains("client.perform"))
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the jump never completed");
    }

    fn close_t1(&self) {
        let paths = dash_paths(&self.dir);
        fs::write(paths.socket_path.with_extension("close"), "").unwrap();
    }

    fn hold(&self, name: &str) {
        fs::write(self.dir.join(format!("hold.{name}")), "").unwrap();
    }

    fn release(&self, name: &str) {
        fs::remove_file(self.dir.join(format!("hold.{name}"))).unwrap();
    }

    fn saw(&self, text: &str) -> bool {
        self.frames.borrow().iter().any(|f| f.contains(text))
    }
}

fn selected(s: &str, ticket: &str) -> bool {
    s.lines().any(|l| l.starts_with('>') && l.contains(ticket))
}

/// Run the dashboard over a fake fleetd (T-1 and T-2, each with a tab) and fake rex, and drive
/// it with `script`, which starts with T-1 selected and blocked. `q` is pressed at its end and
/// the loop must return at once.
async fn drive(script: impl AsyncFnOnce(&mut Driver)) -> Vec<String> {
    drive_with(&[], None, script).await
}

fn dash_paths(t: &Path) -> Paths {
    Paths::from_lookup(|k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
        "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some("/nonexistent".into()),
        _ => None,
    })
}

/// [`drive`] with extra fake fleetd flags and a rex call timeout. Returns every frame.
async fn drive_with(
    flags: &[&str],
    timeout: Option<std::time::Duration>,
    script: impl AsyncFnOnce(&mut Driver),
) -> Vec<String> {
    let fx = one_window_rex();
    let t = fx.dir.path().to_path_buf();
    fs::write(t.join("alive/b2"), "").unwrap();
    fs::write(t.join("screen.b1"), "SCREEN-ONE\n").unwrap();
    fs::write(t.join("screen.b2"), "SCREEN-TWO\n").unwrap();
    let paths = dash_paths(&t);
    fs::create_dir_all(paths.socket_path.parent().unwrap()).unwrap();
    fs::write(paths.socket_path.with_extension("two"), "").unwrap();
    for f in flags {
        fs::write(paths.socket_path.with_extension(f), "").unwrap();
    }
    fake_fleetd(&paths.socket_path, None);
    let mut cli = fx.cli();
    if let Some(timeout) = timeout {
        cli = cli.with_timeout(timeout);
    }
    let (keys, key_rx) = tokio::sync::mpsc::unbounded_channel();
    let (tx, frames) = tokio::sync::watch::channel(Vec::new());
    let mut screen = Terminal::new(Watched {
        inner: TestBackend::new(100, 30),
        frames: tx,
    })
    .unwrap();
    let dash = run_loop(&paths, Arc::new(cli), &mut screen, Vec::new(), key_rx);
    let mut d = Driver {
        dir: t.clone(),
        keys,
        frames,
    };
    let script = async {
        d.until("the synced rows", |s| {
            (selected(s, "T-1") || selected(s, "FYI 1"))
                && s.contains("blocked")
                && s.contains("T-2")
        })
        .await;
        script(&mut d).await;
        d.press(KeyCode::Char('q'));
    };
    let both = async {
        let (done, ()) = tokio::join!(dash, script);
        done.unwrap();
    };
    // shorter than rex's own timeout: a quit that waited for a held call fails here
    tokio::time::timeout(std::time::Duration::from_secs(12), both)
        .await
        .expect("the dashboard did not quit");
    d.frames.borrow().clone()
}

#[tokio::test]
async fn a_pending_peek_keeps_keys_working_and_is_not_started_twice() {
    drive(async |d| {
        d.hold("capture");
        d.press(KeyCode::Char('p'));
        d.until("the wait", |s| s.contains("peek: waiting for rex"))
            .await;
        d.called("capture", 1).await;
        d.press(KeyCode::Char('p'));
        // no settling: the key is queued for the loop before the released call can answer
        d.release("capture");
        // a second task would have asked for the screen before the popup could show
        d.until("the popup", |s| s.contains("SCREEN-ONE")).await;
        assert_eq!(d.calls("capture"), 1);
        d.press(KeyCode::Esc);
        d.until("the popup closed", |s| !s.contains("SCREEN-ONE"))
            .await;
        // `/` takes the screen from a pending peek, so `p` asks again
        d.hold("capture");
        d.press(KeyCode::Char('p'));
        d.called("capture", 2).await;
        d.press(KeyCode::Char('/'));
        d.press(KeyCode::Esc);
        d.press(KeyCode::Char('p'));
        d.called("capture", 3).await;
        d.release("capture");
        d.until("the popup", |s| s.contains("SCREEN-ONE")).await;
        d.press(KeyCode::Esc);
    })
    .await;
}

#[tokio::test]
async fn esc_while_waiting_still_quits() {
    let frames = drive(async |d| {
        d.hold("capture");
        d.press(KeyCode::Char('p'));
        d.called("capture", 1).await;
        d.press(KeyCode::Esc);
        d.press(KeyCode::Char('j'));
    })
    .await;
    assert!(
        !frames.iter().any(|f| selected(f, "T-2")),
        "esc did not quit"
    );
    assert!(
        !frames
            .iter()
            .any(|f| f.contains("esc cancel)") && f.contains("rex"))
    );
}

#[tokio::test]
async fn a_peek_of_a_row_no_longer_picked_is_dropped() {
    drive(async |d| {
        d.hold("capture");
        d.press(KeyCode::Char('p'));
        d.called("capture", 1).await;
        d.press(KeyCode::Char('j'));
        d.until("T-2, not waiting", |s| {
            selected(s, "T-2") && !s.contains("waiting for rex")
        })
        .await;
        d.press(KeyCode::Char('p'));
        d.called("capture", 2).await;
        d.release("capture");
        d.until("the popup", |s| s.contains("SCREEN-TWO")).await;
        assert!(!d.saw("SCREEN-ONE"), "the older peek showed");
        d.press(KeyCode::Esc);
    })
    .await;
}

#[tokio::test]
async fn a_newer_peek_replaces_a_pending_jump() {
    drive(async |d| {
        d.hold("session.focus_window");
        d.press(KeyCode::Enter);
        d.until("the wait", |s| s.contains("jump: waiting for rex"))
            .await;
        d.called("session.focus_window", 1).await;
        d.held("session.focus_window").await;
        d.press(KeyCode::Char('p'));
        d.until("the popup", |s| s.contains("SCREEN-ONE")).await;
        d.killed("session.focus_window").await;
        // the dropped jump never got as far as selecting the window in the app
        assert_eq!(d.calls("client.list"), 0);
        d.press(KeyCode::Esc);
    })
    .await;
}

#[tokio::test]
async fn a_pending_jump_is_not_started_twice() {
    drive(async |d| {
        d.hold("session.focus_window");
        d.press(KeyCode::Enter);
        d.called("session.focus_window", 1).await;
        d.press(KeyCode::Enter);
        d.press(KeyCode::Char('j'));
        d.until("the second enter handled", |s| selected(s, "T-2"))
            .await;
        d.release("session.focus_window");
        // a second jump would have called focus before reaching the app client
        d.jumped().await;
        assert_eq!(d.calls("session.focus_window"), 1);
    })
    .await;
}

#[tokio::test]
async fn enter_then_j_moves_on_and_still_jumps() {
    drive(async |d| {
        d.hold("session.focus_window");
        d.press(KeyCode::Enter);
        d.called("session.focus_window", 1).await;
        d.press(KeyCode::Char('j'));
        d.until("T-2, still waiting", |s| {
            selected(s, "T-2") && s.contains("jump: waiting for rex")
        })
        .await;
        d.release("session.focus_window");
        d.jumped().await;
        d.until("the wait over", |s| !s.contains("waiting for rex"))
            .await;
    })
    .await;
}

#[tokio::test]
async fn a_jump_left_behind_names_its_ticket_in_the_error() {
    for close in [false, true] {
        drive(async |d| {
            d.hold("session.focus_window");
            d.press(KeyCode::Enter);
            d.called("session.focus_window", 1).await;
            if close {
                d.close_t1();
                d.until("T-1 gone, still waiting", |s| {
                    !s.contains("demo T-1") && s.contains("jump: waiting for rex")
                })
                .await;
            } else {
                d.press(KeyCode::Char('j'));
                d.until("T-2", |s| selected(s, "T-2")).await;
            }
            fs::write(d.dir.join("down"), "").unwrap();
            d.release("session.focus_window");
            d.until("the error", |s| s.contains("T-1: rex unreachable"))
                .await;
        })
        .await;
    }
}

#[tokio::test]
async fn a_jump_that_times_out_says_rex_is_unreachable() {
    // rex's own `--timeout` plus the 5 s margin
    drive_with(&[], Some(std::time::Duration::ZERO), async |d| {
        d.hold("session.focus_window");
        d.press(KeyCode::Enter);
        d.until("the timeout", |s| {
            s.contains("rex unreachable") && !s.contains("waiting for rex")
        })
        .await;
        d.release("session.focus_window");
    })
    .await;
}

#[tokio::test]
async fn quit_does_not_wait_for_a_pending_call() {
    for (key, held) in [
        (KeyCode::Char('p'), "capture"),
        (KeyCode::Enter, "session.focus_window"),
    ] {
        drive(async |d| {
            d.hold(held);
            d.press(key);
            d.called(held, 1).await;
        })
        .await;
    }
}

#[test]
fn long_lists_scroll_to_the_selection_and_keep_the_key_help() {
    let items: Vec<_> = (1..=40)
        .map(|i| item(i, &format!("R-{i}"), "pending", i))
        .collect();
    let mut m = Model::default();
    m.set_review(&items);
    // the very last line is the footer's
    let help_line = |s: &str| s.lines().rev().nth(1).unwrap().to_owned();
    for sel in [0, 20, 38, 39, 20, 0] {
        let s = draw(&m, sel);
        let id = sel + 1;
        assert!(
            s.lines()
                .any(|l| l.starts_with('>') && l.contains(&format!("#{id} R-{id} "))),
            "sel {sel} not visible:\n{s}"
        );
        assert!(help_line(&s).contains("d done"), "sel {sel}:\n{s}");
    }
    assert!(draw(&m, 0).starts_with("NEEDS YOU (40)"));
}

#[test]
fn ctrl_c_quits_from_any_state() {
    use fleet_orchestrator::dash::{Action, action_for, key_code};
    use ratatui::crossterm::event::{KeyEvent, KeyModifiers};
    let code = key_code(&KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL));
    assert_eq!(action_for(code, false), Action::Quit);
    assert_eq!(action_for(code, true), Action::Quit);
    // no prompt or view swallows it
    let m = run_model();
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    press(&m, 1, KeyCode::Char('s'), &mut ui, &mut ri);
    assert_eq!(press(&m, 1, code, &mut ui, &mut ri), Keyed::No);
    let mut ui = Ui {
        outcomes: true,
        ..Ui::default()
    };
    assert_eq!(press(&m, 1, code, &mut ui, &mut ri), Keyed::No);
    let mut r = run_model();
    r.set_review(&[item(7, "T-9", "pending", 800)]);
    let mut ui = Ui::default();
    press(&r, 1, KeyCode::Char('c'), &mut ui, &mut ri);
    assert!(ri.prompt.is_some());
    assert_eq!(press(&r, 1, code, &mut ui, &mut ri), Keyed::No);
}

// ---- worker hosts (hub) ----

fn host_view(name: &str, state: &str) -> HostView {
    HostView {
        name: name.into(),
        role: "worker".into(),
        state: state.into(),
        draining: false,
        detail: None,
        runs: 1,
        open_runs: 1,
        max_runs: 4,
        free_gb: Some(12.5),
        disk_free_gb: Some(100.0),
        op: Some("unlocked".into()),
        accounts: Vec::new(),
        runtimes: Vec::new(),
        version: Some("0.6.0".into()),
        link: Some((1, 0)),
        strand_notified_at: None,
        last_beat_age_s: Some(7),
    }
}

fn six_hosts() -> Vec<HostView> {
    let mut never = host_view("h-never", "never");
    never.runs = 0;
    never.free_gb = None;
    never.op = None;
    never.version = None;
    never.last_beat_age_s = None;
    let mut up = host_view("h-up", "up");
    up.draining = true;
    let mut locked = host_view("h-locked", "locked");
    locked.op = Some("locked".into());
    vec![
        never,
        up,
        host_view("h-stale", "stale"),
        host_view("h-down", "down"),
        host_view("h-skewed", "skewed"),
        locked,
    ]
}

#[test]
fn hosts_view_renders() {
    let mut m = sample();
    m.workers = six_hosts();
    let mut t = Terminal::new(TestBackend::new(100, 12)).unwrap();
    t.draw(|f| render_hosts(f, &m, &HostsUi::default()))
        .unwrap();
    let got: Vec<String> = t
        .backend()
        .buffer()
        .content()
        .chunks(100)
        .map(|r| {
            r.iter()
                .map(|c| c.symbol())
                .collect::<String>()
                .trim_end()
                .to_string()
        })
        .collect();
    let want = [
        "HOSTS (6)",
        "  NAME      STATE          RUNS  FREE   OP        VERSION  BEAT",
        "> h-never   never          0/4   -      -         -        -",
        "  h-up      up (draining)  1/4   12.5G  unlocked  0.6.0    7s",
        "  h-stale   stale          1/4   12.5G  unlocked  0.6.0    7s",
        "  h-down    down           1/4   12.5G  unlocked  0.6.0    7s",
        "  h-skewed  skewed         1/4   12.5G  unlocked  0.6.0    7s",
        "  h-locked  locked         1/4   12.5G  locked    0.6.0    7s",
        "",
        "",
        "up/down select  d drain/undrain  H back  q quit",
        "",
    ];
    assert_eq!(got, want);
}

#[test]
fn standalone_screen_is_unchanged() {
    let m = run_model();
    let s = draw(&m, 0);
    assert!(!s.contains("H hosts"), "{s}");
    assert!(!s.contains('@'), "{s}");
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    assert_eq!(
        press(&m, 0, KeyCode::Char('H'), &mut ui, &mut ri),
        Keyed::No
    );
    assert!(ui.hosts.is_none());
    let mut hub = m.clone();
    hub.workers = vec![host_view("vm", "up")];
    assert!(draw(&hub, 0).contains("H hosts"));
    assert_eq!(
        press(&hub, 0, KeyCode::Char('H'), &mut ui, &mut ri),
        Keyed::Yes
    );
    assert!(ui.hosts.is_some());
}

#[test]
fn placed_rows_show_their_host_and_no_tab_mark() {
    let mut a = view(1, "T-1", RunKind::Work, RunState::Running);
    a.placed_on = Some("vm".into());
    let mut b = view(2, "T-2", RunKind::Work, RunState::Running);
    b.placed_on = Some("vm2".into());
    b.host_state = Some("down".into());
    let c = view(3, "T-3", RunKind::Work, RunState::Running);
    let m = Model::from_runs(&[a, b, c], &Model::default());
    let s = draw(&m, 0);
    let line = |t: &str| s.lines().find(|l| l.contains(t)).unwrap().to_string();
    assert!(line("T-1").contains("coder @vm "), "{s}");
    assert!(!line("T-1").contains("[no tab]"), "{s}");
    assert!(line("T-2").contains("coder @vm2 down "), "{s}");
    assert!(!line("T-3").contains('@'), "{s}");
}

#[test]
fn drain_from_dash_confirms() {
    let mut m = run_model();
    m.workers = vec![host_view("vm", "up"), host_view("vm2", "up")];
    m.workers[1].draining = true;
    let (mut ui, mut ri) = (Ui::default(), ReviewInput::default());
    let mut key = |code, ui: &mut Ui| press(&m, 0, code, ui, &mut ri);
    key(KeyCode::Char('H'), &mut ui);
    assert_eq!(key(KeyCode::Char('d'), &mut ui), Keyed::Yes);
    assert!(
        screen(&m, 0, &ui)
            .last()
            .unwrap()
            .contains("drain vm? (y/n)")
    );
    assert_eq!(key(KeyCode::Char('n'), &mut ui), Keyed::Yes);
    assert!(!screen(&m, 0, &ui).iter().any(|l| l.contains("(y/n)")));
    key(KeyCode::Down, &mut ui);
    key(KeyCode::Char('d'), &mut ui);
    assert!(
        screen(&m, 0, &ui)
            .last()
            .unwrap()
            .contains("undrain vm2? (y/n)")
    );
    assert_eq!(
        key(KeyCode::Char('y'), &mut ui),
        Keyed::Run(RunCall::Drain {
            name: "vm2".into(),
            on: false
        })
    );
    // run keys do nothing in this view
    assert_eq!(key(KeyCode::Char('x'), &mut ui), Keyed::Yes);
    assert_eq!(key(KeyCode::Char('q'), &mut ui), Keyed::No);
    assert_eq!(key(KeyCode::Esc, &mut ui), Keyed::Yes);
    assert!(ui.hosts.is_none());
}

/// A fleetd with one placed run, T-1 on `vm`, and one worker host. Every call is logged to
/// `calls`; a `focus` waits while the file `hold` exists next to the socket. A `focus` or
/// `peek` that finds the file `hang` there is never answered, nor is any call to change
/// something. With the file `slow` there, a connection's first answer takes 300 ms. The file
/// `item` puts T-9 into the review queue.
fn hub_fleetd(sock: &Path, focus: serde_json::Value) {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;

    let listener = UnixListener::bind(sock).unwrap();
    let (calls, hold) = (sock.with_extension("calls"), sock.with_extension("hold"));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let stream = stream.unwrap();
            let (calls, hold, focus) = (calls.clone(), hold.clone(), focus.clone());
            std::thread::spawn(move || {
                let mut out = stream.try_clone().unwrap();
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                    let method = req["method"].as_str().unwrap_or_default().to_string();
                    let mut log = fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&calls)
                        .unwrap();
                    // one write: two connections log at once
                    let entry = format!("{method} {}\n", req["params"]);
                    log.write_all(entry.as_bytes()).unwrap();
                    let hangs = ["focus", "peek", "hosts.drain", "close", "review.set"];
                    if hangs.contains(&method.as_str()) && calls.with_extension("hang").exists() {
                        loop {
                            std::thread::park();
                        }
                    }
                    let result = match method.as_str() {
                        "hello" => {
                            if calls.with_extension("slow").exists() {
                                std::thread::sleep(std::time::Duration::from_millis(300));
                            }
                            json!({"daemon_version": "0", "protocol": [1, 6],
                                "pid": 1, "socket": ""})
                        }
                        "ls" => json!([{"id": 1, "project": "demo", "ticket": "T-1",
                            "kind": "work", "attempt": 1, "state": "running",
                            "exec": "local", "runtime": "claude", "launch_n": 1,
                            "placed_on": "vm", "run_dir": "/nowhere", "updated_at": 1}]),
                        "capacity" => json!({"slots": 1, "light_slots": 1, "limit": null,
                            "light_limit": null, "live": 0, "light_live": 0, "free_gb": 1.0}),
                        "review.ls" if calls.with_extension("item").exists() => {
                            json!({"items": [item(9, "T-9", "pending", 1)]})
                        }
                        "review.ls" => json!({"items": []}),
                        "hosts.ls" => serde_json::to_value(vec![host_view("vm", "up")]).unwrap(),
                        "peek" => json!({"text": "REMOTE-SCREEN"}),
                        "focus" => {
                            while hold.exists() {
                                std::thread::sleep(std::time::Duration::from_millis(10));
                            }
                            focus.clone()
                        }
                        _ => json!({}),
                    };
                    let reply = json!({"jsonrpc": "2.0", "id": req["id"], "result": result});
                    let _ = writeln!(out, "{reply}");
                }
            });
        }
    });
}

/// Run the dashboard over [`hub_fleetd`], starting with T-1 on screen.
async fn drive_hub(focus: serde_json::Value, script: impl AsyncFnOnce(&mut Driver)) -> Vec<String> {
    drive_hub_calls(focus, script).await.0
}

/// [`drive_hub`], with the calls fleetd had when the dashboard quit.
async fn drive_hub_calls(
    focus: serde_json::Value,
    script: impl AsyncFnOnce(&mut Driver),
) -> (Vec<String>, String) {
    let fx = one_window_rex();
    let t = fx.dir.path().to_path_buf();
    let paths = dash_paths(&t);
    fs::create_dir_all(paths.socket_path.parent().unwrap()).unwrap();
    hub_fleetd(&paths.socket_path, focus);
    let (keys, key_rx) = tokio::sync::mpsc::unbounded_channel();
    let (tx, frames) = tokio::sync::watch::channel(Vec::new());
    let mut screen = Terminal::new(Watched {
        inner: TestBackend::new(100, 30),
        frames: tx,
    })
    .unwrap();
    let dash = run_loop(&paths, Arc::new(fx.cli()), &mut screen, Vec::new(), key_rx);
    let mut d = Driver {
        dir: t.clone(),
        keys,
        frames,
    };
    let script = async {
        d.until("the synced rows", |s| selected(s, "T-1")).await;
        script(&mut d).await;
        d.press(KeyCode::Char('q'));
    };
    let both = async {
        let (done, ()) = tokio::join!(dash, script);
        done.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(12), both)
        .await
        .expect("the dashboard did not quit");
    let sent = hub_calls(&d);
    // a placed run is never looked for in the local Rex
    let log = fs::read_to_string(t.join("calls.log")).unwrap_or_default();
    assert!(!log.contains("focus_window"), "{log}");
    assert!(!log.contains("capture"), "{log}");
    (d.frames.borrow().clone(), sent)
}

fn hub_calls(d: &Driver) -> String {
    fs::read_to_string(dash_paths(&d.dir).socket_path.with_extension("calls")).unwrap_or_default()
}

#[tokio::test]
async fn enter_on_placed_run_shows_label() {
    for (selected_ok, session, label) in [
        (true, "sess-9", "T-1 work"),
        (false, "sess-9", "T-1 work"),
        // host down, nothing stored yet
        (false, "-", "-"),
    ] {
        let reply = json!({"selected": selected_ok, "host": "vm",
            "session": session, "label": label});
        let want = format!("on vm, session {session}, tab {label}");
        let frames = drive_hub(reply, async |d| {
            d.press(KeyCode::Enter);
            d.until("the line", |s| s.contains(&want)).await;
            assert!(hub_calls(d).contains("focus {\"run\""), "{}", hub_calls(d));
        })
        .await;
        for f in frames {
            assert!(!f.contains("jumped") && !f.contains("focused"), "{f}");
        }
    }
}

#[tokio::test]
async fn a_held_focus_delays_no_key() {
    let reply = json!({"selected": true, "host": "vm", "session": "s", "label": "l"});
    drive_hub(reply, async |d| {
        let hold = dash_paths(&d.dir).socket_path.with_extension("hold");
        fs::write(&hold, "").unwrap();
        d.press(KeyCode::Enter);
        d.until("the wait", |s| s.contains("jump: waiting for vm"))
            .await;
        d.press(KeyCode::Char('/'));
        d.until("the filter", |s| s.contains("enter keep")).await;
        d.press(KeyCode::Esc);
        fs::remove_file(&hold).unwrap();
        d.until("the line", |s| s.contains("on vm, session s, tab l"))
            .await;
    })
    .await;
}

#[tokio::test]
async fn peek_placed_uses_rpc() {
    drive_hub(json!({}), async |d| {
        d.press(KeyCode::Char('p'));
        d.until("the popup", |s| s.contains("REMOTE-SCREEN")).await;
        assert!(hub_calls(d).contains("peek {"), "{}", hub_calls(d));
        d.press(KeyCode::Esc);
    })
    .await;
}

#[tokio::test]
async fn hosts_view_drains_over_rpc() {
    drive_hub(json!({}), async |d| {
        d.press(KeyCode::Char('H'));
        d.until("the hosts", |s| s.contains("HOSTS (1)")).await;
        d.press(KeyCode::Char('d'));
        d.press(KeyCode::Char('y'));
        d.until("the result", |s| s.contains("drain: vm")).await;
        assert!(
            hub_calls(d).contains("hosts.drain {\"name\":\"vm\"}"),
            "{}",
            hub_calls(d)
        );
    })
    .await;
}

/// `q` while a host is not answering: the process must not wait for the call to time out.
#[test]
fn quitting_waits_for_no_host() {
    for (code, method, footer) in [
        (KeyCode::Enter, "focus", "jump: waiting for vm"),
        (KeyCode::Char('p'), "peek", "peek: waiting for vm"),
    ] {
        let pressed = std::cell::Cell::new(None);
        fleet_orchestrator::dash::block_on_then_leave(async {
            drive_hub(json!({}), async |d| {
                let hang = dash_paths(&d.dir).socket_path.with_extension("hang");
                fs::write(hang, "").unwrap();
                d.press(code);
                d.until(footer, |s| s.contains(footer)).await;
                let sent = format!("{method} {{");
                while !hub_calls(d).contains(&sent) {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                pressed.set(Some(std::time::Instant::now()));
            })
            .await;
            Ok(())
        })
        .unwrap();
        let took = pressed.get().unwrap().elapsed();
        assert!(
            took < std::time::Duration::from_secs(5),
            "{method}: {took:?}"
        );
    }
}

/// Keys that ask fleetd to change something, and the call they make.
const WRITES: [(&[KeyCode], &str); 5] = [
    (
        &[KeyCode::Char('H'), KeyCode::Char('d'), KeyCode::Char('y')],
        "hosts.drain {",
    ),
    (&[KeyCode::Char('x'), KeyCode::Char('p')], "close {"),
    (&[KeyCode::Char('r'), KeyCode::Char('y')], "relaunch {"),
    (
        &[KeyCode::Char('s'), KeyCode::Char('a'), KeyCode::Enter],
        "say {",
    ),
    // on the row above T-1
    (&[KeyCode::Up, KeyCode::Char('d')], "review.set {"),
];

/// Show T-9 of the review queue: a drain syncs the lists again.
async fn with_review_item(d: &mut Driver) {
    fs::write(dash_paths(&d.dir).socket_path.with_extension("item"), "").unwrap();
    for c in ['H', 'd', 'y'] {
        d.press(KeyCode::Char(c));
    }
    d.until("the drain", |s| s.contains("drain: vm")).await;
    d.press(KeyCode::Esc);
    d.until("the item", |s| s.contains("T-9") && selected(s, "T-1"))
        .await;
}

/// `q` right after a key that changes something: fleetd still gets the call.
#[tokio::test]
async fn quitting_sends_the_write_in_flight() {
    for (keys, sent) in WRITES {
        let (_, calls) = drive_hub_calls(json!({}), async |d| {
            if sent.starts_with("review.set") {
                with_review_item(d).await;
            }
            let slow = dash_paths(&d.dir).socket_path.with_extension("slow");
            fs::write(slow, "").unwrap();
            for k in keys {
                d.press(*k);
            }
        })
        .await;
        assert!(calls.contains(sent), "{sent}: {calls}");
    }
}

/// A write that is never answered holds the way out for 2 s, not until it times out.
#[test]
fn quitting_waits_for_a_hung_write_only_briefly() {
    let pressed = std::cell::Cell::new(None);
    fleet_orchestrator::dash::block_on_then_leave(async {
        drive_hub(json!({}), async |d| {
            let sock = dash_paths(&d.dir).socket_path;
            fs::write(sock.with_extension("hang"), "").unwrap();
            for c in ['H', 'd', 'y'] {
                d.press(KeyCode::Char(c));
            }
            while !hub_calls(d).contains("hosts.drain {") {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            pressed.set(Some(std::time::Instant::now()));
        })
        .await;
        Ok(())
    })
    .unwrap();
    let took = pressed.get().unwrap().elapsed();
    assert!(
        took > std::time::Duration::from_millis(1500) && took < std::time::Duration::from_secs(8),
        "{took:?}"
    );
}

#[test]
fn rows_take_their_host_mark_from_the_hosts_list() {
    let mut a = view(1, "T-1", RunKind::Work, RunState::Running);
    a.placed_on = Some("vm".into());
    let mut b = view(2, "T-2", RunKind::Work, RunState::Running);
    b.placed_on = Some("vm2".into());
    b.host_state = Some("down".into());
    let mut c = view(3, "T-3", RunKind::Work, RunState::Running);
    c.placed_on = Some("gone".into());
    c.host_state = Some("unknown".into());
    let mut m = Model::from_runs(&[a, b, c], &Model::default());
    // fetched after the run list: vm went down and vm2 came back
    m.workers = vec![host_view("vm", "down"), host_view("vm2", "up")];
    let s = draw(&m, 0);
    let line = |t: &str| s.lines().find(|l| l.contains(t)).unwrap().to_string();
    assert!(line("T-1").contains("@vm down "), "{s}");
    assert!(line("T-2").contains("@vm2 "), "{s}");
    assert!(!line("T-2").contains("down"), "{s}");
    assert!(line("T-3").contains("@gone unknown "), "{s}");
}

fn stranded(name: &str) -> HostView {
    let mut h = host_view(name, "down");
    h.strand_notified_at = Some(400);
    h
}

fn host_lines(m: &Model) -> Vec<String> {
    m.needs_you
        .iter()
        .filter(|r| r.host_line)
        .map(|r| format!("{} {}", r.ticket, r.text))
        .collect()
}

#[test]
fn host_notices_are_needs_you_lines_until_the_host_is_back() {
    let mut m = Model {
        now: 1000,
        ..Model::default()
    };
    let mut skewed = host_view("vm2", "skewed");
    skewed.detail = Some("link 2.0\u{1b}[31m".into());
    m.set_workers(vec![
        stranded("vm"),
        skewed,
        host_view("vm3", "down"),
        host_view("vm4", "up"),
    ]);
    let lines = host_lines(&m);
    assert_eq!(lines.len(), 2, "{lines:?}");
    let all = lines.join("\n");
    assert!(all.contains("vm host vm down"), "{all}");
    assert!(all.contains("fleet relaunch RUN --host NAME"), "{all}");
    assert!(all.contains("link 2.0[31m"), "{all}");
    let screen = draw(&m, 0);
    assert!(screen.contains("NEEDS YOU (2)"), "{screen}");
    assert!(screen.contains("host vm down"), "{screen}");
    assert!(!screen.contains("[no tab]"), "{screen}");

    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    let announced = a.into_inner();
    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    // neither the event nor a resync adds a row or clears the line
    let event = EventRow {
        project: None,
        run_id: None,
        ..ev(
            "NEEDS_OWNER",
            "vm",
            5,
            json!({"detail": "host_stranded: host vm down"}),
        )
    };
    assert!(m.apply(&event), "a resync is due");
    assert_eq!(m.needs_you.len(), 2, "{:?}", m.needs_you);
    a.sync(&m).unwrap();
    m = Model::from_runs(&[], &m);
    assert_eq!(host_lines(&m).len(), 2);
    a.sync(&m).unwrap();
    assert_eq!(a.into_inner(), announced, "no clear while shown");

    let mut a = Alerts::new(Vec::<u8>::new());
    a.sync(&m).unwrap();
    m.set_workers(vec![host_view("vm", "up"), host_view("vm2", "up")]);
    assert!(m.needs_you.is_empty(), "{:?}", m.needs_you);
    a.sync(&m).unwrap();
    let out = String::from_utf8(a.into_inner()).unwrap();
    assert!(out.len() > announced.len(), "{out}");
}

#[test]
fn the_stranded_line_goes_with_the_last_open_run() {
    let mut m = Model::default();
    m.set_workers(vec![stranded("vm")]);
    assert_eq!(host_lines(&m).len(), 1);
    // every run there was closed or moved: nothing is left to act on
    let mut h = stranded("vm");
    h.runs = 0;
    h.open_runs = 0;
    m.set_workers(vec![h]);
    assert!(m.needs_you.is_empty(), "{:?}", m.needs_you);
    // an open run that holds no slot keeps the line
    let mut h = stranded("vm");
    h.runs = 0;
    m.set_workers(vec![h]);
    assert_eq!(host_lines(&m).len(), 1);
}

#[test]
fn enter_on_a_host_line_points_at_the_hosts_view() {
    let mut m = Model::default();
    m.set_workers(vec![stranded("vm")]);
    let mut ui = Ui::default();
    let open = |_: &str| true;
    let k = handle_key(
        &m,
        0,
        KeyCode::Enter,
        &mut ui,
        &mut ReviewInput::default(),
        &open,
    );
    assert_eq!(k, Keyed::Yes);
    assert_eq!(
        ui.flash.as_deref(),
        Some("a host line has no tab: H shows the hosts")
    );
}

#[test]
fn a_flapping_link_keeps_the_stranded_line_and_alerts_once() {
    let mut m = Model::default();
    let mut a = Alerts::new(Vec::<u8>::new());
    for state in ["down", "stale", "down", "stale", "down"] {
        let mut h = stranded("vm");
        h.state = state.into();
        m.set_workers(vec![h]);
        assert_eq!(host_lines(&m).len(), 1, "{state}");
        a.sync(&m).unwrap();
    }
    let out = out(a);
    assert_eq!(out.matches("state=blocked").count(), 1, "{out:?}");
    assert_eq!(out.matches("state=clear").count(), 0, "{out:?}");
}

#[test]
fn dash_column_and_scope() {
    use fleet_orchestrator::manager::Scope;
    let run = |id, ticket: &str, manager: Option<&str>| {
        let mut v = view(id, ticket, RunKind::Work, RunState::Running);
        v.manager = manager.map(Into::into);
        v
    };
    let mut side = run(3, "T-3", None);
    side.project = "side-app".into();
    let named = [run(1, "T-1", None), run(2, "T-2", Some("alpha")), side];
    let build = |scope: Scope, views: &[RunView]| {
        let old = Model {
            scope,
            ..Model::default()
        };
        let mut m = Model::from_runs(views, &old);
        m.set_workers(vec![stranded("vm")]);
        let mut alpha = item(8, "T-10", "pending", 900);
        alpha.manager = Some("alpha".into());
        let mut fyi = item(9, "T-11", "fyi", 900);
        fyi.manager = None;
        m.set_review(&[item(7, "T-9", "pending", 800), alpha, fyi]);
        m
    };

    let mut plain = Model::from_runs(&[run(1, "T-1", None)], &Model::default());
    plain.set_review(&[item(7, "T-9", "pending", 800)]);
    let s = draw(&plain, 0);
    assert!(s.contains("demo T-1 coder"), "{s}");
    assert!(s.contains("#7 T-9 pr "), "{s}");

    let s = draw(&build(Scope::All, &named), 0);
    assert!(s.contains("demo T-1 - coder"), "{s}");
    assert!(s.contains("demo T-2 alpha coder"), "{s}");
    assert!(s.contains("side-app T-3 coder"), "{s}");
    assert!(s.contains("#7 T-9 - pr "), "{s}");
    assert!(s.contains("#8 T-10 alpha pr "), "{s}");

    let mut m = build(Scope::Only(Some("alpha".into())), &named);
    let s = draw(&m, 0);
    assert!(s.contains("demo T-2 alpha coder"), "{s}");
    assert!(
        !s.contains("T-1 ") && !s.contains("T-3") && !s.contains("T-9"),
        "{s}"
    );
    assert!(s.contains("#8 T-10 alpha pr "), "{s}");
    assert!(!s.contains("FYI"), "{s}");
    assert_eq!(host_lines(&m).len(), 1);

    // events of another manager add no row; one about a row shown here asks for a resync
    let mut other = with_run(ev("BLOCKED", "T-1", 990, json!({"detail": "q"})), 1);
    assert!(!m.apply(&other));
    assert!(!m.rows().any(|r| r.ticket == "T-1"));
    other.run_id = Some(2);
    other.ticket = Some("T-2".into());
    assert!(m.apply(&other));
    let mut own = with_run(ev("BLOCKED", "T-4", 991, json!({"detail": "q"})), 4);
    own.manager = Some("alpha".into());
    assert!(m.apply(&own));
    assert!(draw(&m, 0).contains("T-4 alpha "));

    let s = draw(&build(Scope::Only(None), &named), 0);
    assert!(s.contains("demo T-1 coder"), "{s}");
    assert!(!s.contains("T-2") && !s.contains("T-10"), "{s}");
}

#[test]
fn handover_asks_for_a_resync() {
    use fleet_orchestrator::manager::Scope;
    let mut handed = with_run(ev("HANDOVER", "T-1", 990, json!({})), 1);
    handed.manager = Some("alpha".into());

    // the receiver: the run is not on its screen yet
    let mut receiver = Model {
        scope: Scope::Only(Some("alpha".into())),
        ..Model::default()
    };
    assert!(receiver.apply(&handed));

    // every manager's view: the column still has the old name
    let mut all = Model::default();
    all.running.push(row("T-1", "running", 1, ""));
    all.running[0].run_id = 1;
    assert!(all.apply(&handed));
}

#[test]
fn header_names_remote_workers_when_there_are_some() {
    let mut m = sample();
    m.capacity.remote_live = 3;
    let s = draw(&m, 0);
    assert!(s.contains("light 0/1  remote 3  mem"), "{s}");
}
