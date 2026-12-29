mod failover_fx;
use failover_fx::*;
mod accounts_fx;
mod fake_store;
mod opencode_db;

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use accounts_fx::{AccFx, NOW};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, OnLimit};
use fleet_orchestrator::failover::{self, Class};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops;
use fleet_orchestrator::spawn::{self};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{Store, Verdict};

#[test]
fn classify_table() {
    for k in ["billing_error", "authentication_failed", "server_error"] {
        assert_eq!(failover::classify(k), Class::Failover, "{k}");
    }
    assert_eq!(failover::classify("rate_limit"), Class::Limit);
    for k in ["", "unknown", "max_output_tokens", "invalid_request"] {
        assert_eq!(failover::classify(k), Class::Other, "{k}");
    }
    for k in ["refusal", "model_refusal"] {
        assert_eq!(failover::classify(k), Class::Refusal, "{k}");
    }
    assert_eq!(failover::classify("network"), Class::Network);
}

#[test]
fn unknown_kind_uses_text() {
    let t = |k, text| failover::classify_kind_or_text(k, text);
    assert_eq!(
        t("unknown", Some("Credit balance is too low")),
        Class::Failover
    );
    assert_eq!(t("", Some("hit your usage limit")), Class::Limit);
    assert_eq!(
        t("unknown", Some("our safeguards flagged this request")),
        Class::Refusal
    );
    assert_eq!(t("unknown", Some("socket hang up")), Class::Network);
    assert_eq!(t("unknown", Some("nothing special")), Class::Other);
    assert_eq!(t("unknown", None), Class::Other);
    // a real kind is never overridden by the text
    assert_eq!(
        t("rate_limit", Some("credit balance is too low")),
        Class::Limit
    );
}

#[test]
fn runtime_only_steps_skip_models() {
    let cfg = cfg_of("runtime", &CHAIN);
    assert_eq!(nx(&cfg, "claude", Some("sonnet")), pair("opencode", "big"));
    assert_eq!(nx(&cfg, "opencode", Some("big")), None);
}

#[test]
fn run_outside_the_chain_starts_before_entry_zero() {
    let cfg = cfg_of("model,runtime", &CHAIN);
    assert_eq!(nx(&cfg, "claude", Some("haiku")), pair("claude", "sonnet"));
    assert_eq!(nx(&cfg, "claude", None), pair("claude", "sonnet"));
    let none_chain = cfg_of("model,runtime", &[]);
    assert_eq!(nx(&none_chain, "claude", Some("sonnet")), None);
}

#[tokio::test]
async fn on_exit_overrides_follow_prog_kind() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let cfg = cfg_of("model,runtime", &CHAIN);
    let row = error_status(&fx, &run, "billing_error").await;
    let o = failover::on_exit(&cfg, &row);
    assert_eq!(o.runtime.as_deref(), Some("claude"));
    assert_eq!(o.model.as_deref(), Some("opus"));
    let row = error_status(&fx, &run, "rate_limit").await;
    let o = failover::on_exit(&cfg, &row);
    assert!(o.runtime.is_none() && o.model.is_none());
}

#[tokio::test]
async fn end_of_chain_fails_and_notifies_once() {
    let fx = Fx::with(|c| {
        c.failover_chain
            .insert("coder".into(), vec!["claude:opus".into()]);
    })
    .await;
    let run = fx.spawn_with("T-1", Some("opus")).await;
    let row = error_status(&fx, &run, "server_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("server_error"))
        .await
        .unwrap();
    failover::on_status(&fx.ctx, &row, "error", Some("server_error"))
        .await
        .unwrap();
    let after = fx.row(run.id).await;
    assert_eq!(after.state, RunState::Failed);
    assert_eq!(after.fail_kind.as_deref(), Some("failover_end"));
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["failover_end".to_string()]
    );
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn rate_limit_waits_and_continues() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    assert_eq!(fx.row(run.id).await.limited_until, Some(fx.now() + 30 * 60));
    let rs = fx.run_for(20 * 60, &none()).await;
    assert_eq!(rs.iter().map(|r| r.stalled.len()).sum::<usize>(), 0);
    assert_eq!(fx.said("continue"), 0);
    fx.run_for(11 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    assert_eq!(fx.row(run.id).await.limited_until, None);
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1, "once");
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_continue_that_is_not_typed_keeps_its_wait() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    let screen = fx.dir.path().join("rex/screen.b1");
    fs::write(&screen, "some output\n\u{276f} half a draft\n").unwrap();
    let rs = fx.run_for(35 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    let row = fx.row(run.id).await;
    assert!(row.limited_until.is_some(), "wait kept");
    assert!(row.stalled_at.is_some(), "flagged stalled");
    assert_eq!(rs.iter().map(|r| r.stalled.len()).sum::<usize>(), 1);
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
    fs::remove_file(&screen).unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    let row = fx.row(run.id).await;
    assert_eq!((row.limited_until, row.stalled_at), (None, None));
    assert_eq!(fx.rec.raised.lock().unwrap().len(), 1, "told once");
}

#[tokio::test]
async fn a_continue_to_a_busy_worker_is_not_kept() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    fs::write(
        fx.dir.path().join("rex/screen.b1"),
        "\u{273b} Working\u{2026}\n",
    )
    .unwrap();
    fx.run_for(35 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    let inbox = fs::read_to_string(fx.run_dir("T-1").join("inbox.md")).unwrap_or_default();
    assert!(inbox.is_empty(), "{inbox}");
}

#[tokio::test]
async fn a_network_continue_that_is_not_typed_is_tried_again() {
    let mut fx = Fx::new().await;
    let route = route_fake(&fx);
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    )
    .with_route_bin(route);
    fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fs::write(fx.down_flag(), "").unwrap();
    fx.run_for(120, &none()).await;
    let screen = fx.dir.path().join("rex/screen.b1");
    fs::write(&screen, "\u{273b} Working\u{2026}\n").unwrap();
    fs::remove_file(fx.down_flag()).unwrap();
    fx.run_for(30, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    assert_eq!(fx.row(1).await.stalled_at, None, "busy is not stalled");
    assert!(fx.events("NUDGE").await.is_empty());
    let inbox = fs::read_to_string(fx.run_dir("T-1").join("inbox.md")).unwrap_or_default();
    assert!(inbox.is_empty(), "{inbox}");
    fs::remove_file(&screen).unwrap();
    fx.run_for(30, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    assert_eq!(fx.events("NUDGE").await.len(), 1);
}

#[tokio::test]
async fn a_network_continue_behind_a_draft_tells_the_owner_once() {
    let mut fx = Fx::new().await;
    let route = route_fake(&fx);
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    )
    .with_route_bin(route);
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fs::write(fx.down_flag(), "").unwrap();
    fx.run_for(120, &none()).await;
    let screen = fx.dir.path().join("rex/screen.b1");
    fs::write(&screen, "some output\n\u{276f} half a draft\n").unwrap();
    fs::remove_file(fx.down_flag()).unwrap();
    fx.run_for(5 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
    fs::remove_file(&screen).unwrap();
    fx.run_for(30, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    assert_eq!(fx.row(run.id).await.stalled_at, None);
}

/// An opencode run a usage limit stopped: its turn failed, so it stays in `error`.
async fn limited_opencode() -> (Fx, i64) {
    let fx = Fx::with(|cfg| cfg.defaults.runtime = "opencode".into()).await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    assert!(fx.row(run.id).await.limited_until.is_some());
    (fx, run.id)
}

#[tokio::test]
async fn an_opencode_run_left_in_error_by_a_limit_gets_its_continue() {
    let (fx, id) = limited_opencode().await;
    let before = fx.said("continue");
    fx.run_for(35 * 60, &none()).await;
    assert_eq!(fx.said("continue"), before + 1);
    assert_eq!(fx.row(id).await.limited_until, None);
}

#[tokio::test]
async fn an_opencode_continue_that_cannot_be_typed_tells_the_owner() {
    let (fx, id) = limited_opencode().await;
    let l = fx.store.latest_launch(id).await.unwrap().unwrap();
    let screen = format!("rex/screen.{}", l.block_id.unwrap());
    fs::write(fx.dir.path().join(screen), "a dialog\n").unwrap();
    let before = fx.said("continue");
    fx.run_for(35 * 60, &none()).await;
    assert_eq!(fx.said("continue"), before);
    assert!(fx.row(id).await.limited_until.is_some(), "wait kept");
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
}

fn set_status(fx: &Fx, state: &str) {
    let status = format!(r#"{{"records":[{{"state":"{state}"}}]}}"#);
    fs::write(fx.dir.path().join("rex/status/b1.json"), status).unwrap();
}

/// A network outage that ends while the worker is busy in the way `busy` sets up.
async fn busy_at_network_back(busy: impl FnOnce(&Fx)) {
    let mut fx = Fx::new().await;
    let route = route_fake(&fx);
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    )
    .with_route_bin(route);
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fs::write(fx.down_flag(), "").unwrap();
    fx.run_for(120, &none()).await;
    busy(&fx);
    fs::remove_file(fx.down_flag()).unwrap();
    fx.run_for(5 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    assert_eq!(fx.row(run.id).await.stalled_at, None);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    let _ = fs::remove_file(fx.run_dir("T-1").join("tool"));
    let _ = fs::remove_file(fx.dir.path().join("rex/screen.b1"));
    set_status(&fx, "idle");
    fx.run_for(30, &none()).await;
    assert_eq!(fx.said("continue"), 1);
}

#[tokio::test]
async fn a_worker_in_a_long_command_is_not_flagged_after_an_outage() {
    busy_at_network_back(|fx| {
        let marker = format!("{} cargo build", fx.now());
        fs::write(fx.run_dir("T-1").join("tool"), marker).unwrap();
        // the owner types ahead while the command runs
        fs::write(
            fx.dir.path().join("rex/screen.b1"),
            "some output\n\u{276f} half a draft\n",
        )
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn a_thinking_worker_is_not_flagged_after_an_outage() {
    busy_at_network_back(|fx| {
        set_status(fx, "working");
        fs::write(
            fx.dir.path().join("rex/screen.b1"),
            "\u{273b} Working\u{2026}\n",
        )
        .unwrap();
    })
    .await;
}

async fn limited_behind_a_draft() -> (Fx, i64, std::path::PathBuf) {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    let screen = fx.dir.path().join("rex/screen.b1");
    fs::write(&screen, "some output\n\u{276f} half a draft\n").unwrap();
    (fx, run.id, screen)
}

#[tokio::test]
async fn a_worker_busy_after_the_limit_is_not_flagged() {
    let (fx, id, screen) = limited_behind_a_draft().await;
    set_status(&fx, "working");
    fx.run_for(35 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    let row = fx.row(id).await;
    assert!(row.limited_until.is_some(), "wait kept");
    assert_eq!(row.stalled_at, None);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    fs::remove_file(&screen).unwrap();
    set_status(&fx, "idle");
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    assert_eq!(fx.row(id).await.limited_until, None);
}

#[tokio::test]
async fn one_error_after_a_long_draft_wait_does_not_drop_the_continue() {
    let (fx, id, screen) = limited_behind_a_draft().await;
    fx.run_for(35 * 60, &none()).await;
    let fail = fx.dir.path().join("rex/fail");
    fs::write(&fail, "").unwrap();
    fx.run_for(TICK, &none()).await;
    fs::remove_file(&fail).unwrap();
    assert!(fx.row(id).await.limited_until.is_some(), "wait kept");
    fs::remove_file(&screen).unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 1);
    let row = fx.row(id).await;
    assert_eq!((row.limited_until, row.stalled_at), (None, None));
}

/// The worker shows a sign of life: what its tool hooks write.
fn beat(fx: &Fx) {
    let at = std::time::UNIX_EPOCH + Duration::from_secs(fx.now() as u64);
    fleet_orchestrator::hooks::beat(&fx.run_dir("T-1"), None, at).unwrap();
}

/// The worker works for `mins` minutes, beating as it goes.
async fn work_for(fx: &Fx, mins: u64) {
    for _ in 0..mins / 5 {
        beat(fx);
        fx.run_for(5 * 60, &none()).await;
    }
}

#[tokio::test]
async fn a_worker_resumed_by_hand_that_then_hangs_is_flagged() {
    let (fx, id, screen) = limited_behind_a_draft().await;
    fs::remove_file(&screen).unwrap();
    fx.run_for(5 * 60, &none()).await;
    set_status(&fx, "working");
    work_for(&fx, 40).await;
    let row = fx.row(id).await;
    assert_eq!((row.limited_until, row.stalled_at), (None, None));
    fx.run_for(60 * 60, &none()).await;
    assert!(fx.row(id).await.stalled_at.is_some());
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
    assert_eq!(fx.said("continue"), 0);
}

#[tokio::test]
async fn a_stale_working_record_does_not_hide_a_draft_for_ever() {
    let (fx, id, _screen) = limited_behind_a_draft().await;
    set_status(&fx, "working");
    fx.run_for(90 * 60, &none()).await;
    let row = fx.row(id).await;
    assert!(row.limited_until.is_some(), "wait kept");
    assert!(row.stalled_at.is_some());
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
    let sent = fs::read_to_string(fx.dir.path().join("rex/sent.log")).unwrap_or_default();
    assert!(!sent.contains("paste"), "typed over the draft: {sent}");
}

#[tokio::test]
async fn answering_the_limit_menu_clears_the_flag_and_types_nothing() {
    let (fx, id, screen) = limited_behind_a_draft().await;
    fs::write(&screen, "a limit menu\n").unwrap();
    fx.run_for(35 * 60, &none()).await;
    assert!(fx.row(id).await.stalled_at.is_some(), "told");
    set_status(&fx, "working");
    fs::write(&screen, "\u{273b} Working\u{2026}\n").unwrap();
    work_for(&fx, 20).await;
    let row = fx.row(id).await;
    assert_eq!((row.limited_until, row.stalled_at), (None, None));
    set_status(&fx, "idle");
    fs::remove_file(&screen).unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    assert_eq!(fx.rec.raised.lock().unwrap().len(), 1, "told once");
}

#[tokio::test]
async fn a_busy_opencode_worker_is_not_flagged_after_an_outage() {
    let mut fx = Fx::with(|cfg| cfg.defaults.runtime = "opencode".into()).await;
    let route = route_fake(&fx);
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    )
    .with_route_bin(route);
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.store
        .set_program_status(run.id, Some("working"), None, None)
        .await
        .unwrap();
    let block = fx
        .store
        .latest_launch(run.id)
        .await
        .unwrap()
        .unwrap()
        .block_id;
    let screen = format!("rex/screen.{}", block.unwrap());
    fs::write(
        fx.dir.path().join(screen),
        "some output\n\u{276f} half a draft\n",
    )
    .unwrap();
    fs::write(fx.down_flag(), "").unwrap();
    fx.run_for(120, &none()).await;
    fs::remove_file(fx.down_flag()).unwrap();
    fx.run_for(5 * 60, &none()).await;
    assert_eq!(fx.row(run.id).await.stalled_at, None);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
}

#[tokio::test]
async fn errors_apart_from_each_other_do_not_drop_the_continue() {
    let (fx, id, _screen) = limited_behind_a_draft().await;
    fx.run_for(31 * 60, &none()).await;
    let fail = fx.dir.path().join("rex/fail");
    for _ in 0..3 {
        fs::write(&fail, "").unwrap();
        fx.run_for(TICK, &none()).await;
        fs::remove_file(&fail).unwrap();
        fx.run_for(TICK, &none()).await;
    }
    assert!(fx.row(id).await.limited_until.is_some(), "wait kept");
}

#[tokio::test]
async fn failing_continue_flags_stalled_after_three_attempts() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    fs::write(fx.dir.path().join("rex/fail"), "1").unwrap();
    // 30 min wait, then every pass tries `continue` and fails
    fx.run_for(31 * 60, &none()).await;
    let after = fx.row(run.id).await;
    assert!(after.stalled_at.is_some(), "flagged stalled");
    assert_eq!(after.limited_until, None, "stops retrying");
    assert_eq!(
        fx.rec.raised.lock().unwrap().as_slice(),
        ["stalled"],
        "raised once"
    );
    fs::remove_file(fx.dir.path().join("rex/fail")).unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.said("continue"), 0, "no more attempts");
}

#[tokio::test]
async fn continue_stall_flag_is_kept_until_activity_resumes() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    // a short wait: the three failed continues end well inside stale_after
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 30))
        .await
        .unwrap();
    fs::write(fx.dir.path().join("rex/fail"), "1").unwrap();
    fx.run_for(2 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some(), "flagged stalled");
    // more quiet passes, still well inside stale_after: the flag stays
    fx.run_for(2 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some(), "flag must stay");
    assert_eq!(fx.rec.raised.lock().unwrap().as_slice(), ["stalled"]);
}

#[tokio::test]
async fn rate_limit_on_limit_failover_relaunches() {
    let fx = Fx::with(|c| c.on_limit = config::OnLimit::Failover).await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "rate_limit").await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    assert_eq!(fx.row(run.id).await.limited_until, None);
}

#[tokio::test]
async fn other_kinds_and_states_do_nothing() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "idle", Some("billing_error"))
        .await
        .unwrap();
    failover::on_status(&fx.ctx, &row, "error", Some("invalid_request"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn stale_launch_error_does_not_fail_over() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    // a second launch starts (an owner relaunch)
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.rref("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    let hook = Hook(fx.ctx.clone());
    let p = status_params(&run, &l1.id, "billing_error");
    let res = fleet_orchestrator::spool::apply_op(
        &*fx.store,
        &p.entry,
        fleet_orchestrator::store::SpoolOp::Status(p.clone()),
        Some(&hook),
    )
    .await
    .unwrap();
    assert!(matches!(
        res,
        fleet_orchestrator::store::ApplyResult::Refused(_)
    ));
    // the daemon hook itself also checks the launch
    failover::after_status(&fx.ctx, &p).await;
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn current_launch_error_fails_over_through_the_hook() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let hook = Hook(fx.ctx.clone());
    let p = status_params(&run, &l1.id, "authentication_failed");
    fleet_orchestrator::spool::apply_op(
        &*fx.store,
        &p.entry,
        fleet_orchestrator::store::SpoolOp::Status(p.clone()),
        Some(&hook),
    )
    .await
    .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn outcome_books_launch_model() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.rref("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let mut outs = fx.store.list_outcomes(run.id).await.unwrap();
    outs.sort_by_key(|o| o.launches);
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[0].model.as_deref(), Some("sonnet"));
    assert_eq!(outs[0].runtime.as_deref(), Some("claude"));
    assert_eq!(outs[1].model.as_deref(), Some("opus"));
}

#[tokio::test]
async fn dead_worker_with_billing_error_requeues_on_next_model() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    error_status(&fx, &run, "billing_error").await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let _ = fs::remove_file(
        fx.dir
            .path()
            .join("rex/alive")
            .join(l.block_id.as_deref().unwrap()),
    );
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
    fx.pass(&none()).await;
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.model.as_deref(), Some("opus"), "stored on the run");
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    let ls = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(ls[1].model.as_deref(), Some("opus"));
}

#[tokio::test]
async fn billing_error_relaunches_at_most_chain_length_then_ends() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    // sonnet -> opus -> big, then the end of the chain
    assert_eq!(exhaust(&fx, run.id).await, 2);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Failed);
    assert_eq!(row.fail_kind.as_deref(), Some("failover_end"));
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["failover_end".to_string()]
    );
}

#[tokio::test]
async fn looping_chain_never_reuses_an_entry_of_this_run() {
    // a chain that config validation rejects (an old config or DB): the run still ends
    let fx = Fx::with(|c| {
        c.failover_chain.insert(
            "coder".into(),
            vec![
                "claude:sonnet".into(),
                "opencode:big".into(),
                "claude:sonnet".into(),
            ],
        );
    })
    .await;
    let run = fx.spawn("T-1").await;
    let relaunches = exhaust(&fx, run.id).await;
    assert_eq!(relaunches, 1, "sonnet -> big, then nothing unused is left");
    assert_eq!(
        fx.row(run.id).await.fail_kind.as_deref(),
        Some("failover_end")
    );
}

#[tokio::test]
async fn failover_launches_do_not_count_toward_the_dead_worker_cap() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "billing_error").await;
    failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
        .await
        .unwrap();
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    fx.store
        .set_program_status(run.id, None, None, None)
        .await
        .unwrap();
    for i in 0..3 {
        let r = kill_and_requeue(&fx, run.id).await;
        assert_eq!(r.relaunched, vec![run.id], "death {i} is within the cap");
    }
    let r = kill_and_requeue(&fx, run.id).await;
    assert_eq!(r.capped, vec![run.id]);
}

#[tokio::test]
async fn limited_until_is_cleared_by_relaunch_requeue_and_placement() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let until = Some(fx.now() + 1800);
    // owner relaunch
    fx.store.set_limited_until(run.id, until).await.unwrap();
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.rref("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.row(run.id).await.limited_until, None, "relaunch");
    // liveness requeue of a dead worker
    fx.store.set_limited_until(run.id, until).await.unwrap();
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let _ = fs::remove_file(
        fx.dir
            .path()
            .join("rex/alive")
            .join(l.block_id.as_deref().unwrap()),
    );
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
    // the limit wait is served first: not requeued at once on the same model
    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    fx.clock.advance(Duration::from_secs(1801));
    fx.pass(&none()).await;
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.limited_until, None, "requeue");
    // placement
    fx.store.set_limited_until(run.id, until).await.unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    assert_eq!(fx.row(run.id).await.limited_until, None, "placement");
}

#[tokio::test]
async fn blocked_run_finishes_its_wait() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 60))
        .await
        .unwrap();
    fx.pass(&none()).await;
    fx.run_for(120, &none()).await;
    assert_eq!(fx.row(run.id).await.limited_until, None);
}

#[tokio::test]
async fn used_entries_from_launch_not_run() {
    let fx = Fx::new().await;
    let run = fx.spawn_with("T-1", Some("opus")).await;
    // the run's model is edited after the launch: the launch still counts as opus
    fx.store
        .update_run_params(
            run.id,
            fleet_orchestrator::store::RunParams {
                model: Some("sonnet".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ls = fx.store.list_launches(run.id).await.unwrap();
    let mut cfg = cfg_of("account,model,runtime", &CHAIN);
    cfg.defaults.model = Some("sonnet".into());
    let used = failover::used_entries(&cfg, &ls);
    assert_eq!(
        used,
        vec![(cfg.defaults.runtime.clone(), Some("opus".to_string()))]
    );
    // a legacy launch with no runtime or model: the config default, never the run's values
    let mut legacy = ls.clone();
    legacy[0].runtime = None;
    legacy[0].model = None;
    assert_eq!(
        failover::used_entries(&cfg, &legacy),
        vec![(cfg.defaults.runtime.clone(), Some("sonnet".to_string()))]
    );
    // no default model known: the runtime alone
    cfg.defaults.model = None;
    assert_eq!(
        failover::used_entries(&cfg, &legacy),
        vec![(cfg.defaults.runtime.clone(), None)]
    );
}

#[tokio::test]
async fn default_model_launch_records_resolved_model() {
    let fx = Fx::with(|c| c.defaults.model = Some("haiku".into())).await;
    let run = fx.spawn_with("T-1", None).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.model.as_deref(), Some("haiku"));
    assert_eq!(l.runtime.as_deref(), Some(fx.cfg.defaults.runtime.as_str()));
}

#[tokio::test]
async fn manual_relaunch_after_a_deferral_clears_the_retry() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    rex_down(&fx, true);
    let o = fleet_orchestrator::protocol::SpawnOverrides::default();
    let r = ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o).await;
    assert!(matches!(r, Ok(None)), "{r:?}");
    assert!(retry_of(&fx, run.id).await.is_some(), "retry scheduled");
    // the operator relaunches by hand once Rex is back
    rex_down(&fx, false);
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.rref("T-1"), true, false, &o)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(retry_of(&fx, run.id).await, None, "cleared by the launch");
    // liveness now judges the run normally: no second relaunch when the backoff is over
    let launches = fx.store.list_launches(run.id).await.unwrap().len();
    fx.clock.advance(Duration::from_secs(61));
    fx.pass(&none()).await;
    assert_eq!(
        fx.store.list_launches(run.id).await.unwrap().len(),
        launches
    );
    assert_eq!(retry_of(&fx, run.id).await, None);
}

/// A clock that notes, at each reading, whether the run's lock was held.
struct LockProbe {
    clock: Arc<FakeClock>,
    lock: Arc<tokio::sync::Mutex<()>>,
    held: Mutex<Vec<bool>>,
}

impl Clock for LockProbe {
    fn now(&self) -> jiff::Timestamp {
        let held = self.lock.try_lock().is_err();
        self.held.lock().unwrap().push(held);
        self.clock.now()
    }

    fn monotonic(&self) -> Duration {
        self.clock.monotonic()
    }

    fn boot_time(&self) -> jiff::Timestamp {
        self.clock.boot_time()
    }
}

/// The retry's time is read between the deferred launch and the write of the retry key: whoever
/// gets the run's lock next must find the key already there.
#[tokio::test]
async fn a_deferred_relaunch_schedules_its_retry_under_the_run_lock() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    rex_down(&fx, true);
    let probe = Arc::new(LockProbe {
        clock: fx.clock.clone(),
        lock: fx.ctx.run_locks.lock_for(run.id),
        held: Mutex::default(),
    });
    let mut ctx = (*fx.ctx).clone();
    ctx.clock = probe.clone();
    let o = fleet_orchestrator::protocol::SpawnOverrides::default();
    ops::relaunch_or_fail(&ctx, &fx.rref("T-1"), &o)
        .await
        .unwrap();
    assert!(retry_of(&fx, run.id).await.is_some(), "retry scheduled");
    let held = probe.held.lock().unwrap().clone();
    assert!(!held.is_empty() && held.iter().all(|h| *h), "{held:?}");
}

#[tokio::test]
async fn closing_a_run_clears_its_retry() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    rex_down(&fx, true);
    let o = fleet_orchestrator::protocol::SpawnOverrides::default();
    ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o)
        .await
        .unwrap();
    assert!(retry_of(&fx, run.id).await.is_some());
    rex_down(&fx, false);
    ops::stop(&fx.ctx, &fx.rref("T-1")).await.unwrap();
    assert_eq!(retry_of(&fx, run.id).await, None);
}

#[test]
fn relaunch_backoff_doubles_to_thirty_minutes() {
    let v: Vec<i64> = (1..=8).map(ops::relaunch_backoff_secs).collect();
    assert_eq!(v, vec![60, 120, 240, 480, 960, 1800, 1800, 1800]);
}

#[tokio::test]
async fn failed_relaunch_one_item_per_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    rex_down(&fx, true);
    let o = Default::default();
    ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o)
        .await
        .unwrap();
    for _ in 0..3 {
        fx.clock.advance(Duration::from_secs(1900));
        fx.pass(&none()).await;
    }
    let got = items(&fx).await;
    assert_eq!(got, vec!["failover_relaunch".to_string()], "{got:?}");
    // it works again, then breaks again: a new streak, a new item once the first is resolved
    rex_down(&fx, false);
    fx.clock.advance(Duration::from_secs(1900));
    fx.pass(&none()).await;
    assert_eq!(retry_of(&fx, run.id).await, None);
}

#[tokio::test]
async fn permanent_relaunch_error_fails_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let o = fleet_orchestrator::protocol::SpawnOverrides {
        runtime: Some("nope".into()),
        ..Default::default()
    };
    let e = ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o)
        .await
        .expect_err("permanent");
    assert!(e.to_string().contains("unknown runtime"), "{e}");
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    assert_eq!(retry_of(&fx, run.id).await, None, "no retry");
    assert_eq!(
        *fx.rec.raised.lock().unwrap(),
        vec!["relaunch_refused".to_string()]
    );
    assert!(items(&fx).await.is_empty());
    fx.clock.advance(Duration::from_secs(4000));
    fx.pass(&none()).await;
    assert_eq!(fx.rec.raised.lock().unwrap().len(), 1, "once");
}

#[tokio::test]
async fn crash_between_params_and_queue_does_not_skip_entry() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    // The fault: the requeue's second step cannot apply (the run is not failed). The params
    // must not stay behind, or the next pass would read entry 2 as the dead launch's model
    // and skip to entry 3.
    let params = r#"{"priority":1000,"runtime":"claude","model":"opus"}"#;
    assert!(
        !fx.store
            .requeue_with_params(run.id, params, fx.now())
            .await
            .unwrap()
    );
    let row = fx.row(run.id).await;
    assert_eq!(row.model.as_deref(), Some("sonnet"), "params rolled back");
    assert_eq!(row.priority, 0);
    // after the restart a billing error then requeues onto entry 2, not 3
    error_status(&fx, &fx.row(run.id).await, "billing_error").await;
    let r = kill_and_requeue_no_start(&fx, run.id).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.model.as_deref(), Some("opus"));
    assert_eq!(row.priority, 1000);
    assert_eq!(row.fail_kind, None);
}

#[tokio::test]
async fn fault_after_params_update_rolls_the_params_back() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    error_status(&fx, &fx.row(run.id).await, "billing_error").await;
    // The fault lands after the UPDATE and before the transition. A non-atomic requeue would
    // leave the next entry's model and priority on the failed run, and the retry would read
    // them as the dead launch's and skip to entry 3.
    fx.store.fail_next_requeue_after_update();
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let _ = fs::remove_file(
        fx.dir
            .path()
            .join("rex/alive")
            .join(l.block_id.as_deref().unwrap()),
    );
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
    assert!(fx.live.pass(&fx.ctx, &none()).await.is_err());
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Failed);
    assert_eq!(row.model.as_deref(), Some("sonnet"), "params rolled back");
    assert_eq!(row.priority, 0);
    // the next pass (no fault) requeues onto entry 2
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.model.as_deref(), Some("opus"));
    assert_eq!(row.priority, 1000);
}

#[tokio::test]
async fn refusal_not_nudged_after_network_back() {
    let mut fx = Fx::new().await;
    let route = route_fake(&fx);
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    )
    .with_route_bin(route);
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "refusal").await;
    failover::on_status(&fx.ctx, &row, "error", Some("refusal"))
        .await
        .unwrap();
    fs::write(fx.down_flag(), "").unwrap();
    fx.run_for(120, &none()).await;
    fs::remove_file(fx.down_flag()).unwrap();
    fx.run_for(30, &none()).await;
    assert_eq!(fx.said("continue"), 0);
    assert!(fx.events("NUDGE").await.is_empty());
}

#[tokio::test]
async fn refused_run_going_idle_is_not_nudged() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let row = error_status(&fx, &run, "refusal").await;
    failover::on_status(&fx.ctx, &row, "error", Some("refusal"))
        .await
        .unwrap();
    // Claude raises idle_prompt at the prompt after the refused turn
    fx.store
        .set_program_status(run.id, Some("idle"), Some("idle_prompt"), None)
        .await
        .unwrap();
    fx.run_for(3 * 3600, &none()).await;
    assert_eq!(fx.said("Supervisor: no output"), 0);
    assert_eq!(fx.said("continue"), 0);
    assert!(fx.events("NUDGE").await.is_empty());
    assert_eq!(
        fx.row(run.id).await.waiting_reason.as_deref(),
        Some("paused: refusal")
    );
    // a new turn is real progress and releases the pause
    fx.store
        .set_program_status(run.id, Some("working"), None, None)
        .await
        .unwrap();
    fx.pass(&none()).await;
    assert!(fx.row(run.id).await.waiting_reason.is_none());
}

#[tokio::test]
async fn deferred_relaunch_keeps_a_blocked_run_blocked() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    // Rex answers the old tab's close and the new window, then goes away: the launch fails
    // after the run already moved to spawning
    let hook = fx.dir.path().join("rex/on_window");
    fs::write(&hook, "#!/bin/sh\ntouch \"$FAKE_REX_DIR/down\"\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let o = fleet_orchestrator::protocol::SpawnOverrides::default();
    let r = ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o).await;
    assert!(matches!(r, Ok(None)), "{r:?}");
    assert!(retry_of(&fx, run.id).await.is_some(), "retry scheduled");
    assert_eq!(
        fx.row(run.id).await.state,
        RunState::Blocked,
        "the question stays visible"
    );
}

fn accounts_of(n: &[&str]) -> Vec<String> {
    n.iter().map(|s| s.to_string()).collect()
}

#[test]
fn account_step_keeps_model() {
    let cfg = cfg_of("account,model,runtime", &CHAIN);
    let used = [("claude".to_owned(), Some("sonnet".to_owned()))];
    let hop = failover::next_hop(
        &cfg,
        "coder",
        "claude",
        Some("sonnet"),
        &used,
        &accounts_of(&["b", "c"]),
    )
    .unwrap();
    assert_eq!(
        (
            hop.runtime.as_str(),
            hop.model.as_deref(),
            hop.account.as_deref()
        ),
        ("claude", Some("sonnet"), Some("b"))
    );
    // no chain for the persona: the account step still works
    let none = cfg_of("account,model,runtime", &[]);
    let hop = failover::next_hop(&none, "coder", "claude", None, &[], &accounts_of(&["b"]));
    assert_eq!(hop.unwrap().account.as_deref(), Some("b"));
}

#[test]
fn account_step_skipped_without_other_account() {
    let cfg = cfg_of("account,model,runtime", &CHAIN);
    let hop = failover::next_hop(&cfg, "coder", "claude", Some("sonnet"), &[], &[]).unwrap();
    assert_eq!(hop.model.as_deref(), Some("opus"));
    assert_eq!(hop.account, None);
}

async fn limit_fx(on_limit: OnLimit) -> AccFx {
    AccFx::with(|t, cfg| {
        for (name, prio) in [("a", 1), ("b", 2)] {
            cfg.accounts.insert(
                name.into(),
                accounts_fx::claude_account(Some(t.join(format!("acc-{name}"))), prio),
            );
        }
        cfg.on_limit = on_limit;
        cfg.failover_chain.remove("coder");
    })
    .await
}

fn hhmm(at: i64) -> String {
    jiff::Timestamp::from_second(at)
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%H:%M")
        .to_string()
}

async fn limit_until(fx: &AccFx, name: &str) -> Option<i64> {
    fx.store
        .account_states()
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.name == name)
        .and_then(|s| s.limited_until)
}

async fn hit_limit(fx: &AccFx, id: i64, msg: &str) {
    fx.status(id, "error", Some("rate_limit"), Some(msg)).await;
    let row = fx.run(id).await;
    failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
        .await
        .unwrap();
}

#[tokio::test]
async fn rate_limit_marks_account_and_fails_over() {
    let fx = limit_fx(OnLimit::Failover).await;
    let run = fx.spawn(None).await;
    hit_limit(&fx, run.id, "limit hit, resets at 23:00").await;
    let until = limit_until(&fx, "a").await.expect("a limited");
    assert!(until > NOW);
    assert_eq!(hhmm(until), "23:00");
    assert_eq!(limit_until(&fx, "b").await, None);
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].account.as_deref(), Some("b"));
    assert_eq!(launches[1].model, launches[0].model);
    assert_eq!(launches[1].runtime, launches[0].runtime);
    // nobody asked for b: the run is not pinned to it
    assert_eq!(fx.run(run.id).await.account, None);
    assert_eq!(fx.events("ACCOUNT_LIMITED").await.len(), 1);
    // handoff is the default mode: the new worker is told what happened
    let inbox =
        std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.delivered.md")).unwrap();
    assert!(inbox.contains("from account a to account b"), "{inbox}");
}

#[tokio::test]
async fn rate_limit_wait_marks_account_only() {
    let fx = limit_fx(OnLimit::Wait).await;
    let run = fx.spawn(None).await;
    hit_limit(&fx, run.id, "boom").await;
    let wait = fx.cfg.liveness.limit_wait.as_secs() as i64;
    assert_eq!(limit_until(&fx, "a").await, Some(NOW + wait));
    assert_eq!(fx.run(run.id).await.limited_until, Some(NOW + wait));
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.launches(run.id).await.len(), 1);
}

#[tokio::test]
async fn all_limited_notifies_once() {
    let fx = limit_fx(OnLimit::Failover).await;
    let run = fx.spawn(None).await;
    fx.limit("b", NOW + 3600).await;
    hit_limit(&fx, run.id, "boom").await;
    hit_limit(&fx, run.id, "boom").await;
    // no account and no chain: the run waits, it does not fail
    let row = fx.run(run.id).await;
    assert_eq!(row.state, RunState::Running);
    assert!(row.limited_until.is_some());
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.events("ACCOUNT_LIMITED").await.len(), 1);
    let notes = fx.notes.0.lock().unwrap().clone();
    let want = format!("all claude accounts limited until {}", hhmm(NOW + 1800));
    assert_eq!(
        notes.iter().filter(|n| n.ends_with(&want)).count(),
        1,
        "{notes:?}"
    );
}

/// Every claude account limited: no hop to another claude model, the chain's other runtime.
#[tokio::test]
async fn all_limited_skips_models_of_that_runtime() {
    for (chain, hops) in [(&CHAIN[..], true), (&CHAIN[..2], false)] {
        let fx = Fx::with(|cfg| {
            for (name, prio) in [("a", 1), ("b", 2)] {
                cfg.accounts
                    .insert(name.into(), accounts_fx::claude_account(None, prio));
            }
            cfg.on_limit = OnLimit::Failover;
            cfg.failover_chain.insert(
                "coder".into(),
                chain.iter().map(|s| s.to_string()).collect(),
            );
        })
        .await;
        let run = fx.spawn("T-1").await;
        fleet_orchestrator::accounts::mark_limited(
            &*fx.store,
            "b",
            fx.now() + 3600,
            "test",
            fx.now(),
        )
        .await
        .unwrap();
        let row = error_status(&fx, &run, "rate_limit").await;
        failover::on_status(&fx.ctx, &row, "error", Some("rate_limit"))
            .await
            .unwrap();
        let row = fx.row(run.id).await;
        let launches = fx.store.list_launches(run.id).await.unwrap();
        assert_eq!(row.state, RunState::Running);
        if hops {
            assert_eq!(launches.len(), 2);
            assert_eq!(launches[1].runtime.as_deref(), Some("opencode"));
            assert_eq!(launches[1].model.as_deref(), Some("big"));
        } else {
            assert_eq!(launches.len(), 1);
            assert!(row.limited_until.is_some());
        }
    }
}

/// After an automatic hop, a later relaunch picks among all accounts again.
#[tokio::test]
async fn automatic_hop_does_not_pin_the_account() {
    let fx = limit_fx(OnLimit::Failover).await;
    let run = fx.spawn(None).await;
    hit_limit(&fx, run.id, "boom").await;
    fx.store
        .set_account_limited("a", None, None, NOW)
        .await
        .unwrap();
    fx.limit("b", NOW + 3600).await;
    fx.relaunch(Default::default()).await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[2].account.as_deref(), Some("a"));
}

#[tokio::test]
async fn deferred_account_hop_keeps_the_note_and_stays_unpinned() {
    let fx = limit_fx(OnLimit::Failover).await;
    let run = fx.spawn(None).await;
    fx.lose_rex_at_next_window();
    hit_limit(&fx, run.id, "boom").await;
    fx.restore_rex();
    fx.retry_pass().await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[2].account.as_deref(), Some("b"));
    assert_eq!(fx.run(run.id).await.account, None);
    let note = std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.now.md")).unwrap();
    assert!(note.contains("from account a to account b"), "{note}");
}

/// A pin yields to limit failover: the run leaves the limited account and is not pinned anew.
#[tokio::test]
async fn limit_hop_clears_a_pin_on_the_limited_account() {
    let fx = limit_fx(OnLimit::Failover).await;
    let run = fx.spawn(Some("a")).await;
    assert_eq!(run.account.as_deref(), Some("a"));
    hit_limit(&fx, run.id, "boom").await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].account.as_deref(), Some("b"));
    assert_eq!(fx.run(run.id).await.account, None);
}

/// Without an `account` step a model hop still never closes the worker for a launch that
/// cannot start: the pin on the limited account yields, or the entry is skipped.
#[tokio::test]
async fn model_hop_of_a_pinned_run_can_launch() {
    for b_free in [true, false] {
        let fx = AccFx::with(|t, cfg| {
            for (name, prio) in [("a", 1), ("b", 2)] {
                cfg.accounts.insert(
                    name.into(),
                    accounts_fx::claude_account(Some(t.join(format!("acc-{name}"))), prio),
                );
            }
            cfg.on_limit = OnLimit::Failover;
            cfg.failover = vec![config::FailoverStep::Model, config::FailoverStep::Runtime];
            cfg.failover_chain.insert(
                "coder".into(),
                vec!["claude:sonnet".into(), "claude:opus".into()],
            );
        })
        .await;
        let run = fx.spawn(Some("a")).await;
        if !b_free {
            fx.limit("b", NOW + 3600).await;
        }
        hit_limit(&fx, run.id, "boom").await;
        let row = fx.run(run.id).await;
        let launches = fx.launches(run.id).await;
        assert_eq!(row.state, RunState::Running, "b free: {b_free}");
        if b_free {
            assert_eq!(launches.len(), 2);
            assert_eq!(launches[1].account.as_deref(), Some("b"));
            assert_eq!(row.account, None);
        } else {
            assert_eq!(launches.len(), 1);
            assert_eq!(row.account.as_deref(), Some("a"));
        }
    }
}

async fn break_login(fx: &AccFx, id: i64, kind: &str) {
    fx.status(id, "error", Some(kind), Some("boom")).await;
    let row = fx.run(id).await;
    failover::on_status(&fx.ctx, &row, "error", Some(kind))
        .await
        .unwrap();
}

/// A broken login or billing on the preferred account blocks it like a limit does: the run ends
/// on the healthy one with its model, also after the block expired and the account is tried
/// again.
#[tokio::test]
async fn broken_account_is_blocked_and_the_run_stays_on_the_healthy_one() {
    for (chain, kind, pin) in [
        (&[][..], "authentication_failed", None),
        (&CHAIN[..2], "authentication_failed", None),
        (&CHAIN[..2], "billing_error", Some("a")),
    ] {
        let fx = AccFx::with(|t, cfg| {
            for (name, prio) in [("a", 1), ("b", 2)] {
                cfg.accounts.insert(
                    name.into(),
                    accounts_fx::claude_account(Some(t.join(format!("acc-{name}"))), prio),
                );
            }
            cfg.failover_chain.remove("coder");
            if !chain.is_empty() {
                cfg.failover_chain.insert(
                    "coder".into(),
                    chain.iter().map(|s| s.to_string()).collect(),
                );
            }
        })
        .await;
        let run = fx.spawn(pin).await;
        break_login(&fx, run.id, kind).await;
        let wait = fx.cfg.liveness.limit_wait.as_secs() as i64;
        assert_eq!(limit_until(&fx, "a").await, Some(NOW + wait), "{kind}");
        let states = fx.store.account_states().await.unwrap();
        assert!(format!("{states:?}").contains(kind), "{states:?}");

        // red CI, PR feedback, the owner: a plain relaunch stays on b
        fx.relaunch(Default::default()).await;
        // the block is over and the login still broken: a is tried once more, then b again
        fx.clock.advance(Duration::from_secs(wait as u64 + 1));
        fx.relaunch(Default::default()).await;
        break_login(&fx, run.id, kind).await;

        let launches = fx.launches(run.id).await;
        let accounts: Vec<_> = launches.iter().map(|l| l.account.as_deref()).collect();
        let want = ["a", "b", "b", "a", "b"].map(Some);
        assert_eq!(accounts, want, "{chain:?} {kind}");
        assert!(
            launches.iter().all(|l| l.model == launches[0].model),
            "{launches:?}"
        );
        let row = fx.run(run.id).await;
        assert_eq!(row.state, RunState::Running);
        assert_eq!(row.account, None);
    }
}

/// Every claude account broken: the chain skips claude's other models and takes the other
/// runtime, as for a limit.
#[tokio::test]
async fn broken_only_account_skips_models_of_that_runtime() {
    let fx = Fx::with(|cfg| {
        cfg.accounts
            .insert("a".into(), accounts_fx::claude_account(None, 1));
    })
    .await;
    let run = fx.spawn("T-1").await;
    let row = error_status(&fx, &run, "authentication_failed").await;
    failover::on_status(&fx.ctx, &row, "error", Some("authentication_failed"))
        .await
        .unwrap();
    let launches = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].runtime.as_deref(), Some("opencode"));
}

/// The login alert names the account and its command, once per account and 6 h.
#[tokio::test]
async fn login_alert_names_the_account_and_throttles_per_account() {
    let fx = limit_fx(OnLimit::Wait).await;
    let want = |name: &str| {
        format!(
            "Claude account problem (authentication_failed): account {name} needs a login: run \
             $FLEET_BIN account add {name} --runtime claude"
        )
    };
    let count = |name: &str| {
        let want = want(name);
        let notes = fx.notes.0.lock().unwrap();
        notes.iter().filter(|n| n.ends_with(&want)).count()
    };
    let run = fx.spawn(None).await;
    break_login(&fx, run.id, "authentication_failed").await;
    assert_eq!((count("a"), count("b")), (1, 0));
    // a healthy again by the owner's word, but still broken: no second alert inside 6 h
    fx.store
        .set_account_limited("a", None, None, NOW)
        .await
        .unwrap();
    fx.relaunch(Default::default()).await;
    break_login(&fx, run.id, "authentication_failed").await;
    assert_eq!((count("a"), count("b")), (1, 0));
    // the second account has its own window
    break_login(&fx, run.id, "authentication_failed").await;
    assert_eq!((count("a"), count("b")), (1, 1));
}

/// cswap owns the login of its accounts: the alert names its command.
#[tokio::test]
async fn login_alert_for_a_cswap_account_names_cswap_login() {
    let fx = AccFx::with(|_, cfg| {
        let mut a = accounts_fx::claude_account(None, 1);
        a.cswap = Some("2".into());
        cfg.accounts.insert("b".into(), a);
    })
    .await;
    fx.cswap_ok(&[fleet_orchestrator::cswap::CswapAccount {
        number: 2,
        email: "user2@example.com".into(),
        alias: None,
        pct: 10.0,
        resets_at: None,
        will_last: true,
        disabled: false,
        unknown_usage: None,
        api_key: false,
        active: false,
        five_hour: None,
    }]);
    let run = fx.spawn(None).await;
    break_login(&fx, run.id, "authentication_failed").await;
    let want = "account b needs a login: run cswap login 2";
    let notes = fx.notes.0.lock().unwrap();
    assert!(notes.iter().any(|n| n.ends_with(want)), "{notes:?}");
}

/// opencode reports an unavailable model as `billing_error`: that is no account problem, so the
/// account stays usable and the chain's next model runs.
#[tokio::test]
async fn opencode_billing_error_moves_to_the_next_model_and_blocks_no_account() {
    let fx = Fx::with(|cfg| {
        cfg.accounts.insert(
            "oc".into(),
            config::AccountCfg {
                runtime: "opencode".into(),
                integration: Some("x".into()),
                credential: Some("y".into()),
                ..Default::default()
            },
        );
        cfg.defaults.runtime = "opencode".into();
        cfg.failover_chain.insert(
            "coder".into(),
            vec!["opencode:m1".into(), "opencode:m2".into()],
        );
    })
    .await;
    let run = fx.spawn("T-1").await;
    let mut ran = Vec::new();
    let mut sessions = std::collections::HashSet::new();
    for _ in 0..3 {
        sessions.insert(fx.row(run.id).await.oc_session.unwrap());
        let last = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        ran.push(last.model.clone().unwrap_or_default());
        if ran.last().is_some_and(|m| m == "m2") {
            break;
        }
        let row = error_status(&fx, &run, "billing_error").await;
        failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
            .await
            .unwrap();
    }
    assert_eq!(ran.last().map(String::as_str), Some("m2"), "{ran:?}");
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert_eq!(fx.row(run.id).await.model.as_deref(), Some("m2"));
    // a resumed session would stay on the exhausted model: every model step starts a new one
    assert_eq!(sessions.len(), ran.len(), "{sessions:?} {ran:?}");
    let states = fx.store.account_states().await.unwrap();
    assert!(
        states.iter().all(|s| s.limited_until.is_none()),
        "{states:?}"
    );
}

struct GoReading(fleet_orchestrator::opencode::GoUsage);
impl fleet_orchestrator::opencode::OpencodeUsageSource for GoReading {
    fn snapshot(
        &self,
    ) -> std::collections::BTreeMap<String, fleet_orchestrator::opencode::OpencodeStatus> {
        [(
            "oc".to_owned(),
            fleet_orchestrator::opencode::OpencodeStatus::Usage(self.0.clone()),
        )]
        .into()
    }
}

/// The account's `limited_until` after the plugin reports `session.execution.failed` with
/// `error`, with the seconds now and the configured `limit_wait`.
async fn limit_after_failed(
    error: serde_json::Value,
    weekly_reset: Option<i64>,
) -> (Option<i64>, i64, i64) {
    let fx = Fx::with(|cfg| {
        cfg.accounts.insert(
            "oc".into(),
            config::AccountCfg {
                runtime: "opencode".into(),
                integration: Some("opencode".into()),
                credential: Some("y".into()),
                ..Default::default()
            },
        );
        cfg.defaults.runtime = "opencode".into();
        cfg.failover_chain
            .insert("coder".into(), vec!["opencode:m1".into()]);
    })
    .await;
    let run = fx.spawn("T-1").await;
    // the reading arrives after the launch, or selection would skip the account
    if let Some(reset) = weekly_reset {
        let window = |percent, resets_at| fleet_orchestrator::opencode::GoWindow {
            status: "ok".into(),
            percent,
            resets_at: Some(resets_at),
        };
        let now = fx.clock.now().as_second();
        let source = Arc::new(GoReading(fleet_orchestrator::opencode::GoUsage {
            rolling: window(0.0, now + 60),
            weekly: window(100.0, reset),
            monthly: window(0.0, now + 90 * 86_400),
        }));
        assert!(fx.ctx.opencode.set(source).is_ok());
    }
    let event = serde_json::json!({"type": "session.execution.failed", "data": {"error": error}});
    let actions = fleet_orchestrator::opencode::events::map_event(&event);
    let [fleet_orchestrator::opencode::events::OcAction::Status { state, kind, msg }] =
        &actions[..]
    else {
        panic!("{actions:?}")
    };
    assert_eq!(kind.as_deref(), Some("billing_error"), "{actions:?}");
    fx.store
        .set_program_status(run.id, Some(state), kind.as_deref(), msg.as_deref())
        .await
        .unwrap();
    let row = fx.row(run.id).await;
    failover::on_status(&fx.ctx, &row, state, kind.as_deref())
        .await
        .unwrap();
    let until = fx
        .store
        .account_states()
        .await
        .unwrap()
        .into_iter()
        .find(|s| s.name == "oc")
        .and_then(|s| s.limited_until);
    (
        until,
        fx.clock.now().as_second(),
        fx.cfg.liveness.limit_wait.as_secs() as i64,
    )
}

fn go_limit() -> serde_json::Value {
    serde_json::json!({"type": "provider.go-limit", "message": "OpenCode Go weekly usage limit reached. Switch to a free model."})
}

fn quota_exceeded() -> serde_json::Value {
    serde_json::json!({"type": "provider.quota", "message": "QuotaExceeded: monthly token quota exhausted", "status": 403})
}

#[tokio::test]
async fn an_opencode_used_up_error_limits_the_account_for_limit_wait() {
    for error in [go_limit(), quota_exceeded()] {
        let (until, now, wait) = limit_after_failed(error, None).await;
        assert_eq!(until, Some(now + wait));
    }
}

#[tokio::test]
async fn an_opencode_used_up_error_takes_the_reset_of_the_full_window() {
    let reset = T0.parse::<jiff::Timestamp>().unwrap().as_second() + 3 * 86_400;
    for error in [go_limit(), quota_exceeded()] {
        let (until, _, _) = limit_after_failed(error, Some(reset)).await;
        assert_eq!(until, Some(reset));
    }
}

#[tokio::test]
async fn an_opencode_billing_error_without_a_used_up_limit_limits_nothing() {
    for message in ["Model unavailable", "Insufficient balance"] {
        let error = serde_json::json!({"type": "provider.quota", "message": message});
        let (until, _, _) = limit_after_failed(error, None).await;
        assert_eq!(until, None, "{message}");
    }
}
