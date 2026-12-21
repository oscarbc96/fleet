mod failover_fx;
use failover_fx::*;
mod fake_store;
mod opencode_db;

use std::fs;
use std::path::Path;
use std::time::Duration;

use fleet_orchestrator::config::{self};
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
