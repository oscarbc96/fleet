//! The hub supervises its own tabs only: placed runs belong to their host.

mod fake_store;
mod placed_fx;
mod support;

use std::collections::HashSet;
use std::time::Duration;

use fleet_orchestrator::janitor;
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::wire::{HostCall, LaunchRef, Signal, SignalBody, SignalEnvelope};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::protocol::HookStatusParams;
use fleet_orchestrator::rex::RexEvent;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{ReviewFilter, RunRow, Store};
use fleet_orchestrator::{failover, health, ops, reconcile};
use placed_fx::Fx;

async fn pass(fx: &Fx) {
    Liveness::with_ps_bin(fx.dir.path().join("no-ps"))
        .pass(&fx.ctx, &HashSet::new())
        .await
        .unwrap();
}

async fn startup(fx: &Fx) {
    reconcile::startup(
        &fx.ctx.hub,
        &*fx.ctx.notifier,
        &*fx.ctx.term,
        &*fx.ctx.clock,
    )
    .await
    .unwrap();
}

async fn event(fx: &Fx, ev: RexEvent) {
    reconcile::on_event(&fx.ctx.hub, &*fx.ctx.notifier, &*fx.ctx.term, ev)
        .await
        .unwrap();
}

async fn untouched(fx: &Fx, run: &RunRow) {
    let now = fx.run(run.id).await;
    assert_eq!(now.state, RunState::Running);
    assert_eq!(now.stalled_at, None);
    let ls = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(ls.len(), 1, "{ls:?}");
    assert_eq!(ls[0].ended_at, None);
    assert_eq!(ls[0].nudges, 0);
    assert!(fake_store::events(&fx.store).await.is_empty());
}

#[tokio::test]
async fn hub_supervision_skips_placed_runs() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    // no tab on the hub: nothing is lost
    startup(&fx).await;
    pass(&fx).await;
    untouched(&fx, &run).await;
    // a tab of the hub with the same window and block ids
    fx.rex_alive("b1");
    startup(&fx).await;
    pass(&fx).await;
    fx.clock.advance(Duration::from_secs(3600));
    pass(&fx).await;
    let session = Some("S-host".to_string());
    event(
        &fx,
        RexEvent::BlockClosed {
            session: None,
            block_id: "b1".into(),
        },
    )
    .await;
    event(
        &fx,
        RexEvent::WindowClosed {
            session: session.clone(),
            window_id: "w1".into(),
        },
    )
    .await;
    event(
        &fx,
        RexEvent::BlockExited {
            session: None,
            block_id: "b1".into(),
            code: 1,
        },
    )
    .await;
    untouched(&fx, &run).await;
    // startup reads the resume records of every local block; nothing else names these ids
    let calls: String = fx
        .rex_calls()
        .lines()
        .filter(|l| !l.contains("program_resume_records"))
        .collect();
    assert!(
        !calls.contains("b1") && !calls.contains("w1"),
        "the hub touched a tab of the same ids: {calls}"
    );
    let plan = janitor::plan(
        &*fx.store,
        &fx.cfg.janitor,
        &fx.ctx.paths,
        &Idle(fx.clock_s()),
    )
    .await
    .unwrap();
    assert!(format!("{plan:?}").find(&run.run_dir).is_none(), "{plan:?}");
    untouched(&fx, &run).await;
}

#[tokio::test]
#[ignore = "needs 10b"]
async fn placed_relaunch_retry_still_runs() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    fx.store
        .meta_set(&ops::relaunch_retry_key(run.id), "1:0")
        .await
        .unwrap();
    fx.link.answer(
        "relaunch",
        Err(fleet_orchestrator::Error::HostAway("x".into())),
    );
    pass(&fx).await;
    let n = fx
        .link
        .calls()
        .iter()
        .filter(|(_, c)| matches!(c, HostCall::Relaunch { .. } | HostCall::Spawn(_)))
        .count();
    assert_eq!(n, 1);
}

#[tokio::test]
async fn health_of_placed_run_reads_the_store() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    fx.clock.advance(Duration::from_secs(600));
    fx.row(&run, "vm", None).await;
    let seen = fx.clock_s();
    fx.clock.advance(Duration::from_secs(120));
    let h = health::build(
        &*fx.store,
        &fx.dir.path().join("claude"),
        fx.clock_s(),
        0,
        None,
    )
    .await
    .unwrap();
    assert_eq!(h.rows.len(), 1);
    assert_eq!(h.rows[0].last_signal, seen);
    assert_eq!(h.rows[0].quiet, 2);
}

async fn status(fx: &Fx, run: &RunRow, kind: &str) {
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let p = HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: launch.id,
        state: "error".into(),
        kind: Some(kind.into()),
        msg: Some("x".into()),
        entry: uuid::Uuid::new_v4().to_string(),
    };
    failover::after_status(&fx.ctx, &p).await;
    let row = fx.run(run.id).await;
    failover::on_status(&fx.ctx, &row, "error", Some(kind))
        .await
        .unwrap();
}

#[tokio::test]
async fn placed_status_skips_failover_and_idle() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    for kind in [
        "refusal",
        "authentication_failed",
        "billing_error",
        "rate_limit",
    ] {
        status(&fx, &run, kind).await;
    }
    let p = HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: format!("l-{}", run.id),
        state: "idle".into(),
        kind: None,
        msg: None,
        entry: uuid::Uuid::new_v4().to_string(),
    };
    fleet_orchestrator::opencode::driver::on_idle(&fx.ctx, &p).await;
    untouched(&fx, &run).await;
    assert_eq!(fx.run(run.id).await.limited_until, None);
    let items = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert!(items.is_empty(), "{items:?}");
    assert_eq!(fx.link.calls().len(), 0);
}

fn needs_owner(fx: &Fx, run: &RunRow, reason: &str) -> SignalEnvelope {
    SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: LaunchRef {
            run: run.id,
            launch_id: format!("l-{}", run.id),
            launch_n: 1,
        },
        ts_ms: fx.clock_s() * 1000,
        body: SignalBody::NeedsOwner {
            reason: reason.into(),
            text: "look at it".into(),
        },
    })
    .unwrap()
}

async fn send(fx: &Fx, s: SignalEnvelope) {
    apply_batch(&fx.ctx, None, None, "vm", vec![s])
        .await
        .unwrap();
}

async fn forwarded(reason: &str, want: &str) {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    let s = needs_owner(&fx, &run, reason);
    send(&fx, s.clone()).await;
    send(&fx, s).await;
    let items = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0].run_id, Some(run.id));
    assert_eq!(items[0].title, want);
    assert_eq!(items[0].note, "look at it");
}

#[tokio::test]
async fn forwarded_refusal_files_a_review_item() {
    forwarded("refusal/model", "refusal").await;
}

#[tokio::test]
async fn forwarded_login_files_a_review_item() {
    forwarded("claude-login/acct", "claude-login").await;
}

#[tokio::test]
async fn other_notices_file_no_item() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    let s = needs_owner(&fx, &run, "stuck/abc");
    send(&fx, s).await;
    let items = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert!(items.is_empty(), "{items:?}");
}

/// A probe that sees nothing live, without running `lsof`.
struct Idle(i64);

impl janitor::Probe for Idle {
    fn live_paths(&self) -> Option<Vec<std::path::PathBuf>> {
        Some(Vec::new())
    }
    fn lock_held(&self, _: &std::path::Path) -> bool {
        false
    }
    fn now(&self) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + Duration::from_secs(self.0 as u64)
    }
}
