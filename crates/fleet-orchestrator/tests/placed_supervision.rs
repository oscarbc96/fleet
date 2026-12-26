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
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::HookStatusParams;
use fleet_orchestrator::rex::RexEvent;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{NewLaunch, ReviewFilter, RunRow, Store, Verdict};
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
async fn placed_block_does_not_own_a_hub_tab() {
    let fx = Fx::new().await;
    let new = fx.insert("T-1", RunKind::Work, None).await;
    fx.launched(new, Some("vm"), "b9").await;
    let new = fx.insert("T-2", RunKind::Work, None).await;
    let hub = fx.launched(new, None, "b2").await;
    fx.store
        .transition(hub.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    // a tab of the hub named after T-2, with the block id of the placed launch
    fx.rex_alive("b9");
    let labels = fx.dir.path().join("rex/labels");
    std::fs::create_dir_all(&labels).unwrap();
    std::fs::write(labels.join("w9"), "T-2 working").unwrap();
    fx.clock.advance(Duration::from_secs(3600));
    pass(&fx).await;
    // it may be T-2's worker: never requeued
    assert_eq!(fx.run(hub.id).await.state, RunState::Failed);
}

#[tokio::test]
async fn stalled_mark_of_a_placed_run_is_cleared() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    fx.store
        .set_stalled(run.id, Some(fx.clock_s()))
        .await
        .unwrap();
    pass(&fx).await;
    assert_eq!(fx.run(run.id).await.stalled_at, None);
}

#[tokio::test]
async fn network_back_does_not_nudge_a_placed_run() {
    use std::os::unix::fs::PermissionsExt;
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    let down = fx.dir.path().join("net-down");
    let route = fx.dir.path().join("route");
    let script = format!("#!/bin/sh\n[ ! -e '{}' ]\n", down.display());
    std::fs::write(&route, script).unwrap();
    std::fs::set_permissions(&route, std::fs::Permissions::from_mode(0o755)).unwrap();
    let live = Liveness::with_ps_bin(fx.dir.path().join("no-ps")).with_route_bin(route);
    // the outage starts long after the run's files were written, so the run was quiet through it
    fx.clock.advance(Duration::from_secs(40 * 365 * 86400));
    std::fs::write(&down, "").unwrap();
    live.pass(&fx.ctx, &HashSet::new()).await.unwrap();
    fx.clock.advance(Duration::from_secs(3600));
    std::fs::remove_file(&down).unwrap();
    live.pass(&fx.ctx, &HashSet::new()).await.unwrap();
    untouched(&fx, &run).await;
    assert!(fx.link.calls().is_empty(), "{:?}", fx.link.calls());
    assert!(!fx.run_dir(&run).join("inbox.md").exists());
}

#[tokio::test]
async fn idle_of_a_placed_opencode_run_is_ignored() {
    let fx = Fx::new().await;
    let mut new = fx.insert("T-1", RunKind::Work, None).await;
    new.runtime = Some("opencode".into());
    let run = fx.launched(new, Some("vm"), "b1").await;
    let id = format!("l-{}", run.id);
    // out of rounds: a hub run would be failed here
    fx.store.set_launch_round(&id, 1000).await.unwrap();
    let p = HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: id,
        state: "idle".into(),
        kind: None,
        msg: None,
        entry: uuid::Uuid::new_v4().to_string(),
    };
    fleet_orchestrator::opencode::driver::on_idle(&fx.ctx, &p).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

#[tokio::test]
async fn placed_relaunch_retry_still_runs() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    fx.spawnable(&run);
    fx.store
        .meta_set(&ops::relaunch_retry_key(run.id), "1:0")
        .await
        .unwrap();
    for method in ["relaunch", "spawn"] {
        let away = fleet_orchestrator::Error::HostAway("x".into());
        fx.link.answer(method, Err(away));
    }
    pass(&fx).await;
    let launches = || {
        fx.link
            .calls()
            .iter()
            .filter(|(_, c)| matches!(c, HostCall::Relaunch { .. } | HostCall::Spawn(_)))
            .count()
    };
    // the call may go out from a task of its own
    for _ in 0..support::polls(5) {
        if launches() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(launches(), 1);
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

/// Sent to the host, never answered: only the host can say what became of it.
#[tokio::test]
async fn silent_spawning_run_is_asked_about_again() {
    let fx = Fx::new().await;
    let new = fx.insert("T-1", RunKind::Work, None).await;
    let run = fx.store.insert_run(new).await.unwrap();
    fx.spawnable(&run);
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    fx.store
        .insert_launch(NewLaunch {
            id: "l-1".into(),
            run_id: run.id,
            host: Some("vm".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    fx.clock.advance(Duration::from_secs(301));
    // the host is away: the run waits for its hello
    fx.link.away("vm", "host vm down");
    pass(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    fx.link.back("vm");
    let answer = fx.link.hold("spawn");
    pass(&fx).await;
    pass(&fx).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let calls = fx.link.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    let HostCall::Spawn(spec) = &calls[0].1 else {
        panic!("{calls:?}")
    };
    assert_eq!(spec.at.launch_id, "l-1");
    drop(answer);
}

/// Moved from the hub to a host, and fleetd died before the new launch was recorded.
#[tokio::test]
async fn moved_run_without_its_launch_is_requeued_by_time_only() {
    let fx = Fx::new().await;
    let new = fx.insert("T-1", RunKind::Work, None).await;
    let run = fx.launched(new, None, "b1").await;
    let old = format!("l-{}", run.id);
    fx.store
        .end_launch(&old, Verdict::Stopped, None)
        .await
        .unwrap();
    for (to, why) in [
        (RunState::Spawning, Cause::RelaunchReplace),
        (RunState::Queued, Cause::SpawnAborted),
    ] {
        fx.store.transition(run.id, to, why, None).await.unwrap();
    }
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    // Rex is back: the launch may be on its way to the host
    startup(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Spawning);
    fx.clock.advance(Duration::from_secs(301));
    pass(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    assert!(fx.link.calls().is_empty());
}

/// An opencode launch waits for its first message on the host: a restart of the hub leaves it.
#[tokio::test]
async fn hub_restart_leaves_an_opencode_launch_of_a_host_alone() {
    for host in [Some("vm"), None] {
        let fx = Fx::new().await;
        let row = fx.insert("T-1", RunKind::Work, None).await;
        let new = fx.store.insert_run(row).await.unwrap().id;
        assert!(fx.store.place_run(new, Some("vm")).await.unwrap());
        assert!(fx.store.claim_queued(new).await.unwrap());
        fx.store
            .insert_launch(NewLaunch {
                id: "l-oc".into(),
                run_id: new,
                account: None,
                runtime: Some("opencode".into()),
                model: None,
                claude_home: None,
                // `None`: a launch of the hub from before the run moved
                host: host.map(Into::into),
            })
            .await
            .unwrap();
        fx.store
            .set_launch_rex("l-oc", Some("w1"), "b1")
            .await
            .unwrap();
        fx.rex_alive("b1");
        startup(&fx).await;
        assert_eq!(fx.run(new).await.state, RunState::Spawning, "{host:?}");
        let l = fx.store.latest_launch(new).await.unwrap().unwrap();
        assert_eq!(l.ended_at, None);
        assert!(fake_store::events(&fx.store).await.is_empty());
    }
}
