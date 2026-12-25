mod supervise_fx;
use supervise_fx::*;
mod fake_store;

use std::fs;
use std::time::Duration;

use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::{ReviewFilter, ReviewState};
use fleet_orchestrator::supervise::unseen::Unseen;
use fleet_orchestrator::supervise::{
    tree_cpu, wait_child, worktree_write_at, worktree_write_before,
};
use tempfile::TempDir;

#[test]
fn ps_parsing() {
    let ps = "1 0 1.5 10:00 claude\n2 1 40.0 00:10 cargo build\n3 2 2.0 01:10:00 sleep 100\n9 8 90.0 00:01 other\n";
    assert!((tree_cpu(ps, 1) - 43.5).abs() < 1e-9);
    let re = regex::Regex::new(r"(^|[ /])sleep ").unwrap();
    assert_eq!(wait_child(ps, 1, &re), Some(("sleep 100".into(), 4200)));
    assert_eq!(wait_child(ps, 9, &re), None);
    let ps2 = "1 0 0.0 1-00:00:00 claude\n2 1 0.0 2-03:04:05 gh run watch 5\n";
    let re2 = regex::Regex::new(r"gh (pr checks|run watch)").unwrap();
    assert_eq!(
        wait_child(ps2, 1, &re2),
        Some(("gh run watch 5".into(), 2 * 86_400 + 3 * 3600 + 4 * 60 + 5))
    );
}

#[test]
fn worktree_write_ignores_git_and_target() {
    let d = TempDir::new().unwrap();
    fs::create_dir_all(d.path().join(".git")).unwrap();
    fs::create_dir_all(d.path().join("target")).unwrap();
    fs::create_dir_all(d.path().join("src")).unwrap();
    for (f, t) in [
        ("src/a.rs", 100),
        (".git/x", 900),
        ("target/y", 900),
        ("b.txt", 300),
    ] {
        let p = d.path().join(f);
        fs::write(&p, "x").unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&p)
            .unwrap()
            .set_modified(st(t))
            .unwrap();
    }
    assert_eq!(worktree_write_at(d.path()).unwrap().as_second(), 300);
    assert!(worktree_write_at(&d.path().join("missing")).is_none());
    // a future-stamped file is dropped per file, the real write stays visible
    let fut = d.path().join("future.rs");
    fs::write(&fut, "x").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&fut)
        .unwrap()
        .set_modified(st(9000))
        .unwrap();
    assert_eq!(worktree_write_at(d.path()).unwrap().as_second(), 9000);
    assert_eq!(
        worktree_write_before(d.path(), 1000).unwrap().as_second(),
        300
    );
}

#[tokio::test]
async fn cpu_busy_after_nudge_is_not_stalled() {
    let (fx, rs) = nudged_then("1 0 1.0 10:00 claude\n2 1 80.0 00:10 cargo build\n", 11).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    assert!(fx.items("stalled").await.is_empty());
}

#[tokio::test]
async fn beat_in_ignore_window_then_cpu_busy_is_not_stalled() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    fx.run_for(10 * 60 + TICK, &none()).await;
    assert_eq!(fx.said(), 1);
    fx.run_for(10, &none()).await;
    fx.beat("T-1");
    fx.set_ps("1 0 1.0 10:00 claude\n2 1 80.0 00:10 cargo build\n");
    let rs = fx.run_for(11 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    assert!(fx.items("stalled").await.is_empty());
}

#[tokio::test]
async fn output_within_ignore_window_ignored() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    fx.run_for(10 * 60 + TICK, &none()).await;
    assert_eq!(fx.said(), 1);
    // the worker echoes the nudge 10 s later: not progress
    fx.run_for(10, &none()).await;
    fx.beat("T-1");
    let rs = fx.run_for(10 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1, "the echo did not restart the clock");
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test]
async fn output_after_ignore_window_counts() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    fx.run_for(40, &none()).await;
    fx.beat("T-1");
    let rs = fx.run_for(9 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn second_quiet_after_nudge_files_stalled_item() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.items("stalled").await.is_empty());
    let rs = fx.run_for(11 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1);
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["stalled".to_string()]);
    let items = fx.items("stalled").await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].run_id, Some(run.id));
    fx.run_for(10 * 60, &none()).await;
    assert_eq!(fx.items("stalled").await.len(), 1);
    assert_eq!(fx.said(), 1);
}

#[tokio::test]
async fn idle_events_not_progress() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.set_ps(IDLE_TABLE);
    fx.pass(&none()).await;
    let run = fx.row(1).await;
    for _ in 0..6 {
        fx.store
            .set_program_status(run.id, Some("idle"), None, None)
            .await
            .unwrap();
        fx.run_for(2 * 60, &none()).await;
    }
    assert_eq!(
        fx.said(),
        1,
        "repeated idle reports did not hold the nudge off"
    );
}

#[tokio::test]
async fn holder_busy_wait_counts() {
    let fx = Fx::new().await;
    let locks = holder_fx(&fx).await;
    fx.set_ps("1 0 1.0 10:00 claude\n5 1 60.0 00:10 cargo build\n");
    fx.run_for(25 * 60, &locks).await;
    assert!(fx.events("HOLDER_STALLED").await.is_empty());
    assert!(fx.items("holder_stalled").await.is_empty());
}

#[tokio::test]
async fn dead_holder_ignored() {
    let fx = Fx::new().await;
    let _ = holder_fx(&fx).await;
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    let held = fleet_orchestrator::liveness::live_holder_dirs([(
        pid,
        Some(fx.run_dir("T-1").display().to_string()),
    )]);
    assert!(held.is_empty(), "a dead holder is left to buildlock");
    fx.run_for(25 * 60, &held).await;
    assert!(fx.events("HOLDER_STALLED").await.is_empty());
    assert!(fx.items("holder_stalled").await.is_empty());
}

#[tokio::test]
async fn unseen_needs_two_absent_ticks_and_never_the_first_after_start() {
    use fleet_orchestrator::state::RunState;
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    set_state(&fx, run.id, RunState::Blocked).await;
    // fleetd just restarted: the manager has not resubscribed yet
    let u = Unseen::new();
    assert_eq!(u.pass(&fx.ctx).await.unwrap(), 0);
    let sub = fx
        .ctx
        .hub
        .subscribe(fleet_orchestrator::protocol::SubscribeParams {
            lanes: false,
            consumer: Some("manager:demo".into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: None,
            manager: None,
        });
    fx.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u.pass(&fx.ctx).await.unwrap(), 0);
    assert!(fx.items("unseen-blocked").await.is_empty(), "live manager");
    // gone for one tick, back again: the count resets
    drop(sub);
    fx.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u.pass(&fx.ctx).await.unwrap(), 0, "one absent tick");
    let _sub = fx
        .ctx
        .hub
        .subscribe(fleet_orchestrator::protocol::SubscribeParams {
            lanes: false,
            consumer: Some("manager:demo".into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: None,
            manager: None,
        });
    fx.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u.pass(&fx.ctx).await.unwrap(), 0);
    assert!(fx.items("unseen-blocked").await.is_empty());
    // a sleep skips its tick and restarts the count
    let fx2 = Fx::new().await;
    let r2 = fx2.spawn("T-1").await;
    set_state(&fx2, r2.id, RunState::Blocked).await;
    let u2 = warm_unseen(&fx2).await;
    fx2.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u2.pass(&fx2.ctx).await.unwrap(), 0, "one absent tick");
    fx2.clock.sleep(Duration::from_secs(600));
    assert_eq!(u2.pass(&fx2.ctx).await.unwrap(), 0, "woke: skipped");
    fx2.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u2.pass(&fx2.ctx).await.unwrap(), 0, "count restarted");
    fx2.clock.advance(Duration::from_secs(TICK));
    assert_eq!(u2.pass(&fx2.ctx).await.unwrap(), 1, "two absent ticks");
    assert_eq!(fx2.items("unseen-blocked").await.len(), 1);
}

#[tokio::test]
async fn unseen_skipped_with_manager_attached() {
    use fleet_orchestrator::state::RunState;
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    set_state(&fx, run.id, RunState::Blocked).await;
    let _sub = fx
        .ctx
        .hub
        .subscribe(fleet_orchestrator::protocol::SubscribeParams {
            lanes: false,
            consumer: Some("manager:demo".into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: None,
            manager: None,
        });
    assert!(fx.ctx.hub.is_attached("manager:demo"));
    let u = warm_unseen(&fx).await;
    assert_eq!(unseen_ticks(&fx, &u).await, 0);
    assert!(fx.items("unseen-blocked").await.is_empty());
}

fn follow(fx: &Fx, consumer: &str) -> impl Sized + use<> {
    fx.ctx
        .hub
        .subscribe(fleet_orchestrator::protocol::SubscribeParams {
            lanes: true,
            consumer: Some(consumer.into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: None,
            manager: None,
        })
}

/// A blocked run of `manager`.
async fn blocked(fx: &Fx, ticket: &str, manager: Option<&str>) {
    let run = fx.spawn(ticket).await;
    fx.store.set_run_manager(run.id, manager).await.unwrap();
    set_state(fx, run.id, fleet_orchestrator::state::RunState::Blocked).await;
}

#[tokio::test]
async fn unseen_accepts_either_manager() {
    let fx = Fx::new().await;
    blocked(&fx, "T-1", Some("alpha")).await;
    let u = warm_unseen(&fx).await;
    let own = follow(&fx, "manager:demo/alpha");
    assert_eq!(unseen_ticks(&fx, &u).await, 0, "its own manager");
    drop(own);
    let default = follow(&fx, "manager:demo");
    assert_eq!(unseen_ticks(&fx, &u).await, 0, "the default manager");
    drop(default);
    assert_eq!(unseen_ticks(&fx, &u).await, 1, "neither");
    assert_eq!(fx.items("unseen-blocked").await.len(), 1);
}

#[tokio::test]
async fn unseen_default_run_needs_the_default() {
    let fx = Fx::new().await;
    blocked(&fx, "T-1", None).await;
    blocked(&fx, "T-2", Some("alpha")).await;
    let u = warm_unseen(&fx).await;
    let _own = follow(&fx, "manager:demo/alpha");
    assert_eq!(unseen_ticks(&fx, &u).await, 1);
    let items = fx.items("unseen-blocked").await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].ticket, "T-1");
}

#[tokio::test]
async fn closing_a_run_closes_its_unseen_item_and_files_the_fyi() {
    use fleet_orchestrator::state::RunState;
    use fleet_orchestrator::store::Verdict;
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    set_state(&fx, run.id, RunState::Review).await;
    let u = warm_unseen(&fx).await;
    assert_eq!(unseen_ticks(&fx, &u).await, 1);
    let r = fleet_orchestrator::protocol::RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: fleet_orchestrator::paths::RunKind::Work,
    };
    fleet_orchestrator::ops::close(&fx.ctx, &r, Verdict::Pass, None)
        .await
        .unwrap();
    assert!(fx.items("unseen-review").await.is_empty());
    let all = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert_eq!(
        all.iter()
            .filter(|i| i.reason == "closed" && i.state == ReviewState::Fyi)
            .count(),
        1
    );
}

#[tokio::test]
async fn closing_with_a_stopped_verdict_still_closes_the_unseen_item() {
    use fleet_orchestrator::state::RunState;
    use fleet_orchestrator::store::Verdict;
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    set_state(&fx, run.id, RunState::Blocked).await;
    let u = warm_unseen(&fx).await;
    assert_eq!(unseen_ticks(&fx, &u).await, 1);
    let r = fleet_orchestrator::protocol::RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: fleet_orchestrator::paths::RunKind::Work,
    };
    fleet_orchestrator::ops::close(&fx.ctx, &r, Verdict::Stopped, None)
        .await
        .unwrap();
    assert!(fx.items("unseen-blocked").await.is_empty());
    assert_eq!(
        fx.events("review_changed").await.len(),
        2,
        "filed and closed"
    );
}

#[tokio::test]
async fn unseen_text_names_who_is_away() {
    let fx = Fx::new().await;
    blocked(&fx, "T-1", None).await;
    let u = warm_unseen(&fx).await;
    assert_eq!(unseen_ticks(&fx, &u).await, 1);
    blocked(&fx, "T-2", Some("alpha")).await;
    assert_eq!(unseen_ticks(&fx, &u).await, 1);
    // a default run while a named manager is there
    let other = Fx::new().await;
    blocked(&other, "T-1", None).await;
    let _alpha = follow(&other, "manager:demo/alpha");
    let u = warm_unseen(&other).await;
    assert_eq!(unseen_ticks(&other, &u).await, 1);
    let mut events = fx.events("unseen").await;
    events.extend(other.events("unseen").await);
    let text: Vec<String> = events
        .iter()
        .map(|e| e.payload.as_ref().unwrap().to_string())
        .collect();
    let want = [
        "T-1 is blocked and no manager is attached",
        "T-2 is blocked and neither manager alpha nor the default manager is attached",
        "T-1 is blocked and the default manager is not attached",
    ];
    assert_eq!(text.len(), want.len(), "{text:?}");
    for (got, want) in text.iter().zip(want) {
        assert!(got.contains(want), "{got} lacks {want}");
    }
}
