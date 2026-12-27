mod power_fx;
use power_fx::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_orchestrator::capacity::{no_spawn_next, no_spawn_reason};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::power::{Caffeinate, network_up, parse_pmset};
use fleet_orchestrator::queue::{self, sync_no_spawn};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::Store;

mod fake_store;
mod support;
use support::mem_store::MemStore;

#[test]
fn parse_pmset_ac() {
    let t = "Now drawing from 'AC Power'\n -InternalBattery-0 (id=1)\t100%; charged; 0:00 remaining present: true\n";
    assert_eq!(parse_pmset(t), (Some(true), Some(100.0)));
}

#[test]
fn parse_pmset_battery_15() {
    let t = "Now drawing from 'Battery Power'\n -InternalBattery-0 (id=1)\t15%; discharging; 1:02 remaining present: true\n";
    assert_eq!(parse_pmset(t), (Some(false), Some(15.0)));
    assert_eq!(parse_pmset("garbage"), (None, None));
    assert_eq!(
        parse_pmset("Now drawing from 'AC Power'\n"),
        (Some(true), None)
    );
}

#[test]
fn caffeinate_started_on_ac_with_workers_and_stopped() {
    let t = tempfile::tempdir().unwrap();
    let pidfile = t.path().join("pid");
    let args = t.path().join("args");
    let bin = recorder(t.path());
    let c = Caffeinate::with_bin(bin);
    c.sync(true);
    assert!(wait_for(|| std::fs::read_to_string(&args)
        .is_ok_and(|a| a.starts_with("-i -w ") && a.trim().len() > 6)));
    let pid: i32 = std::fs::read_to_string(&pidfile)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(alive(pid));
    // started once: a second sync keeps the same process
    c.sync(true);
    assert!(alive(pid));
    c.sync(false);
    assert!(wait_for(|| !alive(pid)));
    // and can start again
    std::fs::remove_file(&pidfile).unwrap();
    c.sync(true);
    assert!(wait_for(|| pidfile.exists()));
    c.sync(false);
}

#[test]
fn network_probe_uses_route_exit_status() {
    let t = tempfile::tempdir().unwrap();
    let up = script(t.path(), "route-up", "exit 0");
    let down = script(t.path(), "route-down", "exit 1");
    fleet_orchestrator::power::set_probe_limit(support::WAIT);
    // unknown until there is an answer; after one, a route that cannot start keeps it
    assert_eq!(network_up(&t.path().join("missing")), None);
    assert_eq!(network_up(&up), Some(true));
    assert_eq!(network_up(&down), Some(false));
    assert_eq!(network_up(&t.path().join("missing")), Some(false));
}

#[test]
fn power_cache_reads_once_per_ttl() {
    use fleet_orchestrator::power::PowerCache;
    let c = PowerCache::new(Duration::from_secs(30));
    let t0 = std::time::Instant::now();
    let reads = std::cell::Cell::new(0);
    let read = || {
        reads.set(reads.get() + 1);
        (Some(true), Some(80.0))
    };
    assert_eq!(c.get_at(t0, read), (Some(true), Some(80.0)));
    c.get_at(t0 + Duration::from_secs(29), read);
    assert_eq!(reads.get(), 1, "within the ttl");
    c.get_at(t0 + Duration::from_secs(31), read);
    assert_eq!(reads.get(), 2, "after the ttl");
}

#[test]
fn caffeinate_stops_when_the_last_live_run_ends() {
    use fleet_orchestrator::power::caffeinate_wanted;
    let t = tempfile::tempdir().unwrap();
    let pidfile = t.path().join("pid");
    let bin = recorder(t.path());
    let c = Caffeinate::with_bin(bin);
    c.sync(caffeinate_wanted(true, Some(true), 2));
    assert!(wait_for(|| pidfile.exists()));
    let pid: i32 = std::fs::read_to_string(&pidfile)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(alive(pid));
    c.sync(caffeinate_wanted(true, Some(true), 0));
    assert!(wait_for(|| !alive(pid)), "no live runs: the holder stops");
}

#[test]
fn ac_clears_immediately() {
    let p = power();
    assert!(!no_spawn_next(true, Some(true), Some(10.0), &p));
    assert!(!no_spawn_next(false, Some(true), Some(10.0), &p));
}

#[test]
fn unknown_power_keeps_state() {
    let p = power();
    assert!(no_spawn_next(true, None, None, &p));
    assert!(!no_spawn_next(false, None, None, &p));
    assert!(no_spawn_next(true, Some(false), None, &p));
}

#[test]
fn disabled_never_blocks() {
    let mut p = power();
    p.battery_no_spawn = false;
    assert!(!no_spawn_next(true, Some(false), Some(5.0), &p));
    assert!(!no_spawn_next(false, Some(false), Some(5.0), &p));
}

#[test]
fn reason_shows_configured_resume() {
    let mut p = power();
    p.battery_resume_pct = 40.0;
    assert_eq!(
        no_spawn_reason(Some(19.0), &p),
        "battery 19% (no spawn until AC or 40%)"
    );
}

#[tokio::test]
async fn spawn_queues_while_no_spawn() {
    let store = MemStore::new().await;
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = Sp::default();
    tick(&store, false, 19.0).await;
    let rep = pass(&store, battery(19.0), &sp).await;
    assert!(sp.0.lock().unwrap().is_empty());
    assert!(rep.failed.is_empty());
    assert_eq!(
        rep.waiting,
        vec![(id, "battery 19% (no spawn until AC or 25%)".to_string())]
    );
    assert_eq!(store.get(id).await.state, RunState::Queued);
    // still blocked at 22 %, starts once AC returns
    tick(&store, false, 22.0).await;
    pass(&store, battery(22.0), &sp).await;
    assert!(sp.0.lock().unwrap().is_empty());
    tick(&store, true, 22.0).await;
    let mut ac = battery(22.0);
    ac.on_ac = Some(true);
    pass(&store, ac, &sp).await;
    assert_eq!(*sp.0.lock().unwrap(), vec![id]);
    assert_eq!(kinds(&store).await, vec!["NO_SPAWN", "NO_SPAWN_CLEARED"]);
}

#[tokio::test]
async fn entry_notifies_once() {
    let store = MemStore::new().await;
    assert_eq!(
        tick(&store, false, 19.0).await.as_deref(),
        Some("Battery 19%: fleet spawn paused")
    );
    assert_eq!(tick(&store, false, 18.0).await, None);
    assert_eq!(kinds(&store).await, vec!["NO_SPAWN"]);
}

#[tokio::test]
async fn idle_tick_emits_entry_and_exit() {
    // nothing queued, no auto start: the tick alone drives the state
    let store = MemStore::new().await;
    assert!(tick(&store, false, 21.0).await.is_none());
    assert!(tick(&store, false, 19.0).await.is_some());
    assert!(tick(&store, true, 19.0).await.is_none());
    assert_eq!(kinds(&store).await, vec!["NO_SPAWN", "NO_SPAWN_CLEARED"]);
}

/// The detail of the last `NO_SPAWN_CLEARED` event.
async fn cleared_detail(store: &MemStore) -> String {
    store
        .s
        .events_after(0, Default::default(), 100)
        .await
        .unwrap()
        .into_iter()
        .rfind(|e| e.kind == "NO_SPAWN_CLEARED")
        .and_then(|e| Some(e.payload?["detail"].as_str()?.to_owned()))
        .expect("a NO_SPAWN_CLEARED event")
}

#[tokio::test]
async fn cleared_event_says_why() {
    let store = MemStore::new().await;
    tick(&store, false, 19.0).await;
    tick(&store, true, 1.0).await;
    assert_eq!(cleared_detail(&store).await, "on AC, battery 1%");

    tick(&store, false, 19.0).await;
    tick(&store, false, 25.0).await;
    assert_eq!(cleared_detail(&store).await, "battery 25%");

    tick(&store, false, 19.0).await;
    let dir = tempfile::TempDir::new().unwrap();
    let clock = Arc::new(fleet_orchestrator::clock::FakeClock::new(
        "2026-12-21T10:00:00Z".parse().unwrap(),
    ));
    let hub = Hub::new(fake_store::open(dir.path(), clock.clone()).await, clock);
    let mut off = power();
    off.battery_no_spawn = false;
    // on AC too: the setting is why the hold ended, whatever the power says
    sync_no_spawn(&store.s, &hub, Some(true), Some(19.0), &off)
        .await
        .unwrap();
    assert_eq!(cleared_detail(&store).await, "turned off in config");
}

#[tokio::test]
async fn ac_return_then_unplug_at_22_is_not_blocked() {
    let store = MemStore::new().await;
    tick(&store, false, 19.0).await;
    tick(&store, true, 60.0).await;
    tick(&store, false, 22.0).await;
    assert_eq!(queue::no_spawn_reason_now(&store.s).await.unwrap(), None);
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = Sp::default();
    pass(&store, battery(22.0), &sp).await;
    assert_eq!(*sp.0.lock().unwrap(), vec![id]);
}

#[tokio::test]
async fn no_spawn_wakes_followers_as_a_judgment_event() {
    use fleet_orchestrator::protocol::SubscribeParams;
    let dir = tempfile::TempDir::new().unwrap();
    let clock = Arc::new(fleet_orchestrator::clock::FakeClock::new(
        "2026-12-21T10:00:00Z".parse().unwrap(),
    ));
    let store = fake_store::open(dir.path(), clock.clone()).await;
    let hub = Hub::new(store.clone(), clock);
    let (mut rx, _ack) = hub.subscribe(SubscribeParams {
        lanes: false,
        consumer: None,
        project: None,
        judgment_only: true,
        tail: None,
        manager: None,
    });
    // a live subscription starts at the newest event: a sentinel tells us it is positioned
    let t0 = Instant::now();
    loop {
        hub.emit(fleet_orchestrator::events::EventKind::NeedsOwner.new_event(
            Some("demo"),
            None,
            None,
            "sentinel",
        ))
        .await
        .unwrap();
        assert!(t0.elapsed() < support::WAIT, "no sentinel event");
        if let Ok(Some(v)) = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await
            && v.to_string().contains("sentinel")
        {
            break;
        }
    }
    sync_no_spawn(&*store, &hub, Some(false), Some(10.0), &power())
        .await
        .unwrap();
    loop {
        let v = tokio::time::timeout(support::WAIT, rx.recv())
            .await
            .expect("a judgment follower sees NO_SPAWN without waiting for a poll")
            .unwrap();
        if v.to_string().contains("NO_SPAWN") {
            break;
        }
    }
}

#[tokio::test]
async fn bounded_power_read_times_out_and_keeps_the_last_state() {
    let t = tempfile::tempdir().unwrap();
    let hung = script(t.path(), "pmset", "sleep 3");
    let t0 = Instant::now();
    let v = fleet_orchestrator::power::read_power_bounded(hung, Duration::from_millis(200)).await;
    assert_eq!(v, (None, None));
    assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());
    // the hung read is still running: a second call returns at once instead of piling up
    let t1 = Instant::now();
    let again = script(t.path(), "pmset2", "echo \"Now drawing from 'AC Power'\"");
    let v = fleet_orchestrator::power::read_power_bounded(again, Duration::from_millis(200)).await;
    assert_eq!(v, (None, None));
    assert!(t1.elapsed() < Duration::from_millis(500));
}
