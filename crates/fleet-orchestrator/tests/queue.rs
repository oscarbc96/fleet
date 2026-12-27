mod accounts_fx;
mod fake_store;
mod queue_fx;
use accounts_fx::{AccFx, NOW};
use queue_fx::*;

use fleet_orchestrator::config::{ExecLevel, MaxWorkers};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::{HostState, NoHosts};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{RunId, RunRow, Store};

mod support;
use support::mem_store::MemStore;

#[tokio::test]
async fn oldest_first() {
    let store = MemStore::new().await;
    let b = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 0, 5)
        .await;
    let a = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 10)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, roomy(), &sp).await;
    assert_eq!(sp.started(), vec![b, a]);
}

#[tokio::test]
async fn priority_beats_age() {
    let store = MemStore::new().await;
    let _old = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let hi = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 5, 99)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, sample(4.5, 0.0), &sp).await; // exactly one local slot
    assert_eq!(sp.started(), vec![hi]);
}

#[tokio::test]
async fn light_run_fits_when_local_full() {
    let store = MemStore::new().await;
    let local = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let light = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Light, 0, 2)
        .await;
    // local slots 0 (load at cap), light slots from memory only: cpu also gates local only
    let sp = FakeSpawner::default();
    run_pass(&store, sample(7.5, 7.5), &sp).await;
    assert_eq!(sp.started(), vec![light]);
    let why = store.get(local).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: cpu load 7.5 >= "), "{why}");
}

#[tokio::test]
async fn full_machine_ends_pass() {
    let store = MemStore::new().await;
    let a = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let b = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Light, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    let rep = run_pass(&store, sample(1.0, 0.0), &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(rep.waiting.len(), 2);
    let why = store.get(a).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory "), "{why}");
    let why = store.get(b).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory "), "{why}");
}

#[tokio::test]
async fn project_cap_skips() {
    let capc = cfg().capacity;
    let store = MemStore::new().await;
    store
        .add("capped", "T-0", RunState::Running, ExecLevel::Local, 0, 0)
        .await;
    let held = store
        .add("capped", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let free = store
        .add("other", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    let cap1 = |p: &str| {
        let mut c = cfg();
        if p == "capped" {
            c.requires.max_workers = Some(MaxWorkers::Count(1));
        }
        c
    };
    pass_with(
        &store.s,
        &FakeSampler(roomy()),
        &cap1,
        &clock(),
        &sp,
        &capc,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(sp.started(), vec![free]);
    assert_eq!(
        store.get(held).await.waiting_reason.as_deref(),
        Some("project cap 1")
    );
}

#[tokio::test]
async fn requirement_holds_back() {
    let capc = cfg().capacity;
    let store = MemStore::new().await;
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let strict = |_: &str| {
        let mut c = cfg();
        c.requires.min_free_gb = Some(50.0);
        c
    };
    let rep = pass_with(
        &store.s,
        &FakeSampler(roomy()),
        &strict,
        &clock(),
        &sp,
        &capc,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert!(sp.started().is_empty());
    let reason = store.get(id).await.waiting_reason.unwrap();
    assert!(reason.starts_with("waiting: memory"), "{reason}");
    assert_eq!(rep.waiting, vec![(id, reason)]);
}

#[tokio::test]
async fn started_run_clears_reason_and_is_claimed() {
    let store = MemStore::new().await;
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, roomy(), &sp).await;
    let r = store.get(id).await;
    assert_eq!(r.state, RunState::Spawning);
    assert_eq!(r.waiting_reason, None);
}

#[tokio::test]
async fn claimed_once() {
    let capc = cfg().capacity;
    let store = MemStore::new().await;
    store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let s = FakeSampler(roomy());
    let (ra, rb) = (RecentSpawns::default(), RecentSpawns::default());
    let (c1, c2) = (clock(), clock());
    let f = |_: &str| cfg();
    let (a, b) = tokio::join!(
        pass_with(&store.s, &s, &f, &c1, &sp, &capc, &ra, &NoHosts, &|_| None),
        pass_with(&store.s, &s, &f, &c2, &sp, &capc, &rb, &NoHosts, &|_| None)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(sp.started().len(), 1);
}

#[tokio::test]
async fn recent_spawns_consume_memory() {
    let capc = cfg().capacity;
    let store = MemStore::new().await;
    store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    let recent = RecentSpawns::default();
    let s = FakeSampler(sample(6.0, 0.0)); // 2 slots
    let f = |_: &str| cfg();
    let c = clock();
    pass_with(&store.s, &s, &f, &c, &sp, &capc, &recent, &NoHosts, &|_| {
        None
    })
    .await
    .unwrap();
    assert_eq!(sp.started().len(), 2);
    store
        .add("p", "T-3", RunState::Queued, ExecLevel::Local, 0, 3)
        .await;
    pass_with(&store.s, &s, &f, &c, &sp, &capc, &recent, &NoHosts, &|_| {
        None
    })
    .await
    .unwrap();
    assert_eq!(sp.started().len(), 2, "recent spawns reserve memory");
}

#[tokio::test]
async fn light_spawns_leave_local_slots() {
    let capc = cfg().capacity;
    let store = MemStore::new().await;
    store
        .add("p", "L-1", RunState::Queued, ExecLevel::Light, 1, 1)
        .await;
    store
        .add("p", "L-2", RunState::Queued, ExecLevel::Light, 1, 2)
        .await;
    let sp = FakeSpawner::default();
    let recent = RecentSpawns::default();
    let s = FakeSampler(sample(7.5, 0.0)); // 3 slots, 2 after two live light workers
    let f = |_: &str| cfg();
    let c = clock();
    pass_with(&store.s, &s, &f, &c, &sp, &capc, &recent, &NoHosts, &|_| {
        None
    })
    .await
    .unwrap();
    assert_eq!(sp.started().len(), 2);
    let l1 = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 3)
        .await;
    let l2 = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 0, 4)
        .await;
    pass_with(&store.s, &s, &f, &c, &sp, &capc, &recent, &NoHosts, &|_| {
        None
    })
    .await
    .unwrap();
    assert_eq!(
        &sp.started()[2..],
        &[l1, l2],
        "light starts do not shrink local slots"
    );
}

#[tokio::test]
async fn light_runs_do_not_count_toward_hard_max() {
    let store = MemStore::new().await;
    for i in 0..3 {
        store
            .add(
                "p",
                &format!("L-{i}"),
                RunState::Running,
                ExecLevel::Light,
                0,
                i,
            )
            .await;
    }
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 9)
        .await;
    let sp = FakeSpawner::default();
    let mut c = cfg();
    c.capacity.hard_max = 1;
    c.capacity.light_worker_gb = 0.0;
    let capc = c.capacity.clone();
    let f = |_: &str| c.clone();
    pass_with(
        &store.s,
        &FakeSampler(roomy()),
        &f,
        &clock(),
        &sp,
        &capc,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(sp.started(), vec![id]);
}

#[tokio::test]
async fn capacity_recomputed_after_each_start() {
    let store = MemStore::new().await;
    let light = store
        .add("p", "L-1", RunState::Queued, ExecLevel::Light, 1, 1)
        .await;
    let a = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    // free 4.9: (4.9-3)/1.5 = 1 local slot; the light start takes 0.5 GB, leaving 0 in the same pass.
    let mut c = cfg();
    c.capacity.light_min_free_gb = 0.5;
    let capc = c.capacity.clone();
    let f = |_: &str| c.clone();
    pass_with(
        &store.s,
        &FakeSampler(sample(4.9, 0.0)),
        &f,
        &clock(),
        &sp,
        &capc,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(sp.started(), vec![light]);
    let why = store.get(a).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory "), "{why}");
}

#[tokio::test]
async fn disk_gate_is_named_with_its_numbers() {
    let store = MemStore::new().await;
    let a = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let mut low = roomy();
    low.disk_free_gb = 12.0;
    let sp = FakeSpawner::default();
    run_pass(&store, low, &sp).await;
    assert!(sp.started().is_empty());
    let min = cfg().capacity.min_disk_gb;
    assert_eq!(
        store.get(a).await.waiting_reason,
        Some(format!("waiting: disk 12 GB free < {min:.0} GB"))
    );
}

#[tokio::test]
async fn hard_max_names_the_live_count() {
    let store = MemStore::new().await;
    let hard = cfg().capacity.hard_max;
    for i in 0..hard {
        store
            .add(
                "p",
                &format!("L-{i}"),
                RunState::Running,
                ExecLevel::Local,
                0,
                1,
            )
            .await;
    }
    let a = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, sample(64.0, 0.0), &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(a).await.waiting_reason,
        Some(format!(
            "waiting: local slot ({hard} of {hard} workers live)"
        ))
    );
}

#[tokio::test]
async fn live_counts_match_the_queue_definition() {
    let store = MemStore::new().await;
    store
        .add("p", "T-1", RunState::Running, ExecLevel::Local, 0, 1)
        .await;
    store
        .add("p", "T-2", RunState::Running, ExecLevel::Light, 0, 2)
        .await;
    store
        .add("p", "T-3", RunState::Queued, ExecLevel::Local, 0, 3)
        .await;
    let open = store
        .s
        .list_runs(fleet_orchestrator::store::RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(fleet_orchestrator::queue::live_counts(&open), (1, 1));
    store.add_remote("p", "T-4", RunState::Running, "vm").await;
    let open = store
        .s
        .list_runs(fleet_orchestrator::store::RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(fleet_orchestrator::queue::live_counts(&open), (1, 1));
    assert_eq!(fleet_orchestrator::queue::remote_live(&open), 1);
}

#[tokio::test]
async fn fair_share_alternates_projects() {
    let store = MemStore::new().await;
    store
        .add("a", "L-1", RunState::Running, ExecLevel::Local, 0, 1)
        .await;
    store
        .add("a", "L-2", RunState::Running, ExecLevel::Local, 0, 2)
        .await;
    let a = store
        .add("a", "T-1", RunState::Queued, ExecLevel::Local, 0, 3)
        .await;
    let b = store
        .add("b", "T-1", RunState::Queued, ExecLevel::Local, 0, 4)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, sample(4.5, 0.0), &sp).await; // one free slot
    assert_eq!(sp.started(), vec![b]);
    assert_eq!(store.get(a).await.state, RunState::Queued);
}

#[tokio::test]
async fn weight_two_gets_twice_the_share() {
    let store = MemStore::new().await;
    let b1 = store
        .add("b", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let _b2 = store
        .add("b", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let _b3 = store
        .add("b", "T-3", RunState::Queued, ExecLevel::Local, 0, 3)
        .await;
    let a1 = store
        .add("a", "T-1", RunState::Queued, ExecLevel::Local, 0, 4)
        .await;
    let a2 = store
        .add("a", "T-2", RunState::Queued, ExecLevel::Local, 0, 5)
        .await;
    let _a3 = store
        .add("a", "T-3", RunState::Queued, ExecLevel::Local, 0, 6)
        .await;
    let sp = FakeSpawner::default();
    let f = |p: &str| {
        let mut c = cfg();
        if p == "a" {
            c.weight = 2.0;
        }
        c
    };
    run_pass_cfg(&store, roomy(), &sp, &f).await; // three slots
    assert_eq!(sp.started(), vec![b1, a1, a2]);
}

#[tokio::test]
async fn priority_still_first() {
    let store = MemStore::new().await;
    store
        .add("a", "L-1", RunState::Running, ExecLevel::Local, 0, 1)
        .await;
    let _b = store
        .add("b", "T-1", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let a = store
        .add("a", "T-1", RunState::Queued, ExecLevel::Local, 5, 3)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, sample(4.5, 0.0), &sp).await;
    assert_eq!(sp.started(), vec![a]);
}

#[tokio::test]
async fn on_battery_holds_when_required() {
    let store = MemStore::new().await;
    let r = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let mut s = roomy();
    s.on_ac = Some(false);
    s.battery_pct = Some(50.0);
    let f = cfg_with(|c| c.requires.on_ac = Some(true));
    run_pass_cfg(&store, s.clone(), &sp, &f).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: on battery")
    );
    // not required: battery alone never refuses
    run_pass(&store, s, &sp).await;
    assert_eq!(sp.started(), vec![r]);
}

#[tokio::test]
async fn network_down_holds() {
    let store = MemStore::new().await;
    let r = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let mut s = roomy();
    s.network_up = Some(false);
    run_pass(&store, s, &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: network down")
    );
}

#[tokio::test]
async fn unknown_power_never_refuses() {
    let store = MemStore::new().await;
    let r = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let f = cfg_with(|c| c.requires.on_ac = Some(true));
    run_pass_cfg(&store, roomy(), &sp, &f).await; // on_ac, network_up are None
    assert_eq!(sp.started(), vec![r]);
}

// ---- remote host capacity ----

#[tokio::test]
async fn remote_run_starts_when_host_up() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![r]);
}

#[tokio::test]
async fn host_down_keeps_run_queued() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let local = store
        .add("q", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    host_pass(
        &store,
        roomy(),
        HostState::Unreachable("no route".into()),
        None,
        &sp,
    )
    .await;
    assert_eq!(
        sp.started(),
        vec![local],
        "remote never started or run locally"
    );
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: host vm unreachable")
    );
    assert_eq!(store.get(r).await.state, RunState::Queued);
}

#[tokio::test]
async fn unknown_host_not_sampled_yet() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), HostState::Unknown, None, &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: host vm not sampled yet")
    );
}

#[tokio::test]
async fn host_full_waits() {
    let store = MemStore::new().await;
    store.add_remote("p", "T-1", RunState::Running, "vm").await;
    let r = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 150.0), Some(1), &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: host vm full (1 of 1 runs)")
    );
}

#[tokio::test]
async fn host_disk_low_waits() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 5.0), None, &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.contains("host vm") && why.contains("disk"), "{why}");
}

#[tokio::test]
async fn low_local_memory_holds_a_remote_run() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    // Mac memory below the light minimum, though the host is fine.
    host_pass(&store, sample(3.5, 0.0), host_up(16.0, 150.0), None, &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory"), "{why}");
}

#[tokio::test]
async fn low_local_disk_holds_a_remote_run() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    let mut mac = roomy();
    mac.disk_free_gb = 5.0;
    host_pass(&store, mac, host_up(16.0, 150.0), None, &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: disk 5 GB"), "{why}");
}

/// Fill the light class with light runs.
async fn fill_light(store: &MemStore) {
    for i in 0..cfg().capacity.light_max {
        let ticket = format!("L-{i}");
        store
            .add("p", &ticket, RunState::Running, ExecLevel::Light, 0, 0)
            .await;
    }
}

#[tokio::test]
async fn remote_run_starts_with_light_slots_full() {
    let store = MemStore::new().await;
    fill_light(&store).await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, sample(16.0, 0.0), host_up(16.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![r]);
}

#[tokio::test]
async fn live_remote_runs_leave_light_slots_to_reviews() {
    let store = MemStore::new().await;
    for i in 0..cfg().capacity.light_max + 3 {
        let ticket = format!("R-{i}");
        store
            .add_remote("p", &ticket, RunState::Running, "vm")
            .await;
    }
    let review = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Light, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    host_pass(&store, sample(32.0, 0.0), host_up(16.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![review]);
}

#[tokio::test]
async fn host_reason_shows_when_local_slots_are_full() {
    let store = MemStore::new().await;
    fill_light(&store).await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    // load at the cap: no local slot either
    host_pass(&store, sample(16.0, 7.5), host_up(16.0, 5.0), None, &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: host vm disk"), "{why}");
}

#[tokio::test]
async fn full_host_holds_remote_runs_only() {
    let store = MemStore::new().await;
    store.add_remote("p", "T-1", RunState::Running, "vm").await;
    let r = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let light = store
        .add("p", "T-3", RunState::Queued, ExecLevel::Light, 0, 3)
        .await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 150.0), Some(1), &sp).await;
    assert_eq!(sp.started(), vec![light]);
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: host vm full (1 of 1 runs)")
    );
}

#[tokio::test]
async fn no_spawn_holds_a_remote_run() {
    let store = MemStore::new().await;
    let key = fleet_orchestrator::queue::NO_SPAWN_KEY;
    let reason = "battery 10% (no spawn until AC or 25%)";
    store.s.meta_set(key, reason).await.unwrap();
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 150.0), None, &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(store.get(r).await.waiting_reason.as_deref(), Some(reason));
}

#[tokio::test]
async fn remote_agents_still_use_memory_of_local_slots() {
    let store = MemStore::new().await;
    // 4.5 GB free after the reserve, 2 GB of it held by four remote agents: one local slot
    for i in 0..4 {
        let ticket = format!("R-{i}");
        store
            .add_remote("p", &ticket, RunState::Running, "vm")
            .await;
    }
    let first = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(16.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![first]);
}

#[tokio::test]
async fn remote_starts_count_in_the_recent_memory_allowance() {
    let store = MemStore::new().await;
    // 2.5 GB free after the reserve, 0.5 GB per recent start, 2 GB minimum: two starts
    for i in 0..3 {
        let ticket = format!("T-{i}");
        store.add_remote("p", &ticket, RunState::Queued, "vm").await;
    }
    let sp = FakeSpawner::default();
    let rep = host_pass(&store, sample(5.5, 0.0), host_up(64.0, 150.0), Some(9), &sp).await;
    assert_eq!(sp.started().len(), 2);
    assert!(rep.waiting[0].1.starts_with("waiting: memory"), "{rep:?}");
}

#[tokio::test]
async fn two_remote_runs_respect_host_max_within_one_pass() {
    let store = MemStore::new().await;
    store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    let rep = host_pass(&store, roomy(), host_up(16.0, 150.0), Some(1), &sp).await;
    assert_eq!(sp.started().len(), 1);
    assert_eq!(rep.waiting.len(), 1);
    assert!(rep.waiting[0].1.starts_with("waiting: host vm full"));
}

#[tokio::test]
async fn host_memory_gate_counts_runs_started_since_the_sample() {
    let store = MemStore::new().await;
    // 5 GB free after the reserve: one run at the default 4 GB estimate, not two
    let a = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let b = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(8.0, 150.0), None, &sp).await;
    assert_eq!(sp.started().len(), 1, "second run waits on host memory");
    let waiting = if sp.started() == vec![a] { b } else { a };
    let why = store.get(waiting).await.waiting_reason.unwrap();
    assert!(why.contains("host vm") && why.contains("memory"), "{why}");
    assert_eq!(
        why,
        "waiting: host vm memory 5.0 GB free after reserve - 4.0 GB for 1 recent start \
         = 1.0 GB, 1.5 GB per worker"
    );
}

#[tokio::test]
async fn run_gb_does_not_tighten_the_base_host_slot_math() {
    let store = MemStore::new().await;
    // 3 GB free after the reserve: one run at the machine's 1.5 GB per worker, though the
    // per-run estimate for a run placed after the sample is 4 GB
    let a = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, roomy(), host_up(6.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![a]);
}

#[tokio::test]
async fn fair_share_does_not_load_the_config_per_comparison() {
    let store = MemStore::new().await;
    for i in 0..8 {
        store
            .add(
                "p",
                &format!("T-{i}"),
                RunState::Queued,
                ExecLevel::Local,
                0,
                i + 1,
            )
            .await;
    }
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let sp = FakeSpawner::default();
    pass_with(
        &store.s,
        &FakeSampler(sample(40.0, 0.0)),
        &|_| {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            cfg()
        },
        &clock(),
        &sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(sp.started().len(), 8);
    let n = calls.load(std::sync::atomic::Ordering::SeqCst);
    // one lookup per project for the weights and one per run for its own checks
    assert!(n <= 1 + 8, "{n} config lookups for 8 runs of one project");
}

#[tokio::test]
async fn decisions_log_to_their_own_project() {
    let store = MemStore::new().await;
    store
        .add("other", "T-9", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let rep = run_pass(&store, sample(4.5, 0.0), &sp).await;
    let t = tempfile::TempDir::new().unwrap();
    let state = t.path().join("state").display().to_string();
    let paths = fleet_orchestrator::paths::Paths::from_lookup(|k| {
        (k == "FLEET_STATE_DIR").then(|| state.clone())
    });
    fleet_orchestrator::queue::log_decisions(
        &paths,
        "2026-12-21T10:20:30Z".parse().unwrap(),
        &rep.decisions,
    );
    assert!(paths.runs_dir.join("other/drain.log").exists());
}

async fn gated(
    store: &MemStore,
    source: &str,
    req: fleet_orchestrator::config::Requires,
) -> fleet_orchestrator::store::RunId {
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::store::{NewRun, RunGate};
    store
        .s
        .insert_run(NewRun {
            requires: vec![RunGate {
                source: source.into(),
                requires: req,
            }],
            project: "p".into(),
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
            run_dir: "/tmp/p/T-1".into(),
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap()
        .id
}

#[tokio::test]
async fn ticket_gate_holds_with_reason() {
    let store = MemStore::new().await;
    let id = gated(
        &store,
        "ticket",
        fleet_orchestrator::config::Requires {
            cpu_max_pct: Some(60.0),
            ..Default::default()
        },
    )
    .await;
    let sp = FakeSpawner::default();
    // load 6.56 on 8 cpus = 82%
    run_pass(&store, sample(7.5, 6.56), &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(id).await.waiting_reason.unwrap();
    assert_eq!(why, "waiting: ticket cpu 82% > 60%");
}

#[tokio::test]
async fn cli_gate_window_reason() {
    use fleet_orchestrator::clock::Clock;
    use jiff::tz::TimeZone;
    // a one-hour window twelve hours away from the fake clock, in the zone the queue uses
    let now = clock().now().to_zoned_datetime(TimeZone::system());
    let far = now
        .checked_add(jiff::SignedDuration::from_hours(12))
        .unwrap();
    let w = format!("{:02}:00-{:02}:59", far.hour(), far.hour());
    let store = MemStore::new().await;
    let id = gated(
        &store,
        "cli",
        fleet_orchestrator::config::Requires {
            window: Some(w.clone()),
            ..Default::default()
        },
    )
    .await;
    let sp = FakeSpawner::default();
    run_pass(&store, roomy(), &sp).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(id).await.waiting_reason.unwrap(),
        format!("waiting: --requires outside window {w}")
    );
}

#[tokio::test]
async fn project_gate_reason_unchanged() {
    let store = MemStore::new().await;
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let sp = FakeSpawner::default();
    let c = cfg_with(|c| c.requires.cpu_max_pct = Some(60.0));
    run_pass_cfg(&store, sample(7.5, 6.56), &sp, &c).await;
    assert_eq!(
        store.get(id).await.waiting_reason.unwrap(),
        "waiting: cpu 82% > 60%"
    );
}

#[tokio::test]
async fn gate_released_when_sample_drops() {
    let store = MemStore::new().await;
    let id = gated(
        &store,
        "ticket",
        fleet_orchestrator::config::Requires {
            cpu_max_pct: Some(60.0),
            ..Default::default()
        },
    )
    .await;
    let sp = FakeSpawner::default();
    run_pass(&store, sample(7.5, 6.56), &sp).await;
    assert!(sp.started().is_empty());
    run_pass(&store, sample(7.5, 1.0), &sp).await;
    assert_eq!(sp.started(), vec![id]);
}

async fn account_pass(fx: &AccFx) -> fleet_orchestrator::queue::PassReport {
    pass_with(
        &*fx.ctx.store,
        &FakeSampler(roomy()),
        &|_| fx.cfg.clone(),
        &*fx.ctx.clock,
        &fx.ctx,
        &fx.cfg.capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap()
}

/// `HH:MM` in the system zone, as the reason shows it.
fn hhmm(at: i64) -> String {
    jiff::Timestamp::from_second(at)
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%H:%M")
        .to_string()
}

#[tokio::test]
async fn queue_holds_when_all_limited() {
    let fx = AccFx::two().await;
    fx.limit("a", NOW + 7200).await;
    fx.limit("b", NOW + 3600).await;
    let run = fx.prepare(None).await;
    let rep = account_pass(&fx).await;
    let why = format!(
        "waiting: all claude accounts limited until {}",
        hhmm(NOW + 3600)
    );
    assert_eq!(rep.waiting, vec![(run.id, why.clone())]);
    assert!(rep.started.is_empty());
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.waiting_reason.as_deref(), Some(why.as_str()));
    assert!(fx.windows().is_empty());
}

#[tokio::test]
async fn held_run_starts_after_reset() {
    let fx = AccFx::two().await;
    fx.limit("a", NOW + 3600).await;
    fx.limit("b", NOW + 7200).await;
    let run = fx.prepare(None).await;
    account_pass(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Queued);
    fx.clock.advance(std::time::Duration::from_secs(3601));
    let rep = account_pass(&fx).await;
    assert_eq!(rep.started, vec![run.id]);
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.waiting_reason, None);
    assert_eq!(fx.launches(run.id).await[0].account.as_deref(), Some("a"));
}

#[tokio::test]
async fn failing_to_clear_the_reason_after_the_claim_still_starts_the_run() {
    let store = MemStore::new().await;
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    store.s.fail_next_clear_waiting_reason();
    let sp = FakeSpawner::default();
    run_pass(&store, roomy(), &sp).await;
    assert_eq!(sp.started(), vec![id]);
}

// ---- reviews first, idle review workers ----

/// free 4.5 GB: room for exactly one local run.
fn one_slot() -> fleet_orchestrator::probe::SystemSample {
    sample(4.5, 0.0)
}

#[tokio::test]
async fn review_starts_before_older_work() {
    for (kind, persona) in [(RunKind::Review, None), (RunKind::Work, Some("reviewer"))] {
        let store = MemStore::new().await;
        // the review's project has more live workers, so fair share alone would hold it back
        store
            .add("busy", "T-0", RunState::Running, ExecLevel::Local, 0, 0)
            .await;
        store
            .add("idle", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
            .await;
        let review = store
            .add_as("busy", "T-2", RunState::Queued, kind, persona, 0)
            .await;
        let sp = FakeSpawner::default();
        run_pass(&store, one_slot(), &sp).await;
        assert_eq!(sp.started(), vec![review], "{kind:?} {persona:?}");
    }
}

#[tokio::test]
async fn priority_beats_review() {
    let store = MemStore::new().await;
    store
        .add_as("p", "T-1", RunState::Queued, RunKind::Review, None, 0)
        .await;
    let hi = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 5, 1)
        .await;
    let sp = FakeSpawner::default();
    run_pass(&store, one_slot(), &sp).await;
    assert_eq!(sp.started(), vec![hi]);
}

/// Counts every run in review as having a live worker.
struct IdleSpawner;

#[async_trait::async_trait]
impl Spawner for IdleSpawner {
    async fn start(&self, _: RunId) -> fleet_orchestrator::Result<()> {
        Ok(())
    }

    async fn idle_reviews(&self, open: &[RunRow]) -> fleet_orchestrator::Result<u32> {
        Ok(open.iter().filter(|r| r.state == RunState::Review).count() as u32)
    }
}

async fn waiting_reason_with(
    review_workers: u32,
    s: fleet_orchestrator::probe::SystemSample,
) -> String {
    let store = MemStore::new().await;
    for i in 0..review_workers {
        store
            .add(
                "p",
                &format!("R-{i}"),
                RunState::Review,
                ExecLevel::Local,
                0,
                0,
            )
            .await;
    }
    let id = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    pass_with(
        &store.s,
        &FakeSampler(s),
        &|_| cfg(),
        &clock(),
        &IdleSpawner,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    store.get(id).await.waiting_reason.unwrap()
}

#[tokio::test]
async fn memory_wait_names_idle_review_workers() {
    let why = waiting_reason_with(2, sample(1.0, 0.0)).await;
    assert!(why.starts_with("waiting: memory "), "{why}");
    assert!(
        why.ends_with(", 2 idle workers in review hold memory"),
        "{why}"
    );
    let why = waiting_reason_with(1, sample(1.0, 0.0)).await;
    assert!(
        why.ends_with(", 1 idle worker in review holds memory"),
        "{why}"
    );
    let why = waiting_reason_with(0, sample(1.0, 0.0)).await;
    assert!(!why.contains("idle worker"), "{why}");
}

#[tokio::test]
async fn other_limits_do_not_name_idle_review_workers() {
    let why = waiting_reason_with(2, sample(7.5, 7.5)).await;
    assert!(why.starts_with("waiting: cpu load"), "{why}");
    assert!(!why.contains("idle worker"), "{why}");
}

/// `idle_reviews` that fails, or answers after `delay`; counts the calls.
#[derive(Default)]
struct BadIdle {
    fail: bool,
    delay: std::time::Duration,
    calls: std::sync::atomic::AtomicU32,
    started: FakeSpawner,
}

#[async_trait::async_trait]
impl Spawner for BadIdle {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.started.start(run).await
    }

    async fn idle_reviews(&self, _: &[RunRow]) -> fleet_orchestrator::Result<u32> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        if self.fail {
            return Err(fleet_orchestrator::Error::Other("rex gone".into()));
        }
        Ok(1)
    }
}

/// Two passes at the same instant: one local run starts, the next waits for memory, a light
/// run behind it still fits.
async fn passes_with_bad_idle(sp: &BadIdle) {
    let store = MemStore::new().await;
    let first = store
        .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
        .await;
    let held = store
        .add("p", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
        .await;
    let light = store
        .add("p", "T-3", RunState::Queued, ExecLevel::Light, 0, 3)
        .await;
    let recent = RecentSpawns::default();
    for _ in 0..2 {
        pass_with(
            &store.s,
            &FakeSampler(sample(5.0, 0.0)),
            &|_| cfg(),
            &clock(),
            sp,
            &cfg().capacity,
            &recent,
            &NoHosts,
            &|_| None,
        )
        .await
        .unwrap();
    }
    assert_eq!(sp.started.started(), vec![first, light]);
    let why = store.get(held).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory "), "{why}");
    assert!(!why.contains("idle worker"), "{why}");
    // cached, a failure too
    assert_eq!(sp.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failing_idle_count_leaves_the_pass_alone() {
    passes_with_bad_idle(&BadIdle {
        fail: true,
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn slow_idle_count_is_cut_off() {
    let began = std::time::Instant::now();
    passes_with_bad_idle(&BadIdle {
        delay: std::time::Duration::from_secs(60),
        ..Default::default()
    })
    .await;
    assert!(began.elapsed() < std::time::Duration::from_secs(20));
}

/// Counts the parks a pass asks for; parks the first run in review. The second field, when set:
/// how often `stopping` still answers no before a stop begins.
#[derive(Default)]
struct ParkSpawner(std::sync::Mutex<u32>, std::sync::Mutex<Option<u32>>);

#[async_trait::async_trait]
impl Spawner for ParkSpawner {
    async fn start(&self, _: RunId) -> fleet_orchestrator::Result<()> {
        Ok(())
    }

    fn stopping(&self) -> bool {
        let mut left = self.1.lock().unwrap();
        match left.as_mut() {
            None => false,
            Some(0) => true,
            Some(n) => {
                *n -= 1;
                false
            }
        }
    }

    async fn park_one(&self, open: &[RunRow]) -> fleet_orchestrator::Result<Option<RunId>> {
        *self.0.lock().unwrap() += 1;
        let r = open.iter().find(|r| r.state == RunState::Review);
        Ok(r.map(|r| r.id))
    }
}

struct ParkFx {
    store: MemStore,
    spawner: ParkSpawner,
    recent: RecentSpawns,
    clock: fleet_orchestrator::clock::FakeClock,
    cfg: fleet_orchestrator::config::Config,
}

impl ParkFx {
    /// One idle worker in review, and a queued run unless `queued` is false.
    async fn new(queued: bool) -> ParkFx {
        let store = MemStore::new().await;
        let (review, local) = (RunState::Review, ExecLevel::Local);
        store.add("p", "R-1", review, local, 0, 1).await;
        if queued {
            store.add("p", "T-1", RunState::Queued, local, 0, 5).await;
        }
        ParkFx {
            store,
            spawner: Default::default(),
            recent: Default::default(),
            clock: clock(),
            cfg: cfg(),
        }
    }

    async fn pass(&self, s: fleet_orchestrator::probe::SystemSample) -> u32 {
        let report = pass_with(
            &self.store.s,
            &FakeSampler(s),
            &|_| self.cfg.clone(),
            &self.clock,
            &self.spawner,
            &self.cfg.capacity,
            &self.recent,
            &NoHosts,
            &|_| None,
        )
        .await
        .unwrap();
        let logged = report.decisions.iter().filter(|d| d.kind == "PARKED");
        let logged = logged.count() as u32;
        let n = std::mem::take(&mut *self.spawner.0.lock().unwrap());
        assert_eq!(logged, n, "{:?}", report.decisions);
        n
    }
}

#[tokio::test]
async fn memory_wait_parks_one_worker_per_ten_seconds() {
    let fx = ParkFx::new(true).await;
    assert_eq!(fx.pass(sample(1.0, 0.0)).await, 1);
    assert_eq!(fx.pass(sample(1.0, 0.0)).await, 0);
    fx.clock.advance(std::time::Duration::from_secs(10));
    assert_eq!(fx.pass(sample(1.0, 0.0)).await, 1);
}

#[tokio::test]
async fn nothing_is_parked_when_a_stop_begins_during_the_pass() {
    let fx = ParkFx::new(true).await;
    // after the one queued run was looked at
    *fx.spawner.1.lock().unwrap() = Some(1);
    assert_eq!(fx.pass(sample(1.0, 0.0)).await, 0);
}

#[tokio::test]
async fn nothing_is_claimed_when_a_stop_begins_while_a_run_is_placed() {
    let fx = ParkFx::new(true).await;
    // after the pass looked at the one queued run, before its claim
    *fx.spawner.1.lock().unwrap() = Some(1);
    fx.pass(sample(64.0, 0.0)).await;
    let runs = fx.store.s.list_runs(Default::default()).await.unwrap();
    let run = runs.iter().find(|r| r.ticket == "T-1").unwrap();
    assert_eq!(run.state, RunState::Queued);
}

#[tokio::test]
async fn nothing_is_parked_when_memory_is_not_what_holds_the_queue() {
    let low = || sample(1.0, 0.0);
    assert_eq!(ParkFx::new(false).await.pass(low()).await, 0, "no queue");
    let fx = ParkFx::new(true).await;
    assert_eq!(fx.pass(sample(7.5, 7.5)).await, 0, "cpu holds it");
    assert_eq!(fx.pass(roomy()).await, 0, "it starts");

    let mut fx = ParkFx::new(true).await;
    fx.cfg.requires.max_workers = Some(MaxWorkers::Count(0));
    assert_eq!(fx.pass(low()).await, 0, "the project holds it too");
    let mut fx = ParkFx::new(true).await;
    fx.cfg.capacity.park_idle_review = false;
    assert_eq!(fx.pass(low()).await, 0, "switched off");
    let fx = ParkFx::new(true).await;
    let key = fleet_orchestrator::queue::NO_SPAWN_KEY;
    fx.store.s.meta_set(key, "battery 10%").await.unwrap();
    assert_eq!(fx.pass(low()).await, 0, "the battery holds it too");
}

#[tokio::test]
async fn the_host_reason_beats_a_local_requirement_for_a_remote_run() {
    let store = MemStore::new().await;
    store.add_remote("p", "T-1", RunState::Running, "vm").await;
    let r = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    let f = cfg_with(|c| c.requires.min_free_gb = Some(999.0));
    pass_with(
        &store.s,
        &FakeSampler(roomy()),
        &f,
        &clock(),
        &sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &FakeHostProbe(host_up(16.0, 150.0)),
        &|_| Some(vm_cfg(Some(1))),
    )
    .await
    .unwrap();
    assert_eq!(
        store.get(r).await.waiting_reason.as_deref(),
        Some("waiting: host vm full (1 of 1 runs)")
    );
}

#[tokio::test]
async fn hard_max_reached_does_not_hold_a_remote_run() {
    let store = MemStore::new().await;
    for i in 0..cfg().capacity.hard_max {
        let ticket = format!("T-{i}");
        store
            .add("p", &ticket, RunState::Running, ExecLevel::Local, 0, 0)
            .await;
    }
    let r = store.add_remote("p", "R-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    host_pass(&store, sample(64.0, 0.0), host_up(16.0, 150.0), None, &sp).await;
    assert_eq!(sp.started(), vec![r]);
}

#[tokio::test]
async fn a_local_disk_refusal_is_reported_when_the_host_reason_is_shown() {
    let store = MemStore::new().await;
    store.add_remote("p", "T-1", RunState::Running, "vm").await;
    let r = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    let mut mac = roomy();
    mac.disk_free_gb = 5.0;
    let host = host_up(16.0, 150.0);
    let rep = host_pass(&store, mac, host.clone(), Some(1), &sp).await;
    assert!(store.get(r).await.waiting_reason.unwrap().contains("full"));
    assert!(rep.disk_held);
    let rep = host_pass(&store, roomy(), host, Some(1), &sp).await;
    assert!(!rep.disk_held);
}
