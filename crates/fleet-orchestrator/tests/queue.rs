use std::sync::Mutex;

use async_trait::async_trait;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{Config, ExecLevel, MaxWorkers, embedded_default};
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::{HostProbe, HostState, NoHosts};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{RunId, Store};

mod support;
use support::mem_store::MemStore;

struct FakeSampler(SystemSample);

impl Sampler for FakeSampler {
    fn sample(&self, _: &std::path::Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(self.0.clone())
    }
}

#[derive(Default)]
struct FakeSpawner(Mutex<Vec<RunId>>);

#[async_trait]
impl Spawner for FakeSpawner {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.0.lock().unwrap().push(run);
        Ok(())
    }
}

impl FakeSpawner {
    fn started(&self) -> Vec<RunId> {
        self.0.lock().unwrap().clone()
    }
}

fn sample(free_gb: f64, load1: f64) -> SystemSample {
    SystemSample {
        free_gb,
        load1,
        ncpu: 8,
        disk_free_gb: 100.0,
        swap_used_gb: 0.0,
        pressure: Pressure::Normal,
        thermal: Thermal::Nominal,
        ..Default::default()
    }
}

/// free 7.5 GB: (7.5 - 3) / 1.5 = 3 local slots; light max 6.
fn roomy() -> SystemSample {
    sample(7.5, 0.0)
}

fn cfg() -> Config {
    embedded_default().unwrap()
}

fn clock() -> FakeClock {
    FakeClock::new(jiff::Timestamp::from_second(1_800_000_000).unwrap())
}

async fn run_pass(
    store: &MemStore,
    s: SystemSample,
    spawner: &FakeSpawner,
) -> fleet_orchestrator::queue::PassReport {
    pass_with(
        &store.s,
        &FakeSampler(s),
        &|_| cfg(),
        &clock(),
        spawner,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap()
}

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
}

fn cfg_with(f: impl Fn(&mut Config) + Send + Sync + 'static) -> impl Fn(&str) -> Config + Sync {
    move |_| {
        let mut c = cfg();
        f(&mut c);
        c
    }
}

async fn run_pass_cfg(
    store: &MemStore,
    s: SystemSample,
    spawner: &FakeSpawner,
    cfg_for: &(dyn Fn(&str) -> Config + Sync),
) -> fleet_orchestrator::queue::PassReport {
    pass_with(
        &store.s,
        &FakeSampler(s),
        cfg_for,
        &clock(),
        spawner,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap()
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

use fleet_orchestrator::config::HostCfg;

struct FakeHostProbe(HostState);

impl HostProbe for FakeHostProbe {
    fn get(&self, _host: &str) -> HostState {
        self.0.clone()
    }
}

fn vm_cfg(max_runs: Option<u32>) -> HostCfg {
    HostCfg {
        name: "vm".into(),
        rex: "vm.example.com".into(),
        root: "~".into(),
        slots: 2,
        max_runs,
        tags: vec![],
        session: "fleet".into(),
        tmp: "/tmp".into(),
        run_gb: 4.0,
    }
}

fn host_up(free: f64, disk: f64) -> HostState {
    let mut s = sample(free, 0.0);
    s.disk_free_gb = disk;
    HostState::Up(s, jiff::Timestamp::from_second(1_800_000_000).unwrap())
}

async fn host_pass(
    store: &MemStore,
    mac: SystemSample,
    host: HostState,
    max_runs: Option<u32>,
    sp: &FakeSpawner,
) -> fleet_orchestrator::queue::PassReport {
    pass_with(
        &store.s,
        &FakeSampler(mac),
        &|_| cfg(),
        &clock(),
        sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &FakeHostProbe(host),
        &move |n| (n == "vm").then(|| vm_cfg(max_runs)),
    )
    .await
    .unwrap()
}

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
async fn remote_takes_light_slot_on_mac() {
    let store = MemStore::new().await;
    let r = store.add_remote("p", "T-1", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    // Mac memory below the light minimum: no light slot, though the host is fine.
    host_pass(&store, sample(3.5, 0.0), host_up(16.0, 150.0), None, &sp).await;
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: memory"), "{why}");
}

#[tokio::test]
async fn remote_light_slot_cap_waits() {
    let store = MemStore::new().await;
    let mut c = cfg();
    c.capacity.light_max = 1;
    store.add_remote("p", "T-1", RunState::Running, "vm").await;
    let r = store.add_remote("p", "T-2", RunState::Queued, "vm").await;
    let sp = FakeSpawner::default();
    pass_with(
        &store.s,
        &FakeSampler(roomy()),
        &|_| cfg(),
        &clock(),
        &sp,
        &c.capacity,
        &RecentSpawns::default(),
        &FakeHostProbe(host_up(16.0, 150.0)),
        &|_| Some(vm_cfg(Some(5))),
    )
    .await
    .unwrap();
    assert!(sp.started().is_empty());
    let why = store.get(r).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: light slot"), "{why}");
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
    assert!(why.contains("1 placed since the sample"), "{why}");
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
