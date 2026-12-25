// Shared by an owner test crate and `parity`; each crate uses a different subset.
#![allow(dead_code)]
use std::sync::Mutex;

use async_trait::async_trait;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{Config, embedded_default};
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::{HostProbe, HostState, NoHosts};
use fleet_orchestrator::store::RunId;

use crate::support::mem_store::MemStore;

// ---- remote host capacity ----

use fleet_orchestrator::config::HostCfg;

pub struct FakeSampler(pub SystemSample);

impl Sampler for FakeSampler {
    fn sample(&self, _: &std::path::Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(self.0.clone())
    }
}

#[derive(Default)]
pub struct FakeSpawner(pub Mutex<Vec<RunId>>);

#[async_trait]
impl Spawner for FakeSpawner {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.0.lock().unwrap().push(run);
        Ok(())
    }
}

impl FakeSpawner {
    pub fn started(&self) -> Vec<RunId> {
        self.0.lock().unwrap().clone()
    }
}

pub fn sample(free_gb: f64, load1: f64) -> SystemSample {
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
pub fn roomy() -> SystemSample {
    sample(7.5, 0.0)
}

pub fn cfg() -> Config {
    embedded_default().unwrap()
}

pub fn clock() -> FakeClock {
    FakeClock::new(jiff::Timestamp::from_second(1_800_000_000).unwrap())
}

pub async fn run_pass(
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

pub fn cfg_with(f: impl Fn(&mut Config) + Send + Sync + 'static) -> impl Fn(&str) -> Config + Sync {
    move |_| {
        let mut c = cfg();
        f(&mut c);
        c
    }
}

pub async fn run_pass_cfg(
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

pub struct FakeHostProbe(pub HostState);

impl HostProbe for FakeHostProbe {
    fn get(&self, _host: &str) -> HostState {
        self.0.clone()
    }
}

pub fn vm_cfg(max_runs: Option<u32>) -> HostCfg {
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
        role: Default::default(),
        key_ref: None,
        key_ref_next: None,
        tailnet: None,
        accept: Vec::new(),
    }
}

pub fn host_up(free: f64, disk: f64) -> HostState {
    let mut s = sample(free, 0.0);
    s.disk_free_gb = disk;
    HostState::Up(s, jiff::Timestamp::from_second(1_800_000_000).unwrap())
}

pub async fn host_pass(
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
