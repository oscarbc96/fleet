// Shared by an owner test crate and `parity`; each crate uses a different subset.
#![allow(dead_code)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_orchestrator::config::{Config, PowerCfg, embedded_default};
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::probe::{Sampler, SystemSample};
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with, sync_no_spawn};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::store::{RunId, Store};

use crate::support::mem_store::MemStore;

pub fn script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

/// The checked-in caffeinate stand-in, linked into `dir`: it writes `dir/args` and `dir/pid`.
pub fn recorder(dir: &Path) -> std::path::PathBuf {
    let p = dir.join("caffeinate");
    std::os::unix::fs::symlink(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/caffeinate-recorder"
        ),
        &p,
    )
    .unwrap();
    p
}

pub fn alive(pid: i32) -> bool {
    // SAFETY: signal 0 only probes.
    unsafe { libc::kill(pid, 0) == 0 }
}

pub fn wait_for(f: impl Fn() -> bool) -> bool {
    let end = Instant::now() + Duration::from_secs(5);
    while Instant::now() < end {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    f()
}

pub fn power() -> PowerCfg {
    embedded_default().unwrap().power
}

pub struct Fixed(pub SystemSample);
impl Sampler for Fixed {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(self.0.clone())
    }
}

#[derive(Default)]
pub struct Sp(pub std::sync::Mutex<Vec<RunId>>);
#[async_trait::async_trait]
impl Spawner for Sp {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.0.lock().unwrap().push(run);
        Ok(())
    }
}

pub fn battery(pct: f64) -> SystemSample {
    SystemSample {
        free_gb: 7.5,
        ncpu: 8,
        disk_free_gb: 100.0,
        on_ac: Some(false),
        battery_pct: Some(pct),
        ..Default::default()
    }
}

pub async fn pass(
    store: &MemStore,
    s: SystemSample,
    sp: &Sp,
) -> fleet_orchestrator::queue::PassReport {
    let cfg: Config = embedded_default().unwrap();
    pass_with(
        &store.s,
        &Fixed(s),
        &|_| embedded_default().unwrap(),
        &fleet_orchestrator::clock::FakeClock::new(
            jiff::Timestamp::from_second(1_800_000_000).unwrap(),
        ),
        sp,
        &cfg.capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap()
}

/// One daemon tick's power reading.
pub async fn tick(store: &MemStore, on_ac: bool, pct: f64) -> Option<String> {
    // the hub only has to exist here: these tests read the events from `store`
    let dir = tempfile::TempDir::new().unwrap();
    let clock = Arc::new(fleet_orchestrator::clock::FakeClock::new(
        "2026-12-21T10:00:00Z".parse().unwrap(),
    ));
    let hub_store = crate::fake_store::open(dir.path(), clock.clone()).await;
    let hub = Hub::new(hub_store, clock);
    sync_no_spawn(&store.s, &hub, Some(on_ac), Some(pct), &power())
        .await
        .unwrap()
}

pub async fn kinds(store: &MemStore) -> Vec<String> {
    store
        .s
        .events_after(0, Default::default(), 100)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .filter(|k| k.starts_with("NO_SPAWN"))
        .collect()
}
