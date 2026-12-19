//! Queue drain: start queued runs oldest first while the machine and the project allow it.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use jiff::{Timestamp, tz::TimeZone};

use crate::Result;
use crate::capacity::{self, Capacity};
use crate::clock::Clock;
use crate::config::{CapacityCfg, Config, ExecLevel};
use crate::paths::RunKind;
use crate::probe::{self, Sampler};
use crate::state::RunState;
use crate::store::{RunFilter, RunId, Store};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotClass {
    Local,
    Light,
}

pub fn slot_class(exec: ExecLevel) -> SlotClass {
    match exec {
        ExecLevel::Local => SlotClass::Local,
        ExecLevel::Light | ExecLevel::Ci => SlotClass::Light,
    }
}

#[async_trait]
pub trait Spawner: Send + Sync {
    async fn start(&self, run: RunId) -> Result<()>;
}

#[derive(Debug, Default, PartialEq)]
pub struct PassReport {
    pub started: Vec<RunId>,
    pub waiting: Vec<(RunId, String)>,
    /// Runs claimed but whose spawner failed: `(run, error)`.
    pub failed: Vec<(RunId, String)>,
}

/// Spawn times kept in memory per class, for the `recent` terms of the capacity formula.
#[derive(Default)]
pub struct RecentSpawns {
    spawns: Mutex<Vec<(Timestamp, SlotClass)>>,
}

impl RecentSpawns {
    fn counts(&self, now: Timestamp, window: Duration) -> (u32, u32) {
        let mut g = self.spawns.lock().unwrap();
        g.retain(|(t, _)| now.duration_since(*t).unsigned_abs() < window);
        let n = |c| g.iter().filter(|(_, k)| *k == c).count() as u32;
        (n(SlotClass::Local), n(SlotClass::Light))
    }

    fn record(&self, at: Timestamp, class: SlotClass) {
        self.spawns.lock().unwrap().push((at, class));
    }
}

/// Live runs hold a worker; used for machine and per-project counts.
fn is_live(state: RunState) -> bool {
    matches!(
        state,
        RunState::Spawning
            | RunState::Running
            | RunState::Blocked
            | RunState::Review
            | RunState::Closing
    )
}

/// Runs that hold a worker slot: live states, minus a work run waiting in review (F57).
pub fn holds_slot(r: &crate::store::RunRow) -> bool {
    is_live(r.state) && !(r.kind == RunKind::Work && r.state == RunState::Review)
}

/// `(local, light)` live worker counts of the open runs; the one definition the queue, the
/// daemon's capacity reply and the `capacity` command share.
pub fn live_counts(open: &[crate::store::RunRow]) -> (u32, u32) {
    let count = |class| {
        open.iter()
            .filter(|r| holds_slot(r) && slot_class(r.exec) == class)
            .count() as u32
    };
    (count(SlotClass::Local), count(SlotClass::Light))
}

/// One drain pass. `machine` is the global capacity config; `recent` is owned by the daemon.
pub async fn pass_with(
    store: &dyn Store,
    sampler: &dyn Sampler,
    cfg_for: &(dyn Fn(&str) -> Config + Sync),
    clock: &dyn Clock,
    spawner: &dyn Spawner,
    machine: &CapacityCfg,
    recent: &RecentSpawns,
) -> Result<PassReport> {
    let mut report = PassReport::default();
    let queued = store
        .list_runs(RunFilter {
            state: Some(RunState::Queued),
            ..Default::default()
        })
        .await?;
    if queued.is_empty() {
        return Ok(report);
    }
    let open = store
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await?;
    // a work run waiting in review holds no worker (F57)
    let live_runs: Vec<_> = open.iter().filter(|r| holds_slot(r)).collect();
    let mut live = live_runs
        .iter()
        .filter(|r| slot_class(r.exec) == SlotClass::Local)
        .count() as u32;
    let mut light_live = live_runs
        .iter()
        .filter(|r| slot_class(r.exec) == SlotClass::Light)
        .count() as u32;
    let mut per_project: HashMap<String, u32> = HashMap::new();
    for r in &live_runs {
        *per_project.entry(r.project.clone()).or_default() += 1;
    }

    let disk_path = queued
        .iter()
        .find_map(|r| r.cwd.clone())
        .map_or_else(|| PathBuf::from("/"), PathBuf::from);
    let sample = sampler.sample(&disk_path)?;
    let now = clock.now();
    let (mut recent_local, mut recent_light) =
        recent.counts(now, Duration::from_secs(machine.recent_spawn_secs));
    let recompute = |live, light_live, rl, rli| -> Capacity {
        capacity::compute(&sample, machine, live, light_live, rl, rli)
    };
    let mut cap = recompute(live, light_live, recent_local, recent_light);
    let (mut free_local, mut free_light) = (cap.slots, cap.light_slots);
    // the gate that holds a class at zero, with its measured and configured values
    let slot_reason = |class: SlotClass, cap: &Capacity| -> String {
        let (limit, light) = match class {
            SlotClass::Local => (cap.limit.as_deref(), false),
            SlotClass::Light => (cap.light_limit.as_deref(), true),
        };
        let fallback = if light { "light_max" } else { "hard_max" };
        capacity::explain(limit.unwrap_or(fallback), light, &sample, machine, cap)
    };

    let probes = probe::all();
    let zoned = now.to_zoned_datetime(TimeZone::system());

    for run in queued {
        let class = slot_class(run.exec);
        let free = |c: SlotClass, l: u32, li: u32| if c == SlotClass::Local { l } else { li };
        let reason = 'decide: {
            if free_local == 0 && free_light == 0 {
                break 'decide Some(slot_reason(class, &cap));
            }
            let cfg = cfg_for(&run.project);
            let live_in_project = per_project.get(&run.project).copied().unwrap_or(0);
            for p in &probes {
                if let Err(r) = p.check(&sample, &cfg.requires, zoned.clone(), live_in_project) {
                    break 'decide Some(if p.name() == "max_workers" {
                        r
                    } else {
                        format!("waiting: {r}")
                    });
                }
            }
            if free(class, free_local, free_light) == 0 {
                break 'decide Some(slot_reason(class, &cap));
            }
            None
        };

        if let Some(reason) = reason {
            if run.waiting_reason.as_deref() != Some(reason.as_str()) {
                store
                    .set_waiting_reason(run.id, Some(reason.clone()))
                    .await?;
            }
            report.waiting.push((run.id, reason));
            continue;
        }

        if !store.claim_queued(run.id).await? {
            continue;
        }
        store.set_waiting_reason(run.id, None).await?;
        match class {
            SlotClass::Local => {
                live += 1;
                recent_local += 1;
            }
            SlotClass::Light => {
                light_live += 1;
                recent_light += 1;
            }
        }
        cap = recompute(live, light_live, recent_local, recent_light);
        (free_local, free_light) = (cap.slots, cap.light_slots);
        *per_project.entry(run.project.clone()).or_default() += 1;
        recent.record(now, class);
        match spawner.start(run.id).await {
            Ok(()) => report.started.push(run.id),
            Err(e) => report.failed.push((run.id, e.to_string())),
        }
    }
    Ok(report)
}
