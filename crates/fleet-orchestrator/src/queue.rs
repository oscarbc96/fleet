//! Queue drain: start queued runs by fair share while the machine and the project allow it.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use jiff::{Timestamp, tz::TimeZone};

use crate::Result;
use crate::capacity::{self, Capacity};
use crate::clock::Clock;
use crate::config::{CapacityCfg, Config, ExecLevel, HostCfg};
use crate::link::apply::{current_launch, unanswered};
use crate::paths::RunKind;
use crate::placement::{self, Ask, HostState as WorkerState, LocalRoom, Place, WorkerHost};
use crate::probe::{self, Sampler};
use crate::remote::hostcache::{HostProbe, HostState};
use crate::state::{Cause, RunState};
use crate::store::{RunFilter, RunId, RunRow, Store};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotClass {
    Local,
    Light,
    /// The work runs on a host; this machine holds only its tab and watcher.
    Remote,
}

pub fn slot_class(exec: ExecLevel) -> SlotClass {
    match exec {
        ExecLevel::Local => SlotClass::Local,
        ExecLevel::Light | ExecLevel::Ci => SlotClass::Light,
        // no local slot: the host gate in `pass_with` bounds it (see `capacity::remote_limit`)
        ExecLevel::Remote => SlotClass::Remote,
    }
}

#[async_trait]
pub trait Spawner: Send + Sync {
    /// Claimed run: open its tab. Returns once the tab is open; a runtime that is told its
    /// first message afterwards (opencode) may still be starting.
    async fn start(&self, run: RunId) -> Result<()>;

    /// The daemon is shutting down: nothing more is claimed or started.
    fn stopping(&self) -> bool {
        false
    }

    /// Who asked for this run's start, when a person did: the claim is recorded with it.
    fn asked(&self, _run: RunId) -> Option<&'static str> {
        None
    }

    /// Which of these queued runs still have a live tab of their last launch on this machine;
    /// asked once per pass, with worker hosts. An error: the tabs cannot be checked.
    async fn live_here(&self, _runs: &[RunRow]) -> Result<HashSet<RunId>> {
        Ok(HashSet::new())
    }

    /// Why the accounts hold some of these queued runs; asked once per pass.
    async fn account_holds(&self, _runs: &[RunRow]) -> Result<HashMap<RunId, String>> {
        Ok(HashMap::new())
    }

    /// How many of these open runs wait in review with a worker still alive; asked only when
    /// memory holds a run, through [`idle_reviews_hint`], which bounds it.
    async fn idle_reviews(&self, _open: &[RunRow]) -> Result<u32> {
        Ok(0)
    }

    /// End the agent process of one idle worker in review to free its memory, keeping its session
    /// (see [`crate::park`]). Returns the parked run; asked only when memory alone holds a run.
    async fn park_one(&self, _open: &[RunRow]) -> Result<Option<RunId>> {
        Ok(None)
    }
}

/// A pass that claims one run for a caller that launches it itself (a manual relaunch, with its
/// own flags): every other run goes to `inner` as usual.
pub struct Asked<'a> {
    inner: &'a dyn Spawner,
    run: RunId,
    note: &'static str,
    claimed: AtomicBool,
}

impl<'a> Asked<'a> {
    pub fn new(inner: &'a dyn Spawner, run: RunId, note: &'static str) -> Self {
        let claimed = AtomicBool::new(false);
        Asked {
            inner,
            run,
            note,
            claimed,
        }
    }

    /// The pass gave the run a slot: it is `spawning` and the caller owes it the launch.
    pub fn claimed(&self) -> bool {
        self.claimed.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Spawner for Asked<'_> {
    async fn start(&self, run: RunId) -> Result<()> {
        if run == self.run {
            self.claimed.store(true, Ordering::SeqCst);
            return Ok(());
        }
        self.inner.start(run).await
    }

    fn stopping(&self) -> bool {
        self.inner.stopping()
    }

    fn asked(&self, run: RunId) -> Option<&'static str> {
        (run == self.run).then_some(self.note)
    }

    async fn live_here(&self, runs: &[RunRow]) -> Result<HashSet<RunId>> {
        self.inner.live_here(runs).await
    }

    async fn account_holds(&self, runs: &[RunRow]) -> Result<HashMap<RunId, String>> {
        self.inner.account_holds(runs).await
    }

    async fn idle_reviews(&self, open: &[RunRow]) -> Result<u32> {
        self.inner.idle_reviews(open).await
    }

    async fn park_one(&self, open: &[RunRow]) -> Result<Option<RunId>> {
        self.inner.park_one(open).await
    }
}

/// Meta key of a run the owner's relaunch put in the queue. The value is the worker host that
/// has its work, empty for this machine: the run waits for that host, and the launch that
/// starts it is recorded as the owner's, not the scheduler's.
pub fn owner_relaunch_key(run: RunId) -> String {
    format!("owner_relaunch:{run}")
}

/// The queue's answer to "may this queued run start now?".
#[async_trait]
pub trait SlotGate: Send + Sync {
    /// One queue pass, in queue order. True: `run` is claimed and the caller launches it.
    /// False: it waits (or another pass started it).
    async fn claim(&self, run: RunId) -> Result<bool>;
}

#[derive(Debug, Default, PartialEq)]
pub struct PassReport {
    pub started: Vec<RunId>,
    pub waiting: Vec<(RunId, String)>,
    /// Runs claimed but whose spawner failed: `(run, error)`.
    pub failed: Vec<(RunId, String)>,
    /// One entry per decision, for `drain.log`.
    pub decisions: Vec<Decision>,
    /// A run waits while this machine's disk is under a limit, whatever reason it shows.
    pub disk_held: bool,
}

/// Meta key of the battery no-spawn state: the reason text while blocked, `0` or absent when not.
pub const NO_SPAWN_KEY: &str = "power.no_spawn";

/// The reason spawns are paused for the battery, from the state the daemon tick keeps.
pub async fn no_spawn_reason_now(store: &dyn Store) -> Result<Option<String>> {
    Ok(store
        .meta_get(NO_SPAWN_KEY)
        .await?
        .filter(|v| !v.is_empty() && v != "0"))
}

/// Advance the persisted no-spawn state with one power reading. Called once per daemon tick;
/// the queue pass and auto start only read it. One event per change; the returned text is the
/// notification on entry. Events are appended to `store` and `hub` wakes its followers, so a
/// manager sees the change at once (the same effect as `Hub::emit`).
pub async fn sync_no_spawn(
    store: &dyn Store,
    hub: &crate::events::Hub,
    on_ac: Option<bool>,
    battery_pct: Option<f64>,
    power: &crate::config::PowerCfg,
) -> Result<Option<String>> {
    use crate::events::EventKind;
    let prev_val = no_spawn_reason_now(store).await?;
    let prev = prev_val.is_some();
    let next = capacity::no_spawn_next(prev, on_ac, battery_pct, power);
    let pct = battery_pct.map_or_else(|| "?".to_string(), |v| format!("{v:.0}"));
    if next {
        let reason = capacity::no_spawn_reason(battery_pct, power);
        if prev_val.as_deref() != Some(reason.as_str()) {
            store.meta_set(NO_SPAWN_KEY, &reason).await?;
        }
        if !prev {
            store
                .append_event(EventKind::NoSpawn.new_event(None, None, None, &reason))
                .await?;
            hub.wake_followers();
            return Ok(Some(format!("Battery {pct}%: fleet spawn paused")));
        }
    } else if prev {
        store.meta_set(NO_SPAWN_KEY, "0").await?;
        // same order as `no_spawn_next`: the setting wins over the power reading
        let why = if !power.battery_no_spawn {
            "turned off in config".to_string()
        } else if on_ac == Some(true) {
            format!("on AC, battery {pct}%")
        } else {
            format!("battery {pct}%")
        };
        store
            .append_event(EventKind::NoSpawnCleared.new_event(None, None, None, &why))
            .await?;
        hub.wake_followers();
    }
    Ok(None)
}

/// One queue or auto start decision about a ticket: a line of its project's `drain.log`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub project: String,
    pub ticket: String,
    pub kind: String,
    pub detail: String,
}

/// The calendar day (`YYYY-MM-DD`) of `at` in the system time zone: the day keys of the manager
/// cap and the prune archive names use the same clock as `drain.log`.
pub fn local_day(at: Timestamp) -> String {
    at.to_zoned_datetime(TimeZone::system())
        .strftime("%Y-%m-%d")
        .to_string()
}

/// `<state_dir>/runs/<project>/drain.log`.
pub fn drain_log_path(paths: &crate::paths::Paths, project: &str) -> PathBuf {
    paths.runs_dir.join(project).join("drain.log")
}

/// Append `YYYY-MM-DD HH:MM:SS <KIND> <ticket> <detail>` (local time) to the project's
/// `drain.log`. A write failure is logged, never raised: the log is a record, not a gate.
pub fn append_drain_log(
    paths: &crate::paths::Paths,
    project: &str,
    at: Timestamp,
    kind: &str,
    ticket: &str,
    detail: &str,
) {
    use std::io::Write;
    let when = at
        .to_zoned_datetime(TimeZone::system())
        .strftime("%Y-%m-%d %H:%M:%S")
        .to_string();
    let flat = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let line = format!("{when} {kind} {ticket} {}\n", flat(detail));
    let path = drain_log_path(paths, project);
    let res = path
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
        })
        .and_then(|mut f| f.write_all(line.as_bytes()));
    if let Err(e) = res {
        tracing::warn!(error = %e, path = %path.display(), "drain.log write failed");
    }
}

/// Write a pass's decisions. Each goes to the log of its own project, whichever project the
/// pass was started for (`fleet drain --project` only filters the report).
pub fn log_decisions(paths: &crate::paths::Paths, at: Timestamp, decisions: &[Decision]) {
    for d in decisions {
        append_drain_log(paths, &d.project, at, &d.kind, &d.ticket, &d.detail);
    }
}

/// Spawn times kept in memory per class, for the `recent` terms of the capacity formula.
#[derive(Default)]
pub struct RecentSpawns {
    spawns: Mutex<Vec<(Timestamp, SlotClass)>>,
    /// Remote runs placed per host, to count those started after the host's last sample.
    host_spawns: Mutex<Vec<(Timestamp, String)>>,
    /// The last idle review count and when it was taken; `None` inside means it failed.
    idle_reviews: Mutex<Option<(Timestamp, Option<u32>)>>,
    /// When a pass last tried to park a worker.
    park_try: Mutex<Option<Timestamp>>,
}

/// Shortest time between two tries to park a worker: the next sample has to show the memory the
/// last one gave back.
const PARK_EVERY: Duration = Duration::from_secs(10);

/// Placements older than this are in any sample taken since; forget them.
const HOST_SPAWN_KEEP: Duration = Duration::from_secs(900);

impl RecentSpawns {
    pub fn counts(&self, now: Timestamp, window: Duration) -> (u32, u32) {
        let mut g = self.spawns.lock().unwrap();
        g.retain(|(t, _)| now.duration_since(*t).unsigned_abs() < window);
        let n = |c| g.iter().filter(|(_, k)| *k == c).count() as u32;
        // a remote start counts with the light ones: the memory allowance is the same
        (
            n(SlotClass::Local),
            n(SlotClass::Light) + n(SlotClass::Remote),
        )
    }

    fn record(&self, at: Timestamp, class: SlotClass) {
        self.spawns.lock().unwrap().push((at, class));
    }

    fn record_host(&self, at: Timestamp, host: &str) {
        self.host_spawns.lock().unwrap().push((at, host.to_owned()));
    }

    /// Whether a park may be tried now; a yes counts as the try.
    fn park_due(&self, now: Timestamp) -> bool {
        let mut g = self.park_try.lock().unwrap();
        if g.is_some_and(|t| now.duration_since(t).unsigned_abs() < PARK_EVERY) {
            return false;
        }
        *g = Some(now);
        true
    }

    /// Runs placed on `host` at or after `since` (the host sample's time).
    pub(crate) fn host_since(&self, host: &str, since: Timestamp, now: Timestamp) -> u32 {
        let mut g = self.host_spawns.lock().unwrap();
        g.retain(|(t, _)| now.duration_since(*t).unsigned_abs() < HOST_SPAWN_KEEP);
        g.iter().filter(|(t, h)| h == host && *t >= since).count() as u32
    }
}

/// Free slots of `class` on this machine, from the live runs in `open` and the spawns
/// placed in the last `recent_spawn_secs` (`recent`: local, light). Same formula as the queue.
pub fn class_slots_free(
    sample: &crate::probe::SystemSample,
    machine: &CapacityCfg,
    open: &[crate::store::RunRow],
    recent: (u32, u32),
    class: SlotClass,
) -> u32 {
    let (live, light_live) = live_counts(open);
    let cap = capacity::compute_remote(
        sample,
        machine,
        live,
        light_live,
        remote_live(open),
        recent.0,
        recent.1,
    );
    match class {
        SlotClass::Local => cap.slots,
        SlotClass::Light => cap.light_slots,
        SlotClass::Remote => remote_room(capacity::remote_limit(sample, machine, recent.1)),
    }
}

/// Whether a slot of `class` is free: the `capacity::compute` the queue pass uses, without
/// recent spawns (see [`class_slots_free`] for those).
pub fn class_slot_free(
    sample: &crate::probe::SystemSample,
    machine: &CapacityCfg,
    open: &[crate::store::RunRow],
    class: SlotClass,
) -> bool {
    class_slots_free(sample, machine, open, (0, 0), class) > 0
}

/// A remote run has no local cap to count down: room or none.
fn remote_room(limit: Option<&str>) -> u32 {
    if limit.is_none() { u32::MAX } else { 0 }
}

/// Live runs hold a worker; used for machine and per-project counts.
pub(crate) fn is_live(state: RunState) -> bool {
    matches!(
        state,
        RunState::Spawning
            | RunState::Running
            | RunState::Blocked
            | RunState::Review
            | RunState::Closing
    )
}

/// A review run, or a review a manager spawned by hand as a work run.
pub(crate) fn is_review(r: &crate::store::RunRow) -> bool {
    r.kind == RunKind::Review || r.persona.as_deref() == Some("reviewer")
}

/// `2 idle workers in review hold memory`.
pub fn idle_reviews_note(n: u32) -> String {
    match n {
        1 => "1 idle worker in review holds memory".into(),
        _ => format!("{n} idle workers in review hold memory"),
    }
}

/// Runs that hold a worker slot: live states, minus a work run waiting in review (F57).
pub fn holds_slot(r: &crate::store::RunRow) -> bool {
    // A dead worker keeps its slot until liveness requeues it, so another run cannot take it.
    let awaiting_relaunch =
        r.state == RunState::Failed && r.fail_kind.as_deref() == Some("process_exited");
    awaiting_relaunch
        || (is_live(r.state) && !(r.kind == RunKind::Work && r.state == RunState::Review))
}

/// `(local, light)` live worker counts of the open runs on this machine; the one definition the queue, the
/// daemon's capacity reply and the `capacity` command share.
pub fn live_counts(open: &[crate::store::RunRow]) -> (u32, u32) {
    let count = |class| {
        open.iter()
            .filter(|r| r.host.is_none() && holds_slot(r) && slot_class(r.exec) == class)
            .count() as u32
    };
    (count(SlotClass::Local), count(SlotClass::Light))
}

/// Remote runs holding a slot whose agent is on this machine: they use its memory, no slot.
pub fn remote_live(open: &[crate::store::RunRow]) -> u32 {
    open.iter()
        .filter(|r| r.host.is_none() && holds_slot(r) && r.exec == ExecLevel::Remote)
        .count() as u32
}

/// Runs of `host` that hold a slot.
fn live_on_host(runs: &[&crate::store::RunRow], host: &str) -> u32 {
    runs.iter()
        .filter(|r| r.exec == ExecLevel::Remote && r.exec_host.as_deref() == Some(host))
        .count() as u32
}

/// The host gate of a remote run: `Some(reason)` while it must wait. Never falls back to local.
fn host_gate(
    run: &crate::store::RunRow,
    hosts: &dyn HostProbe,
    host_cfg: &(dyn Fn(&str) -> Option<HostCfg> + Sync),
    machine: &CapacityCfg,
    live_hosts: &HashMap<String, u32>,
    recent: &RecentSpawns,
    now: Timestamp,
) -> Option<String> {
    let Some(h) = run.exec_host.as_deref() else {
        return Some("waiting: remote run has no host".into());
    };
    let Some(cfg) = host_cfg(h) else {
        return Some(format!("waiting: host {h} is not configured"));
    };
    match hosts.get(h) {
        HostState::Unknown => Some(format!("waiting: host {h} not sampled yet")),
        HostState::Unreachable(_) => Some(format!("waiting: host {h} unreachable")),
        HostState::Up(sample, sampled_at) => {
            let live = live_hosts.get(h).copied().unwrap_or(0);
            let since = recent.host_since(h, sampled_at, now);
            host_limit(&sample, &cfg, machine, live, since)
                .map(|why| format!("waiting: host {h} {why}"))
        }
    }
}

/// Why a host takes no further remote run, `None` when it takes one: the one rule of the queue
/// and of `capacity`. `since` counts the runs placed after the sample.
pub(crate) fn host_limit(
    sample: &probe::SystemSample,
    cfg: &HostCfg,
    machine: &CapacityCfg,
    live: u32,
    since: u32,
) -> Option<String> {
    let max = cfg.max_runs.unwrap_or(cfg.slots);
    if live >= max {
        return Some(format!("full ({live} of {max} runs)"));
    }
    let mut m = machine.clone();
    m.hard_max = max;
    // runs placed since the sample are not in its free memory yet: count each at the
    // host's per-run estimate; the slot divisor stays the machine's per-worker figure
    let cap = capacity::compute_with(sample, &m, live, 0, since, 0, cfg.run_gb);
    if cap.slots > 0 {
        return None;
    }
    let limit = cap.limit.as_deref().unwrap_or("hard_max");
    let why = capacity::explain(limit, false, sample, &m, &cap);
    Some(why.strip_prefix("waiting: ").unwrap_or(&why).to_owned())
}

/// The machine of the run's newest launch that opened (`hub` for one of this machine).
async fn opened_on(store: &dyn Store, run: RunId, hub: &str) -> Result<Option<String>> {
    Ok(store
        .list_launches(run)
        .await?
        .into_iter()
        .rfind(|l| l.window_id.is_some() || l.block_id.is_some())
        .map(|l| l.host.unwrap_or_else(|| hub.to_owned())))
}

/// The machine to prefer for `run`: where it last opened, else (a review) where its work run
/// opened or is bound, else its own `host`. `run.host` alone never means it ran there.
async fn preferred_host(
    store: &dyn Store,
    run: &crate::store::RunRow,
    hub: &str,
) -> Result<Option<String>> {
    if let Some(host) = opened_on(store, run.id, hub).await? {
        return Ok(Some(host));
    }
    if run.kind == RunKind::Review
        && let Some(parent) = run.parent_run
    {
        if let Some(host) = opened_on(store, parent, hub).await? {
            return Ok(Some(host));
        }
        if let Some(host) = store.get_run(parent).await?.host {
            return Ok(Some(host));
        }
    }
    Ok(run.host.clone())
}

/// Why a run placed on `host` must still wait: the project's and the run's `requires`,
/// judged on the host's own sample. The project cap counts runs on every machine.
pub(crate) fn placed_gate(
    gates: &[crate::store::RunGate],
    cfg: &Config,
    probes: &[Box<dyn probe::Probe>],
    host: &WorkerHost,
    zoned: &jiff::ZonedDateTime,
    live_in_project: u32,
) -> Option<String> {
    let sample = &host.beat.as_ref()?.sample;
    let name = &host.cfg.name;
    for p in probes {
        if let Err(r) = p.check(sample, &cfg.requires, zoned.clone(), live_in_project) {
            return Some(if p.name() == "max_workers" {
                r
            } else {
                format!("waiting: {name} {r}")
            });
        }
    }
    probe::check_gates(probes, sample, gates, zoned.clone(), live_in_project)
        .err()
        .map(|r| format!("waiting: {name} {r}"))
}

/// `spawn --host` asked for a machine other than this one, and no candidate is that machine:
/// the run waits, it never runs here instead.
pub(crate) fn asked_elsewhere(
    run: &crate::store::RunRow,
    machine_name: Option<&str>,
) -> Option<String> {
    let list = run
        .requires
        .iter()
        .filter_map(|g| g.requires.hosts.as_ref())
        .find(|l| !placement::lists_hub(l, machine_name))?;
    Some(format!("waiting: {} is not available", list.join(", ")))
}

/// How long one idle review count is reused.
const IDLE_REVIEWS_TTL: Duration = Duration::from_secs(60);
/// All of the counting: it runs when the machine is loaded and Rex slow.
const IDLE_REVIEWS_TIMEOUT: Duration = Duration::from_secs(2);

/// The count for the memory note. Only a hint, so it never fails and never takes longer than
/// [`IDLE_REVIEWS_TIMEOUT`]: a timeout or an error counts as none. Both are cached as well.
pub async fn idle_reviews_hint(
    spawner: &dyn Spawner,
    open: &[crate::store::RunRow],
    recent: &RecentSpawns,
    now: Timestamp,
) -> u32 {
    let cached = *recent.idle_reviews.lock().unwrap();
    if let Some((at, n)) = cached
        && now.duration_since(at).unsigned_abs() < IDLE_REVIEWS_TTL
    {
        return n.unwrap_or(0);
    }
    let n = match tokio::time::timeout(IDLE_REVIEWS_TIMEOUT, spawner.idle_reviews(open)).await {
        Ok(Ok(n)) => Some(n),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "counting idle review workers failed");
            None
        }
        Err(_) => {
            tracing::warn!("counting idle review workers timed out");
            None
        }
    };
    *recent.idle_reviews.lock().unwrap() = Some((now, n));
    n.unwrap_or(0)
}

/// [`pass_placed`] without worker hosts.
#[allow(clippy::too_many_arguments)]
pub async fn pass_with(
    store: &dyn Store,
    sampler: &dyn Sampler,
    cfg_for: &(dyn Fn(&str) -> Config + Sync),
    clock: &dyn Clock,
    spawner: &dyn Spawner,
    machine: &CapacityCfg,
    recent: &RecentSpawns,
    hosts: &dyn HostProbe,
    host_cfg: &(dyn Fn(&str) -> Option<HostCfg> + Sync),
) -> Result<PassReport> {
    pass_placed(
        store,
        sampler,
        cfg_for,
        clock,
        spawner,
        machine,
        recent,
        hosts,
        host_cfg,
        &[],
    )
    .await
}

/// One drain pass. `machine` is the global capacity config; `recent` is owned by the daemon.
/// `workers` are the worker hosts of a coordinator; a run placed on one holds none of this
/// machine's slots.
#[allow(clippy::too_many_arguments)]
pub async fn pass_placed(
    store: &dyn Store,
    sampler: &dyn Sampler,
    cfg_for: &(dyn Fn(&str) -> Config + Sync),
    clock: &dyn Clock,
    spawner: &dyn Spawner,
    machine: &CapacityCfg,
    recent: &RecentSpawns,
    hosts: &dyn HostProbe,
    host_cfg: &(dyn Fn(&str) -> Option<HostCfg> + Sync),
    workers: &[WorkerHost],
) -> Result<PassReport> {
    // placements of this pass are added to the hosts' counts
    let mut workers = workers.to_vec();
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
        .filter(|r| r.host.is_none() && slot_class(r.exec) == SlotClass::Local)
        .count() as u32;
    let mut light_live = live_runs
        .iter()
        .filter(|r| r.host.is_none() && slot_class(r.exec) == SlotClass::Light)
        .count() as u32;
    let mut remote_agents = remote_live(&open);
    let mut live_hosts: HashMap<String, u32> = HashMap::new();
    for r in &live_runs {
        if let (ExecLevel::Remote, Some(h)) = (r.exec, &r.exec_host) {
            live_hosts.insert(h.clone(), live_on_host(&live_runs, h));
        }
    }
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
    let no_spawn_reason = no_spawn_reason_now(store).await?;
    let (mut recent_local, mut recent_light) =
        recent.counts(now, Duration::from_secs(machine.recent_spawn_secs));
    let recompute = |live, light_live, remote, rl, rli| -> Capacity {
        let mut c = capacity::compute_remote(&sample, machine, live, light_live, remote, rl, rli);
        if let Some(r) = &no_spawn_reason {
            capacity::block_slots(&mut c, r);
        }
        c
    };
    let mut cap = recompute(live, light_live, remote_agents, recent_local, recent_light);
    let (mut free_local, mut free_light) = (cap.slots, cap.light_slots);
    // the gate that holds a class at zero, with its measured and configured values
    let slot_reason = |class: SlotClass, cap: &Capacity| -> String {
        if let Some(r) = &no_spawn_reason {
            return r.clone();
        }
        // only for local and light runs: a remote run asks `capacity::remote_limit`
        let light = class == SlotClass::Light;
        let limit = if light {
            cap.light_limit.as_deref()
        } else {
            cap.limit.as_deref()
        };
        let fallback = if light { "light_max" } else { "hard_max" };
        capacity::explain(limit.unwrap_or(fallback), light, &sample, machine, cap)
    };

    let probes = probe::all();
    let zoned = now.to_zoned_datetime(TimeZone::system());

    // Fair share: highest priority, then reviews (a finished one closes a worker), then the project with the least live workers per unit of
    // weight, then oldest. Re-picked after every start, since a start changes the shares.
    // one config lookup per project, not one per comparison
    let mut weights: HashMap<String, f64> = HashMap::new();
    for r in &queued {
        weights
            .entry(r.project.clone())
            .or_insert_with(|| cfg_for(&r.project).weight);
    }
    let holds = spawner.account_holds(&queued).await?;
    // a run whose tab still runs here is adopted here, never placed on a worker
    let mut tabbed = Vec::new();
    if !workers.is_empty() {
        for r in queued.iter().filter(|r| r.host.is_none()) {
            let launches = store.list_launches(r.id).await?;
            if launches
                .last()
                .is_some_and(|l| l.on_hub() && l.ended_at.is_none() && l.window_id.is_some())
            {
                tabbed.push(r.clone());
            }
        }
    }
    let live_here = if tabbed.is_empty() {
        Some(HashSet::new())
    } else {
        match spawner.live_here(&tabbed).await {
            Ok(l) => Some(l),
            Err(e) => {
                tracing::warn!(error = %e, "tabs of queued runs not checked");
                None
            }
        }
    };
    let mut remaining = queued;
    // a run that would start if there were more free memory
    let mut wants_memory = false;
    // a stop ends the pass here: nothing more is placed, claimed or started
    while !remaining.is_empty() && !spawner.stopping() {
        let share = |r: &crate::store::RunRow| -> f64 {
            let live = f64::from(per_project.get(&r.project).copied().unwrap_or(0));
            live / weights[&r.project]
        };
        let mut best = 0;
        for i in 1..remaining.len() {
            let (a, b) = (&remaining[i], &remaining[best]);
            let ord = b
                .priority
                .cmp(&a.priority)
                .then(is_review(b).cmp(&is_review(a)))
                .then(share(a).total_cmp(&share(b)))
                .then(a.enqueued_at.cmp(&b.enqueued_at))
                .then(a.id.cmp(&b.id));
            if ord.is_lt() {
                best = i;
            }
        }
        let run = remaining.remove(best);
        let class = slot_class(run.exec);
        let remote_limit = capacity::remote_limit(&sample, machine, recent_light);
        let free = |c: SlotClass, l: u32, li: u32| match c {
            SlotClass::Local => l,
            SlotClass::Light => li,
            SlotClass::Remote if no_spawn_reason.is_some() => 0,
            SlotClass::Remote => remote_room(remote_limit),
        };
        let mut memory_held = false;
        let memory_limit = |class: SlotClass, cap: &Capacity| {
            let limit = if class == SlotClass::Light {
                &cap.light_limit
            } else {
                &cap.limit
            };
            limit.as_deref() == Some("memory")
        };
        let cfg = cfg_for(&run.project);
        // what holds the run besides the slots: its project, its host, its account
        let other_gate = || -> Option<String> {
            let live_in_project = per_project.get(&run.project).copied().unwrap_or(0);
            for p in &probes {
                if let Err(r) = p.check(&sample, &cfg.requires, zoned.clone(), live_in_project) {
                    return Some(if p.name() == "max_workers" {
                        r
                    } else {
                        format!("waiting: {r}")
                    });
                }
            }
            if let Err(r) = probe::check_gates(
                &probes,
                &sample,
                &run.requires,
                zoned.clone(),
                live_in_project,
            ) {
                return Some(format!("waiting: {r}"));
            }
            holds.get(&run.id).cloned()
        };
        let local_reason = 'decide: {
            if class == SlotClass::Remote {
                if let Some(r) = &no_spawn_reason {
                    break 'decide Some(r.clone());
                }
                // the host's reason says more than this machine's
                let host = host_gate(&run, hosts, host_cfg, machine, &live_hosts, recent, now);
                if let Some(r) = host.or_else(other_gate) {
                    break 'decide Some(r);
                }
                memory_held = remote_limit == Some("memory");
                break 'decide remote_limit
                    .map(|l| capacity::explain(l, true, &sample, machine, &cap));
            }
            if free_local == 0 && free_light == 0 {
                memory_held = memory_limit(class, &cap);
                break 'decide Some(slot_reason(class, &cap));
            }
            if let Some(r) = other_gate() {
                break 'decide Some(r);
            }
            if free(class, free_local, free_light) == 0 {
                memory_held = memory_limit(class, &cap);
                break 'decide Some(slot_reason(class, &cap));
            }
            None
        };

        let adopt = live_here.as_ref().is_some_and(|l| l.contains(&run.id));
        // a run with a launch open on a host goes only there: its worktree and unpushed work
        // live there, and its worker may still run
        let mut parked_here = false;
        // the host the owner's relaunch waits for, when a launch opened a tab there
        let pinned = match store.meta_get(&owner_relaunch_key(run.id)).await? {
            Some(h) if h == run.host.as_deref().unwrap_or("") => {
                let launches = store.list_launches(run.id).await?;
                launches
                    .iter()
                    .any(|l| l.host == run.host && (l.window_id.is_some() || l.block_id.is_some()))
                    .then_some(h)
            }
            _ => None,
        };
        // a reviewer that waits for a rebase goes only to the host of that worktree
        let rebase = crate::review::rebase_wait(store, &run).await?;
        let mut open_on = if let Some(w) = &rebase {
            Some((w.host.clone(), false))
        } else if run.host.is_none() && workers.is_empty() {
            None
        } else {
            let launches = store.list_launches(run.id).await?;
            // a parked session is on this machine: its wake waits here for whatever holds it,
            // unless the owner asked for another machine
            parked_here = run.host.is_none()
                && asked_elsewhere(&run, cfg.machine.name.as_deref()).is_none()
                && crate::park::holds_last(store, run.id, &launches).await?;
            current_launch(&launches)
                .filter(|l| l.ended_at.is_none())
                .and_then(|l| l.host.clone().map(|h| (h, unanswered(l))))
        };
        // for a run whose last launch ended, the pin is what keeps it on that host
        let mut pin = None;
        if open_on.is_none() {
            match &pinned {
                Some(h) if h.is_empty() => parked_here = true,
                Some(h) => {
                    pin = Some(h.clone());
                    open_on = Some((h.clone(), false));
                }
                None => {}
            }
        }
        let held = open_on.as_ref().and_then(|(host, silent)| {
            if *silent {
                return Some(crate::spawn::unanswered_text(host));
            }
            match workers
                .iter()
                .find(|w| w.cfg.name == *host)
                .map(|w| w.state)
            {
                Some(WorkerState::Up | WorkerState::Locked) => None,
                Some(WorkerState::Skewed) => Some(format!("waiting: host {host} skewed")),
                _ => Some(format!("waiting: host {host} down")),
            }
        });
        let not_yet = rebase.is_some_and(|w| w.not_before > now.as_second());
        // a forced launch queued again by a slow login asks for no slot, as the first try
        let forced = store
            .meta_get(&crate::spawn::login_forced_key(run.id))
            .await?
            .is_some();
        let local_reason = local_reason.filter(|_| !forced);
        // a login that timed out is tried again only once its backoff is over
        let login_wait = store
            .meta_get(&crate::spawn::login_retry_key(run.id))
            .await?
            .and_then(|v| crate::ops::parse_relaunch_retry(&v))
            .is_some_and(|(_, at)| at > now.as_second());
        let target = if login_wait {
            let why = run.waiting_reason.clone();
            Place::Wait(why.unwrap_or_else(|| "waiting: the login timed out".into()))
        } else if forced {
            Place::Local
        } else if not_yet {
            let host = open_on.as_ref().map_or("", |(h, _)| h);
            Place::Wait(crate::review::rebase_reason(host))
        } else if let Some(why) = held {
            Place::Wait(why)
        } else if live_here.is_none() && tabbed.iter().any(|r| r.id == run.id) {
            Place::Wait("waiting: the tab of the last launch cannot be checked".into())
        } else if open_on.is_none() && (workers.is_empty() || adopt || parked_here) {
            Place::Local
        } else {
            let mut layers = vec![&cfg.requires];
            layers.extend(run.requires.iter().map(|g| &g.requires));
            let runtime = run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
            let hub = cfg.machine.name.as_deref().unwrap_or("local");
            let prefer = preferred_host(store, &run, hub).await?;
            let ask = Ask {
                project: &run.project,
                layers,
                runtime,
                account: crate::spawn::sticky_account(&cfg, runtime, run.account.as_deref()),
                needs_op: run.kind == RunKind::Work || !cfg.guards.secrets_allow.is_empty(),
                // on a worker host the agent of a remote run takes a light slot there
                light: run.kind == RunKind::Review || class != SlotClass::Local,
                prefer: prefer.as_deref(),
            };
            let room = LocalRoom {
                name: cfg.machine.name.as_deref(),
                free: if local_reason.is_none() && open_on.is_none() {
                    free(class, free_local, free_light)
                } else {
                    0
                },
            };
            let live_in_project = per_project.get(&run.project).copied().unwrap_or(0);
            let gate = |w: &WorkerHost| {
                placed_gate(&run.requires, &cfg, &probes, w, &zoned, live_in_project)
            };
            match &open_on {
                None => placement::place_gated(&ask, &workers, &room, machine, &gate),
                Some((host, _)) => {
                    let only: Vec<WorkerHost> = workers
                        .iter()
                        .filter(|w| w.cfg.name == *host)
                        .cloned()
                        .collect();
                    match placement::place_gated(&ask, &only, &room, machine, &gate) {
                        Place::Local => Place::Wait(format!("waiting: {host} is not available")),
                        other => other,
                    }
                }
            }
        };
        let target = match (target, &pin) {
            (Place::Wait(why), Some(host)) => Place::Wait(format!(
                "waiting: waits for host {host}, which has its work: {}",
                why.strip_prefix("waiting: ").unwrap_or(&why)
            )),
            (other, _) => other,
        };
        let (on, reason) = match target {
            // its worker is already running: no slot or gate applies
            Place::Local if adopt => (None, None),
            Place::Local => (
                None,
                match (
                    asked_elsewhere(&run, cfg.machine.name.as_deref()),
                    local_reason,
                ) {
                    (Some(r), _) => Some(r),
                    (None, Some(r)) if memory_held => {
                        wants_memory |= other_gate().is_none();
                        match idle_reviews_hint(spawner, &open, recent, now).await {
                            0 => Some(r),
                            n => Some(format!("{r}, {}", idle_reviews_note(n))),
                        }
                    }
                    (None, r) => r,
                },
            ),
            Place::Wait(r) => (None, Some(r)),
            Place::On(name) => {
                let at = workers.iter().position(|w| w.cfg.name == name);
                // the build host of a `remote:` run is still this machine's to judge
                let why = (run.exec == ExecLevel::Remote)
                    .then(|| host_gate(&run, hosts, host_cfg, machine, &live_hosts, recent, now))
                    .flatten();
                (at.map(|i| (i, name)), why)
            }
        };

        if let Some(reason) = reason {
            let disk_min = run
                .requires
                .iter()
                .map(|g| &g.requires)
                .chain([&cfg.requires])
                .filter_map(|r| r.disk_min_gb)
                .fold(machine.min_disk_gb, f64::max);
            // the janitor frees this machine's disk: no use for a run it cannot take
            let name = cfg.machine.name.as_deref();
            let layers: Vec<_> = [&cfg.requires]
                .into_iter()
                .chain(run.requires.iter().map(|g| &g.requires))
                .collect();
            let here = open_on.is_none()
                && asked_elsewhere(&run, name).is_none()
                && (workers.is_empty()
                    || adopt
                    || parked_here
                    || placement::hub_may_take(&layers, &workers, name));
            report.disk_held |= here && sample.disk_free_gb < disk_min;
            if run.waiting_reason.as_deref() != Some(reason.as_str()) {
                report.decisions.push(Decision {
                    project: run.project.clone(),
                    ticket: run.ticket.clone(),
                    kind: "WAITING".into(),
                    detail: reason.clone(),
                });
                store
                    .set_waiting_reason(run.id, Some(reason.clone()))
                    .await?;
            }
            report.waiting.push((run.id, reason));
            continue;
        }

        // placed before the claim: a `spawning` run is never re-placed
        let host = on.as_ref().map(|(_, name)| name.as_str());
        if run.host.as_deref() != host && !store.place_run(run.id, host).await? {
            continue;
        }
        if spawner.stopping() {
            break;
        }
        let claimed = match spawner.asked(run.id) {
            None => store.claim_queued(run.id).await?,
            Some(note) => {
                let (to, why) = (RunState::Spawning, Cause::Scheduler);
                match store.transition(run.id, to, why, Some(note.into())).await {
                    Ok(_) => true,
                    Err(e) if store.get_run(run.id).await?.state == RunState::Queued => {
                        return Err(e);
                    }
                    Err(_) => false,
                }
            }
        };
        if !claimed {
            continue;
        }
        // cosmetic (the claim cleared it): an error here must not strand the claimed run
        if let Err(e) = store.set_waiting_reason(run.id, None).await {
            tracing::warn!(run = run.id, error = %e, "clearing the waiting reason failed");
        }
        if let (ExecLevel::Remote, Some(h)) = (run.exec, &run.exec_host) {
            *live_hosts.entry(h.clone()).or_default() += 1;
            recent.record_host(now, h);
        }
        match &on {
            Some((i, _)) => {
                let w = &mut workers[*i];
                if run.kind == RunKind::Review || class != SlotClass::Local {
                    w.light_live += 1;
                } else {
                    w.live += 1;
                }
                w.placed_since_beat += 1;
            }
            None => {
                match class {
                    SlotClass::Local => {
                        live += 1;
                        recent_local += 1;
                    }
                    SlotClass::Light => {
                        light_live += 1;
                        recent_light += 1;
                    }
                    SlotClass::Remote => {
                        remote_agents += 1;
                        recent_light += 1;
                    }
                }
                cap = recompute(live, light_live, remote_agents, recent_local, recent_light);
                (free_local, free_light) = (cap.slots, cap.light_slots);
                recent.record(now, class);
            }
        }
        *per_project.entry(run.project.clone()).or_default() += 1;
        let decision = |kind: &str, detail: String| Decision {
            project: run.project.clone(),
            ticket: run.ticket.clone(),
            kind: kind.into(),
            detail,
        };
        match spawner.start(run.id).await {
            Ok(()) => {
                // shutdown may have taken the claim back: nothing was started
                if spawner.stopping() && store.get_run(run.id).await?.state == RunState::Queued {
                    continue;
                }
                report.decisions.push(decision(
                    "STARTED",
                    match &on {
                        Some((_, h)) => format!("run {} on {h}", run.id),
                        None => format!("run {}", run.id),
                    },
                ));
                report.started.push(run.id);
            }
            Err(e) => {
                report
                    .decisions
                    .push(decision("START_FAILED", e.to_string()));
                report.failed.push((run.id, e.to_string()));
            }
        }
    }
    if wants_memory && !spawner.stopping() && machine.park_idle_review && recent.park_due(now) {
        // the memory comes back a moment later: the next pass measures it and starts the run
        match spawner.park_one(&open).await {
            Ok(Some(id)) => {
                *recent.idle_reviews.lock().unwrap() = None;
                if let Some(r) = open.iter().find(|r| r.id == id) {
                    report.decisions.push(Decision {
                        project: r.project.clone(),
                        ticket: r.ticket.clone(),
                        kind: "PARKED".into(),
                        detail: "idle in review, ended to free memory; its session is kept".into(),
                    });
                }
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(error = %e, "parking an idle review worker failed"),
        }
    }
    Ok(report)
}
