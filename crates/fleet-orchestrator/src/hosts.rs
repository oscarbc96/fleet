//! Hub-side state of worker hosts.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::config::{HostCfg, HostRole};
use crate::link::wire::{
    AccountSeen, Beat, Compat, HeldLaunch, LINK_VERSION, LaunchRef, OpState, compat,
};
use crate::paths::RunKind;
use crate::placement::{HostState, WorkerHost};
use crate::protocol::RunView;
use crate::queue::{SlotClass, holds_slot, slot_class};
use crate::redact::redact;
use crate::state::RunState;
use crate::store::{HostRow, LaunchId, RunFilter, RunId, RunRow, Store};

/// `FLEET_TEST_LINK_TIMERS=<factor>` multiplies the link timers, so tests need not wait for
/// minutes.
#[cfg(feature = "test-hooks")]
const TIMERS_ENV: &str = "FLEET_TEST_LINK_TIMERS";
/// `FLEET_TEST_LINK_VERSION=<major>.<minor>` makes this machine claim another link version.
#[cfg(feature = "test-hooks")]
const VERSION_ENV: &str = "FLEET_TEST_LINK_VERSION";

#[cfg(feature = "test-hooks")]
fn test_scale() -> f64 {
    std::env::var(TIMERS_ENV)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|f| f.is_finite() && *f > 0.0)
        .unwrap_or(1.0)
}

#[cfg(not(feature = "test-hooks"))]
fn test_scale() -> f64 {
    1.0
}

/// A link timer (or `hub.strand_after`) as it runs.
pub fn scaled(d: Duration) -> Duration {
    d.mul_f64(test_scale())
}

/// The link timers.
#[derive(Debug, Clone, Copy)]
pub struct Timers {
    /// Between a host's beats.
    pub beat: Duration,
    /// A host is `up` while its last beat is younger.
    pub fresh: Duration,
    /// Beat age at which the probe starts.
    pub probe_from: Duration,
    /// Beat age from which a failed probe means `down`.
    pub down: Duration,
    pub probe_every: Duration,
}

impl Timers {
    pub fn current() -> Timers {
        let s = |secs| scaled(Duration::from_secs(secs));
        Timers {
            beat: s(15),
            fresh: s(45),
            probe_from: s(105),
            down: s(120),
            probe_every: s(30),
        }
    }
}

/// The link version this machine claims.
pub fn link_version() -> (u32, u32) {
    #[cfg(feature = "test-hooks")]
    if let Some(v) = std::env::var(VERSION_ENV).ok().and_then(|v| {
        let (major, minor) = v.split_once('.')?;
        Some((major.parse().ok()?, minor.parse().ok()?))
    }) {
        return v;
    }
    LINK_VERSION
}

fn link_of(h: &HostRow) -> Option<(u32, u32)> {
    Some((h.link_major?, h.link_minor?))
}

/// The state of a host, first rule that matches. `probe` is the last answer of its fleetd
/// since the last beat.
pub fn next_state(now: i64, h: &HostRow, _connected: bool, probe: Option<bool>) -> HostState {
    if link_of(h).is_some_and(|l| compat(l) == Compat::Skewed) {
        return HostState::Skewed;
    }
    let Some(last) = h.last_beat else {
        return HostState::Never;
    };
    let age = Duration::from_secs(u64::try_from(now.saturating_sub(last)).unwrap_or(0));
    let t = Timers::current();
    if age < t.fresh {
        match h.op_state.as_deref() {
            Some("locked") => HostState::Locked,
            _ => HostState::Up,
        }
    } else if age >= t.down && probe == Some(false) {
        HostState::Down
    } else {
        HostState::Stale
    }
}

/// The host as the store knows it, with no load counted.
pub fn worker_host(cfg: &HostCfg, row: Option<&HostRow>) -> WorkerHost {
    WorkerHost {
        cfg: cfg.clone(),
        state: row
            .and_then(|r| HostState::parse(&r.state))
            .unwrap_or(HostState::Never),
        draining: row.is_some_and(|r| r.drain),
        beat: row
            .and_then(|r| r.beat.as_deref())
            .and_then(|b| serde_json::from_str::<Beat>(b).ok()),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

/// The configured worker hosts of a coordinator whose link is not running: none of them has
/// connected, so what needs one waits.
pub fn unlinked(cfgs: &[HostCfg]) -> Vec<WorkerHost> {
    cfgs.iter()
        .filter(|c| c.role == HostRole::Worker)
        .map(|c| worker_host(c, None))
        .collect()
}

/// `workers` with the load the store knows of.
pub(crate) async fn loaded(store: &dyn Store, mut workers: Vec<WorkerHost>) -> Vec<WorkerHost> {
    if workers.is_empty() {
        return workers;
    }
    let read = async {
        let rows = store.list_hosts().await?;
        let open = RunFilter {
            open_only: true,
            ..Default::default()
        };
        let open = store.list_runs(open).await?;
        let mut started = HashMap::new();
        for run in open.iter().filter(|r| r.host.is_some()) {
            let launch = store.latest_launch(run.id).await?;
            if let Some(at) = launch.and_then(|l| l.started_at) {
                started.insert(run.id, at);
            }
        }
        Ok::<_, crate::Error>((rows, open, started))
    };
    match read.await {
        Ok((rows, open, started)) => fill(&mut workers, &rows, &open, &started),
        // a host with an unknown load takes nothing
        Err(e) => {
            tracing::warn!(error = %e, "worker hosts not read");
            for w in &mut workers {
                w.draining = true;
            }
        }
    }
    workers
}

/// Fill in what the store knows now: each host's load from the open runs, and its drain mark
/// from `rows`. A run is placed since the last beat when that beat did not name it as live and
/// the run is still spawning, or its launch in `started` is not older than the beat or does
/// not exist yet: it is not in the host's sample, on every pass until the host reports it. Both
/// times are on the hub's clock.
pub fn fill(
    workers: &mut [WorkerHost],
    rows: &[HostRow],
    open: &[RunRow],
    started: &HashMap<RunId, i64>,
) {
    for w in workers {
        let row = rows.iter().find(|r| r.name == w.cfg.name);
        if let Some(r) = row {
            w.draining = r.drain;
        }
        let last_beat = row.and_then(|r| r.last_beat);
        (w.live, w.light_live, w.placed_since_beat) = (0, 0, 0);
        let on_host = |r: &&RunRow| r.host.as_deref() == Some(w.cfg.name.as_str());
        for run in open.iter().filter(on_host).filter(|r| holds_slot(r)) {
            if run.kind == RunKind::Review || slot_class(run.exec) == SlotClass::Light {
                w.light_live += 1;
            } else {
                w.live += 1;
            }
            let reported = w
                .beat
                .as_ref()
                .is_some_and(|b| b.live.iter().any(|l| l.run == run.id));
            // a spawn call may outlast many beats, and no beat lists the run until it ends
            let older = run.state != RunState::Spawning
                && started
                    .get(&run.id)
                    .zip(last_beat)
                    .is_some_and(|(launch, beat)| *launch < beat);
            if !reported && !older {
                w.placed_since_beat += 1;
            }
        }
    }
}

/// Set `host_state` on the placed runs whose host is not up, `unknown` for a host `hosts`
/// does not list (gone from the config, or no link). `hosts` is the coordinator's memory: no
/// I/O.
pub fn fill_host_state(views: &mut [RunView], hosts: &[WorkerHost]) {
    for v in views {
        v.host_state = v.placed_on.as_deref().and_then(|name| {
            match hosts.iter().find(|h| h.cfg.name == name) {
                Some(h) if h.state == HostState::Up => None,
                Some(h) => Some(h.state.as_str().into()),
                None => Some("unknown".into()),
            }
        });
    }
}

/// Name the host of each placed run, and its state when it is not up, in front of its reason,
/// for the text of `fleet ls`. Runs of this machine are left as they are.
pub fn mark_hosts(views: &mut [RunView]) {
    for v in views {
        let Some(host) = v.placed_on.as_deref().map(shown) else {
            continue;
        };
        let mut mark = format!("@{host}");
        if let Some(state) = &v.host_state {
            mark = format!("{mark} host {host} {}", shown(state));
        }
        if let Some(reason) = v.waiting_reason.as_ref().or(v.question.as_ref()) {
            mark = format!("{mark} {reason}");
        }
        v.waiting_reason = Some(mark);
    }
}

/// Params of `hosts.drain` and `hosts.undrain`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostName {
    pub name: String,
}

/// One worker host in the `hosts.ls` reply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostView {
    pub name: String,
    pub role: String,
    pub state: String,
    pub draining: bool,
    pub detail: Option<String>,
    /// Runs holding a slot there.
    pub runs: u32,
    /// Open runs placed there, holding a slot or not.
    #[serde(default)]
    pub open_runs: u32,
    pub max_runs: u32,
    pub free_gb: Option<f64>,
    pub disk_free_gb: Option<f64>,
    pub op: Option<String>,
    pub accounts: Vec<AccountSeen>,
    pub runtimes: Vec<String>,
    pub version: Option<String>,
    pub link: Option<(u32, u32)>,
    pub last_beat_age_s: Option<u64>,
    /// When the strand alert of this down period was claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strand_notified_at: Option<i64>,
}

/// The `hosts.ls` reply: every configured worker host, in config order.
pub fn views(cfgs: &[HostCfg], rows: &[HostRow], open: &[RunRow], now: i64) -> Vec<HostView> {
    cfgs.iter()
        .filter(|c| c.role == HostRole::Worker)
        .map(|cfg| {
            let row = rows.iter().find(|r| r.name == cfg.name);
            let mut w = [worker_host(cfg, row)];
            // the view shows no placement count, so it needs no launch times
            fill(&mut w, rows, open, &HashMap::new());
            let [w] = w;
            let beat = w.beat.as_ref();
            HostView {
                name: cfg.name.clone(),
                role: "worker".into(),
                state: w.state.as_str().into(),
                draining: w.draining,
                detail: row.and_then(|r| r.detail.clone()),
                runs: w.live + w.light_live,
                open_runs: open
                    .iter()
                    .filter(|r| r.host.as_deref() == Some(cfg.name.as_str()))
                    .count() as u32,
                max_runs: cfg.max_runs.unwrap_or(cfg.slots),
                free_gb: beat.map(|b| b.sample.free_gb),
                disk_free_gb: beat.map(|b| b.sample.disk_free_gb),
                op: beat.map(|b| op_name(b.op).into()),
                accounts: beat.map(|b| b.accounts.clone()).unwrap_or_default(),
                runtimes: beat.map(|b| b.runtimes.clone()).unwrap_or_default(),
                version: row.and_then(|r| r.version.clone()),
                link: row.and_then(link_of),
                strand_notified_at: row.and_then(|r| r.strand_notified_at),
                last_beat_age_s: row
                    .and_then(|r| r.last_beat)
                    .map(|t| u64::try_from(now.saturating_sub(t)).unwrap_or(0)),
            }
        })
        .collect()
}

/// The name the store keeps in `hosts.op_state`.
pub fn op_name(op: OpState) -> &'static str {
    match op {
        OpState::Unlocked => "unlocked",
        OpState::Locked => "locked",
        OpState::Missing => "missing",
        OpState::Unknown => "unknown",
    }
}

/// One of the hub's launches of a run on the host that reconnected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchOnHost {
    pub id: LaunchId,
    pub n: u32,
    /// A tab was opened for it.
    pub opened: bool,
    pub ended: bool,
}

/// A hub run with what it has on the host that reconnected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOnHost {
    pub run: RunId,
    pub state: RunState,
    /// The run's current launch (the highest `n` of `launches`) lives on this host.
    pub current_here: bool,
    pub launches: Vec<LaunchOnHost>,
}

/// What the hub does about a host's launches. A launch id is in at most one list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Resync {
    /// Held by the host and the run's from now on; at most one per run.
    pub adopt: Vec<LaunchRef>,
    /// Send the same launch again.
    pub resend: Vec<LaunchRef>,
    /// Held by the host and not wanted.
    pub stop: Vec<LaunchRef>,
    /// Opened on the host, which no longer knows it.
    pub lost: Vec<LaunchRef>,
}

impl RunOnHost {
    /// The current launch, when it lives on this host.
    fn current(&self) -> Option<&LaunchOnHost> {
        self.launches
            .iter()
            .max_by_key(|l| l.n)
            .filter(|_| self.current_here)
    }

    /// The newest launch that is open or did open: a later one that was refused leaves this
    /// one as the run's worker.
    fn live(&self) -> Option<&LaunchOnHost> {
        self.current()?;
        self.launches
            .iter()
            .filter(|l| l.opened || !l.ended)
            .max_by_key(|l| l.n)
    }
}

enum Verdict {
    Adopt,
    Stop,
    Leave,
}

/// What a held launch is to its run, before the run's other held launches are counted.
fn judge(run: Option<&RunOnHost>, at: &LaunchRef) -> Verdict {
    let Some((run, current)) = run
        .filter(|r| r.state != RunState::Closed)
        .and_then(|r| Some((r, r.current()?)))
    else {
        return Verdict::Stop;
    };
    let closing = run.state == RunState::Closing;
    let own = run.launches.iter().find(|l| l.id == at.launch_id);
    if !closing && own.is_some_and(|l| l.ended && !l.opened) {
        // the hub refused it for good: what the host kept of it must not open later
        return Verdict::Stop;
    }
    if at.launch_id == current.id {
        // the close is under way
        return if closing {
            Verdict::Leave
        } else {
            Verdict::Adopt
        };
    }
    if at.launch_n > current.n {
        // a closing run takes no new launch
        return if closing {
            Verdict::Stop
        } else {
            Verdict::Adopt
        };
    }
    if at.launch_n == current.n {
        // the hub refused its own launch with that number
        let refused = !current.opened && current.ended;
        // or the host relaunched its worker first: the hub's relaunch cannot open there
        let beaten = !current.opened
            && run
                .launches
                .iter()
                .any(|l| l.n < current.n && l.opened && !l.ended);
        return if (refused || beaten) && !closing {
            Verdict::Adopt
        } else {
            Verdict::Stop
        };
    }
    // an unanswered relaunch: the host's older worker may be all the run has
    let unanswered = !current.opened && !current.ended;
    // every newer launch was refused: the held one is the run's live one
    let superseded = run
        .launches
        .iter()
        .any(|l| l.n > at.launch_n && (l.opened || !l.ended));
    if !superseded {
        // the hub may not have its answer yet, or was cut short while it put the run back
        let pending = run.state == RunState::Spawning || own.is_some_and(|l| !l.opened && !l.ended);
        // a relaunch of the host's own, whose `Launched` signal has not come yet
        let relaunched = own.is_none() && run.live().is_some_and(|l| at.launch_n > l.n);
        return if (pending || relaunched) && !closing {
            Verdict::Adopt
        } else {
            Verdict::Leave
        };
    }
    if unanswered {
        Verdict::Leave
    } else {
        Verdict::Stop
    }
}

/// Compare the hub's runs with the launches a host says it holds. No I/O. The lists are sorted
/// by run, launch number and id.
pub fn resync(hub: &[RunOnHost], held: &[HeldLaunch]) -> Resync {
    let runs: HashMap<RunId, &RunOnHost> = hub.iter().map(|r| (r.run, r)).collect();
    let owners: HashMap<&str, RunId> = hub
        .iter()
        .flat_map(|r| r.launches.iter().map(|l| (l.id.as_str(), r.run)))
        .collect();
    let mut by_id: BTreeMap<&str, Vec<&LaunchRef>> = BTreeMap::new();
    for h in held {
        by_id.entry(&h.at.launch_id).or_default().push(&h.at);
    }

    let mut out = Resync::default();
    let mut adoptable: BTreeMap<RunId, Vec<&LaunchRef>> = BTreeMap::new();
    for (id, refs) in &mut by_id {
        refs.sort_by_key(|at| (at.run, at.launch_n));
        // a known launch under another run id: the hub database was rebuilt
        let foreign = owners
            .get(id)
            .and_then(|owner| refs.iter().find(|at| at.run != *owner));
        if let Some(&at) = foreign {
            out.stop.push(at.clone());
            continue;
        }
        let at = refs[0];
        match judge(runs.get(&at.run).copied(), at) {
            Verdict::Adopt => adoptable.entry(at.run).or_default().push(at),
            Verdict::Stop => out.stop.push(at.clone()),
            Verdict::Leave => {}
        }
    }
    // One worker per run: the highest number, then one that opened before one the host only
    // received (it cannot open next to the other), then the hub's own id.
    let opened: HashSet<&str> = held
        .iter()
        .filter(|h| h.alive || h.spawned.is_some())
        .map(|h| h.at.launch_id.as_str())
        .collect();
    for (&run, refs) in &mut adoptable {
        // the host was about to relaunch this worker itself: it goes on with that or drops it
        let on_hub = |at: &LaunchRef| {
            let launches = runs.get(&run).map(|r| r.launches.as_slice());
            launches?.iter().find(|l| l.id == at.launch_id)
        };
        if refs
            .iter()
            .any(|at| on_hub(at).is_some_and(|l| l.opened && !l.ended))
        {
            refs.retain(|at| on_hub(at).is_some() || opened.contains(at.launch_id.as_str()));
        }
        let current = runs.get(&run).and_then(|r| r.current()).map(|l| &l.id);
        refs.sort_by_key(|at| {
            (
                Reverse(at.launch_n),
                !opened.contains(at.launch_id.as_str()),
                Some(&at.launch_id) != current,
            )
        });
        out.adopt.push(refs[0].clone());
        out.stop.extend(refs[1..].iter().map(|&at| at.clone()));
    }

    for run in hub {
        let Some(current) = run.live() else {
            continue;
        };
        if by_id.contains_key(current.id.as_str()) || adoptable.contains_key(&run.run) {
            continue;
        }
        let at = LaunchRef {
            run: run.run,
            launch_id: current.id.clone(),
            launch_n: current.n,
        };
        match run.state {
            RunState::Spawning if !current.ended => out.resend.push(at),
            // the hub put it back in the queue without an answer: no new launch is made for it
            RunState::Queued if !current.opened && !current.ended => out.resend.push(at),
            RunState::Running | RunState::Blocked | RunState::Review
                if current.opened && !current.ended =>
            {
                out.lost.push(at)
            }
            _ => {}
        }
    }

    for list in [
        &mut out.adopt,
        &mut out.resend,
        &mut out.stop,
        &mut out.lost,
    ] {
        list.sort_by(|a, b| {
            (a.run, a.launch_n, &a.launch_id).cmp(&(b.run, b.launch_n, &b.launch_id))
        });
    }
    out
}

/// Reason of the notice for a host that stays down with open runs.
pub const STRANDED_REASON: &str = "host_stranded";
/// A host that is gone from the config still has runs or stops of this hub.
pub const UNLISTED_REASON: &str = "host_unlisted";
/// A worker host has open runs of its own.
pub const OWN_RUNS_REASON: &str = "own_runs_wait";
/// Reason of the notice for a host with another link version.
pub const SKEWED_REASON: &str = "host_skewed";

/// Runs named in a strand alert.
const STRAND_NAMED: usize = 10;
/// Characters of a host or label name in a strand alert.
const STRAND_NAME_MAX: usize = 64;

/// Text of a host made safe to show: no control characters, secrets redacted, cut.
pub(crate) fn shown(s: &str) -> String {
    let plain: String = s.chars().filter(|c| !c.is_control()).collect();
    redact(&plain).chars().take(STRAND_NAME_MAX).collect()
}

/// `runs` (id and label) for a notice: the first `max`, then a count.
pub(crate) fn named_runs(runs: &[(RunId, String)], max: usize) -> String {
    let named: Vec<String> = runs
        .iter()
        .take(max)
        .map(|(id, label)| format!("#{id} {}", shown(label)))
        .collect();
    let list = named.join(", ");
    match runs.len().saturating_sub(max) {
        0 => list,
        more => format!("{list} and {more} more"),
    }
}

/// The needs-owner text for a host that has been down for `down` with `runs` (id and label)
/// open on it. `hub_ok`: each of them may move to the hub.
pub fn strand_text(host: &str, down: Duration, runs: &[(RunId, String)], hub_ok: bool) -> String {
    let list = named_runs(runs, STRAND_NAMED);
    let to = if hub_ok { "local" } else { "NAME" };
    format!(
        "{STRANDED_REASON}: host {} down for {} min with open runs: {list}. Wait for it to come back, \
         or move a run with `fleet relaunch RUN --host {to}`",
        shown(host),
        down.as_secs() / 60
    )
}
