//! `fleet health`: how quiet each open run is.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use jiff::Timestamp;
use tokio::sync::Semaphore;

use crate::Result;
use crate::accounts::{launch_home, launch_session};
use crate::liveness::last_activity;
use crate::ops::age;
use crate::protocol::{HealthReply, HealthRow};
use crate::store::{LaunchRow, RunFilter, RunRow, Store};
use crate::supervise::mtime;

/// Total time the worktree scans of one `fleet health` reply may take (the CLI waits 2 s). Scans
/// run concurrently under this one deadline; a scan that misses it is skipped, the cheap signals
/// still answer for that run.
pub const OUTPUT_BUDGET: Duration = Duration::from_millis(500);

/// Most worktree scans alive at once across calls. A scan cannot be cancelled once started, so
/// runs past the cap wait for a free slot under the reply's deadline and skip the scan if it
/// passes first; repeated `fleet health` calls on slow worktrees cannot pile up threads.
pub const MAX_SCANS_IN_FLIGHT: usize = 8;

fn scan_slots() -> &'static Arc<Semaphore> {
    static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SLOTS.get_or_init(|| Arc::new(Semaphore::new(MAX_SCANS_IN_FLIGHT)))
}

/// The cheap "last output" signal: the newest of the launch start, progress report, the mtimes of
/// `beat`, `status` and `report.md` in the run dir, the Claude transcripts and the opencode log
/// dir. A handful of stats, no worktree scan; safe for liveness `observe` on every pass.
/// `claude_home` is the default home; a launch with its own account home reads that one.
pub fn last_output_cheap(run: &RunRow, launch: &LaunchRow, claude_home: &Path) -> Timestamp {
    let run_dir = Path::new(&run.run_dir);
    [
        Some(last_activity(run, launch, run_dir)),
        transcript_mtime(launch_home(claude_home, launch), launch_session(launch)),
        opencode_log_mtime(run_dir),
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(Timestamp::UNIX_EPOCH)
}

/// Newest worktree write of the run (skewed future stamps dropped against `now`). Blocking and
/// possibly slow on a big tree: async callers run it under `spawn_blocking` with a deadline.
/// Liveness calls it from `deepen` only.
pub fn worktree_output(run: &RunRow, now: i64) -> Option<Timestamp> {
    run.cwd
        .as_deref()
        .and_then(|c| crate::supervise::worktree_write_before(Path::new(c), now))
}

/// [`last_output_cheap`] plus [`worktree_output`], unbudgeted. Blocking.
pub fn last_output(run: &RunRow, launch: &LaunchRow, claude_home: &Path, now: i64) -> Timestamp {
    last_output_cheap(run, launch, claude_home).max(worktree_output(run, now).unwrap_or_default())
}

/// A worktree scan, replaceable in tests.
pub type Scan = Arc<dyn Fn(&RunRow, i64) -> Option<Timestamp> + Send + Sync>;

/// One row per open run. The last signal is the cheap signal plus the worktree scan when it
/// finishes within [`OUTPUT_BUDGET`].
pub async fn build<S: Store + ?Sized>(
    store: &S,
    claude_home: &Path,
    now: i64,
    uptime_s: i64,
    last_tick_s: Option<i64>,
) -> Result<HealthReply> {
    build_with_budget(
        store,
        claude_home,
        now,
        uptime_s,
        last_tick_s,
        OUTPUT_BUDGET,
    )
    .await
}

pub async fn build_with_budget<S: Store + ?Sized>(
    store: &S,
    claude_home: &Path,
    now: i64,
    uptime_s: i64,
    last_tick_s: Option<i64>,
    budget: Duration,
) -> Result<HealthReply> {
    let scan: Scan = Arc::new(worktree_output);
    build_with_scan(store, claude_home, now, uptime_s, last_tick_s, budget, scan).await
}

/// [`build`] with an explicit total scan budget and scan function.
pub async fn build_with_scan<S: Store + ?Sized>(
    store: &S,
    claude_home: &Path,
    now: i64,
    uptime_s: i64,
    last_tick_s: Option<i64>,
    budget: Duration,
    scan: Scan,
) -> Result<HealthReply> {
    let runs = store
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await?;
    let deadline = tokio::time::Instant::now() + budget;
    let mut pending = Vec::new();
    for r in runs {
        let launch = store.latest_launch(r.id).await?;
        // nothing of a placed run is on this disk: the last word from its host is in the store
        let heard = match r.host.as_deref() {
            Some(host) => store
                .placed(r.id)
                .await?
                .filter(|p| p.host == host)
                .map(|p| p.updated_at)
                .or(launch.as_ref().and_then(|l| l.started_at))
                .or(r.updated_at)
                .or(r.created_at),
            None => None,
        };
        let cheap = launch
            .as_ref()
            .filter(|_| r.host.is_none())
            .map(|l| last_output_cheap(&r, l, claude_home));
        // start every scan now so they run side by side under the one deadline; past the cap a
        // scan waits for a slot, until the deadline
        let job = (cheap.is_some() && r.cwd.is_some()).then(|| {
            let (run, scan) = (r.clone(), scan.clone());
            tokio::spawn(async move {
                let slot = tokio::time::timeout_at(deadline, scan_slots().clone().acquire_owned())
                    .await
                    .ok()?
                    .ok()?;
                let job = tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    scan(&run, now)
                });
                tokio::time::timeout_at(deadline, job).await.ok()?.ok()?
            })
        });
        pending.push((r, launch, cheap, job, heard));
    }
    let mut rows = Vec::new();
    for (r, launch, cheap, job, heard) in pending {
        let last = match cheap {
            Some(cheap) => {
                let scanned = match job {
                    Some(j) => match tokio::time::timeout_at(deadline, j).await {
                        Ok(Ok(t)) => t,
                        _ => None,
                    },
                    None => None,
                };
                cheap.max(scanned.unwrap_or_default()).as_second()
            }
            None => heard.or(r.updated_at).or(r.created_at).unwrap_or(0),
        };
        rows.push(HealthRow {
            project: r.project,
            ticket: r.ticket,
            runtime: r.runtime.unwrap_or_default(),
            state: r.state.as_str().into(),
            last_signal: last,
            quiet: (now - last).max(0) / 60,
            nudges: launch.map_or(0, |l| l.nudges),
            limited_until: r.limited_until.filter(|u| *u > now),
        });
    }
    Ok(HealthReply {
        uptime_s,
        last_tick_s,
        now,
        rows,
    })
}

/// Newest mtime of the launch's Claude transcript and its subagent transcripts
/// (`projects/*/<sid>.jsonl`, `projects/*/<sid>/subagents/*.jsonl`).
pub fn transcript_mtime(claude_home: &Path, session_id: &str) -> Option<Timestamp> {
    if !crate::tokens::safe_session_id(session_id) {
        return None;
    }
    let mut best: Option<Timestamp> = None;
    let mut see = |t: Option<Timestamp>| best = best.max(t);
    for d in std::fs::read_dir(claude_home.join("projects"))
        .ok()?
        .flatten()
    {
        let d = d.path();
        see(mtime(&d.join(format!("{session_id}.jsonl"))));
        if let Ok(subs) = std::fs::read_dir(d.join(session_id).join("subagents")) {
            for f in subs.flatten().map(|e| e.path()) {
                if f.extension().is_some_and(|x| x == "jsonl") {
                    see(mtime(&f));
                }
            }
        }
    }
    best
}

/// Where an opencode launch's logs live, relative to its run dir.
pub const OPENCODE_LOG_DIR: &str = "data/opencode/log";

/// Newest mtime of the `*.log` files in the run's opencode log dir.
pub fn opencode_log_mtime(run_dir: &Path) -> Option<Timestamp> {
    let dir: PathBuf = run_dir.join(OPENCODE_LOG_DIR);
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .filter_map(|p| mtime(&p))
        .max()
}

/// Text form: a header line, then one row per run.
pub fn render(h: &HealthReply) -> String {
    let tick = h
        .last_tick_s
        .map_or("never".to_owned(), |s| format!("{s}s ago"));
    let mut out = format!("fleetd up {}, last tick {tick}\n", age(h.uptime_s));
    if h.rows.is_empty() {
        return out;
    }
    let pw = h
        .rows
        .iter()
        .map(|r| r.project.len())
        .max()
        .unwrap_or(0)
        .max(7);
    let tw = h
        .rows
        .iter()
        .map(|r| r.ticket.len())
        .max()
        .unwrap_or(0)
        .max(12);
    out.push_str(&format!(
        "{:<pw$} {:<tw$} {:<9} {:<9} {:<12} {:<6} {:<7} {}\n",
        "PROJECT", "TICKET", "RUNTIME", "STATE", "LAST_SIGNAL", "QUIET", "NUDGES", "LIMITED_UNTIL"
    ));
    for r in &h.rows {
        let runtime = if r.runtime.is_empty() {
            "-"
        } else {
            &r.runtime
        };
        let limited = r
            .limited_until
            .map_or("-".to_owned(), |u| format!("in {}", age(u - h.now)));
        out.push_str(
            format!(
                "{:<pw$} {:<tw$} {:<9} {:<9} {:<12} {:<6} {:<7} {}\n",
                r.project,
                r.ticket,
                runtime,
                r.state,
                format!("{} ago", age(h.now - r.last_signal)),
                format!("{}m", r.quiet),
                r.nudges,
                limited
            )
            .trim_end(),
        );
        out.push('\n');
    }
    out
}
