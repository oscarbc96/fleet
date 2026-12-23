//! Worker spool: one JSON line per entry, appended while fleetd is down and replayed
//! idempotently (by uuid) once it is back.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::link::worker;
use crate::paths::Paths;
use crate::store::Store;
use crate::{Error, Result};

pub use crate::store::{ApplyResult, SpoolOp};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpoolEntry {
    pub uuid: Uuid,
    pub ts: Timestamp,
    #[serde(flatten)]
    pub op: SpoolOp,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplayReport {
    pub applied: u32,
    pub skipped: u32,
    pub refused: u32,
}

fn flock(f: &std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    loop {
        // SAFETY: the descriptor is valid for the lifetime of `f`.
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(());
        }
        let e = std::io::Error::last_os_error();
        if e.kind() != std::io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// Append one entry as one line with a single `write_all` on an `O_APPEND` descriptor.
/// The writer holds `flock(LOCK_EX)` and re-checks that the locked inode is still the one
/// at `path` (a replayer may have renamed it away), reopening when it is not.
pub fn append(path: &Path, entry: &SpoolEntry) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let io = |source| Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let mut line = serde_json::to_vec(entry).map_err(|e| Error::Other(e.to_string()))?;
    line.push(b'\n');
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    for _ in 0..100 {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(io)?;
        flock(&f).map_err(io)?;
        let same = match std::fs::metadata(path) {
            Ok(m) => m.ino() == f.metadata().map_err(io)?.ino(),
            Err(_) => false,
        };
        if same {
            return f.write_all(&line).map_err(io);
        }
    }
    Err(Error::Other(format!(
        "entry NOT saved: spool {} kept being rotated",
        path.display()
    )))
}

/// Whether an op of `launch_id` still waits in the spool (live file or one being replayed).
pub fn pending_for_launch(paths: &Paths, launch_id: &str) -> bool {
    let needle = format!("\"{launch_id}\"");
    let mut files = replaying_files(&paths.state_dir);
    files.push(paths.spool_path.clone());
    files
        .iter()
        .any(|f| std::fs::read_to_string(f).is_ok_and(|s| s.contains(&needle)))
}

/// Replaying files oldest first: by timestamp, then pid (both numeric), then name.
fn replaying_files(dir: &Path) -> Vec<PathBuf> {
    let key = |p: &PathBuf| {
        let name = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let mut parts = name
            .strip_prefix("spool.replaying.")
            .unwrap_or("")
            .splitn(2, '.');
        let pid = parts
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let ts = parts
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        (ts, pid, name)
    };
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("spool.replaying."))
        })
        .collect();
    v.sort_by_key(key);
    v
}

/// Replay leftover `spool.replaying.*` files, then the live spool (renamed first so new
/// writers start a fresh file). A file is removed only after every line returned; a crash
/// in between leaves it, and the next replay skips the uuids already applied. A file that
/// vanishes under us was handled by a concurrent replay.
pub async fn replay(paths: &Paths, store: &dyn Store) -> Result<ReplayReport> {
    replay_with(paths, store, None).await
}

/// Called after a `set` was applied: `was` is the run's state before the set. Returns whether
/// the hook ran to the end; `false` (a lookup failed) leaves it to be retried by a replay.
#[async_trait::async_trait]
pub trait SetHook: Send + Sync {
    async fn after_set(&self, p: &crate::protocol::SetParams, was: crate::state::RunState) -> bool;
    /// Called once after a `hook_status` was applied (live or replayed), never for a duplicate.
    async fn after_status(&self, _p: &crate::protocol::HookStatusParams) {}
}

/// Only these sets start follow-up work (a reviewer, a verdict), so only they are tracked.
fn hook_tracked(p: &crate::protocol::SetParams) -> bool {
    use crate::state::WorkerState;
    matches!(
        p.state,
        WorkerState::Review | WorkerState::Done | WorkerState::Failed
    )
}

fn hook_done_key(uuid: &str) -> String {
    format!("set_hook_done/{uuid}")
}

/// Apply one op through the store; an applied `set` is handed to `hook` afterwards.
pub async fn apply_op(
    store: &dyn Store,
    uuid: &str,
    op: SpoolOp,
    hook: Option<&dyn SetHook>,
) -> Result<ApplyResult> {
    apply_op_at(store, uuid, op, None, hook).await
}

/// [`apply_op`] for an op that happened at `ts` (a replayed entry): the store refuses it when
/// the run changed state after that instant.
///
/// The set and its hook cannot share a transaction, so a crash between them would leave a run
/// in `review` with no reviewer. The hook's completion is recorded in the store's meta table;
/// a worker whose live call got no answer spools the same entry again, and its replay finds
/// the set `AlreadyApplied` but the hook not done, and runs the hook then.
pub async fn apply_op_at(
    store: &dyn Store,
    uuid: &str,
    op: SpoolOp,
    ts: Option<Timestamp>,
    hook: Option<&dyn SetHook>,
) -> Result<ApplyResult> {
    apply_op_gated(store, uuid, op, ts, hook, None).await
}

/// Serializes the store apply of a worker op with the daemon's own changes to the run (`say`,
/// relaunch): the guard it returns for a run dir is held across the apply, never across the hook.
#[async_trait::async_trait]
pub trait ApplyGate: Send + Sync {
    async fn enter(&self, run_dir: &str) -> Option<tokio::sync::OwnedMutexGuard<()>>;
    /// [`ApplyGate::enter`] that reports a failed lookup instead of going on ungated.
    async fn try_enter(&self, run_dir: &str) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        Ok(self.enter(run_dir).await)
    }
}

/// The meta key the hook of this op must leave behind; `None` when no hook run is tracked.
pub(crate) fn hook_mark(uuid: &str, op: &SpoolOp) -> Option<String> {
    matches!(op, SpoolOp::Set(p) if hook_tracked(p)).then(|| hook_done_key(uuid))
}

/// [`apply_op_gated`] for a signal of a worker host: a failed gate lookup is an error, and no
/// clock staleness check, since the hub
/// cannot compare another machine's clock with its own. Outbox order and launch fencing keep a
/// host's ops from rewinding a run.
pub async fn apply_op_ordered(
    store: &dyn Store,
    uuid: &str,
    op: SpoolOp,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<ApplyResult> {
    apply(store, uuid, op, None, hook, gate, true).await
}

fn launch_of(op: &SpoolOp) -> &str {
    match op {
        SpoolOp::Set(p) => &p.launch_id,
        SpoolOp::Ask(p) => &p.launch_id,
        SpoolOp::Report(p) => &p.launch_id,
        SpoolOp::Status(p) => &p.launch_id,
        SpoolOp::OpencodeEvent(p) => &p.launch_id,
    }
}

/// [`apply_op_at`] with the store apply of a `set` or `ask` held under `gate`.
pub async fn apply_op_gated(
    store: &dyn Store,
    uuid: &str,
    op: SpoolOp,
    ts: Option<Timestamp>,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<ApplyResult> {
    apply(store, uuid, op, ts, hook, gate, false).await
}

/// `strict`: fail when the gate cannot be taken, instead of going on without it.
async fn apply(
    store: &dyn Store,
    uuid: &str,
    op: SpoolOp,
    ts: Option<Timestamp>,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
    strict: bool,
) -> Result<ApplyResult> {
    let gated_dir = match (&op, gate) {
        (SpoolOp::Set(crate::protocol::SetParams { run_dir, .. }), Some(_))
        | (SpoolOp::Ask(crate::protocol::AskParams { run_dir, .. }), Some(_)) => {
            Some(run_dir.clone())
        }
        _ => None,
    };
    let set = match (&op, hook) {
        (SpoolOp::Set(p), Some(_)) => {
            let was = store.run_by_dir(&p.run_dir).await?.map(|r| r.state);
            was.map(|w| (p.clone(), w))
        }
        _ => None,
    };
    let status = match (&op, hook) {
        (SpoolOp::Status(p), Some(_)) => Some(p.clone()),
        _ => None,
    };
    let tracked = match (&op, hook) {
        (SpoolOp::Set(p), Some(_)) if hook_tracked(p) => Some(p.clone()),
        _ => None,
    };
    // on a worker host a launch of the hub also queues what the hub must hear
    let link = store.link_launch(launch_of(&op)).await?;
    let git = match (&link, &op) {
        (Some(l), SpoolOp::Set(_)) => worker::git_facts(store, l).await?,
        _ => None,
    };
    let res = {
        let _held = match (&gated_dir, gate) {
            (Some(d), Some(g)) if strict => g.try_enter(d).await?,
            (Some(d), Some(g)) => g.enter(d).await,
            _ => None,
        };
        match &link {
            None => {
                store
                    .apply_spool_at(uuid, op, ts.map(|t| t.as_millisecond()))
                    .await?
            }
            Some(link) => {
                let sent = ts.unwrap_or_else(Timestamp::now).as_millisecond();
                let out = worker::entries(link, uuid, &op, sent, git)?;
                // a live op has no time of its own: the store clamps this to its clock
                let ts = ts.map_or(i64::MAX, |t| t.as_millisecond());
                store
                    .apply_spool_linked(uuid.to_string(), &op, ts, &out)
                    .await?
            }
        }
    };
    match (&res, hook) {
        (ApplyResult::Applied, Some(h)) => {
            if let Some(p) = status {
                h.after_status(&p).await;
            }
            if let Some((p, was)) = set {
                let done = h.after_set(&p, was).await;
                if done && hook_tracked(&p) {
                    store.meta_set(&hook_done_key(uuid), "1").await?;
                }
            }
        }
        (ApplyResult::AlreadyApplied, Some(h)) => {
            if let Some(p) = tracked
                && store.meta_get(&hook_done_key(uuid)).await?.is_none()
            {
                // the state before the set is gone; any state but its own target will do
                let was = crate::state::RunState::Running;
                if h.after_set(&p, was).await {
                    store.meta_set(&hook_done_key(uuid), "1").await?;
                }
            }
        }
        _ => {}
    }
    Ok(res)
}

/// [`replay`] with a hook for applied sets.
pub async fn replay_with(
    paths: &Paths,
    store: &dyn Store,
    hook: Option<&dyn SetHook>,
) -> Result<ReplayReport> {
    let mut report = ReplayReport::default();
    let dir = paths.state_dir.as_path();
    let mut files = replaying_files(dir);
    if paths.spool_path.exists() {
        let ts = Timestamp::now().as_millisecond();
        let dest = dir.join(format!("spool.replaying.{}.{ts}", std::process::id()));
        match std::fs::rename(&paths.spool_path, &dest) {
            Ok(()) => files.push(dest),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(Error::Io {
                    path: paths.spool_path.clone(),
                    source,
                });
            }
        }
    }
    for f in files {
        replay_file(&f, store, hook, &mut report).await?;
    }
    Ok(report)
}

async fn replay_file(
    file: &Path,
    store: &dyn Store,
    hook: Option<&dyn SetHook>,
    report: &mut ReplayReport,
) -> Result<()> {
    let io = |source| Error::Io {
        path: file.to_path_buf(),
        source,
    };
    let data = {
        let mut f = match std::fs::File::open(file) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(io(e)),
        };
        // Taking the lock waits out any writer that opened this inode before the rename; later
        // writers see the inode no longer sits at the spool path and reopen.
        flock(&f).map_err(io)?;
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut f, &mut buf).map_err(io)?;
        buf
    };
    let text = String::from_utf8_lossy(&data);
    let complete = text.ends_with('\n');
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<SpoolEntry>(line) {
            Ok(entry) => match apply_op_at(
                store,
                &entry.uuid.to_string(),
                entry.op,
                Some(entry.ts),
                hook,
            )
            .await?
            {
                ApplyResult::Applied => report.applied += 1,
                ApplyResult::AlreadyApplied => report.skipped += 1,
                ApplyResult::Refused(why) => {
                    tracing::warn!(%why, "spool entry refused");
                    report.refused += 1;
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, partial = !complete, "bad spool line");
                report.refused += 1;
            }
        }
    }
    match std::fs::remove_file(file) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io(e)),
    }
}

/// Replay interval: `FLEET_TEST_REPLAY_MS` (tests) over the configured `timers.spool_replay`.
pub fn replay_interval(configured: Duration, test_override_ms: Option<&str>) -> Duration {
    test_override_ms
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(configured, Duration::from_millis)
}

/// Same, reading `FLEET_TEST_REPLAY_MS` from the process environment.
pub fn replay_interval_env(configured: Duration) -> Duration {
    replay_interval(
        configured,
        std::env::var("FLEET_TEST_REPLAY_MS").ok().as_deref(),
    )
}
