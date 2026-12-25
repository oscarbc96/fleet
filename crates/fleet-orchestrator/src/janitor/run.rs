//! The janitor inside fleetd and on the CLI: when it runs, what it records and what it tells
//! the owner. The planning and execution live in the parent module; this is the glue.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::{ActionKind, LsofProbe, Probe, execute_with, open_log, output_timeout, plan};
use crate::config::{JanitorCfg, MisePrune};
use crate::events::{EventKind, raise_needs_owner};
use crate::paths::{Paths, RunKind};
use crate::protocol::JanitorReply;
use crate::queue::PassReport;
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{RunRow, Store};
use crate::{Error, Result};

const LAST_RUN: &str = "janitor.last_run";
const MISE_PRUNE_AT: &str = "janitor.mise_prune_at";
const DISK_LOW: &str = crate::reviewq::Reason::DiskLow.as_str();
const LOW_DISK_ALERTED: &str = "janitor.low_disk_alerted";
const WEEK_SECS: i64 = 7 * 86_400;
const GB: f64 = 1024.0 * 1024.0 * 1024.0;
const MISE_TIMEOUT: Duration = Duration::from_secs(300);
const TOP_DIRS: usize = 5;

/// One janitor run at a time, whoever asks.
static GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Mode {
    pub dry_run: bool,
    /// Run although the disk is above the threshold and the interval has not passed.
    pub force: bool,
}

fn human(bytes: u64) -> String {
    let b = bytes as f64;
    if b >= GB {
        format!("{:.1} GB", b / GB)
    } else if b >= 1024.0 * 1024.0 {
        format!("{:.1} MB", b / (1024.0 * 1024.0))
    } else if b >= 1024.0 {
        format!("{:.1} KB", b / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

fn describe(kind: ActionKind, path: &Path, bytes: u64) -> String {
    format!("{} {} {}", kind.as_str(), path.display(), human(bytes))
}

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |source| Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

async fn meta_secs(store: &dyn Store, key: &str) -> Result<Option<i64>> {
    Ok(store
        .meta_get(key)
        .await?
        .and_then(|v| v.trim().parse().ok()))
}

async fn interval_due(ctx: &SpawnCtx, cfg: &JanitorCfg) -> Result<bool> {
    let now = ctx.clock.now().as_second();
    let last = meta_secs(&*ctx.store, LAST_RUN).await?;
    Ok(last.is_none_or(|l| now - l >= cfg.min_interval.as_secs() as i64))
}

/// The probe the daemon uses: real `lsof`.
pub fn default_probe() -> Arc<dyn Probe> {
    Arc::new(LsofProbe::default())
}

/// One janitor run with the real `lsof` probe.
pub async fn run_once(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    mode: Mode,
    free_gb: &(dyn Fn() -> f64 + Sync),
) -> Result<JanitorReply> {
    run_with(ctx, cfg, mode, free_gb, default_probe()).await
}

/// Why a run was started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trigger {
    /// The tick or the CLI: the threshold and (outside a dry run) the interval apply unless forced.
    Direct,
    /// A start was held back for disk: the threshold is moot, the interval still applies.
    QueueDisk,
}

/// [`run_once`] with an explicit probe. Without `force` nothing happens while the disk is above
/// `free_gb_min`, nor (outside a dry run) before `min_interval` has passed since the last run.
pub async fn run_with(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    mode: Mode,
    free_gb: &(dyn Fn() -> f64 + Sync),
    probe: Arc<dyn Probe>,
) -> Result<JanitorReply> {
    let _one = GATE.lock().await;
    run_locked(ctx, cfg, mode, Trigger::Direct, free_gb, probe).await
}

/// The run itself; the caller holds `GATE`, so the interval check and the run cannot be split
/// by another run.
async fn run_locked(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    mode: Mode,
    trigger: Trigger,
    free_gb: &(dyn Fn() -> f64 + Sync),
    probe: Arc<dyn Probe>,
) -> Result<JanitorReply> {
    let before = free_gb();
    let note = match trigger {
        _ if mode.force => None,
        Trigger::QueueDisk if !interval_due(ctx, cfg).await? => Some("ran recently"),
        Trigger::QueueDisk => None,
        Trigger::Direct if before >= cfg.free_gb_min => Some("disk above threshold"),
        Trigger::Direct if !mode.dry_run && !interval_due(ctx, cfg).await? => Some("ran recently"),
        Trigger::Direct => None,
    };
    if let Some(note) = note {
        return Ok(JanitorReply {
            free_gb_after: before,
            note: format!("{note}, use --force to run anyway"),
            ..JanitorReply::default()
        });
    }
    if mode.dry_run {
        mise_prune(ctx, cfg, true).await?;
    }
    let (store, cfg2, paths) = (ctx.store.clone(), cfg.clone(), ctx.paths.clone());
    let p = probe.clone();
    let handle = tokio::runtime::Handle::current();
    let plan = tokio::task::spawn_blocking(move || {
        handle.block_on(async { plan(&*store, &cfg2, &paths, &*p).await })
    })
    .await
    .map_err(|e| Error::Other(format!("janitor plan task: {e}")))??;
    let trash = ctx.paths.state_dir.join("janitor-trash");
    let mut log = open_log(&ctx.paths).map_err(io(&ctx.paths.log_dir))?;
    let (dry_run, plan2, p) = (mode.dry_run, plan.clone(), probe);
    let (report, mut log) = tokio::task::spawn_blocking(move || {
        let r = execute_with(&plan2, &trash, dry_run, &mut log, &*p);
        (r, log)
    })
    .await
    .map_err(|e| Error::Other(format!("janitor task: {e}")))?;
    super::record(&*ctx.store, &report, mode.dry_run).await?;
    let _ = log.flush();

    let actions: Vec<String> = report
        .done
        .iter()
        .map(|a| describe(a.kind, &a.path, a.bytes))
        .collect();
    let failed: Vec<String> = report
        .failed
        .iter()
        .map(|(a, why)| format!("{}: {why}", describe(a.kind, &a.path, a.bytes)))
        .collect();
    let skipped = plan
        .skipped
        .iter()
        .map(|(p, why)| format!("{}: {why}", p.display()))
        .collect();
    let freed_gb = report.freed_bytes as f64 / GB;
    let after = free_gb();
    let reply = JanitorReply {
        freed_gb,
        actions,
        failed,
        skipped,
        free_gb_after: after,
        note: String::new(),
    };
    if !mode.dry_run {
        finish(ctx, cfg, &reply).await?;
    }
    Ok(reply)
}

/// After a real run: stamp it, emit JANITOR, and alert once while the disk stays low.
async fn finish(ctx: &SpawnCtx, cfg: &JanitorCfg, reply: &JanitorReply) -> Result<()> {
    let now = ctx.clock.now().as_second();
    ctx.store.meta_set(LAST_RUN, &now.to_string()).await?;
    let detail = format!(
        "freed {:.1} GB, {} actions",
        reply.freed_gb,
        reply.actions.len()
    );
    ctx.hub
        .emit(EventKind::Janitor.new_event(None, None, None, &detail))
        .await?;
    if reply.free_gb_after >= cfg.free_gb_min {
        ctx.store.meta_set(LOW_DISK_ALERTED, "").await?;
        // the next low-disk episode must reach the owner again
        ctx.store.clear_notified(0, DISK_LOW).await?;
        return Ok(());
    }
    let alerted = ctx
        .store
        .meta_get(LOW_DISK_ALERTED)
        .await?
        .is_some_and(|v| !v.is_empty());
    if alerted {
        return Ok(());
    }
    let roots = alert_roots(ctx, cfg).await?;
    let roots: Vec<PathBuf> = roots.into_iter().filter(|r| !too_broad(r)).collect();
    let top = tokio::task::spawn_blocking(move || top_dirs(&roots))
        .await
        .map_err(|e| Error::Other(format!("janitor scan task: {e}")))?;
    let text = if top.is_empty() {
        format!("{:.0} GB free after cleanup", reply.free_gb_after)
    } else {
        top.join(", ")
    };
    raise_needs_owner(&ctx.hub, &*ctx.notifier, &reserved_run(), DISK_LOW, &text).await?;
    // A failed hand-off leaves the slot open: keep the alert armed so the next run retries.
    if ctx.store.was_notified(0, DISK_LOW).await? {
        ctx.store.meta_set(LOW_DISK_ALERTED, "1").await?;
    }
    Ok(())
}

/// The reserved run id 0: alerts that belong to no run.
pub(crate) fn reserved_run() -> RunRow {
    RunRow {
        account: None,
        switch_to: None,
        host: None,
        manager: None,
        requires: Vec::new(),
        approvals: 0,
        changes_requested: false,
        pr_rounds: 0,
        id: 0,
        project: "fleet".into(),
        ticket: "janitor".into(),
        kind: RunKind::Work,
        attempt: 1,
        parent_run: None,
        state: RunState::Closed,
        exec: crate::config::ExecLevel::Local,
        exec_host: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: String::new(),
        rex_session: None,
        priority: 0,
        enqueued_at: None,
        waiting_reason: None,
        review_sha: None,
        verdict: None,
        created_at: None,
        updated_at: None,
        prog_state: None,
        prog_kind: None,
        prog_msg: None,
        prog_at: None,
        pr: None,
        checks: None,
        checks_sha: None,
        ci_reruns: 0,
        fix_rounds: 0,
        merged_at: None,
        stalled_at: None,
        limited_until: None,
        fail_kind: None,
        rounds: None,
        oc_session: None,
    }
}

/// `janitor.roots`, or the parents of adopted projects when none are configured.
async fn alert_roots(ctx: &SpawnCtx, cfg: &JanitorCfg) -> Result<Vec<PathBuf>> {
    if !cfg.roots.is_empty() {
        return Ok(cfg.roots.iter().map(|r| super::expand(r)).collect());
    }
    let mut roots: Vec<PathBuf> = ctx
        .store
        .list_projects()
        .await?
        .iter()
        .filter(|p| p.adopted_at.is_some())
        .filter_map(|p| p.root.parent().map(Path::to_path_buf))
        .collect();
    roots.sort();
    roots.dedup();
    Ok(roots)
}

/// Roots the size walk must never cover: the filesystem root and the system temp dirs.
fn too_broad(p: &Path) -> bool {
    let p = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    p.parent().is_none()
        || ["/tmp", "/private/tmp", "/var/tmp", "/private/var/tmp"]
            .iter()
            .any(|t| p == Path::new(t))
        || std::fs::canonicalize(std::env::temp_dir()).is_ok_and(|t| p == t)
        || std::env::var_os("HOME")
            .and_then(|h| std::fs::canonicalize(h).ok())
            .is_some_and(|h| p == h)
}

/// The five largest directories directly under the roots, `"<size> <path>"`.
fn top_dirs(roots: &[PathBuf]) -> Vec<String> {
    let mut all: Vec<(u64, PathBuf)> = Vec::new();
    for root in roots {
        let Ok(rd) = std::fs::read_dir(root) else {
            continue;
        };
        for e in rd.flatten() {
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                let p = e.path();
                all.push((super::dir_size(&p), p));
            }
        }
    }
    all.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    all.truncate(TOP_DIRS);
    all.into_iter()
        .map(|(n, p)| format!("{} {}", human(n), p.display()))
        .collect()
}

/// Fleetd's tick: the weekly `mise prune`, then a run when the disk is low and the interval has
/// passed. Never dry.
pub async fn tick(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    free_gb: &(dyn Fn() -> f64 + Sync),
    probe: Arc<dyn Probe>,
) -> Result<JanitorReply> {
    let _one = GATE.lock().await;
    mise_prune(ctx, cfg, false).await?;
    run_locked(ctx, cfg, Mode::default(), Trigger::Direct, free_gb, probe).await
}

/// True when the pass held a start back for disk space.
pub fn disk_refused(report: &PassReport) -> bool {
    report
        .waiting
        .iter()
        .any(|(_, why)| why.starts_with("waiting: disk"))
}

async fn queue_run(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    free_gb: &(dyn Fn() -> f64 + Sync),
    probe: Arc<dyn Probe>,
) -> Result<JanitorReply> {
    let _one = GATE.lock().await;
    let mode = Mode::default();
    run_locked(ctx, cfg, mode, Trigger::QueueDisk, free_gb, probe).await
}

/// After a queue pass: a start held back for disk space runs the janitor, once per interval
/// (checked under the run gate).
pub async fn queue_pass(
    ctx: &SpawnCtx,
    cfg: &JanitorCfg,
    report: &PassReport,
    free_gb: &(dyn Fn() -> f64 + Sync),
    probe: Arc<dyn Probe>,
) -> Result<Option<JanitorReply>> {
    if !disk_refused(report) {
        return Ok(None);
    }
    queue_run(ctx, cfg, free_gb, probe).await.map(Some)
}

/// What starts a background janitor run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kick {
    Tick,
    QueueDisk,
}

/// Start a janitor run in its own task so the scheduler, checks and backups keep going while it
/// works. At most one such task exists (`running`); a kick while one is live is dropped and the
/// next tick tries again. Returns whether a task was started.
pub fn kick(
    ctx: Arc<SpawnCtx>,
    cfg: JanitorCfg,
    running: Arc<AtomicBool>,
    what: Kick,
    free_gb: Arc<dyn Fn() -> f64 + Send + Sync>,
    probe: Arc<dyn Probe>,
) -> bool {
    if running.swap(true, Ordering::SeqCst) {
        return false;
    }
    tokio::spawn(async move {
        // cleared on every exit path, a panic included
        let _clear = ClearOnDrop(running);
        let r = match what {
            Kick::Tick => tick(&ctx, &cfg, &*free_gb, probe).await,
            Kick::QueueDisk => queue_run(&ctx, &cfg, &*free_gb, probe).await,
        };
        if let Err(e) = r {
            tracing::warn!(error = %e, "janitor run failed");
        }
    });
    true
}

struct ClearOnDrop(Arc<AtomicBool>);

impl Drop for ClearOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn mise_bin() -> String {
    std::env::var("FLEET_MISE_BIN")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "mise".into())
}

/// `mise prune --yes` at most once a week (`janitor.mise_prune = weekly`), logged to the
/// janitor log. A dry run only logs what it would do.
async fn mise_prune(ctx: &SpawnCtx, cfg: &JanitorCfg, dry_run: bool) -> Result<()> {
    if cfg.mise_prune != MisePrune::Weekly {
        return Ok(());
    }
    let now = ctx.clock.now().as_second();
    let last = meta_secs(&*ctx.store, MISE_PRUNE_AT).await?;
    if last.is_some_and(|l| now - l < WEEK_SECS) {
        return Ok(());
    }
    let mut log = open_log(&ctx.paths).map_err(io(&ctx.paths.log_dir))?;
    let stamp = || {
        jiff::Timestamp::now()
            .to_zoned_datetime(jiff::tz::TimeZone::system())
            .strftime("%F %T")
            .to_string()
    };
    if dry_run {
        let _ = writeln!(log, "{} would run: mise prune --yes", stamp());
        return Ok(());
    }
    let result = tokio::task::spawn_blocking(move || {
        let mut c = std::process::Command::new(mise_bin());
        c.args(["prune", "--yes"]);
        output_timeout(c, MISE_TIMEOUT).map(|o| o.status.success())
    })
    .await
    .map_err(|e| Error::Other(format!("mise prune task: {e}")))?;
    let outcome = match result {
        Some(true) => "ok",
        Some(false) => "failed",
        None => "failed: did not run or timed out",
    };
    let _ = writeln!(log, "{} mise prune --yes {outcome}", stamp());
    ctx.store.meta_set(MISE_PRUNE_AT, &now.to_string()).await
}

/// What a dry run would do, planned against a store that may be read-only (fleetd down).
/// Nothing is recorded or logged.
pub async fn preview(
    store: &dyn Store,
    cfg: &JanitorCfg,
    paths: &Paths,
    free_gb: f64,
) -> Result<JanitorReply> {
    let probe = LsofProbe::default();
    let plan = plan(store, cfg, paths, &probe).await?;
    Ok(JanitorReply {
        freed_gb: 0.0,
        actions: plan
            .actions
            .iter()
            .map(|a| describe(a.kind, &a.path, a.bytes))
            .collect(),
        skipped: plan
            .skipped
            .iter()
            .map(|(p, why)| format!("{}: {why}", p.display()))
            .collect(),
        failed: Vec::new(),
        free_gb_after: free_gb,
        note: String::new(),
    })
}
