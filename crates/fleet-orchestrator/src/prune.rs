//! `fleet prune`: closed runs older than N days move to `<state_dir>/archive/<project>/
//! <ticket>-<YYYY-MM-DD>[.k]/` keeping only `report.md brief.md meta.json status`; the
//! `drain.log` files are trimmed to their last 500 lines. fleetd runs it once a day.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::RunFilter;
use crate::{Error, Result};

/// Files an archived run keeps.
pub const KEEP: [&str; 4] = ["report.md", "brief.md", "meta.json", "status"];
/// Lines a `drain.log` keeps.
pub const DRAIN_LOG_LINES: usize = 500;
const DAY_SECS: i64 = 86_400;

fn io(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Keep the last `keep` lines of `path`. True when the file was cut.
pub fn trim_lines(path: &Path, keep: usize) -> Result<bool> {
    let text = std::fs::read_to_string(path).map_err(|e| io(path, e))?;
    let lines: Vec<&str> = text.lines().collect();
    if lines.len() <= keep {
        return Ok(false);
    }
    let mut out = lines[lines.len() - keep..].join("\n");
    out.push('\n');
    let tmp = path.with_extension("log.tmp");
    std::fs::write(&tmp, out).map_err(|e| io(&tmp, e))?;
    std::fs::rename(&tmp, path).map_err(|e| io(path, e))?;
    Ok(true)
}

/// Trim every `runs/<project>/drain.log`.
pub fn trim_drain_logs(runs_dir: &Path) -> Result<usize> {
    let Ok(rd) = std::fs::read_dir(runs_dir) else {
        return Ok(0);
    };
    let mut cut = 0;
    for e in rd.flatten() {
        let log = e.path().join("drain.log");
        if log.is_file() && trim_lines(&log, DRAIN_LOG_LINES)? {
            cut += 1;
        }
    }
    Ok(cut)
}

fn safe_name(s: &str) -> String {
    s.replace(['/', '\\'], "_")
}

/// Archive the closed runs last touched more than `days` days ago and trim the drain logs.
/// `dry_run` changes nothing. One line per run: `archived <p>/<t> -> archive/<p>/<name>` or
/// `would archive ...`.
pub async fn run(ctx: &SpawnCtx, days: u32, dry_run: bool) -> Result<Vec<String>> {
    let now = ctx.clock.now().as_second();
    let cutoff = now - i64::from(days) * DAY_SECS;
    let mut closed = ctx
        .store
        .list_runs(RunFilter {
            state: Some(RunState::Closed),
            ..Default::default()
        })
        .await?;
    closed.sort_by_key(|r| r.id);
    let archive = ctx.paths.state_dir.join("archive");
    let runs_dir = crate::janitor::canon(&ctx.paths.runs_dir);
    let mut planned: HashSet<PathBuf> = HashSet::new();
    let mut lines = Vec::new();
    for r in closed {
        let Some(at) = r.updated_at.filter(|&t| t < cutoff) else {
            continue;
        };
        // never touch anything but `runs/<project>/<ticket>/<kind>-<n>` (same guard as the janitor)
        let Some(dir) = crate::janitor::run_dir_under(Path::new(&r.run_dir), &runs_dir) else {
            continue;
        };
        if !dir.is_dir() {
            continue;
        }
        let day = crate::queue::local_day(
            jiff::Timestamp::from_second(at).map_err(|e| Error::Other(e.to_string()))?,
        );
        let base = format!("{}-{day}", safe_name(&r.ticket));
        let proj = archive.join(safe_name(&r.project));
        let mut name = base.clone();
        let mut k = 0;
        while proj.join(&name).exists() || planned.contains(&proj.join(&name)) {
            k += 1;
            name = format!("{base}.{k}");
        }
        let dest = proj.join(&name);
        planned.insert(dest.clone());
        let shown = format!("archive/{}/{name}", safe_name(&r.project));
        if dry_run {
            lines.push(format!(
                "would archive {}/{} -> {shown}",
                r.project, r.ticket
            ));
            continue;
        }
        std::fs::create_dir_all(&dest).map_err(|e| io(&dest, e))?;
        for f in KEEP {
            let src = dir.join(f);
            if src.is_file() {
                std::fs::copy(&src, dest.join(f)).map_err(|e| io(&src, e))?;
            }
        }
        std::fs::remove_dir_all(&dir).map_err(|e| io(&dir, e))?;
        // the ticket dir goes too once its last run dir is gone
        if let Some(parent) = dir.parent() {
            let _ = std::fs::remove_dir(parent);
        }
        lines.push(format!("archived {}/{} -> {shown}", r.project, r.ticket));
    }
    if !dry_run {
        trim_drain_logs(&ctx.paths.runs_dir)?;
    }
    Ok(lines)
}

/// Meta key: when the daily prune last ran.
pub const LAST_KEY: &str = "prune.last";

/// The daily prune: runs when a day has passed since `prune.last`. `None` when it is not due.
pub async fn daily(ctx: &SpawnCtx, days: u32) -> Result<Option<Vec<String>>> {
    let now = ctx.clock.now().as_second();
    let last = ctx
        .store
        .meta_get(LAST_KEY)
        .await?
        .and_then(|v| v.parse::<i64>().ok());
    if last.is_some_and(|l| now - l < DAY_SECS) {
        return Ok(None);
    }
    // recorded first: a failing prune is retried tomorrow, not every tick
    ctx.store.meta_set(LAST_KEY, &now.to_string()).await?;
    run(ctx, days, false).await.map(Some)
}
