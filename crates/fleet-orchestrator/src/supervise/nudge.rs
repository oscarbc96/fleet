//! The nudge flow for a run that went quiet: nudge, then flag it stalled when the nudge is
//! ignored, and stop nudging a worker that answers without changing anything.

use std::path::Path;

use crate::store::{LaunchRow, RunRow};

/// What a quiet run gets this pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Send nudge number `n` (1-based); `reset` when the signature changed and the count
    /// started over.
    Nudge { n: u32, reset: bool },
    /// The last nudge went unanswered for another `stale_after`: flag the run stalled.
    Stalled,
    /// The worker answered `max_nudges` nudges and nothing changed.
    Cap,
}

/// The text sent to the worker.
pub fn text(quiet_min: i64, why: &str) -> String {
    format!(
        "Supervisor: no output or activity for {quiet_min} min ({why}). If you are blocked, run: fleet set blocked \"<question>\". Otherwise continue the brief."
    )
}

/// What the quiet run is due. `real` is the newest sign of activity (second), `sig` the
/// current signature. Called only once the run is quiet past `stale_after`.
pub fn decide(launch: &LaunchRow, real: i64, sig: &str, max_nudges: u32) -> Step {
    let outstanding = launch.nudges > 0 && launch.nudged_at.is_some_and(|n| real <= n);
    if outstanding {
        return Step::Stalled;
    }
    let changed = launch.nudge_sig.as_deref().is_some_and(|s| s != sig);
    let count = if changed { 0 } else { launch.nudges };
    if count >= max_nudges {
        return Step::Cap;
    }
    Step::Nudge {
        n: count + 1,
        reset: changed,
    }
}

/// Hash of what a nudge could have moved: the status file, the report mtime and the
/// `git status --porcelain` of the worktree.
pub fn signature(run: &RunRow, run_dir: &Path) -> String {
    signature_keeping(run, run_dir, None)
}

/// [`signature`], except that when `git status` times out in a worktree and `prev` (the
/// signature the last nudge saw) is known, the git part of `prev` is kept: a slow status must
/// not look like a change and reset the nudge count, while status-file and report changes
/// still count. A signature is `<hash>.<git hash>`.
pub fn signature_keeping(run: &RunRow, run_dir: &Path, prev: Option<&str>) -> String {
    let status = std::fs::read(run_dir.join("status")).unwrap_or_default();
    let report = std::fs::metadata(run_dir.join("report.md"))
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    let git_hash = match run.cwd.as_deref() {
        None => sha(&[]),
        Some(cwd) => {
            let mut c = super::signals::git_command(Path::new(cwd));
            c.args(["status", "--porcelain"]);
            match super::signals::run_within(c, super::signals::GIT_TIMEOUT) {
                Ok(out) => sha(&out),
                Err(super::signals::RunErr::Timeout) => prev
                    .and_then(|p| p.split_once('.'))
                    .map_or_else(|| sha(&[]), |(_, g)| g.to_owned()),
                Err(super::signals::RunErr::Failed) => sha(&[]),
            }
        }
    };
    let mut h = sha1_smol::Sha1::new();
    h.update(&status);
    h.update(&[0]);
    h.update(report.to_string().as_bytes());
    format!("{}.{git_hash}", h.digest())
}

fn sha(b: &[u8]) -> String {
    let mut h = sha1_smol::Sha1::new();
    h.update(b);
    h.digest().to_string()
}
