//! Safety checks shared by planning and execution, and the small filesystem and git helpers
//! they use. Everything here is blocking.

use std::fs;
use std::io::ErrorKind;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime};

use super::Probe;

/// A file under a candidate written within this window makes it busy.
pub const BUSY_WINDOW: Duration = Duration::from_secs(60 * 60);
/// A checkout file changed within this window keeps its build dirs.
pub const CHECKOUT_WINDOW: Duration = Duration::from_secs(3 * 86_400);
/// Chromium scoped temp dirs younger than this are left alone.
pub const TEMP_MIN_AGE: Duration = Duration::from_secs(6 * 3600);

const CARGO_LOCKS: [&str; 3] = [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"];
/// Directories that do not count as checkout content.
const IGNORED_DIRS: [&str; 3] = ["target", "node_modules", ".git"];

pub const LSOF_FAILED: &str = "lsof failed: treating as live";

pub fn canon(p: &Path) -> PathBuf {
    p.canonicalize().unwrap_or_else(|_| p.to_path_buf())
}

/// What is live right now, snapshotted once per plan (or per execute recheck).
pub struct Safety<'a> {
    pub probe: &'a dyn Probe,
    /// Canonical working directories of open runs.
    pub live_cwds: Vec<PathBuf>,
    /// Canonical paths processes hold; `None` when lsof failed.
    pub live: Option<Vec<PathBuf>>,
    pub now: SystemTime,
}

impl<'a> Safety<'a> {
    pub fn new(probe: &'a dyn Probe, live_cwds: Vec<PathBuf>, now: SystemTime) -> Safety<'a> {
        let live = probe
            .live_paths()
            .map(|v| v.iter().map(|p| canon(p)).collect());
        Safety {
            probe,
            live_cwds,
            live,
            now,
        }
    }

    /// `Err(reason)` when `cand` (canonical) must not be touched.
    pub fn check(&self, cand: &Path) -> Result<(), String> {
        if self
            .live_cwds
            .iter()
            .any(|c| c.starts_with(cand) || cand.starts_with(c))
        {
            return Err("live run".into());
        }
        let Some(live) = &self.live else {
            return Err(LSOF_FAILED.into());
        };
        if live.iter().any(|l| l.starts_with(cand)) {
            return Err("in use".into());
        }
        if self.lock_held_under(cand) || recent_file(cand, self.now, BUSY_WINDOW, &[]) {
            return Err("busy".into());
        }
        Ok(())
    }

    /// Checks on a whole checkout: an open run or any process inside it protects its build
    /// dirs, as the bash janitor does.
    pub fn check_checkout(&self, checkout: &Path) -> Result<(), String> {
        if self.live_cwds.iter().any(|c| c.starts_with(checkout)) {
            return Err("live run".into());
        }
        let Some(live) = &self.live else {
            return Err(LSOF_FAILED.into());
        };
        if live.iter().any(|l| l.starts_with(checkout)) {
            return Err("in use".into());
        }
        Ok(())
    }

    /// A cargo lock file held, in `cand/` (when it is a target dir) or `cand/*/`.
    fn lock_held_under(&self, cand: &Path) -> bool {
        let mut dirs = vec![cand.to_path_buf()];
        if let Ok(rd) = fs::read_dir(cand) {
            dirs.extend(
                rd.flatten()
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                    .map(|e| e.path()),
            );
        }
        for d in dirs {
            for name in CARGO_LOCKS {
                let f = d.join(name);
                if f.is_file() && self.probe.lock_held(&f) {
                    return true;
                }
            }
        }
        false
    }
}

fn age_of(now: SystemTime, mtime: SystemTime) -> Duration {
    // A modification time in the future counts as just now.
    now.duration_since(mtime).unwrap_or(Duration::ZERO)
}

/// True when a file under `root` (symlinks not followed, directories named in `skip` not
/// entered) was modified within `window` of `now`. Stops at the first hit.
pub fn recent_file(root: &Path, now: SystemTime, window: Duration, skip: &[&str]) -> bool {
    let Ok(md) = fs::symlink_metadata(root) else {
        return false;
    };
    if !md.is_dir() {
        return md.modified().is_ok_and(|m| age_of(now, m) < window);
    }
    let Ok(rd) = fs::read_dir(root) else {
        return false;
    };
    for e in rd.flatten() {
        let Ok(ty) = e.file_type() else { continue };
        let path = e.path();
        if ty.is_dir() {
            let name = e.file_name();
            if skip.iter().any(|s| name == *s) {
                continue;
            }
            if recent_file(&path, now, window, skip) {
                return true;
            }
        } else if e
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .is_some_and(|m| age_of(now, m) < window)
        {
            return true;
        }
    }
    false
}

/// A checkout with a recently changed file outside the build and VCS dirs.
pub fn checkout_recent(checkout: &Path, now: SystemTime) -> bool {
    recent_file(checkout, now, CHECKOUT_WINDOW, &IGNORED_DIRS)
}

/// Allocated bytes under `p` (blocks, symlinks not followed).
pub fn dir_size(p: &Path) -> u64 {
    let Ok(md) = fs::symlink_metadata(p) else {
        return 0;
    };
    let mut total = md.blocks() * 512;
    if md.is_dir()
        && let Ok(rd) = fs::read_dir(p)
    {
        for e in rd.flatten() {
            total += dir_size(&e.path());
        }
    }
    total
}

/// Remove a file or directory tree; a missing path is fine.
pub fn remove_any(p: &Path) -> std::io::Result<()> {
    match fs::symlink_metadata(p) {
        Ok(md) if md.is_dir() => fs::remove_dir_all(p),
        Ok(_) => fs::remove_file(p),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Wall-clock limit for local git commands.
pub const GIT_TIMEOUT: Duration = Duration::from_secs(60);
/// Wall-clock limit for `git ls-remote`.
pub const REMOTE_TIMEOUT: Duration = Duration::from_secs(30);

/// A `git -C dir args...` command that never prompts: no terminal prompt, ssh in batch mode.
pub fn git_command(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new("git");
    c.arg("-C").arg(dir).args(args);
    c.env("GIT_TERMINAL_PROMPT", "0");
    c.env(
        "GIT_SSH_COMMAND",
        "ssh -o BatchMode=yes -o ConnectTimeout=10",
    );
    c
}

/// Run `cmd` and collect its output, killing its process group after `limit`. `None` on a
/// spawn failure or a timeout.
pub fn output_timeout(mut cmd: Command, limit: Duration) -> Option<Output> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = cmd.spawn().ok()?;
    let mut out = child.stdout.take()?;
    let mut err = child.stderr.take()?;
    let t_out = std::thread::spawn(move || {
        let mut v = Vec::new();
        let _ = out.read_to_end(&mut v);
        v
    });
    let t_err = std::thread::spawn(move || {
        let mut v = Vec::new();
        let _ = err.read_to_end(&mut v);
        v
    });
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                // SAFETY: signal to the process group we created for this child.
                unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
                let _ = child.kill();
                let _ = child.wait();
                // The reader threads end when the pipes close; do not wait for stragglers.
                return None;
            }
        }
    };
    Some(Output {
        status,
        stdout: t_out.join().ok()?,
        stderr: t_err.join().ok()?,
    })
}

pub fn git_text_limit(dir: &Path, args: &[&str], limit: Duration) -> Option<String> {
    let o = output_timeout(git_command(dir, args), limit)?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

pub fn git_text(dir: &Path, args: &[&str]) -> Option<String> {
    git_text_limit(dir, args, GIT_TIMEOUT)
}

/// Branch checked out in a worktree; `None` when detached.
pub fn branch_of(dir: &Path) -> Option<String> {
    git_text(dir, &["symbolic-ref", "--short", "-q", "HEAD"]).filter(|b| !b.is_empty())
}

/// Main clone (or bare dir) a linked worktree belongs to; `None` for a main clone.
pub fn linked_worktree_main(dir: &Path) -> Option<PathBuf> {
    let git_file = dir.join(".git");
    if !fs::symlink_metadata(&git_file).ok()?.is_file() {
        return None;
    }
    let common = git_text(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?;
    let common = canon(Path::new(&common));
    if common.file_name().is_some_and(|n| n == ".git") {
        common.parent().map(Path::to_path_buf)
    } else {
        Some(common)
    }
}

/// Worktree-specific checks: on a topic branch and clean. `Err(reason)` otherwise.
pub fn worktree_ok(dir: &Path) -> Result<String, String> {
    let Some(branch) = branch_of(dir) else {
        return Err("detached".into());
    };
    if branch == "main" || branch == "master" {
        return Err("branch main".into());
    }
    match git_text(dir, &["status", "--porcelain"]) {
        Some(s) if s.is_empty() => Ok(branch),
        _ => Err("dirty".into()),
    }
}

/// Paths of all worktrees (main included) of the repo at `dir`.
pub fn worktree_paths(dir: &Path) -> Vec<PathBuf> {
    git_text(dir, &["worktree", "list", "--porcelain"])
        .map(|t| {
            t.lines()
                .filter_map(|l| l.strip_prefix("worktree "))
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default()
}

/// Nearest ancestor of `p` that holds a `.git` entry.
pub fn checkout_of(p: &Path) -> Option<PathBuf> {
    p.ancestors()
        .skip(1)
        .find(|a| fs::symlink_metadata(a.join(".git")).is_ok())
        .map(Path::to_path_buf)
}
