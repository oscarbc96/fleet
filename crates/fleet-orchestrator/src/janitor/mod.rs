//! Disk janitor: builds a plan of things that are safe to delete and executes it.
//!
//! The planner is conservative: a path is only a candidate when it belongs to something fleet
//! manages (closed run worktrees, adopted project checkouts, run data, the `[janitor]` config
//! lists), and it is skipped while anything may still use it. Everything here is blocking
//! filesystem and process work; the daemon runs it under `spawn_blocking`.

mod run;

/// The canonical run dir of a store row, only when it is `runs/<project>/<ticket>/<kind>-<n>` or
/// deeper under `runs_dir` (itself canonical): a malformed row (`..`, a shallow path) must not
/// reach sibling runs or project dirs. Shared by the janitor and `fleet prune`.
pub fn run_dir_under(run_dir: &Path, runs_dir: &Path) -> Option<PathBuf> {
    if run_dir
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return None;
    }
    let dir = canon(run_dir);
    dir.strip_prefix(runs_dir)
        .is_ok_and(|rest| rest.components().count() >= 3)
        .then_some(dir)
}
mod safety;

pub(crate) use run::reserved_run;
pub use run::{
    Kick, Mode, default_probe, disk_refused, kick, preview, queue_pass, run_once, run_with, tick,
};

use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use crate::Result;
use crate::config::JanitorCfg;
use crate::paths::Paths;
use crate::state::RunState;
use crate::store::{JanitorAction, RunFilter, RunRow, Store};

pub use safety::canon;
pub use safety::dir_size;
use safety::{Safety, checkout_recent, git_text, git_text_limit, linked_worktree_main};
pub use safety::{git_command, output_timeout};

/// Run data files that are kept when a run's logs expire.
/// What the janitor may delete in an open run's dir: log files (`*.log`, `*.jsonl`) and the
/// opencode log dir. An allowlist: `spawn.json`, `status`, `meta.json`, `inbox.md`, brief/report
/// and the guard files are what a queued or blocked run needs to start or resume.
const LOG_EXTENSIONS: [&str; 2] = ["log", "jsonl"];
const LOG_DIRS: [&str; 1] = [crate::health::OPENCODE_LOG_DIR];
const CHROMIUM_TEMP_PREFIX: &str = "org.chromium.Chromium.scoped_dir.";
const APP_DATA_EXT: [&str; 3] = ["img", "qcow2", "vmdk"];
const BUILD_DIR_DEPTH: usize = 4;
const APP_DATA_DEPTH: usize = 6;
const GIT_SCAN_DEPTH: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionKind {
    Worktree,
    Target,
    NodeModules,
    RunData,
    Temp,
    Extra,
}

impl ActionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ActionKind::Worktree => "worktree",
            ActionKind::Target => "target",
            ActionKind::NodeModules => "node_modules",
            ActionKind::RunData => "run_data",
            ActionKind::Temp => "temp",
            ActionKind::Extra => "extra",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Action {
    pub kind: ActionKind,
    pub path: PathBuf,
    pub bytes: u64,
    /// Main clone a worktree belongs to.
    pub repo: Option<PathBuf>,
    /// Branch deleted together with a worktree.
    pub branch: Option<String>,
    /// Worktree HEAD at planning time; execute refuses when it moved.
    pub head: Option<String>,
    /// The worktree is only removable because its branch was never pushed; execute checks
    /// again that it still is not.
    pub abandoned: bool,
}

#[derive(Debug, Clone, Default)]
pub struct Plan {
    pub actions: Vec<Action>,
    /// Candidates left alone, with the reason.
    pub skipped: Vec<(PathBuf, String)>,
    /// Large app data (VM images) that is only reported.
    pub report_only: Vec<(PathBuf, u64)>,
    /// Canonical working directories of open runs, for the recheck before each action.
    pub live_cwds: Vec<PathBuf>,
    /// Planning time; the recheck treats anything written since as busy.
    pub now: Option<SystemTime>,
}

/// What is running on the machine.
pub trait Probe: Send + Sync {
    /// Paths processes hold as cwd or executable; `None` when that could not be read, which
    /// means "everything is live".
    fn live_paths(&self) -> Option<Vec<PathBuf>>;
    /// True when some process has `file` open.
    fn lock_held(&self, file: &Path) -> bool;
    fn now(&self) -> SystemTime;
}

/// Wall-clock limit for one lsof run.
const LSOF_TIMEOUT: Duration = Duration::from_secs(60);

/// `lsof` based probe; the binary is `FLEET_LSOF_BIN` or `lsof`.
#[derive(Debug, Clone)]
pub struct LsofProbe {
    bin: Option<PathBuf>,
    timeout: Duration,
}

impl Default for LsofProbe {
    fn default() -> Self {
        LsofProbe {
            bin: None,
            timeout: LSOF_TIMEOUT,
        }
    }
}

impl LsofProbe {
    /// An explicit binary and timeout (tests).
    pub fn with_bin(bin: PathBuf, timeout: Duration) -> LsofProbe {
        LsofProbe {
            bin: Some(bin),
            timeout,
        }
    }

    fn command(&self) -> Command {
        match &self.bin {
            Some(b) => Command::new(b),
            None => Command::new(
                std::env::var("FLEET_LSOF_BIN")
                    .ok()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "lsof".into()),
            ),
        }
    }
}

impl Probe for LsofProbe {
    fn live_paths(&self) -> Option<Vec<PathBuf>> {
        let mut c = self.command();
        c.args(["-d", "cwd,txt", "-Fn"]);
        let out = output_timeout(c, self.timeout)?;
        // Fail closed like the bash janitor: any failure exit or no usable output means lsof
        // told us nothing, so everything counts as live.
        if !out.status.success() {
            return None;
        }
        let paths: Vec<PathBuf> = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| l.strip_prefix('n'))
            .filter(|p| p.starts_with('/'))
            .map(PathBuf::from)
            .collect();
        (!paths.is_empty()).then_some(paths)
    }

    fn lock_held(&self, file: &Path) -> bool {
        let mut c = self.command();
        c.arg("-t").arg(file);
        // A hang or a missing binary counts as held.
        output_timeout(c, self.timeout)
            .is_none_or(|o| !o.stdout.iter().all(u8::is_ascii_whitespace))
    }

    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExecReport {
    pub freed_bytes: u64,
    pub done: Vec<Action>,
    pub failed: Vec<(Action, String)>,
}

fn expand(p: &str) -> PathBuf {
    match (p.strip_prefix("~/"), std::env::var("HOME")) {
        (Some(rest), Ok(home)) if !home.is_empty() => PathBuf::from(home).join(rest),
        _ => PathBuf::from(p),
    }
}

fn secs(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

struct Planner<'a> {
    safety: Safety<'a>,
    plan: Plan,
    seen: HashSet<PathBuf>,
    /// Adopted project roots and their worktrees (canonical).
    protected: Vec<PathBuf>,
}

impl Planner<'_> {
    fn skip(&mut self, path: &Path, reason: impl Into<String>) {
        self.plan.skipped.push((path.to_path_buf(), reason.into()));
    }

    fn push(&mut self, kind: ActionKind, path: &Path) {
        self.plan.actions.push(Action {
            kind,
            path: path.to_path_buf(),
            bytes: dir_size(path),
            repo: None,
            branch: None,
            head: None,
            abandoned: false,
        });
    }

    /// Add `path` as an action unless the common safety check says no.
    fn consider(&mut self, kind: ActionKind, path: &Path) {
        match self.safety.check(path) {
            Ok(()) => self.push(kind, path),
            Err(why) => self.skip(path, why),
        }
    }

    fn worktree(&mut self, run: &RunRow) {
        let Some(cwd) = run.cwd.as_deref().map(Path::new) else {
            return;
        };
        if !cwd.is_dir() {
            return;
        }
        let path = canon(cwd);
        let Some(main) = linked_worktree_main(&path) else {
            return;
        };
        if !self.seen.insert(path.clone()) {
            return;
        }
        // its work went on at the host: the state recorded says nothing about this checkout
        if run.host.is_some() {
            return self.skip(&path, "run placed on a worker host");
        }
        if let Err(why) = self.safety.check(&path) {
            return self.skip(&path, why);
        }
        let branch = match safety::worktree_ok(&path) {
            Ok(b) => b,
            Err(why) => return self.skip(&path, why),
        };
        let head = git_text(&path, &["rev-parse", "HEAD"]).unwrap_or_default();
        let merged = run.merged_at.is_some() && run.checks_sha.as_deref() == Some(head.as_str());
        let abandoned = run.verdict.as_deref() == Some("abandoned");
        if !merged && !abandoned {
            return self.skip(&path, "not merged");
        }
        if !merged && !no_remote_branch(&main, &branch) {
            return self.skip(&path, "remote branch exists");
        }
        if checkout_recent(&path, self.safety.now) {
            return self.skip(&path, "recent file");
        }
        self.push(ActionKind::Worktree, &path);
        if let Some(a) = self.plan.actions.last_mut() {
            a.repo = Some(main);
            a.branch = Some(branch);
            a.head = Some(head);
            a.abandoned = !merged;
        }
    }

    fn checkout(&mut self, dir: &Path) {
        let mut found = Vec::new();
        find_build_dirs(dir, 0, &mut found);
        // Computed once, and only when a build dir passes the cheaper checks.
        let mut recent: Option<bool> = None;
        for (kind, path) in found {
            if !self.seen.insert(path.clone()) {
                continue;
            }
            let verdict = self
                .safety
                .check_checkout(dir)
                .and_then(|()| self.safety.check(&path));
            match verdict {
                Err(why) => self.skip(&path, why),
                Ok(()) => {
                    let r = *recent.get_or_insert_with(|| checkout_recent(dir, self.safety.now));
                    if r {
                        self.skip(&path, "recent file");
                    } else {
                        self.push(kind, &path);
                    }
                }
            }
        }
    }

    fn run_data(&mut self, run: &RunRow, runs_dir: &Path, keep: Duration) {
        let Some(updated) = run.updated_at else {
            return;
        };
        if secs(self.safety.now) - updated <= keep.as_secs() as i64 {
            return;
        }
        let Some(dir) = run_dir_under(Path::new(&run.run_dir), runs_dir) else {
            return;
        };
        let Ok(rd) = fs::read_dir(&dir) else { return };
        let mut entries: Vec<PathBuf> = rd
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
            .map(|e| e.path())
            .filter(|p| {
                p.extension()
                    .and_then(|x| x.to_str())
                    .is_some_and(|x| LOG_EXTENSIONS.contains(&x))
            })
            .collect();
        entries.extend(LOG_DIRS.iter().map(|d| dir.join(d)).filter(|d| d.is_dir()));
        entries.sort();
        for e in entries {
            self.consider(ActionKind::RunData, &e);
        }
    }

    fn temp(&mut self) {
        let tmp = canon(&std::env::temp_dir());
        let Ok(rd) = fs::read_dir(&tmp) else { return };
        let mut dirs: Vec<PathBuf> = rd
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(CHROMIUM_TEMP_PREFIX)
            })
            .filter(|e| {
                e.metadata().is_ok_and(|m| {
                    m.is_dir()
                        && m.modified().is_ok_and(|t| {
                            self.safety.now.duration_since(t).unwrap_or_default()
                                > safety::TEMP_MIN_AGE
                        })
                })
            })
            .map(|e| e.path())
            .collect();
        dirs.sort();
        for d in dirs {
            self.consider(ActionKind::Temp, &d);
        }
    }

    /// Configured extra paths get no git checks of their own, so refuse anything that could
    /// hold work: HOME or above, project roots and worktrees or above, anything with a
    /// checkout inside or around it, and symlinks.
    fn extra(&mut self, raw: &str) {
        let p = expand(raw);
        let Ok(md) = fs::symlink_metadata(&p) else {
            return;
        };
        if md.file_type().is_symlink() {
            return self.skip(&p, "refused: symlink");
        }
        let path = canon(&p);
        let home = std::env::var("HOME").ok().map(|h| canon(Path::new(&h)));
        if path.parent().is_none() || home.as_ref().is_some_and(|h| h.starts_with(&path)) {
            return self.skip(&path, "refused: home or above");
        }
        if self.protected.iter().any(|r| r.starts_with(&path)) {
            return self.skip(&path, "refused: project checkout");
        }
        if path
            .ancestors()
            .any(|a| fs::symlink_metadata(a.join(".git")).is_ok())
        {
            return self.skip(&path, "refused: inside a git checkout");
        }
        if contains_git(&path, 0) {
            return self.skip(&path, "refused: contains a git checkout");
        }
        self.consider(ActionKind::Extra, &path);
    }
}

/// A `.git` entry at `dir` or at most `GIT_SCAN_DEPTH` levels below it.
fn contains_git(dir: &Path, depth: usize) -> bool {
    if fs::symlink_metadata(dir.join(".git")).is_ok() {
        return true;
    }
    if depth >= GIT_SCAN_DEPTH {
        return false;
    }
    fs::read_dir(dir).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| e.file_type().is_ok_and(|t| t.is_dir()) && contains_git(&e.path(), depth + 1))
    })
}

fn no_remote_branch(main: &Path, branch: &str) -> bool {
    // A timeout, an auth failure or no origin all keep the worktree.
    git_text_limit(
        main,
        &["ls-remote", "--heads", "origin", branch],
        safety::REMOTE_TIMEOUT,
    )
    .is_some_and(|s| s.is_empty())
}

/// `target/` next to a `Cargo.toml` and `node_modules/`, at most `BUILD_DIR_DEPTH` levels down.
fn find_build_dirs(dir: &Path, depth: usize, out: &mut Vec<(ActionKind, PathBuf)>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut subs: Vec<_> = rd.flatten().collect();
    subs.sort_by_key(|e| e.file_name());
    for e in subs {
        let Ok(ty) = e.file_type() else { continue };
        if !ty.is_dir() {
            continue;
        }
        let name = e.file_name();
        let path = e.path();
        if name == "target" && dir.join("Cargo.toml").is_file() {
            out.push((ActionKind::Target, path));
        } else if name == "node_modules" {
            out.push((ActionKind::NodeModules, path));
        } else if name != ".git" && depth + 1 < BUILD_DIR_DEPTH {
            find_build_dirs(&path, depth + 1, out);
        }
    }
}

fn is_git_checkout(p: &Path) -> bool {
    fs::symlink_metadata(p.join(".git")).is_ok()
}

fn find_app_data(dir: &Path, depth: usize, out: &mut Vec<(PathBuf, u64)>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut subs: Vec<_> = rd.flatten().collect();
    subs.sort_by_key(|e| e.file_name());
    for e in subs {
        let Ok(ty) = e.file_type() else { continue };
        let path = e.path();
        if ty.is_dir() {
            let name = e.file_name();
            if depth + 1 < APP_DATA_DEPTH
                && !["target", "node_modules", ".git"]
                    .iter()
                    .any(|s| name == *s)
            {
                find_app_data(&path, depth + 1, out);
            }
        } else if ty.is_file()
            && path
                .extension()
                .is_some_and(|x| APP_DATA_EXT.iter().any(|a| x == *a))
        {
            out.push((path.clone(), dir_size(&path)));
        }
    }
}

/// Build the cleanup plan. Blocking filesystem work; call from `spawn_blocking` is the
/// caller's business, this only awaits the store.
pub async fn plan(
    store: &dyn Store,
    cfg: &JanitorCfg,
    paths: &Paths,
    probe: &dyn Probe,
) -> Result<Plan> {
    let now = probe.now();
    let runs = store.list_runs(RunFilter::default()).await?;
    let projects = store.list_projects().await?;

    let live_cwds: Vec<PathBuf> = runs
        .iter()
        .filter(|r| r.state != RunState::Closed)
        .filter_map(|r| r.cwd.as_deref())
        .map(|c| canon(Path::new(c)))
        .collect();
    let mut pl = Planner {
        safety: Safety::new(probe, live_cwds.clone(), now),
        plan: Plan {
            live_cwds,
            now: Some(now),
            ..Plan::default()
        },
        seen: HashSet::new(),
        protected: projects
            .iter()
            .filter(|p| p.adopted_at.is_some())
            .flat_map(|p| {
                let mut v = vec![p.root.clone()];
                v.extend(safety::worktree_paths(&p.root));
                v
            })
            .map(|p| canon(&p))
            .collect(),
    };

    // 1. Worktrees of closed runs.
    for r in runs.iter().filter(|r| r.state == RunState::Closed) {
        pl.worktree(r);
    }

    // 2. Build dirs in idle checkouts: adopted clones, their worktrees, checkouts under roots.
    let roots: Vec<PathBuf> = cfg.roots.iter().map(|r| canon(&expand(r))).collect();
    let mut checkouts: Vec<PathBuf> = Vec::new();
    let mut add = |p: PathBuf| {
        let c = canon(&p);
        if c.is_dir() && !checkouts.contains(&c) {
            checkouts.push(c);
        }
    };
    for p in projects.iter().filter(|p| p.adopted_at.is_some()) {
        add(p.root.clone());
        for w in safety::worktree_paths(&p.root) {
            add(w);
        }
    }
    for root in &roots {
        let mut kids: Vec<PathBuf> = fs::read_dir(root)
            .map(|rd| rd.flatten().map(|e| e.path()).collect())
            .unwrap_or_default();
        kids.sort();
        for k in kids
            .into_iter()
            .filter(|k| k.is_dir() && is_git_checkout(k))
        {
            add(k.clone());
            for w in safety::worktree_paths(&k) {
                add(w);
            }
        }
    }
    for c in checkouts {
        // A worktree that is itself planned for removal needs no inner cleanup.
        if pl.plan.actions.iter().any(|a| a.path == c) {
            continue;
        }
        pl.checkout(&c);
    }

    // 3. Run data of open runs untouched longer than keep_run_logs (closed runs are `fleet prune`).
    let runs_dir = canon(&paths.runs_dir);
    for r in runs.iter().filter(|r| r.state != RunState::Closed) {
        pl.run_data(r, &runs_dir, cfg.keep_run_logs);
    }

    // 4. Browser temp dirs, 5. configured extras.
    pl.temp();
    for e in &cfg.extra_paths {
        pl.extra(e);
    }

    let mut plan = pl.plan;
    for root in &roots {
        find_app_data(root, 0, &mut plan.report_only);
    }
    plan.report_only.sort();
    plan.report_only.dedup();
    Ok(plan)
}

fn trash_name(p: &Path) -> String {
    let s: String = p
        .to_string_lossy()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let s = s.trim_start_matches('_');
    let start = s.len().saturating_sub(120);
    format!("{}-{}", &s[start..], std::process::id())
}

fn log_line(log: &mut dyn Write, a: &Action, result: &str) {
    let ts = jiff::Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%F %T");
    let _ = writeln!(
        log,
        "{ts} {} {} {} {result}",
        a.kind.as_str(),
        a.path.display(),
        a.bytes
    );
}

/// Empty the trash dir. Anything not named `janitor-trash` is left alone: this deletes whatever
/// it is given.
fn empty_dir(dir: &Path) {
    if dir.file_name().is_none_or(|n| n != "janitor-trash") {
        return;
    }
    if let Ok(rd) = fs::read_dir(dir) {
        for e in rd.flatten() {
            let _ = safety::remove_any(&e.path());
        }
    }
}

fn run_git(repo: &Path, args: &[&str]) -> std::result::Result<(), String> {
    let o = output_timeout(git_command(repo, args), safety::GIT_TIMEOUT)
        .ok_or_else(|| "git timed out or failed to start".to_string())?;
    if o.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&o.stderr).trim().to_string())
    }
}

fn act(a: &Action, trash: &Path) -> std::result::Result<(), String> {
    if a.kind == ActionKind::Worktree {
        let (Some(repo), Some(branch)) = (&a.repo, &a.branch) else {
            return Err("worktree action without repo or branch".into());
        };
        let path = a.path.to_string_lossy();
        run_git(repo, &["worktree", "remove", &path])?;
        // An abandoned branch may hold commits that exist nowhere else: keep it.
        if a.abandoned {
            return Ok(());
        }
        return run_git(repo, &["branch", "-D", branch]);
    }
    fs::create_dir_all(trash).map_err(|e| format!("trash: {e}"))?;
    let dest = trash.join(trash_name(&a.path));
    fs::rename(&a.path, &dest).map_err(|e| format!("rename: {e}"))?;
    safety::remove_any(&dest).map_err(|e| format!("delete: {e}"))
}

/// The state just before acting. `safety` is a fresh probe snapshot for this action.
fn recheck(a: &Action, safety: &Safety) -> std::result::Result<(), String> {
    if fs::symlink_metadata(&a.path).is_err() {
        return Err("missing".into());
    }
    safety.check(&a.path)?;
    match a.kind {
        ActionKind::Worktree => {
            let branch = safety::worktree_ok(&a.path)?;
            if a.branch.as_deref() != Some(branch.as_str()) {
                return Err("branch changed".into());
            }
            let head = git_text(&a.path, &["rev-parse", "HEAD"]);
            if a.head.is_none() || head != a.head {
                return Err("head moved".into());
            }
            if a.abandoned {
                let repo = a.repo.as_deref().ok_or("no repo")?;
                if !no_remote_branch(repo, &branch) {
                    return Err("remote branch exists".into());
                }
            }
        }
        ActionKind::Target | ActionKind::NodeModules => {
            if let Some(co) = safety::checkout_of(&a.path) {
                safety.check_checkout(&co)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Note: `git worktree remove` (no `--force`) also deletes ignored files in the worktree, such
/// as a local `.env` or notes under ignored directories. Only clean, merged or never-pushed
/// worktrees are removed, but ignored files are not part of "clean". The local branch is deleted
/// only for a worktree merged at HEAD; an abandoned run's branch is kept.
///
/// Carry out `plan`, logging one line per action to `log`. With `dry_run` nothing is touched
/// (and `freed_bytes` stays 0). The trash dir is emptied first on a real run.
pub fn execute(plan: &Plan, trash: &Path, dry_run: bool, log: &mut dyn Write) -> ExecReport {
    execute_with(plan, trash, dry_run, log, &LsofProbe::default())
}

/// [`execute`] with an explicit probe. The probe is read again before every action, so a
/// process that starts while the run is under way is still seen.
pub fn execute_with(
    plan: &Plan,
    trash: &Path,
    dry_run: bool,
    log: &mut dyn Write,
    probe: &dyn Probe,
) -> ExecReport {
    let mut report = ExecReport::default();
    if dry_run {
        for a in &plan.actions {
            log_line(log, a, "dry-run");
            report.done.push(a.clone());
        }
        return report;
    }
    empty_dir(trash);
    let now = plan.now.unwrap_or_else(SystemTime::now);
    for a in &plan.actions {
        let safety = Safety::new(probe, plan.live_cwds.clone(), now);
        match recheck(a, &safety).and_then(|()| act(a, trash)) {
            Ok(()) => {
                log_line(log, a, "ok");
                report.freed_bytes += a.bytes;
                report.done.push(a.clone());
            }
            Err(why) => {
                log_line(log, a, &format!("failed: {why}"));
                report.failed.push((a.clone(), why));
            }
        }
    }
    report
}

/// Write the outcome of an `execute` to the store's janitor log.
pub async fn record(store: &dyn Store, report: &ExecReport, dry_run: bool) -> Result<()> {
    let ts = jiff::Timestamp::now().as_second();
    let row = |a: &Action, result: String| JanitorAction {
        id: 0,
        ts,
        kind: a.kind.as_str().into(),
        path: a.path.to_string_lossy().into_owned(),
        bytes: a.bytes,
        dry_run,
        result,
    };
    for a in &report.done {
        let result = if dry_run { "dry-run" } else { "ok" };
        store.insert_janitor_action(row(a, result.into())).await?;
    }
    for (a, why) in &report.failed {
        store
            .insert_janitor_action(row(a, format!("failed: {why}")))
            .await?;
    }
    Ok(())
}

/// Open `<log_dir>/fleet-janitor.log` for appending.
pub fn open_log(paths: &Paths) -> std::io::Result<fs::File> {
    fs::create_dir_all(&paths.log_dir)?;
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.log_dir.join("fleet-janitor.log"))
}
