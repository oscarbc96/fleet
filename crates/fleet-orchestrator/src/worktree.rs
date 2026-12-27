//! Git worktrees next to the main clone, built warm (port of `wt-new`).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::{Error, Result};

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn git(dir: &Path, args: &[&str]) -> Result<std::process::Output> {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .map_err(|e| Error::Io {
            path: dir.to_path_buf(),
            source: e,
        })
}

fn git_ok(dir: &Path, args: &[&str]) -> bool {
    git(dir, args).map(|o| o.status.success()).unwrap_or(false)
}

fn git_text(dir: &Path, args: &[&str]) -> Result<String> {
    let o = git(dir, args)?;
    if !o.status.success() {
        return Err(err(format!(
            "git {} failed in {}: {}",
            args.join(" "),
            dir.display(),
            String::from_utf8_lossy(&o.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn is_bare(clone: &Path) -> bool {
    git_text(clone, &["rev-parse", "--is-bare-repository"]).is_ok_and(|s| s == "true")
}

/// Same as bash `wt-new`: drop the first path segment, squeeze runs of characters outside
/// `[A-Za-z0-9._-]` to one `-`, at most 40 characters.
pub fn slug(branch: &str) -> String {
    full_slug(branch).chars().take(40).collect()
}

fn full_slug(branch: &str) -> String {
    let rest = match branch.split_once('/') {
        Some((head, rest)) if !head.is_empty() => rest,
        _ => branch,
    };
    let mut out = String::new();
    let mut in_run = false;
    for c in rest.chars() {
        if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
            out.push(c);
            in_run = false;
        } else if !in_run {
            out.push('-');
            in_run = true;
        }
    }
    out
}

/// The slug of a long `review/<ticket>-<sha8>` branch: cut before the sha, not through it.
fn review_slug(branch: &str) -> Option<String> {
    let (_, sha) = branch.strip_prefix("review/")?.rsplit_once('-')?;
    if sha.len() != 8 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let full = full_slug(branch);
    (full.len() > 40).then(|| format!("{}-{sha}", full.chars().take(31).collect::<String>()))
}

/// Name of a `vm sync` mirror: the worktree slug plus eight hex digits of a hash of the full
/// branch name, so `m2/t1` and `m3/t1` (same slug) never share a directory or a ref. The hash is
/// FNV-1a, written out here because it must stay the same across toolchains.
pub fn sync_slug(branch: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in branch.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{}-{:08x}", slug(branch), (h >> 32) as u32 ^ h as u32)
}

/// Sibling directory `<clone>-wt-<slug>`. `clone` is the main clone or bare repository directory.
pub fn sibling(clone: &Path, branch: &str) -> PathBuf {
    let name = clone
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let named = |slug: &str| clone.with_file_name(format!("{name}-wt-{slug}"));
    let plain = named(&slug(branch));
    match review_slug(branch) {
        // a worktree made under the plain name keeps it
        Some(s) if !on_branch(&plain, branch) => named(&s),
        _ => plain,
    }
}

fn on_branch(dir: &Path, branch: &str) -> bool {
    dir.is_dir() && git_text(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).is_ok_and(|h| h == branch)
}

fn main_dir(clone: &Path) -> Result<PathBuf> {
    let top = if is_bare(clone) {
        clone.to_path_buf()
    } else {
        PathBuf::from(git_text(clone, &["rev-parse", "--show-toplevel"])?)
    };
    top.canonicalize().map_err(|e| Error::Io {
        path: top,
        source: e,
    })
}

fn ref_exists(dir: &Path, r: &str) -> bool {
    git_ok(dir, &["show-ref", "--verify", "--quiet", r])
}

/// Longest a run waits for the fetch of its branch from the remote.
pub(crate) const FETCH_WAIT: Duration = Duration::from_secs(60);

fn tracking(name: &str) -> String {
    format!("+refs/heads/{name}:refs/remotes/origin/{name}")
}

fn fetch(dir: &Path, name: &str) -> bool {
    let fetch = |what: &str| git_ok(dir, &["fetch", "-q", "--end-of-options", "origin", what]);
    fetch(&tracking(name)) || fetch(name)
}

/// [`fetch`] whose process group is killed after `wait`.
fn fetch_within(dir: &Path, name: &str, wait: Duration) -> Result<()> {
    use std::os::unix::process::CommandExt;
    let until = Instant::now() + wait;
    for what in [tracking(name).as_str(), name] {
        let mut child = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["fetch", "-q", "--end-of-options", "origin", what])
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|e| Error::Io {
                path: dir.to_path_buf(),
                source: e,
            })?;
        loop {
            match child.try_wait() {
                Ok(Some(st)) if st.success() => return Ok(()),
                Ok(Some(_)) => break,
                Ok(None) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                late => {
                    // ssh runs under git: take the whole group down
                    if let Ok(pid) = i32::try_from(child.id()) {
                        // SAFETY: signal to the process group we created for this child.
                        unsafe { libc::kill(-pid, libc::SIGKILL) };
                    }
                    let _ = child.wait();
                    return Err(err(match late {
                        Err(e) => format!("branch {name} could not be fetched: {e}"),
                        _ => format!("branch {name} could not be fetched in {}s", wait.as_secs()),
                    }));
                }
            }
        }
    }
    Err(err(format!("branch {name} could not be fetched")))
}

pub(crate) fn default_base(main: &Path) -> String {
    git_text(
        main,
        &["symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
    )
    .ok()
    .map(|s| s.trim_start_matches("origin/").to_string())
    .unwrap_or_else(|| "main".to_string())
}

/// The branch a rebase stopped in `dir` will return to, from that worktree's own git dir.
pub(crate) fn rebasing(dir: &Path) -> Option<String> {
    for state in ["rebase-merge", "rebase-apply"] {
        let file = format!("{state}/head-name");
        let path = git_text(dir, &["rev-parse", "--git-path", &file]).ok()?;
        if let Ok(name) = std::fs::read_to_string(dir.join(path))
            && let Some(branch) = name.trim().strip_prefix("refs/heads/")
        {
            return Some(branch.to_string());
        }
    }
    None
}

/// Create (or reuse) the worktree for `branch` next to `clone` and return its path.
pub fn ensure(clone: &Path, branch: &str, base: Option<&str>) -> Result<PathBuf> {
    // a name that starts with a dash would be read by git as an option
    let bad = |n: &str| n.trim_start_matches("origin/").starts_with('-');
    if branch.is_empty() || bad(branch) {
        return Err(err(format!("invalid branch name {branch:?}")));
    }
    if let Some(b) = base.filter(|b| bad(b)) {
        return Err(err(format!("invalid base branch name {b:?}")));
    }
    let main = main_dir(clone)?;
    let bare = is_bare(&main);
    let dir = sibling(&main, branch);

    if dir.exists() {
        let head = git_text(&dir, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        // a worker that died in its own rebase is relaunched into it, untouched
        if head == branch || (head == "HEAD" && rebasing(&dir).as_deref() == Some(branch)) {
            return Ok(dir);
        }
        return Err(err(format!(
            "{} exists but is on {head}, not {branch}",
            dir.display()
        )));
    }

    let dir_s = dir.to_string_lossy().into_owned();
    let local = format!("refs/heads/{branch}");
    if ref_exists(&main, &local) {
        git_text(
            &main,
            &["worktree", "add", "-q", "--end-of-options", &dir_s, branch],
        )?;
    } else if git_ok(
        &main,
        &[
            "ls-remote",
            "-q",
            "--exit-code",
            "--heads",
            "--end-of-options",
            "origin",
            branch,
        ],
    ) {
        fetch(&main, branch);
        let start = format!("origin/{branch}");
        let mut a = vec!["worktree", "add", "-q"];
        if !bare {
            a.push("--track");
        }
        a.extend(["-b", branch, "--end-of-options", &dir_s, &start]);
        git_text(&main, &a)?;
    } else {
        let base = base
            .map(|b| b.trim_start_matches("origin/").to_string())
            .unwrap_or_else(|| default_base(&main));
        if bad(&base) {
            return Err(err(format!("invalid base branch name {base:?}")));
        }
        fetch(&main, &base);
        let remote = format!("refs/remotes/origin/{base}");
        let start = if ref_exists(&main, &remote) {
            format!("origin/{base}")
        } else if ref_exists(&main, &format!("refs/heads/{base}")) {
            base.clone()
        } else {
            return Err(err(format!(
                "base branch {base} not found in {}",
                main.display()
            )));
        };
        git_text(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "--no-track",
                "-b",
                branch,
                "--end-of-options",
                &dir_s,
                &start,
            ],
        )?;
    }

    warm_target(&main, &dir, bare);
    bun_install(&dir);
    Ok(dir)
}

/// Whether `branch` is the one new work starts from.
pub fn is_default(clone: &Path, branch: &str) -> bool {
    matches!(branch, "main" | "master") || default_base(clone) == branch
}

/// A branch name that is safe as an argument and inside a refspec.
fn check_name(clone: &Path, branch: &str) -> Result<()> {
    if branch.is_empty()
        || branch.starts_with('-')
        || !git_ok(
            clone,
            &["check-ref-format", &format!("refs/heads/{branch}")],
        )
    {
        return Err(err(format!("invalid branch name {branch:?}")));
    }
    Ok(())
}

/// Whether the remote itself has exactly this branch; an error when it does not say.
pub async fn remote_has(clone: &Path, branch: &str, wait: Duration) -> Result<bool> {
    check_name(clone, branch)?;
    let ask = tokio::process::Command::new("git")
        .arg("-C")
        .arg(clone)
        .args(["ls-remote", "-q", "--exit-code", "--end-of-options"])
        .args(["origin", &format!("refs/heads/{branch}")])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(wait, ask)
        .await
        .map_err(|_| err("the remote did not answer"))?
        .map_err(|e| Error::Io {
            path: clone.to_path_buf(),
            source: e,
        })?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(2) => Ok(false),
        _ => Err(err(format!(
            "git ls-remote failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))),
    }
}

/// Bring this repository's copy of a pushed `branch` up to the remote before [`ensure`] uses
/// it. Commits that were never pushed are kept: a copy that is ahead stays, and one that went
/// another way is an error. The fetch is given up after `wait`.
pub fn catch_up(clone: &Path, branch: &str, wait: Duration) -> Result<()> {
    check_name(clone, branch)?;
    let main = main_dir(clone)?;
    let dir = sibling(&main, branch);
    // a rebase of the branch stopped there: nothing may move it
    let stopped =
        dir.exists() && !on_branch(&dir, branch) && rebasing(&dir).as_deref() == Some(branch);
    if dir.exists() && !stopped && !on_branch(&dir, branch) {
        return Err(err(format!("{} is not on {branch}", dir.display())));
    }
    let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let used = worktrees(&main).into_iter().find(|w| on_branch(w, branch));
    if let Some(w) = &used
        && real(w) != real(&dir)
    {
        return Err(err(format!(
            "branch {branch} is checked out in {}",
            w.display()
        )));
    }
    fetch_within(&main, branch, wait)?;
    let local = format!("refs/heads/{branch}");
    let remote = format!("refs/remotes/origin/{branch}");
    if !ref_exists(&main, &local) {
        return Ok(());
    }
    let before = |a: &str, b: &str| git_ok(&main, &["merge-base", "--is-ancestor", a, b]);
    if before(&remote, &local) {
        return Ok(());
    }
    if stopped {
        return Err(err(format!(
            "{} is stopped in a rebase and newer commits of {branch} were pushed",
            dir.display()
        )));
    }
    if !before(&local, &remote) {
        return Err(err(format!(
            "branch {branch} in {} diverged from the pushed one",
            main.display()
        )));
    }
    match used {
        Some(w) => {
            let quiet = "core.hooksPath=/dev/null";
            git_text(&w, &["-c", quiet, "merge", "-q", "--ff-only", &remote])?;
        }
        None => {
            git_text(&main, &["update-ref", &local, &remote])?;
        }
    }
    Ok(())
}

/// Worktree paths of the repository (porcelain list), bare entry excluded.
fn worktrees(main: &Path) -> Vec<PathBuf> {
    let Ok(text) = git_text(main, &["worktree", "list", "--porcelain"]) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut cur: Option<PathBuf> = None;
    for l in text.lines().chain(std::iter::once("")) {
        if let Some(p) = l.strip_prefix("worktree ") {
            cur = Some(PathBuf::from(p));
        } else if l == "bare" {
            cur = None;
        } else if l.is_empty() {
            out.extend(cur.take());
        }
    }
    out
}

/// APFS clone of a warm `target/` (clone or a sibling worktree) into the new tree. Best effort.
fn warm_target(main: &Path, dir: &Path, bare: bool) {
    if dir.join("target").exists() {
        return;
    }
    let mut sources: Vec<PathBuf> = Vec::new();
    if !bare {
        sources.push(main.to_path_buf());
    }
    sources.extend(worktrees(main).into_iter().filter(|w| w != dir));
    let Some(src) = sources.into_iter().find(|s| s.join("target").is_dir()) else {
        return;
    };
    let ok = Command::new("cp")
        .args(["-c", "-R"])
        .arg(src.join("target"))
        .arg(dir.join("target"))
        .status()
        .is_ok_and(|s| s.success());
    if !ok {
        tracing::warn!(src = %src.display(), "warm target/ copy failed");
    }
}

fn bun_install(dir: &Path) {
    if !(dir.join("bun.lock").exists() || dir.join("bun.lockb").exists()) {
        return;
    }
    let ok = Command::new("bun")
        .args(["install", "--frozen-lockfile"])
        .current_dir(dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if !ok {
        tracing::warn!(dir = %dir.display(), "bun install did not run or failed");
    }
}
