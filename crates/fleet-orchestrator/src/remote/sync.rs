//! Mirror a local worktree (commits, edits, untracked files, deletions) onto a host, into
//! `<root>/<project>-sync-<slug>`: never a `fleet worktree` dir, and only one carrying `.fleet-sync`.

use std::path::Path;
use std::process::Command;

use super::{RemoteHost, quote, quote_path};
use crate::config::HostCfg;
use crate::forge::RepoRef;

/// Why a sync failed. `NotMirror` is a refusal (CLI exit 3), not a failure: the target dir exists
/// and is not a fleet sync mirror of this branch (no marker, or a marker naming another branch),
/// so nothing was touched.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SyncError {
    #[error("vm sync: {0} exists and is not a fleet sync mirror of this branch")]
    NotMirror(String),
    #[error("{0}")]
    Failed(String),
}

impl SyncError {
    pub fn exit_code(&self) -> i32 {
        match self {
            SyncError::NotMirror(_) => 3,
            SyncError::Failed(_) => 1,
        }
    }
}

impl From<String> for SyncError {
    fn from(s: String) -> Self {
        SyncError::Failed(s)
    }
}

impl From<&str> for SyncError {
    fn from(s: &str) -> Self {
        SyncError::Failed(s.into())
    }
}

/// Exit code of the remote script when the target is not a mirror, with a marker line on its
/// output: both must match, so an unrelated exit of a remote command is never read as one.
const REMOTE_NOT_MIRROR: i32 = 77;
const NOT_MIRROR_MARKER: &str = "fleet-sync: not a mirror";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    pub slug: String,
    pub sha: String,
    pub files: usize,
    /// Worktree directory on the host.
    pub dir: String,
}

fn git(dir: &Path, args: &[&str]) -> Result<Vec<u8>, String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .map_err(|e| format!("vm sync: git: {e}"))?;
    if out.status.success() {
        Ok(out.stdout)
    } else {
        Err(format!(
            "vm sync: git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

fn git_text(dir: &Path, args: &[&str]) -> Result<String, String> {
    git(dir, args).map(|b| String::from_utf8_lossy(&b).trim().to_string())
}

/// NUL separated names to a list.
fn names(raw: &[u8]) -> Vec<Vec<u8>> {
    raw.split(|b| *b == 0)
        .filter(|n| !n.is_empty())
        .map(<[u8]>::to_vec)
        .collect()
}

fn write_list(path: &Path, items: &[Vec<u8>]) -> Result<(), String> {
    let mut buf = Vec::new();
    for i in items {
        buf.extend_from_slice(i);
        buf.push(0);
    }
    std::fs::write(path, buf).map_err(|e| format!("vm sync: {}: {e}", path.display()))
}

fn default_base(top: &Path) -> Result<String, String> {
    if let Ok(h) = git_text(
        top,
        &["symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
    ) && !h.is_empty()
    {
        return Ok(h);
    }
    for cand in ["origin/main", "origin/master"] {
        if git_text(top, &["rev-parse", "--verify", "-q", cand]).is_ok() {
            return Ok(cand.into());
        }
    }
    Err("vm sync: cannot find the default branch of origin".into())
}

pub fn sync(host: &RemoteHost, cfg: &HostCfg, local: &Path) -> Result<SyncReport, SyncError> {
    let top = std::path::PathBuf::from(git_text(local, &["rev-parse", "--show-toplevel"])?);
    let branch = git_text(&top, &["symbolic-ref", "--short", "-q", "HEAD"])
        .ok()
        .filter(|b| !b.is_empty())
        .ok_or("vm sync: detached HEAD")?;
    let project = crate::project::resolve(&top, &[])
        .map_err(|e| format!("vm sync: {e}"))?
        .name;
    let url = git_text(&top, &["config", "--get", "remote.origin.url"])
        .map_err(|_| "vm sync: no origin remote".to_string())?;
    let repo = RepoRef::from_remote(&url).ok_or("vm sync: origin is not a github.com remote")?;
    let slug = crate::worktree::sync_slug(&branch);
    let root = cfg.root.trim_end_matches('/');
    let r = format!("{root}/{project}");
    let w = format!("{root}/{project}-sync-{slug}");
    let base = git_text(&top, &["merge-base", "HEAD", &default_base(&top)?])?;
    let head = git_text(&top, &["rev-parse", "HEAD"])?;

    let stage = std::env::temp_dir().join(format!("fleet-sync-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&stage).map_err(|e| format!("vm sync: {e}"))?;
    let result = (|| -> Result<usize, SyncError> {
        let bundle = stage.join("b.bundle");
        let ahead = git_text(&top, &["rev-list", "--count", &format!("{base}..HEAD")])?;
        if ahead == "0" {
            std::fs::write(&bundle, b"").map_err(|e| format!("vm sync: {e}"))?;
        } else {
            let b = bundle.display().to_string();
            git(
                &top,
                &["bundle", "create", "-q", &b, "HEAD", &format!("^{base}")],
            )?;
        }
        let mut changed = names(&git(
            &top,
            &[
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                "--diff-filter=d",
                "HEAD",
            ],
        )?);
        changed.extend(names(&git(
            &top,
            &["ls-files", "-z", "--others", "--exclude-standard"],
        )?));
        let deleted = names(&git(
            &top,
            &[
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                "--diff-filter=D",
                "HEAD",
            ],
        )?);
        let (list, tgz, del) = (
            stage.join("c.list"),
            stage.join("c.tgz"),
            stage.join("c.del"),
        );
        write_list(&list, &changed)?;
        write_list(&del, &deleted)?;
        let st = Command::new("tar")
            .arg("-C")
            .arg(&top)
            .args(["--null", "-czf"])
            .arg(&tgz)
            .arg("-T")
            .arg(&list)
            .status()
            .map_err(|e| format!("vm sync: tar: {e}"))?;
        if !st.success() {
            return Err("vm sync: tar failed".into());
        }

        let id = uuid::Uuid::new_v4();
        let tmp = host.tmp.trim_end_matches('/');
        let (rb, rt, rd) = (
            format!("{tmp}/fleet-sync-{id}.bundle"),
            format!("{tmp}/fleet-sync-{id}.tgz"),
            format!("{tmp}/fleet-sync-{id}.del"),
        );
        host.put(&bundle, &rb)
            .map_err(|e| format!("vm sync: {e}"))?;
        host.put(&tgz, &rt).map_err(|e| format!("vm sync: {e}"))?;
        host.put(&del, &rd).map_err(|e| format!("vm sync: {e}"))?;

        let (qr, qw) = (quote_path(&r), quote_path(&w));
        let (qb, qt, qd) = (quote_path(&rb), quote_path(&rt), quote_path(&rd));
        let qrepo = quote(&repo.to_string());
        let marker = quote_path(&format!("{w}/.fleet-sync"));
        let qbranch = quote(&branch);
        let refname = quote(&format!("refs/fleet/{slug}"));
        let script = format!(
            "set -e\n\
             trap 'rm -f {qb} {qt} {qd}' EXIT\n\
             mkdir -p \"$(dirname {qr})\"\n\
             test -d {qr}/.git || gh repo clone {qrepo} {qr}\n\
             git -C {qr} fetch -q origin\n\
             if [ -s {qb} ]; then git -C {qr} fetch -q {qb} +HEAD:{refname}; \
             else git -C {qr} update-ref {refname} {head}; fi\n\
             if [ -d {qw} ]; then\n\
             test -f {marker} && test \"$(cat {marker})\" = {qbranch} || {{ echo '{NOT_MIRROR_MARKER}'; exit {REMOTE_NOT_MIRROR}; }}\n\
             else\n\
             for o in {qw}.new.*; do\n\
             if [ -f \"$o/.fleet-sync\" ]; then git -C {qr} worktree remove --force \"$o\"; fi\n\
             done\n\
             t={qw}.new.$$\n\
             git -C {qr} worktree add -q --detach \"$t\" {refname}\n\
             printf '%s\\n' {qbranch} > \"$t/.fleet-sync\"\n\
             git -C {qr} worktree move \"$t\" {qw}\n\
             fi\n\
             cd {qw}\n\
             git checkout -q --detach -f {refname}\n\
             git clean -fdq -e .fleet-sync -e target -e node_modules\n\
             tar -xzf {qt}\n\
             xargs -0 rm -f -- < {qd}\n"
        );
        let mut out = Vec::new();
        let code = host
            .run("~", &["sh".to_string(), "-c".to_string(), script], &mut out)
            .map_err(|e| e.to_string())?;
        if code == REMOTE_NOT_MIRROR && String::from_utf8_lossy(&out).contains(NOT_MIRROR_MARKER) {
            return Err(SyncError::NotMirror(w.clone()));
        }
        if code != 0 {
            return Err(SyncError::Failed(format!(
                "vm sync: remote step failed ({code}): {}",
                String::from_utf8_lossy(&out).trim()
            )));
        }
        Ok(changed.len() + deleted.len())
    })();
    let _ = std::fs::remove_dir_all(&stage);
    let files = result?;
    Ok(SyncReport {
        slug,
        sha: head.chars().take(7).collect(),
        files,
        dir: w,
    })
}
