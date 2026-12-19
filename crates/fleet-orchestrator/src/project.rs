//! Project identity: name and main clone root from any directory or worktree.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Project {
    pub name: String,
    /// Main clone (or the bare repository directory).
    pub root: PathBuf,
}

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn git_out(dir: &Path, args: &[&str]) -> Result<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .map_err(|e| Error::Io {
            path: dir.to_path_buf(),
            source: e,
        })?;
    if !out.status.success() {
        return Err(err(format!(
            "git {} failed in {}",
            args.join(" "),
            dir.display()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn is_bare(git_dir: &Path) -> bool {
    Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["config", "--bool", "core.bare"])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "true")
        .unwrap_or(false)
}

/// Resolve the project for `dir`. `known` holds projects already registered; a second clone with
/// the same base name gets `<name>-<first 6 hex of sha1(root)>`.
pub fn resolve(dir: &Path, known: &[Project]) -> Result<Project> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--git-common-dir"])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .map_err(|e| Error::Io {
            path: dir.to_path_buf(),
            source: e,
        })?;
    if !out.status.success() {
        return Err(err(format!(
            "{} is not inside a git repository",
            dir.display()
        )));
    }
    let common = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let common = Path::new(&common);
    let common = if common.is_absolute() {
        common.to_path_buf()
    } else {
        dir.join(common)
    };
    let common = common.canonicalize().map_err(|e| Error::Io {
        path: common.clone(),
        source: e,
    })?;
    let root = if common.file_name().is_some_and(|n| n == ".git") {
        common
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or(common.clone())
    } else if is_bare(&common) {
        common
    } else {
        // Submodule or --separate-git-dir: the work tree is the root.
        let top = git_out(dir, &["rev-parse", "--show-toplevel"])?;
        let top = PathBuf::from(top);
        top.canonicalize().map_err(|e| Error::Io {
            path: top.clone(),
            source: e,
        })?
    };
    if let Some(k) = known.iter().find(|k| k.root == root) {
        return Ok(k.clone());
    }
    let base = root
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| err("repository root has no name"))?;
    let base = base.strip_suffix(".git").unwrap_or(&base).to_string();
    let name = if known.iter().any(|k| k.name == base) {
        let hex = sha1_smol::Sha1::from(root.to_string_lossy().as_bytes())
            .digest()
            .to_string();
        format!("{base}-{}", &hex[..6])
    } else {
        base
    };
    Ok(Project { name, root })
}

/// Ticket ids: 1 to 64 chars, `[A-Za-z0-9._-]`, first char alphanumeric.
pub fn validate_ticket(id: &str) -> Result<()> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if ok {
        Ok(())
    } else {
        Err(err(format!("invalid ticket id {id:?}")))
    }
}
