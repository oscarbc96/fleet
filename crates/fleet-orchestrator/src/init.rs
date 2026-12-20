//! `fleet init --auto`: pick the tracker backend from the `[orgs]` rules.
//!
//! The choice is written to the personal layer, never into the repository, so a public repo
//! never learns which tracker its owner uses.

use std::collections::BTreeMap;
use std::path::Path;

use crate::config::{Config, OrgRule, TrackerBackend};
use crate::forge::{Forge, RepoRef};
use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct InitPlan {
    pub backend: TrackerBackend,
    /// The `[orgs]` key that matched (`*` for the fallback); `None` means no rule (local).
    pub rule: Option<String>,
    /// `[tracker]` keys to write.
    pub keys: toml::Table,
    pub reason: String,
}

/// Exact owner, else `*`, else `None` (= local).
pub fn pick_rule<'a>(
    orgs: &'a BTreeMap<String, OrgRule>,
    owner: Option<&str>,
) -> Option<(&'a str, &'a OrgRule)> {
    owner
        .and_then(|o| orgs.get_key_value(o))
        .or_else(|| orgs.get_key_value("*"))
        .map(|(k, r)| (k.as_str(), r))
}

fn origin_url(root: &Path) -> Option<String> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["remote", "get-url", "origin"])
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The owner segment of a remote on any host: `host:owner/name` (scp style, any host alias) or
/// `scheme://[user@]host[:port]/owner/name`.
pub fn owner_of(url: &str) -> Option<String> {
    let url = url.trim();
    let path = match url.split_once("://") {
        Some((_, rest)) => rest.split_once('/')?.1,
        None => url.split_once(':')?.1,
    };
    let owner = path.trim_start_matches('/').split('/').next()?;
    (!owner.is_empty()).then(|| owner.to_string())
}

/// The `[tracker]` keys for `backend`; the rule's own keys apply only to the backend it names.
pub fn keys_for(backend: TrackerBackend, rule: Option<&OrgRule>) -> toml::Table {
    let mut keys = toml::Table::new();
    keys.insert("backend".into(), backend.as_str().into());
    if let Some(r) = rule.filter(|r| r.backend == backend) {
        for (k, v) in [
            ("repo", &r.repo),
            ("team", &r.team),
            ("base_url", &r.base_url),
            ("project_key", &r.project_key),
        ] {
            if let Some(v) = v {
                keys.insert(k.into(), v.clone().into());
            }
        }
    }
    keys
}

pub async fn resolve(cfg: &Config, root: &Path, forge: Option<&dyn Forge>) -> Result<InitPlan> {
    let url = origin_url(root);
    // rules match the owner of any host; if_public needs a GitHub origin
    let repo = url.as_deref().and_then(RepoRef::from_remote);
    let owner = url.as_deref().and_then(owner_of);
    let Some((name, rule)) = pick_rule(&cfg.orgs, owner.as_deref()) else {
        return Ok(InitPlan {
            backend: TrackerBackend::Local,
            rule: None,
            keys: keys_for(TrackerBackend::Local, None),
            reason: "no matching org rule".into(),
        });
    };
    let mut backend = rule.backend;
    let mut reason = format!("org rule {name}");
    if let (Some(alt), Some(repo)) = (rule.if_public, repo.as_ref()) {
        let (public, note) = match forge {
            Some(f) => match f.repo_is_public(repo).await {
                Ok(p) => (p, None),
                Err(_) => (true, Some("visibility unknown: treated as public")),
            },
            None => (true, Some("visibility unknown: treated as public")),
        };
        if public {
            backend = alt;
            reason = match note {
                Some(n) => format!("{reason}, {n}"),
                None => format!("{reason}, public repo uses if_public"),
            };
        }
    }
    Ok(InitPlan {
        backend,
        rule: Some(name.to_string()),
        keys: keys_for(backend, Some(rule)),
        reason,
    })
}

/// The file that already configures a tracker for the project, if any.
pub fn existing_tracker(files: &[&Path]) -> Result<Option<String>> {
    for f in files {
        let text = match std::fs::read_to_string(f) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(Error::Io {
                    path: f.to_path_buf(),
                    source: e,
                });
            }
        };
        let t: toml::Table = text
            .parse()
            .map_err(|e| Error::Other(format!("{}: {e}", f.display())))?;
        if t.contains_key("tracker") {
            return Ok(Some(f.display().to_string()));
        }
    }
    Ok(None)
}

/// Append `[tracker]` to the personal layer file, creating it (and its directory) when missing.
pub fn write_personal(file: &Path, keys: &toml::Table) -> Result<()> {
    let io = |e| Error::Io {
        path: file.to_path_buf(),
        source: e,
    };
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    let mut body = match std::fs::read_to_string(file) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(io(e)),
    };
    if !body.is_empty() && !body.ends_with('\n') {
        body.push('\n');
    }
    if !body.is_empty() {
        body.push('\n');
    }
    let mut wrap = toml::Table::new();
    wrap.insert("tracker".into(), toml::Value::Table(keys.clone()));
    body.push_str(&toml::to_string(&wrap).map_err(|e| Error::Other(e.to_string()))?);
    std::fs::write(file, body).map_err(io)
}
