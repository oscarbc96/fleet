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

/// The `init` keys, in the order the help lists them.
pub const INIT_KEYS: &[&str] = &[
    "backend",
    "team",
    "project_key",
    "repo",
    "base_url",
    "email_ref",
    "token_ref",
    "dir",
    "prefix",
    "max_workers",
    "runtime",
    "persona",
    "model",
    "auto_start",
    "auto_start_max",
    "auto_start_every",
    "secrets_allow",
];

fn bad(msg: String) -> Error {
    Error::Other(msg)
}

fn sub<'a>(t: &'a mut toml::Table, name: &str) -> &'a mut toml::Table {
    let v = t
        .entry(name.to_string())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    if !v.is_table() {
        *v = toml::Value::Table(toml::Table::new());
    }
    v.as_table_mut().expect("table")
}

/// Map `init` `key=value` pairs to the personal layer table. Pure: a later pair for the same key
/// wins; an unknown key or a bad value is an error.
pub fn keys_to_table(kvs: &[(String, String)]) -> Result<toml::Table> {
    let mut out = toml::Table::new();
    for (k, v) in kvs {
        let s = || toml::Value::String(v.clone());
        match k.as_str() {
            "backend" => {
                if !["local", "github", "jira", "linear"].contains(&v.as_str()) {
                    return Err(bad(format!(
                        "init key backend must be local, github, jira or linear, got {v:?}"
                    )));
                }
                sub(&mut out, "tracker").insert("backend".into(), s());
            }
            "team" | "project_key" | "repo" | "base_url" | "dir" | "prefix" => {
                sub(&mut out, "tracker").insert(k.clone(), s());
            }
            "email_ref" => {
                sub(sub(&mut out, "tracker"), "auth").insert("email".into(), s());
            }
            "token_ref" => {
                sub(sub(&mut out, "tracker"), "auth").insert("token".into(), s());
            }
            "max_workers" => {
                let val = if v == "auto" {
                    s()
                } else {
                    let n: u32 = v.parse().map_err(|_| {
                        bad(format!(
                            "init key max_workers must be auto or a number, got {v:?}"
                        ))
                    })?;
                    toml::Value::Integer(i64::from(n))
                };
                sub(&mut out, "requires").insert("max_workers".into(), val);
            }
            "runtime" | "persona" | "model" => {
                sub(&mut out, "defaults").insert(k.clone(), s());
            }
            "auto_start" => {
                let b: bool = v.parse().map_err(|_| {
                    bad(format!(
                        "init key auto_start must be true or false, got {v:?}"
                    ))
                })?;
                sub(&mut out, "auto_start").insert("enabled".into(), toml::Value::Boolean(b));
            }
            "auto_start_max" => {
                let n: u32 = v.parse().map_err(|_| {
                    bad(format!(
                        "init key auto_start_max must be a number, got {v:?}"
                    ))
                })?;
                sub(&mut out, "auto_start").insert("max".into(), toml::Value::Integer(n.into()));
            }
            "auto_start_every" => {
                let n: u64 = v.parse().ok().filter(|n| *n > 0).ok_or_else(|| {
                    bad(format!(
                        "init key auto_start_every must be seconds above 0, got {v:?}"
                    ))
                })?;
                sub(&mut out, "auto_start").insert("every".into(), format!("{n}s").into());
            }
            "secrets_allow" => {
                let list = v
                    .split(',')
                    .map(str::trim)
                    .filter(|x| !x.is_empty())
                    .map(|x| toml::Value::String(x.into()))
                    .collect();
                sub(&mut out, "guards").insert("secrets_allow".into(), toml::Value::Array(list));
            }
            _ => return Err(bad(format!("unknown init key {k}"))),
        }
    }
    Ok(out)
}

fn edit_value(v: &toml::Value) -> toml_edit::Value {
    match v {
        toml::Value::String(s) => s.as_str().into(),
        toml::Value::Integer(n) => (*n).into(),
        toml::Value::Boolean(b) => (*b).into(),
        toml::Value::Array(a) => a.iter().map(edit_value).collect(),
        other => other.to_string().into(),
    }
}

fn merge_into(into: &mut dyn toml_edit::TableLike, from: &toml::Table) {
    for (k, v) in from {
        if let toml::Value::Table(t) = v {
            if !into.get(k).is_some_and(|i| i.is_table_like()) {
                into.insert(k, toml_edit::Item::Table(toml_edit::Table::new()));
            }
            let slot = into.get_mut(k).expect("just ensured");
            merge_into(slot.as_table_like_mut().expect("table like"), t);
        } else {
            into.insert(k, toml_edit::value(edit_value(v)));
        }
    }
}

/// Parse a personal layer file's text (empty is an empty document).
pub fn parse_doc(text: &str) -> Result<toml_edit::DocumentMut> {
    text.parse().map_err(|e| Error::Other(format!("{e}")))
}

/// Fold `kvs` into the personal layer document in place: comments and unrelated keys survive.
/// A changed `runtime` without a `model` resets `defaults.model`: cleared for claude,
/// `opencode_default_model` for opencode (cleared when that is empty), so a model of the old
/// runtime never carries over.
pub fn apply_keys(
    doc: &mut toml_edit::DocumentMut,
    kvs: &[(String, String)],
    opencode_default_model: &str,
    default_runtime: &str,
) -> Result<()> {
    let new = keys_to_table(kvs)?;
    let current_runtime = doc
        .get("defaults")
        .and_then(|d| d.get("runtime"))
        .and_then(|r| r.as_str())
        .unwrap_or(default_runtime)
        .to_string();
    merge_into(doc.as_table_mut(), &new);
    let last = |key: &str| kvs.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v);
    if let Some(rt) = last("runtime")
        && *rt != current_runtime
        && last("model").is_none()
        && let Some(defaults) = doc.get_mut("defaults").and_then(|d| d.as_table_like_mut())
    {
        if rt == "opencode" && !opencode_default_model.is_empty() {
            defaults.insert("model", toml_edit::value(opencode_default_model));
        } else {
            defaults.remove("model");
        }
    }
    Ok(())
}

/// Write the personal layer file, creating it (and its directory) when missing.
pub fn write_doc(file: &Path, doc: &toml_edit::DocumentMut) -> Result<()> {
    let io = |e| Error::Io {
        path: file.to_path_buf(),
        source: e,
    };
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    std::fs::write(file, doc.to_string()).map_err(io)
}

/// The backend the personal layer already sets, if any.
pub fn personal_backend(doc: &toml_edit::DocumentMut) -> Option<String> {
    doc.get("tracker")?
        .get("backend")?
        .as_str()
        .map(str::to_string)
}
