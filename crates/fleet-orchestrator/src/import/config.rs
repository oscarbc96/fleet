//! Config: `projects/<name>.json` (or the repo's `.fleet.json`, which wins as it did in bash)
//! becomes the personal layer file `<config_dir>/projects/<name>.toml`; `orgs.json` and
//! `capacity.json` fill unset keys of `<config_dir>/config.toml`. An existing personal project
//! file is never merged or overwritten.

use std::path::{Path, PathBuf};

use super::bash::{read_json, sorted_entries};
use crate::init::keys_to_table;

#[derive(Debug, Clone)]
pub struct PlannedCfg {
    /// Project name, or `global`.
    pub label: String,
    /// `config:<label>`
    pub key: String,
    pub target: PathBuf,
    pub source: PathBuf,
    /// What the file would hold (global: only the keys not yet set).
    pub table: toml::Table,
    /// Project main clone, registered with the store when it exists.
    pub root: Option<PathBuf>,
    /// The root as written in the bash config, existing or not.
    pub cfg_root: Option<PathBuf>,
    /// The target exists: dotted keys of the import that it lacks or sets differently.
    pub exists_differ: Option<Vec<String>>,
}

#[derive(Debug, Default)]
pub(crate) struct CfgPlan {
    pub project_cfgs: Vec<PlannedCfg>,
    pub global: Option<PlannedCfg>,
    pub skipped: Vec<(String, String)>,
    pub notes: Vec<String>,
}

pub(crate) fn plan(home: &Path, config_dir: &Path, marked: &dyn Fn(&str, &str) -> bool) -> CfgPlan {
    let mut out = CfgPlan::default();
    for (name, path) in sorted_entries(&home.join("projects")) {
        let rel = format!("projects/{name}");
        let Some(stem) = name.strip_suffix(".json").filter(|_| path.is_file()) else {
            out.skipped.push((rel, "not a project config".into()));
            continue;
        };
        let Some(pj) = read_json(&path) else {
            out.skipped.push((rel, "not valid JSON".into()));
            continue;
        };
        let raw_root = pj.get("root").and_then(|r| r.as_str()).map(PathBuf::from);
        let proot = raw_root.clone().filter(|r| r.is_dir());
        let repo_json = proot
            .as_ref()
            .map(|r| r.join(".fleet.json"))
            .filter(|f| f.is_file());
        let (source, j) = match repo_json
            .as_ref()
            .and_then(|f| Some((f.clone(), read_json(f)?)))
        {
            Some(x) => x,
            None => (path.clone(), pj.clone()),
        };
        let key = format!("config:{stem}");
        if marked("bash", &key) {
            continue;
        }
        let table = match project_table(&j) {
            Ok(t) => t,
            Err(e) => {
                out.skipped.push((rel, e));
                continue;
            }
        };
        if !table
            .get("guards")
            .and_then(|g| g.as_table())
            .is_some_and(|g| g.contains_key("secrets_allow"))
        {
            out.notes.push(format!(
                "note: project {stem} had an empty secrets_allow (allow all in the bash fleet); fleet 0.5 denies every op reference until [guards] secrets_allow lists prefixes, e.g. [\"op://\"]"
            ));
        }
        let target = config_dir.join("projects").join(format!("{stem}.toml"));
        let exists_differ = target.exists().then(|| differing(&target, &table));
        out.project_cfgs.push(PlannedCfg {
            label: stem.to_owned(),
            key,
            target,
            source,
            table,
            root: proot,
            cfg_root: raw_root,
            exists_differ,
        });
    }
    out.global = global(home, config_dir, marked);
    out
}

fn text(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) if !s.is_empty() => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn project_table(j: &serde_json::Value) -> Result<toml::Table, String> {
    let mut kvs: Vec<(String, String)> = Vec::new();
    let mut push = |k: &str, v: Option<&serde_json::Value>| {
        if let Some(s) = v.and_then(text) {
            kvs.push((k.to_owned(), s));
        }
    };
    push("max_workers", j.get("max_workers"));
    push("auto_start", j.get("auto_start"));
    push("auto_start_max", j.get("auto_start_max"));
    push("auto_start_every", j.get("auto_start_every"));
    let d = j.get("defaults");
    for k in ["runtime", "persona", "model"] {
        push(k, d.and_then(|d| d.get(k)));
    }
    let t = j.get("tickets");
    for k in [
        "backend",
        "team",
        "project_key",
        "repo",
        "base_url",
        "email_ref",
        "token_ref",
        "dir",
        "prefix",
    ] {
        push(k, t.and_then(|t| t.get(k)));
    }
    // the bash key is an array; `init` takes a comma list
    let allow = j
        .get("secrets_allow")
        .and_then(|a| a.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::trim))
                .filter(|x| !x.is_empty())
                .collect::<Vec<_>>()
                .join(",")
        })
        .filter(|s| !s.is_empty());
    if let Some(a) = allow {
        kvs.push(("secrets_allow".to_owned(), a));
    }
    let mut table = keys_to_table(&kvs).map_err(|e| e.to_string())?;
    // supervise.failover: the persona's failover chain, aliases resolved through supervise.models
    let sup = j.get("supervise");
    let chain: Vec<String> = sup
        .and_then(|s| s.get("failover"))
        .and_then(|f| f.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    if !chain.is_empty() {
        let models = sup.and_then(|s| s.get("models"));
        let alias = |a: &str| {
            models
                .and_then(|m| m.get(a))
                .and_then(|m| m.as_str())
                .filter(|m| !m.is_empty())
                .map(str::to_owned)
        };
        let def = |k: &str| d.and_then(|d| d.get(k)).and_then(|x| x.as_str());
        let mut resolved: Vec<String> = Vec::new();
        for entry in &chain {
            let (rt, a) = match entry.split_once(':') {
                Some((rt, a)) => (rt, Some(a)),
                None => (entry.as_str(), None),
            };
            let model = match a {
                Some(a) => alias(a).or_else(|| {
                    Some(if a.contains('/') {
                        a.to_owned()
                    } else if a == "deepseek" {
                        "opencode-go/deepseek-v4.1-flash".to_owned()
                    } else {
                        format!("opencode-go/{a}")
                    })
                }),
                None => alias(rt).or_else(|| {
                    (def("runtime") == Some(rt))
                        .then(|| def("model").map(str::to_owned))
                        .flatten()
                }),
            };
            if let Some(m) = model {
                let e = format!("{rt}:{m}");
                if !resolved.contains(&e) {
                    resolved.push(e);
                }
            }
        }
        if !resolved.is_empty() {
            let persona = def("persona").unwrap_or("coder").to_owned();
            let mut ch = toml::Table::new();
            ch.insert(
                persona,
                toml::Value::Array(resolved.into_iter().map(toml::Value::String).collect()),
            );
            table.insert("failover_chain".into(), toml::Value::Table(ch));
        }
    }
    Ok(table)
}

fn flatten(prefix: &str, t: &toml::Table, out: &mut Vec<(String, toml::Value)>) {
    for (k, v) in t {
        let key = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{prefix}.{k}")
        };
        match v {
            toml::Value::Table(sub) => flatten(&key, sub, out),
            other => out.push((key, other.clone())),
        }
    }
}

fn differing(target: &Path, new: &toml::Table) -> Vec<String> {
    let old: toml::Table = std::fs::read_to_string(target)
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or_default();
    let (mut a, mut b) = (Vec::new(), Vec::new());
    flatten("", new, &mut a);
    flatten("", &old, &mut b);
    a.into_iter()
        .filter(|(k, v)| {
            b.iter()
                .find(|(bk, _)| bk == k)
                .is_none_or(|(_, bv)| bv != v)
        })
        .map(|(k, _)| k)
        .collect()
}

fn minutes(v: &serde_json::Value) -> Option<String> {
    let m = v.as_f64().filter(|m| *m > 0.0)?;
    let secs = (m * 60.0).round() as u64;
    Some(if secs.is_multiple_of(60) {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    })
}

fn global(
    home: &Path,
    config_dir: &Path,
    marked: &dyn Fn(&str, &str) -> bool,
) -> Option<PlannedCfg> {
    let key = "config:global".to_owned();
    if marked("bash", &key) {
        return None;
    }
    let mut want = toml::Table::new();
    if let Some(orgs) = read_json(&home.join("orgs.json")).and_then(|o| o.as_object().cloned()) {
        let mut t = toml::Table::new();
        for (org, rule) in orgs {
            let mut r = toml::Table::new();
            for (k, v) in rule.as_object().into_iter().flatten() {
                if let Some(s) = text(v) {
                    r.insert(k.clone(), toml::Value::String(s));
                }
            }
            if !r.is_empty() {
                t.insert(org, toml::Value::Table(r));
            }
        }
        if !t.is_empty() {
            want.insert("orgs".into(), toml::Value::Table(t));
        }
    }
    if let Some(cap) = read_json(&home.join("capacity.json")) {
        let mut c = toml::Table::new();
        for k in [
            "per_worker_gb",
            "reserve_gb",
            "max_load_ratio",
            "min_disk_gb",
        ] {
            if let Some(f) = cap.get(k).and_then(|x| x.as_f64()) {
                c.insert(k.into(), toml::Value::Float(f));
            }
        }
        if let Some(n) = cap.get("hard_max").and_then(|x| x.as_i64()) {
            c.insert("hard_max".into(), toml::Value::Integer(n));
        }
        if !c.is_empty() {
            want.insert("capacity".into(), toml::Value::Table(c));
        }
        if let Some(s) = cap.get("supervise") {
            let mut l = toml::Table::new();
            if let Some(m) = s.get("stall_after").and_then(minutes) {
                l.insert("stale_after".into(), toml::Value::String(m));
            }
            if let Some(m) = s.get("wait_max").and_then(minutes) {
                l.insert("wait_max".into(), toml::Value::String(m));
            }
            if let Some(n) = s.get("max_nudges").and_then(|x| x.as_i64()) {
                l.insert("max_nudges".into(), toml::Value::Integer(n));
            }
            if let Some(f) = s.get("cpu_busy").and_then(|x| x.as_f64()) {
                l.insert("cpu_busy".into(), toml::Value::Float(f));
            }
            if let Some(re) = s.get("wait_re").and_then(|x| x.as_str()) {
                l.insert("wait_re".into(), toml::Value::String(re.into()));
            }
            if !l.is_empty() {
                want.insert("liveness".into(), toml::Value::Table(l));
            }
        }
    }
    let target = config_dir.join("config.toml");
    let missing = unset_keys(&target, &want);
    if missing.is_empty() {
        return None;
    }
    Some(PlannedCfg {
        label: "global".into(),
        key,
        target,
        source: home.to_path_buf(),
        table: missing,
        root: None,
        cfg_root: None,
        exists_differ: None,
    })
}

/// The part of `want` whose keys the file at `target` does not set.
fn unset_keys(target: &Path, want: &toml::Table) -> toml::Table {
    let old: toml::Table = std::fs::read_to_string(target)
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or_default();
    fn walk(want: &toml::Table, old: Option<&toml::Table>) -> toml::Table {
        let mut out = toml::Table::new();
        for (k, v) in want {
            let cur = old.and_then(|o| o.get(k));
            match v {
                toml::Value::Table(sub) => {
                    let s = walk(sub, cur.and_then(|c| c.as_table()));
                    if !s.is_empty() {
                        out.insert(k.clone(), toml::Value::Table(s));
                    }
                }
                other if cur.is_none() => {
                    out.insert(k.clone(), other.clone());
                }
                _ => {}
            }
        }
        out
    }
    walk(want, Some(&old))
}

fn edit_item(v: &toml::Value) -> toml_edit::Item {
    toml_edit::value(match v {
        toml::Value::String(s) => toml_edit::Value::from(s.as_str()),
        toml::Value::Integer(n) => toml_edit::Value::from(*n),
        toml::Value::Float(f) => toml_edit::Value::from(*f),
        toml::Value::Boolean(b) => toml_edit::Value::from(*b),
        toml::Value::Array(a) => a
            .iter()
            .filter_map(|x| x.as_str())
            .collect::<toml_edit::Array>()
            .into(),
        other => toml_edit::Value::from(other.to_string()),
    })
}

fn fill(into: &mut dyn toml_edit::TableLike, from: &toml::Table) {
    for (k, v) in from {
        if let toml::Value::Table(t) = v {
            if !into.get(k).is_some_and(|i| i.is_table_like()) {
                into.insert(k, toml_edit::Item::Table(toml_edit::Table::new()));
            }
            fill(
                into.get_mut(k)
                    .and_then(|s| s.as_table_like_mut())
                    .expect("table like"),
                t,
            );
        } else if into.get(k).is_none() {
            into.insert(k, edit_item(v));
        }
    }
}

/// Write the planned file. Project: create (the caller checked it does not exist). Global:
/// set only the keys still unset, keeping comments and other keys.
pub(crate) fn write(c: &PlannedCfg) -> crate::Result<()> {
    if c.label == "global" {
        let text = std::fs::read_to_string(&c.target).unwrap_or_default();
        let mut doc = crate::init::parse_doc(&text)?;
        fill(doc.as_table_mut(), &c.table);
        return crate::init::write_doc(&c.target, &doc);
    }
    let body = toml::to_string(&c.table).map_err(|e| crate::Error::Other(e.to_string()))?;
    crate::init::write_doc(&c.target, &crate::init::parse_doc(&body)?)
}
