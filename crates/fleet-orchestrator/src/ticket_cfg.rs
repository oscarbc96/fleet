//! The ticket layer of the configuration: `fleet:KEY=VALUE` labels (the local tracker turns
//! `fleet.KEY: VALUE` front matter lines into the same labels) and the `--requires` grammar.
//! A ticket may only tighten policy: exec and secrets widening is refused, block lists are
//! unioned and a looser `requires` value is an extra gate that has no effect.

use std::collections::BTreeMap;

use crate::config::{Config, ExecLevel, ExecSpec, MemoryPressure, Requires, Thermal, parse_window};
use crate::store::RunGate;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TicketCfgError {
    #[error("ticket {ticket} label fleet:{key}: {msg}")]
    Bad {
        ticket: String,
        key: String,
        msg: String,
    },
    #[error("ticket {ticket} label fleet:{key} is not allowed on a ticket; refused")]
    Refused { ticket: String, key: String },
    #[error(
        "ticket {ticket} label fleet:exec={to} would widen exec from {from} to {to}; refused (a ticket may only tighten exec)"
    )]
    WidenExec {
        ticket: String,
        from: String,
        to: String,
    },
    #[error(
        "ticket {ticket} label fleet:guards.secrets_allow entry {entry} is not inside the project secrets_allow; refused (a ticket may only narrow secrets)"
    )]
    WidenSecrets { ticket: String, entry: String },
    #[error("ticket {ticket} label fleet:exec={to}: {msg}")]
    ExecHost {
        ticket: String,
        to: String,
        msg: String,
    },
    #[error("bad --requires: {0}")]
    Flag(String),
}

impl From<TicketCfgError> for crate::Error {
    fn from(e: TicketCfgError) -> Self {
        crate::Error::Other(e.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct TicketLayer {
    pub exec: Option<ExecSpec>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub requires: Requires,
    pub secrets_allow: Option<Vec<String>>,
    pub block: BTreeMap<ExecLevel, Vec<String>>,
    pub warnings: Vec<String>,
    /// The ticket id the layer was read for.
    pub ticket: String,
    /// Key to raw value of every accepted `fleet:` label.
    pub labels: BTreeMap<String, String>,
}

fn list(v: &str) -> Vec<String> {
    v.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect()
}

fn pressure(s: &str) -> Option<MemoryPressure> {
    match s {
        "normal" => Some(MemoryPressure::Normal),
        "warn" => Some(MemoryPressure::Warn),
        "critical" => Some(MemoryPressure::Critical),
        _ => None,
    }
}

fn thermal(s: &str) -> Option<Thermal> {
    match s {
        "nominal" => Some(Thermal::Nominal),
        "fair" => Some(Thermal::Fair),
        "serious" => Some(Thermal::Serious),
        "critical" => Some(Thermal::Critical),
        _ => None,
    }
}

fn level(s: &str) -> Option<ExecLevel> {
    match s {
        "local" => Some(ExecLevel::Local),
        "remote" => Some(ExecLevel::Remote),
        "light" => Some(ExecLevel::Light),
        "ci" => Some(ExecLevel::Ci),
        _ => None,
    }
}

fn num(v: &str) -> Result<f64, String> {
    v.trim()
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n >= 0.0)
        .ok_or_else(|| format!("{v:?} is not a non-negative number"))
}

fn flag(v: &str) -> Result<bool, String> {
    match v.trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("{v:?} is not true or false")),
    }
}

/// Read the `fleet:` labels of a ticket into a layer. Other labels are ignored.
pub fn parse_labels(ticket: &str, labels: &[String]) -> Result<TicketLayer, TicketCfgError> {
    let mut l = TicketLayer {
        ticket: ticket.to_string(),
        ..Default::default()
    };
    for label in labels {
        let Some(rest) = label.strip_prefix("fleet:") else {
            continue;
        };
        let bad = |key: &str, msg: String| TicketCfgError::Bad {
            ticket: ticket.to_string(),
            key: key.to_string(),
            msg,
        };
        let Some((key, value)) = rest.split_once('=') else {
            return Err(bad(rest, "expected fleet:KEY=VALUE".into()));
        };
        let value = value.trim();
        let mut known = true;
        match key {
            "exec" => {
                l.exec = Some(value.parse::<ExecSpec>().map_err(|m| bad(key, m))?);
            }
            "runtime" => l.runtime = Some(value.to_string()),
            "persona" => l.persona = Some(value.to_string()),
            "model" => l.model = Some(value.to_string()),
            "effort" => l.effort = Some(value.to_string()),
            "guards.secrets_allow" => l.secrets_allow = Some(list(value)),
            "requires.max_workers" | "requires.hosts" | "requires.not_hosts" => {
                return Err(TicketCfgError::Refused {
                    ticket: ticket.to_string(),
                    key: key.to_string(),
                });
            }
            "requires.cpu_max_pct" => {
                l.requires.cpu_max_pct = Some(num(value).map_err(|m| bad(key, m))?)
            }
            "requires.min_free_gb" => {
                l.requires.min_free_gb = Some(num(value).map_err(|m| bad(key, m))?)
            }
            "requires.disk_min_gb" => {
                l.requires.disk_min_gb = Some(num(value).map_err(|m| bad(key, m))?)
            }
            "requires.swap_max_gb" => {
                l.requires.swap_max_gb = Some(num(value).map_err(|m| bad(key, m))?)
            }
            "requires.window" => {
                if parse_window(value).is_none() {
                    return Err(bad(
                        key,
                        format!("window {value:?} must look like HH:MM-HH:MM"),
                    ));
                }
                l.requires.window = Some(value.to_string());
            }
            "requires.memory_pressure_max" => {
                l.requires.memory_pressure_max = Some(pressure(value).ok_or_else(|| {
                    bad(key, format!("{value:?} is not normal, warn or critical"))
                })?);
            }
            "requires.thermal_max" => {
                l.requires.thermal_max = Some(thermal(value).ok_or_else(|| {
                    bad(
                        key,
                        format!("{value:?} is not nominal, fair, serious or critical"),
                    )
                })?);
            }
            "requires.on_ac" => l.requires.on_ac = Some(flag(value).map_err(|m| bad(key, m))?),
            "requires.network" => l.requires.network = Some(flag(value).map_err(|m| bad(key, m))?),
            k => {
                let blk = k
                    .strip_prefix("guards.exec.")
                    .and_then(|r| r.strip_suffix(".block"))
                    .and_then(level);
                match blk {
                    Some(lv) => l.block.entry(lv).or_default().extend(list(value)),
                    None => {
                        known = false;
                        l.warnings
                            .push(format!("ignored label fleet:{k} (unknown key)"));
                    }
                }
            }
        }
        if known {
            l.labels.insert(key.to_string(), value.to_string());
        }
    }
    Ok(l)
}

/// Parse the CLI `--requires` list (grammar: `cpu<N,mem>=NG,disk>=NG,swap<NG,window=A-B,
/// pressure<=L,thermal<=L,ac,network`).
pub fn parse_requires_flag(s: &str) -> Result<Requires, TicketCfgError> {
    let mut r = Requires::default();
    let err = |tok: &str, why: &str| TicketCfgError::Flag(format!("{tok:?}: {why}"));
    let gb = |tok: &str, v: &str| -> Result<f64, TicketCfgError> {
        let n = v
            .strip_suffix('G')
            .ok_or_else(|| err(tok, "units are G only, like 8G"))?;
        num(n).map_err(|m| err(tok, &m))
    };
    for tok in s.split(',').map(str::trim) {
        if tok.is_empty() {
            return Err(err(tok, "empty entry"));
        }
        if tok == "ac" {
            r.on_ac = Some(true);
        } else if tok == "network" {
            r.network = Some(true);
        } else if let Some(v) = tok.strip_prefix("cpu<") {
            r.cpu_max_pct = Some(num(v).map_err(|m| err(tok, &m))?);
        } else if let Some(v) = tok.strip_prefix("mem>=") {
            r.min_free_gb = Some(gb(tok, v)?);
        } else if let Some(v) = tok.strip_prefix("disk>=") {
            r.disk_min_gb = Some(gb(tok, v)?);
        } else if let Some(v) = tok.strip_prefix("swap<") {
            r.swap_max_gb = Some(gb(tok, v)?);
        } else if let Some(v) = tok.strip_prefix("window=") {
            if parse_window(v).is_none() {
                return Err(err(tok, "window must look like HH:MM-HH:MM"));
            }
            r.window = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("pressure<=") {
            r.memory_pressure_max =
                Some(pressure(v).ok_or_else(|| err(tok, "expected normal, warn or critical"))?);
        } else if let Some(v) = tok.strip_prefix("thermal<=") {
            r.thermal_max = Some(
                thermal(v)
                    .ok_or_else(|| err(tok, "expected nominal, fair, serious or critical"))?,
            );
        } else {
            return Err(err(tok, "unknown requirement"));
        }
    }
    Ok(r)
}

/// The ticket layer applied on top of the project config.
#[derive(Debug, Clone, PartialEq)]
pub struct Applied {
    pub exec: ExecLevel,
    pub exec_host: Option<String>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub guard_allow: Vec<String>,
    pub guard_block: BTreeMap<ExecLevel, Vec<String>>,
    pub gates: Vec<RunGate>,
    pub warnings: Vec<String>,
}

pub fn apply(
    cfg: &Config,
    project_exec: ExecLevel,
    layer: &TicketLayer,
    ticket: &str,
) -> Result<Applied, TicketCfgError> {
    let (exec, exec_host) = match &layer.exec {
        Some(spec) => {
            project_exec
                .tighten(spec.level)
                .map_err(|_| TicketCfgError::WidenExec {
                    ticket: ticket.to_string(),
                    from: project_exec.as_str().to_string(),
                    to: spec.to_string(),
                })?;
            // the same host checks as a CLI `--exec remote:<host>`
            let current_host = (cfg.exec.level == project_exec)
                .then_some(cfg.exec.host.as_deref())
                .flatten();
            crate::spawn::resolve_exec(
                cfg,
                "the project",
                project_exec,
                current_host,
                Some(&spec.to_string()),
            )
            .map_err(|e| TicketCfgError::ExecHost {
                ticket: ticket.to_string(),
                to: spec.to_string(),
                msg: e.to_string(),
            })?
        }
        None => {
            let host = (cfg.exec.level == project_exec)
                .then(|| cfg.exec.host.clone())
                .flatten();
            (project_exec, host)
        }
    };
    let guard_allow = match &layer.secrets_allow {
        Some(entries) => {
            for e in entries {
                if !cfg
                    .guards
                    .secrets_allow
                    .iter()
                    .any(|p| e.starts_with(p.as_str()))
                {
                    return Err(TicketCfgError::WidenSecrets {
                        ticket: ticket.to_string(),
                        entry: e.clone(),
                    });
                }
            }
            entries.clone()
        }
        None => cfg.guards.secrets_allow.clone(),
    };
    let mut guard_block: BTreeMap<ExecLevel, Vec<String>> = cfg
        .guards
        .exec
        .iter()
        .map(|(k, g)| (*k, g.block.clone()))
        .collect();
    for (lv, extra) in &layer.block {
        let v = guard_block.entry(*lv).or_default();
        for e in extra {
            if !v.contains(e) {
                v.push(e.clone());
            }
        }
    }
    let gates = if layer.requires == Requires::default() {
        Vec::new()
    } else {
        vec![RunGate {
            source: "ticket".into(),
            requires: layer.requires.clone(),
        }]
    };
    Ok(Applied {
        exec,
        exec_host,
        runtime: layer.runtime.clone(),
        persona: layer.persona.clone(),
        model: layer.model.clone(),
        effort: layer.effort.clone(),
        guard_allow,
        guard_block,
        gates,
        warnings: layer.warnings.clone(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainLine {
    pub layer: String,
    pub value: String,
    pub wins: bool,
    pub note: Option<String>,
}

/// Whether `ticket` sets `field` looser than `project` does (a looser value has no effect).
pub fn looser(field: &str, project: &Requires, ticket: &Requires) -> bool {
    fn gt<T: PartialOrd>(p: &Option<T>, t: &Option<T>) -> bool {
        matches!((p, t), (Some(p), Some(t)) if t > p)
    }
    fn lt<T: PartialOrd>(p: &Option<T>, t: &Option<T>) -> bool {
        matches!((p, t), (Some(p), Some(t)) if t < p)
    }
    let off = |p: Option<bool>, t: Option<bool>| p == Some(true) && t == Some(false);
    match field {
        "cpu_max_pct" => gt(&project.cpu_max_pct, &ticket.cpu_max_pct),
        "swap_max_gb" => gt(&project.swap_max_gb, &ticket.swap_max_gb),
        "min_free_gb" => lt(&project.min_free_gb, &ticket.min_free_gb),
        "disk_min_gb" => lt(&project.disk_min_gb, &ticket.disk_min_gb),
        "memory_pressure_max" => gt(&project.memory_pressure_max, &ticket.memory_pressure_max),
        "thermal_max" => gt(&project.thermal_max, &ticket.thermal_max),
        "on_ac" => off(project.on_ac, ticket.on_ac),
        "network" => off(project.network, ticket.network),
        _ => false,
    }
}

fn lookup<'a>(t: &'a toml::Table, key: &str) -> Option<&'a toml::Value> {
    let mut parts = key.split('.');
    let mut cur = t.get(parts.next()?)?;
    for p in parts {
        cur = cur.as_table()?.get(p)?;
    }
    Some(cur)
}

fn show(v: &toml::Value) -> String {
    match v {
        toml::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Where `key` is set, layer by layer, and which value wins. `cfg_table` holds the named
/// lower layers in order (`built-in`, `global (<path>)`, `project (<path>)`).
pub fn explain(
    cfg_table: &[(String, toml::Table)],
    layer: &TicketLayer,
    cli: &toml::Table,
    key: &str,
) -> Vec<ExplainLine> {
    // the labels runtime, persona, model and effort live under `defaults.` in config
    let alias = |k: &str| matches!(k, "runtime" | "persona" | "model" | "effort");
    let label_key = key
        .strip_prefix("defaults.")
        .filter(|k| alias(k))
        .unwrap_or(key);
    let cfg_key = if alias(label_key) {
        format!("defaults.{label_key}")
    } else {
        key.to_string()
    };
    let (key, cfg_key) = (label_key, cfg_key.as_str());
    let mut lines: Vec<ExplainLine> = Vec::new();
    for (name, t) in cfg_table {
        if let Some(v) = lookup(t, cfg_key) {
            lines.push(ExplainLine {
                layer: name.clone(),
                value: show(v),
                wins: false,
                note: None,
            });
        }
    }
    let field = key.strip_prefix("requires.");
    // the project's effective requires, to judge whether a ticket or CLI value is looser
    let mut project = toml::Table::new();
    for (_, t) in cfg_table {
        if let Some(r) = t.get("requires").and_then(|v| v.as_table()) {
            for (k, v) in r {
                project.insert(k.clone(), v.clone());
            }
        }
    }
    // config layers are validated when merged, so this only falls back for hand-built tables
    let project: Requires = toml::Value::Table(project).try_into().unwrap_or_default();
    let ticket_id = &layer.ticket;
    let mut extra: Vec<(String, String, Option<Requires>)> = Vec::new();
    if let Some(v) = layer.labels.get(key) {
        extra.push((
            format!("ticket {ticket_id} (label fleet:{key})"),
            v.clone(),
            field.map(|_| layer.requires.clone()),
        ));
    }
    if let Some(v) = lookup(cli, cfg_key) {
        let r = cli
            .get("requires")
            .cloned()
            .and_then(|v| v.try_into::<Requires>().ok());
        extra.push(("cli".into(), show(v), field.and(r)));
    }
    let base = lines.len();
    for (name, value, req) in extra {
        let is_looser = matches!((field, &req), (Some(f), Some(r)) if looser(f, &project, r));
        lines.push(ExplainLine {
            layer: name,
            value,
            wins: !is_looser,
            note: is_looser.then(|| "(no effect: project is stricter)".to_string()),
        });
    }
    if field.is_some() {
        // ticket and CLI requires are extra gates; the last project layer still binds
        if base > 0 {
            lines[base - 1].wins = true;
        }
    } else if let Some(last) = lines.iter().rposition(|l| l.wins) {
        for (i, l) in lines.iter_mut().enumerate() {
            l.wins = i == last;
        }
    } else if let Some(l) = lines.last_mut() {
        l.wins = true;
    }
    lines
}
