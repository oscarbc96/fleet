//! Layered configuration: embedded defaults < global < project (`.fleet.toml`) < personal
//! project file < flags. Tables merge deeply, arrays and scalars are replaced.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};

use crate::paths::Paths;
use crate::project::Project;
use crate::{Error, Result};

const DEFAULT_TOML: &str = include_str!("../config/default.toml");

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecLevel {
    Local,
    Light,
    Ci,
}

impl ExecLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            ExecLevel::Local => "local",
            ExecLevel::Light => "light",
            ExecLevel::Ci => "ci",
        }
    }

    /// Exec levels only tighten: `Local < Light < Ci`. A looser request is an error.
    pub fn tighten(self, req: ExecLevel) -> Result<ExecLevel> {
        if req >= self {
            Ok(req)
        } else {
            Err(Error::Other(format!(
                "exec level {req:?} is looser than {self:?}; levels only tighten"
            )))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnLimit {
    Wait,
    Failover,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverStep {
    Account,
    Model,
    Runtime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Merge {
    Never,
    OnGreen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NotifyBackend {
    Rex,
    Osascript,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityCfg {
    pub reserve_gb: f64,
    pub per_worker_gb: f64,
    pub light_worker_gb: f64,
    pub max_load_ratio: f64,
    pub min_disk_gb: f64,
    pub hard_max: u32,
    pub light_min_free_gb: f64,
    pub light_max: u32,
    pub recent_spawn_secs: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Auto {
    Auto,
}

/// `max_workers`: a number or the word `auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum MaxWorkers {
    Count(u32),
    Auto(Auto),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryPressure {
    Normal,
    Warn,
    Critical,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Thermal {
    Nominal,
    Fair,
    Serious,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Requires {
    pub max_workers: Option<MaxWorkers>,
    pub memory_pressure_max: Option<MemoryPressure>,
    pub thermal_max: Option<Thermal>,
    pub cpu_max_pct: Option<f64>,
    pub min_free_gb: Option<f64>,
    pub disk_min_gb: Option<f64>,
    pub swap_max_gb: Option<f64>,
    pub window: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewCfg {
    pub auto: bool,
    pub persona: String,
    pub runtime: String,
    pub model: String,
    pub exec: ExecLevel,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCfg {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub model_flag: Option<String>,
    pub effort_flag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpawnDefaults {
    pub runtime: String,
    pub persona: String,
    pub model: Option<String>,
    pub effort: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecGuard {
    #[serde(default)]
    pub block: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuardsCfg {
    #[serde(default)]
    pub secrets_allow: Vec<String>,
    #[serde(default)]
    pub exec: BTreeMap<ExecLevel, ExecGuard>,
}

fn duration<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Duration, D::Error> {
    let s = String::deserialize(d)?;
    let d = parse_duration(&s).map_err(serde::de::Error::custom)?;
    if d.is_zero() {
        // a zero timer would panic tokio::time::interval or poll in a hot loop
        return Err(serde::de::Error::custom(format!(
            "duration {s:?} must be greater than zero"
        )));
    }
    Ok(d)
}

/// Parse `500ms`, `5s`, `10m`, `2h`, `1d`.
pub fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("duration {s:?} needs a unit"))?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().map_err(|_| format!("bad duration {s:?}"))?;
    match unit {
        "ms" => Ok(Duration::from_millis(n)),
        "s" => Ok(Duration::from_secs(n)),
        "m" => Ok(Duration::from_secs(n * 60)),
        "h" => Ok(Duration::from_secs(n * 3600)),
        "d" => Ok(Duration::from_secs(n * 86400)),
        _ => Err(format!("bad duration unit in {s:?}")),
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Timers {
    #[serde(deserialize_with = "duration")]
    pub tick: Duration,
    #[serde(deserialize_with = "duration")]
    pub spool_replay: Duration,
    #[serde(deserialize_with = "duration")]
    pub idle_every: Duration,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotifyCfg {
    pub macos: bool,
    pub backend: NotifyBackend,
}

/// Free-form template overrides (name to text).
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(transparent)]
pub struct Templates(pub BTreeMap<String, String>);

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackerCfg {
    pub backend: String,
    pub dir: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChecksCfg {
    pub enabled: bool,
    #[serde(deserialize_with = "duration")]
    pub poll: Duration,
    pub ignore: Vec<String>,
    pub log_lines: usize,
    pub rerun: u32,
    pub fix_max: u32,
    pub rereview_lines: u32,
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubCfg {
    /// Must be an `op://` reference.
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub capacity: CapacityCfg,
    #[serde(default)]
    pub requires: Requires,
    pub exec: ExecLevel,
    pub review: ReviewCfg,
    #[serde(default)]
    pub runtimes: BTreeMap<String, RuntimeCfg>,
    pub defaults: SpawnDefaults,
    pub guards: GuardsCfg,
    pub timers: Timers,
    pub notifications: NotifyCfg,
    #[serde(default)]
    pub templates: Templates,
    pub tracker: TrackerCfg,
    pub rex_session: Option<String>,
    pub on_limit: OnLimit,
    /// Parsed only; used in M2.
    pub failover: Vec<FailoverStep>,
    pub checks: ChecksCfg,
    pub merge: Merge,
    #[serde(default)]
    pub github: GithubCfg,
}

fn merge_into(base: &mut toml::Table, over: toml::Table) {
    for (k, v) in over {
        match (base.get_mut(&k), v) {
            (Some(toml::Value::Table(b)), toml::Value::Table(o)) => merge_into(b, o),
            (_, v) => {
                base.insert(k, v);
            }
        }
    }
}

fn read_layer(path: &Path) -> Result<Option<toml::Table>> {
    match std::fs::read_to_string(path) {
        Ok(s) => s
            .parse::<toml::Table>()
            .map(Some)
            .map_err(|e| Error::Other(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Io {
            path: path.to_path_buf(),
            source: e,
        }),
    }
}

/// Expand `@light` entries in exec guard lists with the light list.
fn expand_guards(cfg: &mut Config) {
    let light = cfg
        .guards
        .exec
        .get(&ExecLevel::Light)
        .map(|g| g.block.clone())
        .unwrap_or_default();
    for guard in cfg.guards.exec.values_mut() {
        if guard.block.iter().any(|b| b == "@light") {
            let mut out = Vec::new();
            for b in std::mem::take(&mut guard.block) {
                if b == "@light" {
                    for l in &light {
                        if !out.contains(l) {
                            out.push(l.clone());
                        }
                    }
                } else if !out.contains(&b) {
                    out.push(b);
                }
            }
            guard.block = out;
        }
    }
}

fn typed(table: &toml::Table, layer: &str) -> Result<Config> {
    table
        .clone()
        .try_into()
        .map_err(|e| Error::Other(format!("config layer {layer}: {e}")))
}

/// Merge all layers into one validated table. Returns the table and warnings.
/// Each layer is validated as it is merged, so errors name the file that caused them.
pub fn merged_table(
    paths: &Paths,
    project: Option<&Project>,
    flags: &toml::Table,
) -> Result<(toml::Table, Vec<String>)> {
    let mut warnings = Vec::new();
    let mut table: toml::Table = DEFAULT_TOML
        .parse()
        .map_err(|e| Error::Other(format!("default.toml: {e}")))?;
    typed(&table, "default.toml")?;

    let mut layers: Vec<(String, toml::Table)> = Vec::new();
    let global = paths.config_dir.join("config.toml");
    if let Some(t) = read_layer(&global)? {
        layers.push((global.display().to_string(), t));
    }
    if let Some(p) = project {
        let in_repo_path = p.root.join(".fleet.toml");
        let personal_rel = format!("projects/{}.toml", p.name);
        let personal_path = paths.config_dir.join(&personal_rel);
        let in_repo = read_layer(&in_repo_path)?;
        let personal = read_layer(&personal_path)?;
        match (in_repo, personal) {
            (Some(t), other) => {
                if other.is_some() {
                    warnings.push(format!(
                        "both .fleet.toml and {personal_rel} exist for {}; .fleet.toml wins, {personal_rel} is ignored",
                        p.name
                    ));
                }
                layers.push((in_repo_path.display().to_string(), t));
            }
            (None, Some(t)) => layers.push((personal_path.display().to_string(), t)),
            (None, None) => {}
        }
    }
    layers.push(("flags".into(), flags.clone()));

    for (name, layer) in layers {
        merge_into(&mut table, layer);
        typed(&table, &name)?;
    }

    let merged = typed(&table, "merged")?;
    check_token(&merged)?;
    Ok((table, warnings))
}

fn check_token(cfg: &Config) -> Result<()> {
    if let Some(tok) = &cfg.github.token
        && !tok.starts_with("op://")
    {
        return Err(Error::Other(
            "config: github.token must be an op:// reference".into(),
        ));
    }
    if let Some(w) = &cfg.requires.window
        && parse_window(w).is_none()
    {
        return Err(Error::Other(format!(
            "config: requires.window {w:?} must look like HH:MM-HH:MM"
        )));
    }
    Ok(())
}

/// Load the merged configuration. Returns the config and warnings.
pub fn load(
    paths: &Paths,
    project: Option<&Project>,
    flags: &toml::Table,
) -> Result<(Config, Vec<String>)> {
    let (table, warnings) = merged_table(paths, project, flags)?;
    let mut cfg = typed(&table, "merged")?;
    expand_guards(&mut cfg);
    Ok((cfg, warnings))
}

/// Parse a `HH:MM-HH:MM` window into minutes since midnight `(start, end)`.
pub fn parse_window(w: &str) -> Option<(u32, u32)> {
    let (a, b) = w.split_once('-')?;
    let hm = |t: &str| -> Option<u32> {
        let (h, m) = t.trim().split_once(':')?;
        let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
        (h < 24 && m < 60).then_some(h * 60 + m)
    };
    Some((hm(a)?, hm(b)?))
}

/// The compiled-in default configuration (guard lists expanded). Used where no layers are available.
pub fn embedded_default() -> Result<Config> {
    let table: toml::Table = DEFAULT_TOML
        .parse()
        .map_err(|e| Error::Other(format!("default.toml: {e}")))?;
    let mut cfg = typed(&table, "default.toml")?;
    expand_guards(&mut cfg);
    Ok(cfg)
}

/// Validate the layers without using the result; returns warnings.
pub fn check(paths: &Paths, project: Option<&Project>, flags: &toml::Table) -> Result<Vec<String>> {
    load(paths, project, flags).map(|(_, w)| w)
}
