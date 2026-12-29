//! Layered configuration: embedded defaults < global < project (`.fleet.toml`) < personal
//! project file < flags. Tables merge deeply, arrays and scalars are replaced.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};

use crate::paths::{Paths, absolute_path};
use crate::project::Project;
use crate::{Error, Result};

const DEFAULT_TOML: &str = include_str!("../config/default.toml");

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecLevel {
    Local,
    Remote,
    Light,
    Ci,
}

impl ExecLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            ExecLevel::Local => "local",
            ExecLevel::Remote => "remote",
            ExecLevel::Light => "light",
            ExecLevel::Ci => "ci",
        }
    }

    fn rank(self) -> u8 {
        match self {
            ExecLevel::Local | ExecLevel::Remote => 0,
            ExecLevel::Light => 1,
            ExecLevel::Ci => 2,
        }
    }

    /// Exec levels only tighten: `Local == Remote < Light < Ci`. A looser request is an error.
    pub fn tighten(self, req: ExecLevel) -> Result<ExecLevel> {
        if req.rank() >= self.rank() {
            Ok(req)
        } else {
            Err(Error::Other(format!(
                "exec level {req:?} is looser than {self:?}; levels only tighten"
            )))
        }
    }
}

/// An exec request: a level plus the host for `remote:<name>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecSpec {
    pub level: ExecLevel,
    pub host: Option<String>,
}

impl std::str::FromStr for ExecSpec {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, String> {
        let plain = |level| Ok(ExecSpec { level, host: None });
        match s {
            "local" => plain(ExecLevel::Local),
            "light" => plain(ExecLevel::Light),
            "ci" => plain(ExecLevel::Ci),
            _ => match s.strip_prefix("remote:") {
                Some(h) if !h.is_empty() => Ok(ExecSpec {
                    level: ExecLevel::Remote,
                    host: Some(h.to_string()),
                }),
                _ => Err(format!(
                    "bad exec {s:?}: expected local, light, ci or remote:<host>"
                )),
            },
        }
    }
}

impl std::fmt::Display for ExecSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.host {
            Some(h) => write!(f, "remote:{h}"),
            None => f.write_str(self.level.as_str()),
        }
    }
}

impl<'de> Deserialize<'de> for ExecSpec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

fn default_root() -> String {
    "~/work".into()
}
fn default_slots() -> u32 {
    2
}
fn default_session() -> String {
    "fleet".into()
}
fn default_run_gb() -> f64 {
    4.0
}

fn default_tmp() -> String {
    "/tmp".into()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MachineMode {
    #[default]
    Standalone,
    Hub,
    Federated,
}

/// `[machine]`: what this machine is in a multi-machine fleet.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MachineCfg {
    pub name: Option<String>,
    pub mode: MachineMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HubRole {
    Coordinator,
    Worker,
}

/// `[hub]`: the link between the coordinator and its worker hosts.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HubCfg {
    pub role: Option<HubRole>,
    pub bind: Option<String>,
    pub port: u16,
    pub addr: Option<String>,
    /// Must be an `op://` reference.
    pub key_ref: Option<String>,
    /// Project globs a worker takes.
    pub accept: Vec<String>,
    pub root: Option<String>,
    #[serde(deserialize_with = "duration")]
    pub strand_after: Duration,
}

impl Default for HubCfg {
    fn default() -> Self {
        HubCfg {
            role: None,
            bind: None,
            port: 7493,
            addr: None,
            key_ref: None,
            accept: Vec::new(),
            root: None,
            strand_after: Duration::from_secs(30 * 60),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HostRole {
    /// Runs commands for local workers over Rex.
    #[default]
    Exec,
    /// Runs whole workers through its own fleetd.
    Worker,
}

/// A remote machine reachable through Rex.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostCfg {
    pub name: String,
    pub rex: String,
    #[serde(default = "default_root")]
    pub root: String,
    #[serde(default = "default_slots")]
    pub slots: u32,
    pub max_runs: Option<u32>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_session")]
    pub session: String,
    #[serde(default = "default_tmp")]
    pub tmp: String,
    /// Memory estimate per run placed on the host (GB), used until the next sample shows it.
    #[serde(default = "default_run_gb")]
    pub run_gb: f64,
    #[serde(default)]
    pub role: HostRole,
    /// Link key of a worker host, an `op://` reference.
    pub key_ref: Option<String>,
    /// Next link key during a rotation, an `op://` reference.
    pub key_ref_next: Option<String>,
    /// Full tailnet name of the host.
    pub tailnet: Option<String>,
    /// Project globs the host takes.
    #[serde(default)]
    pub accept: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivenessCfg {
    #[serde(deserialize_with = "duration")]
    pub stale_after: Duration,
    #[serde(deserialize_with = "duration")]
    pub tool_max: Duration,
    pub relaunch_max: u32,
    #[serde(deserialize_with = "duration")]
    pub relaunch_window: Duration,
    #[serde(deserialize_with = "duration")]
    pub limit_wait: Duration,
    /// Nudges sent to a quiet run before it is flagged stalled.
    #[serde(default = "default_max_nudges")]
    pub max_nudges: u32,
    /// How long a nudge may go unanswered before the next one.
    #[serde(default = "default_nudge_ignore", deserialize_with = "duration")]
    pub nudge_ignore: Duration,
    /// Longest a run may sit in a recognised wait command.
    #[serde(default = "default_wait_max", deserialize_with = "duration")]
    pub wait_max: Duration,
    /// Process-tree CPU percent above which a quiet run counts as busy.
    #[serde(default = "default_cpu_busy")]
    pub cpu_busy: f64,
    /// Regex of commands that are a legitimate wait.
    #[serde(default = "default_wait_re")]
    pub wait_re: String,
}

fn default_max_nudges() -> u32 {
    3
}
fn default_nudge_ignore() -> Duration {
    Duration::from_secs(30)
}
fn default_wait_max() -> Duration {
    Duration::from_secs(60 * 60)
}
fn default_cpu_busy() -> f64 {
    5.0
}
fn default_wait_re() -> String {
    r"gh (pr checks|run watch)|--watch|(^|[ /])sleep |(^|[ ;])(until|while) |tail -f|inotifywait"
        .into()
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PowerCfg {
    pub battery_warn_pct: f64,
    pub caffeinate: bool,
    /// Battery percent at or below which running work is stopped.
    #[serde(default = "default_battery_stop")]
    pub battery_stop_pct: f64,
    /// Battery percent at or above which stopped work resumes.
    #[serde(default = "default_battery_resume")]
    pub battery_resume_pct: f64,
    /// Refuse new spawns while on battery at or below the stop level.
    #[serde(default = "yes")]
    pub battery_no_spawn: bool,
    /// How long a `pmset` reading stays good.
    #[serde(default = "default_power_ttl", deserialize_with = "duration")]
    pub cache_ttl: Duration,
}

fn default_power_ttl() -> Duration {
    Duration::from_secs(30)
}

fn default_battery_stop() -> f64 {
    20.0
}
fn default_battery_resume() -> f64 {
    25.0
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpencodeCfg {
    /// Prompt rounds the driver runs before it gives up.
    #[serde(default = "default_oc_rounds")]
    pub rounds: u32,
    #[serde(default = "default_oc_backoff_start", deserialize_with = "duration")]
    pub backoff_start: Duration,
    #[serde(default = "default_oc_backoff_max", deserialize_with = "duration")]
    pub backoff_max: Duration,
    #[serde(default = "default_oc_retry_cap")]
    pub retry_cap: u32,
    /// How long the driver waits for the plugin to report in.
    #[serde(default = "default_oc_plugin_wait", deserialize_with = "duration")]
    pub plugin_wait: Duration,
    /// Empty means no default: a spawn then requires `--model`.
    #[serde(default)]
    pub default_model: String,
    /// Empty means `<state_dir>/opencode-kit`.
    #[serde(default)]
    pub kit_dir: String,
    #[serde(default = "default_oc_tools")]
    pub tools: Vec<String>,
    /// How long the seed db build may run before it is killed.
    #[serde(default = "default_oc_seed_timeout", deserialize_with = "duration")]
    pub seed_timeout: Duration,
}

fn default_oc_rounds() -> u32 {
    8
}
fn default_oc_backoff_start() -> Duration {
    Duration::from_secs(30)
}
fn default_oc_backoff_max() -> Duration {
    Duration::from_secs(600)
}
fn default_oc_retry_cap() -> u32 {
    6
}
fn default_oc_plugin_wait() -> Duration {
    Duration::from_secs(60)
}
fn default_oc_seed_timeout() -> Duration {
    Duration::from_secs(60)
}
fn default_oc_tools() -> Vec<String> {
    [
        "rg",
        "rtk",
        "sccache",
        "cargo-nextest",
        "uv",
        "aws",
        "terraform",
        "tofu",
        "rex",
        "ast-grep",
        "go",
        "op",
        "gh",
        "node",
        "bun",
    ]
    .map(String::from)
    .to_vec()
}

impl Default for OpencodeCfg {
    fn default() -> Self {
        OpencodeCfg {
            rounds: default_oc_rounds(),
            backoff_start: default_oc_backoff_start(),
            backoff_max: default_oc_backoff_max(),
            retry_cap: default_oc_retry_cap(),
            plugin_wait: default_oc_plugin_wait(),
            default_model: String::new(),
            kit_dir: String::new(),
            tools: default_oc_tools(),
            seed_timeout: default_oc_seed_timeout(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MisePrune {
    Weekly,
    Never,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JanitorCfg {
    pub free_gb_min: f64,
    #[serde(deserialize_with = "duration")]
    pub min_interval: Duration,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub extra_paths: Vec<String>,
    #[serde(deserialize_with = "duration")]
    pub keep_run_logs: Duration,
    pub mise_prune: MisePrune,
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
    /// End an idle worker in review, its session kept, while queued work waits for memory.
    pub park_idle_review: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Auto {
    Auto,
}

/// `max_workers`: a number or the word `auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MaxWorkers {
    Count(u32),
    Auto(Auto),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryPressure {
    Normal,
    Warn,
    Critical,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Thermal {
    Nominal,
    Fair,
    Serious,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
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
    pub hosts: Option<Vec<String>>,
    #[serde(default)]
    pub not_hosts: Vec<String>,
    pub on_ac: Option<bool>,
    pub network: Option<bool>,
}

/// Whether `req` lets a run use `host`. Entries match the host name or any of its tags.
pub fn host_allowed(req: &Requires, host: &HostCfg) -> std::result::Result<(), String> {
    let matches = |list: &[String]| {
        list.iter()
            .any(|e| *e == host.name || host.tags.iter().any(|t| t == e))
    };
    if matches(&req.not_hosts) {
        return Err(format!(
            "host {} is excluded by requires.not_hosts",
            host.name
        ));
    }
    if let Some(list) = &req.hosts
        && !matches(list)
    {
        return Err(format!("host {} is not in requires.hosts", host.name));
    }
    Ok(())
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
    /// Whether the runtime loads the `settings.json` hooks that send beats. Liveness does not
    /// flag a quiet run of a runtime without hooks as stalled.
    #[serde(default = "yes")]
    pub hooks: bool,
}

fn yes() -> bool {
    true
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TrackerBackend {
    Local,
    Github,
    Jira,
    Linear,
}

impl TrackerBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            TrackerBackend::Local => "local",
            TrackerBackend::Github => "github",
            TrackerBackend::Jira => "jira",
            TrackerBackend::Linear => "linear",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackerAuth {
    /// Empty or an `op://` reference.
    #[serde(default)]
    pub token: String,
    /// Empty, an `op://` reference or a plain address.
    #[serde(default)]
    pub email: String,
}

/// State names per adapter; empty means the adapter default.
#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackerStates {
    #[serde(default)]
    pub in_progress: String,
    #[serde(default)]
    pub review: String,
    #[serde(default)]
    pub done: String,
    #[serde(default)]
    pub cancelled: String,
}

fn default_tracker_dir() -> String {
    ".fleet/tickets".into()
}
fn default_prefix() -> String {
    "T".into()
}
fn default_ready_label() -> String {
    "fleet".into()
}
fn default_tracker_poll() -> Duration {
    Duration::from_secs(120)
}
fn default_write_retries() -> u32 {
    5
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackerCfg {
    pub backend: TrackerBackend,
    #[serde(default = "default_tracker_dir")]
    pub dir: String,
    #[serde(default = "default_prefix")]
    pub prefix: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub project_key: String,
    #[serde(default)]
    pub team: String,
    #[serde(default = "default_ready_label")]
    pub ready_label: String,
    #[serde(default = "default_tracker_poll", deserialize_with = "duration")]
    pub poll: Duration,
    #[serde(default = "default_write_retries")]
    pub write_retries: u32,
    #[serde(default)]
    pub auth: TrackerAuth,
    #[serde(default)]
    pub states: TrackerStates,
}

/// Which tracker a repo owner maps to (`[orgs."<org>"]`, key `*` is the fallback).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrgRule {
    pub backend: TrackerBackend,
    pub if_public: Option<TrackerBackend>,
    pub repo: Option<String>,
    pub team: Option<String>,
    pub base_url: Option<String>,
    pub project_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoStartCfg {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_auto_max")]
    pub max: u32,
    #[serde(default = "default_auto_every", deserialize_with = "duration")]
    pub every: Duration,
    #[serde(default = "default_retry_after", deserialize_with = "duration")]
    pub retry_after: Duration,
}

fn default_auto_max() -> u32 {
    2
}
fn default_auto_every() -> Duration {
    Duration::from_secs(300)
}
fn default_retry_after() -> Duration {
    Duration::from_secs(3600)
}

impl Default for AutoStartCfg {
    fn default() -> Self {
        AutoStartCfg {
            enabled: false,
            max: default_auto_max(),
            every: default_auto_every(),
            retry_after: default_retry_after(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoManageCfg {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_manage_after", deserialize_with = "duration")]
    pub after: Duration,
    #[serde(default = "default_manage_command")]
    pub command: Vec<String>,
    /// A manager counts as healthy only after it stayed attached this long.
    #[serde(
        default = "default_manage_healthy_after",
        deserialize_with = "duration"
    )]
    pub healthy_after: Duration,
    /// Automatic manager tabs per project and day.
    #[serde(default = "default_manage_max_per_day")]
    pub max_per_day: u32,
}

fn default_manage_healthy_after() -> Duration {
    Duration::from_secs(600)
}
fn default_manage_max_per_day() -> u32 {
    3
}

/// `[prune]`: archiving of closed runs.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PruneCfg {
    #[serde(default = "default_prune_days")]
    pub days: u32,
}

fn default_prune_days() -> u32 {
    14
}

impl Default for PruneCfg {
    fn default() -> Self {
        PruneCfg {
            days: default_prune_days(),
        }
    }
}

fn default_manage_after() -> Duration {
    Duration::from_secs(600)
}
fn default_manage_command() -> Vec<String> {
    [
        "claude",
        "--model",
        "opus",
        "--permission-mode",
        "bypassPermissions",
        "-n",
        "{project}-manager",
        "You are the fleet manager of this project. Load the fleet-manager skill and run its start of session.",
    ]
    .map(String::from)
    .to_vec()
}

impl Default for AutoManageCfg {
    fn default() -> Self {
        AutoManageCfg {
            enabled: false,
            after: default_manage_after(),
            command: default_manage_command(),
            healthy_after: default_manage_healthy_after(),
            max_per_day: default_manage_max_per_day(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NtfyWhen {
    Always,
    Away,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NtfyCfg {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ntfy_server")]
    pub server: String,
    /// Empty or an `op://` reference.
    #[serde(default)]
    pub topic: String,
    /// Empty or an `op://` reference.
    #[serde(default)]
    pub token: String,
    #[serde(default = "default_ntfy_when")]
    pub when: NtfyWhen,
    #[serde(default = "default_away_after", deserialize_with = "duration")]
    pub away_after: Duration,
    #[serde(default = "default_ntfy_events")]
    pub events: Vec<String>,
    #[serde(default = "default_max_per_hour")]
    pub max_per_hour: u32,
}

fn default_ntfy_server() -> String {
    "https://ntfy.sh".into()
}
fn default_ntfy_when() -> NtfyWhen {
    NtfyWhen::Always
}
fn default_away_after() -> Duration {
    Duration::from_secs(900)
}
fn default_ntfy_events() -> Vec<String> {
    vec!["NEEDS_OWNER".into(), "BLOCKED".into(), "review".into()]
}
fn default_max_per_hour() -> u32 {
    20
}

impl Default for NtfyCfg {
    fn default() -> Self {
        NtfyCfg {
            enabled: false,
            server: default_ntfy_server(),
            topic: String::new(),
            token: String::new(),
            when: default_ntfy_when(),
            away_after: default_away_after(),
            events: default_ntfy_events(),
            max_per_hour: default_max_per_hour(),
        }
    }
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

/// What the owner wants done with a PR comment from someone who is not trusted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrPolicy {
    Ask,
    Discuss,
    Ignore,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrCfg {
    pub approvals: u32,
    pub trusted: Vec<String>,
    pub others: PrPolicy,
    pub bots: BTreeMap<String, PrPolicy>,
    pub fix_max: u32,
}

impl Default for PrCfg {
    fn default() -> Self {
        PrCfg {
            approvals: 0,
            trusted: Vec::new(),
            others: PrPolicy::Ask,
            bots: BTreeMap::new(),
            fix_max: 3,
        }
    }
}

impl PrCfg {
    /// Policy for a bot login; a bot not listed is ignored.
    pub fn policy_for_bot(&self, login: &str) -> PrPolicy {
        self.bots.get(login).copied().unwrap_or(PrPolicy::Ignore)
    }
}

/// Tool lists of a persona.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PersonaTools {
    pub allow: Vec<String>,
    pub deny: Vec<String>,
}

/// `[persona.NAME.claude]` and `[persona.NAME.opencode]`: per-runtime overrides.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PersonaRuntimeCfg {
    pub model: Option<String>,
    pub prompt: Option<String>,
    /// Extra front matter keys.
    pub front: toml::Table,
    pub disable: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PersonaCfg {
    pub description: String,
    /// Prompt file name; `None` means `<name>.md`.
    pub prompt: Option<String>,
    pub tools: PersonaTools,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub claude: PersonaRuntimeCfg,
    pub opencode: PersonaRuntimeCfg,
}

/// `[personas]`: settings shared by every persona.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PersonasCfg {
    /// Rules file appended to every persona body.
    pub rules: String,
}

impl Default for PersonasCfg {
    fn default() -> Self {
        PersonasCfg {
            rules: "rules.md".into(),
        }
    }
}

/// `[accounts.NAME]`: one login of a runtime.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AccountCfg {
    pub runtime: String,
    /// Claude only; `None` is the default Claude home.
    pub config_dir: Option<String>,
    /// Claude only: the cswap account, a number or an email. Runs in the default Claude home.
    pub cswap: Option<String>,
    /// opencode only.
    pub integration: Option<String>,
    /// opencode only: credential id or label.
    pub credential: Option<String>,
    /// Lower goes first.
    pub priority: i64,
    /// Empty means every project.
    pub projects: Vec<String>,
    /// Tokens per local day; `None` is no cap.
    pub budget_daily: Option<u64>,
    /// Percent of a long usage window to keep back for interactive work: new workers are not
    /// picked onto the account once a long window has this much or less left. `0` is off.
    pub reserve: f64,
}

impl Default for AccountCfg {
    fn default() -> Self {
        AccountCfg {
            runtime: String::new(),
            config_dir: None,
            cswap: None,
            integration: None,
            credential: None,
            priority: 100,
            projects: Vec::new(),
            budget_daily: None,
            reserve: 0.0,
        }
    }
}

impl AccountCfg {
    /// The non-default Claude home of this account; `None` when it is the default one.
    pub fn claude_home(&self, paths: &Paths) -> Option<PathBuf> {
        let dir = self.config_dir.as_deref().filter(|d| !d.is_empty())?;
        let abs =
            |v: &Path| absolute_path(&v.to_string_lossy()).unwrap_or_else(|_| v.to_path_buf());
        let dir = abs(&expand_home(dir, &paths.home));
        (dir != abs(&paths.claude_home)).then_some(dir)
    }
}

/// `~` and `~/...` against `home`; anything else is returned as it is.
fn expand_home(dir: &str, home: &Path) -> PathBuf {
    if dir == "~" {
        return home.to_path_buf();
    }
    match dir.strip_prefix("~/") {
        Some(rest) => home.join(rest.trim_start_matches('/')),
        None => PathBuf::from(dir),
    }
}

/// `[cswap]`: the multi-account tool behind the accounts with `cswap` set.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CswapCfg {
    pub bin: String,
    /// Percent of a usage limit.
    pub threshold: f64,
}

impl Default for CswapCfg {
    fn default() -> Self {
        CswapCfg {
            bin: "cswap".into(),
            threshold: 90.0,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClaudeSwitch {
    #[default]
    Handoff,
    Resume,
}

/// `[switch]`: how a run moves to another account.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SwitchCfg {
    pub claude: ClaudeSwitch,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub capacity: CapacityCfg,
    #[serde(default)]
    pub requires: Requires,
    pub exec: ExecSpec,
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
    #[serde(default)]
    pub pr: PrCfg,
    #[serde(default)]
    pub orgs: BTreeMap<String, OrgRule>,
    #[serde(default)]
    pub auto_start: AutoStartCfg,
    #[serde(default)]
    pub auto_manage: AutoManageCfg,
    #[serde(default)]
    pub prune: PruneCfg,
    #[serde(default)]
    pub ntfy: NtfyCfg,
    #[serde(default)]
    pub hosts: Vec<HostCfg>,
    pub liveness: LivenessCfg,
    pub power: PowerCfg,
    #[serde(default)]
    pub opencode: OpencodeCfg,
    pub janitor: JanitorCfg,
    #[serde(default)]
    pub failover_chain: BTreeMap<String, Vec<String>>,
    pub weight: f64,
    #[serde(default)]
    pub persona: BTreeMap<String, PersonaCfg>,
    #[serde(default)]
    pub personas: PersonasCfg,
    #[serde(default)]
    pub accounts: BTreeMap<String, AccountCfg>,
    #[serde(default)]
    pub switch: SwitchCfg,
    #[serde(default)]
    pub cswap: CswapCfg,
    #[serde(default)]
    pub machine: MachineCfg,
    #[serde(default)]
    pub hub: HubCfg,
}

impl Config {
    pub fn machine_name(&self) -> String {
        self.machine.name.clone().unwrap_or_else(|| "local".into())
    }

    /// The side of the link this machine plays; `None` unless `machine.mode = "hub"`.
    pub fn link_role(&self) -> Option<HubRole> {
        match self.machine.mode {
            MachineMode::Hub => self.hub.role,
            _ => None,
        }
    }

    pub fn host(&self, name: &str) -> Option<&HostCfg> {
        self.hosts.iter().find(|h| h.name == name)
    }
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

/// `[janitor]`, `[[hosts]]`, `[orgs]`, `[power]`, `[accounts]`, `[persona]`, `[personas]`,
/// `[switch]`, `[cswap]`, `[machine]` and `[hub]` belong to the machine, not a project.
fn drop_global_only(t: &mut toml::Table, file: &str, warnings: &mut Vec<String>) {
    for (key, shown) in [
        ("janitor", "[janitor]"),
        ("hosts", "[[hosts]]"),
        ("orgs", "[orgs]"),
        ("power", "[power]"),
        ("accounts", "[accounts]"),
        ("persona", "[persona]"),
        ("personas", "[personas]"),
        ("switch", "[switch]"),
        ("cswap", "[cswap]"),
        ("machine", "[machine]"),
        ("hub", "[hub]"),
    ] {
        if t.remove(key).is_some() {
            warnings.push(format!("{file}: {shown} is global only; ignored"));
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
            (Some(mut t), other) => {
                if other.is_some() {
                    warnings.push(format!(
                        "both .fleet.toml and {personal_rel} exist for {}; .fleet.toml wins, {personal_rel} is ignored",
                        p.name
                    ));
                }
                let name = in_repo_path.display().to_string();
                drop_global_only(&mut t, &name, &mut warnings);
                layers.push((name, t));
            }
            (None, Some(mut t)) => {
                let name = personal_path.display().to_string();
                drop_global_only(&mut t, &name, &mut warnings);
                layers.push((name, t));
            }
            (None, None) => {}
        }
    }
    layers.push(("flags".into(), flags.clone()));

    for (name, layer) in layers {
        merge_into(&mut table, layer);
        let cfg = typed(&table, &name)?;
        validate(&cfg, paths).map_err(|e| Error::Other(format!("{name}: {e}")))?;
    }

    let merged = typed(&table, "merged")?;
    validate(&merged, paths)?;
    Ok((table, warnings))
}

/// `^[a-z0-9][a-z0-9_-]*$`
pub(crate) fn valid_account_name(name: &str) -> bool {
    let lower_or_digit = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    name.starts_with(lower_or_digit)
        && name
            .chars()
            .all(|c| lower_or_digit(c) || matches!(c, '_' | '-'))
}

/// The named config layers below the ticket, lowest first: `built-in`, `global (<path>)`,
/// `project (<path>)` and, when not empty, `flags`. Same files and precedence as
/// `merged_table`, but each layer stays separate (for `config show --explain`).
pub fn layers(
    paths: &Paths,
    project: Option<&Project>,
    flags: &toml::Table,
) -> Result<Vec<(String, toml::Table)>> {
    let builtin: toml::Table = DEFAULT_TOML
        .parse()
        .map_err(|e| Error::Other(format!("default.toml: {e}")))?;
    let mut out = vec![("built-in".to_string(), builtin)];
    let mut warnings = Vec::new();
    let global = paths.config_dir.join("config.toml");
    if let Some(t) = read_layer(&global)? {
        out.push((format!("global ({})", global.display()), t));
    }
    if let Some(p) = project {
        let in_repo_path = p.root.join(".fleet.toml");
        let personal_path = paths.config_dir.join(format!("projects/{}.toml", p.name));
        let (path, layer) = match read_layer(&in_repo_path)? {
            Some(t) => (in_repo_path, Some(t)),
            None => (personal_path.clone(), read_layer(&personal_path)?),
        };
        if let Some(mut t) = layer {
            let name = path.display().to_string();
            drop_global_only(&mut t, &name, &mut warnings);
            out.push((format!("project ({name})"), t));
        }
    }
    if !flags.is_empty() {
        out.push(("flags".into(), flags.clone()));
    }
    Ok(out)
}

fn validate(cfg: &Config, paths: &Paths) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    if let Some(tok) = &cfg.github.token
        && !tok.starts_with("op://")
    {
        return bad("github.token must be an op:// reference".into());
    }
    validate_m3(cfg)?;
    validate_m4(cfg)?;
    validate_m5a(cfg)?;
    validate_m5b(cfg, paths)?;
    validate_m6a(cfg)?;
    if let Some(w) = &cfg.requires.window
        && parse_window(w).is_none()
    {
        return bad(format!("requires.window {w:?} must look like HH:MM-HH:MM"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for h in &cfg.hosts {
        if !seen.insert(h.name.as_str()) {
            return bad(format!("duplicate [[hosts]] name {}", h.name));
        }
        if !h.run_gb.is_finite() || h.run_gb <= 0.0 {
            return bad(format!(
                "[[hosts]] {}: run_gb must be a finite number greater than 0",
                h.name
            ));
        }
    }
    if let Some(name) = &cfg.exec.host {
        let Some(host) = cfg.host(name) else {
            return bad(format!(
                "exec = \"remote:{name}\" but no [[hosts]] entry named {name}"
            ));
        };
        if let Err(e) = host_allowed(&cfg.requires, host) {
            return bad(format!("exec = \"remote:{name}\": {e}"));
        }
    }
    for (persona, chain) in &cfg.failover_chain {
        for (i, entry) in chain.iter().enumerate() {
            if chain[..i].contains(entry) {
                return bad(format!(
                    "failover_chain.{persona}: {entry:?} appears twice; a chain must not repeat an entry"
                ));
            }
            match entry.split_once(':') {
                Some((rt, model)) if !model.is_empty() && cfg.runtimes.contains_key(rt) => {}
                _ => {
                    return bad(format!(
                        "failover_chain.{persona}: {entry:?} must be runtime:model with a known runtime"
                    ));
                }
            }
        }
    }
    if cfg.weight.is_nan() || cfg.weight <= 0.0 {
        return bad("weight must be greater than 0".into());
    }
    Ok(())
}

pub fn validate_m5b(cfg: &Config, paths: &Paths) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    let lower_or_digit = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    for (name, p) in &cfg.persona {
        // ^[a-z][a-z0-9-]*$
        if !(name.starts_with(|c: char| c.is_ascii_lowercase())
            && name.chars().all(|c| lower_or_digit(c) || c == '-'))
        {
            return bad(format!(
                "persona.{name}: a name must match ^[a-z][a-z0-9-]*$"
            ));
        }
        if p.description.trim().is_empty() {
            return bad(format!("persona.{name}: description is required"));
        }
    }
    if !cfg.persona.is_empty() {
        for (key, name) in [
            ("defaults.persona", &cfg.defaults.persona),
            ("review.persona", &cfg.review.persona),
        ] {
            if !cfg.persona.contains_key(name) {
                return bad(format!("{key} {name:?} has no [persona.{name}]"));
            }
        }
    }
    let mut homes = BTreeMap::new();
    let mut selectors = BTreeMap::new();
    for (name, a) in &cfg.accounts {
        if !valid_account_name(name) {
            return bad(format!(
                "accounts.{name}: a name must match ^[a-z0-9][a-z0-9_-]*$"
            ));
        }
        if !(0.0..=100.0).contains(&a.reserve) {
            return bad(format!(
                "accounts.{name}: reserve must be between 0 and 100"
            ));
        }
        let set = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.is_empty());
        if let Some(selector) = &a.cswap {
            if a.runtime != "claude" {
                return bad(format!("accounts.{name}: cswap is for claude accounts"));
            }
            if a.config_dir.is_some() {
                return bad(format!(
                    "accounts.{name}: cswap and config_dir are exclusive"
                ));
            }
            if selector.is_empty() {
                return bad(format!("accounts.{name}: cswap is empty"));
            }
            if let Some(other) = selectors.insert(selector, name) {
                return bad(format!(
                    "accounts.{other} and accounts.{name} use the same cswap account"
                ));
            }
        }
        match a.runtime.as_str() {
            "claude" => {
                if a.integration.is_some() || a.credential.is_some() {
                    return bad(format!(
                        "accounts.{name}: integration and credential are for opencode accounts"
                    ));
                }
                if let Some(dir) = &a.config_dir
                    && !expand_home(dir, &paths.home).is_absolute()
                {
                    return bad(format!(
                        "accounts.{name}: config_dir {dir:?} must be absolute or start with ~/"
                    ));
                }
                // cswap accounts all run in the default home; their selectors tell them apart
                if a.cswap.is_none() {
                    let home = match a.claude_home(paths) {
                        Some(h) => h,
                        None => absolute_path(&paths.claude_home.to_string_lossy())?,
                    };
                    if let Some(other) = homes.insert(home, name) {
                        return bad(format!(
                            "accounts.{other} and accounts.{name} use the same config_dir"
                        ));
                    }
                }
            }
            "opencode" => {
                if !set(&a.integration) || !set(&a.credential) {
                    return bad(format!(
                        "accounts.{name}: an opencode account needs integration and credential"
                    ));
                }
                if a.config_dir.is_some() {
                    return bad(format!(
                        "accounts.{name}: config_dir is for claude accounts"
                    ));
                }
            }
            _ => {
                return bad(format!(
                    "accounts.{name}: runtime must be \"claude\" or \"opencode\""
                ));
            }
        }
    }
    Ok(())
}

/// Hub mode. No message carries a `key_ref` value.
fn validate_m6a(cfg: &Config) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    if cfg.machine.mode == MachineMode::Federated {
        return bad("machine.mode: federated is not available yet".into());
    }
    let mut refs = vec![("hub.key_ref".to_string(), &cfg.hub.key_ref)];
    let mut globs = vec![("hub.accept".to_string(), &cfg.hub.accept)];
    for h in &cfg.hosts {
        refs.push((format!("hosts.{}.key_ref", h.name), &h.key_ref));
        refs.push((format!("hosts.{}.key_ref_next", h.name), &h.key_ref_next));
        globs.push((format!("hosts.{}.accept", h.name), &h.accept));
        if let Some(t) = &h.tailnet
            && !full_tailnet_name(t)
        {
            return bad(format!(
                "hosts.{}.tailnet {t:?} must be the full tailnet name, like vm.example.ts.net",
                h.name
            ));
        }
    }
    for (key, v) in refs {
        if v.as_deref().is_some_and(|v| !v.starts_with("op://")) {
            return bad(format!("{key} must be an op:// reference"));
        }
    }
    for (key, list) in globs {
        for g in list {
            if let Err(e) = globset::Glob::new(g) {
                return bad(format!("{key}: bad glob {g:?}: {}", e.kind()));
            }
        }
    }
    if cfg.machine.mode != MachineMode::Hub {
        return Ok(());
    }
    let Some(role) = cfg.hub.role else {
        return bad("hub.role is required when machine.mode is hub".into());
    };
    let Some(name) = &cfg.machine.name else {
        return bad("machine.name is required when machine.mode is hub".into());
    };
    const NAME_RULE: &str = "a name must match ^[a-z0-9][a-z0-9-]{0,62}$ and not be \"local\"";
    if !link_host_name(name) {
        return bad(format!("machine.name {name:?}: {NAME_RULE}"));
    }
    let workers = || cfg.hosts.iter().filter(|h| h.role == HostRole::Worker);
    if let Some(h) = workers().find(|h| !link_host_name(&h.name)) {
        return bad(format!("hosts.{:?}: {NAME_RULE}", h.name));
    }
    if workers().any(|h| &h.name == name) {
        return bad(format!(
            "hosts.{name}: a worker host must not use the name in machine.name"
        ));
    }
    match role {
        HubRole::Worker => {
            for (key, v) in [
                ("hub.addr", &cfg.hub.addr),
                ("hub.key_ref", &cfg.hub.key_ref),
            ] {
                if v.is_none() {
                    return bad(format!("{key} is required for hub.role worker"));
                }
            }
        }
        HubRole::Coordinator => {
            for h in workers() {
                for (key, v) in [("key_ref", &h.key_ref), ("tailnet", &h.tailnet)] {
                    if v.is_none() {
                        return bad(format!(
                            "hosts.{}.{key} is required for a worker host",
                            h.name
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// `^[a-z0-9][a-z0-9-]{0,62}$`, and not `local`, which means this machine.
pub(crate) fn link_host_name(name: &str) -> bool {
    let lower_or_digit = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    name != "local"
        && name.len() <= 63
        && name.starts_with(lower_or_digit)
        && name.chars().all(|c| lower_or_digit(c) || c == '-')
}

/// Two or more DNS labels, one trailing dot allowed; not a short name or an address.
fn full_tailnet_name(name: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name);
    let labels: Vec<&str> = name.split('.').collect();
    labels.len() > 1
        && labels
            .iter()
            .all(|l| !l.is_empty() && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
        && !labels
            .last()
            .is_some_and(|l| l.chars().all(|c| c.is_ascii_digit()))
}

fn validate_m5a(cfg: &Config) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    let login = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    let team = |s: &str| {
        let Some((org, name)) = s.strip_prefix('@').and_then(|r| r.split_once('/')) else {
            return false;
        };
        login(org)
            && !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    for t in &cfg.pr.trusted {
        if !(login(t) || team(t)) {
            return bad(format!(
                "pr.trusted entry {t:?} must be a GitHub login or @org/team"
            ));
        }
    }
    for k in cfg.pr.bots.keys() {
        if !k.ends_with("[bot]") {
            return bad(format!("pr.bots key {k:?} must end with [bot]"));
        }
    }
    Ok(())
}

fn validate_m4(cfg: &Config) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    let p = &cfg.power;
    if p.battery_resume_pct.is_nan()
        || p.battery_stop_pct.is_nan()
        || p.battery_resume_pct <= p.battery_stop_pct
    {
        return bad("power.battery_resume_pct must be greater than power.battery_stop_pct".into());
    }
    if let Err(e) = regex::Regex::new(&cfg.liveness.wait_re) {
        return bad(format!("liveness.wait_re is not a valid regex: {e}"));
    }
    Ok(())
}

fn validate_m3(cfg: &Config) -> Result<()> {
    let bad = |m: String| Err(Error::Other(format!("config: {m}")));
    let op_ref = |v: &str| v.is_empty() || v.starts_with("op://");
    let t = &cfg.tracker;
    if !op_ref(&t.auth.token) {
        return bad("tracker.auth.token must be an op:// reference".into());
    }
    let e = &t.auth.email;
    if !(e.is_empty() || e.starts_with("op://") || plain_address(e)) {
        return bad("tracker.auth.email must be an op:// reference or an email address".into());
    }
    if !op_ref(&cfg.ntfy.topic) {
        return bad("ntfy.topic must be an op:// reference".into());
    }
    if !op_ref(&cfg.ntfy.token) {
        return bad("ntfy.token must be an op:// reference".into());
    }
    if cfg.ntfy.enabled && cfg.ntfy.topic.is_empty() {
        return bad("ntfy.enabled needs ntfy.topic".into());
    }
    match t.backend {
        TrackerBackend::Jira => {
            for (key, v) in [
                ("tracker.base_url", &t.base_url),
                ("tracker.project_key", &t.project_key),
                ("tracker.auth.token", &t.auth.token),
                ("tracker.auth.email", &t.auth.email),
            ] {
                if v.is_empty() {
                    return bad(format!("{key} is required for backend jira"));
                }
            }
        }
        TrackerBackend::Linear => {
            for (key, v) in [
                ("tracker.team", &t.team),
                ("tracker.auth.token", &t.auth.token),
            ] {
                if v.is_empty() {
                    return bad(format!("{key} is required for backend linear"));
                }
            }
        }
        TrackerBackend::Local | TrackerBackend::Github => {}
    }
    Ok(())
}

fn plain_address(e: &str) -> bool {
    match e.split_once('@') {
        Some((l, d)) => {
            !l.is_empty()
                && d.contains('.')
                && !e.chars().any(|c| c.is_whitespace())
                && !d.contains('@')
        }
        None => false,
    }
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
