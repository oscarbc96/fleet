//! `fleet doctor`: the environment checks. Every external lookup goes through the `env`
//! closure (PATH, `FLEET_OP_BIN`, `REX_BLOCK`), so tests inject fakes.

use std::io::{ErrorKind, Read};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crate::config::Config;
use crate::paths::Paths;
use crate::persona::{self, Runtime};
use crate::rpc::client::Client;
use crate::store::turso::TursoStore;
use crate::store::{ProjectRow, Store};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Ok,
    Warn,
    Miss,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub status: Status,
    pub name: String,
    pub detail: String,
}

impl std::fmt::Display for Check {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tag = match self.status {
            Status::Ok => "ok  ",
            Status::Warn => "warn",
            Status::Miss => "MISS",
        };
        write!(f, "{tag} {} {}", self.name, self.detail)
    }
}

/// Whether any check is a `MISS` (the doctor exits 1).
pub fn any_miss(checks: &[Check]) -> bool {
    checks.iter().any(|c| c.status == Status::Miss)
}

fn mk(status: Status, name: &str, detail: impl Into<String>) -> Check {
    Check {
        status,
        name: name.into(),
        detail: detail.into(),
    }
}

fn is_exec(p: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(p).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

/// `name` as a path (when it has a slash) or found on PATH.
pub(crate) fn find_bin(name: &Path, env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if name.components().count() > 1 {
        return is_exec(name).then(|| name.to_path_buf());
    }
    let path = env("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(name))
        .find(|p| is_exec(p))
}

/// Run `bin args` with PATH from `env`, stdin closed; `None` on spawn failure or after 8 s.
/// A child the command leaves behind may hold stdout open: reading stops at the same 8 s.
pub(crate) fn run(
    bin: &Path,
    args: &[&str],
    env: &dyn Fn(&str) -> Option<String>,
) -> Option<(bool, String)> {
    run_within(bin, args, env, Duration::from_secs(8))
}

/// [`run`] with its own time limit.
fn run_within(
    bin: &Path,
    args: &[&str],
    env: &dyn Fn(&str) -> Option<String>,
    limit: Duration,
) -> Option<(bool, String)> {
    // Spawn a path, never a bare name: with a bare name and a set PATH std uses fork+exec and
    // waits on a status pipe. On macOS a command spawned in parallel can inherit that pipe, so
    // spawn() blocks until that other command exits, before our deadline starts. A path lets
    // std use posix_spawn.
    let bin = find_bin(bin, env)?;
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(p) = env("PATH") {
        cmd.env("PATH", p);
    }
    let mut child = cmd.spawn().ok()?;
    let deadline = Instant::now() + limit;
    let (status, out) = wait_reading(&mut child, Some(deadline)).ok()?;
    let out = String::from_utf8(out).unwrap_or_default();
    Some((status.success(), out.trim().to_string()))
}

/// Waits for `child` while reading its piped stdout. A child still running at the deadline is
/// killed and the result is `TimedOut`. A helper it leaves behind may hold stdout open: reading
/// stops at the deadline too, and what arrived is returned.
pub(crate) fn wait_reading(
    child: &mut Child,
    deadline: Option<Instant>,
) -> std::io::Result<(ExitStatus, Vec<u8>)> {
    let mut pipe = child.stdout.take().ok_or(ErrorKind::BrokenPipe)?;
    // SAFETY: fcntl on a descriptor that `pipe` owns and keeps open
    let nonblocking = unsafe {
        let flags = libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL);
        flags >= 0 && libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0
    };
    let (mut out, mut chunk) = (Vec::new(), [0; 4096]);
    let (mut status, mut eof) = (None, !nonblocking);
    loop {
        if status.is_none() {
            status = child.try_wait()?;
        }
        let mut more = false;
        if !eof {
            match pipe.read(&mut chunk) {
                Ok(0) => eof = true,
                Ok(n) => {
                    out.extend_from_slice(&chunk[..n]);
                    more = true;
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(_) => eof = true,
            }
        }
        let late = deadline.is_some_and(|d| Instant::now() >= d);
        match status {
            Some(st) if eof || late => return Ok((st, out)),
            None if late => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(ErrorKind::TimedOut.into());
            }
            _ if !more => std::thread::sleep(Duration::from_millis(10)),
            _ => {}
        }
    }
}

fn cfg_uses_opencode(cfg: &Config) -> bool {
    let oc = |rt: &str| rt == "opencode";
    oc(&cfg.defaults.runtime)
        || oc(&cfg.review.runtime)
        || cfg
            .failover_chain
            .values()
            .flatten()
            .any(|e| e.split_once(':').is_some_and(|(rt, _)| oc(rt)))
}

/// The global config or the merged config of any registered project (its `.fleet.toml` and
/// personal layer) selects the opencode runtime.
fn uses_opencode(global: &Config, projects: &[(String, Config)]) -> bool {
    cfg_uses_opencode(global) || projects.iter().any(|(_, c)| cfg_uses_opencode(c))
}

fn rt() -> Option<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()
}

/// One warning per project whose merged `guards.secrets_allow` is empty: fleet denies every
/// `op://` reference for it.
pub fn secrets_allow_checks(projects: &[(String, Config)]) -> Vec<Check> {
    projects
        .iter()
        .filter(|(_, c)| c.guards.secrets_allow.iter().all(|p| p.trim().is_empty()))
        .map(|(p, _)| {
            mk(
                Status::Warn,
                "secrets_allow",
                format!(
                    "project {p}: secrets_allow is empty, every op:// reference is denied; set [guards] secrets_allow = [\"op://\"] to allow all, or narrower prefixes such as \"op://Dev/{p}\""
                ),
            )
        })
        .collect()
}

/// The registered projects with their merged config.
fn registered_configs(paths: &Paths, rows: Vec<ProjectRow>) -> Vec<(String, Config)> {
    rows.into_iter()
        .filter_map(|row| {
            let project = crate::project::Project {
                name: row.name.clone(),
                root: row.root,
            };
            let (cfg, _) = crate::config::load(paths, Some(&project), &toml::Table::new()).ok()?;
            Some((row.name, cfg))
        })
        .collect()
}

fn unreadable(paths: &Paths, e: impl std::fmt::Display) -> Check {
    mk(
        Status::Warn,
        "store",
        format!("cannot read {}: {e}", paths.db_path.display()),
    )
}

/// One warning per worker host whose fleet differs from this one.
async fn version_checks(cfg: &Config, store: &TursoStore) -> Vec<Check> {
    let mine = env!("CARGO_PKG_VERSION");
    let rows = store.list_hosts().await.unwrap_or_default();
    cfg.hosts
        .iter()
        .filter(|h| h.role == crate::config::HostRole::Worker)
        .filter_map(|h| {
            let theirs = rows.iter().find(|r| r.name == h.name)?.version.as_deref()?;
            (theirs != mine).then(|| {
                // the version is the host's own claim
                let theirs: String = theirs
                    .chars()
                    .filter(|c| !c.is_control())
                    .take(40)
                    .collect();
                mk(
                    Status::Warn,
                    "host-version",
                    format!(
                        "{} runs fleet {theirs}, this is {mine}: fleet hosts upgrade {}",
                        h.name, h.name
                    ),
                )
            })
        })
        .collect()
}

/// The database opened read-only with its registered projects. No store when there is no db
/// yet; the warning when it cannot be opened or read.
async fn open_store(paths: &Paths) -> (Option<TursoStore>, Vec<ProjectRow>, Option<Check>) {
    if !paths.db_path.is_file() {
        return (None, Vec::new(), None);
    }
    match TursoStore::open_read_only(&paths.db_path).await {
        Ok(s) => match s.list_projects().await {
            Ok(rows) => (Some(s), rows, None),
            Err(e) => (None, Vec::new(), Some(unreadable(paths, e))),
        },
        Err(e) => (None, Vec::new(), Some(unreadable(paths, e))),
    }
}

/// One `ok` line when every persona file is current, else one warning per file.
pub fn persona_checks(cfg: &Config, paths: &Paths) -> Vec<Check> {
    let warn = |detail: String| mk(Status::Warn, "personas", detail);
    let mut out = Vec::new();
    let several_homes = claude_homes(cfg, paths).len() > 1;
    for (runtime, dir) in persona::targets(cfg, paths) {
        for (name, p) in &cfg.persona {
            let disabled = match runtime {
                Runtime::Claude => p.claude.disable,
                Runtime::Opencode => p.opencode.disable,
            };
            if disabled {
                continue;
            }
            let label = match dir.parent() {
                Some(home) if several_homes && runtime == Runtime::Claude => {
                    format!("persona {name} (claude, {})", home.display())
                }
                _ => format!("persona {name} ({})", runtime.as_str()),
            };
            let expected = match persona::render(cfg, paths, name, runtime) {
                Ok(t) => t,
                Err(e) => {
                    out.push(warn(format!("{label}: {e}")));
                    continue;
                }
            };
            let what = match persona::status(&dir.join(format!("{name}.md")), &expected) {
                persona::Status::Current => continue,
                persona::Status::Edited => {
                    "hand edited; move the change into the fleet config, then $FLEET_BIN setup personas --force"
                }
                persona::Status::Outdated => "outdated: $FLEET_BIN setup personas",
                persona::Status::Missing => "missing: $FLEET_BIN setup personas",
                persona::Status::Unmanaged => {
                    "not managed by fleet: $FLEET_BIN setup personas --adopt"
                }
            };
            out.push(warn(format!("{label}: {what}")));
        }
    }
    if out.is_empty() {
        out.push(mk(Status::Ok, "personas", "all current"));
    }
    out
}

/// The default Claude home and each Claude account's own.
fn claude_homes(cfg: &Config, paths: &Paths) -> Vec<PathBuf> {
    let mut homes = vec![paths.claude_home.clone()];
    for a in cfg.accounts.values().filter(|a| a.runtime == "claude") {
        if let Some(home) = a.claude_home(paths)
            && !homes.contains(&home)
        {
            homes.push(home);
        }
    }
    homes
}

/// A shell command acts on the default Claude home unless told otherwise.
pub fn claude_env_prefix(home: &Path, paths: &Paths) -> String {
    if home == paths.claude_home {
        String::new()
    } else {
        format!("CLAUDE_CONFIG_DIR={} ", home.display())
    }
}

/// The installs of the fleet plugin in a Claude home as `(user scope, version)`; a missing
/// scope is the user's.
fn plugin_installs(home: &Path) -> Vec<(bool, String)> {
    let Ok(text) = std::fs::read_to_string(home.join("plugins/installed_plugins.json")) else {
        return Vec::new();
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) else {
        return Vec::new();
    };
    json["plugins"]["fleet@fleet"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let user = e["scope"].as_str().is_none_or(|s| s == "user");
            Some((user, e["version"].as_str()?.to_owned()))
        })
        .collect()
}

/// Per Claude home: the fleet plugin's user-scope version (what every session there loads), and
/// personal skills that shadow its own.
pub fn claude_plugin_checks(cfg: &Config, paths: &Paths) -> Vec<Check> {
    const NAME: &str = "claude-plugin";
    let version = env!("CARGO_PKG_VERSION");
    let mut out = Vec::new();
    for home in claude_homes(cfg, paths) {
        let at = home.display();
        let installs = plugin_installs(&home);
        let user: Vec<&str> = installs
            .iter()
            .filter(|(user, _)| *user)
            .map(|(_, v)| v.as_str())
            .collect();
        out.push(if user.contains(&version) {
            mk(Status::Ok, NAME, format!("fleet@fleet {version} in {at}"))
        } else if let Some(v) = user.first() {
            let env = claude_env_prefix(&home, paths);
            mk(
                Status::Warn,
                NAME,
                format!(
                    "fleet@fleet {v} in {at}, fleet is {version}: {env}{}",
                    crate::hints::PLUGIN_UPDATE
                ),
            )
        } else if installs.is_empty() {
            mk(
                Status::Warn,
                NAME,
                format!(
                    "not installed in {at}: /plugin marketplace add oscarbc96/fleet, then /plugin install fleet@fleet"
                ),
            )
        } else {
            mk(
                Status::Warn,
                NAME,
                format!(
                    "fleet@fleet in {at} is installed for projects only, not for the user: /plugin install fleet@fleet"
                ),
            )
        });
        for skill in ["fleet-manager", "fleet-worker", "tickets"] {
            let dir = home.join("skills").join(skill);
            if dir.exists() {
                out.push(mk(
                    Status::Warn,
                    NAME,
                    format!("personal skill {} shadows the plugin skill", dir.display()),
                ));
            }
        }
    }
    out
}

/// Whether the home has a login: only the presence of the `oauthAccount` key is read, and no
/// value or parse error of the file is ever reported.
fn logged_in(home: &Path, paths: &Paths) -> bool {
    let has_key = |file: PathBuf| {
        std::fs::read_to_string(file)
            .ok()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
            .is_some_and(|v| v.get("oauthAccount").is_some())
    };
    // without CLAUDE_CONFIG_DIR, Claude keeps the file beside `~/.claude`; one inside it is stale
    let file = if home == paths.home.join(".claude") {
        paths.home.join(".claude.json")
    } else {
        home.join(".claude.json")
    };
    home.is_dir() && has_key(file)
}

/// Warnings per account: a Claude one that is not logged in, and (with a store) a paused or
/// limited one.
pub async fn account_checks(cfg: &Config, paths: &Paths, store: Option<&dyn Store>) -> Vec<Check> {
    let warn = |detail: String| mk(Status::Warn, "accounts", detail);
    let mut out = Vec::new();
    let states = match store {
        Some(s) => s.account_states().await.unwrap_or_else(|e| {
            out.push(warn(format!("cannot read the account states: {e}")));
            Vec::new()
        }),
        None => Vec::new(),
    };
    let now = jiff::Timestamp::now().as_second();
    for (name, a) in &cfg.accounts {
        // cswap owns the login of its accounts
        if a.runtime == "claude" && a.cswap.is_none() {
            let home = a
                .claude_home(paths)
                .unwrap_or_else(|| paths.claude_home.clone());
            if !logged_in(&home, paths) {
                out.push(warn(format!(
                    "account {name}: not logged in: $FLEET_BIN account add {name} --runtime claude"
                )));
            }
        }
        if let Some(state) = states.iter().find(|s| &s.name == name) {
            if state.paused {
                out.push(warn(format!("account {name}: paused")));
            }
            if let Some(until) = state.limited_until.filter(|u| *u > now) {
                out.push(warn(format!(
                    "account {name}: limited until {}",
                    crate::accounts::clock_time(until)
                )));
            }
        }
    }
    out
}

/// With a cswap account configured, whether `[cswap] bin list --json` answers, and which of
/// the accounts' profiles lack the fleet plugin.
pub fn cswap_checks(
    cfg: &Config,
    paths: &Paths,
    env: &dyn Fn(&str) -> Option<String>,
) -> Vec<Check> {
    cswap_checks_within(cfg, paths, env, Duration::from_secs(8))
}

/// [`cswap_checks`] waiting at most `timeout` for the list.
pub fn cswap_checks_within(
    cfg: &Config,
    paths: &Paths,
    env: &dyn Fn(&str) -> Option<String>,
    timeout: Duration,
) -> Vec<Check> {
    const NAME: &str = "cswap";
    if !cfg.accounts.values().any(|a| a.cswap.is_some()) {
        return Vec::new();
    }
    let bin = &cfg.cswap.bin;
    let answer = find_bin(Path::new(bin), env)
        .ok_or_else(|| format!("{bin} not found"))
        .and_then(|path| cswap_list(&path, env, timeout));
    let list = match answer {
        Ok(list) => list,
        Err(why) => return vec![mk(Status::Warn, NAME, why)],
    };
    let mut out = vec![mk(Status::Ok, NAME, format!("{} accounts", list.len()))];
    let root = cswap_root(paths, env);
    for sel in cfg.accounts.values().filter_map(|a| a.cswap.as_deref()) {
        // the active account runs in the default home, which has its own check
        let Some(a) = crate::cswap::find(&list, sel).filter(|a| !a.active && !a.api_key) else {
            continue;
        };
        let profile = root.join(format!("sessions/{}-{}", a.number, slug(&a.email)));
        if !plugin_installs(&profile).iter().any(|(user, _)| *user) {
            out.push(mk(
                Status::Warn,
                "claude-plugin",
                format!(
                    "fleet@fleet not installed in the cswap profile {}: cswap run {sel}, then {}",
                    profile.display(),
                    crate::hints::CSWAP_PLUGIN_INSTALL
                ),
            ));
        }
    }
    out
}

/// `cswap list --json`. Never killed, for the reason in [`crate::cswap::CommandSource::refresh`]:
/// past `timeout` it is left running.
fn cswap_list(
    bin: &Path,
    env: &dyn Fn(&str) -> Option<String>,
    timeout: Duration,
) -> Result<Vec<crate::cswap::CswapAccount>, String> {
    use std::os::unix::process::CommandExt;
    let mut cmd = Command::new(bin);
    cmd.args(["list", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0);
    if let Some(p) = env("PATH") {
        cmd.env("PATH", p);
    }
    let failed = || format!("{} list --json failed", bin.display());
    let child = cmd.spawn().map_err(|_| failed())?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(child.wait_with_output()));
    match rx.recv_timeout(timeout) {
        Ok(Ok(out)) if out.status.success() => {
            crate::cswap::parse_list(&String::from_utf8_lossy(&out.stdout))
                .map_err(|e| e.to_string())
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            Err("cswap list is slow (still running)".into())
        }
        _ => Err(failed()),
    }
}

/// Where cswap keeps its session profiles.
fn cswap_root(paths: &Paths, env: &dyn Fn(&str) -> Option<String>) -> PathBuf {
    if cfg!(target_os = "macos") {
        return paths.home.join(".claude-swap-backup");
    }
    env("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| paths.home.join(".local/share"))
        .join("claude-swap")
}

/// The email as cswap writes it in a profile dir name.
fn slug(email: &str) -> String {
    email
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The journal mode of the database.
pub async fn store_check(store: &dyn Store) -> Check {
    match store.journal_mode().await {
        Ok(mode) => mk(Status::Ok, "store", mode),
        Err(e) => mk(Status::Warn, "store", format!("journal mode: {e}")),
    }
}

/// A warning when a message for the hub has waited over an hour.
pub async fn outbox_check(store: &dyn Store) -> Option<Check> {
    let age = crate::link::worker::stale_outbox(store).await?;
    let detail = format!(
        "the oldest message for the hub has waited {} min",
        age.as_secs() / 60
    );
    Some(mk(Status::Warn, "link-outbox", detail))
}

/// Load the config once and run every check; a config error becomes `MISS config` and the
/// checks still run against the embedded defaults.
pub fn run_checks(paths: &Paths, env: &dyn Fn(&str) -> Option<String>) -> Vec<Check> {
    match crate::config::load(paths, None, &toml::Table::new()) {
        Ok((cfg, warnings)) => checks_loaded(paths, &cfg, Ok(warnings), env),
        Err(e) => match crate::config::embedded_default() {
            Ok(cfg) => checks_loaded(paths, &cfg, Err(e.to_string()), env),
            Err(e2) => vec![mk(Status::Miss, "config", format!("{e}; {e2}"))],
        },
    }
}

/// Inside a run, a `fleet` ahead of `$FLEET_BIN` on PATH may be an old one that never reaches
/// fleetd.
pub fn fleet_on_path_check(env: &dyn Fn(&str) -> Option<String>) -> Option<Check> {
    env("FLEET_RUN").filter(|r| !r.is_empty())?;
    let want = PathBuf::from(env("FLEET_BIN").filter(|b| !b.is_empty())?);
    let first = find_bin(Path::new("fleet"), env)?;
    (!same_fleet(&first, &want, env)).then(|| {
        mk(
            Status::Warn,
            "fleet on PATH",
            format!(
                "{} comes before $FLEET_BIN ({}); run \"$FLEET_BIN\" or fix PATH",
                first.display(),
                want.display()
            ),
        )
    })
}

/// What to do about a fleetd of another version. An older CLI (a shell opened before an upgrade
/// keeps the old install first on PATH) is the side to replace: a restart would not help.
/// `stable` is [`Paths::fleet_bin`], `$FLEET_BIN` or the path that survives upgrades. It is named
/// only when its `--version` says it is at least as new as fleetd.
fn version_mismatch(
    mine: &str,
    theirs: &str,
    stable: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> String {
    let parse = |v: &str| semver::Version::parse(v).ok();
    let fleetd = parse(theirs).filter(|t| parse(mine).is_some_and(|m| m.cmp_precedence(t).is_lt()));
    let Some(fleetd) = fleetd else {
        return format!(
            "version {theirs} differs from the CLI {mine}: {}",
            crate::hints::restart_fleetd()
        );
    };
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from(crate::BIN_NAME));
    let newer = run_within(stable, &["--version"], env, VERSION_TIMEOUT)
        .filter(|(ok, _)| *ok)
        .and_then(|(_, out)| parse(out.split_whitespace().last()?))
        .is_some_and(|v| !v.cmp_precedence(&fleetd).is_lt());
    let advice = if newer {
        format!("open a new shell or run {}", stable.display())
    } else {
        "open a new shell, or upgrade or rebuild this CLI".into()
    };
    format!(
        "this CLI is old: {} is {mine}, fleetd is {theirs}: {advice}",
        exe.display()
    )
}

/// How long `fleet --version` may take before the program counts as another one.
const VERSION_TIMEOUT: Duration = Duration::from_secs(2);

/// One installation under two paths, or two programs of the same version. A mise shim is a
/// link to `mise` itself, which runs one of mise's installs.
fn same_fleet(a: &Path, b: &Path, env: &dyn Fn(&str) -> Option<String>) -> bool {
    let real = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let (ra, rb) = (real(a), real(b));
    if ra == rb {
        return true;
    }
    let shim = |p: &Path| p.file_name().is_some_and(|n| n == "mise");
    let installed = |p: &Path| {
        p.components().any(|c| c.as_os_str() == "installs") && p.to_string_lossy().contains("mise")
    };
    if (shim(&ra) && installed(&rb)) || (shim(&rb) && installed(&ra)) {
        return true;
    }
    let version = |p: &Path| {
        run_within(p, &["--version"], env, VERSION_TIMEOUT)
            .filter(|(ok, out)| *ok && !out.is_empty())
            .map(|(_, out)| out)
    };
    version(a).is_some_and(|v| version(b) == Some(v))
}

/// All environment checks, in print order.
pub fn checks(paths: &Paths, cfg: &Config, env: &dyn Fn(&str) -> Option<String>) -> Vec<Check> {
    let loaded = crate::config::check(paths, None, &toml::Table::new()).map_err(|e| e.to_string());
    checks_loaded(paths, cfg, loaded, env)
}

/// [`checks`] with the outcome of loading the config already known (`Ok(warnings)`).
pub fn checks_loaded(
    paths: &Paths,
    cfg: &Config,
    loaded: Result<Vec<String>, String>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Vec<Check> {
    use crate::palette::rex::{self, RexStatus};
    let mut out = Vec::new();
    let version = env!("CARGO_PKG_VERSION");
    out.extend(fleet_on_path_check(env));

    // fleetd
    let hello = Client::connect_raw(paths).ok().and_then(|mut c| {
        c.call::<_, crate::protocol::HelloResult>("status", &serde_json::json!({}))
            .ok()
    });
    out.push(match hello {
        Some(h) if h.daemon_version == version => mk(Status::Ok, "fleetd", h.daemon_version),
        Some(h) => mk(
            Status::Miss,
            "fleetd",
            version_mismatch(version, &h.daemon_version, &paths.fleet_bin, env),
        ),
        None => mk(Status::Miss, "fleetd", "not running"),
    });

    // rex and its palette actions
    out.push(match find_bin(&paths.rex_bin, env) {
        Some(p) => mk(Status::Ok, "rex", p.display().to_string()),
        None => mk(
            Status::Miss,
            "rex",
            format!("{} not found", paths.rex_bin.display()),
        ),
    });
    let current = rex::render_current(&paths.fleet_bin, version);
    out.push(match rex::status(&paths.rex_config_dir, &current) {
        RexStatus::Current => mk(Status::Ok, "rex-actions", "current"),
        s => {
            let what = if s == RexStatus::Missing {
                "missing"
            } else {
                "outdated"
            };
            mk(
                Status::Miss,
                "rex-actions",
                format!(
                    "{what}: run '{}' setup rex",
                    paths.fleet_bin.to_string_lossy().replace('\'', "'\\''")
                ),
            )
        }
    });

    // binaries
    let mut op_bin = None;
    let mut gh_bin = None;
    for name in ["claude", "git", "op", "gh"] {
        let want = match (name, env("FLEET_OP_BIN").filter(|s| !s.is_empty())) {
            ("op", Some(p)) => PathBuf::from(p),
            _ => PathBuf::from(name),
        };
        match find_bin(&want, env) {
            Some(p) => {
                match name {
                    "op" => op_bin = Some(p.clone()),
                    "gh" => gh_bin = Some(p.clone()),
                    _ => {}
                }
                out.push(mk(Status::Ok, name, p.display().to_string()));
            }
            None => out.push(mk(Status::Miss, name, "not found on PATH")),
        }
    }

    let runtime = rt();
    let (store, rows, store_warning) = runtime
        .as_ref()
        .map(|r| r.block_on(open_store(paths)))
        .unwrap_or_default();
    let projects = registered_configs(paths, rows);

    // opencode
    let oc_used = uses_opencode(cfg, &projects);
    // the binary a launch runs, so a shim with nothing behind it shows here
    let resolved = crate::opencode::resolve_opencode(&paths.opencode_bin, &paths.home, &|k| {
        env(k).map(Into::into)
    });
    let found = resolved.map(|p| find_bin(&p, env));
    match found {
        Err(e) => {
            let status = if oc_used { Status::Miss } else { Status::Warn };
            out.push(mk(status, "opencode", e.to_string()));
        }
        Ok(Some(p)) => {
            let v = run(&p, &["--version"], env)
                .filter(|(ok, _)| *ok)
                .map(|(_, v)| v);
            out.push(match v {
                Some(v) => mk(Status::Ok, "opencode", v),
                None if oc_used => mk(Status::Miss, "opencode", "--version failed"),
                None => mk(Status::Warn, "opencode", "--version failed"),
            });
        }
        Ok(None) if oc_used => out.push(mk(
            Status::Miss,
            "opencode",
            "not found (a runtime opencode is configured)",
        )),
        Ok(None) => out.push(mk(Status::Warn, "opencode", "not found (not used)")),
    }

    // op and gh sessions
    if let Some(op) = &op_bin {
        let signed = run(op, &["whoami"], env).is_some_and(|(ok, _)| ok);
        out.push(if signed {
            mk(Status::Ok, "op-session", "signed in")
        } else {
            mk(Status::Warn, "op-session", "op not signed in")
        });
    }
    if let Some(gh) = &gh_bin {
        let authed = run(gh, &["auth", "status"], env).is_some_and(|(ok, _)| ok);
        out.push(if authed {
            mk(Status::Ok, "gh-auth", "authenticated")
        } else {
            mk(
                Status::Warn,
                "gh-auth",
                "gh not authenticated: run gh auth login",
            )
        });
    }

    // REX_BLOCK
    out.push(match env("REX_BLOCK").filter(|s| !s.is_empty()) {
        Some(b) => mk(Status::Ok, "REX_BLOCK", b),
        None => mk(
            Status::Warn,
            "REX_BLOCK",
            "not set (run fleet from a Rex block)",
        ),
    });

    // seed db
    let kit = paths.clone().with_oc_kit(&cfg.opencode.kit_dir);
    let seed = crate::opencode::seed_db_path(&kit);
    out.push(if !seed.is_file() {
        mk(
            Status::Warn,
            "seed",
            format!("{} missing: fleet seed --rebuild", seed.display()),
        )
    } else {
        let counts = rt().and_then(|r| r.block_on(crate::opencode::credential_counts(&seed)).ok());
        match counts {
            Some(c) => {
                let empty: Vec<&str> = c.iter().filter(|(_, n)| *n == 0).map(|(t, _)| *t).collect();
                if empty.is_empty() {
                    mk(Status::Ok, "seed", seed.display().to_string())
                } else {
                    mk(
                        Status::Warn,
                        "seed",
                        format!(
                            "empty credential tables {}: fleet seed --rebuild",
                            empty.join(",")
                        ),
                    )
                }
            }
            None => mk(
                Status::Warn,
                "seed",
                format!(
                    "{} unreadable: delete it, then fleet seed --rebuild",
                    seed.display()
                ),
            ),
        }
    });

    if seed.is_file()
        && let Some(Ok(Some(said))) =
            rt().map(|r| r.block_on(crate::opencode::seed_drift(&kit, &seed)))
    {
        out.push(mk(
            Status::Warn,
            "seed-logins",
            format!(
                "seed differs from the owner's: {said}: the next launch copies them, as does \
                 fleet seed --rebuild"
            ),
        ));
    }

    // config
    match loaded {
        Ok(w) if w.is_empty() => out.push(mk(Status::Ok, "config", "clean")),
        Ok(w) => out.push(mk(Status::Warn, "config", w.join("; "))),
        Err(e) => out.push(mk(Status::Miss, "config", e)),
    }

    out.extend(secrets_allow_checks(&projects));
    out.extend(persona_checks(cfg, paths));
    out.extend(claude_plugin_checks(cfg, paths));
    out.extend(cswap_checks(cfg, paths, env));
    if let (Some(r), Some(store)) = (&runtime, &store) {
        out.extend(r.block_on(version_checks(cfg, store)));
    }
    out.extend(store_warning);
    if let Some(r) = &runtime {
        let store = store.as_ref().map(|s| s as &dyn Store);
        out.extend(r.block_on(account_checks(cfg, paths, store)));
        if let Some(store) = store {
            out.push(r.block_on(store_check(store)));
            out.extend(r.block_on(outbox_check(store)));
        }
    }

    // The plugin is compiled into the binary and written into each run's own
    // `config/opencode/plugins/` at launch (opencode::driver::prepare). So the source is the
    // embedded copy, and what can fail is creating the run dirs under the runs dir.
    if oc_used {
        let dir = &paths.runs_dir;
        let probe = dir.join(format!(".doctor-{}", std::process::id()));
        let res = if crate::opencode::driver::PLUGIN.trim().is_empty() {
            Err("embedded plugin is empty".to_string())
        } else {
            std::fs::create_dir_all(dir)
                .and_then(|()| std::fs::write(&probe, b""))
                .map(|()| {
                    let _ = std::fs::remove_file(&probe);
                })
                .map_err(|e| format!("cannot write {}: {e}", dir.display()))
        };
        out.push(match res {
            Ok(()) => mk(
                Status::Ok,
                "plugin",
                format!("embedded, per-run copy under {} writable", dir.display()),
            ),
            Err(e) => mk(Status::Miss, "plugin", e),
        });
    }

    // bash state: warn when no import was recorded (no db or an empty imports table). A db
    // that cannot be read says nothing about it and only gets the `store` warning.
    if paths.bash_home.exists() {
        let imported = match (&runtime, &store) {
            (Some(r), Some(s)) => match r.block_on(s.import_count()) {
                Ok(n) => Some(n > 0),
                Err(e) => {
                    out.push(unreadable(paths, e));
                    None
                }
            },
            _ => (!paths.db_path.is_file()).then_some(false),
        };
        if imported == Some(false) {
            out.push(mk(
                Status::Warn,
                "bash-state",
                format!(
                    "bash state at {} not imported: fleet import --dry-run",
                    paths.bash_home.display()
                ),
            ));
        }
    }
    out
}

#[cfg(test)]
mod run_tests {
    use super::*;

    fn env(key: &str) -> Option<String> {
        (key == "PATH").then(|| "/usr/bin:/bin".to_string())
    }

    #[test]
    fn a_bare_name_is_found_on_path() {
        let out = run(Path::new("echo"), &["hi"], &env);
        assert_eq!(out, Some((true, "hi".to_string())));
    }

    #[test]
    fn a_missing_name_gives_none() {
        assert_eq!(run(Path::new("fleet-no-such-program"), &[], &env), None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `0.6.10` sorts before `0.6.8` as a string and after it as a version.
    #[test]
    fn version_mismatch_compares_semver_not_strings() {
        let at = |mine, theirs| version_mismatch(mine, theirs, Path::new("/nope"), &|_| None);
        assert!(at("0.6.8", "0.6.10").starts_with("this CLI is old"));
        assert!(at("0.6.10", "0.6.8").contains("daemon restart"));
    }
}
