//! `fleet doctor`: the environment checks. Every external lookup goes through the `env`
//! closure (PATH, `FLEET_OP_BIN`, `REX_BLOCK`), so tests inject fakes.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::config::Config;
use crate::paths::Paths;
use crate::rpc::client::Client;
use crate::store::Store;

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
fn find_bin(name: &Path, env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if name.components().count() > 1 {
        return is_exec(name).then(|| name.to_path_buf());
    }
    let path = env("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(name))
        .find(|p| is_exec(p))
}

/// Run `bin args` with PATH from `env`, stdin closed; `None` on spawn failure or after 8 s.
fn run(bin: &Path, args: &[&str], env: &dyn Fn(&str) -> Option<String>) -> Option<(bool, String)> {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(p) = env("PATH") {
        cmd.env("PATH", p);
    }
    let mut child = cmd.spawn().ok()?;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        match child.try_wait().ok()? {
            Some(st) => {
                let mut out = String::new();
                if let Some(mut so) = child.stdout.take() {
                    use std::io::Read;
                    let _ = so.read_to_string(&mut out);
                }
                return Some((st.success(), out.trim().to_string()));
            }
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            None => std::thread::sleep(Duration::from_millis(10)),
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
fn uses_opencode(paths: &Paths, global: &Config) -> bool {
    if cfg_uses_opencode(global) {
        return true;
    }
    if !paths.db_path.is_file() {
        return false;
    }
    let projects = rt()
        .map(|r| {
            r.block_on(async {
                use crate::store::Store;
                let s = crate::store::turso::TursoStore::open_read_only(&paths.db_path).await?;
                s.list_projects().await
            })
        })
        .and_then(|r| r.ok())
        .unwrap_or_default();
    projects.into_iter().any(|row| {
        let p = crate::project::Project {
            name: row.name,
            root: row.root,
        };
        crate::config::load(paths, Some(&p), &toml::Table::new())
            .is_ok_and(|(c, _)| cfg_uses_opencode(&c))
    })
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

/// The registered projects with their merged config (read-only db; none when it is unreadable).
fn registered_configs(paths: &Paths) -> Vec<(String, Config)> {
    if !paths.db_path.is_file() {
        return Vec::new();
    }
    let rows = rt()
        .and_then(|r| {
            r.block_on(async {
                crate::store::turso::TursoStore::open_read_only(&paths.db_path)
                    .await
                    .ok()?
                    .list_projects()
                    .await
                    .ok()
            })
        })
        .unwrap_or_default();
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
            format!(
                "version {} differs from the CLI {version}: {}",
                h.daemon_version,
                crate::hints::restart_fleetd()
            ),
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

    // opencode
    let oc_used = uses_opencode(paths, cfg);
    match find_bin(&paths.opencode_bin, env) {
        Some(p) => {
            let v = run(&p, &["--version"], env)
                .filter(|(ok, _)| *ok)
                .map(|(_, v)| v);
            out.push(match v {
                Some(v) => mk(Status::Ok, "opencode", v),
                None if oc_used => mk(Status::Miss, "opencode", "--version failed"),
                None => mk(Status::Warn, "opencode", "--version failed"),
            });
        }
        None if oc_used => out.push(mk(
            Status::Miss,
            "opencode",
            "not found (a runtime opencode is configured)",
        )),
        None => out.push(mk(Status::Warn, "opencode", "not found (not used)")),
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
                format!("{} unreadable: fleet seed --rebuild", seed.display()),
            ),
        }
    });

    // config
    match loaded {
        Ok(w) if w.is_empty() => out.push(mk(Status::Ok, "config", "clean")),
        Ok(w) => out.push(mk(Status::Warn, "config", w.join("; "))),
        Err(e) => out.push(mk(Status::Miss, "config", e)),
    }

    out.extend(secrets_allow_checks(&registered_configs(paths)));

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

    // bash state: warn unless an import was recorded (no db, an unreadable db and an empty
    // imports table all mean nothing was imported)
    if paths.bash_home.exists() {
        let imported = paths.db_path.is_file()
            && rt()
                .map(|r| {
                    r.block_on(async {
                        match crate::store::turso::TursoStore::open_read_only(&paths.db_path).await
                        {
                            Ok(s) => s.import_count().await.unwrap_or(0) > 0,
                            Err(_) => false,
                        }
                    })
                })
                .unwrap_or(false);
        if !imported {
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
