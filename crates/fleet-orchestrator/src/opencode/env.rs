//! The isolated environment of an opencode worker: no mise shims, no LSP, an empty ZDOTDIR,
//! its own data and config dirs.

use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use crate::config::ExecLevel;
use crate::config::OpencodeCfg;
use crate::paths::Paths;
use crate::store::RunRow;
use crate::{Error, Result};

/// `OPENCODE_CONFIG_CONTENT`: no LSP and no formatter (the fleet plugin is auto-loaded from the
/// run's config dir, so there is no plugin entry here).
pub(crate) const CONFIG_CONTENT: &str = r#"{"lsp":false,"formatter":false}"#;

/// [`CONFIG_CONTENT`] plus the launch's persona and model, which the TUI has no flags for. The
/// model is repeated on the persona's agent: an agent file that names a model beats `model`.
/// `mode` is set there too: opencode merges a project's agent of the same name over fleet's
/// file, and as `mode: subagent` it cannot be `default_agent`, so opencode silently runs `build`.
pub(crate) fn launch_config_content(persona: &str, model: &str) -> String {
    let mut v: serde_json::Value =
        serde_json::from_str(CONFIG_CONTENT).expect("CONFIG_CONTENT is JSON");
    v["model"] = model.into();
    v["default_agent"] = persona.into();
    v["agents"] = serde_json::json!({ persona: { "model": model, "mode": "primary" } });
    v.to_string()
}

fn is_shim(p: &Path) -> bool {
    p.components().any(|c| c.as_os_str() == "shims") && p.to_string_lossy().contains("mise")
}

/// `<mise> which <tool>` in `cwd`.
fn mise_which(mise: &Path, tool: &str, cwd: &Path) -> Option<PathBuf> {
    std::process::Command::new(mise)
        .args(["which", tool])
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
}

/// The real path of `tool`: `$FLEET_MISE_BIN which <tool>` in `cwd`, then PATH.
pub fn system_which(tool: &str, cwd: &Path) -> Option<PathBuf> {
    let mise = std::env::var("FLEET_MISE_BIN")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "mise".into());
    let out = mise_which(Path::new(&mise), tool, cwd);
    if out.as_deref().is_some_and(|p| !is_shim(p)) {
        return out;
    }
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(tool))
        .find(|p| p.is_file() && !is_shim(p))
}

/// The opencode binary fleet runs for `bin` (`FLEET_OPENCODE_BIN`, or the bare `opencode`), never
/// a mise shim: under the cleared environment a shim does not find its data. A shim is followed
/// through mise from `home`; a bare name then falls back to a later `PATH` entry. `get` reads
/// `PATH` and `FLEET_MISE_BIN`. A `bin` found nowhere is returned as it is, for the spawn to
/// report.
pub fn resolve_opencode(
    bin: &Path,
    home: &Path,
    get: &dyn Fn(&str) -> Option<OsString>,
) -> Result<PathBuf> {
    let absolute = |p: &Path| std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    let on_path: Vec<PathBuf> = if bin.components().count() > 1 {
        vec![absolute(bin)]
    } else {
        get("PATH")
            .map(|path| {
                std::env::split_paths(&path)
                    .map(|d| absolute(&d.join(bin)))
                    .filter(|p| {
                        std::fs::metadata(p)
                            .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    let Some(first) = on_path.first() else {
        return Ok(bin.to_path_buf());
    };
    if !is_shim(first) {
        return Ok(first.clone());
    }
    let tool = bin.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    behind_shim(first, tool, home, get("FLEET_MISE_BIN"))
        .or_else(|| on_path.iter().find(|p| !is_shim(p)).cloned())
        .ok_or_else(|| {
            Error::Other(format!(
                "{} is a mise shim and mise names no binary behind it: install opencode, or set \
                 FLEET_OPENCODE_BIN to the real binary",
                first.display()
            ))
        })
}

/// The binary mise runs for `shim`, asked from `home`: the version of the owner's own config,
/// not of a project's. `mise` is `FLEET_MISE_BIN`.
fn behind_shim(shim: &Path, tool: &str, home: &Path, mise: Option<OsString>) -> Option<PathBuf> {
    // the shim links to the mise binary, which need not be on fleetd's PATH
    let mise = mise
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| shim.canonicalize().ok().filter(|p| !is_shim(p)))
        .unwrap_or_else(|| "mise".into());
    mise_which(&mise, tool, home)
        .filter(|real| real.is_file() && !is_shim(real))
        .map(|real| stable_install(&real))
}

/// The fleet binary an opencode worker calls. A mise shim is mise itself: under the run's `XDG_*`
/// it does not find its data, and in a folder with an untrusted `mise.toml` it refuses to run.
/// Both would make the guard deny every command, so the worker gets the binary behind the shim.
/// When mise cannot name it, the shim is all there is and stays.
pub(crate) fn worker_fleet_bin(fleet_bin: &Path, home: &Path) -> PathBuf {
    let bin = std::path::absolute(fleet_bin).unwrap_or_else(|_| fleet_bin.to_path_buf());
    if !is_shim(&bin) {
        return bin;
    }
    behind_shim(&bin, crate::BIN_NAME, home, std::env::var_os("FLEET_MISE_BIN")).unwrap_or_else(
        || {
            tracing::warn!(shim = %bin.display(), "mise does not resolve this shim; opencode workers may not be able to run it");
            bin
        },
    )
}

/// `<tool>/<version>/<bin>` through mise's `global` or `latest` link when one points at that
/// version: mise moves the links on an upgrade, while the version dir may be pruned under a
/// running worker.
fn stable_install(real: &Path) -> PathBuf {
    let links = || {
        let (dir, name) = (real.parent()?, real.file_name()?);
        let target = dir.canonicalize().ok()?;
        ["global", "latest"]
            .iter()
            .map(|l| dir.with_file_name(l))
            .find(|l| l.canonicalize().is_ok_and(|t| t == target))
            .map(|l| l.join(name))
    };
    links().unwrap_or_else(|| real.to_path_buf())
}

/// What a worker needs of the owner's environment besides `HOME`, passed when set. Nothing that
/// gives access goes here: `SSH_AUTH_SOCK` would let the worker use every key of the agent.
const OWNER_VARS: [&str; 4] = ["USER", "LOGNAME", "TMPDIR", "LANG"];

/// The owner's gh config dir, found the way gh does, when it exists. Workers use the owner's gh
/// login, and gh would look for it under the run's own `XDG_CONFIG_HOME`.
fn owner_gh_config_dir(home: &Path) -> Option<PathBuf> {
    let var = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let dir = var("GH_CONFIG_DIR")
        .or_else(|| var("XDG_CONFIG_HOME").map(|d| d.join("gh")))
        .unwrap_or_else(|| home.join(".config/gh"));
    // the worker runs in another directory than fleetd
    std::path::absolute(dir).ok().filter(|d| d.is_dir())
}

/// The env of an opencode run (see the module doc). The caller must `env_clear()` the child
/// before applying it, so nothing of the owner's environment (opencode config, XDG dirs, mise)
/// leaks in, except `HOME`, [`OWNER_VARS`] and the gh config dir. `which` resolves a tool name to
/// its binary in the run's cwd; shim results are dropped.
pub fn build_env(
    paths: &Paths,
    cfg: &OpencodeCfg,
    run: &RunRow,
    guardbin: Option<&Path>,
    which: &dyn Fn(&str, &Path) -> Option<PathBuf>,
) -> Vec<(String, String)> {
    let run_dir = PathBuf::from(&run.run_dir);
    let cwd = run
        .cwd
        .as_deref()
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("/"));
    let kit = if cfg.kit_dir.is_empty() {
        paths.oc_kit_dir.clone()
    } else {
        crate::paths::absolute_path(&cfg.kit_dir).unwrap_or_else(|_| PathBuf::from(&cfg.kit_dir))
    };
    let zdot = kit.join("zdot");
    let _ = std::fs::create_dir_all(&zdot);

    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut real_op = None;
    for tool in &cfg.tools {
        let Some(p) = which(tool, &cwd).filter(|p| !is_shim(p)) else {
            continue;
        };
        if tool == "op" {
            real_op = Some(p.clone());
        }
        if let Some(d) = p.parent().filter(|d| !d.as_os_str().is_empty())
            && !dirs.iter().any(|x| x == d)
        {
            dirs.push(d.to_path_buf());
        }
    }
    let fleet_bin =
        std::path::absolute(&paths.fleet_bin).unwrap_or_else(|_| paths.fleet_bin.clone());
    let mut path: Vec<PathBuf> = Vec::new();
    path.extend(guardbin.map(Path::to_path_buf));
    path.extend(dirs);
    // workers call $FLEET_BIN; a shims dir never goes on PATH
    if let Some(d) = fleet_bin.parent().filter(|d| !is_shim(d)) {
        path.push(d.to_path_buf());
    }
    path.push(paths.home.join(".local/bin"));
    path.extend(["/usr/local/bin", "/usr/bin", "/bin"].map(PathBuf::from));
    let mut seen = Vec::new();
    path.retain(|d| {
        let new = !seen.contains(d);
        seen.push(d.clone());
        new
    });
    let path = path
        .iter()
        .map(|d| d.display().to_string())
        .collect::<Vec<_>>()
        .join(":");

    let mut env: Vec<(String, String)> = vec![
        ("PATH".into(), path),
        ("HOME".into(), paths.home.display().to_string()),
        ("ZDOTDIR".into(), zdot.display().to_string()),
        ("SHELL".into(), "/bin/bash".into()),
        ("MISE_DISABLED".into(), "1".into()),
        ("GOTOOLCHAIN".into(), "local".into()),
        ("HK".into(), "0".into()),
        (
            "XDG_DATA_HOME".into(),
            run_dir.join("data").display().to_string(),
        ),
        (
            "XDG_CONFIG_HOME".into(),
            run_dir.join("config").display().to_string(),
        ),
        (
            "XDG_STATE_HOME".into(),
            run_dir.join("state").display().to_string(),
        ),
        (
            "XDG_CACHE_HOME".into(),
            run_dir.join("cache").display().to_string(),
        ),
        ("OPENCODE_CONFIG_CONTENT".into(), CONFIG_CONTENT.into()),
        ("OPENCODE_DISABLE_AUTOUPDATE".into(), "1".into()),
        ("OPENCODE_DISABLE_MODELS_FETCH".into(), "1".into()),
        ("FLEET_RUN".into(), run.run_dir.clone()),
        ("FLEET_TICKET".into(), run.ticket.clone()),
        ("FLEET_EXEC".into(), run.exec.as_str().into()),
        ("FLEET_BIN".into(), fleet_bin.display().to_string()),
    ];
    for k in OWNER_VARS {
        if let Some(v) = std::env::var(k).ok().filter(|v| !v.is_empty()) {
            env.push((k.into(), v));
        }
    }
    if let Some(d) = owner_gh_config_dir(&paths.home) {
        env.push(("GH_CONFIG_DIR".into(), d.display().to_string()));
    }
    if let Some(id) = launch_id(&run_dir) {
        env.push(("FLEET_LAUNCH".into(), id));
    }
    if run.exec != ExecLevel::Local {
        env.push(("FLEET_LIGHT".into(), "1".into()));
    }
    if let (Some(g), Some(op)) = (guardbin, real_op)
        && g.join("op").exists()
    {
        env.push(("FLEET_REAL_OP".into(), op.display().to_string()));
        env.push((
            "FLEET_SECRETS_ALLOW".into(),
            run_dir.join("secrets_allow").display().to_string(),
        ));
    }
    env.extend(paths.worker_env());
    env
}

/// The launch id spawn wrote to the run's `meta.json`.
fn launch_id(run_dir: &Path) -> Option<String> {
    let text = std::fs::read_to_string(run_dir.join("meta.json")).ok()?;
    let v: serde_json::Value = serde_json::from_str(&text).ok()?;
    v.get("launch_id")?.as_str().map(String::from)
}
