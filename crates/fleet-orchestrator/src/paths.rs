use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunKind {
    Work,
    Review,
}

impl RunKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RunKind::Work => "work",
            RunKind::Review => "review",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paths {
    pub home: PathBuf,
    pub state_dir: PathBuf,
    pub db_path: PathBuf,
    pub socket_path: PathBuf,
    pub spool_path: PathBuf,
    /// The rendered owner review queue, `<state_dir>/REVIEW.md`.
    pub review_md: PathBuf,
    pub runs_dir: PathBuf,
    pub config_dir: PathBuf,
    pub buildlock_dir: PathBuf,
    pub bash_home: PathBuf,
    pub claude_home: PathBuf,
    /// Where the janitor writes `fleet-janitor.log` (`FLEET_LOG_DIR`, default `~/Library/Logs`).
    pub log_dir: PathBuf,
    pub fleet_bin: PathBuf,
    /// Rex's config directory (`FLEET_REX_CONFIG_DIR`, default `~/.config/rex`).
    pub rex_config_dir: PathBuf,
    pub rex_bin: PathBuf,
    /// opencode's config directory (`FLEET_OPENCODE_CONFIG_DIR`, default `~/.config/opencode`).
    pub opencode_config_dir: PathBuf,
    /// `FLEET_STATE_DIR`, `FLEET_CONFIG_DIR`, `FLEET_LOG_DIR` and `FLEET_BUILDLOCK_DIR` as set
    /// (non-empty) when these paths were resolved, made absolute; a worker gets the same values
    /// (see [`Paths::worker_env`]) so it reaches this daemon.
    pub overrides: Vec<(String, String)>,
    /// The opencode binary (`FLEET_OPENCODE_BIN`, default `opencode` on PATH).
    pub opencode_bin: PathBuf,
    /// opencode's own data dir (`FLEET_OPENCODE_HOME`, default `~/.local/share/opencode`).
    pub opencode_home: PathBuf,
    /// Shared opencode kit (empty ZDOTDIR, seed db): `<state_dir>/opencode-kit` unless
    /// [`Paths::with_oc_kit`] applied `opencode.kit_dir`.
    pub oc_kit_dir: PathBuf,
}

impl Paths {
    /// Paths from the process env. A path override that cannot be resolved against the working
    /// directory is an error: a worker must never get a path that means something else to it.
    pub fn from_env() -> crate::Result<Paths> {
        Self::try_from_lookup(|k| std::env::var(k).ok())
    }

    /// Resolve paths from an arbitrary variable lookup (testable without touching the process env).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Paths {
        Self::try_from_lookup(get).expect("cannot resolve a relative path override")
    }

    /// [`Paths::from_lookup`], failing when a relative override cannot be made absolute.
    pub fn try_from_lookup(get: impl Fn(&str) -> Option<String>) -> crate::Result<Paths> {
        let get = |k: &str| get(k).filter(|v| !v.is_empty());
        let home = PathBuf::from(get("HOME").unwrap_or_else(|| "/".into()));
        let path = |k: &str, default: PathBuf| get(k).map(PathBuf::from).unwrap_or(default);
        // dirs a worker reaches through env are made absolute once, here, and everything
        // (run dirs, the kit, the db) derives from the absolute value
        let abs = |k: &str, default: PathBuf| match get(k) {
            Some(v) => absolute_path(&v),
            None => Ok(default),
        };

        let state_dir = abs(
            "FLEET_STATE_DIR",
            home.join("Library/Application Support/fleet"),
        )?;
        let config_dir = abs("FLEET_CONFIG_DIR", home.join(".config/fleet"))?;
        let buildlock_dir = abs("FLEET_BUILDLOCK_DIR", home.join(".cache"))?;
        let log_dir = abs("FLEET_LOG_DIR", home.join("Library/Logs"))?;
        let fleet_bin = effective_fleet_bin(
            get("FLEET_BIN").map(PathBuf::from).as_deref(),
            std::env::current_exe().ok().as_deref(),
            &home,
        );
        let mut overrides = Vec::new();
        for (k, dir) in [
            ("FLEET_STATE_DIR", &state_dir),
            ("FLEET_CONFIG_DIR", &config_dir),
            ("FLEET_LOG_DIR", &log_dir),
            ("FLEET_BUILDLOCK_DIR", &buildlock_dir),
        ] {
            if get(k).is_some() {
                overrides.push((k.to_string(), dir.display().to_string()));
            }
        }
        Ok(Paths {
            home: home.clone(),
            opencode_bin: path("FLEET_OPENCODE_BIN", PathBuf::from("opencode")),
            opencode_home: path("FLEET_OPENCODE_HOME", home.join(".local/share/opencode")),
            oc_kit_dir: state_dir.join("opencode-kit"),
            overrides,
            db_path: state_dir.join("fleet.db"),
            socket_path: state_dir.join("fleetd.sock"),
            spool_path: state_dir.join("spool.jsonl"),
            review_md: state_dir.join("REVIEW.md"),
            runs_dir: state_dir.join("runs"),
            config_dir,
            buildlock_dir,
            bash_home: abs("FLEET_BASH_HOME", home.join(".claude/fleet"))?,
            claude_home: path("FLEET_CLAUDE_HOME", home.join(".claude")),
            log_dir,
            fleet_bin,
            rex_config_dir: path("FLEET_REX_CONFIG_DIR", home.join(".config/rex")),
            rex_bin: path("FLEET_REX_BIN", PathBuf::from("rex")),
            opencode_config_dir: path("FLEET_OPENCODE_CONFIG_DIR", home.join(".config/opencode")),
            state_dir,
        })
    }

    /// The env a worker needs to reach this daemon: the path overrides that are set, as absolute
    /// paths. Used for Claude launches and opencode runs alike.
    pub fn worker_env(&self) -> Vec<(String, String)> {
        self.overrides.clone()
    }

    /// The opencode kit dir with `opencode.kit_dir` applied (non-empty means an override).
    pub fn with_oc_kit(mut self, kit_dir: &str) -> Paths {
        if !kit_dir.is_empty() {
            self.oc_kit_dir = absolute_path(kit_dir).unwrap_or_else(|_| PathBuf::from(kit_dir));
        }
        self
    }

    pub fn run_dir(&self, project: &str, ticket: &str, kind: RunKind, attempt: u32) -> PathBuf {
        self.runs_dir
            .join(project)
            .join(ticket)
            .join(format!("{}-{}", kind.as_str(), attempt))
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }
}

impl Paths {
    /// The `$FLEET_BIN` of the tabs fleet opens.
    pub fn tab_fleet_bin(&self) -> String {
        std::path::absolute(&self.fleet_bin)
            .unwrap_or_else(|_| self.fleet_bin.clone())
            .display()
            .to_string()
    }
}

/// Absolute against the current directory.
pub fn absolute_path(v: &str) -> crate::Result<PathBuf> {
    std::path::absolute(v).map_err(|e| crate::Error::Io {
        path: PathBuf::from(v),
        source: e,
    })
}

/// The inherited `FLEET_BIN`, unless it is stale (a retired alias name, or gone): a shell started
/// under an older release must not bake a dead path into new runs.
fn effective_fleet_bin(env: Option<&Path>, exe: Option<&Path>, home: &Path) -> PathBuf {
    if let Some(bin) = env {
        let alias = bin
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| crate::ALIAS_NAMES.contains(&n));
        if !alias && bin.exists() {
            return bin.to_path_buf();
        }
        tracing::warn!(path = %bin.display(), "ignoring stale FLEET_BIN");
    }
    stable_bin(exe, home)
}

/// The binary workers call back through `$FLEET_BIN`. Next to the running executable, except
/// when that is a versioned mise install dir (removed after an upgrade): then the stable mise
/// shim, which always resolves to the current version.
pub fn stable_bin(exe: Option<&Path>, home: &Path) -> PathBuf {
    let Some(dir) = exe.and_then(Path::parent) else {
        return PathBuf::from(crate::BIN_NAME);
    };
    if dir.components().any(|c| c.as_os_str() == "installs")
        && dir.to_string_lossy().contains("mise")
    {
        return home.join(".local/share/mise/shims").join(crate::BIN_NAME);
    }
    dir.join(crate::BIN_NAME)
}
