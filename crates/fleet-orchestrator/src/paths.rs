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
    pub state_dir: PathBuf,
    pub db_path: PathBuf,
    pub socket_path: PathBuf,
    pub spool_path: PathBuf,
    pub runs_dir: PathBuf,
    pub config_dir: PathBuf,
    pub buildlock_dir: PathBuf,
    pub bash_home: PathBuf,
    pub claude_home: PathBuf,
    pub fleet_bin: PathBuf,
    pub rex_bin: PathBuf,
}

impl Paths {
    pub fn from_env() -> Paths {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Resolve paths from an arbitrary variable lookup (testable without touching the process env).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Paths {
        let get = |k: &str| get(k).filter(|v| !v.is_empty());
        let home = PathBuf::from(get("HOME").unwrap_or_else(|| "/".into()));
        let path = |k: &str, default: PathBuf| get(k).map(PathBuf::from).unwrap_or(default);

        let state_dir = path(
            "FLEET_STATE_DIR",
            home.join("Library/Application Support/fleet"),
        );
        let fleet_bin = path(
            "FLEET_BIN",
            stable_bin(std::env::current_exe().ok().as_deref(), &home),
        );
        Paths {
            db_path: state_dir.join("fleet.db"),
            socket_path: state_dir.join("fleetd.sock"),
            spool_path: state_dir.join("spool.jsonl"),
            runs_dir: state_dir.join("runs"),
            config_dir: path("FLEET_CONFIG_DIR", home.join(".config/fleet")),
            buildlock_dir: path("FLEET_BUILDLOCK_DIR", home.join(".cache")),
            bash_home: path("FLEET_BASH_HOME", home.join(".claude/fleet")),
            claude_home: path("FLEET_CLAUDE_HOME", home.join(".claude")),
            fleet_bin,
            rex_bin: path("FLEET_REX_BIN", PathBuf::from("rex")),
            state_dir,
        }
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
