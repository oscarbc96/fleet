//! The per-project effective config the daemon hands to its workers: loaded once per change of
//! the config files, not on every call, and a broken file is reported once, not on every call.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use crate::config::{self, Config};
use crate::paths::Paths;
use crate::project::Project;

type FileStamp = Option<(SystemTime, i64, i64, u64)>;

fn stamp(path: &Path) -> FileStamp {
    let m = std::fs::metadata(path).ok()?;
    use std::os::unix::fs::MetadataExt;
    Some((m.modified().ok()?, m.ctime(), m.ctime_nsec(), m.len()))
}

struct Entry {
    root: PathBuf,
    stamps: [FileStamp; 3],
    cfg: Config,
    /// The load error that was last warned about (the entry then holds the global fallback).
    warned: Option<String>,
}

pub struct ProjectCfgCache {
    paths: Paths,
    global: Config,
    entries: Mutex<HashMap<String, Entry>>,
    warns: AtomicUsize,
}

impl ProjectCfgCache {
    pub fn new(paths: Paths, global: Config) -> Self {
        Self {
            paths,
            global,
            entries: Mutex::default(),
            warns: AtomicUsize::new(0),
        }
    }

    /// Warnings logged so far (for tests).
    pub fn warn_count(&self) -> usize {
        self.warns.load(Ordering::Relaxed)
    }

    /// The effective config of `name`, rooted at `root`; the global config when the project has
    /// no known root or its files do not parse (one warning per project per distinct error).
    pub fn get(&self, name: &str, root: Option<PathBuf>) -> Config {
        let Some(root) = root else {
            return self.global.clone();
        };
        let stamps = [
            stamp(&self.paths.config_dir.join("config.toml")),
            stamp(&root.join(".fleet.toml")),
            stamp(&self.paths.config_dir.join(format!("projects/{name}.toml"))),
        ];
        let prev_warned = {
            let g = self.entries.lock().expect("cfg cache lock");
            if let Some(e) = g.get(name)
                && e.root == root
                && e.stamps == stamps
            {
                return e.cfg.clone();
            }
            g.get(name).and_then(|e| e.warned.clone())
        };
        // the lock is not held while the files are read
        let project = Project {
            name: name.to_owned(),
            root: root.clone(),
        };
        let (cfg, warned) = match config::load(&self.paths, Some(&project), &toml::Table::new()) {
            Ok((c, _)) => (c, None),
            Err(e) => {
                let text = e.to_string();
                if prev_warned.as_deref() != Some(text.as_str()) {
                    self.warns.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(project = %name, error = %text, "project config invalid, using the global config");
                }
                (self.global.clone(), Some(text))
            }
        };
        self.entries.lock().expect("cfg cache lock").insert(
            name.to_owned(),
            Entry {
                root,
                stamps,
                cfg: cfg.clone(),
                warned,
            },
        );
        cfg
    }
}
