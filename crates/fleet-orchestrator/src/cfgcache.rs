//! The per-project effective config the daemon hands to its workers: loaded once per change of
//! the config files, not on every call, and a broken file is reported once, not on every call.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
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

type Slot = Arc<Mutex<Option<Entry>>>;
type LoadHook = Box<dyn Fn(&str) + Send + Sync>;

pub struct ProjectCfgCache {
    paths: Paths,
    global: Config,
    /// One slot per project: its lock is held over a load, so callers that miss together share
    /// it. The map's own lock is only held to find the slot.
    entries: Mutex<HashMap<String, Slot>>,
    warns: AtomicUsize,
    joins: AtomicUsize,
    load_hook: Option<LoadHook>,
}

impl ProjectCfgCache {
    pub fn new(paths: Paths, global: Config) -> Self {
        Self {
            paths,
            global,
            entries: Mutex::default(),
            warns: AtomicUsize::new(0),
            joins: AtomicUsize::new(0),
            load_hook: None,
        }
    }

    /// Run `hook` with the project name before each load (for tests).
    #[doc(hidden)]
    #[must_use]
    pub fn with_load_hook(mut self, hook: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.load_hook = Some(Box::new(hook));
        self
    }

    /// How many calls found their project's load in flight and waited for it (for tests).
    #[doc(hidden)]
    pub fn joins(&self) -> usize {
        self.joins.load(Ordering::Relaxed)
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
        let slot = Arc::clone(
            self.entries
                .lock()
                .expect("cfg cache lock")
                .entry(name.to_owned())
                .or_default(),
        );
        // a load that panicked left the slot as it was before: keep using it
        let mut entry = match slot.try_lock() {
            Ok(g) => g,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => {
                self.joins.fetch_add(1, Ordering::Relaxed);
                slot.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            }
        };
        // read under the slot's lock: a caller that waited sees what the load saw
        let stamps = [
            stamp(&self.paths.config_dir.join("config.toml")),
            stamp(&root.join(".fleet.toml")),
            stamp(&self.paths.config_dir.join(format!("projects/{name}.toml"))),
        ];
        let prev_warned = match entry.as_ref() {
            Some(e) if e.root == root && e.stamps == stamps => return e.cfg.clone(),
            e => e.and_then(|e| e.warned.clone()),
        };
        let project = Project {
            name: name.to_owned(),
            root: root.clone(),
        };
        if let Some(hook) = &self.load_hook {
            hook(name);
        }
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
        *entry = Some(Entry {
            root,
            stamps,
            cfg: cfg.clone(),
            warned,
        });
        cfg
    }
}
