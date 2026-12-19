//! Nightly copy of the database (`VACUUM INTO`), the escape hatch for running a pre-1.0
//! database engine as the daily driver.

use std::path::{Path, PathBuf};

use crate::clock::Clock;
use crate::store::Store;
use crate::{Error, Result};

const LAST_DAY_KEY: &str = "backup_last_day";
const DAY_SECS: i64 = 86_400;

fn sibling(db: &Path, suffix: &str) -> PathBuf {
    let mut name = db.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    db.with_file_name(name)
}

/// Newest copy: `<db>.bak`; the one before it: `<db>.bak.1`.
pub fn paths(db: &Path) -> (PathBuf, PathBuf) {
    (sibling(db, ".bak"), sibling(db, ".bak.1"))
}

/// Take a copy when none was taken today (UTC day, remembered in the store so a restart does
/// not copy again). Keeps the two newest copies. Returns whether a copy was taken.
pub async fn nightly(store: &dyn Store, db: &Path, clock: &dyn Clock) -> Result<bool> {
    let today = clock.now().as_second().div_euclid(DAY_SECS);
    let last = store
        .meta_get(LAST_DAY_KEY)
        .await?
        .and_then(|v| v.parse::<i64>().ok());
    if last.is_some_and(|d| d >= today) {
        return Ok(false);
    }
    let (newest, previous) = paths(db);
    let tmp = sibling(db, ".bak.tmp");
    let io = |path: &Path| {
        let path = path.to_path_buf();
        move |source| Error::Io { path, source }
    };
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(&tmp)(e)),
    }
    store.backup(&tmp).await?;
    // the engine leaves an empty journal next to the copy; the copy is whole without it
    for ext in ["-wal", "-shm"] {
        let side = sibling(&tmp, ext);
        if std::fs::metadata(&side).is_ok_and(|m| m.len() == 0) {
            let _ = std::fs::remove_file(&side);
        }
    }
    match std::fs::remove_file(&previous) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(&previous)(e)),
    }
    match std::fs::rename(&newest, &previous) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io(&newest)(e)),
    }
    std::fs::rename(&tmp, &newest).map_err(io(&tmp))?;
    store.meta_set(LAST_DAY_KEY, &today.to_string()).await?;
    tracing::info!(path = %newest.display(), "database backup taken");
    Ok(true)
}
