//! opencode workers: the isolated environment, the seeded data dir and token totals.

pub mod driver;
pub mod env;
pub mod events;
pub(crate) mod launch;
pub mod seed;
pub mod tokens;
pub mod usage;

pub use env::{build_env, resolve_opencode, system_which};
pub use seed::{
    copy_seed_into, credential_counts, prepare_dbs, prepare_dbs_within, rebuild_seed, seed_db_path,
    seed_drift,
};
pub use tokens::{opencode_tokens, tokens_since};
pub use usage::{GoSource, GoUsage, GoWindow, NotRead, OpencodeStatus, OpencodeUsageSource};

use std::path::{Path, PathBuf};

use crate::{Error, Result};

/// A private copy of an opencode db (with its `-wal` and `-shm`), so reading never touches the
/// live db. The temp dir is removed on drop.
pub(crate) struct DbCopy {
    _dir: tempfile::TempDir,
    pub db: PathBuf,
}

impl DbCopy {
    pub fn of(db: &Path) -> Result<DbCopy> {
        let io = |path: &Path, source| Error::Io {
            path: path.to_path_buf(),
            source,
        };
        let dir = tempfile::Builder::new()
            .prefix("fleet-ocdb-")
            .tempdir()
            .map_err(|e| io(&std::env::temp_dir(), e))?;
        let name = db
            .file_name()
            .ok_or_else(|| Error::Other("bad db path".into()))?;
        let copy = dir.path().join(name);
        std::fs::copy(db, &copy).map_err(|e| io(db, e))?;
        for suffix in ["-wal", "-shm"] {
            let mut src = db.as_os_str().to_owned();
            src.push(suffix);
            let src = PathBuf::from(src);
            if src.is_file() {
                let mut dst = copy.as_os_str().to_owned();
                dst.push(suffix);
                std::fs::copy(&src, PathBuf::from(dst)).map_err(|e| io(&src, e))?;
            }
        }
        Ok(DbCopy {
            _dir: dir,
            db: copy,
        })
    }
}
