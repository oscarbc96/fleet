//! The seed opencode data dir: an empty migrated db with only the account and credential
//! tables of the owner's own opencode copied in. Every worker's `XDG_DATA_HOME` starts from it.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use ::turso::{Builder, Connection, Value};

use super::DbCopy;
use crate::paths::Paths;
use crate::{Error, Result};

/// Tables copied from the owner's db; nothing else (no sessions, no messages).
const CREDENTIAL_TABLES: [&str; 4] = ["account", "account_state", "control_account", "credential"];

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |source| Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

fn nonempty(p: &Path) -> bool {
    std::fs::metadata(p).is_ok_and(|m| m.len() > 0)
}

/// `<kit>/seed/opencode/opencode.db`, the seed db of this kit.
pub fn seed_db_path(paths: &Paths) -> PathBuf {
    paths.oc_kit_dir.join("seed/opencode/opencode.db")
}

/// `<kit>/seed/opencode/opencode.db`: made by running `oc_bin` once on an empty data dir when
/// missing, then its credential tables are replaced from `<opencode_home>/opencode.db`.
pub async fn rebuild_seed(paths: &Paths, oc_bin: &Path) -> Result<PathBuf> {
    let seed = paths.oc_kit_dir.join("seed");
    let db = seed_db_path(paths);
    std::fs::create_dir_all(&seed).map_err(io(&seed))?;
    std::fs::create_dir_all(paths.oc_kit_dir.join("zdot")).map_err(io(&paths.oc_kit_dir))?;
    if !nonempty(&db) {
        let cwd = std::env::temp_dir().join(format!("fleet-ocseed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&cwd).map_err(io(&cwd))?;
        let out = tokio::process::Command::new(oc_bin)
            .args(["run", "--standalone", "-m", "fleet/none", "x"])
            .current_dir(&cwd)
            .env("XDG_DATA_HOME", &seed)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        let _ = std::fs::remove_dir_all(&cwd);
        // the run itself fails (no such model); only the db it migrated matters
        if let Err(e) = out {
            return Err(Error::Other(format!(
                "cannot run {}: {e}",
                oc_bin.display()
            )));
        }
        if !nonempty(&db) {
            return Err(Error::Other("could not build the opencode seed db".into()));
        }
    }
    let main = paths.opencode_home.join("opencode.db");
    if nonempty(&main) {
        let copy = DbCopy::of(&main)?;
        copy_credentials(&copy.db, &db).await?;
    }
    Ok(db)
}

/// Row counts of the four credential tables of the db at `path` (a missing table counts 0).
pub async fn credential_counts(path: &Path) -> Result<Vec<(&'static str, u64)>> {
    let conn = open(path).await?;
    let mut out = Vec::new();
    for t in CREDENTIAL_TABLES {
        let n = match conn.query(&format!("SELECT COUNT(*) FROM {t}"), ()).await {
            Ok(mut rows) => match rows.next().await? {
                Some(r) => match r.get_value(0)? {
                    Value::Integer(n) => u64::try_from(n).unwrap_or(0),
                    _ => 0,
                },
                None => 0,
            },
            Err(_) => 0,
        };
        out.push((t, n));
    }
    Ok(out)
}

async fn open(path: &Path) -> Result<Connection> {
    let database = Builder::new_local(&path.to_string_lossy()).build().await?;
    Ok(database.connect()?)
}

async fn copy_credentials(from: &Path, to: &Path) -> Result<()> {
    let src = open(from).await?;
    let dst = open(to).await?;
    // read everything first: a table the source lacks is skipped, never half applied
    let mut data = Vec::new();
    for t in CREDENTIAL_TABLES {
        let Ok(mut rows) = src.query(&format!("SELECT * FROM {t}"), ()).await else {
            continue;
        };
        let cols = rows.column_names();
        let mut vals: Vec<Vec<Value>> = Vec::new();
        while let Some(row) = rows.next().await? {
            vals.push(
                (0..cols.len())
                    .map(|i| row.get_value(i))
                    .collect::<std::result::Result<_, _>>()?,
            );
        }
        data.push((t, cols, vals));
    }
    dst.execute("BEGIN", ()).await?;
    let res = async {
        for (t, cols, vals) in &data {
            dst.execute(&format!("DELETE FROM {t}"), ()).await?;
            let names = cols
                .iter()
                .map(|c| format!("\"{c}\""))
                .collect::<Vec<_>>()
                .join(", ");
            let marks = (1..=cols.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("INSERT INTO {t} ({names}) VALUES ({marks})");
            for v in vals {
                dst.execute(&sql, ::turso::params_from_iter(v.clone()))
                    .await?;
            }
        }
        Ok::<(), Error>(())
    }
    .await;
    match res {
        Ok(()) => {
            dst.execute("COMMIT", ()).await?;
            Ok(())
        }
        Err(e) => {
            let _ = dst.execute("ROLLBACK", ()).await;
            Err(e)
        }
    }
}

/// Copy the seed into a run's own data dir: `<run_dir>/data/opencode/opencode.db`. Only when
/// the run has none yet (a relaunch keeps its sessions).
pub fn copy_seed_into(run_dir: &Path, seed: &Path) -> Result<()> {
    let dst = run_dir.join("data/opencode/opencode.db");
    if nonempty(&dst) {
        return Ok(());
    }
    let dir = dst.parent().expect("has a parent");
    std::fs::create_dir_all(dir).map_err(io(dir))?;
    std::fs::copy(seed, &dst).map_err(io(seed))?;
    for suffix in ["-wal", "-shm"] {
        let mut s = seed.as_os_str().to_owned();
        s.push(suffix);
        let s = PathBuf::from(s);
        if s.is_file() {
            let mut d = dst.as_os_str().to_owned();
            d.push(suffix);
            std::fs::copy(&s, PathBuf::from(d)).map_err(io(&s))?;
        }
    }
    Ok(())
}
