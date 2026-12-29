//! The seed opencode data dir: an empty migrated db with only the account and credential
//! tables of the owner's own opencode copied in. Every worker's `XDG_DATA_HOME` starts from it.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use ::turso::{Builder, Connection, Value};

use super::DbCopy;
use crate::paths::Paths;
use crate::{Error, Result};

/// Tables copied from the owner's db; nothing else (no sessions, no messages).
const CREDENTIAL_TABLES: [&str; 4] = ["account", "account_state", "control_account", "credential"];

/// How much of a failed seed build's stderr goes in the error.
const TAIL_LINES: usize = 5;
const TAIL_CHARS: usize = 500;
/// How long a launch waits for an opencode that is still exiting to let go of the run's db.
const LOCK_WAIT: Duration = Duration::from_secs(10);
const LOCK_PAUSE: Duration = Duration::from_millis(100);

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |source| Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

fn nonempty(p: &Path) -> bool {
    std::fs::metadata(p).is_ok_and(|m| m.len() > 0)
}

/// The last lines of the file at `path`, at most [`TAIL_LINES`] and [`TAIL_CHARS`].
fn tail(path: &Path) -> String {
    let read = || -> std::io::Result<Vec<u8>> {
        let mut f = std::fs::File::open(path)?;
        let len = f.metadata()?.len();
        f.seek(SeekFrom::Start(len.saturating_sub(4 * TAIL_CHARS as u64)))?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        Ok(buf)
    };
    let bytes = read().unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let last = lines[lines.len().saturating_sub(TAIL_LINES)..].join("\n");
    let skip = last.chars().count().saturating_sub(TAIL_CHARS);
    last.chars().skip(skip).collect()
}

/// `<kit>/seed/opencode/opencode.db`, the seed db of this kit.
pub fn seed_db_path(paths: &Paths) -> PathBuf {
    paths.oc_kit_dir.join("seed/opencode/opencode.db")
}

/// `<kit>/seed/opencode/opencode.db`: made by running `oc_bin` once on an empty data dir when
/// missing, then its credential tables are replaced from `<opencode_home>/opencode.db`.
///
/// The child runs with a cleared environment: only `PATH`, an isolated `HOME` and XDG dirs
/// inside the seed dir, and a plugin-free `OPENCODE_CONFIG_CONTENT`. It is killed after
/// `timeout`.
pub async fn rebuild_seed(paths: &Paths, oc_bin: &Path, timeout: Duration) -> Result<PathBuf> {
    let seed = paths.oc_kit_dir.join("seed");
    let db = seed_db_path(paths);
    std::fs::create_dir_all(&seed).map_err(io(&seed))?;
    std::fs::create_dir_all(paths.oc_kit_dir.join("zdot")).map_err(io(&paths.oc_kit_dir))?;
    if !nonempty(&db) {
        let cwd = std::env::temp_dir().join(format!("fleet-ocseed-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&cwd).map_err(io(&cwd))?;
        // built in a scratch dir inside the seed dir and moved into place only on success, so a
        // timeout or a failed build leaves the seed dir as it was
        let build = seed.join(format!(".build-{}", uuid::Uuid::new_v4()));
        let home = build.join("home");
        let dirs = [
            ("XDG_CONFIG_HOME", build.join("config")),
            ("XDG_STATE_HOME", build.join("state")),
            ("XDG_CACHE_HOME", build.join("cache")),
        ];
        let cleanup = |e: Error| {
            let _ = std::fs::remove_dir_all(&cwd);
            let _ = std::fs::remove_dir_all(&build);
            e
        };
        std::fs::create_dir_all(&home).map_err(|e| cleanup(io(&home)(e)))?;
        for (_, d) in &dirs {
            std::fs::create_dir_all(d).map_err(|e| cleanup(io(d)(e)))?;
        }
        // stderr goes to a file, not a pipe: it never fills, and nothing the child leaves running
        // can keep the read waiting
        let log = build.join("stderr.log");
        let stderr = std::fs::File::create(&log).map_err(|e| cleanup(io(&log)(e)))?;
        let mut cmd = tokio::process::Command::new(oc_bin);
        cmd.args(["run", "--standalone", "-m", "fleet/none", "x"])
            .current_dir(&cwd)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &home)
            .env("XDG_DATA_HOME", &build)
            .env("OPENCODE_CONFIG_CONTENT", super::env::CONFIG_CONTENT)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true);
        for (k, d) in &dirs {
            cmd.env(k, d);
        }
        let out = match cmd.spawn() {
            Ok(mut child) => match tokio::time::timeout(timeout, child.wait()).await {
                Ok(r) => r.map(|_| ()),
                Err(_) => {
                    let _ = child.kill().await;
                    return Err(cleanup(Error::Other(format!(
                        "opencode seed timed out after {timeout:?}"
                    ))));
                }
            },
            Err(e) => Err(e),
        };
        // the run itself fails (no such model); only the db it migrated matters
        if let Err(e) = out {
            return Err(cleanup(Error::Other(format!(
                "cannot run {}: {e}",
                oc_bin.display()
            ))));
        }
        if !nonempty(&build.join("opencode/opencode.db")) {
            let said = match tail(&log) {
                t if t.is_empty() => t,
                t => format!(": {} said:\n{t}", oc_bin.display()),
            };
            return Err(cleanup(Error::Other(format!(
                "could not build the opencode seed db{said}"
            ))));
        }
        let dest = seed.join("opencode");
        let _ = std::fs::remove_dir_all(&dest);
        let moved = std::fs::rename(build.join("opencode"), &dest).map_err(io(&dest));
        let _ = std::fs::remove_dir_all(&cwd);
        let _ = std::fs::remove_dir_all(&build);
        moved?;
    }
    let main = paths.opencode_home.join("opencode.db");
    if nonempty(&main) {
        let copy = DbCopy::of(&main)?;
        sync(&read_tables(&copy.db).await?, &db, false).await?;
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

/// The rows of one credential table.
#[derive(Clone)]
struct Table {
    name: &'static str,
    cols: Vec<String>,
    rows: Vec<Vec<Value>>,
}

impl Table {
    fn col(&self, name: &str) -> Option<usize> {
        self.cols.iter().position(|c| c == name)
    }

    fn get<'a>(&self, row: &'a [Value], col: &str) -> Option<&'a Value> {
        row.get(self.col(col)?)
    }

    fn key(&self, row: &[Value]) -> Vec<Value> {
        let cols: &[&str] = match self.name {
            "control_account" => &["email", "url"],
            _ => &["id"],
        };
        cols.iter()
            .filter_map(|c| self.get(row, c).cloned())
            .collect()
    }

    fn find(&self, key: &[Value]) -> Option<&Vec<Value>> {
        self.rows.iter().find(|r| self.key(r) == key)
    }

    /// `row` of `from` in this table's column order.
    fn adopt(&self, from: &Table, row: &[Value]) -> Option<Vec<Value>> {
        self.cols
            .iter()
            .map(|c| from.get(row, c).cloned())
            .collect()
    }

    /// This table with only the columns `other` has too: each opencode version may add some.
    fn shared(&self, other: &Table) -> Table {
        let keep: Vec<usize> = (0..self.cols.len())
            .filter(|&i| other.col(&self.cols[i]).is_some())
            .collect();
        let pick = |r: &Vec<Value>| keep.iter().map(|&i| r[i].clone()).collect();
        Table {
            name: self.name,
            cols: keep.iter().map(|&i| self.cols[i].clone()).collect(),
            rows: self.rows.iter().map(pick).collect(),
        }
    }

    /// Whether `other` holds exactly these rows, in any order.
    fn same(&self, other: &Table) -> bool {
        self.rows.len() == other.rows.len()
            && other
                .rows
                .iter()
                .all(|r| self.adopt(other, r).is_some_and(|r| self.rows.contains(&r)))
    }
}

fn truthy(v: Option<&Value>) -> bool {
    matches!(v, Some(Value::Integer(n)) if *n != 0)
}

fn number(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::Integer(n)) => *n,
        _ => 0,
    }
}

/// When the OAuth token of a credential `value` expires, in epoch milliseconds. `None` for an
/// API key, for an unknown expiry (opencode stores 0) and for anything unreadable.
fn expiry(v: Option<&Value>) -> Option<f64> {
    let Some(Value::Text(json)) = v else {
        return None;
    };
    let json: serde_json::Value = serde_json::from_str(json).ok()?;
    if json.get("type")?.as_str()? != "oauth" {
        return None;
    }
    json.get("expires")?.as_f64().filter(|e| *e > 0.0)
}

/// The credential tables of the db at `path`; a table it lacks is left out.
async fn read_tables(path: &Path) -> Result<Vec<Table>> {
    let conn = open(path).await?;
    let mut present = Vec::new();
    let mut rows = conn
        .query("SELECT name FROM sqlite_master WHERE type = 'table'", ())
        .await?;
    while let Some(row) = rows.next().await? {
        if let Value::Text(t) = row.get_value(0)? {
            present.push(t);
        }
    }
    let mut out = Vec::new();
    for name in CREDENTIAL_TABLES {
        if !present.iter().any(|t| t == name) {
            continue;
        }
        let mut rows = conn.query(&format!("SELECT * FROM {name}"), ()).await?;
        let cols = rows.column_names();
        let mut vals = Vec::new();
        while let Some(row) = rows.next().await? {
            vals.push(
                (0..cols.len())
                    .map(|i| row.get_value(i))
                    .collect::<std::result::Result<_, _>>()?,
            );
        }
        out.push(Table {
            name,
            cols,
            rows: vals,
        });
    }
    Ok(out)
}

/// The owner's logins, read from a private copy: the owner's db is never opened.
async fn owner_logins(paths: &Paths) -> Result<Option<Vec<Table>>> {
    let main = paths.opencode_home.join("opencode.db");
    if !nonempty(&main) {
        return Ok(None);
    }
    let copy = DbCopy::of(&main)?;
    Ok(Some(read_tables(&copy.db).await?))
}

/// The bearer token of an `opencode` credential matched by id, else by label, read from the
/// owner's db (a private copy; the owner's db is never opened). opencode keeps one active
/// login per integration, so an inactive one counts too: `active` only breaks a tie between
/// equal labels. `None` when the credential is absent or holds no readable token.
pub(crate) async fn credential_tokens(
    paths: &Paths,
    targets: &[(String, String)],
) -> Result<std::collections::BTreeMap<String, Option<String>>> {
    let mut out: std::collections::BTreeMap<String, Option<String>> =
        targets.iter().map(|(n, _)| (n.clone(), None)).collect();
    let Some(tables) = owner_logins(paths).await? else {
        return Ok(out);
    };
    let Some(t) = tables.iter().find(|t| t.name == "credential") else {
        return Ok(out);
    };
    for (name, cred) in targets {
        let logins = || {
            t.rows
                .iter()
                .filter(|r| value_text(t.get(r, "integration_id")) == Some("opencode"))
        };
        let by_label = || logins().filter(|r| value_text(t.get(r, "label")) == Some(cred));
        let row = logins()
            .find(|r| value_text(t.get(r, "id")) == Some(cred))
            .or_else(|| by_label().find(|r| truthy(t.get(r, "active"))))
            .or_else(|| by_label().next());
        if let Some(row) = row {
            out.insert(name.clone(), token_of_value(t.get(row, "value")));
        }
    }
    Ok(out)
}

/// The text of a [`Value::Text`] cell, as a borrowed string.
fn value_text(v: Option<&Value>) -> Option<&str> {
    match v {
        Some(Value::Text(t)) => Some(t.as_str()),
        _ => None,
    }
}

/// The bearer token from a credential `value` JSON: `access` for an oauth login, `key` for an
/// API key. `None` when the value is missing or unreadable.
fn token_of_value(v: Option<&Value>) -> Option<String> {
    let Value::Text(json) = v? else {
        return None;
    };
    let json: serde_json::Value = serde_json::from_str(json).ok()?;
    for key in ["access", "key"] {
        if let Some(t) = json.get(key).and_then(serde_json::Value::as_str)
            && !t.is_empty()
        {
            return Some(t.to_owned());
        }
    }
    None
}

/// `(integration, label)` of the active credentials of the db at `path`.
pub(crate) async fn active_labels(path: &Path) -> Result<Vec<(String, String)>> {
    let tables = read_tables(&DbCopy::of(path)?.db).await?;
    let text = |v: Option<&Value>| match v {
        Some(Value::Text(t)) => t.clone(),
        _ => String::new(),
    };
    Ok(tables
        .iter()
        .filter(|t| t.name == "credential")
        .flat_map(|t| {
            t.rows
                .iter()
                .filter(|r| truthy(t.get(r, "active")))
                .map(|r| (text(t.get(r, "integration_id")), text(t.get(r, "label"))))
        })
        .collect())
}

/// What the run's db should hold: the owner's logins, but a token the run's own opencode
/// refreshed stays, and so does the run's active login while it still exists.
///
/// A credential is the run's own only when its OAuth token expires strictly later: its
/// `time_updated` says nothing, as `opencode auth switch` bumps it on every row. The account
/// tables, which a switch does not touch, go by `time_updated`.
fn merged(owner: &Table, run: &Table) -> Table {
    let mut out = owner.clone();
    if owner.name == "account_state" {
        let id = run
            .rows
            .first()
            .and_then(|r| run.get(r, "active_account_id"));
        // the caller drops a kept id that the owner no longer has
        if id.is_some_and(|v| !matches!(v, Value::Null))
            && let Some(rows) = run.rows.iter().map(|r| owner.adopt(run, r)).collect()
        {
            out.rows = rows;
        }
        return out;
    }
    for row in &mut out.rows {
        let Some(mine) = run.find(&owner.key(row)) else {
            continue;
        };
        if owner.name == "credential" {
            let newer = expiry(run.get(mine, "value"))
                .zip(expiry(owner.get(row, "value")))
                .is_some_and(|(mine, theirs)| mine > theirs);
            if newer {
                for col in ["value", "time_updated"] {
                    if let (Some(i), Some(v)) = (owner.col(col), run.get(mine, col)) {
                        row[i] = v.clone();
                    }
                }
            }
        } else if number(run.get(mine, "time_updated")) > number(owner.get(row, "time_updated"))
            && let Some(mine) = owner.adopt(run, mine)
        {
            *row = mine;
        }
    }
    let Some(active) = owner.col("active") else {
        return out;
    };
    // one active login per integration; control accounts have one in all
    let group = |t: &Table, r: &[Value]| t.get(r, "integration_id").cloned();
    let kept: Vec<(Option<Value>, Vec<Value>)> = run
        .rows
        .iter()
        .filter(|r| truthy(run.get(r, "active")))
        .map(|r| (group(run, r), run.key(r)))
        .filter(|(g, k)| out.find(k).is_some_and(|r| group(&out, r) == *g))
        .collect();
    let inactive = match owner.name {
        "control_account" => Value::Integer(0),
        _ => Value::Null,
    };
    let rows = out.rows.clone();
    for (row, was) in out.rows.iter_mut().zip(&rows) {
        let g = group(owner, was);
        let Some((_, keep)) = kept.iter().find(|(k, _)| *k == g) else {
            continue;
        };
        let key = owner.key(was);
        let mine = run.find(&key).and_then(|r| run.get(r, "active"));
        row[active] = if key == *keep {
            mine.cloned().unwrap_or(Value::Integer(1))
        } else {
            mine.filter(|v| !truthy(Some(v)))
                .or(Some(&was[active]).filter(|v| !truthy(Some(v))))
                .cloned()
                .unwrap_or_else(|| inactive.clone())
        };
    }
    out
}

/// Bring the credential tables of `target` to the owner's, in one transaction. `keep` is for a
/// run's db (see [`merged`]). Nothing is written when nothing differs.
async fn sync(owner: &[Table], target: &Path, keep: bool) -> Result<()> {
    let have = read_tables(&DbCopy::of(target)?.db).await?;
    let find = |name: &str| have.iter().find(|t| t.name == name);
    let owner: Vec<Table> = owner
        .iter()
        .map(|o| find(o.name).map_or_else(|| o.clone(), |h| o.shared(h)))
        .collect();
    let mut want: Vec<Table> = owner
        .iter()
        .map(|o| match find(o.name) {
            Some(h) if keep => merged(o, h),
            _ => o.clone(),
        })
        .collect();
    // a kept active account that the owner signed out of
    let accounts = want.iter().find(|t| t.name == "account").cloned();
    if let Some(state) = want.iter_mut().find(|t| t.name == "account_state")
        && let Some(accounts) = accounts
        && state.rows.iter().any(|r| {
            state.get(r, "active_account_id").is_some_and(|id| {
                !matches!(id, Value::Null) && accounts.find(std::slice::from_ref(id)).is_none()
            })
        })
        && let Some(o) = owner.iter().find(|t| t.name == "account_state")
    {
        *state = o.clone();
    }
    want.retain(|w| !find(w.name).is_some_and(|h| w.same(h)));
    if want.is_empty() {
        return Ok(());
    }
    let dst = open(target).await?;
    dst.execute("BEGIN", ()).await?;
    let res = async {
        for t in &want {
            dst.execute(&format!("DELETE FROM {}", t.name), ()).await?;
            let names = t
                .cols
                .iter()
                .map(|c| format!("\"{c}\""))
                .collect::<Vec<_>>()
                .join(", ");
            let marks = (1..=t.cols.len())
                .map(|i| format!("?{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("INSERT INTO {} ({names}) VALUES ({marks})", t.name);
            for v in &t.rows {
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

fn locked(e: &Error) -> bool {
    match e {
        Error::Busy(_) => true,
        Error::Db(m) => m.contains("Locking error") || m.contains("database is locked"),
        _ => false,
    }
}

/// [`sync`] of a run's db, tried again for `wait` while another process holds it: a relaunch
/// can get here before the opencode it replaces has exited.
async fn sync_run(owner: &[Table], db: &Path, wait: Duration) -> Result<()> {
    let end = tokio::time::Instant::now() + wait;
    loop {
        match sync(owner, db, true).await {
            Err(e) if locked(&e) && tokio::time::Instant::now() < end => {
                tokio::time::sleep(LOCK_PAUSE).await;
            }
            done => return done,
        }
    }
}

/// The databases of a launch: the seed, and the run's own db, both with the owner's current
/// logins. When the owner's db cannot be read, the run goes on with what it has.
pub async fn prepare_dbs(
    paths: &Paths,
    oc_bin: &Path,
    timeout: Duration,
    run_dir: &Path,
) -> Result<()> {
    prepare_dbs_within(paths, oc_bin, timeout, run_dir, LOCK_WAIT).await
}

/// [`prepare_dbs`], waiting at most `lock_wait` for a held run db.
pub async fn prepare_dbs_within(
    paths: &Paths,
    oc_bin: &Path,
    timeout: Duration,
    run_dir: &Path,
    lock_wait: Duration,
) -> Result<()> {
    // launches share the seed
    static SEED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let one = SEED.lock().await;
    let seed = seed_db_path(paths);
    let run_db = super::driver::run_db(run_dir);
    if !nonempty(&seed)
        && let Err(e) = rebuild_seed(paths, oc_bin, timeout).await
    {
        if !nonempty(&run_db) {
            return Err(e);
        }
        tracing::warn!(error = %e, "cannot build the opencode seed; the run keeps its db");
    }
    let owner = owner_logins(paths).await.unwrap_or_else(|e| {
        tracing::warn!(error = %e, "cannot read the owner's opencode db");
        None
    });
    if let Some(owner) = &owner
        && nonempty(&seed)
        && let Err(e) = sync(owner, &seed, false).await
    {
        tracing::warn!(error = %e, "cannot refresh the logins of the opencode seed");
    }
    copy_seed_into(run_dir, &seed)?;
    // the run's db is its own: a wait for it must not hold other launches
    drop(one);
    if let Some(owner) = &owner
        && let Err(e) = sync_run(owner, &run_db, lock_wait).await
    {
        tracing::warn!(
            error = %e,
            run = %run_dir.display(),
            "cannot refresh the logins of the run's opencode db: its logins may be old"
        );
    }
    Ok(())
}

/// The credentials only one of the seed and the owner has; `None` when both have the same.
/// Ids only: a refreshed token or a switch is brought over by the next launch.
pub async fn seed_drift(paths: &Paths, seed: &Path) -> Result<Option<String>> {
    let Some(owner) = owner_logins(paths).await? else {
        return Ok(None);
    };
    let have = read_tables(&DbCopy::of(seed)?.db).await?;
    let ids = |tables: &[Table]| -> Vec<String> {
        tables
            .iter()
            .filter(|t| t.name == "credential")
            .flat_map(|t| t.rows.iter().filter_map(|r| t.get(r, "id")))
            .filter_map(|v| match v {
                Value::Text(id) => Some(id.clone()),
                _ => None,
            })
            .collect()
    };
    let (theirs, ours) = (ids(&owner), ids(&have));
    let new: Vec<&String> = theirs.iter().filter(|id| !ours.contains(id)).collect();
    let gone: Vec<&String> = ours.iter().filter(|id| !theirs.contains(id)).collect();
    if new.is_empty() && gone.is_empty() {
        return Ok(None);
    }
    let (n, g) = (new.len(), gone.len());
    let ids: Vec<&str> = new.into_iter().chain(gone).map(String::as_str).collect();
    Ok(Some(format!(
        "{n} credentials only at the owner, {g} only in the seed ({})",
        ids.join(", ")
    )))
}
