//! Spike: what Turso =0.8.4 MVCC does with the fleet schema. Every db is a temp file.
//!
//! `writer|switch|ro|crash|vacuum|convert|alter|txn DB` run one check; `all DIR` runs them all.
//! Results are recorded in `docs/spikes/mvcc.md`.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::store::turso::TursoStore;
use turso::{Builder, Connection, Value};

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Wal,
    Mvcc,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Wal => "wal",
            Mode::Mvcc => "mvcc",
        }
    }
}

struct Check {
    name: &'static str,
    pass: Option<bool>,
    detail: String,
}

impl Check {
    fn new(name: &'static str, pass: bool, detail: String) -> Check {
        Check {
            name,
            pass: Some(pass),
            detail,
        }
    }

    fn passed(&self) -> bool {
        self.pass == Some(true)
    }

    fn print(&self) {
        let status = match self.pass {
            Some(true) => "PASS",
            Some(false) => "FAIL",
            None => "INFO",
        };
        println!("{}: {status} {}", self.name, self.detail);
    }
}

fn yn(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}

/// The builder `TursoStore` uses (0.5.0 too): vacuum enabled, nothing about MVCC.
async fn plain_open(path: &Path, read_only: bool) -> turso::Result<Connection> {
    Builder::new_local(&path.to_string_lossy())
        .experimental_vacuum(true)
        .read_only(read_only)
        .build()
        .await?
        .connect()
}

/// Rows of a statement as values of the first column.
async fn column(c: &Connection, sql: &str) -> turso::Result<Vec<Value>> {
    let mut rows = c.query(sql, ()).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(row.get_value(0)?);
    }
    Ok(out)
}

async fn int(c: &Connection, sql: &str) -> turso::Result<i64> {
    Ok(match column(c, sql).await?.first() {
        Some(Value::Integer(n)) => *n,
        _ => 0,
    })
}

async fn text(c: &Connection, sql: &str) -> turso::Result<String> {
    Ok(match column(c, sql).await?.first() {
        Some(Value::Text(s)) => s.clone(),
        other => format!("{other:?}"),
    })
}

async fn set_mode(c: &Connection, mode: Mode) -> turso::Result<()> {
    column(c, &format!("PRAGMA journal_mode = '{}'", mode.name())).await?;
    let got = text(c, "PRAGMA journal_mode").await?;
    if got != mode.name() {
        return Err(turso::Error::Error(format!(
            "journal_mode reads back {got}, wanted {}",
            mode.name()
        )));
    }
    Ok(())
}

async fn open_mode(path: &Path, mode: Mode, read_only: bool) -> turso::Result<Connection> {
    let c = plain_open(path, read_only).await?;
    if read_only || text(&c, "PRAGMA journal_mode").await? == mode.name() {
        return Ok(c);
    }
    set_mode(&c, mode).await?;
    // Never write on the connection that switched: see `check_switch`.
    drop(c);
    plain_open(path, false).await
}

const INSERT: &str = "INSERT INTO events (ts, kind, judgment, payload) VALUES (0, 'spike', 0, 'x')";

async fn insert(c: &Connection) -> turso::Result<i64> {
    c.execute(INSERT, ()).await?;
    Ok(c.last_insert_rowid())
}

/// Child process body: one row per 10 ms, each id printed after its commit.
async fn writer(db: &Path, mode: Mode) -> turso::Result<()> {
    let c = open_mode(db, mode, false).await?;
    let out = std::io::stdout();
    loop {
        let id = insert(&c).await?;
        let mut h = out.lock();
        if writeln!(h, "{id}").and_then(|()| h.flush()).is_err() {
            return Ok(());
        }
        drop(h);
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn spawn_writer(db: &Path, mode: Mode) -> Child {
    Command::new(std::env::current_exe().expect("current_exe"))
        .arg("writer")
        .arg(db)
        .args(["--mode", mode.name()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn writer")
}

/// A running writer child and the last id it printed.
struct Writer {
    child: Child,
    last: Arc<AtomicI64>,
    reader: Option<JoinHandle<()>>,
}

impl Writer {
    /// Spawn and wait for the first committed row.
    fn start(db: &Path, mode: Mode) -> Result<Writer, String> {
        let mut child = spawn_writer(db, mode);
        let stdout = child.stdout.take().expect("piped");
        let last = Arc::new(AtomicI64::new(0));
        let seen = last.clone();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(id) = line.parse() {
                    seen.store(id, Ordering::SeqCst);
                }
            }
        });
        let mut w = Writer {
            child,
            last,
            reader: Some(reader),
        };
        let first = w.last();
        for _ in 0..1000 {
            if w.last() > first {
                return Ok(w);
            }
            if w.child.try_wait().ok().flatten().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Err(format!("writer never committed: {}", w.stop().1))
    }

    fn last(&self) -> i64 {
        self.last.load(Ordering::SeqCst)
    }

    /// SIGKILL; returns (last printed id, stderr, preceded by the exit status if it had died).
    fn stop(mut self) -> (i64, String) {
        let died = self.child.try_wait().ok().flatten();
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(r) = self.reader.take() {
            let _ = r.join();
        }
        let mut err = String::new();
        if let Some(mut e) = self.child.stderr.take() {
            let _ = e.read_to_string(&mut err);
        }
        let err = match died {
            Some(s) => format!("writer died ({s}) {}", err.trim()),
            None => String::new(),
        };
        (self.last(), err)
    }
}

fn is_busy(e: &turso::Error) -> bool {
    let msg = e.to_string().to_lowercase();
    matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
        || msg.contains("busy")
        || msg.contains("lock")
}

/// One read-only cycle: open, `max(id)`, close. The error says which step failed.
async fn read_max(db: &Path) -> Result<i64, (&'static str, turso::Error)> {
    let c = plain_open(db, true).await.map_err(|e| ("open", e))?;
    int(&c, "SELECT max(id) FROM events")
        .await
        .map_err(|e| ("query", e))
}

async fn check_ro(db: &Path, mode: Mode, n: usize) -> Check {
    let name = match mode {
        Mode::Mvcc => "RO",
        Mode::Wal => "RO_WAL_BASELINE",
    };
    let w = match Writer::start(db, mode) {
        Ok(w) => w,
        Err(e) => return Check::new(name, false, e),
    };
    let began = w.last();
    let (mut errors, mut busy, mut decreases) = (0, 0, 0);
    let (mut prev, mut worst_lag) = (0, 0);
    let mut first_error = String::new();
    for _ in 0..n {
        let printed = w.last();
        match read_max(db).await {
            Ok(max) => {
                decreases += usize::from(max < prev);
                prev = max;
                worst_lag = worst_lag.max(printed - max);
            }
            Err((step, e)) => {
                errors += 1;
                busy += usize::from(is_busy(&e));
                if first_error.is_empty() {
                    first_error = format!("{step}: {e}");
                }
            }
        }
    }
    let (last, died) = w.stop();
    let pass = errors == 0 && decreases == 0 && died.is_empty();
    let mut detail = format!(
        "cycles={n} errors={errors} busy_or_locked={busy} decreases={decreases} \
         worst_lag={worst_lag} rows_written_during_run={}",
        last - began
    );
    if !first_error.is_empty() {
        detail += &format!(" first_error=\"{first_error}\"");
    }
    if !died.is_empty() {
        detail += &format!(" {died}");
    }
    let mut check = Check::new(name, pass, detail);
    if mode == Mode::Wal {
        check.detail = format!("errors_free={} {}", yn(pass), check.detail);
        check.pass = None;
    }
    check
}

/// Reopen read-write, require `integrity_check` = ok, return max(id).
async fn verify(db: &Path, mode: Mode) -> Result<i64, String> {
    let c = open_mode(db, mode, false)
        .await
        .map_err(|e| format!("reopen: {e}"))?;
    let ok = text(&c, "PRAGMA integrity_check")
        .await
        .map_err(|e| format!("integrity_check: {e}"))?;
    if ok != "ok" {
        return Err(format!("integrity_check: {ok}"));
    }
    int(&c, "SELECT max(id) FROM events")
        .await
        .map_err(|e| format!("max(id): {e}"))
}

async fn check_crash(db: &Path, rounds: usize) -> Check {
    let mut max = 0;
    let mut printed = 0;
    for round in 0..rounds {
        let fail = |e: String| Check::new("CRASH", false, format!("round {}: {e}", round + 1));
        let w = match Writer::start(db, Mode::Mvcc) {
            Ok(w) => w,
            Err(e) => return fail(e),
        };
        // 1 to 3 s, spread across the rounds.
        std::thread::sleep(Duration::from_millis(1000 + (round as u64 * 737) % 2001));
        let (last, died) = w.stop();
        if !died.is_empty() {
            return fail(died);
        }
        printed = last;
        max = match verify(db, Mode::Mvcc).await {
            Ok(m) => m,
            Err(e) => return fail(e),
        };
        if max < printed {
            return fail(format!("max(id)={max} < last printed {printed}"));
        }
    }
    Check::new(
        "CRASH",
        true,
        format!("rounds={rounds} last_printed={printed} max_id={max}"),
    )
}

/// One `VACUUM INTO` while the writer runs, then the output is opened and checked.
async fn vacuum_once(db: &Path, out: &Path, w: &Writer, checkpoint: bool) -> Result<(), String> {
    let began = w.last();
    let c = open_mode(db, Mode::Mvcc, false)
        .await
        .map_err(|e| format!("open source: {e}"))?;
    if checkpoint {
        column(&c, "PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .map_err(|e| format!("wal_checkpoint: {e}"))?;
    }
    let quoted = out.to_string_lossy().replace('\'', "''");
    c.execute(&format!("VACUUM INTO '{quoted}'"), ())
        .await
        .map_err(|e| format!("VACUUM INTO: {e}"))?;
    drop(c);
    let o = plain_open(out, false)
        .await
        .map_err(|e| format!("open output: {e}"))?;
    let ok = text(&o, "PRAGMA integrity_check")
        .await
        .map_err(|e| format!("output integrity_check: {e}"))?;
    if ok != "ok" {
        return Err(format!("output integrity_check: {ok}"));
    }
    let rows = int(&o, "SELECT count(*) FROM events")
        .await
        .map_err(|e| format!("output count: {e}"))?;
    if rows < began {
        return Err(format!("output has {rows} rows, {began} at vacuum start"));
    }
    Ok(())
}

async fn vacuum_variant(db: &Path, checkpoint: bool) -> Result<(), String> {
    let w = Writer::start(db, Mode::Mvcc)?;
    let variant = if checkpoint { "ckpt" } else { "plain" };
    let mut result = Ok(());
    for n in 1..=10 {
        let mut name = db.as_os_str().to_owned();
        name.push(format!(".{variant}-{n}"));
        result = vacuum_once(db, Path::new(&name), &w, checkpoint)
            .await
            .map_err(|e| format!("run {n}: {e}"));
        if result.is_err() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let (_, died) = w.stop();
    if died.is_empty() { result } else { Err(died) }
}

/// The check, and whether the checkpoint variant was needed (plain failed).
async fn check_vacuum(db: &Path) -> (Check, bool) {
    match vacuum_variant(db, false).await {
        Ok(()) => (Check::new("VACUUM", true, "plain 10/10".into()), false),
        Err(plain) => match vacuum_variant(db, true).await {
            Ok(()) => (
                Check::new(
                    "VACUUM",
                    true,
                    format!("checkpoint 10/10; plain failed: {plain}"),
                ),
                true,
            ),
            Err(ckpt) => (
                Check::new(
                    "VACUUM",
                    false,
                    format!("plain failed: {plain}; checkpoint failed: {ckpt}"),
                ),
                true,
            ),
        },
    }
}

async fn count(c: &Connection) -> turso::Result<i64> {
    int(c, "SELECT count(*) FROM events").await
}

/// Are rows written on the connection that switched to MVCC still there after a reopen?
async fn check_switch(db: &Path) -> Check {
    let r = async {
        let c = plain_open(db, false).await?;
        set_mode(&c, Mode::Mvcc).await?;
        for _ in 0..100 {
            insert(&c).await?;
        }
        let seen = count(&c).await?;
        drop(c);
        let c = plain_open(db, false).await?;
        Ok::<_, turso::Error>((seen, count(&c).await?))
    }
    .await;
    let (pass, detail) = match r {
        Ok((seen, kept)) => (
            kept == 100,
            format!("same connection: {seen}/100 rows before close, {kept}/100 after reopen"),
        ),
        Err(e) => (false, e.to_string()),
    };
    Check::new("WRITE_ON_SWITCHING_CONNECTION", pass, detail)
}

async fn convert(db: &Path, downgrade: &mut bool) -> Result<String, String> {
    let step = |s: &'static str| move |e: turso::Error| format!("{s}: {e}");
    let c = open_mode(db, Mode::Mvcc, false)
        .await
        .map_err(step("wal to mvcc"))?;
    for _ in 0..100 {
        insert(&c).await.map_err(step("insert under mvcc"))?;
    }
    drop(c);

    // The plain open goes first, so the rows may still be only in the MVCC log.
    let plain = async {
        let p = plain_open(db, false).await?;
        Ok::<_, turso::Error>((count(&p).await?, text(&p, "PRAGMA journal_mode").await?))
    }
    .await;
    *downgrade = matches!(plain, Ok((100, _)));
    let plain = match plain {
        Ok((n, m)) => format!("plain open read {n}/100 rows, journal_mode={m}"),
        Err(e) => format!("plain open failed: {e}"),
    };

    let c = plain_open(db, false).await.map_err(step("mvcc reopen"))?;
    let mode = text(&c, "PRAGMA journal_mode")
        .await
        .map_err(step("mvcc reopen mode"))?;
    let rows = count(&c).await.map_err(step("mvcc reopen count"))?;
    if mode != "mvcc" || rows != 100 {
        return Err(format!("mvcc reopen: mode={mode} rows={rows}; {plain}"));
    }
    set_mode(&c, Mode::Wal).await.map_err(step("mvcc to wal"))?;
    drop(c);
    let c = plain_open(db, false).await.map_err(step("wal reopen"))?;
    let mode = text(&c, "PRAGMA journal_mode")
        .await
        .map_err(step("wal reopen mode"))?;
    let rows = count(&c).await.map_err(step("wal reopen count"))?;
    if mode != "wal" || rows != 100 {
        return Err(format!("wal reopen: mode={mode} rows={rows}; {plain}"));
    }
    Ok(format!("wal->mvcc->wal kept 100 rows; {plain}"))
}

/// The check, and whether a plain open of the MVCC file reads the rows.
async fn check_convert(db: &Path) -> (Check, bool) {
    let mut downgrade = false;
    let check = match convert(db, &mut downgrade).await {
        Ok(d) => Check::new("CONVERT", true, d),
        Err(d) => Check::new("CONVERT", false, d),
    };
    (check, downgrade)
}

/// Run statements on one MVCC connection; the first error, if any, is printed.
async fn mvcc_statements(db: &Path, name: &str, stmts: &[&str]) -> bool {
    let r = async {
        let c = open_mode(db, Mode::Mvcc, false).await?;
        for s in stmts {
            c.execute(s, ()).await?;
        }
        Ok::<_, turso::Error>(())
    }
    .await;
    if let Err(e) = &r {
        println!("{name}: INFO {e}");
    }
    r.is_ok()
}

async fn check_alter(db: &Path) -> bool {
    mvcc_statements(
        db,
        "MIGRATE_IN_MVCC_ERROR",
        &[
            "ALTER TABLE runs ADD COLUMN spike_x TEXT",
            "CREATE TABLE spike_t (a INTEGER)",
        ],
    )
    .await
}

async fn begin_concurrent(db: &Path) -> turso::Result<String> {
    let database = Builder::new_local(&db.to_string_lossy())
        .experimental_vacuum(true)
        .build()
        .await?;
    let (a, b) = (database.connect()?, database.connect()?);
    set_mode(&a, Mode::Mvcc).await?;
    let before = count(&a).await?;
    a.execute("BEGIN CONCURRENT", ()).await?;
    b.execute("BEGIN CONCURRENT", ()).await?;
    let mut out = String::new();
    for (label, c) in [("a", &a), ("b", &b)] {
        match c.execute(INSERT, ()).await {
            Ok(_) => out += &format!("{label}.insert=ok "),
            Err(e) => out += &format!("{label}.insert=\"{e}\" "),
        }
    }
    for (label, c) in [("a", &a), ("b", &b)] {
        match c.execute("COMMIT", ()).await {
            Ok(_) => out += &format!("{label}.commit=ok "),
            Err(e) => out += &format!("{label}.commit=\"{e}\" "),
        }
    }
    Ok(format!("{out}rows_added={}", count(&a).await? - before))
}

async fn check_txn(db: &Path) -> bool {
    let ok = mvcc_statements(
        db,
        "IMMEDIATE_IN_MVCC_ERROR",
        &["BEGIN IMMEDIATE", INSERT, "COMMIT"],
    )
    .await;
    match begin_concurrent(db).await {
        Ok(d) => println!("BEGIN_CONCURRENT: INFO {d}"),
        Err(e) => println!("BEGIN_CONCURRENT: INFO {e}"),
    }
    ok
}

/// Make the db (real v7 schema through the real `migrate`) unless it exists.
async fn ensure_base(db: &Path) -> fleet_orchestrator::Result<()> {
    if !db.exists() {
        drop(TursoStore::open(db, Arc::new(SystemClock)).await?);
    }
    Ok(())
}

async fn fresh(dir: &Path, name: &str) -> PathBuf {
    let db = dir.join(format!("{name}.db"));
    assert!(!db.exists(), "{} exists; use an empty DIR", db.display());
    ensure_base(&db).await.expect("base db");
    db
}

async fn enable(db: &Path) -> Check {
    let r = async {
        let c = plain_open(db, false).await?;
        set_mode(&c, Mode::Mvcc).await
    }
    .await;
    match r {
        Ok(()) => Check::new(
            "MVCC_ENABLE",
            true,
            "PRAGMA journal_mode = 'mvcc' (no builder flag; 0.8.4 has no experimental_mvcc)".into(),
        ),
        Err(e) => Check::new("MVCC_ENABLE", false, e.to_string()),
    }
}

async fn all(dir: &Path) {
    let enabled = enable(&fresh(dir, "enable").await).await;
    enabled.print();
    if !enabled.passed() {
        println!("DECISION: wal");
        return;
    }
    check_switch(&fresh(dir, "switch").await).await.print();
    let ro = check_ro(&fresh(dir, "ro").await, Mode::Mvcc, 1000).await;
    ro.print();
    check_ro(&fresh(dir, "ro-wal").await, Mode::Wal, 1000)
        .await
        .print();
    let crash = check_crash(&fresh(dir, "crash").await, 20).await;
    crash.print();
    let (vacuum, needs) = check_vacuum(&fresh(dir, "vacuum").await).await;
    vacuum.print();
    println!("VACUUM_NEEDS_CHECKPOINT: {}", yn(needs));
    let (conv, downgrade) = check_convert(&fresh(dir, "convert").await).await;
    conv.print();
    println!("DOWNGRADE_PLAIN_OPEN: {}", yn(downgrade));
    let alter = check_alter(&fresh(dir, "alter").await).await;
    println!("MIGRATE_IN_MVCC: {}", yn(alter));
    let txn = check_txn(&fresh(dir, "txn").await).await;
    println!("IMMEDIATE_IN_MVCC: {}", yn(txn));
    let mvcc = [&ro, &crash, &vacuum, &conv].iter().all(|c| c.passed());
    println!("DECISION: {}", if mvcc { "mvcc" } else { "wal" });
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let usage = "usage: mvcc_spike writer|switch|ro|crash|vacuum|convert|alter|txn DB [--mode wal|mvcc] | all DIR";
    let (Some(cmd), Some(path)) = (args.first(), args.get(1)) else {
        eprintln!("{usage}");
        std::process::exit(2);
    };
    let path = PathBuf::from(path);
    let mode = match args.get(2..) {
        Some([f, m]) if f == "--mode" && m == "wal" => Mode::Wal,
        _ => Mode::Mvcc,
    };
    if cmd == "all" {
        return all(&path).await;
    }
    ensure_base(&path).await.expect("base db");
    match cmd.as_str() {
        "writer" => {
            if let Err(e) = writer(&path, mode).await {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
        "switch" => check_switch(&path).await.print(),
        "ro" => check_ro(&path, mode, 1000).await.print(),
        "crash" => check_crash(&path, 20).await.print(),
        "vacuum" => {
            let (check, needs) = check_vacuum(&path).await;
            check.print();
            println!("VACUUM_NEEDS_CHECKPOINT: {}", yn(needs));
        }
        "convert" => {
            let (check, downgrade) = check_convert(&path).await;
            check.print();
            println!("DOWNGRADE_PLAIN_OPEN: {}", yn(downgrade));
        }
        "alter" => println!("MIGRATE_IN_MVCC: {}", yn(check_alter(&path).await)),
        "txn" => println!("IMMEDIATE_IN_MVCC: {}", yn(check_txn(&path).await)),
        _ => {
            eprintln!("{usage}");
            std::process::exit(2);
        }
    }
}
