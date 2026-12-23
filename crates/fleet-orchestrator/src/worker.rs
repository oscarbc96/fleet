//! Worker side of the protocol: report gate, status file, `set`/`ask`/`report` flow, and the
//! pure decision the store applies per spool entry.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::Value;
use uuid::Uuid;

use crate::paths::Paths;
use crate::protocol::{
    AskParams, ERR_BAD_PARAMS, ERR_REFUSED_TRANSITION, ERR_REPORT_GATE, ERR_STALE_LAUNCH,
    ERR_UNKNOWN_METHOD, HookStatusParams, ReportParams, RpcError, SetParams,
};
use crate::redact::redact;
use crate::rpc::client::{Client, ClientError, ConnectError};
use crate::spool::{self, ApplyResult, SpoolEntry, SpoolOp};
use crate::state::WorkerState;
use crate::store::{Store, Verdict};

pub const OUTSIDE_WORKER: &str = "FLEET_RUN unset (only inside a fleet worker)";
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{reason}")]
pub struct GateError {
    pub reason: String,
}

fn gate_err(reason: String) -> GateError {
    GateError { reason }
}

/// No evidence, no review. The check itself lives in `store::gate`, the one copy the store
/// rechecks on every `set`; this wrapper only gives the CLI its error type.
pub fn report_gate(run_dir: &Path, launch_started: Timestamp) -> Result<(), GateError> {
    crate::store::gate::report_gate(run_dir, launch_started).map_err(gate_err)
}

/// The word the status file's first line carries.
pub fn worker_word(s: WorkerState) -> &'static str {
    match s {
        WorkerState::Working => "working",
        WorkerState::Blocked => "blocked",
        WorkerState::Review => "review",
        WorkerState::Done => "done",
        WorkerState::Failed => "failed",
    }
}

/// Status file in the bash format: line 1 the state, line 2 `YYYY-MM-DD HH:MM:SS <note>`.
pub fn write_status(
    run_dir: &Path,
    state: WorkerState,
    note: &str,
    now: Timestamp,
) -> crate::Result<()> {
    let stamp = now
        .to_zoned_datetime(TimeZone::system())
        .strftime("%Y-%m-%d %H:%M:%S")
        .to_string();
    let body = format!("{}\n{} {}\n", worker_word(state), stamp, note);
    atomic_write(&run_dir.join("status"), body.as_bytes())
}

pub fn atomic_write(path: &Path, data: &[u8]) -> crate::Result<()> {
    let io = |source| crate::Error::Io {
        path: path.to_path_buf(),
        source,
    };
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    let mut f = std::fs::File::create(&tmp).map_err(io)?;
    f.write_all(data).map_err(io)?;
    f.sync_all().map_err(io)?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        io(e)
    })
}

/// Launch start time recorded by spawn in `meta.json` (`launch_started`). Absent is `None`;
/// present but unparseable is an error (the age check must not be silently skipped).
pub fn launch_started(run_dir: &Path) -> Result<Option<Timestamp>, String> {
    let Ok(bytes) = std::fs::read(run_dir.join("meta.json")) else {
        return Ok(None);
    };
    let Ok(meta) = serde_json::from_slice::<Value>(&bytes) else {
        return Err(format!("{}/meta.json is not valid JSON", run_dir.display()));
    };
    let Some(raw) = meta.get("launch_started").and_then(Value::as_str) else {
        return Ok(None);
    };
    if let Ok(ts) = raw.parse::<Timestamp>() {
        return Ok(Some(ts));
    }
    jiff::fmt::strtime::parse("%Y-%m-%d %H:%M:%S", raw)
        .ok()
        .and_then(|t| t.to_datetime().ok())
        .and_then(|dt| dt.to_zoned_datetime(TimeZone::system()).ok())
        .map(|z| Some(z.timestamp()))
        .ok_or_else(|| format!("meta.json launch_started {raw:?} is not a timestamp"))
}

/// Environment spawn gives a worker tab.
#[derive(Debug, Clone)]
pub struct WorkerEnv {
    pub run_dir: PathBuf,
    pub launch_id: String,
    pub ticket: String,
}

impl WorkerEnv {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<WorkerEnv, String> {
        let get = |k: &str| get(k).filter(|v| !v.is_empty());
        let run = get("FLEET_RUN").ok_or_else(|| OUTSIDE_WORKER.to_string())?;
        Ok(WorkerEnv {
            run_dir: PathBuf::from(run),
            launch_id: get("FLEET_LAUNCH").unwrap_or_default(),
            ticket: get("FLEET_TICKET").unwrap_or_default(),
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Sent {
    Live,
    Spooled,
}

enum Live {
    Accepted,
    Refused(String),
    Unavailable,
}

fn try_live(paths: &Paths, op: &SpoolOp) -> Live {
    let mut c = match Client::connect(paths) {
        Ok(c) => c,
        Err(ConnectError::Down | ConnectError::Other(_) | ConnectError::VersionMismatch { .. }) => {
            return Live::Unavailable;
        }
    };
    // The daemon may hold a set/ask for a spawning run; read as long as the caller waits.
    if matches!(op, SpoolOp::Set(_) | SpoolOp::Ask(_)) {
        c = c.with_timeout(SET_TIMEOUT);
    }
    // `hook_status` is new in protocol 1.1: an older daemon would answer unknown method, and
    // would later fail to parse the spooled line. Spool it for a 1.1 fleetd to replay.
    if matches!(op, SpoolOp::Status(_)) && c.hello.protocol < (1, 1) {
        return Live::Unavailable;
    }
    // `opencode.event` arrived with protocol 1.3: an older daemon would answer unknown method
    // and later drop the spooled line as a bad one. Spool it for a newer fleetd to replay.
    if matches!(op, SpoolOp::OpencodeEvent(_)) && c.hello.protocol < (1, 3) {
        return Live::Unavailable;
    }
    let r: Result<Value, ClientError> = match op {
        SpoolOp::Set(p) => c.call("set", p),
        SpoolOp::Ask(p) => c.call("ask", p),
        SpoolOp::Report(p) => c.call("report", p),
        SpoolOp::Status(p) => c.call("hook_status", p),
        SpoolOp::OpencodeEvent(p) => c.call("opencode.event", p),
    };
    match r {
        Ok(_) => Live::Accepted,
        // Only the refusal codes are final; any other RPC error (unknown method, bad params,
        // store error) is the daemon's problem, so the entry is spooled for a later replay.
        Err(ClientError::Rpc(e))
            if matches!(
                e.code,
                ERR_REFUSED_TRANSITION | ERR_REPORT_GATE | ERR_STALE_LAUNCH
            ) =>
        {
            Live::Refused(e.message)
        }
        Err(_) => Live::Unavailable,
    }
}

/// Send one entry: live when fleetd answers within `timeout`, otherwise append to the spool
/// (daemon down, timeout, I/O error, version mismatch). Only a refusal from the daemon is an
/// error, and then nothing is spooled. A timed-out call may still have applied: the entry
/// uuid makes the later replay a no-op.
pub fn submit_within(paths: &Paths, entry: SpoolEntry, timeout: Duration) -> Result<Sent, String> {
    let (tx, rx) = std::sync::mpsc::channel();
    {
        let (paths, op) = (paths.clone(), entry.op.clone());
        std::thread::spawn(move || {
            let _ = tx.send(try_live(&paths, &op));
        });
    }
    match rx.recv_timeout(timeout) {
        Ok(Live::Accepted) => Ok(Sent::Live),
        Ok(Live::Refused(msg)) => Err(msg),
        Ok(Live::Unavailable) | Err(_) => {
            spool::append(&paths.spool_path, &entry).map_err(|e| e.to_string())?;
            Ok(Sent::Spooled)
        }
    }
}

pub fn submit(paths: &Paths, entry: SpoolEntry) -> Result<Sent, String> {
    submit_within(paths, entry, CONNECT_TIMEOUT)
}

/// `set` and `ask` may be held by the daemon while the run is still `spawning` (up to
/// [`SPAWN_WAIT`]); the client waits that long and a little more before it spools.
pub const SET_TIMEOUT: Duration = Duration::from_secs(35);

pub fn new_entry(op: SpoolOp, now: Timestamp) -> SpoolEntry {
    SpoolEntry {
        uuid: Uuid::new_v4(),
        ts: now,
        op,
    }
}

/// `set STATE [NOTE] [--verdict V]`. The status file is written only after the daemon
/// accepted the set or the entry reached the spool; a refused set leaves it untouched.
pub fn cmd_set(
    paths: &Paths,
    env: &WorkerEnv,
    state: WorkerState,
    note: &str,
    verdict: Option<Verdict>,
    now: Timestamp,
) -> Result<Sent, String> {
    gate(env, state)?;
    let note = redact(note);
    let uuid = Uuid::new_v4();
    let op = SpoolOp::Set(SetParams {
        run_dir: env.run_dir.to_string_lossy().into_owned(),
        launch_id: env.launch_id.clone(),
        state,
        note: Some(note.clone()),
        verdict,
        entry: uuid.to_string(),
    });
    let sent = submit_within(paths, SpoolEntry { uuid, ts: now, op }, SET_TIMEOUT)?;
    write_status(&env.run_dir, state, &note, now).map_err(|e| e.to_string())?;
    Ok(sent)
}

/// `ask QUESTION`: `set blocked` with the question as note, sent as method `ask`.
pub fn cmd_ask(
    paths: &Paths,
    env: &WorkerEnv,
    question: &str,
    now: Timestamp,
) -> Result<Sent, String> {
    let question = redact(question);
    let uuid = Uuid::new_v4();
    let op = SpoolOp::Ask(AskParams {
        run_dir: env.run_dir.to_string_lossy().into_owned(),
        launch_id: env.launch_id.clone(),
        question: question.clone(),
        entry: uuid.to_string(),
    });
    let sent = submit_within(paths, SpoolEntry { uuid, ts: now, op }, SET_TIMEOUT)?;
    write_status(&env.run_dir, WorkerState::Blocked, &question, now).map_err(|e| e.to_string())?;
    Ok(sent)
}

/// `report [FILE|-]`: store the report atomically (when given), then register it.
pub fn cmd_report(
    paths: &Paths,
    env: &WorkerEnv,
    content: Option<&[u8]>,
    now: Timestamp,
) -> Result<Sent, String> {
    let uuid = Uuid::new_v4();
    // Stage the file; it only becomes report.md once the daemon accepted or the entry is spooled.
    // The name carries the entry: a linked run forwards this content while it is still staged.
    let staged = match content {
        Some(c) => {
            let tmp = env.run_dir.join(format!("report.md.new.{uuid}"));
            atomic_write(&tmp, c).map_err(|e| e.to_string())?;
            Some(tmp)
        }
        None => None,
    };
    let op = SpoolOp::Report(ReportParams {
        run_dir: env.run_dir.to_string_lossy().into_owned(),
        launch_id: env.launch_id.clone(),
        entry: uuid.to_string(),
    });
    let sent = submit(paths, SpoolEntry { uuid, ts: now, op });
    if let Some(tmp) = staged {
        let dest = env.run_dir.join("report.md");
        match &sent {
            Ok(_) => {
                std::fs::rename(&tmp, &dest).map_err(|e| format!("{}: {e}", dest.display()))?
            }
            Err(_) => {
                let _ = std::fs::remove_file(&tmp);
            }
        }
    }
    sent
}

fn gate(env: &WorkerEnv, state: WorkerState) -> Result<(), String> {
    if !matches!(state, WorkerState::Review | WorkerState::Done) {
        return Ok(());
    }
    // Without a recorded launch start the age check cannot run; the other checks still do.
    let started = launch_started(&env.run_dir)?.unwrap_or(Timestamp::UNIX_EPOCH);
    report_gate(&env.run_dir, started)
        .map_err(|e| format!("cannot set {}: {e}", worker_word(state)))
}

// ---- server side ----

/// Poll until the run at `run_dir` is out of `spawning`, or `wait` is over. Other states, an
/// unknown run and a failing lookup return at once: the apply decides what to say.
async fn wait_out_spawning(store: &dyn Store, run_dir: &str, wait: Duration) {
    let start = std::time::Instant::now();
    loop {
        match store.run_by_dir(run_dir).await {
            Ok(Some(r)) if r.state == crate::state::RunState::Spawning => {}
            _ => return,
        }
        if start.elapsed() >= wait {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// RPC error for a refused entry: stale launch is 1003, any other refusal 1001.
pub fn refusal_error(reason: String) -> RpcError {
    let code = if reason.starts_with("stale launch") {
        ERR_STALE_LAUNCH
    } else {
        ERR_REFUSED_TRANSITION
    };
    RpcError::new(code, reason)
}

/// Server handler for `set`, `ask` and `report`: the same `apply_spool_once` replay uses, so a
/// live call and its later replay can never apply twice.
pub async fn handle_rpc(store: &dyn Store, method: &str, params: Value) -> Result<Value, RpcError> {
    handle_rpc_with(store, method, params, None).await
}

/// [`handle_rpc`] with a hook for an applied `set`.
pub async fn handle_rpc_with(
    store: &dyn Store,
    method: &str,
    params: Value,
    hook: Option<&dyn spool::SetHook>,
) -> Result<Value, RpcError> {
    handle_rpc_waiting(store, method, params, hook, SPAWN_WAIT).await
}

/// How long a worker's `set` or `ask` waits for its run to leave `spawning`. A worker can
/// call before the daemon has recorded its tab as running.
pub const SPAWN_WAIT: Duration = Duration::from_secs(30);

/// [`handle_rpc_with`] with an explicit bound on the `spawning` wait.
pub async fn handle_rpc_waiting(
    store: &dyn Store,
    method: &str,
    params: Value,
    hook: Option<&dyn spool::SetHook>,
    spawn_wait: Duration,
) -> Result<Value, RpcError> {
    handle_rpc_gated(store, method, params, hook, spawn_wait, None).await
}

/// [`handle_rpc_waiting`] with the store apply of a `set` or `ask` held under `gate`.
pub async fn handle_rpc_gated(
    store: &dyn Store,
    method: &str,
    params: Value,
    hook: Option<&dyn spool::SetHook>,
    spawn_wait: Duration,
    gate: Option<&dyn spool::ApplyGate>,
) -> Result<Value, RpcError> {
    let bad = |e: serde_json::Error| RpcError::new(ERR_BAD_PARAMS, e.to_string());
    let (uuid, op) = match method {
        "set" => {
            let p: SetParams = serde_json::from_value(params).map_err(bad)?;
            (p.entry.clone(), SpoolOp::Set(p))
        }
        "ask" => {
            let p: AskParams = serde_json::from_value(params).map_err(bad)?;
            (p.entry.clone(), SpoolOp::Ask(p))
        }
        "report" => {
            let p: ReportParams = serde_json::from_value(params).map_err(bad)?;
            (p.entry.clone(), SpoolOp::Report(p))
        }
        "hook_status" => {
            let p: HookStatusParams = serde_json::from_value(params).map_err(bad)?;
            (p.entry.clone(), SpoolOp::Status(p))
        }
        "opencode.event" => {
            let p: crate::protocol::OpencodeEventParams =
                serde_json::from_value(params).map_err(bad)?;
            (p.entry.clone(), SpoolOp::OpencodeEvent(p))
        }
        _ => {
            return Err(RpcError::new(
                ERR_UNKNOWN_METHOD,
                format!("unknown method {method}"),
            ));
        }
    };
    if let SpoolOp::Set(SetParams { run_dir, .. }) | SpoolOp::Ask(AskParams { run_dir, .. }) = &op {
        wait_out_spawning(store, run_dir, spawn_wait).await;
    }
    match spool::apply_op_gated(store, &uuid.to_string(), op, None, hook, gate).await {
        Ok(ApplyResult::Applied | ApplyResult::AlreadyApplied) => {
            Ok(serde_json::json!({"ok": true}))
        }
        Ok(ApplyResult::Refused(reason)) => Err(refusal_error(reason)),
        Err(e) => Err(RpcError::new(-32000, e.to_string())),
    }
}
