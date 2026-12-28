//! [`Store`] on Turso (in-process, no sqlite3 binary). One serialized connection for all
//! reads and writes; every write method runs in one transaction. `backup` uses a second
//! connection of the same database so `VACUUM INTO` never waits on the writer lock.

use std::path::Path;
use std::sync::Arc;

use ::turso::{Builder, Connection, Database, Value};
use async_trait::async_trait;
use tokio::sync::{Mutex, watch};

use super::*;
use crate::Error;
use crate::clock::Clock;
use crate::state::{self, Cause, RunState, WorkerState};

/// Migrations by `PRAGMA user_version`: entry `i` takes the schema from version `i` to `i + 1`.
const MIGRATIONS: &[&str] = &[
    include_str!("schema.sql"),
    include_str!("schema_v2.sql"),
    include_str!("schema_v3.sql"),
    include_str!("schema_v4.sql"),
    include_str!("schema_v5.sql"),
    include_str!("schema_v6.sql"),
    // v7 (M5a). `runs.requires` is JSON `[{"source":"ticket"|"cli","requires":{...}}]`, NULL = none.
    // `pr_comments.comment_id` is `review:<id>` | `rc:<id>` | `ic:<id>`; `author_class` is
    // `trusted|other|bot|self`; `state` is `pending|followed|dismissed|ignored|discuss`.
    include_str!("schema_v7.sql"),
    // v8 (M5b). `runs.account` is the requested account (sticky); `launches.account` the account
    // used; `launches.claude_home` NULL = default home; `launches.session_id` NULL = the launch
    // id; `account_pins.scope` is `*` or `project:<p>`.
    include_str!("schema_v8.sql"),
    // v9 (M6a). `runs.host` is the worker host of a placed run. `hosts`, `placed_runs` are the
    // hub's; `link_runs`, `link_launches`, `link_outbox` a worker host's.
    include_str!("schema_v9.sql"),
    // v10 (named managers). `runs.manager` and `events.manager` NULL = the default manager.
    // A follower now names its project, so `manager:<p>` starts where the unnamed `manager` was.
    include_str!("schema_v10.sql"),
];

const RUN_COLS: &str = "id, project, ticket, kind, attempt, parent_run, state, exec, runtime, persona, model, effort, \
cwd, run_dir, rex_session, priority, enqueued_at, waiting_reason, review_sha, verdict, created_at, updated_at, \
prog_state, prog_kind, prog_msg, prog_at, pr, checks, checks_sha, ci_reruns, fix_rounds, merged_at, exec_host, stalled_at, limited_until, fail_kind, rounds, oc_session, requires, approvals, changes_requested, pr_rounds, account, switch_to, host, manager";

const LAUNCH_COLS: &str = "id, run_id, n, window_id, block_id, started_at, ended_at, verdict, messages, \
tokens_in, tokens_out, tokens_cache_read, tokens_cache_write, account, runtime, model, nudges, nudged_at, nudge_sig, \
oc_base, plugin_seen_at, round, claude_home, session_id, host";

impl From<::turso::Error> for Error {
    fn from(e: ::turso::Error) -> Self {
        match e {
            ::turso::Error::Constraint(m) => Error::Constraint(m),
            ::turso::Error::Busy(m) | ::turso::Error::BusySnapshot(m) => Error::Busy(m),
            e => Error::Db(e.to_string()),
        }
    }
}

pub struct TursoStore {
    db: Database,
    conn: Mutex<Conn>,
    /// Bumped after every commit that inserted an event.
    events: watch::Sender<u64>,
    clock: Arc<dyn Clock>,
    /// Test hook: fail the next `requeue_with_params` after its UPDATE, before its transition.
    #[cfg(feature = "test-hooks")]
    fail_requeue: std::sync::atomic::AtomicBool,
    /// Test hook: fail the next `apply_spool_linked` after its writes, before the commit.
    #[cfg(feature = "test-hooks")]
    fail_linked: std::sync::atomic::AtomicBool,
    #[cfg(feature = "test-hooks")]
    fail_manager: std::sync::atomic::AtomicBool,
    /// Test hook: fail the next `advance_cursor` of this consumer.
    #[cfg(feature = "test-hooks")]
    fail_advance: std::sync::Mutex<Option<String>>,
    /// A spool op to apply right before the next `hand_over` opens its transaction.
    #[cfg(feature = "test-hooks")]
    before_hand_over: std::sync::Mutex<Option<(String, SpoolOp)>>,
    /// Test hook: fail the next `update_run_params`.
    #[cfg(feature = "test-hooks")]
    fail_update_params: std::sync::atomic::AtomicBool,
    /// Test hook: fail the next `list_launches`.
    #[cfg(feature = "test-hooks")]
    fail_list_launches: std::sync::atomic::AtomicBool,
    /// Test hook: fail the next `transition`.
    #[cfg(feature = "test-hooks")]
    fail_transition: std::sync::atomic::AtomicBool,
    /// Test hook: the next `transition` or `transition_chain` commits and never returns.
    #[cfg(feature = "test-hooks")]
    stall_transition: std::sync::atomic::AtomicBool,
    /// Test hook: fail the next clearing of a waiting reason.
    #[cfg(feature = "test-hooks")]
    fail_clear_waiting: std::sync::atomic::AtomicBool,
    /// Test hook: another writer fails the run just before the next transition to `failed`.
    #[cfg(feature = "test-hooks")]
    lose_failure_race: std::sync::atomic::AtomicBool,
    /// Test hook: an event to write right after the next such call read the log.
    #[cfg(feature = "test-hooks")]
    late_event: std::sync::Mutex<Option<(LogRead, NewEvent)>>,
    /// Test hook: the cursor of every `events_after` call.
    #[cfg(feature = "test-hooks")]
    event_reads: std::sync::Mutex<Vec<EventId>>,
}

/// A read of the event log that a test can place a write behind.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogRead {
    /// `max_event_id`.
    MaxId,
    /// An `events_after` that found nothing.
    Empty,
}

/// The store's connection, noting whether the open transaction inserted an event, so the
/// commit can wake the followers (#30).
struct Conn {
    conn: Connection,
    inserted: std::sync::atomic::AtomicBool,
    events: watch::Sender<u64>,
}

impl Conn {
    fn new(conn: Connection) -> Conn {
        Conn {
            conn,
            inserted: Default::default(),
            events: watch::channel(0).0,
        }
    }
}

impl std::ops::Deref for Conn {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}

struct R(::turso::Row);

impl R {
    fn v(&self, i: usize) -> Result<Value> {
        Ok(self.0.get_value(i)?)
    }
    fn i(&self, i: usize) -> Result<i64> {
        match self.v(i)? {
            Value::Integer(n) => Ok(n),
            other => Err(Error::Db(format!(
                "column {i}: expected integer, got {other:?}"
            ))),
        }
    }
    fn oi(&self, i: usize) -> Result<Option<i64>> {
        match self.v(i)? {
            Value::Null => Ok(None),
            Value::Integer(n) => Ok(Some(n)),
            other => Err(Error::Db(format!(
                "column {i}: expected integer, got {other:?}"
            ))),
        }
    }
    fn s(&self, i: usize) -> Result<String> {
        self.os(i)?
            .ok_or_else(|| Error::Db(format!("column {i}: unexpected NULL")))
    }
    fn os(&self, i: usize) -> Result<Option<String>> {
        match self.v(i)? {
            Value::Null => Ok(None),
            Value::Text(t) => Ok(Some(t)),
            other => Err(Error::Db(format!(
                "column {i}: expected text, got {other:?}"
            ))),
        }
    }
}

fn bad(what: &str, v: &str) -> Error {
    Error::Db(format!("unknown {what} `{v}` in database"))
}

fn exec_str(e: ExecLevel) -> &'static str {
    match e {
        ExecLevel::Local => "local",
        ExecLevel::Remote => "remote",
        ExecLevel::Light => "light",
        ExecLevel::Ci => "ci",
    }
}

fn parse_exec(s: &str) -> Result<ExecLevel> {
    Ok(match s {
        "local" => ExecLevel::Local,
        "remote" => ExecLevel::Remote,
        "light" => ExecLevel::Light,
        "ci" => ExecLevel::Ci,
        _ => return Err(bad("exec level", s)),
    })
}

fn parse_kind(s: &str) -> Result<RunKind> {
    match s {
        "work" => Ok(RunKind::Work),
        "review" => Ok(RunKind::Review),
        _ => Err(bad("run kind", s)),
    }
}

fn text(s: &Option<String>) -> Value {
    s.clone().map_or(Value::Null, Value::Text)
}

fn int(n: Option<i64>) -> Value {
    n.map_or(Value::Null, Value::Integer)
}

fn run_row(r: &R) -> Result<RunRow> {
    Ok(RunRow {
        id: r.i(0)?,
        project: r.s(1)?,
        ticket: r.s(2)?,
        kind: parse_kind(&r.s(3)?)?,
        attempt: u32::try_from(r.i(4)?).map_err(|e| Error::Db(e.to_string()))?,
        parent_run: r.oi(5)?,
        state: {
            let st = r.s(6)?;
            RunState::parse(&st).ok_or_else(|| bad("run state", &st))?
        },
        exec: parse_exec(&r.s(7)?)?,
        runtime: r.os(8)?,
        persona: r.os(9)?,
        model: r.os(10)?,
        effort: r.os(11)?,
        cwd: r.os(12)?,
        run_dir: r.s(13)?,
        rex_session: r.os(14)?,
        priority: r.i(15)?,
        enqueued_at: r.oi(16)?,
        waiting_reason: r.os(17)?,
        review_sha: r.os(18)?,
        verdict: r.os(19)?,
        created_at: r.oi(20)?,
        updated_at: r.oi(21)?,
        prog_state: r.os(22)?,
        prog_kind: r.os(23)?,
        prog_msg: r.os(24)?,
        prog_at: r.oi(25)?,
        pr: r.oi(26)?.and_then(|n| u64::try_from(n).ok()),
        checks: r.os(27)?,
        checks_sha: r.os(28)?,
        ci_reruns: u32::try_from(r.i(29)?).unwrap_or(0),
        fix_rounds: u32::try_from(r.i(30)?).unwrap_or(0),
        merged_at: r.oi(31)?,
        exec_host: r.os(32)?,
        stalled_at: r.oi(33)?,
        limited_until: r.oi(34)?,
        fail_kind: r.os(35)?,
        rounds: r.oi(36)?.and_then(|n| u32::try_from(n).ok()),
        oc_session: r.os(37)?,
        requires: match r.os(38)? {
            None => Vec::new(),
            Some(j) => {
                serde_json::from_str(&j).map_err(|e| Error::Db(format!("runs.requires: {e}")))?
            }
        },
        approvals: u32::try_from(r.i(39)?).unwrap_or(0),
        changes_requested: r.i(40)? != 0,
        pr_rounds: u32::try_from(r.i(41)?).unwrap_or(0),
        account: r.os(42)?,
        switch_to: r.os(43)?,
        host: r.os(44)?,
        manager: r.os(45)?,
    })
}

fn pr_comment_row(r: &R) -> Result<PrComment> {
    Ok(PrComment {
        run_id: r.i(0)?,
        comment_id: r.s(1)?,
        kind: r.s(2)?,
        author: r.s(3)?,
        author_class: r.s(4)?,
        state: r.s(5)?,
        body: r.s(6)?,
        url: r.os(7)?,
        sha: r.os(8)?,
        created_at: r.i(9)?,
        handled_at: r.oi(10)?,
    })
}

const PR_COMMENT_COLS: &str =
    "run_id, comment_id, kind, author, author_class, state, body, url, sha, created_at, handled_at";

/// The `one_open_run` partial unique index covers (project, ticket, kind); the
/// `(project, ticket, kind, attempt)` constraint also names `attempt`.
#[doc(hidden)]
pub fn is_one_open_run_violation(msg: &str) -> bool {
    let m = msg.to_lowercase();
    m.contains("unique") && m.contains("kind") && !m.contains("attempt")
}

fn to_u64(n: i64) -> Result<u64> {
    u64::try_from(n).map_err(|e| Error::Db(format!("negative token count {n}: {e}")))
}

fn launch_row(r: &R) -> Result<LaunchRow> {
    let tokens = match r.oi(9)? {
        None => None,
        Some(i) => Some(Tokens {
            input: to_u64(i)?,
            output: to_u64(r.oi(10)?.unwrap_or(0))?,
            cache_read: to_u64(r.oi(11)?.unwrap_or(0))?,
            cache_write: to_u64(r.oi(12)?.unwrap_or(0))?,
        }),
    };
    Ok(LaunchRow {
        id: r.s(0)?,
        run_id: r.i(1)?,
        n: u32::try_from(r.i(2)?).map_err(|e| Error::Db(e.to_string()))?,
        window_id: r.os(3)?,
        block_id: r.os(4)?,
        started_at: r.oi(5)?,
        ended_at: r.oi(6)?,
        verdict: r
            .os(7)?
            .map(|v| Verdict::parse(&v).ok_or_else(|| bad("verdict", &v)))
            .transpose()?,
        messages: r.oi(8)?.unwrap_or(0),
        tokens,
        account: r.os(13)?,
        runtime: r.os(14)?,
        model: r.os(15)?,
        nudges: u32::try_from(r.i(16)?).unwrap_or(0),
        nudged_at: r.oi(17)?,
        nudge_sig: r.os(18)?,
        oc_base: r.oi(19)?,
        plugin_seen_at: r.oi(20)?,
        round: u32::try_from(r.i(21)?).unwrap_or(0),
        claude_home: r.os(22)?,
        session_id: r.os(23)?,
        host: r.os(24)?,
    })
}

const OUTCOME_SELECT: &str = "SELECT launch_id, run_id, ts, project, ticket, runtime, persona, model, effort, started, closed, \
     duration_s, final_state, verdict, launches, messages, note, tokens, source, account FROM outcomes";

fn outcome_from_row(r: &R) -> Result<Outcome> {
    Ok(Outcome {
        launch_id: r.s(0)?,
        run_id: r.oi(1)?,
        ts: r.i(2)?,
        project: r.s(3)?,
        ticket: r.s(4)?,
        runtime: r.os(5)?,
        persona: r.os(6)?,
        model: r.os(7)?,
        effort: r.os(8)?,
        started: r.i(9)?,
        closed: r.i(10)?,
        duration_s: r.i(11)?,
        final_state: r.s(12)?,
        verdict: r
            .os(13)?
            .map(|v| Verdict::parse(&v).ok_or_else(|| bad("verdict", &v)))
            .transpose()?,
        launches: r.i(14)?,
        messages: r.i(15)?,
        note: r.os(16)?,
        tokens: r
            .os(17)?
            .map(|t| serde_json::from_str(&t).map_err(|e| Error::Db(e.to_string())))
            .transpose()?,
        source: r.os(18)?,
        account: r.os(19)?,
    })
}

async fn all(c: &Connection, sql: &str, params: Vec<Value>) -> Result<Vec<R>> {
    let mut rows = c.query(sql, ::turso::params_from_iter(params)).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(R(row));
    }
    Ok(out)
}

async fn one(c: &Connection, sql: &str, params: Vec<Value>) -> Result<Option<R>> {
    Ok(all(c, sql, params).await?.into_iter().next())
}

async fn exec(c: &Connection, sql: &str, params: Vec<Value>) -> Result<u64> {
    Ok(c.execute(sql, ::turso::params_from_iter(params)).await?)
}

const REVIEW_COLS: &str = "id, project, run_id, COALESCE(ticket, ''), COALESCE(kind, 'decision'), COALESCE(url, ''), \
COALESCE(title, ''), COALESCE(note, text, ''), COALESCE(state, 'pending'), COALESCE(review_note, ''), \
COALESCE(reason, ''), COALESCE(created_at, 0), COALESCE(updated_at, created_at, 0)";

fn review_row(r: &R) -> Result<ReviewItem> {
    let kind = r.s(4)?;
    let state = r.s(8)?;
    Ok(ReviewItem {
        id: r.i(0)?,
        project: r.os(1)?.unwrap_or_default(),
        run_id: r.oi(2)?,
        ticket: r.s(3)?,
        kind: ReviewKind::parse(&kind).ok_or_else(|| bad("review kind", &kind))?,
        url: r.s(5)?,
        title: r.s(6)?,
        note: r.s(7)?,
        state: ReviewState::parse(&state).ok_or_else(|| bad("review state", &state))?,
        review_note: r.s(9)?,
        reason: r.s(10)?,
        created_at: r.i(11)?,
        updated_at: r.i(12)?,
    })
}

const MIRROR_COLS: &str = "project, id, title, state, labels, url, updated_at, synced_at, first_seen, new_issue_at, auto_fail_at";

fn mirror_row(r: &R) -> Result<MirrorTicket> {
    let labels: Vec<String> = serde_json::from_str(&r.s(4)?)
        .map_err(|e| Error::Db(format!("ticket_mirror labels: {e}")))?;
    Ok(MirrorTicket {
        project: r.s(0)?,
        id: r.s(1)?,
        title: r.s(2)?,
        state: r.s(3)?,
        labels,
        url: r.s(5)?,
        updated_at: r.oi(6)?,
        synced_at: r.i(7)?,
        first_seen: r.i(8)?,
        new_issue_at: r.oi(9)?,
        auto_fail_at: r.oi(10)?,
    })
}

fn outbox_row(r: &R) -> Result<OutboxRow> {
    Ok(OutboxRow {
        id: r.i(0)?,
        project: r.s(1)?,
        ticket: r.s(2)?,
        op: r.s(3)?,
        payload: r.s(4)?,
        attempts: u32::try_from(r.i(5)?).unwrap_or(0),
        next_at: r.i(6)?,
        done_at: r.oi(7)?,
        error: r.os(8)?,
    })
}

const OUTBOX_COLS: &str = "id, project, ticket, op, payload, attempts, next_at, done_at, error";

fn opt_text(v: Option<String>) -> Value {
    v.map_or(Value::Null, Value::Text)
}

fn opt_int(v: Option<i64>) -> Value {
    v.map_or(Value::Null, Value::Integer)
}

async fn get_run_on(c: &Connection, id: RunId) -> Result<RunRow> {
    match one(
        c,
        &format!("SELECT {RUN_COLS} FROM runs WHERE id = ?1"),
        vec![Value::Integer(id)],
    )
    .await?
    {
        Some(r) => run_row(&r),
        None => Err(Error::NotFound(format!("run {id}"))),
    }
}

/// The run moved or closed: a review of it, or it as a review, no longer waits for a rebase
/// (`review::rebase_retry_key`), and the next wait is told again.
async fn end_rebase_wait_on(c: &Conn, id: RunId) -> Result<()> {
    exec(
        c,
        "DELETE FROM notified WHERE reason=?2 AND channel IN ('rex','ntfy','link') AND run_id IN \
         (SELECT r.parent_run FROM runs r JOIN meta m ON m.key='rebase_retry:'||r.id \
          WHERE r.id=?1 OR r.parent_run=?1)",
        vec![
            Value::Integer(id),
            Value::Text(crate::checks::ELSEWHERE.into()),
        ],
    )
    .await?;
    exec(
        c,
        "DELETE FROM meta WHERE key IN \
         (SELECT k||id FROM runs, \
          (SELECT 'rebase_retry:' AS k UNION ALL SELECT 'rebase_head:') \
          WHERE id=?1 OR parent_run=?1)",
        vec![Value::Integer(id)],
    )
    .await?;
    Ok(())
}

async fn transition_on(
    c: &Conn,
    (now, now_ms): (i64, i64),
    id: RunId,
    to: RunState,
    cause: Cause,
    note: Option<String>,
    at: Option<i64>,
) -> Result<RunRow> {
    let cur = get_run_on(c, id).await?;
    if cur.state == to && cause == Cause::Worker {
        return Ok(cur);
    }
    state::check(cur.state, to, cause)?;
    if to == RunState::Closed {
        end_rebase_wait_on(c, id).await?;
        // what the hub kept about its launches, and the review it owed this run: no verdict
        // is read after the close
        exec(
            c,
            "DELETE FROM meta WHERE key IN \
             (SELECT k||id FROM launches, \
              (SELECT 'launch_sha:' AS k UNION ALL SELECT 'launch_moved:' \
               UNION ALL SELECT 'label:') \
              WHERE run_id=?1) OR key='review_owed:'||?1",
            vec![Value::Integer(id)],
        )
        .await?;
    }
    // a message put a blocked or review run back to work: its prompt rounds start again, as on
    // a fresh launch, whose first message is round 1 (0 means none was typed yet)
    if to == RunState::Running && matches!(cause, Cause::Answered | Cause::ChangesAsked) {
        exec(
            c,
            "UPDATE launches SET round=1 WHERE run_id=?1 AND round>1",
            vec![Value::Integer(id)],
        )
        .await?;
    }
    exec(
        c,
        "UPDATE runs SET state=?1, updated_at=?2 WHERE id=?3",
        vec![
            Value::Text(to.as_str().into()),
            Value::Integer(now),
            Value::Integer(id),
        ],
    )
    .await?;
    insert_event_on(
        c,
        now,
        &NewEvent {
            project: Some(cur.project.clone()),
            run_id: Some(id),
            ticket: Some(cur.ticket.clone()),
            kind: "state_changed".into(),
            judgment: false,
            // `at` is when a replayed worker op logically happened (see `last_change`)
            payload: Some(match at {
                Some(at) => serde_json::json!({
                    "from": cur.state.as_str(), "to": to.as_str(), "cause": cause, "note": note,
                    "at": at / 1000, "ms": at,
                }),
                None => serde_json::json!({
                    "from": cur.state.as_str(), "to": to.as_str(), "cause": cause, "note": note,
                    "ms": now_ms,
                }),
            }),
        },
    )
    .await?;
    get_run_on(c, id).await
}

/// When the run last changed state, in milliseconds, as the worker saw it: the event time, or
/// for a replayed worker op the instant the op happened (`ms`), since replay writes the event
/// later. Events from before `ms` existed fall back to their whole second.
async fn last_change(c: &Connection, run: RunId) -> Result<i64> {
    let Some(r) = one(
        c,
        "SELECT ts, payload FROM events WHERE run_id=?1 AND kind='state_changed' \
         ORDER BY id DESC LIMIT 1",
        vec![Value::Integer(run)],
    )
    .await?
    else {
        return Ok(0);
    };
    let ts = r.i(0)?;
    let payload = r
        .os(1)?
        .and_then(|p| serde_json::from_str::<serde_json::Value>(&p).ok());
    let field = |k: &str| {
        payload
            .as_ref()
            .and_then(|v| v.get(k))
            .and_then(serde_json::Value::as_i64)
    };
    Ok(field("ms")
        .or_else(|| field("at").map(|a| a * 1000))
        .unwrap_or(ts * 1000))
}

/// [`TursoStore::update_launch`] on the caller's connection.
async fn update_launch_on(
    c: &Connection,
    launch: &str,
    set: &str,
    mut params: Vec<Value>,
) -> Result<()> {
    let n = params.len() + 1;
    params.push(Value::Text(launch.into()));
    let changed = exec(
        c,
        &format!("UPDATE launches SET {set} WHERE id=?{n}"),
        params,
    )
    .await?;
    if changed == 0 {
        Err(Error::NotFound(format!("launch {launch}")))
    } else {
        Ok(())
    }
}

async fn touch_plugin_on(c: &Connection, launch: &str, at: i64) -> Result<()> {
    update_launch_on(c, launch, "plugin_seen_at=?1", vec![Value::Integer(at)]).await
}

fn token_values(t: Tokens) -> Vec<Value> {
    [t.input, t.output, t.cache_read, t.cache_write]
        .map(|n| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX)))
        .into()
}

/// Add `t` to the launch's counts. A count stops at `i64::MAX`: past it SQLite would turn the
/// sum into a REAL, which no read accepts.
async fn add_launch_tokens_on(c: &Connection, launch: &str, t: Tokens) -> Result<()> {
    update_launch_on(
        c,
        launch,
        "tokens_in=CASE WHEN coalesce(tokens_in,0) > 9223372036854775807-?1 THEN 9223372036854775807 ELSE coalesce(tokens_in,0)+?1 END, \
         tokens_out=CASE WHEN coalesce(tokens_out,0) > 9223372036854775807-?2 THEN 9223372036854775807 ELSE coalesce(tokens_out,0)+?2 END, \
         tokens_cache_read=CASE WHEN coalesce(tokens_cache_read,0) > 9223372036854775807-?3 THEN 9223372036854775807 ELSE coalesce(tokens_cache_read,0)+?3 END, \
         tokens_cache_write=CASE WHEN coalesce(tokens_cache_write,0) > 9223372036854775807-?4 THEN 9223372036854775807 ELSE coalesce(tokens_cache_write,0)+?4 END",
        token_values(t),
    )
    .await
}

/// The largest token count a host's total is taken as: far above any real one, and small enough
/// that sums over many rows stay integers.
const TOTAL_TOKENS_MAX: u64 = 1_000_000_000_000_000;

/// Raise the launch and its outcome, if it has one, to at least `total`, kind by kind.
async fn raise_launch_tokens_on(c: &Connection, launch: &str, total: Tokens) -> Result<()> {
    let total = Tokens {
        input: total.input.min(TOTAL_TOKENS_MAX),
        output: total.output.min(TOTAL_TOKENS_MAX),
        cache_read: total.cache_read.min(TOTAL_TOKENS_MAX),
        cache_write: total.cache_write.min(TOTAL_TOKENS_MAX),
    };
    update_launch_on(
        c,
        launch,
        "tokens_in=max(coalesce(tokens_in,0),?1), tokens_out=max(coalesce(tokens_out,0),?2), \
         tokens_cache_read=max(coalesce(tokens_cache_read,0),?3), \
         tokens_cache_write=max(coalesce(tokens_cache_write,0),?4)",
        token_values(total),
    )
    .await?;
    let id = || Value::Text(launch.into());
    let Some(row) = one(
        c,
        "SELECT tokens FROM outcomes WHERE launch_id=?1",
        vec![id()],
    )
    .await?
    else {
        return Ok(());
    };
    let db = |e: serde_json::Error| Error::Db(e.to_string());
    let old: Tokens = row
        .os(0)?
        .map(|t| serde_json::from_str(&t).map_err(db))
        .transpose()?
        .unwrap_or_default();
    let raised = Tokens {
        input: old.input.max(total.input),
        output: old.output.max(total.output),
        cache_read: old.cache_read.max(total.cache_read),
        cache_write: old.cache_write.max(total.cache_write),
    };
    exec(
        c,
        "UPDATE outcomes SET tokens=?1 WHERE launch_id=?2",
        vec![
            Value::Text(serde_json::to_string(&raised).map_err(db)?),
            id(),
        ],
    )
    .await
    .map(drop)
}

/// Apply a spooled op inside the caller's transaction. Refusals are decided before
/// any write, so they leave nothing behind.
async fn apply_op(
    c: &Conn,
    now: i64,
    now_ms: i64,
    op: &SpoolOp,
    ts_ms: Option<i64>,
) -> Result<ApplyResult> {
    use super::gate::report_gate;
    let refuse = |why: String| Ok(ApplyResult::Refused(why));
    let (run_dir, launch_id) = match op {
        SpoolOp::Set(p) => (&p.run_dir, &p.launch_id),
        SpoolOp::Ask(p) => (&p.run_dir, &p.launch_id),
        SpoolOp::Report(p) => (&p.run_dir, &p.launch_id),
        SpoolOp::Status(p) => (&p.run_dir, &p.launch_id),
        SpoolOp::OpencodeEvent(p) => (&p.run_dir, &p.launch_id),
    };
    let Some(l) = one(
        c,
        "SELECT run_id, started_at FROM launches WHERE id=?1",
        vec![Value::Text(launch_id.clone())],
    )
    .await?
    else {
        return refuse(format!("unknown launch {launch_id}"));
    };
    let run_id = l.i(0)?;
    let started = l.oi(1)?.unwrap_or(0);
    let cur = get_run_on(c, run_id).await?;
    if cur.run_dir != *run_dir {
        return refuse(format!(
            "run_dir {run_dir} does not belong to launch {launch_id}"
        ));
    }
    let current = one(
        c,
        // a launch a host refused and never opened does not make the one before it stale
        "SELECT id FROM launches WHERE run_id=?1 \
         AND NOT (host IS NOT NULL AND block_id IS NULL AND verdict IS 'abandoned') \
         ORDER BY n DESC LIMIT 1",
        vec![Value::Integer(run_id)],
    )
    .await?
    .map(|r| r.s(0))
    .transpose()?
    .unwrap_or_default();
    // while a host has not answered its newest launch, the one before it still works
    let kept = current != *launch_id
        && one(
            c,
            "SELECT k.id FROM launches k JOIN launches n ON k.run_id=n.run_id AND k.host=n.host \
             WHERE n.id=?1 AND n.block_id IS NULL AND n.ended_at IS NULL AND k.id<>n.id \
             AND k.block_id IS NOT NULL AND k.ended_at IS NULL ORDER BY k.n DESC LIMIT 1",
            vec![Value::Text(current.clone())],
        )
        .await?
        .map(|r| r.s(0))
        .transpose()?
        .is_some_and(|k| k == *launch_id);
    if current != *launch_id && !kept {
        return refuse(format!("stale launch {launch_id}, current {current}"));
    }
    // A replayed op older than the run's last state change describes a past the run has left
    // (a spooled `blocked` the owner already answered): it must not move the run back.
    // A report adds an event only and carries no state.
    let at = ts_ms.map(|t| t.min(now_ms));
    if let Some(t) = at
        && !matches!(op, SpoolOp::Report(_))
    {
        let last = last_change(c, run_id).await?;
        if t < last {
            return refuse(format!(
                "stale op from {t}, the run changed state at {last}"
            ));
        }
    }
    let ev = |kind: EventKind, detail: &str| {
        kind.new_event(Some(&cur.project), Some(run_id), Some(&cur.ticket), detail)
    };
    let (to, note, question, verdict, wstate) = match op {
        SpoolOp::Report(_) => {
            insert_event_on(c, now, &ev(EventKind::Report, "")).await?;
            return Ok(ApplyResult::Applied);
        }
        SpoolOp::OpencodeEvent(p) => {
            use crate::opencode::events::OcAction;
            match &p.action {
                OcAction::PluginSeen => touch_plugin_on(c, launch_id, now).await?,
                OcAction::Usage(t) => add_launch_tokens_on(c, launch_id, *t).await?,
                // No inbox store exists yet: a delivered message is only acknowledged.
                OcAction::InboxDelivered => {}
                // Beat and Status are applied in the hook process, Ignore is nothing.
                OcAction::Beat | OcAction::Status { .. } | OcAction::Ignore => {
                    return refuse(format!("opencode.event cannot carry {:?}", p.action));
                }
            }
            return Ok(ApplyResult::Applied);
        }
        SpoolOp::Status(p) => {
            let msg = p.msg.as_deref().map(crate::redact::redact);
            exec(
                c,
                "UPDATE runs SET prog_state=?1, prog_kind=?2, prog_msg=?3, prog_at=?4 WHERE id=?5",
                vec![
                    Value::Text(p.state.clone()),
                    text(&p.kind),
                    text(&msg),
                    Value::Integer(now),
                    Value::Integer(run_id),
                ],
            )
            .await?;
            return Ok(ApplyResult::Applied);
        }
        SpoolOp::Set(p) => (
            p.state.run_state(),
            p.note.clone(),
            None,
            p.verdict,
            Some(p.state),
        ),
        SpoolOp::Ask(p) => (
            RunState::Blocked,
            Some(p.question.clone()),
            Some(p.question.clone()),
            None,
            None,
        ),
    };
    if cur.state != to {
        if let Err(e) = state::check(cur.state, to, Cause::Worker) {
            return refuse(e.to_string());
        }
        // Verdict rules: reviewers must give one to finish, workers must not.
        if verdict.is_some() && cur.kind == RunKind::Work {
            return refuse("a verdict is only valid on a review run".into());
        }
        if wstate == Some(WorkerState::Done) && cur.kind == RunKind::Review && verdict.is_none() {
            return refuse("review runs must give --verdict pass|fail".into());
        }
        if cur.kind == RunKind::Review
            && matches!(verdict, Some(v) if !matches!(v, Verdict::Pass | Verdict::Fail))
        {
            return refuse("review runs must give --verdict pass|fail".into());
        }
        if matches!(wstate, Some(WorkerState::Review | WorkerState::Done)) {
            let started =
                jiff::Timestamp::from_second(started).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
            if let Err(e) = report_gate(Path::new(run_dir), started) {
                let name = wstate.map_or("", |w| {
                    if w == WorkerState::Done {
                        "done"
                    } else {
                        "review"
                    }
                });
                return refuse(format!("cannot set {name}: {e}"));
            }
        }
    } else if verdict.is_some() && cur.kind == RunKind::Work {
        return refuse("a verdict is only valid on a review run".into());
    }
    let changed = cur.state != to;
    // A new question on an already blocked run re-raises BLOCKED without a state change.
    let new_question = question
        .as_ref()
        .filter(|q| cur.waiting_reason.as_deref() != Some(q.as_str()));
    if let Some(q) = new_question {
        exec(
            c,
            "UPDATE runs SET waiting_reason=?1 WHERE id=?2",
            vec![Value::Text(q.clone()), Value::Integer(run_id)],
        )
        .await?;
    }
    // The verdict is written only by a real transition to review or done.
    if changed
        && matches!(wstate, Some(WorkerState::Review | WorkerState::Done))
        && let Some(v) = verdict
    {
        exec(
            c,
            "UPDATE runs SET verdict=?1 WHERE id=?2",
            vec![Value::Text(v.as_str().into()), Value::Integer(run_id)],
        )
        .await?;
    }
    transition_on(
        c,
        (now, now_ms),
        run_id,
        to,
        Cause::Worker,
        note.clone(),
        at,
    )
    .await?;
    if to == RunState::Blocked && (changed || new_question.is_some()) {
        let detail = question.clone().or(note).unwrap_or_default();
        insert_event_on(c, now, &ev(EventKind::Blocked, &detail)).await?;
    }
    Ok(ApplyResult::Applied)
}

/// [`apply_op`] once per uuid: the first result is stored in `spool_applied`.
async fn apply_once(
    c: &Conn,
    now: i64,
    now_ms: i64,
    uuid: &str,
    op: &SpoolOp,
    ts_ms: Option<i64>,
) -> Result<ApplyResult> {
    if let Some(prev) = one(
        c,
        "SELECT result FROM spool_applied WHERE uuid=?1",
        vec![Value::Text(uuid.into())],
    )
    .await?
    {
        let stored = prev.os(0)?.unwrap_or_default();
        return Ok(match stored.strip_prefix("refused:") {
            Some(why) => ApplyResult::Refused(why.to_string()),
            None => ApplyResult::AlreadyApplied,
        });
    }
    let res = apply_op(c, now, now_ms, op, ts_ms).await?;
    let stored = match &res {
        ApplyResult::Refused(why) => format!("refused:{why}"),
        _ => "applied".to_string(),
    };
    exec(
        c,
        "INSERT INTO spool_applied(uuid, applied_at, result) VALUES (?1,?2,?3)",
        vec![
            Value::Text(uuid.into()),
            Value::Integer(now),
            Value::Text(stored),
        ],
    )
    .await?;
    Ok(res)
}

async fn insert_run_on(c: &Conn, now: i64, run: NewRun, own: Option<&str>) -> Result<RunRow> {
    let kind = run.kind.as_str().to_string();
    let key = vec![
        Value::Text(run.project.clone()),
        Value::Text(run.ticket.clone()),
        Value::Text(kind.clone()),
    ];
    let open = one(
        c,
        "SELECT id FROM runs WHERE project=?1 AND ticket=?2 AND kind=?3 AND state <> 'closed'",
        key.clone(),
    )
    .await?;
    if open.is_some() {
        return Err(Error::RunExists);
    }
    let attempt = match one(
        c,
        "SELECT coalesce(max(attempt), 0) FROM runs WHERE project=?1 AND ticket=?2 AND kind=?3",
        key,
    )
    .await?
    {
        Some(r) => r.i(0)? + 1,
        None => 1,
    };
    // a reviewer belongs to the manager of the work
    let manager = match run.parent_run {
        Some(parent) => run_manager(c, parent).await?,
        None => {
            if let Some(m) = own {
                ensure_lane(c, &run.project, m).await?;
            }
            own.map(str::to_owned)
        }
    };
    let ins = exec(
        c,
        "INSERT INTO runs(project, ticket, kind, attempt, parent_run, state, exec, runtime, persona, model, effort, \
         cwd, run_dir, priority, enqueued_at, created_at, updated_at, rex_session, review_sha, exec_host, rounds, oc_session, requires, manager) \
         VALUES (?1,?2,?3,?4,?5,'queued',?6,?7,?8,?9,?10,?11,?12,?13,?14,?14,?14,?15,?16,?17,?18,?19,?20,?21)",
        vec![
            Value::Text(run.project.clone()),
            Value::Text(run.ticket.clone()),
            Value::Text(kind),
            Value::Integer(attempt),
            int(run.parent_run),
            Value::Text(exec_str(run.exec).into()),
            text(&run.runtime),
            text(&run.persona),
            text(&run.model),
            text(&run.effort),
            text(&run.cwd.as_ref().map(|p| p.to_string_lossy().into_owned())),
            Value::Text(run.run_dir.to_string_lossy().into_owned()),
            Value::Integer(run.priority),
            Value::Integer(now),
            text(&run.rex_session),
            text(&run.review_sha),
            text(&run.exec_host),
            int(run.rounds.map(i64::from)),
            text(&run.oc_session),
            if run.requires.is_empty() {
                Value::Null
            } else {
                Value::Text(
                    serde_json::to_string(&run.requires)
                        .map_err(|e| Error::Db(format!("runs.requires: {e}")))?,
                )
            },
            text(&manager),
        ],
    )
    .await;
    match ins {
        Ok(_) => {}
        // The partial unique index is the backstop when another process raced us.
        Err(Error::Constraint(m)) if is_one_open_run_violation(&m) => return Err(Error::RunExists),
        Err(e) => return Err(e),
    }
    let id = c.last_insert_rowid();
    insert_event_on(
        c,
        now,
        &NewEvent {
            project: Some(run.project.clone()),
            run_id: Some(id),
            ticket: Some(run.ticket.clone()),
            kind: "run_created".into(),
            judgment: false,
            payload: None,
        },
    )
    .await?;
    get_run_on(c, id).await
}

async fn insert_link_on(c: &Conn, l: &LinkLaunch) -> Result<()> {
    let known = one(
        c,
        "SELECT 1 FROM link_launches WHERE launch_id=?1",
        vec![Value::Text(l.launch_id.clone())],
    )
    .await?
    .is_some();
    exec(
        c,
        "INSERT INTO link_launches(launch_id, local_run, hub_run, hub_n, spawned, stopped_at) \
         VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(launch_id) DO UPDATE SET \
         spawned=COALESCE(excluded.spawned, link_launches.spawned), \
         stopped_at=COALESCE(excluded.stopped_at, link_launches.stopped_at)",
        vec![
            Value::Text(l.launch_id.clone()),
            Value::Integer(l.local_run),
            Value::Integer(l.hub_run),
            Value::Integer(l.hub_n.into()),
            text(&l.spawned),
            int(l.stopped_at),
        ],
    )
    .await?;
    if known {
        // A run that was closed before this launch opened gives its launch id up to the run a
        // resend creates, also when an older launch opened in it; an opened one stays for good.
        let moved = exec(
            c,
            "UPDATE link_launches SET local_run=?2 WHERE launch_id=?1 AND local_run<>?2 \
             AND local_run IN (SELECT id FROM runs WHERE state='closed') \
             AND launch_id NOT IN (SELECT id FROM launches)",
            vec![
                Value::Text(l.launch_id.clone()),
                Value::Integer(l.local_run),
            ],
        )
        .await?;
        if moved == 0 {
            return Ok(());
        }
    }
    // The pair is one to one; the newest launch names it.
    exec(
        c,
        "DELETE FROM link_runs WHERE local_run=?1 OR hub_run=?2",
        vec![Value::Integer(l.local_run), Value::Integer(l.hub_run)],
    )
    .await?;
    exec(
        c,
        "INSERT INTO link_runs(local_run, hub_run) VALUES (?1,?2)",
        vec![Value::Integer(l.local_run), Value::Integer(l.hub_run)],
    )
    .await?;
    Ok(())
}

/// Queue `e` unless its uuid is already queued; true when it was added.
async fn outbox_push_on(c: &Connection, e: &OutboxEntry) -> Result<bool> {
    let n = exec(
        c,
        "INSERT INTO link_outbox(uuid, kind, launch_id, body, created_at) VALUES (?1,?2,?3,?4,?5) \
         ON CONFLICT(uuid) DO NOTHING",
        vec![
            Value::Text(e.uuid.clone()),
            Value::Text(e.kind.clone()),
            Value::Text(e.launch_id.clone()),
            Value::Text(e.body.clone()),
            Value::Integer(e.created_at),
        ],
    )
    .await?;
    Ok(n > 0)
}

const HOST_COLS: &str = "name, state, detail, version, link_major, link_minor, last_beat, op_state, beat, drain, \
down_since, strand_notified_at, updated_at";

fn host_row(r: &R) -> Result<HostRow> {
    let small =
        |i: usize| -> Result<Option<u32>> { Ok(r.oi(i)?.and_then(|n| u32::try_from(n).ok())) };
    Ok(HostRow {
        name: r.s(0)?,
        state: r.s(1)?,
        detail: r.os(2)?,
        version: r.os(3)?,
        link_major: small(4)?,
        link_minor: small(5)?,
        last_beat: r.oi(6)?,
        op_state: r.os(7)?,
        beat: r.os(8)?,
        drain: r.i(9)? != 0,
        down_since: r.oi(10)?,
        strand_notified_at: r.oi(11)?,
        updated_at: r.i(12)?,
    })
}

const LINK_LAUNCH_COLS: &str = "launch_id, local_run, hub_run, hub_n, spawned, stopped_at";

fn link_launch_row(r: &R) -> Result<LinkLaunch> {
    Ok(LinkLaunch {
        launch_id: r.s(0)?,
        local_run: r.i(1)?,
        hub_run: r.i(2)?,
        hub_n: u32::try_from(r.i(3)?).map_err(|e| Error::Db(e.to_string()))?,
        spawned: r.os(4)?,
        stopped_at: r.oi(5)?,
    })
}

/// The payload as stored. A host's notice (no run, no project; `ticket` is the host) also
/// records the projects with open runs there now: its audience, whatever is placed later.
async fn stored_payload(c: &Conn, e: &NewEvent) -> Result<Value> {
    let Some(mut payload) = e.payload.clone() else {
        return Ok(Value::Null);
    };
    if e.kind == "NEEDS_OWNER"
        && e.run_id.is_none()
        && e.project.is_none()
        && let (Some(host), Some(fields)) = (&e.ticket, payload.as_object_mut())
    {
        let projects = all(
            c,
            "SELECT DISTINCT project FROM runs WHERE host=?1 AND state<>'closed' ORDER BY project",
            vec![Value::Text(host.clone())],
        )
        .await?
        .iter()
        .map(|r| r.s(0))
        .collect::<Result<Vec<_>>>()?;
        fields.insert("projects".into(), projects.into());
    }
    Ok(Value::Text(payload.to_string()))
}

/// The first column of the first row; `None` when it is NULL or there is no row.
async fn opt_str(c: &Connection, sql: &str, params: Vec<Value>) -> Result<Option<String>> {
    one(c, sql, params).await?.map_or(Ok(None), |r| r.os(0))
}

async fn run_manager(c: &Connection, run: RunId) -> Result<Option<String>> {
    let sql = "SELECT manager FROM runs WHERE id=?1";
    opt_str(c, sql, vec![Value::Integer(run)]).await
}

/// The manager an event is for: that of its run, else that of the ticket's latest work run.
/// What the tracker finds and starts on its own is for the default manager.
async fn event_manager(c: &Connection, e: &NewEvent) -> Result<Option<String>> {
    const DEFAULT_ONLY: [EventKind; 4] = [
        EventKind::NewIssue,
        EventKind::AutoStarted,
        EventKind::AutoQueued,
        EventKind::AutoStartFailed,
    ];
    if let Some(run) = e.run_id {
        return run_manager(c, run).await;
    }
    let (Some(project), Some(ticket)) = (&e.project, &e.ticket) else {
        return Ok(None);
    };
    if DEFAULT_ONLY.iter().any(|k| k.wire() == e.kind) {
        return Ok(None);
    }
    opt_str(
        c,
        "SELECT manager FROM runs WHERE project=?1 AND ticket=?2 AND kind='work' \
         ORDER BY attempt DESC LIMIT 1",
        vec![Value::Text(project.clone()), Value::Text(ticket.clone())],
    )
    .await
}

/// `from <old manager>: <state>[: <reason>]`. The reason of a blocked run is that of its latest
/// `BLOCKED` event, which may have none; `waiting_reason` only counts without such an event, as
/// it keeps a question that was answered long ago.
async fn handover_detail(c: &Connection, run: &RunRow) -> Result<String> {
    let mut detail = format!(
        "from {}: {}",
        crate::manager::label(run.manager.as_deref()),
        run.state.as_str()
    );
    if run.state != RunState::Blocked {
        return Ok(detail);
    }
    let latest = one(
        c,
        "SELECT payload FROM events WHERE run_id=?1 AND kind=?2 ORDER BY id DESC LIMIT 1",
        vec![
            Value::Integer(run.id),
            Value::Text(EventKind::Blocked.wire().into()),
        ],
    )
    .await?;
    let reason = match latest {
        Some(row) => row
            .os(0)?
            .and_then(|p| serde_json::from_str::<serde_json::Value>(&p).ok())
            .and_then(|p| p["detail"].as_str().map(str::to_owned)),
        None => run.waiting_reason.clone(),
    };
    if let Some(reason) = reason.filter(|r| !r.is_empty()) {
        detail = format!("{detail}: {reason}");
    }
    Ok(detail)
}

/// Create the consumer of a named manager's events unless it exists.
async fn ensure_lane(c: &Connection, project: &str, manager: &str) -> Result<()> {
    let lane = crate::manager::lane_consumer(project, manager);
    exec(
        c,
        "INSERT INTO consumers(name, cursor) VALUES (?1, 0) ON CONFLICT(name) DO NOTHING",
        vec![Value::Text(lane)],
    )
    .await
    .map(drop)
}

async fn insert_event_on(c: &Conn, ts: i64, e: &NewEvent) -> Result<EventId> {
    let payload = stored_payload(c, e).await?;
    let manager = event_manager(c, e).await?;
    c.inserted.store(true, std::sync::atomic::Ordering::SeqCst);
    exec(
        c,
        "INSERT INTO events(ts, project, run_id, ticket, kind, judgment, payload, manager) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        vec![
            Value::Integer(ts),
            text(&e.project),
            int(e.run_id),
            text(&e.ticket),
            Value::Text(e.kind.clone()),
            Value::Integer(i64::from(e.judgment)),
            payload,
            text(&manager),
        ],
    )
    .await?;
    Ok(c.last_insert_rowid())
}

/// Commit on success, roll back on error.
async fn finish<T>(c: &Conn, r: Result<T>) -> Result<T> {
    let inserted = c.inserted.swap(false, std::sync::atomic::Ordering::SeqCst);
    match r {
        Ok(v) => {
            if let Err(e) = c.execute("COMMIT", ()).await {
                let _ = c.execute("ROLLBACK", ()).await;
                return Err(e.into());
            }
            if inserted {
                c.events.send_modify(|n| *n += 1);
            }
            Ok(v)
        }
        Err(e) => {
            let _ = c.execute("ROLLBACK", ()).await;
            Err(e)
        }
    }
}

impl TursoStore {
    /// Open (creating and migrating when needed) the database at `path`, in the mode
    /// `FLEET_STORE_MODE` names.
    pub async fn open(path: &Path, clock: Arc<dyn Clock>) -> Result<TursoStore> {
        Self::open_in(path, store_mode_from_env()?, clock).await
    }

    /// [`Self::open`] with an explicit mode and the system clock.
    pub async fn open_with(path: &Path, mode: StoreMode) -> Result<TursoStore> {
        Self::open_in(path, mode, Arc::new(crate::clock::SystemClock)).await
    }

    async fn open_in(path: &Path, mode: StoreMode, clock: Arc<dyn Clock>) -> Result<TursoStore> {
        mode.supported()?;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| Error::Io {
                path: dir.to_path_buf(),
                source: e,
            })?;
        }
        let db = Builder::new_local(&path.to_string_lossy())
            .experimental_vacuum(true)
            .build()
            .await?;
        let conn = Conn::new(db.connect()?);
        migrate(&conn, path).await?;
        Ok(TursoStore {
            db,
            events: conn.events.clone(),
            conn: Mutex::new(conn),
            clock,
            #[cfg(feature = "test-hooks")]
            fail_requeue: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_linked: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_update_params: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_list_launches: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_transition: Default::default(),
            #[cfg(feature = "test-hooks")]
            stall_transition: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_clear_waiting: Default::default(),
            #[cfg(feature = "test-hooks")]
            late_event: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_manager: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_advance: Default::default(),
            #[cfg(feature = "test-hooks")]
            before_hand_over: Default::default(),
            #[cfg(feature = "test-hooks")]
            event_reads: Default::default(),
            #[cfg(feature = "test-hooks")]
            lose_failure_race: Default::default(),
        })
    }

    /// Read-only handle (CLI fallback while the daemon is down, backups). Never migrates.
    /// Retried briefly: a writer's checkpoint can truncate the WAL under the open.
    pub async fn open_read_only(path: &Path) -> Result<TursoStore> {
        retry_transient(|| Self::open_read_only_once(path)).await
    }

    async fn open_read_only_once(path: &Path) -> Result<TursoStore> {
        let db = Builder::new_local(&path.to_string_lossy())
            .experimental_vacuum(true)
            .read_only(true)
            .build()
            .await?;
        let conn = Conn::new(db.connect()?);
        Ok(TursoStore {
            db,
            events: conn.events.clone(),
            conn: Mutex::new(conn),
            clock: Arc::new(crate::clock::SystemClock),
            #[cfg(feature = "test-hooks")]
            fail_requeue: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_linked: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_update_params: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_list_launches: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_transition: Default::default(),
            #[cfg(feature = "test-hooks")]
            stall_transition: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_clear_waiting: Default::default(),
            #[cfg(feature = "test-hooks")]
            late_event: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_manager: Default::default(),
            #[cfg(feature = "test-hooks")]
            fail_advance: Default::default(),
            #[cfg(feature = "test-hooks")]
            before_hand_over: Default::default(),
            #[cfg(feature = "test-hooks")]
            event_reads: Default::default(),
            #[cfg(feature = "test-hooks")]
            lose_failure_race: Default::default(),
        })
    }

    /// Rows in `imports` (what `fleet import` recorded); `fleet doctor` uses it.
    pub async fn import_count(&self) -> Result<u64> {
        let c = self.lock().await?;
        let n = match one(&c, "SELECT COUNT(*) FROM imports", vec![]).await? {
            Some(r) => r.i(0)?,
            None => 0,
        };
        Ok(u64::try_from(n).unwrap_or(0))
    }

    /// Test hook: every store call waits while the returned value lives.
    #[cfg(feature = "test-hooks")]
    pub async fn hold(&self) -> impl Drop + '_ {
        self.conn.lock().await
    }

    /// An independent connection to the same database. For tests that need to hold a
    /// transaction open next to the store.
    #[doc(hidden)]
    pub fn raw_connection(&self) -> Result<Connection> {
        Ok(self.db.connect()?)
    }

    /// Test hook: the next `requeue_with_params` fails between its UPDATE and its transition,
    /// as a crash there would. A correct implementation rolls the UPDATE back.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_requeue_after_update(&self) {
        self.fail_requeue
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: the next `apply_spool_linked` fails after its writes and before the
    /// commit, as a crash there would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_linked_before_commit(&self) {
        self.fail_linked
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: the next `insert_managed_run` with a manager fails after its writes and
    /// before the commit.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_manager_write(&self) {
        self.fail_manager
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: the next `advance_cursor` of `consumer` fails and writes nothing.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_advance(&self, consumer: &str) {
        *self.fail_advance.lock().unwrap() = Some(consumer.into());
    }

    /// Test hook: apply `op` (spool id `uuid`) right before the next `hand_over` opens its
    /// transaction, as a worker writing at that moment would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn write_before_next_hand_over(&self, uuid: &str, op: SpoolOp) {
        *self.before_hand_over.lock().unwrap() = Some((uuid.into(), op));
    }

    /// The fault of `fail_next_manager_write`.
    fn manager_fault(&self) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_manager
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Db("injected fault before the commit".into()));
        }
        Ok(())
    }

    /// Test hook: write `event` right after the next call of kind `read` took its answer and
    /// before the caller has it.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn write_after_next(&self, read: LogRead, event: NewEvent) {
        *self.late_event.lock().unwrap() = Some((read, event));
    }

    /// Test hook: the cursors `events_after` was called with since the last call of this.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn take_event_reads(&self) -> Vec<EventId> {
        std::mem::take(&mut *self.event_reads.lock().unwrap())
    }

    /// The write of `write_after_next`. The connection must not be locked.
    #[cfg(feature = "test-hooks")]
    async fn late_write(&self, read: LogRead) -> Result<()> {
        let due = self
            .late_event
            .lock()
            .unwrap()
            .take_if(|(at, _)| *at == read);
        if let Some((_, event)) = due {
            self.append_event(event).await?;
        }
        Ok(())
    }

    #[cfg(not(feature = "test-hooks"))]
    async fn late_write(&self, _: LogRead) -> Result<()> {
        Ok(())
    }

    /// The fault of `fail_next_linked_before_commit`.
    fn linked_fault(&self) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_linked
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Db("injected fault before the commit".into()));
        }
        Ok(())
    }

    /// Make the next `update_run_params` fail, as a store error would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_update_run_params(&self) {
        self.fail_update_params
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Make the next `list_launches` fail, as a store error would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_list_launches(&self) {
        self.fail_list_launches
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Make the next `transition` fail, as a store error would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_transition(&self) {
        self.fail_transition
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The next `transition` or `transition_chain` commits and never returns: its caller dies
    /// right after the write.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn stall_next_transition(&self) {
        self.stall_transition
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(feature = "test-hooks")]
    async fn stalled(&self) {
        let stall = &self.stall_transition;
        if stall.swap(false, std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }

    /// Make the next `set_waiting_reason(_, None)` fail, as a store error would.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn fail_next_clear_waiting_reason(&self) {
        self.fail_clear_waiting
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The next `transition` to `failed` finds the run failed by another writer meanwhile.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub fn lose_next_failure_race(&self) {
        self.lose_failure_race
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: open a write transaction, insert an event, then never finish.
    /// Dropping the returned future (timeout or abort) must leave the store usable.
    #[doc(hidden)]
    #[cfg(feature = "test-hooks")]
    pub async fn stall_in_write_tx(&self) -> Result<()> {
        let c = self.begin().await?;
        let ev = NewEvent {
            project: None,
            run_id: None,
            ticket: None,
            kind: "stalled".into(),
            judgment: false,
            payload: None,
        };
        insert_event_on(&c, self.now(), &ev).await?;
        std::future::pending::<()>().await;
        Ok(())
    }

    fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    fn now_ms(&self) -> i64 {
        self.clock.now().as_millisecond()
    }

    /// Lock the connection. A future dropped between BEGIN and COMMIT leaves the
    /// transaction open, so roll it back before anyone else uses the connection.
    async fn lock(&self) -> Result<tokio::sync::MutexGuard<'_, Conn>> {
        let g = self.conn.lock().await;
        if !g.is_autocommit()? {
            g.execute("ROLLBACK", ()).await?;
        }
        Ok(g)
    }

    /// Set one nullable run column (a fixed name from this module), not touching `updated_at`.
    async fn set_run_col(&self, id: RunId, col: &str, v: Value) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            &format!("UPDATE runs SET {col}=?1 WHERE id=?2"),
            vec![v, Value::Integer(id)],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    /// `UPDATE launches SET {set} WHERE id=?N`; `params` fill `?1..` and the id follows.
    async fn update_launch(&self, launch: &str, set: &str, params: Vec<Value>) -> Result<()> {
        let c = self.begin().await?;
        let r = update_launch_on(&c, launch, set, params).await;
        finish(&c, r).await
    }

    async fn begin(&self) -> Result<tokio::sync::MutexGuard<'_, Conn>> {
        let g = self.lock().await?;
        g.execute("BEGIN IMMEDIATE", ()).await?;
        Ok(g)
    }
}

const OPEN_ATTEMPTS: u32 = 5;

/// A failure of a read-only open that a concurrent writer causes and that passes on its own.
fn passes_on_retry(e: &Error) -> bool {
    match e {
        Error::Busy(_) => true,
        Error::Db(m) => ["short read on WAL frame", "is locked"]
            .iter()
            .any(|t| m.contains(t)),
        _ => false,
    }
}

/// Run `f` up to [`OPEN_ATTEMPTS`] times while it fails with [`passes_on_retry`], sleeping
/// 2, 4, 8 and 16 ms in between. Any other error is returned at once. The sleep blocks the
/// thread: some callers build a runtime without a timer, where `tokio::time::sleep` panics.
async fn retry_transient<T, F, Fut>(mut f: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut delay = std::time::Duration::from_millis(2);
    for _ in 1..OPEN_ATTEMPTS {
        match f().await {
            Err(e) if passes_on_retry(&e) => std::thread::sleep(delay),
            r => return r,
        }
        delay *= 2;
    }
    f().await
}

async fn migrate(c: &Conn, path: &Path) -> Result<()> {
    let version = match one(c, "PRAGMA user_version", vec![]).await? {
        Some(r) => usize::try_from(r.i(0)?).map_err(|e| Error::Db(e.to_string()))?,
        None => 0,
    };
    if version > MIGRATIONS.len() {
        return Err(Error::Db(format!(
            "database schema version {version} is newer than this build ({})",
            MIGRATIONS.len()
        )));
    }
    if version > 0 && version < MIGRATIONS.len() {
        // A build that predates the migration refuses the upgraded file. Downgrading means
        // restoring this copy (`<db>.v<old>.bak`); it is rewritten, so the latest one stays.
        let mut name = path.as_os_str().to_owned();
        name.push(format!(".v{version}.bak"));
        let bak = std::path::PathBuf::from(name);
        match std::fs::remove_file(&bak) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(Error::Io {
                    path: bak,
                    source: e,
                });
            }
        }
        let quoted = bak.to_string_lossy().replace('\'', "''");
        c.execute(&format!("VACUUM INTO '{quoted}'"), ()).await?;
    }
    for (i, sql) in MIGRATIONS.iter().enumerate().skip(version) {
        c.execute("BEGIN IMMEDIATE", ()).await?;
        let r: Result<()> = async {
            for stmt in sql.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
                c.execute(stmt, ()).await?;
            }
            c.execute(&format!("PRAGMA user_version = {}", i + 1), ())
                .await?;
            Ok(())
        }
        .await;
        finish(c, r).await?;
    }
    Ok(())
}

impl TursoStore {
    /// Insert a launch with number `at`, else the next one of its run.
    async fn insert_numbered(&self, l: NewLaunch, at: Option<u32>) -> Result<LaunchRow> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let next = match one(
                &c,
                "SELECT coalesce(max(n), 0) FROM launches WHERE run_id=?1",
                vec![Value::Integer(l.run_id)],
            )
            .await?
            {
                Some(r) => r.i(0)? + 1,
                None => 1,
            };
            let n = at.map_or(next, i64::from);
            exec(
                &c,
                "INSERT INTO launches(id, run_id, n, started_at, account, runtime, model, claude_home, host) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                vec![
                    Value::Text(l.id.clone()),
                    Value::Integer(l.run_id),
                    Value::Integer(n),
                    Value::Integer(now),
                    text(&l.account),
                    text(&l.runtime),
                    text(&l.model),
                    text(&l.claude_home),
                    text(&l.host),
                ],
            )
            .await?;
            let row = one(
                &c,
                &format!("SELECT {LAUNCH_COLS} FROM launches WHERE id=?1"),
                vec![Value::Text(l.id)],
            )
            .await?
            .ok_or_else(|| Error::Db("launch vanished".into()))?;
            launch_row(&row)
        }
        .await;
        finish(&c, r).await
    }
}

#[async_trait]
impl Store for TursoStore {
    fn events_written(&self) -> watch::Receiver<u64> {
        self.events.subscribe()
    }

    async fn upsert_project(&self, p: &Project) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "INSERT INTO projects(name, root, adopted_at) VALUES (?1, ?2, ?3) \
             ON CONFLICT(name) DO UPDATE SET root = excluded.root",
            vec![
                Value::Text(p.name.clone()),
                Value::Text(p.root.to_string_lossy().into_owned()),
                Value::Integer(now),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn mark_adopted(&self, project: &str) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE projects SET adopted_at=?1 WHERE name=?2",
            vec![Value::Integer(now), Value::Text(project.into())],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("project {project}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn insert_run(&self, run: NewRun) -> Result<RunRow> {
        let c = self.begin().await?;
        let r = insert_run_on(&c, self.now(), run, None).await;
        finish(&c, r).await
    }

    async fn insert_managed_run(&self, run: NewRun, manager: Option<&str>) -> Result<RunRow> {
        let c = self.begin().await?;
        let r = async {
            let row = insert_run_on(&c, self.now(), run, manager).await?;
            if manager.is_some() {
                self.manager_fault()?;
            }
            Ok(row)
        }
        .await;
        finish(&c, r).await
    }

    async fn insert_imported_run(
        &self,
        run: NewRun,
        state: RunState,
        enqueued_at: Option<i64>,
        launch: Option<ImportedLaunch>,
    ) -> Result<(RunRow, Option<LaunchRow>)> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let kind = run.kind.as_str().to_string();
            let key = vec![
                Value::Text(run.project.clone()),
                Value::Text(run.ticket.clone()),
                Value::Text(kind.clone()),
            ];
            let open = one(&c, "SELECT id FROM runs WHERE project=?1 AND ticket=?2 AND kind=?3 AND state <> 'closed'", key.clone()).await?;
            if open.is_some() {
                return Err(Error::RunExists);
            }
            let attempt = match one(&c, "SELECT coalesce(max(attempt), 0) FROM runs WHERE project=?1 AND ticket=?2 AND kind=?3", key).await? {
                Some(r) => r.i(0)? + 1,
                None => 1,
            };
            let ins = exec(
                &c,
                "INSERT INTO runs(project, ticket, kind, attempt, parent_run, state, exec, runtime, persona, model, effort, \
                 cwd, run_dir, priority, enqueued_at, created_at, updated_at, rex_session, review_sha, exec_host, rounds, oc_session) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?16,?17,?18,?19,?20,?21)",
                vec![
                    Value::Text(run.project.clone()),
                    Value::Text(run.ticket.clone()),
                    Value::Text(kind),
                    Value::Integer(attempt),
                    int(run.parent_run),
                    Value::Text(state.as_str().into()),
                    Value::Text(exec_str(run.exec).into()),
                    text(&run.runtime),
                    text(&run.persona),
                    text(&run.model),
                    text(&run.effort),
                    text(&run.cwd.as_ref().map(|p| p.to_string_lossy().into_owned())),
                    Value::Text(run.run_dir.to_string_lossy().into_owned()),
                    Value::Integer(run.priority),
                    int(enqueued_at),
                    Value::Integer(now),
                    text(&run.rex_session),
                    text(&run.review_sha),
                    text(&run.exec_host),
                    int(run.rounds.map(i64::from)),
                    text(&run.oc_session),
                ],
            )
            .await;
            match ins {
                Ok(_) => {}
                Err(Error::Constraint(m)) if is_one_open_run_violation(&m) => return Err(Error::RunExists),
                Err(e) => return Err(e),
            }
            let id = c.last_insert_rowid();
            insert_event_on(
                &c,
                now,
                &NewEvent {
                    project: Some(run.project.clone()),
                    run_id: Some(id),
                    ticket: Some(run.ticket.clone()),
                    kind: "run_created".into(),
                    judgment: false,
                    payload: Some(serde_json::json!({ "imported": true, "state": state.as_str() })),
                },
            )
            .await?;
            if launch.is_some() {
                // a liveness baseline: the adopted worker was alive when it was imported
                exec(
                    &c,
                    "UPDATE runs SET prog_at=?1 WHERE id=?2",
                    vec![Value::Integer(now), Value::Integer(id)],
                )
                .await?;
            }
            let launch_row = match launch {
                Some(l) => {
                    exec(
                        &c,
                        "INSERT INTO launches(id, run_id, n, window_id, block_id, started_at, messages, runtime, model, oc_base) \
                         VALUES (?1,?2,1,?3,?4,?5,?6,?7,?8,?9)",
                        vec![
                            Value::Text(l.id.clone()),
                            Value::Integer(id),
                            text(&l.window_id),
                            text(&l.block_id),
                            int(l.started_at),
                            Value::Integer(l.messages),
                            text(&l.runtime),
                            text(&l.model),
                            int(l.oc_base),
                        ],
                    )
                    .await?;
                    let row = one(
                        &c,
                        &format!("SELECT {LAUNCH_COLS} FROM launches WHERE id=?1"),
                        vec![Value::Text(l.id)],
                    )
                    .await?
                    .ok_or_else(|| Error::Db("launch vanished".into()))?;
                    Some(launch_row(&row)?)
                }
                None => None,
            };
            Ok((get_run_on(&c, id).await?, launch_row))
        }
        .await;
        finish(&c, r).await
    }

    async fn get_run(&self, id: RunId) -> Result<RunRow> {
        let c = self.lock().await?;
        get_run_on(&c, id).await
    }

    async fn find_run(&self, project: &str, ticket: &str, kind: RunKind) -> Result<Option<RunRow>> {
        let c = self.lock().await?;
        let row = one(
            &c,
            &format!("SELECT {RUN_COLS} FROM runs WHERE project=?1 AND ticket=?2 AND kind=?3 ORDER BY attempt DESC LIMIT 1"),
            vec![Value::Text(project.into()), Value::Text(ticket.into()), Value::Text(kind.as_str().into())],
        )
        .await?;
        row.map(|r| run_row(&r)).transpose()
    }

    async fn list_runs(&self, f: RunFilter) -> Result<Vec<RunRow>> {
        let mut conds = Vec::new();
        let mut params = Vec::new();
        let mut add = |col: &str, v: String| {
            params.push(Value::Text(v));
            conds.push(format!("{col} = ?{}", params.len()));
        };
        if let Some(p) = f.project {
            add("project", p);
        }
        if let Some(t) = f.ticket {
            add("ticket", t);
        }
        if let Some(k) = f.kind {
            add("kind", k.as_str().into());
        }
        if let Some(s) = f.state {
            add("state", s.as_str().into());
        }
        if f.open_only {
            conds.push("state <> 'closed'".into());
        }
        let wher = if conds.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conds.join(" AND "))
        };
        let sql = format!(
            "SELECT {RUN_COLS} FROM runs{wher} ORDER BY priority DESC, enqueued_at ASC, id ASC"
        );
        let c = self.lock().await?;
        all(&c, &sql, params).await?.iter().map(run_row).collect()
    }

    async fn transition(
        &self,
        id: RunId,
        to: RunState,
        cause: Cause,
        note: Option<String>,
    ) -> Result<RunRow> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_transition
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Other("transition failed (test hook)".into()));
        }
        #[cfg(feature = "test-hooks")]
        if to == RunState::Failed
            && self
                .lose_failure_race
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let other = Some("window closed".to_owned());
            self.transition_chain(id, &[(to, cause)], other).await?;
        }
        let c = self.begin().await?;
        let now = self.now();
        let r = transition_on(&c, (now, self.now_ms()), id, to, cause, note, None).await;
        let r = finish(&c, r).await;
        drop(c);
        #[cfg(feature = "test-hooks")]
        self.stalled().await;
        r
    }

    async fn close_owing(&self, id: RunId, cause: Cause, key: &str) -> Result<RunRow> {
        let c = self.begin().await?;
        let now = self.now();
        let at = (now, self.now_ms());
        let r = async {
            let row = transition_on(&c, at, id, RunState::Closed, cause, None, None).await?;
            exec(
                &c,
                "INSERT INTO meta(key, value) VALUES (?1,'1') \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                vec![Value::Text(key.into())],
            )
            .await?;
            Ok(row)
        }
        .await;
        let r = finish(&c, r).await;
        drop(c);
        #[cfg(feature = "test-hooks")]
        self.stalled().await;
        r
    }

    async fn transition_chain(
        &self,
        id: RunId,
        steps: &[(RunState, Cause)],
        note: Option<String>,
    ) -> Result<RunRow> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let mut last = get_run_on(&c, id).await?;
            for (to, cause) in steps {
                last = transition_on(
                    &c,
                    (now, self.now_ms()),
                    id,
                    *to,
                    *cause,
                    note.clone(),
                    None,
                )
                .await?;
            }
            Ok(last)
        }
        .await;
        let r = finish(&c, r).await;
        drop(c);
        #[cfg(feature = "test-hooks")]
        self.stalled().await;
        r
    }

    async fn requeue_with_params(&self, id: RunId, params: &str, now: i64) -> Result<bool> {
        let v: serde_json::Value = serde_json::from_str(params)
            .map_err(|e| Error::Constraint(format!("requeue params: {e}")))?;
        let text = |k: &str| {
            v.get(k)
                .and_then(|x| x.as_str())
                .map_or(Value::Null, |x| Value::Text(x.into()))
        };
        let priority = v
            .get("priority")
            .and_then(serde_json::Value::as_i64)
            .map_or(Value::Null, Value::Integer);
        let c = self.begin().await?;
        let r = async {
            if get_run_on(&c, id).await?.state != RunState::Failed {
                return Ok(false);
            }
            exec(
                &c,
                "UPDATE runs SET priority=COALESCE(?1, priority), runtime=COALESCE(?2, runtime), \
                 model=COALESCE(?3, model), limited_until=NULL, fail_kind=NULL, updated_at=?4 \
                 WHERE id=?5",
                vec![
                    priority,
                    text("runtime"),
                    text("model"),
                    Value::Integer(now),
                    Value::Integer(id),
                ],
            )
            .await?;
            #[cfg(feature = "test-hooks")]
            if self
                .fail_requeue
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::Db("injected fault after the params update".into()));
            }
            transition_on(
                &c,
                (now, self.now_ms()),
                id,
                RunState::Queued,
                Cause::Relaunch,
                Some("worker died, requeued".into()),
                None,
            )
            .await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn claim_queued(&self, id: RunId) -> Result<bool> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let n = exec(
                &c,
                "UPDATE runs SET state='spawning', waiting_reason=NULL, updated_at=?1 \
                 WHERE id=?2 AND state='queued'",
                vec![Value::Integer(now), Value::Integer(id)],
            )
            .await?;
            if n == 0 {
                return Ok(false);
            }
            let cur = get_run_on(&c, id).await?;
            insert_event_on(
                &c,
                now,
                &NewEvent {
                    project: Some(cur.project),
                    run_id: Some(id),
                    ticket: Some(cur.ticket),
                    kind: "state_changed".into(),
                    judgment: false,
                    payload: Some(serde_json::json!({"from": "queued", "to": "spawning", "cause": Cause::Scheduler, "note": null})),
                },
            )
            .await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn insert_launch(&self, l: NewLaunch) -> Result<LaunchRow> {
        self.insert_numbered(l, None).await
    }

    async fn insert_adopted_launch(&self, l: NewLaunch, n: u32) -> Result<LaunchRow> {
        self.insert_numbered(l, Some(n)).await
    }

    async fn set_launch_ran(
        &self,
        id: &str,
        account: Option<&str>,
        model: Option<&str>,
    ) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE launches SET account=COALESCE(?1, account), model=COALESCE(?2, model) WHERE id=?3",
            vec![
                account.map_or(Value::Null, |a| Value::Text(a.into())),
                model.map_or(Value::Null, |m| Value::Text(m.into())),
                Value::Text(id.into()),
            ],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("launch {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn set_launch_rex(
        &self,
        id: &str,
        window_id: Option<&str>,
        block_id: &str,
    ) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE launches SET window_id=COALESCE(?1, window_id), block_id=?2 WHERE id=?3",
            vec![
                window_id.map_or(Value::Null, |w| Value::Text(w.into())),
                Value::Text(block_id.into()),
                Value::Text(id.into()),
            ],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("launch {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn end_launch(&self, id: &str, verdict: Verdict, tokens: Option<Tokens>) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let t = |f: fn(&Tokens) -> u64| {
            tokens.as_ref().map_or(Value::Null, |t| {
                Value::Integer(i64::try_from(f(t)).unwrap_or(i64::MAX))
            })
        };
        let r = exec(
            &c,
            "UPDATE launches SET ended_at=?1, verdict=?2, tokens_in=?3, tokens_out=?4, tokens_cache_read=?5, \
             tokens_cache_write=?6 WHERE id=?7",
            vec![
                Value::Integer(now),
                Value::Text(verdict.as_str().into()),
                t(|t| t.input),
                t(|t| t.output),
                t(|t| t.cache_read),
                t(|t| t.cache_write),
                Value::Text(id.into()),
            ],
        )
        .await
        .and_then(|n| if n == 0 { Err(Error::NotFound(format!("launch {id}"))) } else { Ok(()) });
        finish(&c, r).await
    }

    async fn append_event(&self, e: NewEvent) -> Result<EventId> {
        let c = self.begin().await?;
        let now = self.now();
        let r = insert_event_on(&c, now, &e).await;
        finish(&c, r).await
    }

    async fn events_after(
        &self,
        cursor: EventId,
        f: EventFilter,
        limit: u32,
    ) -> Result<Vec<EventRow>> {
        let mut conds = vec!["id > ?1".to_string()];
        let mut params = vec![Value::Integer(cursor)];
        let shared = f.manager == ManagerFilter::Shared;
        if let Some(p) = f.project {
            // as it reads inside the `projects` array of a host's notice
            let quoted = serde_json::Value::from(p.as_str()).to_string();
            params.push(Value::Text(p));
            let n = params.len();
            let mut own = format!("project = ?{n}");
            if shared {
                own = format!("({own} AND kind = 'RELOAD')");
            }
            conds.push(if f.with_global || shared {
                // and the notices of the hosts that held open runs of the project, and every
                // notice about a host that did not reach the owner
                params.push(Value::Text(quoted));
                let q = params.len();
                format!(
                    "({own} OR (project IS NULL AND (kind IN ('NO_SPAWN','NO_SPAWN_CLEARED') \
                     OR (kind = 'NEEDS_OWNER' AND run_id IS NULL \
                     AND instr(json_extract(payload, '$.projects'), ?{q}) > 0) \
                     OR (kind = 'undelivered' AND run_id IS NULL))))"
                )
            } else {
                own
            });
        } else if shared {
            return Err(Error::Other("shared events are read per project".into()));
        }
        match f.manager {
            ManagerFilter::Any | ManagerFilter::Shared => {}
            ManagerFilter::Default => conds.push("manager IS NULL".into()),
            ManagerFilter::Named(m) => {
                params.push(Value::Text(m));
                conds.push(format!("manager = ?{}", params.len()));
            }
        }
        if let Some(r) = f.run_id {
            params.push(Value::Integer(r));
            conds.push(format!("run_id = ?{}", params.len()));
        }
        if let Some(k) = f.kind {
            params.push(Value::Text(k));
            conds.push(format!("kind = ?{}", params.len()));
        }
        if f.judgment_only {
            conds.push("judgment = 1".into());
        }
        params.push(Value::Integer(i64::from(limit)));
        let sql = format!(
            "SELECT id, ts, project, run_id, ticket, kind, judgment, payload, manager FROM events WHERE {} ORDER BY id ASC LIMIT ?{}",
            conds.join(" AND "),
            params.len()
        );
        #[cfg(feature = "test-hooks")]
        self.event_reads.lock().unwrap().push(cursor);
        let c = self.lock().await?;
        let rows = all(&c, &sql, params).await?;
        drop(c);
        if rows.is_empty() {
            self.late_write(LogRead::Empty).await?;
        }
        rows.iter()
            .map(|r| {
                Ok(EventRow {
                    id: r.i(0)?,
                    ts: r.oi(1)?.unwrap_or(0),
                    project: r.os(2)?,
                    run_id: r.oi(3)?,
                    ticket: r.os(4)?,
                    kind: r.s(5)?,
                    judgment: r.i(6)? != 0,
                    payload: r
                        .os(7)?
                        .map(|p| {
                            serde_json::from_str(&p)
                                .map_err(|e| Error::Db(format!("event payload: {e}")))
                        })
                        .transpose()?,
                    manager: r.os(8)?,
                })
            })
            .collect()
    }

    async fn max_event_id(&self) -> Result<Option<EventId>> {
        let c = self.lock().await?;
        let row = one(&c, "SELECT max(id) FROM events", vec![]).await?;
        drop(c);
        self.late_write(LogRead::MaxId).await?;
        match row {
            Some(r) => r.oi(0),
            None => Ok(None),
        }
    }

    async fn cursor(&self, consumer: &str) -> Result<EventId> {
        let c = self.lock().await?;
        match one(
            &c,
            "SELECT cursor FROM consumers WHERE name=?1",
            vec![Value::Text(consumer.into())],
        )
        .await?
        {
            Some(r) => r.i(0),
            None => Ok(0),
        }
    }

    async fn set_cursor(&self, consumer: &str, cursor: EventId) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "INSERT INTO consumers(name, cursor, seen_at) VALUES (?1,?2,?3) \
             ON CONFLICT(name) DO UPDATE SET cursor=excluded.cursor, seen_at=excluded.seen_at",
            vec![
                Value::Text(consumer.into()),
                Value::Integer(cursor),
                Value::Integer(now),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn advance_cursor(&self, consumer: &str, to: EventId) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_advance
            .lock()
            .unwrap()
            .take_if(|c| c == consumer)
            .is_some()
        {
            return Err(Error::Db("injected fault: advance_cursor".into()));
        }
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO consumers(name, cursor, seen_at) VALUES (?1,?2,?3) \
             ON CONFLICT(name) DO UPDATE SET cursor=max(consumers.cursor, excluded.cursor), \
             seen_at=excluded.seen_at",
            vec![
                Value::Text(consumer.into()),
                Value::Integer(to),
                Value::Integer(self.now()),
            ],
        )
        .await
        .map(drop);
        finish(&c, r).await
    }

    async fn append_outcome_note(&self, launch: &str, text: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE outcomes SET note=CASE WHEN note IS NULL THEN ?1 ELSE note || '; ' || ?1 END \
             WHERE launch_id=?2 AND (note IS NULL OR instr(note, ?1)=0)",
            vec![Value::Text(text.into()), Value::Text(launch.into())],
        )
        .await
        .map(drop);
        finish(&c, r).await
    }

    async fn insert_outcome(&self, o: Outcome) -> Result<bool> {
        let c = self.begin().await?;
        let r = async {
            if one(&c, "SELECT 1 FROM outcomes WHERE launch_id=?1", vec![Value::Text(o.launch_id.clone())]).await?.is_some() {
                return Ok(false);
            }
            let tokens = o
                .tokens
                .as_ref()
                .map(|t| serde_json::to_string(t).map_err(|e| Error::Db(e.to_string())))
                .transpose()?;
            exec(
                &c,
                "INSERT INTO outcomes(launch_id, run_id, ts, project, ticket, runtime, persona, model, effort, started, closed, \
                 duration_s, final_state, verdict, launches, messages, note, tokens, source, account) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)",
                vec![
                    Value::Text(o.launch_id),
                    int(o.run_id),
                    Value::Integer(o.ts),
                    Value::Text(o.project),
                    Value::Text(o.ticket),
                    text(&o.runtime),
                    text(&o.persona),
                    text(&o.model),
                    text(&o.effort),
                    Value::Integer(o.started),
                    Value::Integer(o.closed),
                    Value::Integer(o.duration_s),
                    Value::Text(o.final_state),
                    o.verdict.map_or(Value::Null, |v| Value::Text(v.as_str().into())),
                    Value::Integer(o.launches),
                    Value::Integer(o.messages),
                    text(&o.note),
                    text(&tokens),
                    text(&o.source),
                    text(&o.account),
                ],
            )
            .await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn list_outcomes(&self, run: RunId) -> Result<Vec<Outcome>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!("{OUTCOME_SELECT} WHERE run_id=?1 ORDER BY ts ASC, launches ASC"),
            vec![Value::Integer(run)],
        )
        .await?
        .iter()
        .map(outcome_from_row)
        .collect()
    }

    async fn list_outcomes_by_project(
        &self,
        project: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Outcome>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!(
                "{OUTCOME_SELECT} WHERE (?1 IS NULL OR project=?1) \
                 ORDER BY ts DESC, launches DESC LIMIT ?2"
            ),
            vec![
                project.map_or(Value::Null, |p| Value::Text(p.into())),
                Value::Integer(i64::from(limit)),
            ],
        )
        .await?
        .iter()
        .map(outcome_from_row)
        .collect()
    }

    async fn list_outcomes_since(
        &self,
        project: Option<&str>,
        since: Option<i64>,
    ) -> Result<Vec<Outcome>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!(
                "{OUTCOME_SELECT} WHERE (?1 IS NULL OR project=?1) AND (?2 IS NULL OR ts >= ?2) \
                 ORDER BY ts ASC, launches ASC"
            ),
            vec![
                project.map_or(Value::Null, |p| Value::Text(p.into())),
                int(since),
            ],
        )
        .await?
        .iter()
        .map(outcome_from_row)
        .collect()
    }

    async fn apply_spool_at(
        &self,
        uuid: &str,
        op: SpoolOp,
        ts_ms: Option<i64>,
    ) -> Result<ApplyResult> {
        let c = self.begin().await?;
        let r = apply_once(&c, self.now(), self.now_ms(), uuid, &op, ts_ms).await;
        finish(&c, r).await
    }

    async fn place_run(&self, id: RunId, host: Option<&str>) -> Result<bool> {
        let c = self.begin().await?;
        let r = async {
            let run = get_run_on(&c, id).await?;
            // A local start may be in progress, whatever the launches say.
            if run.state == RunState::Spawning {
                return Ok(false);
            }
            if run.state != RunState::Queued {
                let latest = one(
                    &c,
                    "SELECT ended_at FROM launches WHERE run_id=?1 ORDER BY n DESC, \
                     (host IS NOT NULL AND block_id IS NULL AND verdict IS 'abandoned') ASC LIMIT 1",
                    vec![Value::Integer(id)],
                )
                .await?;
                if let Some(l) = latest
                    && l.oi(0)?.is_none()
                {
                    return Ok(false);
                }
            }
            if run.host.as_deref() != host {
                end_rebase_wait_on(&c, id).await?;
            }
            exec(
                &c,
                "UPDATE runs SET host=?1, cwd=CASE WHEN ?1 IS NULL THEN cwd END WHERE id=?2",
                vec![
                    host.map_or(Value::Null, |h| Value::Text(h.into())),
                    Value::Integer(id),
                ],
            )
            .await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn upsert_host(&self, h: &HostRow) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO hosts(name, state, detail, version, link_major, link_minor, last_beat, op_state, \
             beat, drain, down_since, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) \
             ON CONFLICT(name) DO UPDATE SET state=excluded.state, detail=excluded.detail, \
             version=excluded.version, link_major=excluded.link_major, link_minor=excluded.link_minor, \
             last_beat=excluded.last_beat, op_state=excluded.op_state, beat=excluded.beat, \
             down_since=excluded.down_since, updated_at=excluded.updated_at, \
             strand_notified_at=CASE WHEN excluded.state IN ('up','locked') THEN NULL ELSE hosts.strand_notified_at END",
            vec![
                Value::Text(h.name.clone()),
                Value::Text(h.state.clone()),
                text(&h.detail),
                text(&h.version),
                int(h.link_major.map(i64::from)),
                int(h.link_minor.map(i64::from)),
                int(h.last_beat),
                text(&h.op_state),
                text(&h.beat),
                Value::Integer(h.drain.into()),
                int(h.down_since),
                Value::Integer(h.updated_at),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn list_hosts(&self) -> Result<Vec<HostRow>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!("SELECT {HOST_COLS} FROM hosts ORDER BY name"),
            vec![],
        )
        .await?
        .iter()
        .map(host_row)
        .collect()
    }

    async fn set_host_drain(&self, name: &str, on: bool) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO hosts(name, state, drain, updated_at) VALUES (?1, 'never', ?2, ?3) \
             ON CONFLICT(name) DO UPDATE SET drain=excluded.drain, updated_at=excluded.updated_at",
            vec![
                Value::Text(name.into()),
                Value::Integer(on.into()),
                Value::Integer(self.now()),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn claim_strand_alert(&self, name: &str, now: i64, event: NewEvent) -> Result<bool> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE hosts SET strand_notified_at=?1 \
             WHERE name=?2 AND state='down' AND strand_notified_at IS NULL",
            vec![Value::Integer(now), Value::Text(name.into())],
        )
        .await;
        let r = match r {
            Ok(0) => Ok(false),
            Ok(_) => insert_event_on(&c, now, &event).await.map(|_| true),
            Err(e) => Err(e),
        };
        finish(&c, r).await
    }

    async fn placed(&self, id: RunId) -> Result<Option<PlacedRow>> {
        let c = self.lock().await?;
        let row = one(
            &c,
            "SELECT run_id, host, repo, branch, head_sha, host_cwd, rex_session, label, program_status, \
             updated_at FROM placed_runs WHERE run_id=?1",
            vec![Value::Integer(id)],
        )
        .await?;
        row.map(|r| {
            Ok(PlacedRow {
                run_id: r.i(0)?,
                host: r.s(1)?,
                repo: r.os(2)?,
                branch: r.os(3)?,
                head_sha: r.os(4)?,
                host_cwd: r.os(5)?,
                rex_session: r.os(6)?,
                label: r.os(7)?,
                program_status: r.os(8)?,
                updated_at: r.i(9)?,
            })
        })
        .transpose()
    }

    async fn upsert_placed(&self, p: &PlacedRow) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO placed_runs(run_id, host, repo, branch, head_sha, host_cwd, rex_session, label, \
             program_status, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) \
             ON CONFLICT(run_id) DO UPDATE SET host=excluded.host, repo=excluded.repo, \
             branch=excluded.branch, head_sha=excluded.head_sha, host_cwd=excluded.host_cwd, \
             rex_session=excluded.rex_session, label=excluded.label, \
             program_status=excluded.program_status, updated_at=excluded.updated_at",
            vec![
                Value::Integer(p.run_id),
                Value::Text(p.host.clone()),
                text(&p.repo),
                text(&p.branch),
                text(&p.head_sha),
                text(&p.host_cwd),
                text(&p.rex_session),
                text(&p.label),
                text(&p.program_status),
                Value::Integer(p.updated_at),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn link_launch(&self, id: &str) -> Result<Option<LinkLaunch>> {
        let c = self.lock().await?;
        one(
            &c,
            &format!("SELECT {LINK_LAUNCH_COLS} FROM link_launches WHERE launch_id=?1"),
            vec![Value::Text(id.into())],
        )
        .await?
        .as_ref()
        .map(link_launch_row)
        .transpose()
    }

    async fn link_launches(&self) -> Result<Vec<LinkLaunch>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!("SELECT {LINK_LAUNCH_COLS} FROM link_launches ORDER BY rowid"),
            vec![],
        )
        .await?
        .iter()
        .map(link_launch_row)
        .collect()
    }

    async fn link_launch_of_run(&self, run: RunId) -> Result<Option<LinkLaunch>> {
        let c = self.lock().await?;
        one(
            &c,
            &format!(
                // one that never opened loses: the run's tab is an older launch's
                "SELECT {LINK_LAUNCH_COLS} FROM link_launches WHERE local_run=?1 \
                 ORDER BY NOT EXISTS \
                 (SELECT 1 FROM launches WHERE id=link_launches.launch_id) ASC, \
                 rowid DESC LIMIT 1"
            ),
            vec![Value::Integer(run)],
        )
        .await?
        .as_ref()
        .map(link_launch_row)
        .transpose()
    }

    async fn insert_link_launch(&self, l: &LinkLaunch) -> Result<()> {
        let c = self.begin().await?;
        let r = insert_link_on(&c, l).await;
        finish(&c, r).await
    }

    async fn insert_linked_run(&self, run: NewRun, l: &LinkLaunch) -> Result<RunRow> {
        let c = self.begin().await?;
        let r = async {
            let row = insert_run_on(&c, self.now(), run, None).await?;
            let link = LinkLaunch {
                local_run: row.id,
                ..l.clone()
            };
            insert_link_on(&c, &link).await?;
            self.linked_fault()?;
            Ok(row)
        }
        .await;
        finish(&c, r).await
    }

    async fn record_link_launch(&self, l: &LinkLaunch, out: &OutboxEntry) -> Result<()> {
        let c = self.begin().await?;
        let r = async {
            let open = one(
                &c,
                "SELECT 1 FROM link_launches WHERE launch_id=?1 AND spawned IS NULL",
                vec![Value::Text(l.launch_id.clone())],
            )
            .await?
            .is_some();
            if open {
                insert_link_on(&c, l).await?;
                outbox_push_on(&c, out).await?;
            }
            self.linked_fault()
        }
        .await;
        finish(&c, r).await
    }

    async fn cap_link_run(&self, run: RunId, out: &OutboxEntry) -> Result<()> {
        let c = self.begin().await?;
        let r = async {
            let n = exec(
                &c,
                "UPDATE runs SET fail_kind='relaunch_cap', updated_at=?1 \
                 WHERE id=?2 AND fail_kind='process_exited'",
                vec![Value::Integer(self.now()), Value::Integer(run)],
            )
            .await?;
            if n > 0 {
                outbox_push_on(&c, out).await?;
            }
            self.linked_fault()
        }
        .await;
        finish(&c, r).await
    }

    async fn apply_spool_linked(
        &self,
        uuid: Uuid,
        op: &SpoolOp,
        ts_ms: i64,
        out: &[OutboxEntry],
    ) -> Result<ApplyResult> {
        let c = self.begin().await?;
        let r = async {
            let res = apply_once(&c, self.now(), self.now_ms(), &uuid, op, Some(ts_ms)).await?;
            if res == ApplyResult::Applied {
                for e in out {
                    // Dropping one would lose it for good: the op is never applied again.
                    if !outbox_push_on(&c, e).await? {
                        return Err(Error::Db(format!("outbox uuid {} already queued", e.uuid)));
                    }
                }
            }
            self.linked_fault()?;
            Ok(res)
        }
        .await;
        finish(&c, r).await
    }

    async fn link_outbox_push(&self, e: &OutboxEntry) -> Result<bool> {
        let c = self.begin().await?;
        let r = outbox_push_on(&c, e).await;
        finish(&c, r).await
    }

    async fn link_outbox_push_once(&self, run: RunId, key: &str, e: &OutboxEntry) -> Result<bool> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let n = exec(
                &c,
                "INSERT INTO notified(run_id, reason, channel, ts) SELECT ?1,?2,'link',?3 \
                 WHERE NOT EXISTS (SELECT 1 FROM notified \
                 WHERE run_id=?1 AND reason=?2 AND channel='link')",
                vec![
                    Value::Integer(run),
                    Value::Text(key.into()),
                    Value::Integer(now),
                ],
            )
            .await?;
            if n == 0 {
                return Ok(false);
            }
            outbox_push_on(&c, e).await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn link_outbox_head(&self, max: usize, max_bytes: usize) -> Result<Vec<OutboxEntry>> {
        let c = self.lock().await?;
        let rows = all(
            &c,
            "SELECT uuid, kind, launch_id, body, created_at FROM link_outbox ORDER BY seq LIMIT ?1",
            vec![Value::Integer(i64::try_from(max).unwrap_or(i64::MAX))],
        )
        .await?;
        let mut out: Vec<OutboxEntry> = Vec::new();
        let mut bytes = 0usize;
        for r in &rows {
            let e = OutboxEntry {
                uuid: r.s(0)?,
                kind: r.s(1)?,
                launch_id: r.s(2)?,
                body: r.s(3)?,
                created_at: r.i(4)?,
            };
            bytes = bytes.saturating_add(e.body.len());
            if bytes > max_bytes && !out.is_empty() {
                break;
            }
            out.push(e);
        }
        Ok(out)
    }

    async fn link_outbox_ack(&self, uuids: &[Uuid]) -> Result<()> {
        let c = self.begin().await?;
        let r = async {
            for u in uuids {
                exec(
                    &c,
                    "DELETE FROM link_outbox WHERE uuid=?1",
                    vec![Value::Text(u.clone())],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        finish(&c, r).await
    }

    async fn was_notified(&self, run: RunId, reason: &str) -> Result<bool> {
        let c = self.lock().await?;
        Ok(one(
            &c,
            "SELECT 1 FROM notified WHERE run_id=?1 AND reason=?2 AND channel='rex'",
            vec![Value::Integer(run), Value::Text(reason.into())],
        )
        .await?
        .is_some())
    }

    async fn notify_once(&self, run: RunId, reason: &str) -> Result<bool> {
        self.notify_once_on(run, reason, "rex").await
    }

    async fn notify_once_on(&self, run: RunId, reason: &str, channel: &str) -> Result<bool> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let key = vec![
                Value::Integer(run),
                Value::Text(reason.into()),
                Value::Text(channel.into()),
            ];
            if one(
                &c,
                "SELECT 1 FROM notified WHERE run_id=?1 AND reason=?2 AND channel=?3",
                key,
            )
            .await?
            .is_some()
            {
                return Ok(false);
            }
            exec(
                &c,
                "INSERT INTO notified(run_id, reason, channel, ts) VALUES (?1,?2,?3,?4)",
                vec![
                    Value::Integer(run),
                    Value::Text(reason.into()),
                    Value::Text(channel.into()),
                    Value::Integer(now),
                ],
            )
            .await?;
            Ok(true)
        }
        .await;
        finish(&c, r).await
    }

    async fn count_notified_since(&self, channel: &str, ts: i64) -> Result<u32> {
        let c = self.lock().await?;
        let n = match one(
            &c,
            "SELECT COUNT(*) FROM notified WHERE channel=?1 AND ts>=?2",
            vec![Value::Text(channel.into()), Value::Integer(ts)],
        )
        .await?
        {
            Some(r) => r.i(0)?,
            None => 0,
        };
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    async fn clear_notified(&self, run: RunId, reason: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "DELETE FROM notified WHERE run_id=?1 AND reason=?2 \
             AND channel IN ('rex','ntfy','link')",
            vec![Value::Integer(run), Value::Text(reason.into())],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn set_program_status(
        &self,
        id: RunId,
        state: Option<&str>,
        kind: Option<&str>,
        msg: Option<&str>,
    ) -> Result<()> {
        let c = self.begin().await?;
        // All None clears the status, including the timestamp.
        let at = if state.is_none() && kind.is_none() && msg.is_none() {
            Value::Null
        } else {
            Value::Integer(self.now())
        };
        let o = |v: Option<&str>| v.map_or(Value::Null, |s| Value::Text(s.into()));
        let r = exec(
            &c,
            "UPDATE runs SET prog_state=?1, prog_kind=?2, prog_msg=?3, prog_at=?4 WHERE id=?5",
            vec![o(state), o(kind), o(msg), at, Value::Integer(id)],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn set_rex_program_status(
        &self,
        id: RunId,
        state: &str,
        kind: Option<&str>,
        msg: Option<&str>,
    ) -> Result<bool> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let row = one(
                &c,
                "SELECT runtime, prog_state, prog_kind FROM runs WHERE id=?1",
                vec![Value::Integer(id)],
            )
            .await?
            .ok_or_else(|| Error::NotFound(format!("run {id}")))?;
            let stored = row.os(1)?;
            let keep = row.os(0)?.as_deref() == Some("opencode")
                && kind.is_none()
                && ((stored.as_deref() == Some(state) && row.os(2)?.is_some())
                    || (state == "idle" && stored.as_deref() == Some("error")));
            if keep {
                // a repeated report is still activity for stall detection; `idle` never is
                if state != "idle" {
                    exec(
                        &c,
                        "UPDATE runs SET prog_at=?1 WHERE id=?2",
                        vec![Value::Integer(now), Value::Integer(id)],
                    )
                    .await?;
                }
                return Ok(true);
            }
            let o = |v: Option<&str>| v.map_or(Value::Null, |s| Value::Text(s.into()));
            exec(
                &c,
                "UPDATE runs SET prog_state=?1, prog_kind=?2, prog_msg=?3, prog_at=?4 WHERE id=?5",
                vec![
                    Value::Text(state.into()),
                    o(kind),
                    o(msg),
                    Value::Integer(now),
                    Value::Integer(id),
                ],
            )
            .await?;
            Ok(false)
        }
        .await;
        finish(&c, r).await
    }

    async fn set_run_cwd(&self, id: RunId, cwd: &str) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE runs SET cwd=?1, updated_at=?2 WHERE id=?3",
            vec![
                Value::Text(cwd.to_owned()),
                Value::Integer(now),
                Value::Integer(id),
            ],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn set_waiting_reason(&self, id: RunId, reason: Option<String>) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        if reason.is_none()
            && self
                .fail_clear_waiting
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Db("injected waiting fault".into()));
        }
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE runs SET waiting_reason=?1, updated_at=?2 WHERE id=?3",
            vec![text(&reason), Value::Integer(now), Value::Integer(id)],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn meta_get(&self, key: &str) -> Result<Option<String>> {
        let c = self.lock().await?;
        one(
            &c,
            "SELECT value FROM meta WHERE key=?1",
            vec![Value::Text(key.into())],
        )
        .await?
        .map(|r| r.s(0))
        .transpose()
    }

    async fn meta_prefix(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let c = self.lock().await?;
        all(
            &c,
            "SELECT key, value FROM meta WHERE substr(key, 1, length(?1))=?1 ORDER BY key",
            vec![Value::Text(prefix.into())],
        )
        .await?
        .iter()
        .map(|r| Ok((r.s(0)?, r.s(1)?)))
        .collect()
    }

    async fn meta_set(&self, key: &str, value: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO meta(key, value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            vec![Value::Text(key.into()), Value::Text(value.into())],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn meta_delete(&self, key: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "DELETE FROM meta WHERE key=?1",
            vec![Value::Text(key.into())],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn meta_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let c = self.lock().await?;
        all(
            &c,
            // a range, not substr: it reads the key index
            "SELECT key FROM meta WHERE key >= ?1 AND key < ?2 ORDER BY key",
            vec![
                Value::Text(prefix.into()),
                Value::Text(format!("{prefix}{}", char::MAX)),
            ],
        )
        .await?
        .iter()
        .map(|r| r.s(0))
        .collect()
    }

    async fn list_consumers(&self) -> Result<Vec<String>> {
        let c = self.lock().await?;
        all(&c, "SELECT name FROM consumers ORDER BY name", vec![])
            .await?
            .iter()
            .map(|r| r.s(0))
            .collect()
    }

    async fn list_consumers_seen(&self) -> Result<Vec<(String, Option<i64>)>> {
        let c = self.lock().await?;
        all(
            &c,
            "SELECT name, seen_at FROM consumers ORDER BY name",
            vec![],
        )
        .await?
        .iter()
        .map(|r| Ok((r.s(0)?, r.oi(1)?)))
        .collect()
    }

    async fn run_by_dir(&self, dir: &str) -> Result<Option<RunRow>> {
        let c = self.lock().await?;
        let row = one(
            &c,
            &format!("SELECT {RUN_COLS} FROM runs WHERE run_dir=?1 ORDER BY attempt DESC, id DESC LIMIT 1"),
            vec![Value::Text(dir.into())],
        )
        .await?;
        row.map(|r| run_row(&r)).transpose()
    }

    async fn set_review_sha(&self, id: RunId, sha: Option<&str>) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE runs SET review_sha=?1, updated_at=?2 WHERE id=?3",
            vec![
                sha.map_or(Value::Null, |v| Value::Text(v.into())),
                Value::Integer(now),
                Value::Integer(id),
            ],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn set_checks(
        &self,
        id: RunId,
        pr: Option<u64>,
        state: Option<CheckState>,
        sha: Option<&str>,
    ) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let cur = get_run_on(&c, id).await?;
            let new_sha = sha.map(str::to_owned).or(cur.checks_sha.clone());
            // the rerun counter belongs to one sha
            let reruns = if new_sha == cur.checks_sha {
                cur.ci_reruns
            } else {
                0
            };
            exec(
                &c,
                "UPDATE runs SET pr=COALESCE(?1, pr), checks=COALESCE(?2, checks), checks_sha=?3, \
                 ci_reruns=?4, updated_at=?5 WHERE id=?6",
                vec![
                    pr.map_or(Value::Null, |n| Value::Integer(n as i64)),
                    state.map_or(Value::Null, |s| Value::Text(s.as_str().into())),
                    new_sha.map_or(Value::Null, Value::Text),
                    Value::Integer(i64::from(reruns)),
                    Value::Integer(now),
                    Value::Integer(id),
                ],
            )
            .await
            .map(|_| ())
        }
        .await;
        finish(&c, r).await
    }

    async fn bump_fix_round(&self, id: RunId) -> Result<u32> {
        let c = self.begin().await?;
        let r = async {
            exec(
                &c,
                "UPDATE runs SET fix_rounds=fix_rounds+1 WHERE id=?1",
                vec![Value::Integer(id)],
            )
            .await?;
            Ok(get_run_on(&c, id).await?.fix_rounds)
        }
        .await;
        finish(&c, r).await
    }

    async fn bump_ci_rerun(&self, id: RunId, sha: &str) -> Result<u32> {
        let c = self.begin().await?;
        let r = async {
            let cur = get_run_on(&c, id).await?;
            let n = if cur.checks_sha.as_deref() == Some(sha) {
                cur.ci_reruns + 1
            } else {
                1
            };
            exec(
                &c,
                "UPDATE runs SET ci_reruns=?1, checks_sha=?2 WHERE id=?3",
                vec![
                    Value::Integer(i64::from(n)),
                    Value::Text(sha.into()),
                    Value::Integer(id),
                ],
            )
            .await?;
            Ok(n)
        }
        .await;
        finish(&c, r).await
    }

    async fn set_merged_at(&self, id: RunId) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE runs SET merged_at=?1, updated_at=?1 WHERE id=?2",
            vec![Value::Integer(now), Value::Integer(id)],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn add_review_item(&self, item: NewReviewItem) -> Result<i64> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            exec(
                &c,
                "INSERT INTO review_items(project, run_id, reason, text, created_at, ticket, kind, url, title, \
                 note, state, review_note, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'',?5)",
                vec![
                    Value::Text(item.project),
                    item.run_id.map_or(Value::Null, Value::Integer),
                    Value::Text(item.reason),
                    Value::Text(item.note.clone()),
                    Value::Integer(now),
                    Value::Text(item.ticket),
                    Value::Text(item.kind.as_str().into()),
                    Value::Text(item.url),
                    Value::Text(item.title),
                    Value::Text(item.note),
                    Value::Text(item.state.as_str().into()),
                ],
            )
            .await?;
            Ok(c.last_insert_rowid())
        }
        .await;
        finish(&c, r).await
    }

    async fn add_review_item_at(
        &self,
        id: Option<i64>,
        item: NewReviewItem,
        created_at: i64,
        updated_at: i64,
    ) -> Result<i64> {
        let c = self.begin().await?;
        let r = async {
            let free = match id {
                Some(i) => one(&c, "SELECT 1 FROM review_items WHERE id=?1", vec![Value::Integer(i)])
                    .await?
                    .is_none(),
                None => false,
            };
            exec(
                &c,
                "INSERT INTO review_items(id, project, run_id, reason, text, created_at, ticket, kind, url, title, \
                 note, state, review_note, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'',?13)",
                vec![
                    if free { int(id) } else { Value::Null },
                    Value::Text(item.project),
                    int(item.run_id),
                    Value::Text(item.reason),
                    Value::Text(item.note.clone()),
                    Value::Integer(created_at),
                    Value::Text(item.ticket),
                    Value::Text(item.kind.as_str().into()),
                    Value::Text(item.url),
                    Value::Text(item.title),
                    Value::Text(item.note),
                    Value::Text(item.state.as_str().into()),
                    Value::Integer(updated_at),
                ],
            )
            .await?;
            Ok(c.last_insert_rowid())
        }
        .await;
        finish(&c, r).await
    }

    async fn list_review_items(&self, f: ReviewFilter) -> Result<Vec<ReviewItem>> {
        let c = self.lock().await?;
        let mut sql = format!("SELECT {REVIEW_COLS} FROM review_items WHERE 1=1");
        let mut params = Vec::new();
        let arg = |params: &mut Vec<Value>, v: Value| {
            params.push(v);
            params.len()
        };
        if let Some(p) = f.project {
            let n = arg(&mut params, Value::Text(p));
            sql.push_str(&format!(" AND project=?{n}"));
        }
        if let Some(u) = f.url {
            let n = arg(&mut params, Value::Text(u));
            sql.push_str(&format!(" AND url=?{n}"));
        }
        if let Some(t) = f.ticket {
            let n = arg(&mut params, Value::Text(t));
            sql.push_str(&format!(" AND ticket=?{n}"));
        }
        if let Some(r) = f.run_id {
            let n = arg(&mut params, Value::Integer(r));
            sql.push_str(&format!(" AND run_id=?{n}"));
        }
        if !f.states.is_empty() {
            let marks: Vec<String> = f
                .states
                .iter()
                .map(|st| format!("?{}", arg(&mut params, Value::Text(st.as_str().into()))))
                .collect();
            sql.push_str(&format!(" AND state IN ({})", marks.join(",")));
        }
        sql.push_str(" ORDER BY id");
        all(&c, &sql, params)
            .await?
            .iter()
            .map(review_row)
            .collect()
    }

    async fn update_review_item(&self, id: i64, u: ReviewUpdate) -> Result<ReviewItem> {
        let c = self.begin().await?;
        let now = self.now();
        let r = async {
            let n = exec(
                &c,
                "UPDATE review_items SET state=COALESCE(?1, state), note=COALESCE(?2, note), \
                 review_note=COALESCE(?3, review_note), updated_at=?4 WHERE id=?5",
                vec![
                    u.state
                        .map_or(Value::Null, |s| Value::Text(s.as_str().into())),
                    u.note.map_or(Value::Null, Value::Text),
                    u.review_note.map_or(Value::Null, Value::Text),
                    Value::Integer(now),
                    Value::Integer(id),
                ],
            )
            .await?;
            if n == 0 {
                return Err(Error::NotFound(format!("review item {id}")));
            }
            let row = one(
                &c,
                &format!("SELECT {REVIEW_COLS} FROM review_items WHERE id=?1"),
                vec![Value::Integer(id)],
            )
            .await?
            .ok_or_else(|| Error::NotFound(format!("review item {id}")))?;
            review_row(&row)
        }
        .await;
        finish(&c, r).await
    }

    async fn set_run_verdict(&self, id: RunId, verdict: Option<Verdict>) -> Result<()> {
        let c = self.begin().await?;
        let now = self.now();
        let r = exec(
            &c,
            "UPDATE runs SET verdict=?1, updated_at=?2 WHERE id=?3",
            vec![
                verdict.map_or(Value::Null, |v| Value::Text(v.as_str().into())),
                Value::Integer(now),
                Value::Integer(id),
            ],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("run {id}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn update_run_params(&self, id: RunId, p: RunParams) -> Result<RunRow> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_update_params
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Db("injected update fault".into()));
        }
        let c = self.begin().await?;
        let now = self.now();
        let text = |v: Option<String>| v.map_or(Value::Null, Value::Text);
        let exec_host = text(p.exec_host);
        let oc_session = text(p.oc_session);
        let r = async {
            let n = exec(
                &c,
                "UPDATE runs SET exec=COALESCE(?1, exec), runtime=COALESCE(?2, runtime), \
                 persona=COALESCE(?3, persona), model=COALESCE(?4, model), \
                 effort=COALESCE(?5, effort), priority=COALESCE(?9, priority), rounds=COALESCE(?10, rounds), \
                 oc_session=COALESCE(?11, oc_session), updated_at=?6, \
                 exec_host=CASE WHEN ?1 IS NULL THEN exec_host ELSE ?8 END WHERE id=?7",
                vec![
                    text(p.exec.map(|e| e.as_str().to_owned())),
                    text(p.runtime),
                    text(p.persona),
                    text(p.model),
                    text(p.effort),
                    Value::Integer(now),
                    Value::Integer(id),
                    exec_host,
                    p.priority.map_or(Value::Null, Value::Integer),
                    int(p.rounds.map(i64::from)),
                    oc_session,
                ],
            )
            .await?;
            if n == 0 {
                return Err(Error::NotFound(format!("run {id}")));
            }
            get_run_on(&c, id).await
        }
        .await;
        finish(&c, r).await
    }

    async fn list_launches(&self, run: RunId) -> Result<Vec<LaunchRow>> {
        #[cfg(feature = "test-hooks")]
        if self
            .fail_list_launches
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Other("list_launches failed (test hook)".into()));
        }
        let c = self.lock().await?;
        all(
            &c,
            // of two launches with one number, the one never opened comes first
            &format!(
                "SELECT {LAUNCH_COLS} FROM launches WHERE run_id=?1 ORDER BY n ASC, \
                 (host IS NOT NULL AND block_id IS NULL AND verdict IS 'abandoned') DESC"
            ),
            vec![Value::Integer(run)],
        )
        .await?
        .iter()
        .map(launch_row)
        .collect()
    }

    async fn list_projects(&self) -> Result<Vec<ProjectRow>> {
        let c = self.lock().await?;
        all(
            &c,
            "SELECT name, root, adopted_at FROM projects ORDER BY name",
            vec![],
        )
        .await?
        .iter()
        .map(|r| {
            Ok(ProjectRow {
                name: r.s(0)?,
                root: PathBuf::from(r.s(1)?),
                adopted_at: r.oi(2)?,
            })
        })
        .collect()
    }

    async fn bump_launch_messages(&self, launch: &str, by: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE launches SET messages = coalesce(messages, 0) + ?1 WHERE id=?2",
            vec![Value::Integer(by), Value::Text(launch.into())],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("launch {launch}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn touch_consumer(&self, name: &str, seen_at: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO consumers(name, cursor, seen_at) VALUES (?1, 0, ?2) \
             ON CONFLICT(name) DO UPDATE SET seen_at=excluded.seen_at",
            vec![Value::Text(name.into()), Value::Integer(seen_at)],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn latest_launch(&self, run: RunId) -> Result<Option<LaunchRow>> {
        let c = self.lock().await?;
        let row = one(
            &c,
            // of two launches with one number, the one a host refused and never opened loses
            &format!(
                "SELECT {LAUNCH_COLS} FROM launches WHERE run_id=?1 ORDER BY n DESC, \
                 (host IS NOT NULL AND block_id IS NULL AND verdict IS 'abandoned') ASC LIMIT 1"
            ),
            vec![Value::Integer(run)],
        )
        .await?;
        row.map(|r| launch_row(&r)).transpose()
    }

    async fn account_states(&self) -> Result<Vec<AccountState>> {
        let c = self.lock().await?;
        all(
            &c,
            "SELECT name, paused, limited_until, reason, updated_at FROM account_state ORDER BY name",
            vec![],
        )
        .await?
        .iter()
        .map(|r| {
            Ok(AccountState {
                name: r.s(0)?,
                paused: r.i(1)? != 0,
                limited_until: r.oi(2)?,
                reason: r.os(3)?,
                updated_at: r.i(4)?,
            })
        })
        .collect()
    }

    async fn set_account_paused(&self, name: &str, paused: bool, at: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO account_state(name, paused, updated_at) VALUES (?1, ?2, ?3) \
             ON CONFLICT(name) DO UPDATE SET paused=excluded.paused, updated_at=excluded.updated_at",
            vec![
                Value::Text(name.into()),
                Value::Integer(paused.into()),
                Value::Integer(at),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn set_account_limited(
        &self,
        name: &str,
        until: Option<i64>,
        reason: Option<&str>,
        at: i64,
    ) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO account_state(name, limited_until, reason, updated_at) VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT(name) DO UPDATE SET limited_until=excluded.limited_until, \
             reason=excluded.reason, updated_at=excluded.updated_at",
            vec![
                Value::Text(name.into()),
                int(until),
                reason.map_or(Value::Null, |v| Value::Text(v.into())),
                Value::Integer(at),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn account_pin(&self, scope: &str) -> Result<Option<String>> {
        let c = self.lock().await?;
        one(
            &c,
            "SELECT account FROM account_pins WHERE scope=?1",
            vec![Value::Text(scope.into())],
        )
        .await?
        .map(|r| r.s(0))
        .transpose()
    }

    async fn set_account_pin(&self, scope: &str, account: Option<&str>, at: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = match account {
            Some(a) => {
                exec(
                    &c,
                    "INSERT INTO account_pins(scope, account, updated_at) VALUES (?1, ?2, ?3) \
                     ON CONFLICT(scope) DO UPDATE SET account=excluded.account, updated_at=excluded.updated_at",
                    vec![
                        Value::Text(scope.into()),
                        Value::Text(a.into()),
                        Value::Integer(at),
                    ],
                )
                .await
            }
            None => {
                exec(
                    &c,
                    "DELETE FROM account_pins WHERE scope=?1",
                    vec![Value::Text(scope.into())],
                )
                .await
            }
        }
        .map(|_| ());
        finish(&c, r).await
    }

    async fn account_tokens(&self, account: &str, since: i64) -> Result<u64> {
        let c = self.lock().await?;
        let row = one(
            &c,
            "SELECT coalesce(sum(coalesce(tokens_in, 0) + coalesce(tokens_out, 0)), 0) FROM launches \
             WHERE account=?1 AND started_at >= ?2",
            vec![Value::Text(account.into()), Value::Integer(since)],
        )
        .await?;
        row.map_or(Ok(0), |r| to_u64(r.i(0)?))
    }

    async fn live_launches_for_account(&self, account: &str) -> Result<Vec<LaunchRow>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!(
                "SELECT {LAUNCH_COLS} FROM launches WHERE account=?1 AND ended_at IS NULL \
                 ORDER BY started_at, id"
            ),
            vec![Value::Text(account.into())],
        )
        .await?
        .iter()
        .map(launch_row)
        .collect()
    }

    async fn set_run_rex_session(&self, id: RunId, session: &str) -> Result<()> {
        self.set_run_col(id, "rex_session", Value::Text(session.into()))
            .await
    }

    async fn set_run_account(&self, run: RunId, account: Option<&str>) -> Result<()> {
        let v = account.map_or(Value::Null, |a| Value::Text(a.into()));
        self.set_run_col(run, "account", v).await
    }

    async fn set_run_manager(&self, run: RunId, manager: Option<&str>) -> Result<()> {
        let c = self.begin().await?;
        let r = async {
            let project = get_run_on(&c, run).await?.project;
            exec(
                &c,
                "UPDATE runs SET manager=?1 WHERE id=?2",
                vec![opt_text(manager.map(Into::into)), Value::Integer(run)],
            )
            .await?;
            match manager {
                Some(m) => ensure_lane(&c, &project, m).await,
                None => Ok(()),
            }
        }
        .await;
        finish(&c, r).await
    }

    async fn hand_over(
        &self,
        project: &str,
        ticket: &str,
        to: Option<&str>,
    ) -> Result<Option<HandoverReply>> {
        #[cfg(feature = "test-hooks")]
        {
            let due = self.before_hand_over.lock().unwrap().take();
            if let Some((uuid, op)) = due {
                self.apply_spool_once(&uuid, op).await?;
            }
        }
        let c = self.begin().await?;
        let r = async {
            // the work run speaks for the ticket; with it closed, a still open reviewer does
            let Some(row) = one(
                &c,
                &format!(
                    "SELECT {RUN_COLS} FROM runs WHERE project=?1 AND ticket=?2 AND \
                     state<>'closed' ORDER BY kind='work' DESC LIMIT 1"
                ),
                vec![Value::Text(project.into()), Value::Text(ticket.into())],
            )
            .await?
            else {
                return Ok(None);
            };
            let run = run_row(&row)?;
            let moved = exec(
                &c,
                "UPDATE runs SET manager=?1 WHERE project=?2 AND ticket=?3 AND state<>'closed' \
                 AND manager IS NOT ?1",
                vec![
                    opt_text(to.map(Into::into)),
                    Value::Text(project.into()),
                    Value::Text(ticket.into()),
                ],
            )
            .await?;
            if moved > 0 {
                if let Some(m) = to {
                    ensure_lane(&c, project, m).await?;
                }
                let detail = handover_detail(&c, &run).await?;
                // after the update: the event takes the new manager
                let event = EventKind::Handover.new_event(
                    Some(project),
                    Some(run.id),
                    Some(ticket),
                    &detail,
                );
                insert_event_on(&c, self.now(), &event).await?;
            }
            Ok(Some(HandoverReply {
                from: run.manager,
                moved: u32::try_from(moved).map_err(|e| Error::Db(e.to_string()))?,
            }))
        }
        .await;
        finish(&c, r).await
    }

    async fn set_run_gates(&self, run: RunId, gates: &[RunGate]) -> Result<()> {
        let v = match gates {
            [] => Value::Null,
            _ => Value::Text(
                serde_json::to_string(gates)
                    .map_err(|e| Error::Db(format!("runs.requires: {e}")))?,
            ),
        };
        self.set_run_col(run, "requires", v).await
    }

    async fn set_switch_to(&self, run: RunId, account: Option<&str>) -> Result<()> {
        let v = account.map_or(Value::Null, |a| Value::Text(a.into()));
        self.set_run_col(run, "switch_to", v).await
    }

    async fn clear_switch_to(&self, run: RunId, account: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE runs SET switch_to=NULL WHERE id=?1 AND switch_to=?2",
            vec![Value::Integer(run), Value::Text(account.into())],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn runs_with_switch(&self) -> Result<Vec<RunRow>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!("SELECT {RUN_COLS} FROM runs WHERE switch_to IS NOT NULL ORDER BY id"),
            vec![],
        )
        .await?
        .iter()
        .map(run_row)
        .collect()
    }

    async fn set_launch_session(&self, launch: &LaunchId, session_id: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE launches SET session_id=?1 WHERE id=?2",
            vec![Value::Text(session_id.into()), Value::Text(launch.clone())],
        )
        .await
        .and_then(|n| {
            if n == 0 {
                Err(Error::NotFound(format!("launch {launch}")))
            } else {
                Ok(())
            }
        });
        finish(&c, r).await
    }

    async fn set_stalled(&self, id: RunId, at: Option<i64>) -> Result<()> {
        self.set_run_col(id, "stalled_at", int(at)).await
    }

    async fn set_limited_until(&self, id: RunId, until: Option<i64>) -> Result<()> {
        self.set_run_col(id, "limited_until", int(until)).await
    }

    async fn set_fail_kind(&self, id: RunId, kind: Option<&str>) -> Result<()> {
        let v = kind.map_or(Value::Null, |k| Value::Text(k.into()));
        self.set_run_col(id, "fail_kind", v).await
    }

    async fn set_launch_cause(&self, launch: &str, cause: &str) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE launches SET cause=?1 WHERE id=?2",
            vec![Value::Text(cause.into()), Value::Text(launch.into())],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn count_scheduler_relaunches(&self, run: RunId, since: i64) -> Result<u32> {
        let c = self.lock().await?;
        let n = one(
            &c,
            "SELECT count(*) FROM launches l WHERE l.run_id=?1 AND l.n>1 AND l.started_at>=?2 \
             AND l.cause='scheduler' AND NOT EXISTS (SELECT 1 FROM launches prev \
             WHERE prev.run_id=l.run_id AND prev.n=l.n-1 AND prev.cause='login_timeout') \
             AND NOT (coalesce(l.verdict,'')='abandoned' \
             AND l.id IN (SELECT launch_id FROM link_launches))",
            vec![Value::Integer(run), Value::Integer(since)],
        )
        .await?
        .map(|r| r.i(0))
        .transpose()?
        .unwrap_or(0);
        u32::try_from(n).map_err(|e| Error::Db(e.to_string()))
    }

    async fn set_launch_nudge(
        &self,
        launch: &str,
        n: u32,
        at: i64,
        sig: Option<&str>,
    ) -> Result<()> {
        self.update_launch(
            launch,
            "nudges=?1, nudged_at=?2, nudge_sig=?3",
            vec![
                Value::Integer(i64::from(n)),
                Value::Integer(at),
                sig.map_or(Value::Null, |s| Value::Text(s.into())),
            ],
        )
        .await
    }

    async fn set_launch_round(&self, launch: &str, round: u32) -> Result<()> {
        self.update_launch(launch, "round=?1", vec![Value::Integer(i64::from(round))])
            .await
    }

    async fn set_launch_oc_base(&self, launch: &str, base: i64) -> Result<()> {
        self.update_launch(launch, "oc_base=?1", vec![Value::Integer(base)])
            .await
    }

    async fn touch_plugin(&self, launch: &str, at: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = touch_plugin_on(&c, launch, at).await;
        finish(&c, r).await
    }

    async fn raise_launch_tokens(&self, launch: &str, total: Tokens) -> Result<()> {
        let c = self.begin().await?;
        let r = raise_launch_tokens_on(&c, launch, total).await;
        finish(&c, r).await
    }

    async fn launch_run(&self, launch: &str) -> Result<Option<RunId>> {
        let c = self.lock().await?;
        one(
            &c,
            "SELECT run_id FROM launches WHERE id=?1",
            vec![Value::Text(launch.into())],
        )
        .await?
        .map(|r| r.i(0))
        .transpose()
    }

    async fn add_launch_tokens(&self, launch: &str, t: Tokens) -> Result<()> {
        let c = self.begin().await?;
        let r = add_launch_tokens_on(&c, launch, t).await;
        finish(&c, r).await
    }

    async fn import_mark(&self, source: &str, key: &str, target: &str, at: i64) -> Result<bool> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO imports(source, key, target, at) VALUES (?1,?2,?3,?4) \
             ON CONFLICT(source, key) DO NOTHING",
            vec![
                Value::Text(source.into()),
                Value::Text(key.into()),
                Value::Text(target.into()),
                Value::Integer(at),
            ],
        )
        .await
        .map(|n| n > 0);
        finish(&c, r).await
    }

    async fn import_seen(&self, source: &str, key: &str) -> Result<Option<String>> {
        let c = self.lock().await?;
        Ok(one(
            &c,
            "SELECT target FROM imports WHERE source=?1 AND key=?2",
            vec![Value::Text(source.into()), Value::Text(key.into())],
        )
        .await?
        .map(|r| r.os(0))
        .transpose()?
        .flatten())
    }

    async fn pr_comment_insert(&self, c: &PrComment) -> Result<bool> {
        let cn = self.begin().await?;
        let r = exec(
            &cn,
            &format!(
                "INSERT INTO pr_comments({PR_COMMENT_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) \
                 ON CONFLICT(run_id, comment_id) DO NOTHING"
            ),
            vec![
                Value::Integer(c.run_id),
                Value::Text(c.comment_id.clone()),
                Value::Text(c.kind.clone()),
                Value::Text(c.author.clone()),
                Value::Text(c.author_class.clone()),
                Value::Text(c.state.clone()),
                Value::Text(c.body.clone()),
                text(&c.url),
                text(&c.sha),
                Value::Integer(c.created_at),
                int(c.handled_at),
            ],
        )
        .await
        .map(|n| n > 0);
        finish(&cn, r).await
    }

    async fn pr_comment_body(&self, run: RunId, comment_id: &str, body: &str) -> Result<()> {
        let cn = self.begin().await?;
        let r = exec(
            &cn,
            "UPDATE pr_comments SET body=?3 WHERE run_id=?1 AND comment_id=?2",
            vec![
                Value::Integer(run),
                Value::Text(comment_id.into()),
                Value::Text(body.into()),
            ],
        )
        .await
        .map(|_| ());
        finish(&cn, r).await
    }

    async fn pr_comment_set(
        &self,
        run: RunId,
        comment_id: &str,
        state: &str,
        at: i64,
    ) -> Result<()> {
        let cn = self.begin().await?;
        let r = exec(
            &cn,
            "UPDATE pr_comments SET state=?3, handled_at=?4 WHERE run_id=?1 AND comment_id=?2",
            vec![
                Value::Integer(run),
                Value::Text(comment_id.into()),
                Value::Text(state.into()),
                Value::Integer(at),
            ],
        )
        .await
        .map(|_| ());
        finish(&cn, r).await
    }

    async fn pr_comments(&self, run: RunId, state: Option<&str>) -> Result<Vec<PrComment>> {
        let cn = self.lock().await?;
        let mut params = vec![Value::Integer(run)];
        let mut sql = format!("SELECT {PR_COMMENT_COLS} FROM pr_comments WHERE run_id=?1");
        if let Some(st) = state {
            sql.push_str(" AND state=?2");
            params.push(Value::Text(st.into()));
        }
        sql.push_str(" ORDER BY created_at, comment_id");
        all(&cn, &sql, params)
            .await?
            .iter()
            .map(pr_comment_row)
            .collect()
    }

    async fn pr_comment_since(&self, run: RunId) -> Result<Option<i64>> {
        let cn = self.lock().await?;
        one(
            &cn,
            "SELECT max(created_at) FROM pr_comments WHERE run_id=?1 AND substr(comment_id, 1, 3) IN ('rc:', 'ic:')",
            vec![Value::Integer(run)],
        )
        .await?
        .map_or(Ok(None), |r| r.oi(0))
    }

    async fn set_pr_review(
        &self,
        run: RunId,
        approvals: u32,
        changes_requested: bool,
    ) -> Result<()> {
        let cn = self.begin().await?;
        let r = exec(
            &cn,
            "UPDATE runs SET approvals=?2, changes_requested=?3 WHERE id=?1",
            vec![
                Value::Integer(run),
                Value::Integer(i64::from(approvals)),
                Value::Integer(i64::from(changes_requested)),
            ],
        )
        .await
        .map(|_| ());
        finish(&cn, r).await
    }

    async fn bump_pr_round(&self, run: RunId) -> Result<u32> {
        let cn = self.begin().await?;
        let r = async {
            exec(
                &cn,
                "UPDATE runs SET pr_rounds = pr_rounds + 1 WHERE id=?1",
                vec![Value::Integer(run)],
            )
            .await?;
            let row = one(
                &cn,
                "SELECT pr_rounds FROM runs WHERE id=?1",
                vec![Value::Integer(run)],
            )
            .await?
            .ok_or(Error::NotFound(format!("run {run}")))?;
            Ok(u32::try_from(row.i(0)?).unwrap_or(0))
        }
        .await;
        finish(&cn, r).await
    }

    async fn insert_janitor_action(&self, a: JanitorAction) -> Result<i64> {
        let c = self.begin().await?;
        let r = async {
            exec(
                &c,
                "INSERT INTO janitor_actions(ts, kind, path, bytes, dry_run, result) VALUES (?1,?2,?3,?4,?5,?6)",
                vec![
                    Value::Integer(a.ts),
                    Value::Text(a.kind),
                    Value::Text(a.path),
                    Value::Integer(i64::try_from(a.bytes).unwrap_or(i64::MAX)),
                    Value::Integer(i64::from(a.dry_run)),
                    Value::Text(a.result),
                ],
            )
            .await?;
            Ok(c.last_insert_rowid())
        }
        .await;
        finish(&c, r).await
    }

    async fn list_janitor_actions(&self, limit: u32) -> Result<Vec<JanitorAction>> {
        let c = self.lock().await?;
        all(
            &c,
            "SELECT id, ts, kind, path, bytes, dry_run, result FROM janitor_actions \
             ORDER BY id DESC LIMIT ?1",
            vec![Value::Integer(i64::from(limit))],
        )
        .await?
        .iter()
        .map(|r| {
            Ok(JanitorAction {
                id: r.i(0)?,
                ts: r.i(1)?,
                kind: r.s(2)?,
                path: r.s(3)?,
                bytes: to_u64(r.i(4)?)?,
                dry_run: r.i(5)? != 0,
                result: r.s(6)?,
            })
        })
        .collect()
    }

    async fn upsert_mirror(&self, t: MirrorTicket) -> Result<MirrorChange> {
        let c = self.begin().await?;
        let r = async {
            let old = one(
                &c,
                "SELECT state FROM ticket_mirror WHERE project=?1 AND id=?2",
                vec![Value::Text(t.project.clone()), Value::Text(t.id.clone())],
            )
            .await?;
            let labels = serde_json::to_string(&t.labels)
                .map_err(|e| Error::Db(format!("ticket_mirror labels: {e}")))?;
            let Some(old) = old else {
                exec(
                    &c,
                    "INSERT INTO ticket_mirror(project, id, title, state, labels, url, updated_at, synced_at, \
                     first_seen, new_issue_at, auto_fail_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?8,NULL,NULL)",
                    vec![
                        Value::Text(t.project),
                        Value::Text(t.id),
                        Value::Text(t.title),
                        Value::Text(t.state),
                        Value::Text(labels),
                        Value::Text(t.url),
                        opt_int(t.updated_at),
                        Value::Integer(t.synced_at),
                    ],
                )
                .await?;
                return Ok(MirrorChange::New);
            };
            let old_state = old.s(0)?;
            exec(
                &c,
                "UPDATE ticket_mirror SET title=?3, state=?4, labels=?5, url=?6, updated_at=?7, synced_at=?8 \
                 WHERE project=?1 AND id=?2",
                vec![
                    Value::Text(t.project),
                    Value::Text(t.id),
                    Value::Text(t.title),
                    Value::Text(t.state.clone()),
                    Value::Text(labels),
                    Value::Text(t.url),
                    opt_int(t.updated_at),
                    Value::Integer(t.synced_at),
                ],
            )
            .await?;
            Ok(if old_state == t.state {
                MirrorChange::Same
            } else {
                MirrorChange::Changed { old_state }
            })
        }
        .await;
        finish(&c, r).await
    }

    async fn list_mirror(&self, project: &str, state: Option<&str>) -> Result<Vec<MirrorTicket>> {
        let c = self.lock().await?;
        let mut params = vec![Value::Text(project.into())];
        let mut sql = format!("SELECT {MIRROR_COLS} FROM ticket_mirror WHERE project=?1");
        if let Some(st) = state {
            params.push(Value::Text(st.into()));
            sql.push_str(" AND state=?2");
        }
        sql.push_str(" ORDER BY first_seen, id");
        all(&c, &sql, params)
            .await?
            .iter()
            .map(mirror_row)
            .collect()
    }

    async fn get_mirror(&self, project: &str, id: &str) -> Result<Option<MirrorTicket>> {
        let c = self.lock().await?;
        one(
            &c,
            &format!("SELECT {MIRROR_COLS} FROM ticket_mirror WHERE project=?1 AND id=?2"),
            vec![Value::Text(project.into()), Value::Text(id.into())],
        )
        .await?
        .map(|r| mirror_row(&r))
        .transpose()
    }

    async fn mark_new_issue(&self, project: &str, id: &str, ts: i64) -> Result<bool> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE ticket_mirror SET new_issue_at=?3 WHERE project=?1 AND id=?2 AND new_issue_at IS NULL",
            vec![
                Value::Text(project.into()),
                Value::Text(id.into()),
                Value::Integer(ts),
            ],
        )
        .await
        .map(|n| n > 0);
        finish(&c, r).await
    }

    async fn set_auto_fail(&self, project: &str, id: &str, at: Option<i64>) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE ticket_mirror SET auto_fail_at=?3 WHERE project=?1 AND id=?2",
            vec![
                Value::Text(project.into()),
                Value::Text(id.into()),
                opt_int(at),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn get_sync(&self, project: &str) -> Result<Option<SyncRow>> {
        let c = self.lock().await?;
        one(
            &c,
            "SELECT project, cursor, etag, last_ok, last_err, next_at, failures FROM tracker_sync WHERE project=?1",
            vec![Value::Text(project.into())],
        )
        .await?
        .map(|r| {
            Ok(SyncRow {
                project: r.s(0)?,
                cursor: r.os(1)?,
                etag: r.os(2)?,
                last_ok: r.oi(3)?,
                last_err: r.os(4)?,
                next_at: r.oi(5)?,
                failures: u32::try_from(r.i(6)?).unwrap_or(0),
            })
        })
        .transpose()
    }

    async fn put_sync(&self, row: SyncRow) -> Result<()> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "INSERT INTO tracker_sync(project, cursor, etag, last_ok, last_err, next_at, failures) \
             VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(project) DO UPDATE SET cursor=excluded.cursor, \
             etag=excluded.etag, last_ok=excluded.last_ok, last_err=excluded.last_err, \
             next_at=excluded.next_at, failures=excluded.failures",
            vec![
                Value::Text(row.project),
                opt_text(row.cursor),
                opt_text(row.etag),
                opt_int(row.last_ok),
                opt_text(row.last_err),
                opt_int(row.next_at),
                Value::Integer(i64::from(row.failures)),
            ],
        )
        .await
        .map(|_| ());
        finish(&c, r).await
    }

    async fn outbox_push(&self, o: NewOutbox) -> Result<i64> {
        let c = self.begin().await?;
        let r = async {
            exec(
                &c,
                "INSERT INTO tracker_outbox(project, ticket, op, payload, next_at) VALUES (?1,?2,?3,?4,?5)",
                vec![
                    Value::Text(o.project),
                    Value::Text(o.ticket),
                    Value::Text(o.op),
                    Value::Text(o.payload),
                    Value::Integer(o.next_at),
                ],
            )
            .await?;
            Ok(c.last_insert_rowid())
        }
        .await;
        finish(&c, r).await
    }

    async fn outbox_due(&self, now: i64, limit: u32) -> Result<Vec<OutboxRow>> {
        let c = self.lock().await?;
        all(
            &c,
            &format!(
                "SELECT {OUTBOX_COLS} FROM tracker_outbox WHERE done_at IS NULL AND next_at<=?1 \
                 ORDER BY id LIMIT ?2"
            ),
            vec![Value::Integer(now), Value::Integer(i64::from(limit))],
        )
        .await?
        .iter()
        .map(outbox_row)
        .collect()
    }

    async fn outbox_first_open(&self, project: &str, ticket: &str) -> Result<Option<i64>> {
        let c = self.lock().await?;
        one(
            &c,
            "SELECT MIN(id) FROM tracker_outbox WHERE project=?1 AND ticket=?2 AND done_at IS NULL",
            vec![Value::Text(project.into()), Value::Text(ticket.into())],
        )
        .await?
        .map_or(Ok(None), |r| r.oi(0))
    }

    async fn outbox_retry(&self, id: i64, error: &str, next_at: i64) -> Result<u32> {
        let c = self.begin().await?;
        let r = async {
            let n = exec(
                &c,
                "UPDATE tracker_outbox SET attempts=attempts+1, error=?2, next_at=?3 WHERE id=?1 AND done_at IS NULL",
                vec![
                    Value::Integer(id),
                    Value::Text(error.into()),
                    Value::Integer(next_at),
                ],
            )
            .await?;
            if n == 0 {
                return Err(Error::NotFound(format!("outbox row {id}")));
            }
            let row = one(
                &c,
                "SELECT attempts FROM tracker_outbox WHERE id=?1",
                vec![Value::Integer(id)],
            )
            .await?
            .ok_or_else(|| Error::NotFound(format!("outbox row {id}")))?;
            Ok(u32::try_from(row.i(0)?).unwrap_or(0))
        }
        .await;
        finish(&c, r).await
    }

    async fn outbox_defer(&self, id: i64, error: &str, next_at: i64) -> Result<()> {
        let c = self.begin().await?;
        let r = async {
            let n = exec(
                &c,
                "UPDATE tracker_outbox SET error=?2, next_at=?3 WHERE id=?1 AND done_at IS NULL",
                vec![
                    Value::Integer(id),
                    Value::Text(error.into()),
                    Value::Integer(next_at),
                ],
            )
            .await?;
            if n == 0 {
                return Err(Error::NotFound(format!("outbox row {id}")));
            }
            Ok(())
        }
        .await;
        finish(&c, r).await
    }

    async fn outbox_finish(&self, id: i64, now: i64, error: Option<&str>) -> Result<bool> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE tracker_outbox SET done_at=?2, error=?3 WHERE id=?1 AND done_at IS NULL",
            vec![
                Value::Integer(id),
                Value::Integer(now),
                opt_text(error.map(str::to_owned)),
            ],
        )
        .await
        .map(|n| n > 0);
        finish(&c, r).await
    }

    async fn outbox_supersede(
        &self,
        project: &str,
        ticket: &str,
        op: &str,
        now: i64,
        note: &str,
    ) -> Result<u32> {
        let c = self.begin().await?;
        let r = exec(
            &c,
            "UPDATE tracker_outbox SET done_at=?4, error=?5 \
             WHERE project=?1 AND ticket=?2 AND op=?3 AND done_at IS NULL",
            vec![
                Value::Text(project.into()),
                Value::Text(ticket.into()),
                Value::Text(op.into()),
                Value::Integer(now),
                Value::Text(note.into()),
            ],
        )
        .await
        .map(|n| u32::try_from(n).unwrap_or(u32::MAX));
        finish(&c, r).await
    }

    async fn outbox_depth(&self, project: Option<&str>) -> Result<u32> {
        let c = self.lock().await?;
        let (sql, params) = match project {
            Some(p) => (
                "SELECT COUNT(*) FROM tracker_outbox WHERE done_at IS NULL AND project=?1",
                vec![Value::Text(p.into())],
            ),
            None => (
                "SELECT COUNT(*) FROM tracker_outbox WHERE done_at IS NULL",
                vec![],
            ),
        };
        let n = one(&c, sql, params).await?.map_or(Ok(0), |r| r.i(0))?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    async fn backup(&self, dest: &Path) -> Result<()> {
        let conn = self.db.connect()?;
        let quoted = dest.to_string_lossy().replace('\'', "''");
        conn.execute(&format!("VACUUM INTO '{quoted}'"), ()).await?;
        Ok(())
    }

    async fn journal_mode(&self) -> Result<String> {
        let c = self.lock().await?;
        one(&c, "PRAGMA journal_mode", vec![])
            .await?
            .ok_or_else(|| Error::Db("PRAGMA journal_mode returned no row".into()))?
            .s(0)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    const SHORT_READ: &str =
        "I/O error: short read on WAL frame at offset 3625632: expected 4096 bytes, got 0";

    async fn run(fails: u32, err: fn() -> Error) -> (Result<u32>, u32) {
        let calls = Cell::new(0);
        let r = retry_transient(|| {
            calls.set(calls.get() + 1);
            let n = calls.get();
            async move { if n <= fails { Err(err()) } else { Ok(n) } }
        })
        .await;
        (r, calls.get())
    }

    #[tokio::test]
    async fn retry_recovers_from_transient_errors() {
        let errors: [fn() -> Error; 3] = [
            || Error::Db(SHORT_READ.into()),
            || Error::Busy("database is busy".into()),
            || {
                Error::Db(
                    "Locking error: Failed locking file 'x'. File is locked by another process"
                        .into(),
                )
            },
        ];
        for err in errors {
            let (r, calls) = run(2, err).await;
            assert_eq!((r.unwrap(), calls), (3, 3));
        }
    }

    /// Some CLI paths build a runtime without `enable_time`; the backoff must not need it.
    #[test]
    fn retry_needs_no_runtime_timer() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (r, calls) = rt.block_on(run(2, || Error::Db(SHORT_READ.into())));
        assert_eq!((r.unwrap(), calls), (3, 3));
    }

    #[tokio::test]
    async fn retry_gives_up_after_five_attempts() {
        let (r, calls) = run(u32::MAX, || Error::Db(SHORT_READ.into())).await;
        assert!(matches!(r, Err(Error::Db(m)) if m == SHORT_READ));
        assert_eq!(calls, 5);
    }

    #[tokio::test]
    async fn retry_does_not_retry_other_errors() {
        let (r, calls) = run(u32::MAX, || {
            Error::Db("database disk image is malformed".into())
        })
        .await;
        assert!(r.is_err());
        assert_eq!(calls, 1);
    }
}
