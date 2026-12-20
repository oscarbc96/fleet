//! Persistent state behind the [`Store`] trait. The only implementation is [`turso::TursoStore`].

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::config::ExecLevel;
use crate::forge::CheckState;
use crate::paths::RunKind;
use crate::project::Project;
use crate::protocol::{AskParams, HookStatusParams, ReportParams, SetParams};
use crate::state::{Cause, RunState};

pub mod gate;
pub mod turso;

pub use crate::events::EventKind;

pub type RunId = i64;
pub type EventId = i64;
/// Launch ids are UUID strings (also the Claude `--session-id`).
pub type LaunchId = String;
pub type Uuid = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Pass,
    Fail,
    Abandoned,
    Unverified,
    Relaunched,
    Stopped,
}

impl Verdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Verdict::Pass => "pass",
            Verdict::Fail => "fail",
            Verdict::Abandoned => "abandoned",
            Verdict::Unverified => "unverified",
            Verdict::Relaunched => "relaunched",
            Verdict::Stopped => "stopped",
        }
    }

    pub fn parse(s: &str) -> Option<Verdict> {
        Some(match s {
            "pass" => Verdict::Pass,
            "fail" => Verdict::Fail,
            "abandoned" => Verdict::Abandoned,
            "unverified" => Verdict::Unverified,
            "relaunched" => Verdict::Relaunched,
            "stopped" => Verdict::Stopped,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tokens {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

#[derive(Debug, Clone)]
pub struct NewRun {
    pub project: String,
    pub ticket: String,
    pub kind: RunKind,
    pub parent_run: Option<RunId>,
    pub exec: ExecLevel,
    /// Host name when `exec` is `Remote`.
    pub exec_host: Option<String>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub cwd: Option<PathBuf>,
    pub run_dir: PathBuf,
    pub rex_session: Option<String>,
    pub priority: i64,
    /// Commit a review run judges; `None` for work runs.
    pub review_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunRow {
    pub id: RunId,
    pub project: String,
    pub ticket: String,
    pub kind: RunKind,
    pub attempt: u32,
    pub parent_run: Option<RunId>,
    pub state: RunState,
    pub exec: ExecLevel,
    pub exec_host: Option<String>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub cwd: Option<String>,
    pub run_dir: String,
    pub rex_session: Option<String>,
    pub priority: i64,
    pub enqueued_at: Option<i64>,
    pub waiting_reason: Option<String>,
    pub review_sha: Option<String>,
    pub verdict: Option<String>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub prog_state: Option<String>,
    pub prog_kind: Option<String>,
    pub prog_msg: Option<String>,
    pub prog_at: Option<i64>,
    /// GitHub PR number once the checks watcher found it.
    pub pr: Option<u64>,
    /// Summary of the PR checks: `pending`, `green`, `red` or `cancelled`.
    pub checks: Option<String>,
    /// Commit the checks (and the rerun counter) belong to.
    pub checks_sha: Option<String>,
    pub ci_reruns: u32,
    pub fix_rounds: u32,
    pub merged_at: Option<i64>,
    /// When the run was flagged stalled (a flag, not a state).
    pub stalled_at: Option<i64>,
    /// Until when the runtime is rate limited.
    pub limited_until: Option<i64>,
    /// Classified failure kind (for example `billing_error`).
    pub fail_kind: Option<String>,
}

/// One owner-queue row (`review_items`).
#[derive(Debug, Clone, PartialEq)]
pub struct ReviewItem {
    pub id: i64,
    pub project: String,
    pub run_id: RunId,
    pub reason: String,
    pub text: String,
    pub created_at: Option<i64>,
    pub done_at: Option<i64>,
}

/// Launch parameters a relaunch may change; `None` keeps the stored value.
#[derive(Debug, Clone, Default)]
pub struct RunParams {
    pub exec: Option<ExecLevel>,
    /// Host for `exec`; read only when `exec` is set, and then replaces the stored host
    /// (`None` clears it).
    pub exec_host: Option<String>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub priority: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct RunFilter {
    pub project: Option<String>,
    pub ticket: Option<String>,
    pub kind: Option<RunKind>,
    pub state: Option<RunState>,
    /// Only runs that are not `closed`.
    pub open_only: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectRow {
    pub name: String,
    pub root: PathBuf,
    pub adopted_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewLaunch {
    pub id: LaunchId,
    pub run_id: RunId,
    pub account: Option<String>,
    pub runtime: Option<String>,
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LaunchRow {
    pub id: LaunchId,
    pub run_id: RunId,
    pub n: u32,
    pub window_id: Option<String>,
    pub block_id: Option<String>,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub verdict: Option<Verdict>,
    pub messages: i64,
    pub tokens: Option<Tokens>,
    pub account: Option<String>,
    pub runtime: Option<String>,
    pub model: Option<String>,
}

/// One janitor log row (`janitor_actions`).
#[derive(Debug, Clone, PartialEq)]
pub struct JanitorAction {
    pub id: i64,
    pub ts: i64,
    pub kind: String,
    pub path: String,
    pub bytes: u64,
    pub dry_run: bool,
    pub result: String,
}

#[derive(Debug, Clone)]
pub struct NewEvent {
    pub project: Option<String>,
    pub run_id: Option<RunId>,
    pub ticket: Option<String>,
    pub kind: String,
    /// Judgment events are the ones a human or the manager must look at.
    pub judgment: bool,
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventRow {
    pub id: EventId,
    pub ts: i64,
    pub project: Option<String>,
    pub run_id: Option<RunId>,
    pub ticket: Option<String>,
    pub kind: String,
    pub judgment: bool,
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub project: Option<String>,
    pub run_id: Option<RunId>,
    pub kind: Option<String>,
    pub judgment_only: bool,
}

#[derive(Debug, Clone)]
pub struct Outcome {
    pub launch_id: LaunchId,
    pub run_id: RunId,
    pub ts: i64,
    pub project: String,
    pub ticket: String,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub started: i64,
    pub closed: i64,
    pub duration_s: i64,
    pub final_state: String,
    pub verdict: Option<Verdict>,
    pub launches: i64,
    pub messages: i64,
    pub note: Option<String>,
    pub tokens: Option<Tokens>,
}

/// One spooled operation. The store owns this type (and the params above); the spool and
/// worker modules import `store::SpoolOp`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", content = "params", rename_all = "lowercase")]
pub enum SpoolOp {
    Set(SetParams),
    Ask(AskParams),
    Report(ReportParams),
    Status(HookStatusParams),
}

/// Outcome of applying a spooled op. The first result for a uuid is stored in
/// `spool_applied.result`; a re-sent uuid returns `AlreadyApplied` after an
/// applied op and the same `Refused` after a refused one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyResult {
    Applied,
    AlreadyApplied,
    Refused(String),
}

#[async_trait]
pub trait Store: Send + Sync {
    async fn upsert_project(&self, project: &Project) -> Result<()>;
    /// Set `adopted_at` to now (`upsert_project` keeps the old value on conflict).
    async fn mark_adopted(&self, project: &str) -> Result<()>;
    async fn insert_run(&self, run: NewRun) -> Result<RunRow>;
    async fn get_run(&self, id: RunId) -> Result<RunRow>;
    /// Latest attempt for `(project, ticket, kind)`.
    async fn find_run(&self, project: &str, ticket: &str, kind: RunKind) -> Result<Option<RunRow>>;
    /// Ordered by `priority DESC, enqueued_at ASC, id ASC`.
    async fn list_runs(&self, filter: RunFilter) -> Result<Vec<RunRow>>;
    /// Validates with [`crate::state::check`] and writes a `state_changed` event in the same
    /// transaction. A same-state `Worker` set is a no-op success.
    async fn transition(
        &self,
        id: RunId,
        to: RunState,
        cause: Cause,
        note: Option<String>,
    ) -> Result<RunRow>;
    /// Several transitions in one transaction: all apply or none does, so a crash never
    /// leaves the run on an intermediate state. Each step is validated like `transition`.
    async fn transition_chain(
        &self,
        id: RunId,
        steps: &[(RunState, Cause)],
        note: Option<String>,
    ) -> Result<RunRow>;
    /// Atomically move `queued` to `spawning`; true for exactly one caller.
    async fn claim_queued(&self, id: RunId) -> Result<bool>;
    async fn insert_launch(&self, launch: NewLaunch) -> Result<LaunchRow>;
    /// `window_id` `None` leaves the stored window untouched (rex gave none).
    async fn set_launch_rex(&self, id: &str, window_id: Option<&str>, block_id: &str)
    -> Result<()>;
    async fn end_launch(&self, id: &str, verdict: Verdict, tokens: Option<Tokens>) -> Result<()>;
    async fn append_event(&self, event: NewEvent) -> Result<EventId>;
    async fn events_after(
        &self,
        cursor: EventId,
        filter: EventFilter,
        limit: u32,
    ) -> Result<Vec<EventRow>>;
    /// The run whose `run_dir` is exactly `dir` (latest attempt).
    async fn run_by_dir(&self, dir: &str) -> Result<Option<RunRow>>;
    /// Pin the commit a review run judges (`runs.review_sha`).
    async fn set_review_sha(&self, id: RunId, sha: Option<&str>) -> Result<()>;
    /// Record the PR number, check summary and head sha; `None` keeps a column. A new sha resets
    /// the rerun counter.
    async fn set_checks(
        &self,
        id: RunId,
        pr: Option<u64>,
        state: Option<CheckState>,
        sha: Option<&str>,
    ) -> Result<()>;
    /// Count one fix round; returns the new total.
    async fn bump_fix_round(&self, id: RunId) -> Result<u32>;
    /// Count one CI rerun of `sha` (the counter restarts at 1 when the sha changed).
    async fn bump_ci_rerun(&self, id: RunId, sha: &str) -> Result<u32>;
    async fn set_merged_at(&self, id: RunId) -> Result<()>;
    /// Add an owner-queue row; returns its id.
    async fn add_review_item(
        &self,
        project: &str,
        run: RunId,
        reason: &str,
        text: &str,
    ) -> Result<i64>;
    async fn list_review_items(&self, project: Option<&str>) -> Result<Vec<ReviewItem>>;
    /// Store the verdict on the run itself (`runs.verdict`).
    async fn set_run_verdict(&self, id: RunId, verdict: Option<Verdict>) -> Result<()>;
    /// Overwrite the launch parameters of a run (relaunch overrides). `None` keeps the column.
    async fn update_run_params(&self, id: RunId, p: RunParams) -> Result<RunRow>;
    /// All launches of a run, ordered by `n`.
    async fn list_launches(&self, run: RunId) -> Result<Vec<LaunchRow>>;
    async fn list_projects(&self) -> Result<Vec<ProjectRow>>;
    /// Add `by` to the launch's message count.
    async fn bump_launch_messages(&self, launch: &str, by: i64) -> Result<()>;
    /// Record that a consumer was seen at `seen_at` (creates it at cursor 0 when unknown).
    async fn touch_consumer(&self, name: &str, seen_at: i64) -> Result<()>;
    /// Highest event id, `None` when there are no events.
    async fn max_event_id(&self) -> Result<Option<EventId>>;
    async fn cursor(&self, consumer: &str) -> Result<EventId>;
    async fn set_cursor(&self, consumer: &str, cursor: EventId) -> Result<()>;
    /// False when the launch already has an outcome.
    async fn insert_outcome(&self, outcome: Outcome) -> Result<bool>;
    /// Outcome rows of a run, oldest first.
    async fn list_outcomes(&self, run: RunId) -> Result<Vec<Outcome>>;
    /// Apply a worker op once per `uuid` (live or replayed).
    async fn apply_spool_once(&self, uuid: &str, op: SpoolOp) -> Result<ApplyResult> {
        self.apply_spool_at(uuid, op, None).await
    }
    /// [`Store::apply_spool_once`] for an op that happened at `ts_ms` (unix milliseconds): when
    /// the run changed state after it the op is stale and refused instead of rewinding the run.
    async fn apply_spool_at(
        &self,
        uuid: &str,
        op: SpoolOp,
        ts_ms: Option<i64>,
    ) -> Result<ApplyResult>;
    /// Read-only check of what `notify_once` wrote.
    async fn was_notified(&self, run: RunId, reason: &str) -> Result<bool>;
    /// True the first time `(run, reason)` is seen.
    async fn notify_once(&self, run: RunId, reason: &str) -> Result<bool>;
    /// Forget a `notify_once` slot, so the next alert for `(run, reason)` is delivered again.
    async fn clear_notified(&self, run: RunId, reason: &str) -> Result<()>;
    /// Set the program status shown for a run. All `None` clears it.
    async fn set_program_status(
        &self,
        id: RunId,
        state: Option<&str>,
        kind: Option<&str>,
        msg: Option<&str>,
    ) -> Result<()>;
    async fn set_waiting_reason(&self, id: RunId, reason: Option<String>) -> Result<()>;
    /// Records the directory the run's worker works in (a created worktree).
    async fn set_run_cwd(&self, id: RunId, cwd: &str) -> Result<()>;
    /// Small key/value settings (`None` when unset).
    async fn meta_get(&self, key: &str) -> Result<Option<String>>;
    async fn meta_set(&self, key: &str, value: &str) -> Result<()>;
    /// Names of every event consumer that has a cursor, sorted.
    async fn list_consumers(&self) -> Result<Vec<String>>;
    /// Highest `n` launch of the run.
    async fn latest_launch(&self, run: RunId) -> Result<Option<LaunchRow>>;
    /// Flag a run as stalled at `at`; `None` clears the flag.
    async fn set_stalled(&self, id: RunId, at: Option<i64>) -> Result<()>;
    /// Mark the run rate limited until `until`; `None` clears it.
    async fn set_limited_until(&self, id: RunId, until: Option<i64>) -> Result<()>;
    async fn set_fail_kind(&self, id: RunId, kind: Option<&str>) -> Result<()>;
    /// Record why a launch started (the `Cause` name).
    async fn set_launch_cause(&self, launch: &str, cause: &str) -> Result<()>;
    /// Launches after the first that the scheduler placed (a requeued dead worker) since
    /// `since`. Hook failovers and owner relaunches are not counted. A launch with no recorded
    /// cause counts.
    async fn count_scheduler_relaunches(&self, run: RunId, since: i64) -> Result<u32>;
    /// Log a janitor action; returns its id (the `id` field of `a` is ignored).
    async fn insert_janitor_action(&self, a: JanitorAction) -> Result<i64>;
    /// Newest first.
    async fn list_janitor_actions(&self, limit: u32) -> Result<Vec<JanitorAction>>;
    /// Consistent copy via `VACUUM INTO`. Fails if `dest` already exists.
    async fn backup(&self, dest: &Path) -> Result<()>;
}
