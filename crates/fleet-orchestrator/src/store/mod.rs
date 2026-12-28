//! Persistent state behind the [`Store`] trait. The only implementation is [`turso::TursoStore`].

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::config::ExecLevel;
use crate::forge::CheckState;
use crate::paths::RunKind;
use crate::project::Project;
use crate::protocol::{
    AskParams, HandoverReply, HookStatusParams, OpencodeEventParams, ReportParams, SetParams,
};
use crate::state::{Cause, RunState};

pub mod gate;
pub mod turso;

pub use crate::events::EventKind;

/// Journal mode of the database. This build keeps WAL (docs/spikes/mvcc.md), so `Mvcc` is
/// named only to be rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreMode {
    Wal,
    Mvcc,
}

impl StoreMode {
    pub(crate) fn supported(self) -> Result<StoreMode> {
        match self {
            StoreMode::Wal => Ok(self),
            StoreMode::Mvcc => Err(crate::Error::Other(
                "MVCC is off in this build (docs/spikes/mvcc.md: DECISION wal)".into(),
            )),
        }
    }
}

/// `FLEET_STORE_MODE`: unset means WAL.
pub fn store_mode_from_env() -> Result<StoreMode> {
    let Some(v) = std::env::var_os("FLEET_STORE_MODE") else {
        return Ok(StoreMode::Wal);
    };
    match v.to_str() {
        Some("wal") => Ok(StoreMode::Wal),
        Some("mvcc") => StoreMode::Mvcc.supported(),
        _ => Err(crate::Error::Other(format!(
            "FLEET_STORE_MODE must be `wal`, got {v:?}"
        ))),
    }
}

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
    /// opencode prompt rounds override (`None` uses the config value).
    pub rounds: Option<u32>,
    /// opencode session to continue.
    pub oc_session: Option<String>,
    /// Per-ticket and CLI `requires` gates, in layer order.
    pub requires: Vec<RunGate>,
}

/// One `requires` gate of a run and where it came from (`ticket` or `cli`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunGate {
    pub source: String,
    pub requires: crate::config::Requires,
}

/// One PR comment, review or inline comment the PR loop has seen for a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PrComment {
    pub run_id: RunId,
    /// `review:<id>`, `rc:<id>` or `ic:<id>`.
    pub comment_id: String,
    pub kind: String,
    pub author: String,
    /// `trusted`, `other`, `bot` or `self`.
    pub author_class: String,
    /// `pending`, `followed`, `dismissed`, `ignored` or `discuss`.
    pub state: String,
    pub body: String,
    pub url: Option<String>,
    pub sha: Option<String>,
    pub created_at: i64,
    pub handled_at: Option<i64>,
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
    pub rounds: Option<u32>,
    pub oc_session: Option<String>,
    pub requires: Vec<RunGate>,
    /// Approving reviewers on the PR (latest review per user).
    pub approvals: u32,
    pub changes_requested: bool,
    /// PR fix rounds started for review comments.
    pub pr_rounds: u32,
    /// Requested account (sticky).
    pub account: Option<String>,
    /// Account the run is waiting to move to.
    pub switch_to: Option<String>,
    /// Worker host the hub placed the run on (`None`: this machine).
    pub host: Option<String>,
    /// Named manager the run belongs to (`None`: the default one).
    pub manager: Option<String>,
}

macro_rules! str_enum {
    ($name:ident { $($var:ident => $s:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "lowercase")]
        pub enum $name { $($var),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $($name::$var => $s),+ }
            }

            pub fn parse(s: &str) -> Option<$name> {
                match s { $($s => Some($name::$var),)+ _ => None }
            }
        }
    };
}

str_enum!(ReviewKind { Pr => "pr", Ticket => "ticket", Decision => "decision", Doc => "doc" });
str_enum!(ReviewState {
    Pending => "pending",
    Changes => "changes",
    Fyi => "fyi",
    Seen => "seen",
    Reviewed => "reviewed",
    Merged => "merged",
    Closed => "closed",
});

/// One owner-queue row (`review_items`).
#[derive(Debug, Clone, PartialEq)]
pub struct ReviewItem {
    pub id: i64,
    pub project: String,
    pub run_id: Option<RunId>,
    pub ticket: String,
    pub kind: ReviewKind,
    pub url: String,
    pub title: String,
    pub note: String,
    pub state: ReviewState,
    pub review_note: String,
    pub reason: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewReviewItem {
    pub project: String,
    pub run_id: Option<RunId>,
    pub ticket: String,
    pub kind: ReviewKind,
    pub url: String,
    pub title: String,
    pub note: String,
    pub state: ReviewState,
    pub reason: String,
}

#[derive(Debug, Clone, Default)]
pub struct ReviewFilter {
    pub project: Option<String>,
    /// Empty matches every state.
    pub states: Vec<ReviewState>,
    pub url: Option<String>,
    pub ticket: Option<String>,
    pub run_id: Option<RunId>,
}

/// `None` keeps a column.
#[derive(Debug, Clone, Default)]
pub struct ReviewUpdate {
    pub state: Option<ReviewState>,
    pub note: Option<String>,
    pub review_note: Option<String>,
}

/// One tracker ticket as last seen (`ticket_mirror`).
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorTicket {
    pub project: String,
    pub id: String,
    pub title: String,
    pub state: String,
    pub labels: Vec<String>,
    pub url: String,
    pub updated_at: Option<i64>,
    pub synced_at: i64,
    pub first_seen: i64,
    pub new_issue_at: Option<i64>,
    pub auto_fail_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MirrorChange {
    New,
    Changed { old_state: String },
    Same,
}

/// Per-project tracker sync bookkeeping (`tracker_sync`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SyncRow {
    pub project: String,
    pub cursor: Option<String>,
    pub etag: Option<String>,
    pub last_ok: Option<i64>,
    pub last_err: Option<String>,
    pub next_at: Option<i64>,
    pub failures: u32,
}

#[derive(Debug, Clone)]
pub struct NewOutbox {
    pub project: String,
    pub ticket: String,
    pub op: String,
    pub payload: String,
    pub next_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OutboxRow {
    pub id: i64,
    pub project: String,
    pub ticket: String,
    pub op: String,
    pub payload: String,
    pub attempts: u32,
    pub next_at: i64,
    pub done_at: Option<i64>,
    pub error: Option<String>,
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
    pub rounds: Option<u32>,
    pub oc_session: Option<String>,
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

#[derive(Debug, Clone, Default)]
pub struct NewLaunch {
    pub id: LaunchId,
    pub run_id: RunId,
    pub account: Option<String>,
    pub runtime: Option<String>,
    pub model: Option<String>,
    /// Claude home of the account; `None` is the default home.
    pub claude_home: Option<String>,
    /// Worker host that holds the launch's window, block, pid and transcript; `None` is the hub.
    pub host: Option<String>,
}

/// The launch of a run imported from the bash fleet (`fleet import`).
#[derive(Debug, Clone)]
pub struct ImportedLaunch {
    pub id: LaunchId,
    pub window_id: Option<String>,
    pub block_id: Option<String>,
    pub started_at: Option<i64>,
    pub messages: i64,
    pub oc_base: Option<i64>,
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
    /// Nudges sent to the launch so far.
    pub nudges: u32,
    pub nudged_at: Option<i64>,
    /// Signature of the activity the last nudge saw.
    pub nudge_sig: Option<String>,
    /// opencode token baseline at launch.
    pub oc_base: Option<i64>,
    /// When the opencode plugin last reported in.
    pub plugin_seen_at: Option<i64>,
    /// opencode prompt round the driver is on.
    pub round: u32,
    /// Claude home the launch ran with; `None` is the default home.
    pub claude_home: Option<String>,
    /// Claude session id; `None` is the launch id.
    pub session_id: Option<String>,
    /// Worker host of the launch; `None` is the hub.
    pub host: Option<String>,
}

impl LaunchRow {
    /// The launch's window, block and transcript are on this machine.
    pub fn on_hub(&self) -> bool {
        self.host.is_none()
    }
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
    /// Named manager the event was for when it was written (`None`: the default one).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<String>,
}

/// Whose events [`Store::events_after`] returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ManagerFilter {
    #[default]
    Any,
    /// Events of no named manager.
    Default,
    Named(String),
    /// What every manager of the project reads: the machine-wide events (with or without
    /// `with_global`, see there) and the project's `RELOAD`.
    Shared,
}

#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub project: Option<String>,
    pub run_id: Option<RunId>,
    pub kind: Option<String>,
    pub judgment_only: bool,
    /// With `project`: also match the machine-wide events (no project): the power events, the
    /// host notices whose `projects` (those with open runs there when written) name it, and
    /// every `UNDELIVERED` without a run (a notice about a host that did not reach the owner).
    pub with_global: bool,
    pub manager: ManagerFilter,
}

#[derive(Debug, Clone)]
pub struct Outcome {
    pub launch_id: LaunchId,
    /// `None` for an imported row whose run no longer exists.
    pub run_id: Option<RunId>,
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
    /// `None` = booked by fleetd, `bash` = imported from the bash fleet.
    pub source: Option<String>,
    /// Account the launch used.
    pub account: Option<String>,
}

/// One `account_state` row.
#[derive(Debug, Clone, PartialEq)]
pub struct AccountState {
    pub name: String,
    pub paused: bool,
    pub limited_until: Option<i64>,
    pub reason: Option<String>,
    pub updated_at: i64,
}

/// One worker host as the hub last saw it (`hosts`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRow {
    pub name: String,
    pub state: String,
    pub detail: Option<String>,
    pub version: Option<String>,
    pub link_major: Option<u32>,
    pub link_minor: Option<u32>,
    pub last_beat: Option<i64>,
    pub op_state: Option<String>,
    /// The last beat as JSON.
    pub beat: Option<String>,
    /// Written by [`Store::set_host_drain`]; an upsert of a known host keeps it.
    pub drain: bool,
    pub down_since: Option<i64>,
    /// Written by [`Store::claim_strand_alert`]; [`Store::upsert_host`] never sets it.
    pub strand_notified_at: Option<i64>,
    pub updated_at: i64,
}

/// Host facts of a placed run, on the hub (`placed_runs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacedRow {
    pub run_id: RunId,
    pub host: String,
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub head_sha: Option<String>,
    pub host_cwd: Option<String>,
    pub rex_session: Option<String>,
    pub label: Option<String>,
    pub program_status: Option<String>,
    pub updated_at: i64,
}

/// A hub launch held by this worker host (`link_launches`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkLaunch {
    pub launch_id: LaunchId,
    pub local_run: RunId,
    pub hub_run: RunId,
    /// The hub's launch number.
    pub hub_n: u32,
    /// What was opened for the launch, as JSON.
    pub spawned: Option<String>,
    pub stopped_at: Option<i64>,
}

/// One message waiting to be sent to the hub (`link_outbox`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    pub uuid: Uuid,
    pub kind: String,
    pub launch_id: LaunchId,
    pub body: String,
    pub created_at: i64,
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
    #[serde(rename = "opencode_event")]
    OpencodeEvent(OpencodeEventParams),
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
    /// Changes after every committed write that inserted an event, whoever wrote it.
    fn events_written(&self) -> tokio::sync::watch::Receiver<u64>;

    async fn upsert_project(&self, project: &Project) -> Result<()>;
    /// Set `adopted_at` to now (`upsert_project` keeps the old value on conflict).
    async fn mark_adopted(&self, project: &str) -> Result<()>;
    async fn insert_run(&self, run: NewRun) -> Result<RunRow>;
    /// [`Store::insert_run`] of a run that is `manager`'s from its first event on (a reviewer
    /// keeps its parent's), creating that manager's consumer, in one transaction.
    async fn insert_managed_run(&self, run: NewRun, manager: Option<&str>) -> Result<RunRow>;
    /// Insert a run adopted from the bash fleet straight into `state`, with its first launch
    /// (none for a queued run), in one transaction. `enqueued_at` stamps a queued run; the
    /// other states keep the insert time. Fails with `RunExists` while the ticket has an open run.
    async fn insert_imported_run(
        &self,
        run: NewRun,
        state: RunState,
        enqueued_at: Option<i64>,
        launch: Option<ImportedLaunch>,
    ) -> Result<(RunRow, Option<LaunchRow>)>;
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
    /// Close the run and set `key`, a `meta` record of what is owed for it, in one transaction.
    async fn close_owing(&self, id: RunId, cause: Cause, key: &str) -> Result<RunRow>;
    /// Several transitions in one transaction: all apply or none does, so a crash never
    /// leaves the run on an intermediate state. Each step is validated like `transition`.
    async fn transition_chain(
        &self,
        id: RunId,
        steps: &[(RunState, Cause)],
        note: Option<String>,
    ) -> Result<RunRow>;
    /// A dead worker's requeue in one transaction: write the failover `params` (a JSON object
    /// with optional `priority`, `runtime`, `model`), clear the rate-limit wait and the failure
    /// kind, and move the run `failed` to `queued` at `now` (unix seconds). All apply or none
    /// does, so a crash can never leave params written for a run that is still `failed` (and
    /// would skip a chain entry). `false`, with nothing written, when the run is not `failed`.
    async fn requeue_with_params(&self, run: RunId, params: &str, now: i64) -> Result<bool>;
    /// Atomically move `queued` to `spawning`; true for exactly one caller.
    async fn claim_queued(&self, id: RunId) -> Result<bool>;
    async fn insert_launch(&self, launch: NewLaunch) -> Result<LaunchRow>;
    /// A launch a host made on its own, with the number the host gave it: it may repeat the
    /// number of a launch the host refused.
    async fn insert_adopted_launch(&self, launch: NewLaunch, n: u32) -> Result<LaunchRow>;
    /// Record what a launch actually ran with; a `None` leaves the column alone.
    async fn set_launch_ran(
        &self,
        id: &str,
        account: Option<&str>,
        model: Option<&str>,
    ) -> Result<()>;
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
    async fn add_review_item(&self, item: NewReviewItem) -> Result<i64>;
    /// [`Store::add_review_item`] with explicit timestamps and, when `id` is free, that id
    /// (otherwise a new one). Used by imports.
    async fn add_review_item_at(
        &self,
        id: Option<i64>,
        item: NewReviewItem,
        created_at: i64,
        updated_at: i64,
    ) -> Result<i64>;
    /// Ordered by id.
    async fn list_review_items(&self, f: ReviewFilter) -> Result<Vec<ReviewItem>>;
    /// Applies the set fields and stamps `updated_at`.
    async fn update_review_item(&self, id: i64, u: ReviewUpdate) -> Result<ReviewItem>;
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
    /// [`Store::set_cursor`] that never moves the cursor back.
    async fn advance_cursor(&self, consumer: &str, to: EventId) -> Result<()>;
    /// False when the launch already has an outcome.
    async fn insert_outcome(&self, outcome: Outcome) -> Result<bool>;
    /// Add to the note of a launch's outcome; nothing when it has none yet.
    async fn append_outcome_note(&self, launch: &str, text: &str) -> Result<()>;
    /// Outcome rows of a run, oldest first.
    async fn list_outcomes(&self, run: RunId) -> Result<Vec<Outcome>>;
    /// Outcome rows of one project (every project for `None`), newest first, at most `limit`.
    async fn list_outcomes_by_project(
        &self,
        project: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Outcome>>;
    /// Outcome rows with `ts >= since` (all when `None`), of one project (all for `None`),
    /// oldest first.
    async fn list_outcomes_since(
        &self,
        project: Option<&str>,
        since: Option<i64>,
    ) -> Result<Vec<Outcome>>;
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
    /// Set `runs.host`. Only while the run is queued or has no live launch; `false`, with
    /// nothing written, otherwise. A `spawning` run is always refused. Placing on a host also
    /// clears `cwd`, a path of the hub.
    async fn place_run(&self, id: RunId, host: Option<&str>) -> Result<bool>;
    /// Insert or update a host. `drain` of a known host and `strand_notified_at` are kept,
    /// except that a host that is `up` or `locked` ends its down period and forgets the alert.
    async fn upsert_host(&self, h: &HostRow) -> Result<()>;
    /// Ordered by name.
    async fn list_hosts(&self) -> Result<Vec<HostRow>>;
    /// Creates an unknown host in state `never`.
    async fn set_host_drain(&self, name: &str, on: bool) -> Result<()>;
    /// True once per down period of a `down` host. `event` is appended in the same
    /// transaction as the claim, so there is no claim without it.
    async fn claim_strand_alert(&self, name: &str, now: i64, event: NewEvent) -> Result<bool>;
    async fn placed(&self, id: RunId) -> Result<Option<PlacedRow>>;
    async fn upsert_placed(&self, p: &PlacedRow) -> Result<()>;
    async fn link_launch(&self, id: &str) -> Result<Option<LinkLaunch>>;
    /// Oldest first.
    async fn link_launches(&self) -> Result<Vec<LinkLaunch>>;
    /// The newest link row of a local run.
    async fn link_launch_of_run(&self, run: RunId) -> Result<Option<LinkLaunch>>;
    /// Insert by `launch_id` and point `link_runs` at its run pair. For a known launch only
    /// `spawned` and `stopped_at` are written, and `None` keeps what is stored.
    async fn insert_link_launch(&self, l: &LinkLaunch) -> Result<()>;
    /// [`Store::insert_run`] and [`Store::insert_link_launch`] of the new run in one
    /// transaction; `local_run` of `l` is ignored.
    async fn insert_linked_run(&self, run: NewRun, l: &LinkLaunch) -> Result<RunRow>;
    /// Store `spawned` of a known launch and queue `out` in the same transaction, only when
    /// none was stored before.
    async fn record_link_launch(&self, l: &LinkLaunch, out: &OutboxEntry) -> Result<()>;
    /// Mark a dead-worker run `relaunch_cap` and queue `out`, once, in one transaction.
    async fn cap_link_run(&self, run: RunId, out: &OutboxEntry) -> Result<()>;
    /// [`Store::apply_spool_at`] that also queues `out` in the same transaction, only when
    /// the op is applied now. A uuid of `out` that is already queued is an error.
    async fn apply_spool_linked(
        &self,
        uuid: Uuid,
        op: &SpoolOp,
        ts_ms: i64,
        out: &[OutboxEntry],
    ) -> Result<ApplyResult>;
    /// `false` when the uuid is already queued.
    async fn link_outbox_push(&self, e: &OutboxEntry) -> Result<bool>;
    /// Queue `e` and record `(run, key)` on the `link` channel in one transaction; false, with
    /// nothing queued, when that was recorded before.
    async fn link_outbox_push_once(&self, run: RunId, key: &str, e: &OutboxEntry) -> Result<bool>;
    /// Oldest first, at most `max` entries and `max_bytes` of bodies; the first entry is
    /// returned whatever its size.
    async fn link_outbox_head(&self, max: usize, max_bytes: usize) -> Result<Vec<OutboxEntry>>;
    async fn link_outbox_ack(&self, uuids: &[Uuid]) -> Result<()>;
    /// Read-only check of what `notify_once` wrote.
    async fn was_notified(&self, run: RunId, reason: &str) -> Result<bool>;
    /// True the first time `(run, reason)` is seen.
    async fn notify_once(&self, run: RunId, reason: &str) -> Result<bool>;
    /// [`Store::notify_once`] for another delivery channel (`rex`, `ntfy`, ...).
    async fn notify_once_on(&self, run: RunId, reason: &str, channel: &str) -> Result<bool>;
    /// Notifications recorded on `channel` at or after `ts`.
    async fn count_notified_since(&self, channel: &str, ts: i64) -> Result<u32>;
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
    /// [`Store::set_program_status`] for a record from Rex, decided and written in one
    /// transaction. opencode reports a turn end twice, through fleet's plugin and to Rex, which
    /// carries no kind: on an opencode run such a record does not replace the kind of the same
    /// state, nor turn `error` into `idle`. `true` when the stored status was kept.
    async fn set_rex_program_status(
        &self,
        id: RunId,
        state: &str,
        kind: Option<&str>,
        msg: Option<&str>,
    ) -> Result<bool>;
    async fn set_waiting_reason(&self, id: RunId, reason: Option<String>) -> Result<()>;
    /// Records the directory the run's worker works in (a created worktree).
    async fn set_run_cwd(&self, id: RunId, cwd: &str) -> Result<()>;
    async fn set_run_rex_session(&self, id: RunId, session: &str) -> Result<()>;
    /// Small key/value settings (`None` when unset).
    async fn meta_get(&self, key: &str) -> Result<Option<String>>;
    /// Every entry whose key starts with `prefix`, by key.
    async fn meta_prefix(&self, prefix: &str) -> Result<Vec<(String, String)>>;
    async fn meta_set(&self, key: &str, value: &str) -> Result<()>;
    async fn meta_delete(&self, key: &str) -> Result<()>;
    /// The meta keys that start with `prefix`.
    async fn meta_keys(&self, prefix: &str) -> Result<Vec<String>>;
    /// Names of every event consumer that has a cursor, sorted.
    async fn list_consumers(&self) -> Result<Vec<String>>;
    /// Every consumer with the time it was last seen, sorted by name.
    async fn list_consumers_seen(&self) -> Result<Vec<(String, Option<i64>)>>;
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
    /// Record nudge bookkeeping of a launch; `sig` `None` clears the signature.
    async fn set_launch_nudge(
        &self,
        launch: &str,
        n: u32,
        at: i64,
        sig: Option<&str>,
    ) -> Result<()>;
    async fn set_launch_round(&self, launch: &str, round: u32) -> Result<()>;
    async fn set_launch_oc_base(&self, launch: &str, base: i64) -> Result<()>;
    /// Record that the opencode plugin reported in at `at`.
    async fn touch_plugin(&self, launch: &str, at: i64) -> Result<()>;
    /// Add `t` to the tokens of the launch (a launch without tokens starts from zero).
    async fn add_launch_tokens(&self, launch: &str, t: Tokens) -> Result<()>;
    /// Raise each of the launch's token counts, and those of its outcome, to at least the one
    /// in `total`. A count no database can sum is cut down first.
    async fn raise_launch_tokens(&self, launch: &str, total: Tokens) -> Result<()>;
    /// The run a launch id belongs to.
    async fn launch_run(&self, launch: &str) -> Result<Option<RunId>>;
    /// Mark `(source, key)` as imported into `target`; true the first time.
    async fn import_mark(&self, source: &str, key: &str, target: &str, at: i64) -> Result<bool>;
    /// The target recorded by [`Store::import_mark`], `None` when never imported.
    async fn import_seen(&self, source: &str, key: &str) -> Result<Option<String>>;
    /// Record a PR comment unless `(run_id, comment_id)` exists; true when it is new.
    async fn pr_comment_insert(&self, c: &PrComment) -> Result<bool>;
    /// Set the state of a PR comment and stamp `handled_at`.
    /// Replace the stored text of a comment (edited on the host before it was handled).
    async fn pr_comment_body(&self, run: RunId, comment_id: &str, body: &str) -> Result<()>;
    async fn pr_comment_set(
        &self,
        run: RunId,
        comment_id: &str,
        state: &str,
        at: i64,
    ) -> Result<()>;
    /// Comments of a run by `created_at, comment_id`; `state` filters when given.
    async fn pr_comments(&self, run: RunId, state: Option<&str>) -> Result<Vec<PrComment>>;
    /// Newest `created_at` over the `rc:` and `ic:` rows of a run (the poll `since`).
    async fn pr_comment_since(&self, run: RunId) -> Result<Option<i64>>;
    /// Store the review tally of the PR.
    async fn set_pr_review(
        &self,
        run: RunId,
        approvals: u32,
        changes_requested: bool,
    ) -> Result<()>;
    /// Count one more PR fix round; returns the new count.
    async fn bump_pr_round(&self, run: RunId) -> Result<u32>;
    /// Log a janitor action; returns its id (the `id` field of `a` is ignored).
    async fn insert_janitor_action(&self, a: JanitorAction) -> Result<i64>;
    /// Newest first.
    async fn list_janitor_actions(&self, limit: u32) -> Result<Vec<JanitorAction>>;
    /// Insert or update by `(project, id)`. `first_seen`, `new_issue_at` and `auto_fail_at`
    /// of an existing row are kept.
    async fn upsert_mirror(&self, t: MirrorTicket) -> Result<MirrorChange>;
    /// Ordered by `first_seen, id`; `state` filters when given.
    async fn list_mirror(&self, project: &str, state: Option<&str>) -> Result<Vec<MirrorTicket>>;
    async fn get_mirror(&self, project: &str, id: &str) -> Result<Option<MirrorTicket>>;
    /// Stamp `new_issue_at`; true only when it was unset.
    async fn mark_new_issue(&self, project: &str, id: &str, ts: i64) -> Result<bool>;
    async fn set_auto_fail(&self, project: &str, id: &str, at: Option<i64>) -> Result<()>;
    async fn get_sync(&self, project: &str) -> Result<Option<SyncRow>>;
    async fn put_sync(&self, row: SyncRow) -> Result<()>;
    /// Queue a tracker write; returns the outbox id.
    async fn outbox_push(&self, o: NewOutbox) -> Result<i64>;
    /// Open rows with `next_at <= now`, by id.
    async fn outbox_due(&self, now: i64, limit: u32) -> Result<Vec<OutboxRow>>;
    /// Lowest open outbox id of the ticket (per-ticket order).
    async fn outbox_first_open(&self, project: &str, ticket: &str) -> Result<Option<i64>>;
    /// Record a failed attempt and reschedule; returns the new attempt count.
    async fn outbox_retry(&self, id: i64, error: &str, next_at: i64) -> Result<u32>;
    /// Reschedule a row and record `error` without counting an attempt (a rate limit).
    async fn outbox_defer(&self, id: i64, error: &str, next_at: i64) -> Result<()>;
    /// Close the row (`error` set means it gave up).
    async fn outbox_finish(&self, id: i64, now: i64, error: Option<&str>) -> Result<bool>;
    /// Close the open rows of one op kind for a ticket as superseded; returns how many.
    async fn outbox_supersede(
        &self,
        project: &str,
        ticket: &str,
        op: &str,
        now: i64,
        note: &str,
    ) -> Result<u32>;
    /// Open rows, optionally of one project.
    async fn outbox_depth(&self, project: Option<&str>) -> Result<u32>;
    /// Ordered by name.
    async fn account_states(&self) -> Result<Vec<AccountState>>;
    async fn set_account_paused(&self, name: &str, paused: bool, at: i64) -> Result<()>;
    /// `until` `None` clears the limit.
    async fn set_account_limited(
        &self,
        name: &str,
        until: Option<i64>,
        reason: Option<&str>,
        at: i64,
    ) -> Result<()>;
    /// `scope` is `*` or `project:<p>`.
    async fn account_pin(&self, scope: &str) -> Result<Option<String>>;
    /// `None` deletes the pin.
    async fn set_account_pin(&self, scope: &str, account: Option<&str>, at: i64) -> Result<()>;
    /// `tokens_in + tokens_out` of the account's launches started at or after `since`.
    async fn account_tokens(&self, account: &str, since: i64) -> Result<u64>;
    /// Launches of the account that have not ended, oldest first.
    async fn live_launches_for_account(&self, account: &str) -> Result<Vec<LaunchRow>>;
    async fn set_run_account(&self, run: RunId, account: Option<&str>) -> Result<()>;
    /// Give the run to a manager (`None`: the default one). The consumer of a named manager's
    /// events is created with it, at cursor 0 when it is new.
    async fn set_run_manager(&self, run: RunId, manager: Option<&str>) -> Result<()>;
    /// Give the ticket's open work and review runs to `to` and tell it with one `HANDOVER`
    /// event carrying the state the runs are in, in one transaction. The reply says whose the
    /// work run was (with that closed, the open reviewer) and how many runs changed manager;
    /// 0 writes nothing. `None`: the ticket has no open run.
    async fn hand_over(
        &self,
        project: &str,
        ticket: &str,
        to: Option<&str>,
    ) -> Result<Option<HandoverReply>>;
    /// Replace the run's own `requires` gates.
    async fn set_run_gates(&self, run: RunId, gates: &[RunGate]) -> Result<()>;
    async fn set_switch_to(&self, run: RunId, account: Option<&str>) -> Result<()>;
    /// Drop the pending switch only while it still names `account`: a newer request stays.
    async fn clear_switch_to(&self, run: RunId, account: &str) -> Result<()>;
    /// Runs with a pending switch, by id.
    async fn runs_with_switch(&self) -> Result<Vec<RunRow>>;
    async fn set_launch_session(&self, launch: &LaunchId, session_id: &str) -> Result<()>;
    /// Consistent copy via `VACUUM INTO`. Fails if `dest` already exists.
    async fn backup(&self, dest: &Path) -> Result<()>;
    /// `PRAGMA journal_mode` of the database.
    async fn journal_mode(&self) -> Result<String>;
}
