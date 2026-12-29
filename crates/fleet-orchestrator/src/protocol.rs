//! Newline-delimited JSON-RPC 2.0 wire types shared by fleetd and the CLI.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::paths::RunKind;
use crate::state::{RunState, WorkerState};
use crate::store::{Uuid, Verdict};

/// (major, minor). A major mismatch is refused by `hello`.
pub const PROTOCOL_VERSION: (u32, u32) = (1, 7);

pub const ERR_PARSE: i64 = -32700;
pub const ERR_INVALID_REQUEST: i64 = -32600;
pub const ERR_UNKNOWN_METHOD: i64 = -32601;
pub const ERR_BAD_PARAMS: i64 = -32602;
pub const ERR_REFUSED_TRANSITION: i64 = 1001;
pub const ERR_REPORT_GATE: i64 = 1002;
pub const ERR_STALE_LAUNCH: i64 = 1003;
pub const ERR_NOT_FOUND: i64 = 1004;
pub const ERR_VERSION_MISMATCH: i64 = 1005;
/// 1Password is locked (a tracker call needed a secret).
pub const ERR_TRACKER_LOCKED: i64 = 1006;
/// A tracker call took longer than fleetd allows.
pub const ERR_TRACKER_TIMEOUT: i64 = 1007;
/// Network, HTTP or rate-limit failure talking to the tracker: retry later.
pub const ERR_TRACKER_UNAVAILABLE: i64 = 1008;
/// The tracker refused the credentials.
pub const ERR_TRACKER_AUTH: i64 = 1009;
/// A worker host was not reached, or says it did nothing: a later retry is fine.
pub const ERR_HOST_AWAY: i64 = 1010;
/// A worker host answered with an error.
pub const ERR_HOST_REFUSED: i64 = 1011;
/// Sent to a worker host, outcome unknown.
pub const ERR_HOST_UNCLEAR: i64 = 1012;
/// Said by a peer over the link: the call certainly did nothing.
pub const ERR_HOST_NOT_DONE: i64 = 1013;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<u64>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl Request {
    pub fn new(id: u64, method: &str, params: Value) -> Request {
        Request {
            jsonrpc: "2.0".into(),
            id: Some(id),
            method: method.into(),
            params,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[error("rpc error {code}: {message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> RpcError {
        RpcError {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub jsonrpc: String,
    pub id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl Response {
    pub fn ok(id: Option<u64>, result: Value) -> Response {
        Response {
            jsonrpc: "2.0".into(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Option<u64>, error: RpcError) -> Response {
        Response {
            jsonrpc: "2.0".into(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloParams {
    pub client_version: String,
    pub protocol: (u32, u32),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloResult {
    pub daemon_version: String,
    pub protocol: (u32, u32),
    pub pid: u32,
    pub socket: String,
}

/// Methods callable on a fresh connection, across protocol majors.
pub const STABLE_METHODS: [&str; 3] = ["hello", "status", "shutdown"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShutdownParams {
    #[serde(default)]
    pub restart: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeReq {
    pub branch: String,
    pub base: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnParams {
    pub project_root: String,
    pub ticket: String,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub exec: Option<String>,
    pub brief_path: Option<String>,
    pub goal: Option<String>,
    pub worktree: Option<WorktreeReq>,
    pub cwd: Option<String>,
    pub rex_session: Option<String>,
    #[serde(default)]
    pub force: bool,
    /// opencode prompt rounds (opencode runs only).
    #[serde(default)]
    pub rounds: Option<u32>,
    /// Raw `--requires` text of the CLI.
    #[serde(default)]
    pub requires: Option<String>,
    /// Account requested with `--account`.
    #[serde(default)]
    pub account: Option<String>,
    /// `--host`: only run there (the project must already list it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Named manager the run is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigExplainParams {
    pub project_root: String,
    #[serde(default)]
    pub ticket: Option<String>,
    #[serde(default)]
    pub key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrRunParams {
    /// Ticket of the run; empty lists every open run with a PR.
    pub run: String,
    /// Project name; `None` matches any project.
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrCommentParams {
    pub run: String,
    pub comment_id: String,
    /// Project name; `None` matches any project.
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrView {
    pub run: i64,
    #[serde(default)]
    pub ticket: String,
    pub pr: Option<u64>,
    pub checks: Option<String>,
    pub approvals: u32,
    pub approvals_needed: u32,
    pub changes_requested: bool,
    /// Reviewers whose change request holds the merge with no fix round or owner item.
    #[serde(default)]
    pub blocked_by: Vec<String>,
    pub pr_rounds: u32,
    #[serde(default)]
    pub fix_max: u32,
    pub comments: Vec<crate::store::PrComment>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SpawnOverrides {
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub exec: Option<String>,
    #[serde(default)]
    pub account: Option<String>,
    /// `account` is the daemon's pick for this launch only: the run is not pinned to it.
    #[serde(default)]
    pub unpinned: bool,
    /// Claude session to resume.
    #[serde(default)]
    pub resume_session: Option<String>,
    /// Rex session of the caller, for a run that comes to the hub without one of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rex_session: Option<String>,
    /// Launch id to use instead of a new one: a hub launch on a worker host.
    #[serde(skip)]
    pub launch_id: Option<crate::store::LaunchId>,
}

/// `switch`: move a run to another account.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchParams {
    pub run: String,
    pub account: String,
    pub now: bool,
    /// Project name; `None` matches any project.
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SwitchView {
    pub run: String,
    pub from: Option<String>,
    pub to: String,
    pub mode: String,
    pub pending: bool,
}

/// `account.use`: pin an account, globally or for one project.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountUseParams {
    pub name: Option<String>,
    pub project: Option<String>,
}

/// `account.pause` and `account.resume`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountNameParams {
    pub name: String,
}

/// One row of `account.ls`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountView {
    pub name: String,
    pub runtime: String,
    pub priority: i64,
    pub paused: bool,
    pub limited_until: Option<i64>,
    pub reason: Option<String>,
    pub tokens_5h: u64,
    pub tokens_7d: u64,
    pub tokens_today: u64,
    pub budget_daily: Option<u64>,
    pub pins: Vec<String>,
    pub live: u32,
    /// What cswap says of the account, as `account ls` shows it; `None` without `cswap`.
    #[serde(default)]
    pub cswap: Option<String>,
    /// What the Go usage endpoint says of an opencode account; `None` without a reading.
    #[serde(default)]
    pub opencode: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListParams {
    pub project: Option<String>,
    #[serde(default)]
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRef {
    pub project: String,
    pub ticket: String,
    pub kind: RunKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetParams {
    pub run_dir: String,
    pub launch_id: String,
    pub state: WorkerState,
    pub note: Option<String>,
    pub verdict: Option<Verdict>,
    pub entry: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskParams {
    pub run_dir: String,
    pub launch_id: String,
    pub question: String,
    pub entry: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportParams {
    pub run_dir: String,
    pub launch_id: String,
    pub entry: Uuid,
}

/// A runtime hook reporting program status (`working|idle|blocked|done|error`). Changes the
/// status line shown for the run, never its state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HookStatusParams {
    pub run_dir: String,
    pub launch_id: String,
    pub state: String,
    pub kind: Option<String>,
    pub msg: Option<String>,
    pub entry: Uuid,
}

/// `opencode.event`: an opencode plugin event that fleetd applies (plugin seen, token usage,
/// inbox delivered). `action` is never `Beat`, `Status` or `Ignore`: those are handled in the hook.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpencodeEventParams {
    pub run_dir: String,
    pub launch_id: String,
    pub action: crate::opencode::events::OcAction,
    pub entry: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SayParams {
    pub run: RunRef,
    pub text: String,
}

/// `notify.test`: send a test notification; the result is `Vec<(channel, "ok" | error)>`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NotifyTestParams {
    #[serde(default)]
    pub ntfy_only: bool,
}

/// Params of `focus`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FocusParams {
    pub run: RunRef,
}

/// The `focus` reply. `host` is set for a run placed on a worker host, where `selected` only
/// says the host answered: the person looks for the tab there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FocusReply {
    pub selected: bool,
    pub host: Option<String>,
    pub session: String,
    pub label: String,
}

impl FocusReply {
    /// What to show for a placed run; `None` for a run of this machine.
    pub fn line(&self) -> Option<String> {
        let host = self.host.as_ref()?;
        Some(format!(
            "on {host}, session {}, tab {}",
            self.session, self.label
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeekParams {
    pub run: RunRef,
    pub lines: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelaunchParams {
    pub run: RunRef,
    #[serde(default)]
    pub replace: bool,
    #[serde(default)]
    pub if_open: bool,
    #[serde(default)]
    pub overrides: SpawnOverrides,
    /// Start now, over the worker limit and the battery pause.
    #[serde(default)]
    pub force: bool,
    /// Move the run to this machine: a worker host, or `local` for the hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseParams {
    pub run: RunRef,
    pub verdict: Verdict,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockEvent {
    Acquire,
    Release,
    Heartbeat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockParams {
    pub event: LockEvent,
    pub slot: u32,
    pub pid: u32,
    pub run_dir: Option<String>,
    pub cmd: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImportParams {
    #[serde(default)]
    pub dry_run: bool,
    /// The CLI's resolved bash home (its `FLEET_BASH_HOME`); the daemon's own is the fallback.
    #[serde(default)]
    pub bash_home: Option<String>,
}

/// Result of the `import` RPC: the plan (dry run) or what was done, one line each.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportResult {
    pub dry_run: bool,
    pub lines: Vec<String>,
    pub config: usize,
    pub review: usize,
    pub outcomes: usize,
    pub runs: usize,
    /// Existing review items updated from bash since an earlier import.
    #[serde(default)]
    pub updated: usize,
    /// The global config file was written; a running fleetd needs a restart to read it.
    #[serde(default)]
    pub global_written: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdoptParams {
    pub project_root: String,
    /// The CLI's resolved bash home (its `FLEET_BASH_HOME`); the daemon's own is the fallback.
    #[serde(default)]
    pub bash_home: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribeParams {
    pub consumer: Option<String>,
    pub project: Option<String>,
    #[serde(default)]
    pub judgment_only: bool,
    /// A read-only look (`fleet events` without `--follow`): start at the last N events, store
    /// no cursor and register no consumer.
    #[serde(default)]
    pub tail: Option<u32>,
    /// The client takes event ids out of order, as a manager serving several lanes gets them.
    #[serde(default)]
    pub lanes: bool,
    /// Read only with `tail`: the events of this manager's follower (`default` for the default
    /// manager) instead of every manager's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunView {
    pub id: i64,
    pub project: String,
    pub ticket: String,
    pub kind: RunKind,
    pub attempt: u32,
    pub state: RunState,
    pub exec: String,
    pub runtime: String,
    #[serde(default)]
    pub persona: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    pub launch_n: u32,
    #[serde(default)]
    pub window_id: Option<String>,
    #[serde(default)]
    pub block_id: Option<String>,
    #[serde(default)]
    pub waiting_reason: Option<String>,
    #[serde(default)]
    pub question: Option<String>,
    #[serde(default)]
    pub verdict: Option<Verdict>,
    #[serde(default)]
    pub tokens: Option<crate::store::Tokens>,
    #[serde(default)]
    pub rex_session: Option<String>,
    #[serde(default)]
    pub checks: Option<String>,
    #[serde(default)]
    pub pr: Option<u64>,
    #[serde(default)]
    pub merged: bool,
    pub run_dir: String,
    pub updated_at: i64,
    /// Liveness flagged the run as stalled (`stalled_at`); not a state.
    #[serde(default)]
    pub stalled: bool,
    /// In review with its process ended to free memory; the next launch resumes the session.
    #[serde(default)]
    pub parked: bool,
    /// The remote host of a `remote` run.
    #[serde(default)]
    pub host: Option<String>,
    /// The worker host a hub placed the run on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed_on: Option<String>,
    /// State of that host as the hub sees it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_state: Option<String>,
    /// `review.auto` of the run's project.
    #[serde(default = "yes")]
    pub review_auto: bool,
    /// Tab badge from the last hook status: `running`, `blocked`, `review` or `failed`.
    #[serde(default)]
    pub badge: Option<String>,
    /// Why a failed run failed (`process_exited`, `relaunch_cap`, `failover_end`, `worker_failed`).
    #[serde(default)]
    pub fail_kind: Option<String>,
    /// Named manager the run belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<String>,
}

fn yes() -> bool {
    true
}

impl RunView {
    /// Exec column: `local`, `light`, `ci`, or `remote:<host>`.
    pub fn exec_tag(&self) -> String {
        match (self.exec.as_str(), &self.host) {
            ("remote", Some(h)) => format!("remote:{h}"),
            _ => self.exec.clone(),
        }
    }

    /// The run needs the owner although its state alone would not say so.
    pub fn needs_attention(&self) -> bool {
        self.stalled
            || self.fail_kind.as_deref().is_some_and(|k| {
                use crate::reviewq::Reason;
                [
                    Reason::RelaunchCap,
                    Reason::FailoverEnd,
                    Reason::WorkerFailed,
                ]
                .iter()
                .any(|r| r.as_str() == k)
            })
    }
}

/// Reply of the `capacity` RPC: the slot computation plus the sampled free memory.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CapacityReply {
    #[serde(flatten)]
    pub capacity: crate::capacity::Capacity,
    pub free_gb: f64,
    #[serde(default)]
    pub hosts: Vec<crate::capacity::HostCapacity>,
}

/// Params of the `janitor` RPC.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct JanitorParams {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub force: bool,
}

/// Reply of the `janitor` RPC.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JanitorReply {
    pub freed_gb: f64,
    /// `"<kind> <path> <size>"` per action (planned ones in a dry run).
    pub actions: Vec<String>,
    /// Candidates left alone, `"<path>: <reason>"`.
    pub skipped: Vec<String>,
    /// Actions that failed, `"<kind> <path> <size>: <why>"`.
    #[serde(default)]
    pub failed: Vec<String>,
    pub free_gb_after: f64,
    /// Why nothing ran, when it did not.
    #[serde(default)]
    pub note: String,
}

// ---- ticket and tracker RPCs (`ticket.*`, `tracker.*`) ----

/// Params of `ticket.new|get|list|comment|status|ready`. Each method reads the fields it needs
/// (`new`: title, body, kind, priority; `get`: id; `list`: status; `comment`: id, text;
/// `status`: id, status).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TicketParams {
    pub project_root: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub priority: Option<u8>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
}

/// One ticket as the CLI shows it. `state` is the canonical spelling (`in_progress`); on a
/// local tracker a ready ticket reads `todo`, as in the bash fleet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TicketView {
    pub id: String,
    pub title: String,
    pub state: String,
    pub url: String,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub body: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TicketReply {
    pub tickets: Vec<TicketView>,
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TrackerStatusParams {
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrackerStatusView {
    pub project: String,
    pub backend: String,
    #[serde(default)]
    pub last_ok: Option<i64>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub last_err: Option<String>,
    #[serde(default)]
    pub next_at: Option<i64>,
    pub outbox: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TrackerSyncParams {
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub full: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TrackerSyncReply {
    pub synced: Vec<String>,
    /// `(project, reason)`.
    pub skipped: Vec<(String, String)>,
}

// ---- review queue (`review.*`) ----

/// Params of `review.add`. `fyi` files the item as FYI instead of pending.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReviewAddParams {
    #[serde(default)]
    pub project_root: Option<String>,
    pub ticket: String,
    pub url: String,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub fyi: bool,
}

/// One review item on the wire: the store row with the enums as words.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReviewItemView {
    pub id: i64,
    pub project: String,
    pub ticket: String,
    pub kind: String,
    pub url: String,
    pub title: String,
    pub note: String,
    pub state: String,
    pub review_note: String,
    pub reason: String,
    pub created_at: i64,
    pub updated_at: i64,
    /// Named manager the item belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager: Option<String>,
}

impl From<&crate::store::ReviewItem> for ReviewItemView {
    fn from(i: &crate::store::ReviewItem) -> Self {
        ReviewItemView {
            id: i.id,
            project: i.project.clone(),
            ticket: i.ticket.clone(),
            kind: i.kind.as_str().into(),
            url: i.url.clone(),
            title: i.title.clone(),
            note: i.note.clone(),
            state: i.state.as_str().into(),
            review_note: i.review_note.clone(),
            reason: i.reason.clone(),
            created_at: i.created_at,
            updated_at: i.updated_at,
            manager: None,
        }
    }
}

/// Reply of `review.add`: `outcome` is `added`, `duplicate` or `changes`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReviewAddReply {
    pub outcome: String,
    pub item: ReviewItemView,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReviewLsParams {
    #[serde(default)]
    pub all: bool,
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewLsReply {
    pub items: Vec<ReviewItemView>,
    /// Pending plus changes items of the bash ledger; `None` when it is missing.
    #[serde(default)]
    pub bash_pending: Option<usize>,
}

/// Params of `review.set`. `op` is `done`, `changes`, `seen`, `seen_all` or `reopen`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewSetParams {
    #[serde(default)]
    pub reference: Option<String>,
    pub op: String,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReviewRenderReply {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReviewSyncReply {
    pub moved: u32,
}

/// Params of the `auto_start.run` RPC; the reply is `autostart::AutoReport`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AutoStartRunParams {
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

/// Params of `outcomes`: the booked launch outcomes, newest first.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutcomesParams {
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default = "default_outcomes_limit")]
    pub limit: u32,
}

fn default_outcomes_limit() -> u32 {
    50
}

/// One row of the `outcomes` reply (a `Vec<OutcomeView>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutcomeView {
    pub ticket: String,
    pub project: String,
    #[serde(default)]
    pub persona: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub verdict: Option<Verdict>,
    pub duration_s: i64,
    /// Unix seconds the launch closed.
    pub closed: i64,
}

impl From<&crate::store::Outcome> for OutcomeView {
    fn from(o: &crate::store::Outcome) -> Self {
        OutcomeView {
            ticket: o.ticket.clone(),
            project: o.project.clone(),
            persona: o.persona.clone(),
            model: o.model.clone(),
            verdict: o.verdict,
            duration_s: o.duration_s,
            closed: o.closed,
        }
    }
}

/// Params of the `top` RPC.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TopParams {
    #[serde(default)]
    pub all: bool,
}

/// Owner-queue counts shown by `top`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewCounts {
    pub pending: u32,
    pub changes: u32,
    pub fyi: u32,
}

/// One manager line of `top`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagerRow {
    pub project: String,
    /// `up`, `stale` or `down`.
    pub state: String,
    /// Seconds since the consumer was last seen; `None` when never seen.
    pub last_seen_s: Option<i64>,
    pub open: u32,
    pub queued: u32,
    /// Name of the manager; `None` is the default one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Reply of the `top` RPC. `runs` holds the open runs that are not queued.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TopReply {
    pub runs: Vec<RunView>,
    pub queued: std::collections::BTreeMap<String, u32>,
    pub review: ReviewCounts,
    pub managers: Vec<ManagerRow>,
}

/// One row of `health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthRow {
    /// Project name (ticket ids repeat across projects).
    #[serde(default)]
    pub project: String,
    pub ticket: String,
    pub runtime: String,
    pub state: String,
    /// Unix seconds of the newest sign of life.
    pub last_signal: i64,
    /// Minutes since `last_signal`.
    pub quiet: i64,
    pub nudges: u32,
    /// Unix seconds the rate limit ends; `None` when not limited.
    pub limited_until: Option<i64>,
}

/// Reply of the `health` RPC.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthReply {
    pub uptime_s: i64,
    /// Seconds since the last daemon tick; `None` before the first one.
    pub last_tick_s: Option<i64>,
    pub now: i64,
    pub rows: Vec<HealthRow>,
}

/// Params of the `stats` RPC.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StatsParams {
    #[serde(default)]
    pub project: Option<String>,
    /// Unix seconds; outcomes closed before it are left out.
    #[serde(default)]
    pub since: Option<i64>,
    /// Group by account too.
    #[serde(default)]
    pub by_account: bool,
}

/// Params of `manage`: a project root (the CLI's directory) or `all`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ManageParams {
    #[serde(default)]
    pub project_root: Option<String>,
    #[serde(default)]
    pub session: Option<String>,
    #[serde(default)]
    pub all: bool,
    /// Name of the manager to open; `None` is the default one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Params of `handover`: `to` is a manager name, `None` the default manager.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoverParams {
    pub run: RunRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// Reply of `handover`: whose the run was and how many runs changed manager.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    pub moved: u32,
}

/// Reply of `manage` and `prune`: the lines to print.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinesReply {
    pub lines: Vec<String>,
}

/// Params of `drain`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DrainParams {
    #[serde(default)]
    pub project: Option<String>,
}

/// Reply of `drain`: `<project>/<ticket>` of the runs the pass started, and of those still
/// queued with their waiting reason.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainReply {
    pub started: Vec<String>,
    pub queued: Vec<String>,
    #[serde(default)]
    pub failed: Vec<String>,
}

/// Params of `prune`; `days` defaults to `[prune] days`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PruneParams {
    #[serde(default)]
    pub days: Option<u32>,
    #[serde(default)]
    pub dry_run: bool,
}
