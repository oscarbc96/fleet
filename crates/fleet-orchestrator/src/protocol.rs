//! Newline-delimited JSON-RPC 2.0 wire types shared by fleetd and the CLI.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::paths::RunKind;
use crate::state::{RunState, WorkerState};
use crate::store::{Uuid, Verdict};

/// (major, minor). A major mismatch is refused by `hello`.
pub const PROTOCOL_VERSION: (u32, u32) = (1, 2);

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

#[derive(Debug, Clone, Serialize, Deserialize)]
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
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpawnOverrides {
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub exec: Option<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdoptParams {
    pub project_root: String,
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
    /// The remote host of a `remote` run.
    #[serde(default)]
    pub host: Option<String>,
    /// `review.auto` of the run's project.
    #[serde(default = "yes")]
    pub review_auto: bool,
    /// Tab badge from the last hook status: `running`, `blocked`, `review` or `failed`.
    #[serde(default)]
    pub badge: Option<String>,
    /// Why a failed run failed (`process_exited`, `relaunch_cap`, `failover_end`).
    #[serde(default)]
    pub fail_kind: Option<String>,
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
            || matches!(
                self.fail_kind.as_deref(),
                Some("relaunch_cap" | "failover_end")
            )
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
