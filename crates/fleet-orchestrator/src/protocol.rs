//! Newline-delimited JSON-RPC 2.0 wire types shared by fleetd and the CLI.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::paths::RunKind;
use crate::state::{RunState, WorkerState};
use crate::store::{Uuid, Verdict};

/// (major, minor). A major mismatch is refused by `hello`.
pub const PROTOCOL_VERSION: (u32, u32) = (1, 0);

pub const ERR_PARSE: i64 = -32700;
pub const ERR_INVALID_REQUEST: i64 = -32600;
pub const ERR_UNKNOWN_METHOD: i64 = -32601;
pub const ERR_BAD_PARAMS: i64 = -32602;
pub const ERR_REFUSED_TRANSITION: i64 = 1001;
pub const ERR_REPORT_GATE: i64 = 1002;
pub const ERR_STALE_LAUNCH: i64 = 1003;
pub const ERR_NOT_FOUND: i64 = 1004;
pub const ERR_VERSION_MISMATCH: i64 = 1005;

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

#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SayParams {
    pub run: RunRef,
    pub text: String,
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
}

/// Reply of the `capacity` RPC: the slot computation plus the sampled free memory.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CapacityReply {
    #[serde(flatten)]
    pub capacity: crate::capacity::Capacity,
    pub free_gb: f64,
}
