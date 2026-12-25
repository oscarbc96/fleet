//! Terminal abstraction over the `rex` CLI.

mod cli;
pub(crate) use cli::session_entries;

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::mpsc;

pub use cli::{RexCli, classify, parse_event, parse_events};

/// Maximum window label length accepted by rex.
pub const MAX_LABEL: usize = 128;

#[derive(Debug, thiserror::Error)]
pub enum RexError {
    /// Rex could not be reached (exit 4 or any connect failure, spawn failure,
    /// timeout). Never to be read as "the process is dead".
    #[error("rex unreachable: {0}")]
    Unreachable(String),
    /// Rex answered: the window, block or session does not exist (exit 3, status 404).
    #[error("rex call {method}: not found: {msg}")]
    NotFound { method: String, msg: String },
    /// Rex answered, but rejected the call (exit 1/2, status 400) or the answer was malformed.
    #[error("rex call {method} failed: {msg}")]
    Call { method: String, msg: String },
}

impl RexError {
    /// Rex refused the connection, so the request never reached it. Every other failure to
    /// reach it (a timeout, a lost reply) may have been carried out.
    pub fn refused(&self) -> bool {
        matches!(self, Self::Unreachable(m)
            if m.contains("connection refused") || m.contains("no Rex server is running"))
    }
}

pub type Result<T> = std::result::Result<T, RexError>;

#[derive(Debug, Clone)]
pub struct OpenWindow {
    pub session: String,
    pub label: String,
    pub cwd: String,
    pub env: Vec<(String, String)>,
    pub keep_open: bool,
    pub argv: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    pub id: String,
    pub label: String,
}

/// The session id for what a caller gave: an id (`session:...`, or one Rex lists) or a label.
/// An unknown label, or one that several sessions carry, is refused naming the candidates.
pub async fn resolve_session(term: &dyn Terminal, given: &str) -> crate::Result<String> {
    if given.starts_with("session:") {
        return Ok(given.to_owned());
    }
    let all = term
        .sessions()
        .await
        .map_err(|e| crate::Error::Terminal(e.to_string()))?;
    if all.iter().any(|s| s.id == given) {
        return Ok(given.to_owned());
    }
    let hits: Vec<&SessionInfo> = all.iter().filter(|s| s.label == given).collect();
    if let [one] = hits[..] {
        return Ok(one.id.clone());
    }
    let (what, candidates) = if hits.is_empty() {
        ("no Rex session", all.iter().collect())
    } else {
        ("more than one Rex session", hits)
    };
    let names: Vec<String> = candidates
        .iter()
        .map(|s| format!("{} ({})", s.label, s.id))
        .collect();
    Err(crate::Error::Other(format!(
        "{what} is labelled \"{given}\": pass a session id; candidates: {}",
        names.join(", ")
    )))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowRef {
    pub window_id: String,
    pub block_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockInfo {
    pub session: String,
    pub window_id: Option<String>,
    pub block_id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcState {
    Running { pid: u32 },
    Exited { code: i32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeRecord {
    pub chosen: bool,
    pub trusted: bool,
    pub env: BTreeMap<String, String>,
    pub command: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgramStatus {
    pub id: Option<String>,
    pub state: ProgStatus,
    pub app: Option<String>,
    pub kind: Option<String>,
    pub msg: Option<String>,
}

/// True for a status record fleet wrote itself (its tab badge, OSC 7501 with app `fleet` and an
/// id `fleet/...`). Those are display records, never the program's own state: every consumer of
/// program status must ignore them.
pub fn is_fleet_badge(id: Option<&str>, app: Option<&str>) -> bool {
    app == Some("fleet") || id.is_some_and(|i| i.starts_with("fleet/"))
}

impl ProgramStatus {
    pub fn is_fleet_badge(&self) -> bool {
        is_fleet_badge(self.id.as_deref(), self.app.as_deref())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgStatus {
    Idle,
    Working,
    Done,
    Blocked,
    Error,
}

impl ProgStatus {
    /// Unknown values read as `Idle`, as the rex docs ask.
    pub fn parse(s: &str) -> Self {
        match s {
            "working" => Self::Working,
            "done" => Self::Done,
            "blocked" => Self::Blocked,
            "error" => Self::Error,
            _ => Self::Idle,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum RexEvent {
    WindowOpened {
        session: Option<String>,
        window_id: String,
    },
    WindowClosed {
        session: Option<String>,
        window_id: String,
    },
    /// A block was freed (`block_closed`).
    BlockClosed {
        session: Option<String>,
        block_id: String,
    },
    /// The block's program exited (`child_exited`); the block may stay open.
    BlockExited {
        session: Option<String>,
        block_id: String,
        code: i32,
    },
    /// Foreground process of a block changed; re-read `process`.
    ProcessChanged {
        session: Option<String>,
        block_id: String,
    },
    LabelChanged {
        session: Option<String>,
        window_id: String,
        label: String,
    },
    ResumeChanged {
        session: Option<String>,
        block_id: String,
    },
    /// A program in a block reported a status (OSC 7501).
    ProgramStatus {
        session: Option<String>,
        block_id: String,
        id: Option<String>,
        state: ProgStatus,
        kind: Option<String>,
        app: Option<String>,
        msg: Option<String>,
    },
    ProgramStatusRemoved {
        session: Option<String>,
        block_id: String,
        id: Option<String>,
    },
    /// The event child ended; the stream reconnects after a backoff.
    Disconnected,
    Other(Value),
}

/// Everything fleet needs from the terminal multiplexer. Block methods take
/// the session explicitly because rex calls need it.
#[async_trait]
pub trait Terminal: Send + Sync {
    /// Create the session `name` when Rex has none with that id or label.
    async fn ensure_session(&self, _name: &str) -> Result<()> {
        Ok(())
    }
    /// Session id of the calling shell.
    async fn whoami(&self) -> Result<String>;
    async fn sessions(&self) -> Result<Vec<SessionInfo>>;
    async fn open_window(&self, w: OpenWindow) -> Result<WindowRef>;
    async fn set_label(&self, session: &str, window_id: &str, label: &str) -> Result<()>;
    async fn close_window(&self, session: &str, window_id: &str) -> Result<()>;
    async fn focus(&self, session: &str, window_id: &str) -> Result<()>;
    /// `None` lists every session.
    async fn list_blocks(&self, session: Option<&str>) -> Result<Vec<BlockInfo>>;
    async fn process(&self, session: &str, block: &str) -> Result<ProcState>;
    async fn resume_records(&self, session: &str, block: &str) -> Result<Vec<ResumeRecord>>;
    async fn program_status(&self, session: &str, block: &str) -> Result<Vec<ProgramStatus>>;
    async fn capture(&self, session: &str, block: &str, lines: u32) -> Result<String>;
    /// Row and column of the cursor on the screen, from 1; `None` while the program hides it.
    async fn cursor(&self, session: &str, block: &str) -> Result<Option<(usize, usize)>>;
    async fn paste(&self, session: &str, block: &str, text: &str) -> Result<()>;
    async fn key(&self, session: &str, block: &str, key: &str) -> Result<()>;
    /// Event stream with automatic reconnect; ends when the receiver drops.
    async fn events(&self) -> Result<mpsc::Receiver<RexEvent>>;
}
