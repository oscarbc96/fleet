//! Types sent over the link between the coordinator and its worker hosts.

use serde::{Deserialize, Serialize};

use crate::guard::GuardSpec;
use crate::ops::SayResult;
use crate::paths::RunKind;
use crate::probe::SystemSample;
use crate::protocol::WorktreeReq;
use crate::remote::doctor::Check;
use crate::store::{LaunchId, RunId, SpoolOp, Tokens, Uuid, Verdict};

/// (major, minor) of the link, independent of the socket protocol.
pub const LINK_VERSION: (u32, u32) = (1, 0);
/// The previous major, accepted for one release after a major bump.
pub const PREVIOUS_MAJOR: Option<u32> = None;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compat {
    Ok,
    Skewed,
}

pub fn compat(peer: (u32, u32)) -> Compat {
    if peer.0 == LINK_VERSION.0 || Some(peer.0) == PREVIOUS_MAJOR {
        Compat::Ok
    } else {
        Compat::Skewed
    }
}

/// The only methods a worker host accepts from the hub.
pub const HUB_TO_HOST: [&str; 7] = [
    "host.spawn",
    "host.stop",
    "host.say",
    "host.peek",
    "host.relaunch",
    "host.focus",
    "host.doctor",
];
/// The only methods the hub accepts from a worker host.
pub const HOST_TO_HUB: [&str; 4] = ["host.hello", "host.beat", "host.signal", "host.report"];

/// One launch of a run, named by the hub's run id and launch number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchRef {
    pub run: RunId,
    pub launch_id: LaunchId,
    pub launch_n: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpawnSpec {
    pub at: LaunchRef,
    pub project: String,
    pub ticket: String,
    pub title: String,
    pub kind: RunKind,
    /// `owner/name`.
    pub repo: String,
    pub worktree: Option<WorktreeReq>,
    /// Reviewer: hub id of the work run whose cwd it uses.
    pub reuse_run: Option<RunId>,
    pub review_sha: Option<String>,
    pub brief: String,
    pub inbox: String,
    pub goal: Option<String>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub account: Option<String>,
    pub rounds: Option<u32>,
    pub guard: GuardSpec,
}

/// What the host opened for a launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spawned {
    pub cwd: String,
    pub branch: Option<String>,
    pub session: String,
    pub window_id: String,
    pub block_id: Option<String>,
    pub label: String,
    pub account: Option<String>,
    pub model: Option<String>,
}

/// A hub to host call; `method` is one of [`HUB_TO_HOST`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params")]
pub enum HostCall {
    #[serde(rename = "host.spawn")]
    Spawn(Box<SpawnSpec>),
    #[serde(rename = "host.stop")]
    Stop {
        at: LaunchRef,
        close: Option<Verdict>,
        note: Option<String>,
    },
    #[serde(rename = "host.say")]
    Say { at: LaunchRef, text: String },
    #[serde(rename = "host.peek")]
    Peek { at: LaunchRef, lines: u32 },
    #[serde(rename = "host.relaunch")]
    Relaunch {
        from: LaunchRef,
        spec: Box<SpawnSpec>,
    },
    #[serde(rename = "host.focus")]
    Focus { at: LaunchRef },
    #[serde(rename = "host.doctor")]
    Doctor,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum HostReply {
    Spawned(Spawned),
    Stopped { tokens: Option<Tokens> },
    Said(SayResult),
    Screen { text: String },
    Focused { session: String, label: String },
    Checks(Vec<Check>),
}

/// State of 1Password on a host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpState {
    Unlocked,
    Locked,
    Missing,
    Unknown,
}

/// An account signed in on a host, by name only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountSeen {
    pub name: String,
    pub runtime: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Beat {
    pub sample: SystemSample,
    pub live: Vec<LaunchRef>,
    pub lock_used: u32,
    pub lock_total: u32,
    pub op: OpState,
    pub accounts: Vec<AccountSeen>,
    pub runtimes: Vec<String>,
    pub version: String,
    pub link: (u32, u32),
}

/// A launch the host still knows about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLaunch {
    pub at: LaunchRef,
    pub alive: bool,
    pub spawned: Option<Spawned>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloParams {
    pub host: String,
    pub version: String,
    pub link: (u32, u32),
    pub launches: Vec<HeldLaunch>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloReply {
    pub skewed: bool,
    pub stop: Vec<LaunchId>,
}

/// Git facts of a run's worktree on the host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitFacts {
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub head: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum SignalBody {
    Spool {
        op: SpoolOp,
        git: Option<GitFacts>,
    },
    Launched {
        replaces: LaunchId,
        spawned: Spawned,
    },
    Exited {
        tokens: Option<Tokens>,
    },
    Program {
        status: String,
    },
    NeedsOwner {
        reason: String,
        text: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signal {
    pub uuid: Uuid,
    pub at: LaunchRef,
    pub ts_ms: i64,
    pub body: SignalBody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalReply {
    pub acked: Vec<Uuid>,
    pub stop: Vec<LaunchId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportParams {
    pub uuid: Uuid,
    pub at: LaunchRef,
    pub text: String,
}
