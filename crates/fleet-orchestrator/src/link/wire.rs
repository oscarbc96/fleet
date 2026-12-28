//! Types sent over the link between the coordinator and its worker hosts.

use serde::{Deserialize, Serialize};

use crate::config::valid_account_name;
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
/// Largest report.md the hub stores; a host caps its own to it.
pub const REPORT_MAX: usize = 256 * 1024;

/// An account name as a beat carries it: the host leaves out what the hub would refuse.
pub(crate) fn is_beat_name(name: &str) -> bool {
    name.len() <= 64 && valid_account_name(name)
}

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

// Method         Params                      Reply
// host.spawn     SpawnSpec                   HostReply::Spawned
// host.stop      HostCall::Stop fields       HostReply::Stopped
// host.say       HostCall::Say fields        HostReply::Said
// host.peek      HostCall::Peek fields       HostReply::Screen
// host.relaunch  HostCall::Relaunch fields   HostReply::Spawned
// host.focus     HostCall::Focus fields      HostReply::Focused
// host.doctor    none                        HostReply::Checks
// host.hello     HelloParams                 HelloReply
// host.beat      Beat                        Ack
// host.signal    SignalParams                SignalReply
// host.report    ReportParams                Ack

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
    #[serde(rename = "host.doctor", deserialize_with = "no_params")]
    Doctor,
}

/// `params` of a method that takes none: missing, `null` or `{}`.
fn no_params<'de, D: serde::Deserializer<'de>>(d: D) -> Result<(), D::Error> {
    Option::<Ack>::deserialize(d).map(drop)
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
    /// Also any state a newer host reports.
    #[serde(other)]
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

/// Git facts of a run's worktree on the host. A sender that knows nothing sends `git: None`,
/// never an all-`None` struct.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitFacts {
    /// `owner/name`.
    pub repo: Option<String>,
    pub branch: Option<String>,
    /// The full commit sha.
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
    /// The host typed the kept inbox into a blocked or review worker, which runs again. A hub
    /// that does not know this kind acks it and changes nothing.
    Resumed {
        text: String,
    },
    /// `tokens` is the launch's total, not a delta: the hub keeps the larger of it and what
    /// it has, field by field.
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

/// A [`Signal`] as it travels: the body stays raw so that one this side cannot decode fails
/// alone, not with its whole batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalEnvelope {
    pub uuid: Uuid,
    pub at: LaunchRef,
    pub ts_ms: i64,
    pub body: serde_json::Value,
}

impl SignalEnvelope {
    /// The error carries the uuid, so the signal can still be acked, and a short reason that
    /// never quotes a value of the body.
    pub fn decode(self) -> Result<Signal, (Uuid, String)> {
        match serde_json::from_value(self.body) {
            Ok(body) => Ok(Signal {
                uuid: self.uuid,
                at: self.at,
                ts_ms: self.ts_ms,
                body,
            }),
            Err(e) => Err((self.uuid, decode_reason(&e.to_string()))),
        }
    }
}

impl TryFrom<Signal> for SignalEnvelope {
    type Error = serde_json::Error;

    fn try_from(s: Signal) -> serde_json::Result<Self> {
        Ok(SignalEnvelope {
            uuid: s.uuid,
            at: s.at,
            ts_ms: s.ts_ms,
            body: serde_json::to_value(s.body)?,
        })
    }
}

/// A serde error cut to 200 characters. "invalid type/value" errors quote what they got, so
/// only what they expected is kept.
fn decode_reason(e: &str) -> String {
    let reason = match e.rsplit_once(", expected ") {
        Some((head, want)) if head.starts_with("invalid ") => {
            format!("invalid data, expected {want}")
        }
        _ => e.to_string(),
    };
    reason.chars().take(200).collect()
}

/// Params of `host.signal`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalParams {
    pub signals: Vec<SignalEnvelope>,
}

/// The empty reply `{}`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {}

/// Reply of `host.signal`.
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
