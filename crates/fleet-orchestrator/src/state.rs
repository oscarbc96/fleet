//! Run state machine: the single place that says which transitions are legal.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunState {
    Queued,
    Spawning,
    Running,
    Blocked,
    Review,
    Closing,
    Closed,
    Failed,
}

impl RunState {
    pub fn as_str(self) -> &'static str {
        match self {
            RunState::Queued => "queued",
            RunState::Spawning => "spawning",
            RunState::Running => "running",
            RunState::Blocked => "blocked",
            RunState::Review => "review",
            RunState::Closing => "closing",
            RunState::Closed => "closed",
            RunState::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Option<RunState> {
        Some(match s {
            "queued" => RunState::Queued,
            "spawning" => RunState::Spawning,
            "running" => RunState::Running,
            "blocked" => RunState::Blocked,
            "review" => RunState::Review,
            "closing" => RunState::Closing,
            "closed" => RunState::Closed,
            "failed" => RunState::Failed,
            _ => return None,
        })
    }
}

/// States a worker may report. `Failed` is the worker giving up: the run ends `failed` and the
/// owner is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerState {
    Working,
    Blocked,
    Review,
    Done,
    Failed,
}

impl WorkerState {
    pub fn run_state(self) -> RunState {
        match self {
            WorkerState::Working => RunState::Running,
            WorkerState::Blocked => RunState::Blocked,
            WorkerState::Review => RunState::Review,
            WorkerState::Done => RunState::Closing,
            WorkerState::Failed => RunState::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    Scheduler,
    SpawnOk,
    SpawnAborted,
    SpawnFailed,
    Worker,
    Answered,
    ChangesAsked,
    Relaunch,
    RelaunchReplace,
    Stop,
    Cancel,
    Close,
    Daemon,
}

impl Cause {
    /// Stable text stored with a launch (and matched in SQL); never the Debug form.
    pub fn as_str(self) -> &'static str {
        match self {
            Cause::Scheduler => "scheduler",
            Cause::SpawnOk => "spawn_ok",
            Cause::SpawnAborted => "spawn_aborted",
            Cause::SpawnFailed => "spawn_failed",
            Cause::Worker => "worker",
            Cause::Answered => "answered",
            Cause::ChangesAsked => "changes_asked",
            Cause::Relaunch => "relaunch",
            Cause::RelaunchReplace => "relaunch_replace",
            Cause::Stop => "stop",
            Cause::Cancel => "cancel",
            Cause::Close => "close",
            Cause::Daemon => "daemon",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("transition {from:?} -> {to:?} by {cause:?} is not allowed")]
pub struct TransitionError {
    pub from: RunState,
    pub to: RunState,
    pub cause: Cause,
}

pub fn check(from: RunState, to: RunState, cause: Cause) -> Result<(), TransitionError> {
    use Cause::*;
    use RunState::*;
    let allowed = matches!(
        (from, to, cause),
        (Queued, Spawning, Scheduler)
            | (Queued, Closed, Cancel)
            | (Spawning, Running, SpawnOk)
            | (Spawning, Failed, SpawnFailed)
            | (Spawning, Queued | Blocked, SpawnAborted)
            | (Running, Blocked | Review | Closing, Worker)
            | (Running, Failed, Daemon | Worker)
            | (Running, Closing, Close)
            | (Blocked, Running, Answered | Worker)
            | (Blocked, Failed, Daemon | Worker)
            | (Blocked, Closing, Worker | Close)
            | (Review, Running, ChangesAsked | Worker)
            | (Review, Closing, Worker | Close)
            | (Review, Failed, Daemon | Worker)
            | (Failed, Spawning | Queued, Relaunch)
            | (Failed, Closing, Close)
            | (Closing, Closed, Close)
            | (Running | Blocked, Spawning, RelaunchReplace)
            | (
                Spawning | Running | Blocked | Review | Closing,
                Closed,
                Stop
            )
    );
    if allowed {
        Ok(())
    } else {
        Err(TransitionError { from, to, cause })
    }
}
