//! Where a run goes: this machine or a worker host.

use crate::config::HostCfg;
use crate::link::wire::Beat;

/// What the hub knows about a worker host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostState {
    Up,
    Stale,
    Down,
    Skewed,
    Locked,
    Never,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkerHost {
    pub cfg: HostCfg,
    pub state: HostState,
    pub draining: bool,
    pub beat: Option<Beat>,
    pub live: u32,
    pub light_live: u32,
    pub placed_since_beat: u32,
}
