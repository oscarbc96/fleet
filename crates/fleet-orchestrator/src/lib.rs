// A future is copied into the poll frame of every caller (about ten times its size in a debug
// build), so a chain of large ones overflows the 2 MB stack of a Tokio worker. Box the callee as
// `spawn::launch_locked` does.
#![warn(clippy::large_futures)]

pub mod accounts;
pub mod adopt;
pub mod automanage;
pub mod autostart;
pub mod backup;
pub mod buildlock;
pub mod capacity;
pub mod cfgcache;
pub mod checks;
pub mod classify;
pub mod clock;
pub mod config;
pub mod cswap;
pub mod dash;
pub mod doctor;
pub mod error;
pub mod events;
pub mod failover;
pub mod forge;
pub mod guard;
pub mod handover;
pub mod health;
pub mod hooks;
pub mod hosts;
pub mod import;
pub mod inbox;
pub mod init;
pub mod janitor;
pub mod labels;
pub mod link;
pub mod liveness;
pub mod manage;
pub mod manager;
pub mod notify;
pub mod ntfy;
pub mod opencode;
pub mod ops;
pub mod paths;
mod placed;
pub mod power;
pub mod probe;
pub mod project;
pub mod prune;
pub mod queue;
pub mod reconcile;
pub mod redact;
pub mod remote;
pub mod review;
pub mod reviewq;
pub mod secrets;
pub mod spawn;
pub mod spool;
pub mod state;
pub mod stats;
pub mod stdout_pipe;
pub mod store;
pub mod supervise;
pub mod switch;
pub mod ticket_cfg;
pub mod ticket_cli;
pub mod ticket_rpc;
pub mod tokens;
pub mod top;
pub mod tracker;
pub mod vm;
pub mod worker;
pub mod worktree;

pub use error::{Error, Result};

/// Name of the CLI binary.
pub const BIN_NAME: &str = "fleet";
/// Former names the CLI still answers to (a symlink next to `fleet`): hooks written into runs
/// by v0.3.0 call `fleet-next`. fleetd moves open runs off it at startup
/// ([`guard::migrate_hook_alias`]). v0.3.0 also exported `FLEET_BIN=<alias path>` into worker
/// envs, which rewriting settings cannot change: drop the alias only once that migration has
/// shipped in a release and no v0.3.0 era worker is live.
pub const ALIAS_NAMES: [&str; 1] = ["fleet-next"];
pub mod daemon;
pub mod hints;
pub mod palette;
pub mod park;
pub mod persona;
pub mod placement;
pub mod prloop;
pub mod protocol;
pub mod rex;
pub mod rpc;
