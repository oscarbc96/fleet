pub mod adopt;
pub mod backup;
pub mod buildlock;
pub mod capacity;
pub mod checks;
pub mod clock;
pub mod config;
pub mod dash;
pub mod error;
pub mod events;
pub mod forge;
pub mod guard;
pub mod notify;
pub mod ops;
pub mod paths;
pub mod probe;
pub mod project;
pub mod queue;
pub mod reconcile;
pub mod redact;
pub mod review;
pub mod spawn;
pub mod spool;
pub mod state;
pub mod store;
pub mod tokens;
pub mod tracker;
pub mod worker;
pub mod worktree;

pub use error::{Error, Result};

/// Name of the CLI binary during the overlap with the shell version.
pub const BIN_NAME: &str = "fleet-next";
pub mod daemon;
pub mod hints;
pub mod protocol;
pub mod rex;
pub mod rpc;
