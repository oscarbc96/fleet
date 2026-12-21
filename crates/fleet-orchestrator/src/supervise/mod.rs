//! Supervisor signals beyond hook beats: process CPU, wait commands, worktree writes, nudges
//! and the build-slot holder check. `liveness` calls in here from its pass.

pub mod holder;
pub mod nudge;
pub mod signals;
pub mod unseen;

pub use signals::{mtime, ps_bin, tree_cpu, wait_child, worktree_write_at, worktree_write_before};
