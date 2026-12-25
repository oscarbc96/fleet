//! Hub mode: one fleetd (the coordinator) places runs on other machines (worker hosts) over a
//! persistent link.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;

use crate::config::{self, HostRole, HubRole};
use crate::placement::WorkerHost;
use crate::spawn::SpawnCtx;
use crate::spool::SetHook;
use crate::{Result, link::wire::HostCall, link::wire::HostReply};

pub mod apply;
pub mod auth;
pub mod conn;
pub mod coordinator;
pub mod exec;
pub mod leftover;
pub(crate) mod resync;
pub mod tailnet;
pub mod wire;
pub mod worker;

/// The coordinator's calls to its worker hosts.
#[async_trait]
pub trait HostLink: Send + Sync {
    /// Make one call on `host`. What the result says about the work:
    /// - `Ok(reply)`: done; the reply kind matches the call.
    /// - `Error::HostAway`: certainly not done, a later retry is fine.
    /// - `Error::HostUnclear`: maybe done.
    /// - `Error::HostRefused`: the host answered with an error; part of the work may be done.
    /// - any other error: nothing was sent and a retry cannot help.
    async fn call(&self, host: &str, call: HostCall) -> Result<HostReply>;
    /// The error `call` would give without sending anything to `host`; no I/O.
    async fn ready(&self, host: &str) -> Result<()>;
    fn hosts(&self) -> Vec<WorkerHost>;
}

/// Start the side of the link this machine plays. Does nothing unless `machine.mode = "hub"`;
/// an unloadable config is standalone, as for the rest of the daemon.
pub async fn start(
    ctx: &Arc<SpawnCtx>,
    hook: Arc<dyn SetHook>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let Ok((cfg, _)) = config::load(&ctx.paths, None, &toml::Table::new()) else {
        return Ok(());
    };
    match cfg.link_role() {
        None => Ok(()),
        Some(HubRole::Coordinator) => {
            let workers = cfg.hosts.iter().filter(|h| h.role == HostRole::Worker);
            let workers: Vec<String> = workers.map(|h| h.name.clone()).collect();
            let ctx2 = ctx.clone();
            tokio::spawn(async move {
                if let Err(e) = leftover::unlisted_hosts(&ctx2, &workers).await {
                    tracing::warn!(error = %e, "runs of hosts out of the config not checked");
                }
            });
            coordinator::start(ctx, hook, stop).await
        }
        Some(HubRole::Worker) => {
            let ctx2 = ctx.clone();
            tokio::spawn(async move {
                if let Err(e) = leftover::own_runs(&ctx2).await {
                    tracing::warn!(error = %e, "this host's own runs not checked");
                }
            });
            worker::start(ctx, stop).await
        }
    }
}
