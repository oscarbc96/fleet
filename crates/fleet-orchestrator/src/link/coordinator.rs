//! Coordinator (hub) side of the link.

use std::sync::Arc;

use tokio::sync::watch;

use crate::Result;
use crate::spawn::SpawnCtx;

pub async fn start(_ctx: &Arc<SpawnCtx>, _stop: watch::Receiver<bool>) -> Result<()> {
    Ok(())
}
