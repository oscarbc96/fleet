//! Handing a ticket's open runs from one manager to another.

use crate::manager;
use crate::protocol::{HandoverParams, HandoverReply};
use crate::spawn::SpawnCtx;
use crate::{Error, Result};

/// Give the ticket's open runs to `p.to` and tell it with one `HANDOVER` event. Only the store
/// of the hub knows managers, so a placed run moves without a word to its host.
pub async fn handover(ctx: &SpawnCtx, p: &HandoverParams) -> Result<HandoverReply> {
    let to = p.to.as_deref().map(manager::parse).transpose()?.flatten();
    ctx.store
        .hand_over(&p.run.project, &p.run.ticket, to.as_deref())
        .await?
        .ok_or_else(|| Error::Other(format!("{} has no open run", p.run.ticket)))
}
