//! Tracker write outbox: ticket state changes, PR links and comments are queued in the store
//! and delivered by the daemon after each sync pass. A tracker outage never blocks a run:
//! callers only `enqueue`, and `drain` retries with backoff, per ticket in order.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::{TicketState, Tracker, TrackerError, TrackerOpener};
use crate::clock::Clock;
use crate::spawn::SpawnCtx;
use crate::store::{NewOutbox, OutboxRow, Store};
use crate::{Error, Result};

/// First retry delay; doubles per attempt.
const BASE_DELAY_SECS: i64 = 30;

/// The first retry delay in seconds: `FLEET_TEST_OUTBOX_BASE_MS` (debug builds only) lets an
/// end-to-end test shorten the backoff. Retries are scheduled in whole seconds, so the value is
/// rounded up and any positive value waits at least one second. Unset or bad: the default.
fn base_delay_secs(test_ms: Option<&str>) -> i64 {
    if !cfg!(debug_assertions) {
        return BASE_DELAY_SECS;
    }
    test_ms
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|ms| *ms >= 0)
        .map_or(BASE_DELAY_SECS, |ms| (ms + 999) / 1000)
}
/// Longest retry delay.
const MAX_DELAY_SECS: i64 = 30 * 60;
/// Review item reason for a write that gave up.
pub const WRITE_FAILED: &str = "tracker-write-failed";

/// One queued write. The store keeps the name in `op` and the value as JSON in `payload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", content = "payload", rename_all = "snake_case")]
pub enum OutboxOp {
    SetState(TicketState),
    LinkPr(String),
    Comment(String),
}

impl OutboxOp {
    /// `(op, payload)` as stored.
    pub fn to_row(&self) -> (String, String) {
        let v = serde_json::to_value(self).expect("an outbox op serializes");
        let op = v["op"].as_str().unwrap_or_default().to_owned();
        (op, v["payload"].to_string())
    }

    pub fn from_row(op: &str, payload: &str) -> Result<OutboxOp> {
        let payload: serde_json::Value = serde_json::from_str(payload)
            .map_err(|e| Error::Other(format!("outbox payload: {e}")))?;
        serde_json::from_value(serde_json::json!({"op": op, "payload": payload}))
            .map_err(|e| Error::Other(format!("outbox op {op}: {e}")))
    }

    fn label(&self) -> &'static str {
        match self {
            OutboxOp::SetState(_) => "set_state",
            OutboxOp::LinkPr(_) => "link_pr",
            OutboxOp::Comment(_) => "comment",
        }
    }
}

/// Queue a write. An identical write still open for the ticket is not queued twice (its id is
/// returned). Callers log and carry on when this fails: the outbox never fails an operation.
pub async fn enqueue(
    store: &dyn Store,
    clock: &dyn Clock,
    project: &str,
    ticket: &str,
    op: OutboxOp,
) -> Result<i64> {
    let now = clock.now().as_second();
    let (name, payload) = op.to_row();
    // Only the newest open write of the ticket may absorb a repeat: an older identical row
    // would put the new write before the ones queued after it.
    if let Some(last) = store
        .outbox_due(i64::MAX, u32::MAX)
        .await?
        .into_iter()
        .filter(|r| r.project == project && r.ticket == ticket)
        .max_by_key(|r| r.id)
        && last.op == name
        && last.payload == payload
    {
        return Ok(last.id);
    }
    store
        .outbox_push(NewOutbox {
            project: project.to_owned(),
            ticket: ticket.to_owned(),
            op: name,
            payload,
            next_at: now,
        })
        .await
}

/// `enqueue` for callers that only log a failure.
pub async fn enqueue_logged(
    store: &dyn Store,
    clock: &dyn Clock,
    project: &str,
    ticket: &str,
    op: OutboxOp,
) {
    if let Err(e) = enqueue(store, clock, project, ticket, op).await {
        tracing::warn!(project, ticket, error = %e, "queueing a tracker write failed");
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainReport {
    pub done: u32,
    pub retried: u32,
    pub failed: u32,
    pub dropped: u32,
}

/// The daemon's pass: nothing while the network is known to be down (the writes would only
/// fail and wait), else `drain`.
pub async fn tick(
    ctx: &SpawnCtx,
    opener: &dyn TrackerOpener,
    net_up: Option<bool>,
    limit: u32,
) -> Result<DrainReport> {
    if net_up == Some(false) {
        return Ok(DrainReport::default());
    }
    drain(ctx, opener, limit).await
}

/// Wait before the next try after a transport error.
const OFFLINE_DELAY_SECS: i64 = 60;

/// Only one drain runs at a time; a pass that finds another running does nothing.
static DRAINING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

enum Step {
    Done,
    Retry,
    Failed,
    Dropped,
    /// 1Password is locked: stop this pass (the sync's alert already covers it).
    Stop,
}

/// Deliver up to `limit` due rows. Per ticket only the lowest open row runs.
pub async fn drain(ctx: &SpawnCtx, opener: &dyn TrackerOpener, limit: u32) -> Result<DrainReport> {
    let Ok(_one) = DRAINING.try_lock() else {
        return Ok(DrainReport::default());
    };
    let now = ctx.clock.now().as_second();
    let mut rep = DrainReport::default();
    let rows = ctx.store.outbox_due(now, limit).await?;
    if rows.is_empty() {
        return Ok(rep);
    }
    let projects: HashMap<String, std::path::PathBuf> = ctx
        .store
        .list_projects()
        .await?
        .into_iter()
        .map(|p| (p.name, p.root))
        .collect();
    for row in rows {
        if ctx
            .store
            .outbox_first_open(&row.project, &row.ticket)
            .await?
            != Some(row.id)
        {
            continue;
        }
        match deliver(ctx, opener, &projects, &row, now).await? {
            Step::Done => rep.done += 1,
            Step::Retry => rep.retried += 1,
            Step::Failed => rep.failed += 1,
            Step::Dropped => rep.dropped += 1,
            Step::Stop => break,
        }
    }
    Ok(rep)
}

async fn deliver(
    ctx: &SpawnCtx,
    opener: &dyn TrackerOpener,
    projects: &HashMap<String, std::path::PathBuf>,
    row: &OutboxRow,
    now: i64,
) -> Result<Step> {
    let op = match OutboxOp::from_row(&row.op, &row.payload) {
        Ok(op) => op,
        Err(e) => {
            ctx.store
                .outbox_finish(row.id, now, Some(&e.to_string()))
                .await?;
            return Ok(Step::Dropped);
        }
    };
    let Some(root) = projects.get(&row.project) else {
        ctx.store
            .outbox_finish(row.id, now, Some("project not found"))
            .await?;
        return Ok(Step::Dropped);
    };
    let cfg = (ctx.cfg_for)(&row.project);
    let sent = async {
        let tracker: std::sync::Arc<dyn Tracker> = opener.open(&cfg.tracker, root).await?;
        match &op {
            OutboxOp::SetState(s) => tracker.set_state(&row.ticket, *s).await,
            OutboxOp::LinkPr(url) => tracker.link_pr(&row.ticket, url).await,
            OutboxOp::Comment(text) => tracker.comment(&row.ticket, text).await,
        }
    }
    .await;
    let e = match sent {
        Ok(()) => {
            ctx.store.outbox_finish(row.id, now, None).await?;
            return Ok(Step::Done);
        }
        Err(e) => e,
    };
    match e {
        TrackerError::Locked => Ok(Step::Stop),
        TrackerError::NotFound(_) => {
            ctx.store
                .outbox_finish(row.id, now, Some("ticket not in tracker"))
                .await?;
            Ok(Step::Dropped)
        }
        // a transport error says nothing about the write: wait, never give up
        TrackerError::Network(_) => {
            ctx.store
                .outbox_defer(row.id, &e.to_string(), now + OFFLINE_DELAY_SECS)
                .await?;
            Ok(Step::Retry)
        }
        TrackerError::RateLimited { retry_at } => {
            ctx.store
                .outbox_defer(row.id, &e.to_string(), retry_at)
                .await?;
            Ok(Step::Retry)
        }
        e => {
            if matches!(e, TrackerError::Auth(_)) {
                // read the token again on the next try
                opener.invalidate(root);
            }
            let msg = e.to_string();
            let tries = row.attempts.saturating_add(1);
            if tries >= cfg.tracker.write_retries {
                ctx.store.outbox_finish(row.id, now, Some(&msg)).await?;
                give_up(ctx, row, &op, &msg).await?;
                return Ok(Step::Failed);
            }
            let base = base_delay_secs(std::env::var("FLEET_TEST_OUTBOX_BASE_MS").ok().as_deref());
            let delay = base
                .saturating_mul(1i64 << row.attempts.min(16))
                .min(MAX_DELAY_SECS);
            ctx.store.outbox_retry(row.id, &msg, now + delay).await?;
            Ok(Step::Retry)
        }
    }
}

/// One review item per ticket for a write that gave up.
async fn give_up(ctx: &SpawnCtx, row: &OutboxRow, op: &OutboxOp, msg: &str) -> Result<()> {
    let key = format!("{WRITE_FAILED}:{}:{}", row.project, row.ticket);
    if !ctx.store.notify_once_on(0, &key, "rex").await? {
        return Ok(());
    }
    let text = format!("{} {}: {msg}", op.label(), row.ticket);
    crate::reviewq::daemon_item(
        &ctx.hub,
        None,
        &row.project,
        &row.ticket,
        WRITE_FAILED,
        &text,
        None,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_delay_follows_the_test_override() {
        assert_eq!(base_delay_secs(None), 30);
        assert_eq!(base_delay_secs(Some("junk")), 30);
        assert_eq!(base_delay_secs(Some("-5")), 30);
        assert_eq!(base_delay_secs(Some("0")), 0);
        assert_eq!(base_delay_secs(Some("200")), 1);
        assert_eq!(base_delay_secs(Some("2000")), 2);
    }
}
