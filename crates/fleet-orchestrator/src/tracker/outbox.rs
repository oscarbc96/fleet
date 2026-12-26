//! Tracker write outbox: ticket state changes, PR links and comments are queued in the store
//! and delivered by the daemon after each sync pass. A tracker outage never blocks a run:
//! callers only `enqueue`, and `drain` retries with backoff, per ticket in order.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{TicketState, Tracker, TrackerError, TrackerOpener};
use crate::clock::Clock;
use crate::events::Hub;
use crate::paths::RunKind;
use crate::spawn::SpawnCtx;
use crate::store::{NewOutbox, OutboxRow, ReviewFilter, ReviewState, ReviewUpdate, Store};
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
pub const WRITE_FAILED: &str = crate::reviewq::Reason::TrackerWriteFailed.as_str();

/// Meta keys of the tickets a project cannot read: `<prefix><project>/<ticket>`.
const UNREADABLE_PREFIX: &str = "tracker_unreadable:";
/// The ticket column of an item about the project rather than one ticket.
const PROJECT_WIDE: &str = "-";
/// Most ticket ids one owner item names.
const LISTED_TICKETS: usize = 20;

/// One queued write. The store keeps the name in `op` and the value as JSON in `payload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", content = "payload", rename_all = "snake_case")]
pub enum OutboxOp {
    /// A run-driven state write: never reopens a ticket the owner closed.
    SetState(TicketState),
    /// An explicit `ticket status` the tracker did not take in time, queued for retry: it is
    /// delivered with `set_state_explicit`, so it may reopen a closed ticket.
    SetStateExplicit(TicketState),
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
            OutboxOp::SetStateExplicit(_) => "set_state_explicit",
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
    // A linked run's ticket is the hub's to write: rows queued on a worker never drain.
    if let Ok(Some(run)) = store.find_run(project, ticket, RunKind::Work).await
        && let Ok(Some(_)) = crate::link::worker::linked_launch(store, run.id).await
    {
        return;
    }
    if let Err(e) = enqueue(store, clock, project, ticket, op).await {
        tracing::warn!(project, ticket, error = %e, "queueing a tracker write failed");
    }
}

/// Longest an explicit status write may hold the drain lock.
pub const EXPLICIT_WRITE_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

/// How an explicit status write ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Explicit {
    /// The tracker took it.
    Written,
    /// The tracker was unreachable (timeout, transport error, rate limit): the write is queued
    /// and the outbox delivers it.
    Queued,
}

/// An explicit `ticket status`: waits out a drain that is mid-send, writes, and closes the
/// queued state writes it replaces. A definite failure leaves them queued and is returned. An
/// unreachable tracker closes them too and queues the explicit write instead (it may have
/// landed; writing it again is harmless). The work runs in its own task: a caller that gives up
/// waiting (a timeout) never cuts it between the write and the supersede.
pub async fn set_state_explicit(
    ctx: &SpawnCtx,
    project: &str,
    tracker: std::sync::Arc<dyn Tracker>,
    ticket: &str,
    state: TicketState,
) -> std::result::Result<Explicit, TrackerError> {
    let store = ctx.store.clone();
    let clock = ctx.clock.clone();
    let hub = ctx.hub.clone();
    let (project, ticket) = (project.to_string(), ticket.to_string());
    tokio::spawn(async move {
        let _one = DRAINING.lock().await;
        // bounded, so the lock is always released
        let sent = tokio::time::timeout(
            EXPLICIT_WRITE_LIMIT,
            tracker.set_state_explicit(&ticket, state),
        )
        .await;
        let outcome = match sent {
            Ok(Ok(())) => Explicit::Written,
            Ok(Err(TrackerError::Network(_) | TrackerError::RateLimited { .. })) | Err(_) => {
                Explicit::Queued
            }
            Ok(Err(e)) => return Err(e),
        };
        let other = |e: Error| TrackerError::Other(e.to_string());
        let now = clock.now().as_second();
        for op in ["set_state", "set_state_explicit"] {
            store
                .outbox_supersede(&project, &ticket, op, now, "superseded by ticket status")
                .await
                .map_err(other)?;
        }
        if outcome == Explicit::Written
            && let Err(e) = readable_again(&store, &hub, &project, &ticket).await
        {
            tracing::warn!(project, ticket, error = %e, "updating the unreadable item failed");
        }
        if outcome == Explicit::Queued {
            enqueue(
                &*store,
                &*clock,
                &project,
                &ticket,
                OutboxOp::SetStateExplicit(state),
            )
            .await
            .map_err(other)?;
        }
        Ok(outcome)
    })
    .await
    .map_err(|e| TrackerError::Other(format!("status write task: {e}")))?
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
    /// 1Password is locked or `op` is missing: stop this pass (the sync's alert covers it).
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

/// Close a row; `false` when a newer explicit write superseded it while it was in flight.
async fn finish_row(
    ctx: &SpawnCtx,
    row: &OutboxRow,
    now: i64,
    error: Option<&str>,
) -> Result<bool> {
    let open = ctx.store.outbox_finish(row.id, now, error).await?;
    if !open {
        tracing::debug!("outbox {} already superseded", row.id);
    }
    Ok(open)
}

/// Push a row's next try back; `false` when it was superseded meanwhile.
async fn defer_row(ctx: &SpawnCtx, row: &OutboxRow, error: &str, next_at: i64) -> Result<bool> {
    match ctx.store.outbox_defer(row.id, error, next_at).await {
        Ok(()) => Ok(true),
        Err(crate::error::Error::NotFound(_)) => {
            tracing::debug!("outbox {} already superseded", row.id);
            Ok(false)
        }
        Err(e) => Err(e),
    }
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
            finish_row(ctx, row, now, Some(&e.to_string())).await?;
            return Ok(Step::Dropped);
        }
    };
    let Some(root) = projects.get(&row.project) else {
        finish_row(ctx, row, now, Some("project not found")).await?;
        return Ok(Step::Dropped);
    };
    let cfg = (ctx.cfg_for)(&row.project);
    let opened: std::result::Result<std::sync::Arc<dyn Tracker>, TrackerError> =
        opener.open(&cfg.tracker, root).await;
    let sent = match opened {
        Ok(tracker) => {
            // an explicit status may have superseded the row while the tracker was opening
            if ctx
                .store
                .outbox_first_open(&row.project, &row.ticket)
                .await?
                != Some(row.id)
            {
                tracing::debug!("outbox {} already superseded", row.id);
                return Ok(Step::Dropped);
            }
            match &op {
                OutboxOp::SetState(s) => tracker.set_state(&row.ticket, *s).await,
                OutboxOp::SetStateExplicit(s) => tracker.set_state_explicit(&row.ticket, *s).await,
                OutboxOp::LinkPr(url) => tracker.link_pr(&row.ticket, url).await,
                OutboxOp::Comment(text) => tracker.comment(&row.ticket, text).await,
            }
        }
        Err(e) => Err(e),
    };
    let e = match sent {
        Ok(()) => {
            if !finish_row(ctx, row, now, None).await? {
                return Ok(Step::Dropped);
            }
            // only a state write proves the front matter is readable: a comment never parses it
            if matches!(op, OutboxOp::SetState(_) | OutboxOp::SetStateExplicit(_)) {
                readable_again(&ctx.store, &ctx.hub, &row.project, &row.ticket).await?;
            }
            return Ok(Step::Done);
        }
        Err(e) => e,
    };
    match e {
        TrackerError::Locked | TrackerError::OpMissing => Ok(Step::Stop),
        TrackerError::NotFound(_) => {
            finish_row(ctx, row, now, Some("ticket not in tracker")).await?;
            readable_again(&ctx.store, &ctx.hub, &row.project, &row.ticket).await?;
            Ok(Step::Dropped)
        }
        // a transport error says nothing about the write: wait, never give up
        TrackerError::Network(_) => {
            if !defer_row(ctx, row, &e.to_string(), now + OFFLINE_DELAY_SECS).await? {
                return Ok(Step::Dropped);
            }
            Ok(Step::Retry)
        }
        // the ticket stays unreadable until someone edits it: no retry
        TrackerError::Unreadable(msg) => {
            if !finish_row(ctx, row, now, Some(&msg)).await? {
                return Ok(Step::Dropped);
            }
            unreadable(ctx, row, &msg).await?;
            Ok(Step::Failed)
        }
        TrackerError::RateLimited { retry_at } => {
            if !defer_row(ctx, row, &e.to_string(), retry_at).await? {
                return Ok(Step::Dropped);
            }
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
                if !finish_row(ctx, row, now, Some(&msg)).await? {
                    return Ok(Step::Dropped);
                }
                give_up(ctx, row, &op, &msg).await?;
                return Ok(Step::Failed);
            }
            let base = base_delay_secs(std::env::var("FLEET_TEST_OUTBOX_BASE_MS").ok().as_deref());
            let delay = base
                .saturating_mul(1i64 << row.attempts.min(16))
                .min(MAX_DELAY_SECS);
            match ctx.store.outbox_retry(row.id, &msg, now + delay).await {
                Ok(_) => Ok(Step::Retry),
                Err(crate::error::Error::NotFound(_)) => {
                    tracing::debug!("outbox {} already superseded", row.id);
                    Ok(Step::Dropped)
                }
                Err(e) => Err(e),
            }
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

/// One review item per project for all the tickets it cannot read, raised when a ticket joins
/// them. Without a pending item the recorded tickets are stale (the owner resolved it, or fleet
/// stopped before filing it), so the list starts again.
async fn unreadable(ctx: &SpawnCtx, row: &OutboxRow, msg: &str) -> Result<()> {
    let key = format!("{UNREADABLE_PREFIX}{}/{}", row.project, row.ticket);
    if pending_unreadable(&*ctx.store, &row.project)
        .await?
        .is_empty()
    {
        let prefix = format!("{UNREADABLE_PREFIX}{}/", row.project);
        for stale in ctx.store.meta_keys(&prefix).await? {
            ctx.store.meta_delete(&stale).await?;
        }
    } else if ctx.store.meta_get(&key).await?.is_some() {
        return Ok(());
    }
    ctx.store.meta_set(&key, msg).await?;
    let text = unreadable_note(&*ctx.store, &row.project).await?;
    let id = crate::reviewq::daemon_item(
        &ctx.hub,
        None,
        &row.project,
        PROJECT_WIDE,
        WRITE_FAILED,
        &text.unwrap_or_default(),
        None,
    )
    .await?;
    // an item that was already pending still has the shorter list
    set_unreadable_item(&ctx.store, &ctx.hub, &row.project, id).await
}

/// A state write went through: drop the ticket from the project's unreadable item, and close
/// the item with the last one.
async fn readable_again(
    store: &Arc<dyn Store>,
    hub: &Hub,
    project: &str,
    ticket: &str,
) -> Result<()> {
    let key = format!("{UNREADABLE_PREFIX}{project}/{ticket}");
    if store.meta_get(&key).await?.is_none() {
        return Ok(());
    }
    store.meta_delete(&key).await?;
    for id in pending_unreadable(&**store, project).await? {
        set_unreadable_item(store, hub, project, id).await?;
    }
    Ok(())
}

/// Ids of the project's pending unreadable items.
async fn pending_unreadable(store: &dyn Store, project: &str) -> Result<Vec<i64>> {
    let pending = store
        .list_review_items(ReviewFilter {
            project: Some(project.to_owned()),
            ticket: Some(PROJECT_WIDE.to_owned()),
            states: vec![ReviewState::Pending],
            ..Default::default()
        })
        .await?;
    Ok(pending
        .iter()
        .filter(|i| i.reason == WRITE_FAILED)
        .map(|i| i.id)
        .collect())
}

/// Bring a pending item up to date with the tickets still unreadable.
async fn set_unreadable_item(
    store: &Arc<dyn Store>,
    hub: &Hub,
    project: &str,
    id: i64,
) -> Result<()> {
    let update = match unreadable_note(&**store, project).await? {
        Some(note) => ReviewUpdate {
            note: Some(crate::redact::redact(&note)),
            ..Default::default()
        },
        None => ReviewUpdate {
            state: Some(ReviewState::Closed),
            ..Default::default()
        },
    };
    store.update_review_item(id, update).await?;
    crate::reviewq::changed(hub, project).await;
    Ok(())
}

/// The item's text; `None` when the project has no unreadable ticket.
async fn unreadable_note(store: &dyn Store, project: &str) -> Result<Option<String>> {
    let prefix = format!("{UNREADABLE_PREFIX}{project}/");
    let all = store.meta_prefix(&prefix).await?;
    let Some((_, first)) = all.first() else {
        return Ok(None);
    };
    let ids: Vec<&str> = all
        .iter()
        .take(LISTED_TICKETS)
        .filter_map(|(k, _)| k.strip_prefix(&prefix))
        .collect();
    let mut list = ids.join(", ");
    if all.len() > LISTED_TICKETS {
        list.push_str(&format!(" and {} more", all.len() - LISTED_TICKETS));
    }
    Ok(Some(format!(
        "unreadable ticket files, state writes dropped: {list}. {first}"
    )))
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
