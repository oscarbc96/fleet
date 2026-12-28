//! Applies worker host signals on the hub.
//!
//! The host is trusted only for what happened on it: every signal is fenced against the run's
//! host and latest launch, paths come from the hub's own run row, and strings are checked
//! before they reach the store. A refused or stale signal is logged and acked, so it cannot
//! wedge the host's outbox; a store error is not acked and stops the batch.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::OwnedMutexGuard;

use crate::daemon::ReviewHook;
use crate::events::raise_needs_owner;
pub use crate::link::wire::REPORT_MAX;
use crate::link::wire::{
    GitFacts, LaunchRef, ReportParams, SignalBody, SignalEnvelope, SignalReply, Spawned,
};
use crate::opencode::events::OcAction;
use crate::paths::RunKind;
use crate::placed::is_repo;
use crate::redact::redact;
use crate::review::{RebaseRefusal, rebase_refusal, take_work_head, wait_for_rebase};
use crate::spawn::{RunLocks, SpawnCtx};
use crate::spool::{ApplyGate, SetHook, SpoolOp, apply_op_ordered, hook_mark};
use crate::state::{Cause, RunState, WorkerState};
use crate::store::{
    ApplyResult, EventFilter, EventKind, LaunchId, LaunchRow, NewLaunch, PlacedRow, RunId, RunRow,
    Tokens, Verdict,
};
use crate::{Error, Result};

/// Longest name, path or branch taken from a host.
const FIELD_MAX: usize = 1024;
/// Longest program status and NEEDS_OWNER text taken from a host.
const STATUS_MAX: usize = 64;
const TEXT_MAX: usize = 2000;
/// Largest token count taken from a host.
const TOKENS_MAX: u64 = 1_000_000_000_000_000;
/// Longest one batch waits for spawn replies, all signals together. A worker gives up on the
/// link after 15 s without an answer, and that would drop its pending `host.spawn` reply.
const SPAWN_BUDGET: Duration = Duration::from_secs(5);

/// One apply per run at a time: a resent batch can run beside the handler of the old link.
/// Held around the whole signal, set hook included, so it is not the gate's lock, which the
/// hook takes itself.
static APPLYING: LazyLock<RunLocks> = LazyLock::new(RunLocks::default);

/// Where a host's message about a launch stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fence {
    /// About the latest launch of a run placed on that host.
    Current,
    /// The run is on that host but the launch is not current: stop it.
    Stale,
    /// The run is not placed on that host.
    Foreign,
}

fn bound_to(run: &RunRow, host: &str, at: &LaunchRef) -> bool {
    run.id == at.run && run.host.as_deref() == Some(host)
}

pub fn fence(run: &RunRow, latest: Option<&LaunchRow>, host: &str, at: &LaunchRef) -> Fence {
    if !bound_to(run, host, at) {
        return Fence::Foreign;
    }
    let current =
        latest.is_some_and(|l| l.run_id == run.id && l.id == at.launch_id && l.n == at.launch_n);
    if run.state == RunState::Closed || !current {
        Fence::Stale
    } else {
        Fence::Current
    }
}

/// The launch a host's news is judged against: the latest one, but for a launch the host
/// refused and never opened. Its own next launch may then carry the same number.
pub(crate) fn current_launch(launches: &[LaunchRow]) -> Option<&LaunchRow> {
    launches.iter().rev().find(|l| !never_opened(l))
}

fn never_opened(l: &LaunchRow) -> bool {
    l.host.is_some() && l.block_id.is_none() && l.verdict == Some(Verdict::Abandoned)
}

/// A launch sent to a host that has not said whether it opened.
pub(crate) fn unanswered(l: &LaunchRow) -> bool {
    l.host.is_some() && l.block_id.is_none() && l.ended_at.is_none()
}

/// The launch on `other`'s host, other than it, that opened and is still open.
pub(crate) fn kept_open<'a>(launches: &'a [LaunchRow], other: &LaunchRow) -> Option<&'a LaunchRow> {
    launches.iter().rev().find(|l| {
        l.id != other.id && l.host == other.host && l.block_id.is_some() && l.ended_at.is_none()
    })
}

/// The worker that still runs while the newest launch of its host is unanswered.
fn kept_beside(launches: &[LaunchRow]) -> Option<&LaunchRow> {
    let newest = current_launch(launches).filter(|l| unanswered(l))?;
    kept_open(launches, newest)
}

/// The run, or `None` when the hub has no such run.
async fn find(ctx: &SpawnCtx, run: RunId) -> Result<Option<RunRow>> {
    match ctx.store.get_run(run).await {
        Ok(r) => Ok(Some(r)),
        Err(Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The run when the launch is current; else where it stands. A launch that was the host's and
/// has ended, or whose run has left the host, is stale: the host must stop it.
async fn current(
    ctx: &SpawnCtx,
    host: &str,
    at: &LaunchRef,
) -> Result<std::result::Result<RunRow, Fence>> {
    let Some(run) = find(ctx, at.run).await? else {
        return Ok(Err(Fence::Foreign));
    };
    let launches = ctx.store.list_launches(run.id).await?;
    let own = launches
        .iter()
        .find(|l| l.id == at.launch_id && l.host.as_deref() == Some(host));
    Ok(match fence(&run, current_launch(&launches), host, at) {
        Fence::Current if own.is_none_or(|l| l.ended_at.is_none()) => Ok(run),
        Fence::Stale
            if run.state != RunState::Closed
                && bound_to(&run, host, at)
                && kept_beside(&launches)
                    .is_some_and(|l| l.id == at.launch_id && l.n == at.launch_n) =>
        {
            Ok(run)
        }
        Fence::Foreign if own.is_none() => Err(Fence::Foreign),
        _ => Err(Fence::Stale),
    })
}

/// Log a message that is applied nowhere; the launch to stop, if any.
fn refused(host: &str, at: &LaunchRef, why: Fence) -> Option<LaunchId> {
    tracing::warn!(host = ?host, run = at.run, launch = ?at.launch_id, fence = ?why, "signal not applied");
    (why == Fence::Stale).then(|| at.launch_id.clone())
}

/// The gate's lock of the run, held around a change of its launches.
async fn hold(
    ctx: &SpawnCtx,
    gate: Option<&dyn ApplyGate>,
    run: RunId,
) -> Result<Option<OwnedMutexGuard<()>>> {
    Ok(match (gate, find(ctx, run).await?) {
        (Some(g), Some(r)) => g.try_enter(&r.run_dir).await?,
        _ => None,
    })
}

/// Apply the signals of `host` (the authenticated name) in order. Each is decoded on its own.
pub async fn apply_batch(
    ctx: &SpawnCtx,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
    host: &str,
    signals: Vec<SignalEnvelope>,
) -> Result<SignalReply> {
    let mut reply = SignalReply {
        acked: Vec::new(),
        stop: Vec::new(),
    };
    let mut budget = SPAWN_BUDGET;
    for envelope in signals {
        let uuid = envelope.uuid.clone();
        match apply_one(ctx, hook, gate, host, envelope, &mut budget).await {
            Ok(stop) => {
                if let Some(id) = stop
                    && !reply.stop.contains(&id)
                {
                    reply.stop.push(id);
                }
                reply.acked.push(uuid);
            }
            Err(e) => {
                tracing::warn!(host = ?host, uuid = ?uuid, error = %e, "signal not applied, batch stopped");
                break;
            }
        }
    }
    Ok(reply)
}

/// The latest `set` or `ask` of a launch whose run cannot take it yet. It replaces what was
/// stored before it, but for a `working`: only through that is, say, review -> blocked legal,
/// and it ends the review that was open.
#[derive(Serialize, Deserialize)]
struct Kept {
    uuid: String,
    op: SpoolOp,
    /// The `working` the launch said before `op`, with its uuid: applied first.
    #[serde(default)]
    resumed: Option<(String, SpoolOp)>,
}

impl Kept {
    /// What is left to apply once the launch says `op` after `before`.
    fn after(before: Option<&Kept>, uuid: String, op: SpoolOp) -> Kept {
        let resumed = before.and_then(|b| {
            if b.uuid == uuid {
                // the same signal again: only its mark is missing
                b.resumed.clone()
            } else if is_working(&op) {
                None
            } else if is_working(&b.op) {
                Some((b.uuid.clone(), b.op.clone()))
            } else {
                b.resumed.clone()
            }
        });
        Kept { uuid, op, resumed }
    }
}

fn is_working(op: &SpoolOp) -> bool {
    matches!(op, SpoolOp::Set(p) if p.state == WorkerState::Working)
}

const KEPT: &str = "kept_signal:";

fn kept_key(launch: &str) -> String {
    format!("{KEPT}{launch}")
}

/// A run's lock already held, handed to the store apply of one `set` or `ask`: it takes it
/// through the gate and lets it go before the hook, which takes the lock itself. So what was
/// read under it still holds when the op is applied.
struct Held(Mutex<Option<OwnedMutexGuard<()>>>);

impl Held {
    async fn take(ctx: &SpawnCtx, gate: Option<&dyn ApplyGate>, run: RunId) -> Result<Held> {
        Ok(Held(Mutex::new(hold(ctx, gate, run).await?)))
    }

    fn guard(&self) -> Option<OwnedMutexGuard<()>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

#[async_trait::async_trait]
impl ApplyGate for Held {
    async fn enter(&self, _run_dir: &str) -> Option<OwnedMutexGuard<()>> {
        self.guard()
    }

    async fn try_enter(&self, _run_dir: &str) -> Result<Option<OwnedMutexGuard<()>>> {
        Ok(self.guard())
    }
}

/// What is stored under `key`. A value that cannot be read never will be: it is dropped.
async fn stored(ctx: &SpawnCtx, key: &str) -> Result<Option<Kept>> {
    let Some(value) = ctx.store.meta_get(key).await? else {
        return Ok(None);
    };
    match serde_json::from_str(&value) {
        Ok(kept) => Ok(Some(kept)),
        Err(e) => {
            tracing::warn!(key, error = %e, "an unreadable stored signal is dropped");
            ctx.store.meta_delete(key).await?;
            Ok(None)
        }
    }
}

/// Store what the launch said last, in place of `before`. While the run `waits` for a launch an
/// ask is told to the owner at once, once per question; else the apply that follows tells it.
async fn keep(
    ctx: &SpawnCtx,
    run: &RunRow,
    key: &str,
    before: Option<&Kept>,
    kept: &Kept,
    waits: bool,
) -> Result<()> {
    if waits
        && let SpoolOp::Ask(ask) = &kept.op
        && !matches!(before.map(|k| &k.op), Some(SpoolOp::Ask(a)) if a.question == ask.question)
    {
        ctx.store.clear_notified(run.id, "ask").await?;
        raise_needs_owner(&ctx.hub, ctx.notifier.as_ref(), run, "ask", &ask.question).await?;
    }
    save(ctx, key, kept).await
}

async fn save(ctx: &SpawnCtx, key: &str, kept: &Kept) -> Result<()> {
    let value = serde_json::to_string(kept).map_err(|e| Error::Other(e.to_string()))?;
    ctx.store.meta_set(key, &value).await
}

/// Apply or drop what [`keep`] stored for a run. From a task of its own: the callers hold the
/// run's lock, which the normal path and its hook take themselves.
pub(crate) fn settle_kept(ctx: &SpawnCtx, run: RunId) {
    let ctx = ctx.clone();
    tokio::spawn(async move {
        let _one = APPLYING.lock_for(run).lock_owned().await;
        let hook = review_hook(&ctx);
        if let Err(e) = flush_kept(&ctx, run, Some(&hook), Some(&ctx)).await {
            tracing::warn!(run, error = %e, "a stored signal was not applied");
        }
    });
}

fn review_hook(ctx: &SpawnCtx) -> ReviewHook {
    ReviewHook {
        ctx: Arc::new(ctx.clone()),
        worker: false,
    }
}

/// [`sweep_kept`] as the hub's periodic pass runs it, the first time at its start.
pub(crate) async fn periodic_sweep(ctx: &SpawnCtx) -> Result<()> {
    sweep_kept(ctx, Some(&review_hook(ctx)), Some(ctx)).await
}

/// Apply or drop every stored signal: what a restart or a failed [`settle_kept`] left behind.
/// A run that cannot be settled is logged and waits for the next pass.
pub async fn sweep_kept(
    ctx: &SpawnCtx,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<()> {
    let mut runs = BTreeSet::new();
    for key in ctx.store.meta_keys(KEPT).await? {
        let looked = match ctx.store.launch_run(&key[KEPT.len()..]).await {
            Ok(Some(run)) => {
                runs.insert(run);
                Ok(())
            }
            Ok(None) => ctx.store.meta_delete(&key).await,
            Err(e) => Err(e),
        };
        if let Err(e) = looked {
            tracing::warn!(key, error = %e, "a stored signal waits for the next pass");
        }
    }
    for run in runs {
        let _one = APPLYING.lock_for(run).lock_owned().await;
        if let Err(e) = flush_kept(ctx, run, hook, gate).await {
            tracing::warn!(run, error = %e, "a stored signal was not applied");
        }
    }
    Ok(())
}

/// The caller holds the run's [`APPLYING`] lock. A launch that has ended or lost the run to
/// another, or a closed run: what it said is dropped. The current one's is applied once the run
/// is live again.
async fn flush_kept(
    ctx: &SpawnCtx,
    run: RunId,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<()> {
    for launch in ctx.store.list_launches(run).await? {
        flush_launch(ctx, run, &launch.id, hook, gate).await?;
    }
    Ok(())
}

/// [`flush_kept`] for one launch.
async fn flush_launch(
    ctx: &SpawnCtx,
    run: RunId,
    launch: &str,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<()> {
    let key = kept_key(launch);
    // one op a turn: its hook runs without the lock, so the next is decided anew
    while let Some(mut kept) = stored(ctx, &key).await? {
        // decided under the run's lock: a relaunch cannot claim the run before the apply
        let held = Held::take(ctx, gate, run).await?;
        let Some(row) = find(ctx, run).await? else {
            return Ok(());
        };
        let launches = ctx.store.list_launches(run).await?;
        let current = current_launch(&launches).is_some_and(|l| l.id == launch);
        let kept_beside = kept_beside(&launches).is_some_and(|l| l.id == launch);
        let ended = launches
            .iter()
            .any(|l| l.id == launch && l.ended_at.is_some());
        if row.state != RunState::Closed && !ended && (current || kept_beside) {
            let live = matches!(
                row.state,
                RunState::Running | RunState::Blocked | RunState::Review
            );
            if !(live && current) {
                return Ok(());
            }
            if let Some((uuid, op)) = kept.resumed.take() {
                apply_spool(ctx, &uuid, op, hook, Some(&held)).await?;
                save(ctx, &key, &kept).await?;
                continue;
            }
            apply_spool(ctx, &kept.uuid, kept.op, hook, Some(&held)).await?;
        }
        ctx.store.meta_delete(&key).await?;
    }
    Ok(())
}

/// One `set`, `ask` or other op through the store. An error leaves it to be tried again.
async fn apply_spool(
    ctx: &SpawnCtx,
    uuid: &str,
    op: SpoolOp,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
) -> Result<()> {
    let hooked = hook.and_then(|_| hook_mark(uuid, &op));
    match apply_op_ordered(&*ctx.store, uuid, op, hook, gate).await? {
        ApplyResult::Refused(why) => {
            tracing::warn!(uuid = ?uuid, why = ?why, "signal refused");
        }
        // the hook did not finish: an error, so the replay runs it again
        _ => {
            if let Some(key) = hooked
                && ctx.store.meta_get(&key).await?.is_none()
            {
                return Err(Error::Other("set hook not done".into()));
            }
        }
    }
    Ok(())
}

/// One signal: the launch the host must stop, if any.
async fn apply_one(
    ctx: &SpawnCtx,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
    host: &str,
    envelope: SignalEnvelope,
    budget: &mut Duration,
) -> Result<Option<LaunchId>> {
    let (at, ts_ms) = (envelope.at.clone(), envelope.ts_ms);
    if !is_uuid(&envelope.uuid) {
        tracing::warn!(host = ?host, run = at.run, len = envelope.uuid.len(), "signal with a bad uuid");
        return Ok(None);
    }
    let signal = match envelope.decode() {
        Ok(s) => s,
        Err((uuid, why)) => {
            tracing::warn!(host = ?host, uuid = ?uuid, reason = ?why, "undecodable signal");
            return Ok(match current(ctx, host, &at).await? {
                Ok(_) => None,
                Err(why) => refused(host, &at, why),
            });
        }
    };
    let uuid = signal.uuid;
    let moves = matches!(
        signal.body,
        SignalBody::Spool {
            op: SpoolOp::Set(_) | SpoolOp::Ask(_),
            ..
        }
    );
    // only these two move the run's state: give a spawn reply that is on its way a chance
    if moves {
        wait_out_spawning(ctx, host, &at, budget).await?;
    }
    // a refusal says why itself: let one that is on its way come first
    if let SignalBody::NeedsOwner { reason, .. } = &signal.body
        && reason != SPAWN_FAILED
        && (is_gone(reason) || is_failed(reason))
    {
        wait_out_call(ctx, &at, budget).await;
    }
    let _one = APPLYING.lock_for(at.run).lock_owned().await;
    // what was stored comes before anything said since
    flush_kept(ctx, at.run, hook, gate).await?;
    // set once the signal's effects are in, so a replay cannot roll the run's host facts back
    let mark = format!("link_applied/{uuid}");
    let seen = ctx.store.meta_get(&mark).await?.is_some();
    match signal.body {
        SignalBody::Spool { op, git } => {
            let run = match current(ctx, host, &at).await? {
                Ok(run) => run,
                Err(why) => return Ok(refused(host, &at, why)),
            };
            // stored or applied before: by now the launch may have said something newer
            if moves && seen {
                return Ok(None);
            }
            // before the op: the review flow it starts reads the head from here
            if let Some(git) = git.filter(|_| !seen) {
                store_git(ctx, &run, host, ts_ms, git).await?;
            }
            let op = rebind(op, &run.run_dir, &at.launch_id);
            if !moves {
                apply_spool(ctx, &uuid, op, hook, gate).await?;
            } else {
                // whether it is stored or applied is decided under the run's lock
                let held = Held::take(ctx, gate, run.id).await?;
                let run = match current(ctx, host, &at).await? {
                    Ok(run) => run,
                    Err(why) => return Ok(refused(host, &at, why)),
                };
                let key = kept_key(&at.launch_id);
                let before = stored(ctx, &key).await?;
                let kept = Kept::after(before.as_ref(), uuid, op);
                let waits = matches!(run.state, RunState::Spawning | RunState::Queued);
                if waits || kept.resumed.is_some() {
                    // more than one op, or not now: stored first, so a crash loses nothing
                    keep(ctx, &run, &key, before.as_ref(), &kept, waits).await?;
                    drop(held);
                    flush_launch(ctx, run.id, &at.launch_id, hook, gate).await?;
                } else {
                    // the run may be back only since the flush: what is stored is older than
                    // this signal and goes first, so that a failed hook does not leave it
                    if before.is_some() {
                        ctx.store.meta_delete(&key).await?;
                    }
                    apply_spool(ctx, &kept.uuid, kept.op, hook, Some(&held)).await?;
                }
            }
            ctx.store.meta_set(&mark, &ts_ms.to_string()).await?;
            Ok(None)
        }
        SignalBody::Launched { replaces, spawned } => {
            let _held = hold(ctx, gate, at.run).await?;
            let stop = adopt(ctx, host, &at, &replaces, spawned, ts_ms, seen).await?;
            // only a launch that was adopted: a refused one must be refused again
            if stop.is_none() && !seen {
                ctx.store.meta_set(&mark, &ts_ms.to_string()).await?;
            }
            Ok(stop)
        }
        body => {
            let held = hold(ctx, gate, at.run).await?;
            let run = match current(ctx, host, &at).await? {
                Ok(run) => run,
                Err(why) => return Ok(refused(host, &at, why)),
            };
            if seen {
                return Ok(None);
            }
            let mut moved = None;
            match body {
                SignalBody::Exited { tokens: Some(t) } => {
                    ctx.store
                        .raise_launch_tokens(&at.launch_id, clamp(t))
                        .await?;
                }
                SignalBody::Program { status } => {
                    // empty means the program has no status
                    let status = Some(clean(&status, STATUS_MAX, false)).filter(|s| !s.is_empty());
                    update_placed(ctx, &run, host, ts_ms, |p| p.program_status = status).await?;
                }
                SignalBody::NeedsOwner { reason, text } => {
                    let text = clean(&text, TEXT_MAX, true);
                    if run.kind == RunKind::Review
                        && let Some(RebaseRefusal::Moved(head)) = rebase_refusal(&text)
                    {
                        // the launch is still in its call: kept for when it is running
                        if run.state == RunState::Spawning {
                            let key = moved_key(&at.launch_id);
                            ctx.store.meta_set(&key, &head).await?;
                        } else {
                            moved = review_moved(ctx, &run, host, &head)
                                .await?
                                .map(|w| (w, head));
                        }
                    } else {
                        raise_needs_owner(
                            &ctx.hub,
                            ctx.notifier.as_ref(),
                            &run,
                            reason_of(&reason),
                            &text,
                        )
                        .await?;
                        crate::reviewq::file_notice(&ctx.hub, &run, &reason, &text).await?;
                        // a launch without an answer may never have opened: the next hello sends that
                        // one again, and gives up one that opened and died
                        let undecided = reason == SPAWN_FAILED
                            && ctx
                                .store
                                .list_launches(run.id)
                                .await?
                                .iter()
                                .any(|l| l.id == at.launch_id && unanswered(l));
                        // any other reason, as of a launch that only waits there, leaves the run as
                        // it is
                        if !undecided && (is_gone(&reason) || is_failed(&reason)) {
                            give_up(ctx, &run, &at, &reason, text).await?;
                        }
                    }
                }
                SignalBody::Resumed { text } => {
                    let text = clean(&text, crate::link::worker::TEXT_MAX, true);
                    crate::ops::book_delivery(ctx, &run, &at.launch_id, &text).await?;
                }
                SignalBody::Exited { tokens: None }
                | SignalBody::Spool { .. }
                | SignalBody::Launched { .. } => {}
            }
            // takes the work run's lock: the review's is let go first
            drop(held);
            if let Some((work, head)) = moved {
                take_work_head(ctx, work, host, &head).await?;
            }
            ctx.store.meta_set(&mark, &ts_ms.to_string()).await?;
            Ok(None)
        }
    }
}

/// The moved head a host named for `launch` while it was in its call.
fn moved_key(launch: &str) -> String {
    format!("launch_moved:{launch}")
}

/// Book the news kept for `launch`, now that `run` is running: the work run and the head to
/// write on its row.
pub(crate) async fn heard_moved(
    ctx: &SpawnCtx,
    run: RunId,
    host: &str,
    launch: &str,
) -> Result<Option<(RunId, String)>> {
    let key = moved_key(launch);
    let Some(head) = ctx.store.meta_get(&key).await?.filter(|h| !h.is_empty()) else {
        return Ok(None);
    };
    let run = ctx.store.get_run(run).await?;
    let work = review_moved(ctx, &run, host, &head).await?;
    ctx.store.meta_delete(&key).await?;
    Ok(work.map(|w| (w, head)))
}

/// The host did not start its dead reviewer again: the head moved under it. The review goes
/// back to the queue for a launch that reads `head`. Returns the work run to book it on.
async fn review_moved(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    head: &str,
) -> Result<Option<RunId>> {
    match run.state {
        RunState::Running | RunState::Blocked => {
            ctx.store
                .transition(run.id, RunState::Failed, Cause::Worker, None)
                .await?;
        }
        // a replay after a crash between the two steps
        RunState::Failed => {}
        _ => return Ok(None),
    }
    let now = ctx.clock.now().as_second();
    if !ctx.store.requeue_with_params(run.id, "{}", now).await? {
        return Ok(None);
    }
    let refusal = RebaseRefusal::Moved(head.to_string());
    let why = wait_for_rebase(ctx, run, host, refusal).await?;
    ctx.store.set_waiting_reason(run.id, Some(why)).await?;
    Ok(run.parent_run)
}

/// A launch never opened, or the host could not start its dead worker again.
const SPAWN_FAILED: &str = "spawn_failed";

/// The worker is gone and its host starts no other.
fn is_gone(reason: &str) -> bool {
    matches!(
        reason,
        "relaunch_cap" | SPAWN_FAILED | crate::link::worker::CLOSED_REASON
    )
}

/// A host raises these only once it gave the run up; its tab may still be there, so the launch
/// stays open for a later stop.
fn is_failed(reason: &str) -> bool {
    matches!(
        reason,
        "spawn_interrupted" | "process_exited" | "tab_missing"
    )
}

/// The host gave the worker of `at` up: the run must not look alive, and no later answer, hello
/// or refusal may send it back to this worker. The caller holds the run's lock. The launch is
/// ended last, as a replay of the signal is refused from then on.
async fn give_up(
    ctx: &SpawnCtx,
    run: &RunRow,
    at: &LaunchRef,
    reason: &str,
    text: String,
) -> Result<()> {
    let launches = ctx.store.list_launches(run.id).await?;
    let Some(l) = launches.iter().find(|l| l.id == at.launch_id) else {
        return Ok(());
    };
    // the hub still waits to hear that it opened
    let silent = unanswered(l);
    let cause = match run.state {
        RunState::Running | RunState::Blocked | RunState::Review => Some(Cause::Worker),
        RunState::Spawning if silent => Some(Cause::SpawnFailed),
        RunState::Queued if silent && ctx.store.claim_queued(run.id).await? => {
            Some(Cause::SpawnFailed)
        }
        _ => None,
    };
    if let Some(cause) = cause {
        ctx.store
            .transition(run.id, RunState::Failed, cause, Some(text))
            .await?;
    }
    let failed = cause.is_some() || (silent && run.state == RunState::Failed);
    if failed && reason == "relaunch_cap" {
        ctx.store.set_fail_kind(run.id, Some(reason)).await?;
    }
    if silent {
        if cause != Some(Cause::Worker) {
            crate::spawn::settle_given_up(ctx, run, l, reason).await?;
        }
        // on record as opened, its tab unknown: as when the answer had come first
        ctx.store.set_launch_rex(&l.id, None, "").await?;
    }
    if is_gone(reason) && l.ended_at.is_none() {
        ctx.store
            .end_launch(&l.id, Verdict::Abandoned, None)
            .await?;
    }
    Ok(())
}

/// A hello names a launch without an answer as opened and dead: give it up when the host said,
/// since the hub last sent it, that it could not start it again. Any other dead worker is its
/// host's to start again.
pub(crate) async fn give_up_dead(ctx: &SpawnCtx, at: &LaunchRef) -> Result<bool> {
    let _one = ctx.run_locks.lock_for(at.run).lock_owned().await;
    let run = ctx.store.get_run(at.run).await?;
    let launches = ctx.store.list_launches(run.id).await?;
    let silent = current_launch(&launches).is_some_and(|l| l.id == at.launch_id && unanswered(l));
    if !silent || ctx.run_locks.call_open(&at.launch_id) {
        return Ok(false);
    }
    let filter = EventFilter {
        run_id: Some(run.id),
        ..Default::default()
    };
    let prefix = format!("{SPAWN_FAILED}: ");
    let (mut cursor, mut said) = (0, None);
    loop {
        let events = ctx.store.events_after(cursor, filter.clone(), 500).await?;
        let Some(last) = events.last() else { break };
        cursor = last.id;
        for e in &events {
            let field = |name: &str| e.payload.as_ref()?.get(name)?.as_str();
            if e.kind == EventKind::StateChanged.wire() && field("to") == Some("spawning") {
                said = None;
            } else if e.kind == EventKind::NeedsOwner.wire()
                && let Some(text) = field("detail").and_then(|d| d.strip_prefix(&prefix))
            {
                said = Some(text.to_owned());
            }
        }
    }
    let Some(text) = said else { return Ok(false) };
    give_up(ctx, &run, at, SPAWN_FAILED, text).await?;
    Ok(true)
}

/// Wait, without any run lock, while the call that sent this launch is open; out of `budget`.
async fn wait_out_call(ctx: &SpawnCtx, at: &LaunchRef, budget: &mut Duration) {
    let step = Duration::from_millis(25);
    while !budget.is_zero() && ctx.run_locks.call_open(&at.launch_id) {
        tokio::time::sleep(step).await;
        *budget = budget.saturating_sub(step);
    }
}

/// Wait, without any run lock, for the spawn reply of a current launch to land. The time
/// waited comes out of the batch's `budget`.
async fn wait_out_spawning(
    ctx: &SpawnCtx,
    host: &str,
    at: &LaunchRef,
    budget: &mut Duration,
) -> Result<()> {
    let step = Duration::from_millis(25);
    while !budget.is_zero()
        && matches!(current(ctx, host, at).await?, Ok(r) if r.state == RunState::Spawning)
    {
        tokio::time::sleep(step).await;
        *budget = budget.saturating_sub(step);
    }
    Ok(())
}

/// The host's op with the hub's run dir and launch (nothing a host sends picks a path) and
/// with its text and counts cleaned.
fn rebind(mut op: SpoolOp, run_dir: &str, launch: &str) -> SpoolOp {
    let short = |s: &mut String| *s = clean(s, STATUS_MAX, false);
    let line = |s: &mut String| *s = clean(s, TEXT_MAX, false);
    let text = |s: &mut String| *s = clean(s, TEXT_MAX, true);
    let (dir, id) = match &mut op {
        SpoolOp::Set(p) => {
            p.note.iter_mut().for_each(text);
            (&mut p.run_dir, &mut p.launch_id)
        }
        SpoolOp::Ask(p) => {
            text(&mut p.question);
            (&mut p.run_dir, &mut p.launch_id)
        }
        SpoolOp::Report(p) => (&mut p.run_dir, &mut p.launch_id),
        SpoolOp::Status(p) => {
            short(&mut p.state);
            p.kind.iter_mut().for_each(short);
            p.msg.iter_mut().for_each(line);
            (&mut p.run_dir, &mut p.launch_id)
        }
        SpoolOp::OpencodeEvent(p) => {
            match &mut p.action {
                OcAction::Usage(t) => *t = clamp(*t),
                OcAction::Status { state, kind, msg } => {
                    short(state);
                    kind.iter_mut().for_each(short);
                    msg.iter_mut().for_each(line);
                }
                OcAction::Beat
                | OcAction::PluginSeen
                | OcAction::InboxDelivered
                | OcAction::Ignore => {}
            }
            (&mut p.run_dir, &mut p.launch_id)
        }
    };
    *dir = run_dir.to_string();
    *id = launch.to_string();
    op
}

fn clamp(t: Tokens) -> Tokens {
    let c = |n: u64| n.min(TOKENS_MAX);
    Tokens {
        input: c(t.input),
        output: c(t.output),
        cache_read: c(t.cache_read),
        cache_write: c(t.cache_write),
    }
}

/// Host text made safe to store and show: no control characters (a multi-line field keeps
/// newline and tab), secrets redacted, at most `max` characters. Cleaned, never refused, so
/// bad text cannot wedge the host's outbox.
pub(crate) fn clean(s: &str, max: usize, multiline: bool) -> String {
    let plain: String = s
        .chars()
        .filter(|&c| !c.is_control() || (multiline && matches!(c, '\n' | '\t')))
        .collect();
    cut(&redact(&plain), max)
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && uuid::Uuid::parse_str(s).is_ok()
}

/// A host relaunched a worker on its own. It becomes the run's next launch only when it
/// replaces the current one; else it must be stopped. Every step is safe to repeat.
async fn adopt(
    ctx: &SpawnCtx,
    host: &str,
    at: &LaunchRef,
    replaces: &str,
    spawned: Spawned,
    ts_ms: i64,
    seen: bool,
) -> Result<Option<LaunchId>> {
    let Some(run) = find(ctx, at.run).await? else {
        return Ok(refused(host, at, Fence::Foreign));
    };
    if !bound_to(&run, host, at) {
        // the run has left this host: what it relaunched there must not stay
        let ours = ctx
            .store
            .list_launches(run.id)
            .await?
            .iter()
            .any(|l| l.id == replaces && l.host.as_deref() == Some(host));
        let why = if ours { Fence::Stale } else { Fence::Foreign };
        return Ok(refused(host, at, why));
    }
    if matches!(run.state, RunState::Closing | RunState::Closed)
        || uuid::Uuid::parse_str(&at.launch_id).is_err()
    {
        return Ok(refused(host, at, Fence::Stale));
    }
    // adopted before: its spawn facts must not undo what was said since
    if seen {
        return Ok(None);
    }
    if ctx
        .store
        .launch_run(&at.launch_id)
        .await?
        .is_some_and(|r| r != run.id)
    {
        // not to be stopped: the id names another run's worker
        tracing::warn!(host = ?host, run = run.id, launch = ?at.launch_id, "launch id of another run");
        return Ok(None);
    }
    let mut launches = ctx.store.list_launches(run.id).await?;
    // the host opened its own launch in place of the worker that the hub's unanswered relaunch
    // is to replace: that relaunch, of the same number or a higher one, can no longer open there
    let taken = current_launch(&launches)
        .filter(|l| {
            unanswered(l)
                && l.id != at.launch_id
                && l.n >= at.launch_n
                && kept_open(&launches, l).is_some_and(|k| k.id == replaces)
        })
        .map(|l| l.id.clone());
    if let Some(taken) = taken {
        ctx.store
            .end_launch(&taken, Verdict::Abandoned, None)
            .await?;
        // the caller's gate holds the run's lock
        crate::spawn::redeliver_inbox(Path::new(&run.run_dir))?;
        launches = ctx.store.list_launches(run.id).await?;
    }
    let Some(old) = launches.iter().find(|l| l.id == replaces) else {
        return Ok(refused(host, at, Fence::Stale));
    };
    if at.launch_n != old.n + 1 {
        tracing::warn!(host = ?host, run = run.id, n = at.launch_n, after = old.n, "wrong launch number");
        return Ok(refused(host, at, Fence::Stale));
    }
    match current_launch(&launches) {
        // adopted before; finish what a store error may have cut short
        Some(l) if l.id == at.launch_id && l.n == at.launch_n => {}
        Some(l) if l.id == replaces && launches.iter().all(|x| x.id != at.launch_id) => {
            let launch = NewLaunch {
                id: at.launch_id.clone(),
                run_id: run.id,
                account: checked(&spawned).account,
                runtime: old.runtime.clone().or_else(|| run.runtime.clone()),
                model: checked(&spawned).model,
                claude_home: None,
                host: Some(host.to_string()),
            };
            if run.kind == RunKind::Review && run.state != RunState::Closed {
                crate::review::name_adopted(&*ctx.store, &launches, old, &at.launch_id).await?;
            }
            ctx.store.insert_adopted_launch(launch, at.launch_n).await?;
        }
        _ => return Ok(refused(host, at, Fence::Stale)),
    }
    let recorded = crate::spawn::recorded_cause(ctx, run.id, Cause::Scheduler).await?;
    ctx.store.set_launch_cause(&at.launch_id, recorded).await?;
    // not only the one it replaces: when that one's answer was lost, the one before it is open too
    let unbooked = crate::spawn::unbooked_launches(ctx, run.id).await?;
    for l in &launches {
        if l.n < at.launch_n && unbooked.contains(&l.id) {
            crate::spawn::book_relaunched(ctx, &run, l).await?;
        }
    }
    let facts = checked(&spawned);
    if let Some(block) = &facts.block_id {
        ctx.store
            .set_launch_rex(&at.launch_id, facts.window_id.as_deref(), block)
            .await?;
    }
    update_placed(ctx, &run, host, ts_ms, |p| {
        p.host_cwd = facts.cwd.or_else(|| p.host_cwd.take());
        p.branch = facts.branch.or_else(|| p.branch.take());
        p.rex_session = facts.session;
        p.label = facts.label;
        p.program_status = None;
    })
    .await?;
    // the host replaced a launch whose reply never came: it took the text with it
    if old.block_id.is_none() {
        crate::spawn::carry_now(Path::new(&run.run_dir))?;
    }
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await?;
    ctx.store
        .meta_delete(&crate::liveness::spawn_recovery_key(run.id))
        .await?;
    ctx.store
        .meta_delete(&crate::spawn::from_review_key(run.id))
        .await?;
    if run.kind == RunKind::Review {
        crate::review::adopted(ctx, &run, &at.launch_id).await?;
    }
    let state = ctx.store.get_run(run.id).await?.state;
    if state == RunState::Failed {
        ctx.store
            .transition(run.id, RunState::Spawning, Cause::Relaunch, None)
            .await?;
    }
    if matches!(state, RunState::Failed | RunState::Spawning) {
        ctx.store
            .transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await?;
    }
    settle_kept(ctx, run.id);
    // the caller holds the run's lock, which this takes itself
    let (ctx, host, at) = (ctx.clone(), host.to_owned(), at.clone());
    tokio::spawn(async move {
        if let Err(e) = crate::spawn::send_waiting(&ctx, &host, &at).await {
            tracing::warn!(run = at.run, error = %e, "waiting text not sent");
        }
    });
    Ok(None)
}

/// What a host said about a launch it opened, each kept only if it has the right shape. The
/// spawn reply and an adoption share it.
pub(crate) struct Checked {
    pub cwd: Option<String>,
    pub branch: Option<String>,
    pub session: Option<String>,
    pub window_id: Option<String>,
    pub block_id: Option<String>,
    pub label: Option<String>,
    pub account: Option<String>,
    pub model: Option<String>,
}

pub(crate) fn checked(s: &Spawned) -> Checked {
    Checked {
        cwd: field(Some(&s.cwd)),
        branch: field(s.branch.as_deref()).filter(|b| is_branch(b)),
        session: field(Some(&s.session)),
        window_id: field(Some(&s.window_id)),
        block_id: field(s.block_id.as_deref()),
        label: field(Some(&s.label)),
        account: field(s.account.as_deref()),
        model: field(s.model.as_deref()),
    }
}

/// Change the run's host facts. `updated_at` is the host's time of the news, for display only.
async fn update_placed(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    ts_ms: i64,
    change: impl FnOnce(&mut PlacedRow),
) -> Result<()> {
    // facts of a host the run has left are dropped
    let mut row = ctx
        .store
        .placed(run.id)
        .await?
        .filter(|p| p.host == host)
        .unwrap_or_else(|| PlacedRow {
            run_id: run.id,
            host: host.to_string(),
            repo: None,
            branch: None,
            head_sha: None,
            host_cwd: None,
            rex_session: None,
            label: None,
            program_status: None,
            updated_at: 0,
        });
    change(&mut row);
    row.updated_at = ts_ms.div_euclid(1000);
    ctx.store.upsert_placed(&row).await
}

/// Keep the git facts that have the right shape: later tasks hand them to git and the forge.
async fn store_git(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    ts_ms: i64,
    git: GitFacts,
) -> Result<()> {
    let repo = field(git.repo.as_deref()).filter(|r| is_repo(r));
    let branch = field(git.branch.as_deref()).filter(|b| is_branch(b));
    let head = field(git.head.as_deref()).filter(|h| is_sha(h));
    update_placed(ctx, run, host, ts_ms, |p| {
        p.repo = repo.or_else(|| p.repo.take());
        p.branch = branch.or_else(|| p.branch.take());
        p.head_sha = head.or_else(|| p.head_sha.take());
    })
    .await
}

/// A host string worth storing: not empty, short and on one line.
fn field(s: Option<&str>) -> Option<String> {
    s.filter(|s| !s.is_empty() && s.len() <= FIELD_MAX && !s.chars().any(char::is_control))
        .map(str::to_string)
}

fn is_branch(s: &str) -> bool {
    !s.starts_with('-') && !s.contains("..") && !s.contains(char::is_whitespace)
}

pub(crate) fn is_sha(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A NEEDS_OWNER reason is a key (notification slot, review item), not free text. It is never
/// a path, so `/` is fine: `program_error/<launch id>` keeps one slot per launch.
fn reason_of(s: &str) -> &str {
    let ok = !s.is_empty()
        && s.len() <= STATUS_MAX
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-/".contains(&b));
    if ok { s } else { "host" }
}

fn cut(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// Store a host's report.md in the hub's run_dir. A report that is not current or is above
/// [`REPORT_MAX`] is dropped, and still acked. The error goes to the host, so it says nothing
/// about the hub; the detail is logged here.
pub async fn apply_report(ctx: &SpawnCtx, host: &str, p: ReportParams) -> Result<()> {
    let run = p.at.run;
    write_report(ctx, host, p).await.map_err(|e| {
        tracing::warn!(host = ?host, run, error = %e, "report not stored");
        Error::Other("report not stored".into())
    })
}

async fn write_report(ctx: &SpawnCtx, host: &str, p: ReportParams) -> Result<()> {
    let _one = APPLYING.lock_for(p.at.run).lock_owned().await;
    let _held = hold(ctx, Some(ctx), p.at.run).await?;
    let run = match current(ctx, host, &p.at).await? {
        Ok(run) => run,
        Err(why) => {
            refused(host, &p.at, why);
            return Ok(());
        }
    };
    if p.text.len() > REPORT_MAX {
        tracing::warn!(host = ?host, run = run.id, bytes = p.text.len(), "report too large, refused");
        return Ok(());
    }
    if !is_uuid(&p.uuid) {
        tracing::warn!(host = ?host, run = run.id, len = p.uuid.len(), "report with a bad uuid");
        return Ok(());
    }
    // a late handler of an old link must not put an older report back
    let mark = format!("link_applied/{}", p.uuid);
    if ctx.store.meta_get(&mark).await?.is_some() {
        return Ok(());
    }
    let path = Path::new(&run.run_dir).join("report.md");
    crate::worker::atomic_write(&path, clean(&p.text, REPORT_MAX, true).as_bytes())?;
    let now = ctx.clock.now().as_millisecond();
    ctx.store.meta_set(&mark, &now.to_string()).await
}
