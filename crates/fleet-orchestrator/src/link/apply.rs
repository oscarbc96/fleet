//! Applies worker host signals on the hub.
//!
//! The host is trusted only for what happened on it: every signal is fenced against the run's
//! host and latest launch, paths come from the hub's own run row, and strings are checked
//! before they reach the store. A refused or stale signal is logged and acked, so it cannot
//! wedge the host's outbox; a store error is not acked and stops the batch.

use std::path::Path;
use std::sync::LazyLock;

use crate::events::raise_needs_owner;
use crate::link::wire::{
    GitFacts, LaunchRef, ReportParams, SignalBody, SignalEnvelope, SignalReply, Spawned,
};
use crate::redact::redact;
use crate::spawn::{RunLocks, SpawnCtx};
use crate::spool::{ApplyGate, SetHook, SpoolOp, apply_op_ordered};
use crate::state::{Cause, RunState};
use crate::store::{
    ApplyResult, LaunchId, LaunchRow, NewLaunch, PlacedRow, RunId, RunRow, Verdict,
};
use crate::{Error, Result};

/// Largest report.md the hub stores; a host caps its own below this.
pub const REPORT_MAX: usize = 256 * 1024;
/// Longest name, path or branch taken from a host.
const FIELD_MAX: usize = 1024;
/// Longest program status and NEEDS_OWNER text taken from a host.
const STATUS_MAX: usize = 64;
const TEXT_MAX: usize = 2000;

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

/// The run, or `None` when the hub has no such run.
async fn find(ctx: &SpawnCtx, run: RunId) -> Result<Option<RunRow>> {
    match ctx.store.get_run(run).await {
        Ok(r) => Ok(Some(r)),
        Err(Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The run when the launch is current; else where it stands.
async fn current(
    ctx: &SpawnCtx,
    host: &str,
    at: &LaunchRef,
) -> Result<std::result::Result<RunRow, Fence>> {
    let Some(run) = find(ctx, at.run).await? else {
        return Ok(Err(Fence::Foreign));
    };
    let latest = ctx.store.latest_launch(run.id).await?;
    Ok(match fence(&run, latest.as_ref(), host, at) {
        Fence::Current => Ok(run),
        other => Err(other),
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
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
    Ok(match (gate, find(ctx, run).await?) {
        (Some(g), Some(r)) => g.enter(&r.run_dir).await,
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
    for envelope in signals {
        let uuid = envelope.uuid.clone();
        match apply_one(ctx, hook, gate, host, envelope).await {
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

/// One signal; the launch the host must stop, if any.
async fn apply_one(
    ctx: &SpawnCtx,
    hook: Option<&dyn SetHook>,
    gate: Option<&dyn ApplyGate>,
    host: &str,
    envelope: SignalEnvelope,
) -> Result<Option<LaunchId>> {
    let (at, ts_ms) = (envelope.at.clone(), envelope.ts_ms);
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
    let _one = APPLYING.lock_for(at.run).lock_owned().await;
    // set once the signal's effects are in, so a replay cannot roll the run's host facts back
    let mark = format!("link_applied/{uuid}");
    let seen = ctx.store.meta_get(&mark).await?.is_some();
    match signal.body {
        SignalBody::Spool { op, git } => {
            let run = match current(ctx, host, &at).await? {
                Ok(run) => run,
                Err(why) => return Ok(refused(host, &at, why)),
            };
            // before the op: the review flow it starts reads the head from here
            if let Some(git) = git.filter(|_| !seen) {
                store_git(ctx, &run, host, ts_ms, git).await?;
            }
            let op = rebind(op, &run.run_dir, &at.launch_id);
            if let ApplyResult::Refused(why) =
                apply_op_ordered(&*ctx.store, &uuid, op, hook, gate).await?
            {
                tracing::warn!(host = ?host, run = run.id, why = ?why, "signal refused");
            }
            ctx.store.meta_set(&mark, &ts_ms.to_string()).await?;
            Ok(None)
        }
        SignalBody::Launched { replaces, spawned } => {
            let _held = hold(ctx, gate, at.run).await?;
            adopt(ctx, host, &at, &replaces, spawned, ts_ms).await
        }
        body => {
            let _held = hold(ctx, gate, at.run).await?;
            let run = match current(ctx, host, &at).await? {
                Ok(run) => run,
                Err(why) => return Ok(refused(host, &at, why)),
            };
            if seen {
                return Ok(None);
            }
            match body {
                SignalBody::Exited { tokens: Some(t) } => {
                    // a sum must not count twice, even if the mark below is lost
                    ctx.store
                        .add_launch_tokens_once(&uuid, &at.launch_id, t)
                        .await?;
                }
                SignalBody::Program { status } => {
                    let status = cut(&redact(&status), STATUS_MAX);
                    update_placed(ctx, &run, host, ts_ms, |p| p.program_status = Some(status))
                        .await?;
                }
                SignalBody::NeedsOwner { reason, text } => {
                    let text = cut(&redact(&text), TEXT_MAX);
                    raise_needs_owner(
                        &ctx.hub,
                        ctx.notifier.as_ref(),
                        &run,
                        reason_of(&reason),
                        &text,
                    )
                    .await?;
                }
                SignalBody::Exited { tokens: None }
                | SignalBody::Spool { .. }
                | SignalBody::Launched { .. } => {}
            }
            ctx.store.meta_set(&mark, &ts_ms.to_string()).await?;
            Ok(None)
        }
    }
}

/// The host's op with the hub's run dir and launch: nothing a host sends picks a path.
fn rebind(mut op: SpoolOp, run_dir: &str, launch: &str) -> SpoolOp {
    let (dir, id) = match &mut op {
        SpoolOp::Set(p) => (&mut p.run_dir, &mut p.launch_id),
        SpoolOp::Ask(p) => (&mut p.run_dir, &mut p.launch_id),
        SpoolOp::Report(p) => (&mut p.run_dir, &mut p.launch_id),
        SpoolOp::Status(p) => (&mut p.run_dir, &mut p.launch_id),
        SpoolOp::OpencodeEvent(p) => (&mut p.run_dir, &mut p.launch_id),
    };
    *dir = run_dir.to_string();
    *id = launch.to_string();
    op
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
) -> Result<Option<LaunchId>> {
    let Some(run) = find(ctx, at.run).await?.filter(|r| bound_to(r, host, at)) else {
        return Ok(refused(host, at, Fence::Foreign));
    };
    if matches!(run.state, RunState::Closing | RunState::Closed)
        || uuid::Uuid::parse_str(&at.launch_id).is_err()
    {
        return Ok(refused(host, at, Fence::Stale));
    }
    let launches = ctx.store.list_launches(run.id).await?;
    let Some(old) = launches.iter().find(|l| l.id == replaces) else {
        return Ok(refused(host, at, Fence::Stale));
    };
    let latest = ctx.store.latest_launch(run.id).await?;
    match latest {
        // adopted before; finish what a store error may have cut short
        Some(l) if l.id == at.launch_id && l.n == old.n + 1 => {}
        Some(l) if l.id == replaces && launches.iter().all(|x| x.id != at.launch_id) => {
            ctx.store
                .insert_launch(NewLaunch {
                    id: at.launch_id.clone(),
                    run_id: run.id,
                    account: field(spawned.account.as_deref()),
                    runtime: old.runtime.clone().or_else(|| run.runtime.clone()),
                    model: field(spawned.model.as_deref()),
                    claude_home: None,
                })
                .await?;
        }
        _ => return Ok(refused(host, at, Fence::Stale)),
    }
    ctx.store
        .set_launch_cause(&at.launch_id, Cause::Scheduler.as_str())
        .await?;
    if old.ended_at.is_none() {
        ctx.store
            .end_launch(&old.id, Verdict::Relaunched, old.tokens)
            .await?;
    }
    if let Some(block) = field(spawned.block_id.as_deref()) {
        let window = field(Some(&spawned.window_id));
        ctx.store
            .set_launch_rex(&at.launch_id, window.as_deref(), &block)
            .await?;
    }
    update_placed(ctx, &run, host, ts_ms, |p| {
        p.host_cwd = field(Some(&spawned.cwd));
        p.branch = field(spawned.branch.as_deref()).or_else(|| p.branch.take());
        p.rex_session = field(Some(&spawned.session));
        p.label = field(Some(&spawned.label));
        p.program_status = None;
    })
    .await?;
    Ok(None)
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

fn is_repo(s: &str) -> bool {
    let part = |p: &str| {
        !p.is_empty()
            && !p.starts_with(['.', '-'])
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    };
    s.split_once('/').is_some_and(|(o, n)| part(o) && part(n))
}

fn is_branch(s: &str) -> bool {
    !s.starts_with('-') && !s.contains("..") && !s.contains(char::is_whitespace)
}

fn is_sha(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A NEEDS_OWNER reason is a key (notification slot, review item), not free text.
fn reason_of(s: &str) -> &str {
    let ok = !s.is_empty()
        && s.len() <= STATUS_MAX
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b));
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
    let path = Path::new(&run.run_dir).join("report.md");
    crate::worker::atomic_write(&path, redact(&p.text).as_bytes())
}
