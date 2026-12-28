//! Operator commands on runs: get, ls, say, peek, stop, relaunch, close. Each takes the spawn
//! context (store, terminal, hub, notifier, clock, paths) and a `RunRef`; fleetd's handlers and
//! the tests call them directly.

use std::io::Write;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::accounts::Pick;
use crate::events::{EventKind, clear_needs_owner, raise_needs_owner};
use crate::link::HostLink;
use crate::link::exec::STALE;
use crate::link::wire::{HostCall, HostReply, LaunchRef};
use crate::park;
use crate::paths::RunKind;
use crate::protocol::{ListParams, RelaunchParams, RunRef, RunView, SpawnOverrides};
use crate::queue::SlotGate;
use crate::redact::redact;
use crate::review;
use crate::rex::{ProcState, ProgStatus, ProgramStatus, RexError};
use crate::spawn::{self, Claimed, Mode, SpawnCtx, TrustTask};
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, Outcome, RunFilter, RunId, RunParams, RunRow, Tokens, Verdict};
use crate::tracker::TicketState;
use crate::{Error, Result};

mod relocate;
pub(crate) use relocate::may_run_here;
pub use relocate::repair_moves;

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn io(path: &Path, e: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source: e,
    }
}

fn rex(e: RexError) -> Error {
    Error::Terminal(e.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SayOutcome {
    /// Typed into the worker's prompt.
    Typed,
    /// Busy worker: saved to `inbox.md`.
    Inboxed,
    /// The run has not started: saved to `inbox.md`, read at start.
    QueuedInbox,
    /// The worker was dead: saved to `inbox.md` and the run relaunched.
    InboxedRelaunched,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SayResult {
    pub outcome: SayOutcome,
    /// The line the CLI prints.
    pub message: String,
}

fn closed(ticket: &str) -> Error {
    err(format!("{ticket} is closed"))
}

pub async fn find(ctx: &SpawnCtx, r: &RunRef) -> Result<RunRow> {
    ctx.store
        .find_run(&r.project, &r.ticket, r.kind)
        .await?
        .ok_or_else(|| Error::NotFound(format!("no run {}", r.ticket)))
}

pub async fn get(ctx: &SpawnCtx, r: &RunRef) -> Result<RunView> {
    let run = find(ctx, r).await?;
    let review_auto = (ctx.cfg_for)(&run.project).review.auto;
    Ok(RunView {
        review_auto,
        ..park::view(&*ctx.store, run).await?
    })
}

/// Runs with their latest launch, open ones only unless `all`.
pub async fn ls(ctx: &SpawnCtx, p: &ListParams) -> Result<Vec<RunView>> {
    let runs = ctx
        .store
        .list_runs(RunFilter {
            project: p.project.clone(),
            open_only: !p.all,
            ..Default::default()
        })
        .await?;
    let mut out = Vec::with_capacity(runs.len());
    // one config load per project, not per run
    let mut auto: std::collections::HashMap<String, bool> = Default::default();
    for r in runs {
        let review_auto = *auto
            .entry(r.project.clone())
            .or_insert_with(|| (ctx.cfg_for)(&r.project).review.auto);
        out.push(RunView {
            review_auto,
            ..park::view(&*ctx.store, r).await?
        });
    }
    Ok(out)
}

/// Seconds as `45s`, `12m`, `3h`, `2d`.
pub fn age(secs: i64) -> String {
    let s = secs.max(0);
    match s {
        0..=59 => format!("{s}s"),
        60..=3599 => format!("{}m", s / 60),
        3600..=86399 => format!("{}h", s / 3600),
        _ => format!("{}d", s / 86400),
    }
}

/// Text of `fleet ls`: per project, `ticket kind-attempt state runtime/persona[*]/model exec age reason`.
/// `*` marks a light run; the exec column carries the `ci` tag. `now` is epoch seconds.
/// A project with a run of a named manager has a manager column after the ticket (`-`: none).
pub fn format_ls(views: &[RunView], now: i64) -> String {
    let mut out = String::new();
    let mut projects: Vec<&str> = views.iter().map(|v| v.project.as_str()).collect();
    projects.sort();
    projects.dedup();
    for p in projects {
        out.push_str(&format!("{p}\n"));
        let named = views.iter().any(|v| v.project == p && v.manager.is_some());
        for v in views.iter().filter(|v| v.project == p) {
            let worker = format!(
                "{}/{}{}/{}",
                if v.runtime.is_empty() {
                    "-"
                } else {
                    &v.runtime
                },
                v.persona.as_deref().unwrap_or("-"),
                if v.exec == "light" { "*" } else { "" },
                v.model.as_deref().unwrap_or("-"),
            );
            let waiting = v
                .waiting_reason
                .as_deref()
                .or(v.question.as_deref())
                .unwrap_or("");
            let waiting = if v.stalled {
                format!("stalled {waiting}")
            } else if v.parked {
                format!("parked {waiting}")
            } else {
                waiting.to_owned()
            };
            let manager = if named {
                format!("{:<10} ", v.manager.as_deref().unwrap_or("-"))
            } else {
                String::new()
            };
            let line = format!(
                "  {:<12} {manager}{:<9} {:<9} {:<34} {:<10} {:<5} {}",
                v.ticket,
                format!("{}-{}", v.kind.as_str(), v.attempt),
                v.state.as_str(),
                worker,
                v.exec_tag(),
                age(now - v.updated_at),
                waiting
            );
            out.push_str(line.trim_end());
            out.push('\n');
        }
    }
    out
}

fn stamp(ctx: &SpawnCtx) -> String {
    ctx.clock
        .now()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%F %T")
        .to_string()
}

pub(crate) fn append(path: &Path, text: &str) -> Result<()> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| io(path, e))?;
    f.write_all(text.as_bytes()).map_err(|e| io(path, e))
}

pub(crate) fn entry(ctx: &SpawnCtx, text: &str) -> String {
    format!("\n## {} manager\n{text}\n", stamp(ctx))
}

/// Rex session and latest launch of a run.
pub(crate) async fn target(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<(String, LaunchRow)>> {
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    Ok(latest(ctx, run)
        .await?
        .filter(|l| l.on_hub() && l.block_id.is_some())
        .map(|l| (session, l)))
}

/// The worker host that calls for `run` go to; `None` is the hub.
pub(crate) fn routed(run: &RunRow) -> Option<&str> {
    run.host.as_deref()
}

fn link(ctx: &SpawnCtx, run: &RunRow, host: &str) -> Result<Arc<dyn HostLink>> {
    ctx.link.get().cloned().ok_or_else(|| {
        err(format!(
            "run {} is placed on {host}, but this machine has no link to worker hosts",
            run.id
        ))
    })
}

/// An away host is named the same way whatever cut the link; every other error is as it came.
fn host_error(host: &str, e: Error) -> Error {
    match e {
        Error::HostAway(_) => Error::HostAway(spawn::away_text(host, &e)),
        e => e,
    }
}

async fn ready(ctx: &SpawnCtx, run: &RunRow, host: &str) -> Result<()> {
    link(ctx, run, host)?
        .ready(host)
        .await
        .map_err(|e| host_error(host, e))
}

async fn host_call(ctx: &SpawnCtx, run: &RunRow, host: &str, call: HostCall) -> Result<HostReply> {
    link(ctx, run, host)?
        .call(host, call)
        .await
        .map_err(|e| host_error(host, e))
}

fn launch_ref(run: &RunRow, l: &LaunchRow) -> LaunchRef {
    LaunchRef {
        run: run.id,
        launch_id: l.id.clone(),
        launch_n: l.n,
    }
}

/// The reply of a kind the link never gives for this call: the work may be done.
fn unreadable(host: &str) -> Error {
    Error::HostUnclear(format!("host {host} sent a reply the hub cannot read"))
}

/// The run's latest launch, but for one its host refused and never opened.
async fn latest(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<LaunchRow>> {
    let launches = ctx.store.list_launches(run.id).await?;
    Ok(crate::link::apply::current_launch(&launches).cloned())
}

/// The tab on a worker host that may still hold a worker, whatever the run's state.
async fn open_host_tab(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<(String, LaunchRow)>> {
    Ok(host_tab(ctx, run)
        .await?
        .filter(|(_, l)| l.ended_at.is_none()))
}

/// The launch of a placed run that has a tab on its host, ended or not.
async fn host_tab(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<(String, LaunchRow)>> {
    Ok(tab_of(&ctx.store.list_launches(run.id).await?))
}

fn tab_of(launches: &[LaunchRow]) -> Option<(String, LaunchRow)> {
    crate::link::apply::current_launch(launches)
        .filter(|l| l.block_id.is_some())
        .and_then(|l| l.host.clone().map(|h| (h, l.clone())))
}

/// Launches of worker hosts that are still open, with their host.
async fn open_on_hosts(ctx: &SpawnCtx, run: &RunRow) -> Result<Vec<(String, LaunchRow)>> {
    Ok(ctx
        .store
        .list_launches(run.id)
        .await?
        .into_iter()
        .filter(|l| l.ended_at.is_none())
        .filter_map(|l| l.host.clone().map(|h| (h, l)))
        .collect())
}

/// `host.stop` for one launch; the tokens the host counted.
async fn host_stop(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    launch: &LaunchRow,
    close: Option<Verdict>,
    note: Option<&str>,
) -> Result<Option<Tokens>> {
    let call = HostCall::Stop {
        at: launch_ref(run, launch),
        close,
        note: note.map(str::to_owned),
    };
    match host_call(ctx, run, host, call).await? {
        HostReply::Stopped { tokens } => Ok(tokens),
        _ => Err(unreadable(host)),
    }
}

/// An open launch with no tab on record and no call of this process waiting for its host: the
/// reply was unclear, or a restart lost it. Its host may have opened a worker.
pub(crate) fn is_unclear(ctx: &SpawnCtx, l: &LaunchRow) -> bool {
    l.block_id.is_none() && !ctx.run_locks.call_open(&l.id)
}

/// A stop the hub still owes a worker host, kept in the store. It is cleared only when
/// - the host confirms it,
/// - the launch was never sent, or its run went on because the close failed, or
/// - the host calls the launch stale while no newer launch of the run there is in its call or
///   owed a stop itself. A host says stale once a newer launch opened, and that one closed the
///   tabs before it; one still undecided is waited for all the same, and whatever its reply is,
///   the older stops are sent again after it ([`settle_older`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwedStop {
    pub run: i64,
    pub host: String,
    pub launch: String,
    pub n: u32,
    pub close: Verdict,
}

const OWED: &str = "stop_owed:";

fn owed_key(launch: &str) -> String {
    format!("{OWED}{launch}")
}

impl OwedStop {
    pub(crate) fn new(host: &str, at: &LaunchRef, close: Verdict) -> OwedStop {
        OwedStop {
            run: at.run,
            host: host.to_owned(),
            launch: at.launch_id.clone(),
            n: at.launch_n,
            close,
        }
    }

    fn at(&self) -> LaunchRef {
        LaunchRef {
            run: self.run,
            launch_id: self.launch.clone(),
            launch_n: self.n,
        }
    }
}

pub(crate) async fn owe_stop(ctx: &SpawnCtx, owed: &OwedStop) -> Result<()> {
    let value = serde_json::to_string(owed).map_err(|e| Error::Other(e.to_string()))?;
    ctx.store.meta_set(&owed_key(&owed.launch), &value).await
}

/// Newest launch first: an older one is only stale once the newer one is confirmed.
pub(crate) async fn all_owed(ctx: &SpawnCtx) -> Result<Vec<OwedStop>> {
    let rows = ctx.store.meta_prefix(OWED).await?;
    let mut owed: Vec<OwedStop> = rows
        .into_iter()
        .filter_map(|(k, v)| {
            serde_json::from_str(&v)
                .inspect_err(|e| tracing::warn!(key = %k, error = %e, "owed stop unreadable"))
                .ok()
        })
        .collect();
    owed.sort_by_key(|o| std::cmp::Reverse(o.n));
    Ok(owed)
}

/// The stops still owed to `host`.
pub async fn owed_stops(ctx: &SpawnCtx, host: &str) -> Result<Vec<OwedStop>> {
    let mut owed = all_owed(ctx).await?;
    owed.retain(|o| o.host == host);
    Ok(owed)
}

/// The launch is confirmed stopped, or never reached its host.
pub async fn clear_owed_stop(ctx: &SpawnCtx, launch: &str) -> Result<()> {
    ctx.store.meta_delete(&owed_key(launch)).await
}

/// How a `host.stop` that failed counts.
enum Failed {
    /// The host has nothing to stop.
    Stale,
    /// Stale next to a newer launch whose call is still open: asked again once that call has
    /// its reply.
    Later,
    /// Not confirmed, and what to tell.
    Lost(String),
}

/// A stale answer is final only when every newer launch on the host is decided: [`OwedStop`].
async fn judge(ctx: &SpawnCtx, owed: &OwedStop, e: &Error) -> Failed {
    let (host, head) = (
        &owed.host,
        format!("launch {} not confirmed stopped", owed.n),
    );
    if matches!(e, Error::HostRefused(why) if why.ends_with(STALE))
        && let Ok(launches) = ctx.store.list_launches(owed.run).await
    {
        let in_call = |l: &LaunchRow| {
            l.n > owed.n && l.host.as_ref() == Some(host) && ctx.run_locks.call_open(&l.id)
        };
        if launches.iter().any(in_call) {
            return Failed::Later;
        }
        // read after the calls: a reply records its stop before its call counts as over
        let Ok(all) = all_owed(ctx).await else {
            return Failed::Lost(format!(
                "host {host}: {head}, the owed stops cannot be read"
            ));
        };
        let newer = |o: &OwedStop| o.run == owed.run && o.host == *host && o.n > owed.n;
        if !all.iter().any(newer) {
            return Failed::Stale;
        }
    }
    Failed::Lost(match e {
        Error::HostAway(why) => {
            format!("{why}: {head}, tokens not booked, it stops the worker when it is back")
        }
        e => format!("host {host}: {head}, {e}"),
    })
}

/// Send an owed stop and keep the tokens the host counted. It is cleared when it is confirmed;
/// otherwise what to tell.
pub(crate) async fn settle_owed(
    ctx: &SpawnCtx,
    run: &RunRow,
    owed: &OwedStop,
    note: Option<&str>,
) -> Option<String> {
    let call = HostCall::Stop {
        at: owed.at(),
        close: Some(owed.close),
        note: note.map(str::to_owned),
    };
    let e = match host_call(ctx, run, &owed.host, call).await {
        Ok(HostReply::Stopped { tokens }) => {
            if let Some(t) = tokens
                && let Err(e) = ctx.store.raise_launch_tokens(&owed.launch, t).await
            {
                tracing::warn!(ticket = %run.ticket, error = %e, "tokens not booked");
            }
            None
        }
        Ok(_) => Some(unreadable(&owed.host)),
        Err(e) => Some(e),
    };
    if let Some(e) = e {
        tracing::warn!(ticket = %run.ticket, host = %owed.host, error = %e, "the host did not stop the launch");
        match judge(ctx, owed, &e).await {
            Failed::Stale => {}
            Failed::Later => return None,
            Failed::Lost(why) => return Some(why),
        }
    }
    if let Err(e) = clear_owed_stop(ctx, &owed.launch).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "owed stop not cleared");
    }
    let key = confirmed_key(&owed.launch);
    if let Err(e) = ctx.store.notify_once(run.id, &key).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "confirmed stop not recorded");
    }
    None
}

/// The `notified` slot of a launch whose host has nothing left to stop.
fn confirmed_key(launch: &str) -> String {
    format!("stop_confirmed:{launch}")
}

/// A close that died before the run was closed leaves a run that waits for workers that are
/// stopped by now: nothing else ends it, so the owner is told.
async fn tell_interrupted_close(ctx: &SpawnCtx, id: i64) -> Result<()> {
    let lock = ctx.run_locks.lock_for(id);
    let _guard = lock.lock().await;
    let run = ctx.store.get_run(id).await?;
    if !matches!(
        run.state,
        RunState::Queued | RunState::Spawning | RunState::Closing
    ) {
        return Ok(());
    }
    let mut stopped = false;
    for l in ctx.store.list_launches(id).await? {
        if l.ended_at.is_some() {
            continue;
        }
        if !ctx.store.was_notified(id, &confirmed_key(&l.id)).await? {
            return Ok(());
        }
        stopped = true;
    }
    if !stopped {
        return Ok(());
    }
    let text = format!(
        "{}: the worker is stopped but the close was interrupted, close it again",
        run.ticket
    );
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        &run,
        "close_interrupted",
        &text,
    )
    .await
}

/// The `notified` slot that keeps the owner from hearing of one launch at every start.
pub(crate) fn told_key(launch: &str) -> String {
    format!("stop_unconfirmed:{launch}")
}

/// [`settle_owed`], and a stop that is not confirmed goes on the launch's outcome and, once per
/// launch, to the owner.
pub(crate) async fn settle_and_tell(ctx: &SpawnCtx, run: &RunRow, owed: &OwedStop) {
    let Some(why) = settle_owed(ctx, run, owed, None).await else {
        return;
    };
    if let Err(e) = ctx.store.append_outcome_note(&owed.launch, &why).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "outcome note not written");
    }
    let told = ctx
        .store
        .was_notified(run.id, &told_key(&owed.launch))
        .await;
    if !told.unwrap_or(false) {
        tell_owner(ctx, run, &why, &[&owed.launch]).await;
    }
}

/// Send the owed stops of the run's launches on `host` before launch `n`: a stale answer to them
/// while the call of launch `n` was open left them owed.
pub(crate) async fn settle_older(ctx: &SpawnCtx, run: &RunRow, host: &str, n: u32) {
    let owed = match owed_stops(ctx, host).await {
        Ok(owed) => owed,
        Err(e) => {
            tracing::warn!(ticket = %run.ticket, error = %e, "owed stops not read");
            return;
        }
    };
    for o in owed {
        if o.run == run.id && o.n < n && !ctx.run_locks.call_open(&o.launch) {
            settle_and_tell(ctx, run, &o).await;
        }
    }
}

/// At startup, send what a fleetd before this one still owed. Hosts connect after the start:
/// each gets until `wait` has passed. One stop that cannot be sent never holds the others.
pub async fn send_owed_stops(ctx: &SpawnCtx, wait: std::time::Duration) -> Result<()> {
    let until = tokio::time::Instant::now() + wait;
    for o in all_owed(ctx).await? {
        while tokio::time::Instant::now() < until
            && let Some(link) = ctx.link.get()
            && link.ready(&o.host).await.is_err()
        {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        send_owed(ctx, &o).await;
    }
    Ok(())
}

/// The stops owed to a host that has just connected.
pub(crate) async fn settle_host_owed(ctx: &SpawnCtx, host: &str) {
    match owed_stops(ctx, host).await {
        Ok(owed) => {
            for o in owed {
                send_owed(ctx, &o).await;
            }
        }
        Err(e) => tracing::warn!(host, error = %e, "owed stops not read"),
    }
}

/// Send one owed stop, unless its launch is in its call or someone else settled it.
async fn send_owed(ctx: &SpawnCtx, o: &OwedStop) {
    if ctx.run_locks.call_open(&o.launch) {
        return;
    }
    // settled by someone else during the wait
    match ctx.store.meta_get(&owed_key(&o.launch)).await {
        Ok(Some(_)) => {}
        Ok(None) => return,
        Err(e) => {
            tracing::warn!(run = o.run, launch = %o.launch, error = %e, "owed stop not read");
            return;
        }
    }
    match ctx.store.get_run(o.run).await {
        Ok(run) => {
            settle_and_tell(ctx, &run, o).await;
            if let Err(e) = tell_interrupted_close(ctx, run.id).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "interrupted close not told");
            }
        }
        Err(e) => {
            tracing::warn!(run = o.run, launch = %o.launch, error = %e, "owed stop not sent");
        }
    }
}

/// Raise `stop_unconfirmed` for these launches.
pub(crate) async fn tell_owner(ctx: &SpawnCtx, run: &RunRow, text: &str, launches: &[&str]) {
    let notifier = ctx.notifier.as_ref();
    if let Err(e) = raise_needs_owner(&ctx.hub, notifier, run, "stop_unconfirmed", text).await {
        tracing::warn!(ticket = %run.ticket, error = %e, %text, "the owner was not told");
        return;
    }
    for l in launches {
        if let Err(e) = ctx.store.notify_once(run.id, &told_key(l)).await {
            tracing::warn!(ticket = %run.ticket, error = %e, "told launch not recorded");
        }
    }
}

/// Is the launch's process running? A missing block or an exited process is dead; an
/// unreachable Rex is an error (never read as dead, so nothing is relaunched on a guess).
pub(crate) async fn alive(ctx: &SpawnCtx, session: &str, block: &str) -> Result<bool> {
    match ctx.term.process(session, block).await {
        Ok(ProcState::Running { .. }) => Ok(true),
        Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. }) => Ok(false),
        Err(e) => Err(rex(e)),
    }
}

/// Port of bash `last_line`, minus its prompt skip: blank lines, borders and Claude's footer
/// (bypass permissions, shift+tab, /goal active, update notice) are not the prompt row.
fn prompt_row(screen: &str) -> Option<String> {
    screen
        .lines()
        .map(|l| l.replace('\u{a0}', " ").trim().to_owned())
        .rfind(|l| {
            !(l.is_empty()
                || l.starts_with(['\u{2500}', '\u{2501}'])
                || l.contains("bypass permissions")
                || l.contains("shift+tab")
                || l.contains("/goal active")
                || l.contains("Update available"))
        })
}

pub(crate) fn prompt_is_empty(screen: &str) -> bool {
    prompt_row(screen).is_some_and(|l| l == "\u{276f}" || l == ">")
}

/// Is Claude at an empty prompt with no draft set aside (ctrl+s)? "draft stashed" comes first in
/// the notice line on top of the input box. That line stands at the right and is cut on the left
/// when it is too long, down to an indent of 2, or 3 when the cut meets a space: one that starts
/// there may have lost the notice. Under 40 columns the line is cut in other ways, so there the
/// answer is no.
pub(crate) fn no_draft(screen: &str) -> bool {
    const CUT_INDENT: usize = 3;
    let lines: Vec<&str> = screen.lines().map(str::trim_end).collect();
    let Some(bottom) = lines.iter().rposition(|l| l.starts_with('\u{2500}')) else {
        return false;
    };
    // the box of an empty prompt: notice line, border (it may hold the session name), prompt, border
    let Some([notices, top, _prompt]) = bottom.checked_sub(3).map(|n| &lines[n..bottom]) else {
        return false;
    };
    let indent = notices.chars().take_while(|c| c.is_whitespace()).count();
    prompt_is_empty(screen)
        && !screen.contains("draft stashed")
        && lines[bottom].chars().count() >= 40
        && top.ends_with('\u{2500}')
        && (notices.is_empty() || indent > CUT_INDENT)
}

/// The prompt row has text after its marker. A plain capture cannot tell a grey suggestion
/// from a draft, so it is never typed over.
pub(crate) fn prompt_holds_text(screen: &str) -> bool {
    !prompt_is_empty(screen) && prompt_row(screen).is_some_and(|l| l.starts_with(['\u{276f}', '>']))
}

/// Is the input box itself empty, with no draft set aside? [`no_draft`] without the footer under
/// the box, which lists background work in ways it does not know.
fn box_is_empty(screen: &str) -> bool {
    let lines: Vec<&str> = screen.lines().collect();
    lines
        .iter()
        .rposition(|l| l.starts_with('\u{2500}'))
        .is_some_and(|bottom| no_draft(&lines[..=bottom].join("\n")))
}

/// Is `s` a count of background work, as in "1 shell, 2 monitors"? Agents are not on the list.
fn is_background_count(s: &str) -> bool {
    s.split(", ").all(|part| {
        part.split_once(' ').is_some_and(|(n, what)| {
            n.parse::<u32>().is_ok_and(|n| n > 0)
                && matches!(what, "shell" | "shells" | "monitor" | "monitors")
        })
    })
}

/// The summary Claude prints under the last turn once it has been at rest for a while.
const RECAP: &str = "\u{203b} recap:";

/// Is a question of Claude's on the screen? Its input box stays empty under it.
fn asks_a_question(screen: &str) -> bool {
    let lines: Vec<&str> = screen.lines().collect();
    let bottom = lines.iter().rposition(|l| l.starts_with('\u{2500}'));
    let Some(above) = bottom.and_then(|b| b.checked_sub(3)).map(|n| &lines[..n]) else {
        return false;
    };
    // only right above the box: further up it is something the transcript quotes
    let near: Vec<&str> = above
        .iter()
        .rev()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .take(3)
        .collect();
    near.iter()
        .any(|l| l.starts_with("Send or clear your message to answer"))
}

/// The second look before a paste into a worker found at rest behind a shell or monitor: is the
/// box still empty, with no question asked meanwhile? `working` passes, since the goal that was
/// just set runs.
pub(crate) fn still_takes_a_message(status: &[ProgramStatus], screen: &str) -> bool {
    status.iter().filter(|s| !s.is_fleet_badge()).all(|s| {
        matches!(
            s.state,
            ProgStatus::Idle | ProgStatus::Done | ProgStatus::Working
        )
    }) && box_is_empty(screen)
        && !asks_a_question(screen)
}

/// Did Claude end its turn and stay at an empty prompt with a shell or monitor left running?
/// Every part must be on the screen: the end-of-turn line right above the input box, the empty
/// box, and the background work on that line or in the footer. Anything else (a spinner, a
/// dialog, a draft, an unknown layout) is no.
fn at_rest_behind_background(screen: &str) -> bool {
    let lines: Vec<&str> = screen.lines().map(str::trim_end).collect();
    let Some(bottom) = lines.iter().rposition(|l| l.starts_with('\u{2500}')) else {
        return false;
    };
    // under the box: the footer, where a turn that runs or a selected item says so
    let footer = &lines[bottom + 1..];
    if !box_is_empty(screen)
        || footer
            .iter()
            .any(|l| l.contains("esc to interrupt") || l.contains("enter to "))
    {
        return false;
    }
    // above the box's notice line, border and prompt
    let Some(above) = bottom.checked_sub(3).map(|n| &lines[..n]) else {
        return false;
    };
    let Some(end) = above.iter().rposition(|l| l.starts_with('\u{273b}')) else {
        return false;
    };
    // under it: a narrow screen's wrap of that line, then maybe a recap, both indented when they
    // go on; anything else is newer than the turn
    let below = &above[end + 1..];
    let recap = below
        .iter()
        .position(|l| l.starts_with(RECAP))
        .unwrap_or(below.len());
    if !below.iter().enumerate().all(|(n, l)| {
        n == recap || l.is_empty() || (l.starts_with("  ") && !l.contains('\u{23bf}'))
    }) {
        return false;
    }
    let turn_end = above[end..=end + recap]
        .iter()
        .map(|l| l.trim())
        .collect::<Vec<_>>()
        .join(" ");
    let mut parts = turn_end.split(" \u{b7} ");
    // "Cooked for 12s"; a spinner reads "Cooking\u{2026} (12s"
    let finished = parts.next().is_some_and(|first| {
        first.split_once(" for ").is_some_and(|(_, took)| {
            took.split(' ').all(|t| {
                t.strip_suffix(['h', 'm', 's'])
                    .is_some_and(|n| n.parse::<u32>().is_ok())
            })
        })
    });
    let on_turn_line = parts.any(|p| {
        p.strip_suffix(" still running")
            .is_some_and(is_background_count)
    });
    let in_footer = footer.iter().any(|l| {
        let parts: Vec<&str> = l.split(" \u{b7} ").map(str::trim).collect();
        parts.contains(&"\u{2193} to manage") && parts.iter().any(|p| is_background_count(p))
    });
    finished && (on_turn_line || in_footer)
}

/// A blocked or review Claude worker whose program says `working` only for a shell or monitor it
/// left running takes a message like an idle one (#172). A program that waits on a dialog says
/// so, and one with no record says nothing: neither counts.
pub(crate) fn rests_behind_background(
    state: RunState,
    status: &[ProgramStatus],
    screen: &str,
) -> bool {
    let mut records = status.iter().filter(|s| !s.is_fleet_badge()).peekable();
    matches!(state, RunState::Blocked | RunState::Review)
        && records.peek().is_some()
        && records.all(|s| {
            matches!(
                s.state,
                ProgStatus::Idle | ProgStatus::Done | ProgStatus::Working
            )
        })
        && at_rest_behind_background(screen)
}

/// The manager asked a `review` run for changes: back to `running`, and the open reviewer of
/// the ticket is abandoned, so the next `review` gets a fresh one (the worker `set` path does
/// the same through `review::after_set`).
pub(crate) async fn resume_from_review(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    ctx.store
        .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
        .await?;
    // the run is back at work: a reviewer that would not be abandoned does not hold that up
    if let Err(e) = review::on_changes_asked(ctx, run.id).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "the reviewer was not abandoned");
    }
    Ok(())
}

/// A work run is stopped or closed: its open review run (queued or running) is abandoned, its
/// tab closed, so no orphan reviewer is spawned later or writes a verdict onto a closed run.
async fn cancel_review(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    if run.kind == RunKind::Work
        && let Err(e) = review::on_worker_working(ctx, run.id).await
    {
        // never abort the rest of a close or stop over a reviewer that would not cancel
        tracing::warn!(ticket = %run.ticket, error = %e, "cancelling the review run failed");
    }
    Ok(())
}

pub async fn say(ctx: &SpawnCtx, r: &RunRef, text: &str) -> Result<SayResult> {
    say_again(ctx, r, text, true, false, &|| Ok(())).await
}

/// [`say`] that asks `may_relaunch` before a worker that is not there gets the message or a
/// new launch: its refusal leaves the inbox and the run alone.
pub(crate) async fn say_guarded(
    ctx: &SpawnCtx,
    r: &RunRef,
    text: &str,
    may_relaunch: &(dyn Fn() -> Result<()> + Sync),
) -> Result<SayResult> {
    say_again(ctx, r, text, true, false, may_relaunch).await
}

/// [`say`] for a message already in the inbox: a busy worker is left alone, so a retry every
/// poll does not pile up copies.
pub(crate) async fn say_retry(ctx: &SpawnCtx, r: &RunRef, text: &str) -> Result<SayResult> {
    say_again(ctx, r, text, false, false, &|| Ok(())).await
}

/// [`say_inner`] on the heap; also how a say starts again when the run moved or was relaunched
/// while it waited. Not an `async fn`: the large future is built here, not in the frame of the
/// caller, which is close to the stack limit. `resent`: a host had the text already and the run
/// left it, so it is not sent a third time.
fn say_again<'a>(
    ctx: &'a SpawnCtx,
    r: &'a RunRef,
    text: &'a str,
    keep: bool,
    resent: bool,
    may_relaunch: &'a (dyn Fn() -> Result<()> + Sync),
) -> Pin<Box<dyn Future<Output = Result<SayResult>> + Send + 'a>> {
    Box::pin(say_inner(ctx, r, text, keep, resent, may_relaunch))
}

async fn say_inner(
    ctx: &SpawnCtx,
    r: &RunRef,
    text: &str,
    keep: bool,
    resent: bool,
    may_relaunch: &(dyn Fn() -> Result<()> + Sync),
) -> Result<SayResult> {
    let e = match say_once(ctx, r, text, keep, resent, may_relaunch).await {
        Ok(said) => return Ok(said),
        Err(e) => e,
    };
    // parked between the look at the tab and the paste: nobody got the message
    let run = find(ctx, r).await?;
    let launch = ctx.store.latest_launch(run.id).await?;
    if park::is_parked(&*ctx.store, &run, launch.as_ref()).await {
        return Box::pin(say_once(ctx, r, text, keep, resent, may_relaunch)).await;
    }
    Err(e)
}

async fn say_once(
    ctx: &SpawnCtx,
    r: &RunRef,
    text: &str,
    keep: bool,
    resent: bool,
    may_relaunch: &(dyn Fn() -> Result<()> + Sync),
) -> Result<SayResult> {
    let mut run = find(ctx, r).await?;
    let dir = PathBuf::from(&run.run_dir);
    let res = |outcome, message: String| SayResult { outcome, message };
    let mut on_host = open_host_tab(ctx, &run).await?.is_some();
    if run.state == RunState::Queued && !on_host {
        may_relaunch()?;
        // a launch takes the inbox along under this lock: the run may have left the queue
        let lock = ctx.run_locks.lock_for(run.id);
        let _guard = lock.lock().await;
        run = ctx.store.get_run(run.id).await?;
        on_host = open_host_tab(ctx, &run).await?.is_some();
        if run.state == RunState::Queued && !on_host {
            append(&dir.join("inbox.md"), &entry(ctx, text))?;
            return Ok(res(
                SayOutcome::QueuedInbox,
                "queued: message saved to inbox".into(),
            ));
        }
    }
    if run.state == RunState::Closed {
        return Err(closed(&run.ticket));
    }
    if on_host || routed(&run).is_some() {
        return Box::pin(say_placed(ctx, r, run, text, resent, may_relaunch)).await;
    }
    let tgt = target(ctx, &run).await?;
    let live = match &tgt {
        Some((session, l)) => alive(ctx, session, l.block_id.as_deref().unwrap_or("")).await?,
        None => false,
    };
    let Some((session, launch)) = tgt.filter(|_| live) else {
        may_relaunch()?;
        // The liveness check, the decision and the launch are one step under the run's lock: a
        // relaunch that raced in is seen as the live worker and is never retired by this one.
        let lock = ctx.run_locks.lock_for(run.id);
        let guard = lock.lock().await;
        let run = ctx.store.get_run(run.id).await?;
        if run.state == RunState::Closed {
            return Err(closed(&run.ticket));
        }
        if routed(&run).is_some() {
            // moved to a worker host meanwhile: its worker gets the message
            drop(guard);
            return say_again(ctx, r, text, keep, resent, may_relaunch).await;
        }
        if let Some((session, l)) = target(ctx, &run).await?
            && alive(ctx, &session, l.block_id.as_deref().unwrap_or("")).await?
        {
            if keep {
                // the relaunch did not have this message: say it to the new worker
                drop(guard);
                return say_again(ctx, r, text, keep, resent, may_relaunch).await;
            }
            return Ok(res(
                SayOutcome::Inboxed,
                "worker relaunched meanwhile with the inbox".into(),
            ));
        }
        if keep {
            append(&dir.join("inbox.md"), &entry(ctx, text))?;
        }
        let latest = ctx.store.latest_launch(run.id).await?;
        let parked = park::is_parked(&*ctx.store, &run, latest.as_ref()).await;
        let cause = match run.state {
            RunState::Failed => Some(Cause::Relaunch),
            RunState::Running | RunState::Blocked => Some(Cause::RelaunchReplace),
            RunState::Review => {
                // changes asked of a worker that is gone: the run goes back to work in a new tab
                resume_from_review(ctx, &run).await?;
                Some(Cause::RelaunchReplace)
            }
            _ => None,
        };
        return match cause {
            Some(c) => {
                // again at the moment of the launch
                may_relaunch()?;
                // the trust watcher runs detached
                let o = SpawnOverrides::default();
                spawn::launch_locked(ctx, run.id, c, false, &o).await?;
                let now = ctx.store.get_run(run.id).await?;
                if now.state == RunState::Queued {
                    let why = now.waiting_reason.unwrap_or_default();
                    return Ok(res(
                        SayOutcome::QueuedInbox,
                        format!("queued ({why}): message saved to inbox"),
                    ));
                }
                let what = if parked {
                    "worker was parked: resumed"
                } else {
                    "worker not running: relaunched"
                };
                Ok(res(
                    SayOutcome::InboxedRelaunched,
                    format!("{what} {}, message saved to inbox", run.ticket),
                ))
            }
            None => Ok(res(
                SayOutcome::Inboxed,
                "worker not running: message saved to inbox".into(),
            )),
        };
    };
    let block = launch.block_id.clone().unwrap_or_default();
    let is_oc = run.runtime.as_deref() == Some("opencode");
    // a turn that ends in `error` (a usage limit does that) is followed by no `idle`
    let at_rest = |state: Option<&str>| matches!(state, Some("idle" | "error"));
    // at rest only behind a shell or monitor, by the screen
    let mut behind = false;
    let (idle, screen) = if is_oc {
        // the plugin reports the end of every turn: no screen to read, but after an error the
        // owner may have left text in the box
        let state = run.prog_state.as_deref();
        let idle = at_rest(state)
            && (state == Some("idle")
                || crate::inbox::empty_composer(ctx, &session, &block)
                    .await?
                    .is_some());
        (idle, String::new())
    } else {
        let status = ctx
            .term
            .program_status(&session, &block)
            .await
            .map_err(rex)?;
        let idle = status
            .iter()
            // fleet's own tab badge is not the program's state
            .filter(|s| !s.is_fleet_badge())
            // Done = the program finished its turn and waits for input, same as Idle
            .all(|s| matches!(s.state, ProgStatus::Idle | ProgStatus::Done));
        let screen = ctx.term.capture(&session, &block, 60).await.map_err(rex)?;
        behind = !idle && rests_behind_background(run.state, &status, &screen);
        (idle, screen)
    };
    if !(behind || idle && (is_oc || prompt_is_empty(&screen))) {
        if keep {
            let lock = ctx.run_locks.lock_for(run.id);
            let guard = match lock.try_lock() {
                Ok(guard) => guard,
                Err(_) => match keep_while_launching(ctx, run.id, text).await? {
                    Some(said) => return Ok(said),
                    None => lock.lock().await,
                },
            };
            let run = ctx.store.get_run(run.id).await?;
            if routed(&run).is_some() {
                drop(guard);
                return say_again(ctx, r, text, keep, resent, may_relaunch).await;
            }
            if let Some((session, l)) = target(ctx, &run).await?
                && l.id != launch.id
                && alive(ctx, &session, l.block_id.as_deref().unwrap_or("")).await?
            {
                // relaunched while this waited, without this message: say it to the new worker
                drop(guard);
                return say_again(ctx, r, text, keep, resent, may_relaunch).await;
            }
            // parked while this waited: nobody reads the inbox, so wake it. A mark whose worker
            // lives on (the terminal gave no answer) does not count.
            let latest = ctx.store.latest_launch(run.id).await?;
            if park::is_parked(&*ctx.store, &run, latest.as_ref()).await
                && !alive(ctx, &session, &block).await?
            {
                drop(guard);
                return say_again(ctx, r, text, keep, resent, may_relaunch).await;
            }
            append(&dir.join("inbox.md"), &entry(ctx, text))?;
        }
        let why = if idle && prompt_holds_text(&screen) {
            format!(
                "the input box holds text (see `fleet peek {}`): message saved to inbox",
                run.ticket
            )
        } else {
            BUSY_KEPT.into()
        };
        return Ok(res(SayOutcome::Inboxed, why));
    }
    let block = launch.block_id.clone().unwrap_or_default();
    if !relaunch_pending(ctx, &run).await? {
        reset_goal(ctx, &run, &session, &block, &screen).await?;
    }
    {
        // The paste and its enter are one step under the run's lock, so an opencode `idle`
        // continue (same lock) never types into the tab between them. Released before the
        // resume below, which takes the lock again.
        let lock = ctx.run_locks.lock_for(run.id);
        let guard = lock.lock().await;
        let now = ctx.store.get_run(run.id).await?;
        let newer = target(ctx, &now)
            .await?
            .is_some_and(|(_, l)| l.id != launch.id);
        if routed(&now).is_some() || newer {
            drop(guard);
            return say_again(ctx, r, text, keep, resent, may_relaunch).await;
        }
        let pending = relaunch_pending(ctx, &now).await?;
        // `working` hides what the screen says by now: look for a draft or a question again
        let taken = behind && {
            let status = ctx.term.program_status(&session, &block).await;
            let screen = ctx.term.capture(&session, &block, 60).await;
            !still_takes_a_message(&status.map_err(rex)?, &screen.map_err(rex)?)
        };
        // a continue may have started the next turn while this waited for the lock
        if pending || taken || (is_oc && !at_rest(now.prog_state.as_deref())) {
            if keep {
                append(&dir.join("inbox.md"), &entry(ctx, text))?;
            }
            let why = if pending {
                "a relaunch is pending: message saved to inbox"
            } else {
                BUSY_KEPT
            };
            return Ok(res(SayOutcome::Inboxed, why.into()));
        }
        paste_inbox(ctx, &run, &session, &launch, Some(text), !keep).await?;
    }
    if answer_of(&run).is_some() {
        let lock = ctx.run_locks.lock_for(run.id);
        let _guard = lock.lock().await;
        resume_answered(ctx, &run).await?;
    }
    Ok(res(SayOutcome::Typed, format!("sent to {}", run.ticket)))
}

/// What fleet types to a worker that a usage limit or a network outage stopped.
pub(crate) const CONTINUE: &str = "continue";

/// The reply for a message kept because the worker is in a turn.
const BUSY_KEPT: &str = "busy: saved, delivered when the worker is idle";

/// A relaunch of this running worker waits (an account switch, or a deferred one): the inbox,
/// with its handoff note, belongs to that launch. A blocked or review run is not held: its
/// switch waits for the very answer that would be kept.
pub(crate) async fn relaunch_pending(ctx: &SpawnCtx, run: &RunRow) -> Result<bool> {
    if run.state != RunState::Running {
        return Ok(false);
    }
    let retry = relaunch_retry_key(run.id);
    Ok(run.switch_to.is_some() || ctx.store.meta_get(&retry).await?.is_some())
}

/// What a message to `run` answers: blocked -> running (spec "answered"); review -> running.
fn answer_of(run: &RunRow) -> Option<(Cause, &'static str)> {
    match run.state {
        RunState::Blocked => Some((Cause::Answered, "blocked")),
        RunState::Review => Some((Cause::ChangesAsked, "review")),
        _ => None,
    }
}

/// Before a message to a blocked or review Claude worker: its /goal cleared itself there, so it is
/// set again FIRST, while the worker is idle, not queued behind the message and run a second time.
/// `screen`: the empty prompt the caller saw.
pub(crate) async fn reset_goal(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    block: &str,
    screen: &str,
) -> Result<()> {
    if answer_of(run).is_none() || run.runtime.as_deref() == Some("opencode") {
        return Ok(());
    }
    let goal = spawn::goal_command(ctx, run)?;
    let sets = |s: &str| s.matches("Goal set").count();
    let before = sets(screen);
    ctx.term.paste(session, block, &goal).await.map_err(rex)?;
    ctx.term.key(session, block, "enter").await.map_err(rex)?;
    for _ in 0..30 {
        tokio::time::sleep(ctx.trust_poll / 2).await;
        // a Rex that hangs once is not asked thirty times
        let Ok(now) = ctx.term.capture(session, block, 60).await else {
            break;
        };
        if sets(&now) > before {
            break;
        }
    }
    Ok(())
}

/// After the message was typed: the blocked or review run is back to work. `run` is as the caller
/// first saw it; the caller holds the run's lock.
pub(crate) async fn resume_answered(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let Some((cause, reason)) = answer_of(run) else {
        return Ok(());
    };
    // With the store first: a worker `set` (it takes the same lock) either landed before and the
    // run is no longer in the state this answer was for (left alone), or lands after and moves a
    // run that is `working` again (#17).
    if ctx.store.get_run(run.id).await?.state == run.state {
        if run.state == RunState::Review {
            resume_from_review(ctx, run).await?;
        } else {
            ctx.store
                .transition(run.id, RunState::Running, cause, None)
                .await?;
        }
        // the hook badge reads this word: without it Rex keeps showing the old blocked state
        set_status_word(run, "working");
    }
    // also when the worker already moved on: nothing else clears the owner's alert
    clear_needs_owner(ctx.notifier.as_ref(), run, reason);
    Ok(())
}

/// Type what the inbox of `run` keeps, then `new`, into the tab of `launch` as one paste, and
/// move what was typed to `inbox.delivered.md`; text added to the inbox meanwhile stays. A
/// `retry` whose `new` is an entry of the inbox types it once. A `new` slash command is typed
/// alone, since text around it would become its argument. Returns what was recorded as delivered,
/// `None` when there was nothing to type.
///
/// The caller holds the run's lock and has seen an idle worker with an empty input box.
pub(crate) async fn paste_inbox(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    launch: &LaunchRow,
    new: Option<&str>,
    retry: bool,
) -> Result<Option<String>> {
    let dir = Path::new(&run.run_dir);
    let inbox = dir.join("inbox.md");
    // the command goes first: the kept text waits for the inbox pass
    let kept = match new.is_some_and(is_slash_command) {
        true => String::new(),
        false => std::fs::read_to_string(&inbox).unwrap_or_default(),
    };
    let new = new.filter(|t| !(retry && holds_entry(&kept, t)));
    let parts: Vec<&str> = [Some(kept.trim()).filter(|k| !k.is_empty()), new]
        .into_iter()
        .flatten()
        .collect();
    if parts.is_empty() {
        return Ok(None);
    }
    let block = launch.block_id.as_deref().unwrap_or_default();
    ctx.term
        .paste(session, block, &parts.join("\n\n"))
        .await
        .map_err(rex)?;
    end_idle(ctx, run.id).await?;
    ctx.term.key(session, block, "enter").await.map_err(rex)?;
    // delivered first, then cut: a crash between the two repeats the text
    let mut done = kept.clone();
    if let Some(t) = new {
        done.push_str(&entry(ctx, t));
    }
    append(&dir.join("inbox.delivered.md"), &done)?;
    if !kept.is_empty() {
        match std::fs::read_to_string(&inbox) {
            Ok(now) => {
                if let Some(rest) = now.strip_prefix(&kept) {
                    std::fs::write(&inbox, rest).map_err(|e| io(&inbox, e))?;
                }
            }
            // taken away during the paste: nothing is left to cut
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(&inbox, e)),
        }
    }
    ctx.store.bump_launch_messages(&launch.id, 1).await?;
    Ok(Some(done))
}

/// Is `text` the whole text of one entry of `inbox`, not only its start?
fn holds_entry(inbox: &str, text: &str) -> bool {
    let needle = format!(" manager\n{text}\n");
    inbox.match_indices(&needle).any(|(at, _)| {
        let rest = &inbox[at + needle.len()..];
        rest.is_empty() || rest.starts_with("\n## ")
    })
}

/// `/compact`, `/goal ...`, `/plugin:name`; a path such as `/tmp/x` is not one.
fn is_slash_command(text: &str) -> bool {
    text.strip_prefix('/')
        .and_then(|t| t.split(char::is_whitespace).next())
        .is_some_and(|word| {
            word.starts_with(|c: char| c.is_ascii_alphabetic()) && !word.contains('/')
        })
}

/// Keep `text` for a worker on this machine whose opencode launch still waits for its first
/// message; `None` when there is no such launch. For a caller that found the run's lock taken:
/// the launch holds it for up to a minute. It took its share of the inbox before the tab opened,
/// so nothing moves the file under this message.
pub(crate) async fn keep_while_launching(
    ctx: &SpawnCtx,
    id: RunId,
    text: &str,
) -> Result<Option<SayResult>> {
    let open =
        |l: &LaunchRow| l.on_hub() && l.block_id.is_some() && crate::opencode::launch::unstarted(l);
    if !ctx.store.latest_launch(id).await?.is_some_and(|l| open(&l)) {
        return Ok(None);
    }
    // a failed launch leaves this state before it gives its messages back to the inbox
    let run = ctx.store.get_run(id).await?;
    if run.state != RunState::Spawning {
        return Ok(None);
    }
    append(&Path::new(&run.run_dir).join("inbox.md"), &entry(ctx, text))?;
    Ok(Some(SayResult {
        outcome: SayOutcome::Inboxed,
        message: BUSY_KEPT.into(),
    }))
}

/// [`say`] for a placed run: the worker host types or keeps the text, and the hub inbox only
/// holds what no worker can take yet. A retried message goes the same way.
async fn say_placed(
    ctx: &SpawnCtx,
    r: &RunRef,
    run: RunRow,
    text: &str,
    resent: bool,
    may_relaunch: &(dyn Fn() -> Result<()> + Sync),
) -> Result<SayResult> {
    let res = |outcome, message: String| SayResult { outcome, message };
    let live = |s| matches!(s, RunState::Running | RunState::Blocked | RunState::Review);
    let mut run = run;
    if !live(run.state) && open_host_tab(ctx, &run).await?.is_none() {
        // the launch reply reads the inbox under this lock: nothing falls between them
        let lock = ctx.run_locks.lock_for(run.id);
        let _guard = lock.lock().await;
        run = ctx.store.get_run(run.id).await?;
        let inbox = Path::new(&run.run_dir).join("inbox.md");
        let opened = open_host_tab(ctx, &run).await?.is_some();
        match run.state {
            RunState::Closed => return Err(closed(&run.ticket)),
            // it opened while this waited
            _ if opened => {}
            RunState::Failed => {
                if let Some(host) = routed(&run) {
                    ready(ctx, &run, host).await?;
                }
                let before = std::fs::read_to_string(&inbox).ok();
                append(&inbox, &entry(ctx, text))?;
                let o = SpawnOverrides::default();
                if let Err(e) = spawn::launch_locked(ctx, run.id, Cause::Relaunch, false, &o).await
                {
                    // the link dropped since `ready`: then nothing is written
                    if matches!(e, Error::HostAway(_)) {
                        match before {
                            Some(t) => std::fs::write(&inbox, t),
                            None => std::fs::remove_file(&inbox),
                        }
                        .map_err(|e| io(&inbox, e))?;
                    }
                    return Err(e);
                }
                return Ok(res(
                    SayOutcome::InboxedRelaunched,
                    format!(
                        "worker not running: relaunched {}, message saved to inbox",
                        run.ticket
                    ),
                ));
            }
            s if !live(s) => {
                append(&inbox, &entry(ctx, text))?;
                return Ok(res(
                    SayOutcome::Inboxed,
                    "worker not running: message saved to inbox".into(),
                ));
            }
            // it went live while this waited
            _ => {}
        }
    }
    let before = ctx.store.list_launches(run.id).await?;
    let Some((host, launch)) = tab_of(&before) else {
        return Err(err(format!("{} has no tab", run.ticket)));
    };
    let call = HostCall::Say {
        at: launch_ref(&run, &launch),
        text: text.to_owned(),
    };
    let retry = relaunch_retry_key(run.id);
    let retried = ctx.store.meta_get(&retry).await?.is_some();
    let reply = host_call(ctx, &run, &host, call).await;
    // the check and the record are one step: the run cannot leave between them
    let lock = ctx.run_locks.lock_for(run.id);
    let guard = lock.lock().await;
    let left = match left_host(ctx, &run, &before, &host, &launch).await {
        Ok(left) => left,
        Err(e) => {
            // the host may have the message: a failure here must not get it sent again
            tracing::warn!(ticket = %run.ticket, error = %e, "not known if the run moved during the say");
            false
        }
    };
    if left && !resent {
        // whatever the old host did with the text, its worker is gone: twice is better than lost
        drop(guard);
        return say_again(ctx, r, text, true, true, may_relaunch).await;
    }
    if left && reply.is_ok() {
        return Err(err(format!(
            "{} moved twice while the message was sent, its worker may not have it: send it again",
            run.ticket
        )));
    }
    let HostReply::Said(said) = reply? else {
        return Err(unreadable(&host));
    };
    let typed = matches!(
        said.outcome,
        SayOutcome::Typed | SayOutcome::InboxedRelaunched
    );
    if typed {
        match replaced(ctx, &run, &before, &launch, &retry, retried).await {
            // the worker that has it is gone: twice is better than lost
            Ok(Replaced::Done) if !resent => {
                drop(guard);
                return say_again(ctx, r, text, true, true, may_relaunch).await;
            }
            // it is about to go: the next launch gets the text as well
            Ok(Replaced::Soon) => {
                append(&Path::new(&run.run_dir).join("inbox.md"), &entry(ctx, text))?;
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(ticket = %run.ticket, error = %e, "not known if a relaunch waits");
            }
        }
    }
    // in the host's own inbox: nobody here can tell when it is read
    if said.outcome == SayOutcome::Inboxed {
        let carried = Path::new(&run.run_dir).join("inbox.carried.md");
        if let Err(e) = append(&carried, &entry(ctx, text)) {
            tracing::warn!(ticket = %run.ticket, error = %e, "the message was sent but not recorded");
        }
    }
    if typed && let Err(e) = book_delivery(ctx, &run, &launch.id, &entry(ctx, text)).await {
        // the host has the message: a failure here must not get it sent again
        tracing::warn!(ticket = %run.ticket, error = %e, "the message was sent but not recorded");
    }
    Ok(said)
}

enum Replaced {
    No,
    /// A relaunch waits for its next try.
    Soon,
    /// The one that waited when the message left replaced the worker meanwhile.
    Done,
}

/// What a waiting relaunch does to the worker of `launch`, which just took a message. `before`
/// are the launches and `retried` whether one waited when the message left. The caller holds
/// the run's lock.
async fn replaced(
    ctx: &SpawnCtx,
    run: &RunRow,
    before: &[LaunchRow],
    launch: &LaunchRow,
    retry: &str,
    retried: bool,
) -> Result<Replaced> {
    if ctx.store.meta_get(retry).await?.is_some() {
        return Ok(Replaced::Soon);
    }
    let newer = |l: &LaunchRow| l.n > launch.n && before.iter().all(|b| b.id != l.id);
    let launches = ctx.store.list_launches(run.id).await?;
    Ok(if retried && launches.iter().any(newer) {
        Replaced::Done
    } else {
        Replaced::No
    })
}

/// Whether the run moved away from `launch` on `host` since `seen` and its launches `before`
/// were read, also when it came back. What was so already is no move: asking again would only
/// get the same answer. The caller holds the run's lock.
async fn left_host(
    ctx: &SpawnCtx,
    seen: &RunRow,
    before: &[LaunchRow],
    host: &str,
    launch: &LaunchRow,
) -> Result<bool> {
    let now = ctx.store.get_run(seen.id).await?;
    let launches = ctx.store.list_launches(seen.id).await?;
    let elsewhere = |l: &LaunchRow| {
        l.n > launch.n && l.host.as_deref() != Some(host) && before.iter().all(|b| b.id != l.id)
    };
    if launches.iter().any(elsewhere) {
        return Ok(true);
    }
    // a queued run may have no host while its worker is still open on one: then only the end a
    // move writes tells, not a worker that exits
    let retired = || {
        launch.ended_at.is_none()
            && launches
                .iter()
                .any(|l| l.id == launch.id && l.verdict == Some(Verdict::Relaunched))
    };
    Ok(routed(&now) != Some(host)
        && (now.host != seen.host || now.state != RunState::Closed && retired()))
}

/// The hub's own record of a message a worker host took: `delivered` are its inbox entries. The
/// caller holds the run's lock.
pub(crate) async fn book_delivery(
    ctx: &SpawnCtx,
    run: &RunRow,
    launch: &str,
    delivered: &str,
) -> Result<()> {
    let resume = match run.state {
        RunState::Blocked => Some("blocked"),
        RunState::Review => Some("review"),
        _ => None,
    };
    let live = matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    );
    // a signal of the worker may have moved the run already, and a `failed` or `queued` run
    // whose worker is still open keeps its own status
    if live && ctx.store.get_run(run.id).await?.state == run.state {
        if run.state == RunState::Review {
            resume_from_review(ctx, run).await?;
        } else if run.state == RunState::Blocked {
            ctx.store
                .transition(run.id, RunState::Running, Cause::Answered, None)
                .await?;
        }
        set_status_word(run, "working");
    }
    if let Some(reason) = resume {
        clear_needs_owner(ctx.notifier.as_ref(), run, reason);
    }
    // the host marks its own run busy without a signal
    ctx.store
        .set_program_status(run.id, Some("working"), None, None)
        .await?;
    if let Some(mut row) = crate::placed::row(&*ctx.store, run).await? {
        row.program_status = Some("working".into());
        row.updated_at = ctx.clock.now().as_second();
        ctx.store.upsert_placed(&row).await?;
    }
    append(
        &Path::new(&run.run_dir).join("inbox.delivered.md"),
        delivered,
    )?;
    ctx.store.bump_launch_messages(launch, 1).await
}

/// A message about to be submitted ends the worker's idle turn: until it reports idle again it
/// has not read it, and nothing that waits for an idle worker (an account switch) may act.
pub(crate) async fn end_idle(ctx: &SpawnCtx, run: i64) -> Result<()> {
    if ctx.store.get_run(run).await?.prog_state.as_deref() == Some("idle") {
        ctx.store
            .set_program_status(run, Some("working"), None, None)
            .await?;
    }
    Ok(())
}

/// Last `lines` lines of the tab, secrets masked.
pub async fn peek(ctx: &SpawnCtx, r: &RunRef, lines: u32) -> Result<String> {
    let run = find(ctx, r).await?;
    let no_tab = || err(format!("{} has no tab", run.ticket));
    if routed(&run).is_some() {
        let (host, l) = open_host_tab(ctx, &run).await?.ok_or_else(no_tab)?;
        let call = HostCall::Peek {
            at: launch_ref(&run, &l),
            lines,
        };
        return match host_call(ctx, &run, &host, call).await? {
            HostReply::Screen { text } => Ok(tail_redacted(&text, lines)),
            _ => Err(unreadable(&host)),
        };
    }
    let Some((session, l)) = target(ctx, &run).await? else {
        return Err(no_tab());
    };
    if park::is_parked(&*ctx.store, &run, Some(&l)).await {
        return Ok(park::PEEK.into());
    }
    let screen = ctx
        .term
        // the terminal tails first: take the whole screen, drop blanks, then tail
        .capture(&session, l.block_id.as_deref().unwrap_or(""), u32::MAX)
        .await
        .map_err(rex)?;
    Ok(tail_redacted(&screen, lines))
}

/// Drop blank lines, keep the last `lines`, mask secrets. Shared by the CLI and the dash peek.
pub fn tail_redacted(screen: &str, lines: u32) -> String {
    let kept: Vec<&str> = screen.lines().filter(|l| !l.trim().is_empty()).collect();
    let tail = &kept[kept.len().saturating_sub(lines as usize)..];
    redact(&tail.join("\n"))
}

/// Book every launch of the run that has no outcome row yet.
async fn book_all(
    ctx: &SpawnCtx,
    run: &RunRow,
    verdict: Verdict,
    final_state: &str,
    note: Option<&str>,
) -> Result<()> {
    let done: Vec<String> = ctx
        .store
        .list_outcomes(run.id)
        .await?
        .into_iter()
        .map(|o| o.launch_id)
        .collect();
    for l in ctx.store.list_launches(run.id).await? {
        if !done.contains(&l.id) {
            book_launch(ctx, run, &l, verdict, final_state, note).await?;
        }
    }
    Ok(())
}

/// Book one launch: end it when still open, write its outcome row once (tokens summed from the
/// Claude transcripts now, before anything is deleted) and emit `launch_ended`. A launch that
/// already has an outcome is left alone.
async fn book_launch(
    ctx: &SpawnCtx,
    run: &RunRow,
    launch: &LaunchRow,
    verdict: Verdict,
    final_state: &str,
    note: Option<&str>,
) -> Result<bool> {
    let tokens: Option<Tokens> = spawn::launch_tokens(ctx, run, launch).await;
    if launch.ended_at.is_none() {
        ctx.store.end_launch(&launch.id, verdict, tokens).await?;
    }
    let now = ctx.clock.now().as_second();
    let started = launch.started_at.unwrap_or(now);
    let fresh = ctx
        .store
        .insert_outcome(Outcome {
            launch_id: launch.id.clone(),
            run_id: Some(run.id),
            ts: now,
            project: run.project.clone(),
            ticket: run.ticket.clone(),
            // what this launch ran, not what the run holds now (a failover changes it)
            runtime: launch.runtime.clone().or_else(|| run.runtime.clone()),
            persona: run.persona.clone(),
            model: launch.model.clone().or_else(|| run.model.clone()),
            effort: run.effort.clone(),
            started,
            closed: now,
            duration_s: (now - started).max(0),
            final_state: final_state.into(),
            verdict: Some(verdict),
            launches: i64::from(launch.n),
            messages: launch.messages,
            note: note.map(str::to_owned),
            tokens,
            source: None,
            account: launch.account.clone(),
        })
        .await?;
    if fresh {
        ctx.hub
            .emit(EventKind::LaunchEnded.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &format!("launch {} {}", launch.n, verdict.as_str()),
            ))
            .await?;
    }
    Ok(fresh)
}

fn write_status(run: &RunRow, text: &str) {
    let p = Path::new(&run.run_dir).join("status");
    if let Err(e) = std::fs::write(&p, text) {
        tracing::warn!(path = %p.display(), error = %e, "status write failed");
    }
}

/// Rewrite the first line of `<run>/status` (the worker word), keeping later lines; the write is
/// atomic (temp file + rename). Failures are logged, never raised.
fn set_status_word(run: &RunRow, word: &str) {
    let p = Path::new(&run.run_dir).join("status");
    let old = std::fs::read_to_string(&p).unwrap_or_default();
    let rest = old.split_once('\n').map_or("", |(_, r)| r);
    let tmp = p.with_extension("tmp");
    let r =
        std::fs::write(&tmp, format!("{word}\n{rest}")).and_then(|()| std::fs::rename(&tmp, &p));
    if let Err(e) = r {
        tracing::warn!(path = %p.display(), error = %e, "status rewrite failed");
    }
}

fn still_starting(run: &RunRow, host: &str) -> Error {
    err(format!(
        "{} is still starting on {host}, retry in a moment",
        run.ticket
    ))
}

/// One ctrl+c: Claude interrupts the turn; the run is booked `stopped` and closed, the tab stays.
///
/// Boxed, see [`spawn::launch_locked`].
pub fn stop<'a>(
    ctx: &'a SpawnCtx,
    r: &'a RunRef,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(stop_inner(ctx, r))
}

async fn stop_inner(ctx: &SpawnCtx, r: &RunRef) -> Result<()> {
    let run = find(ctx, r).await?;
    // a worker may be left open on a host whatever the run's state
    let hosted = open_on_hosts(ctx, &run).await?;
    let running = matches!(
        run.state,
        RunState::Spawning
            | RunState::Running
            | RunState::Blocked
            | RunState::Review
            | RunState::Closing
    );
    if run.state == RunState::Closed || (!running && hosted.is_empty()) {
        return Err(err(format!(
            "{} is {}: nothing to stop",
            run.ticket,
            run.state.as_str()
        )));
    }
    if run.state == RunState::Spawning
        && let Some(host) = routed(&run)
    {
        for (_, l) in &hosted {
            if is_unclear(ctx, l) {
                return Err(err(format!(
                    "{}: {host} did not say whether the worker started: use `{} close`",
                    run.ticket,
                    crate::BIN_NAME
                )));
            }
        }
        return Err(still_starting(&run, host));
    }
    // no block yet (spawning) or a dead one: nothing to interrupt, the run still closes
    // the host first: a stop it did not make must not look done
    let remote = !hosted.is_empty();
    let asked: Vec<String> = hosted.iter().map(|(_, l)| l.id.clone()).collect();
    for (host, l) in hosted {
        if let Some(t) = host_stop(ctx, &run, &host, &l, None, None).await? {
            ctx.store.raise_launch_tokens(&l.id, t).await?;
        }
    }
    let tab = if routed(&run).is_some() {
        None
    } else {
        let tab = target(ctx, &run).await?;
        if let Some((session, launch)) = &tab {
            let block = launch.block_id.clone().unwrap_or_default();
            if alive(ctx, session, &block).await? {
                ctx.term.key(session, &block, "ctrl+c").await.map_err(rex)?;
            }
        }
        tab
    };
    // the run may have moved while a host was asked. A local stop never waits for the lock: a
    // launch here holds it, and finds the run closed
    let _guard = match remote {
        true => Some(ctx.run_locks.lock_for(run.id).lock_owned().await),
        false => None,
    };
    let run = match remote {
        true => ctx.store.get_run(run.id).await?,
        false => run,
    };
    if run.state == RunState::Closed {
        return Ok(());
    }
    if remote {
        if run.state == RunState::Spawning
            && let Some(host) = routed(&run)
        {
            return Err(still_starting(&run, host));
        }
        // a relaunch that opened meanwhile was not asked: it must not be booked as stopped
        let opened = open_on_hosts(ctx, &run).await?;
        if let Some((host, _)) = opened.iter().find(|(_, l)| !asked.contains(&l.id)) {
            return Err(still_starting(&run, host));
        }
    }
    let final_state = run.state.as_str();
    book_all(ctx, &run, Verdict::Stopped, final_state, None).await?;
    let cause = match run.state {
        RunState::Queued => Cause::Cancel,
        RunState::Failed => {
            ctx.store
                .transition(run.id, RunState::Closing, Cause::Close, None)
                .await?;
            Cause::Close
        }
        _ => Cause::Stop,
    };
    ctx.store
        .transition(run.id, RunState::Closed, cause, None)
        .await?;
    ctx.store.meta_delete(&relaunch_retry_key(run.id)).await?;
    park::clear(&*ctx.store, run.id).await?;
    ctx.store
        .set_run_verdict(run.id, Some(Verdict::Stopped))
        .await?;
    cancel_review(ctx, &run).await?;
    write_status(&run, "closed\nstopped\n");
    // what an earlier stop of this run did not get through
    for o in all_owed(ctx).await? {
        if o.run == run.id && !ctx.run_locks.call_open(&o.launch) {
            settle_and_tell(ctx, &run, &o).await;
        }
    }
    if let Some((session, launch)) = &tab
        && let Some(w) = &launch.window_id
        && let Err(e) = ctx
            .term
            .set_label(session, w, &format!("{} stopped", run.ticket))
            .await
    {
        tracing::warn!(error = %e, ticket = %run.ticket, "label update failed");
    }
    spawn::close_left_tabs(ctx, &run).await
}

/// Backoff of the `attempt`th (1-based) deferred relaunch: 1, 2, 4 ... minutes, at most 30.
pub fn relaunch_backoff_secs(attempt: u32) -> i64 {
    (60_i64 << attempt.saturating_sub(1).min(5)).min(30 * 60)
}

/// Meta key of a run's pending relaunch retry: `<attempt>:<next_at>` (unix seconds).
pub fn relaunch_retry_key(run: i64) -> String {
    format!("relaunch_retry:{run}")
}

/// Meta key of the overrides of a run's pending relaunch retry, as JSON.
pub fn relaunch_overrides_key(run: i64) -> String {
    format!("relaunch_overrides:{run}")
}

/// Parse a [`relaunch_retry_key`] value.
pub fn parse_relaunch_retry(v: &str) -> Option<(u32, i64)> {
    let (a, t) = v.split_once(':')?;
    Some((a.parse().ok()?, t.parse().ok()?))
}

/// `relaunch --replace --if-open` for the daemon's own callers (red CI, failover, the liveness
/// retry). A transient refusal (Rex unreachable, a busy lock, no capacity, I/O) keeps the run
/// as it was and schedules a retry (`relaunch_retry:<run>`, backoff 1, 2, 4 ... 30 min, driven
/// by the liveness tick); the first one of a streak files the review item `failover_relaunch`
/// once. A permanent refusal (config, unknown runtime or model, missing brief) ends the run
/// `failed` and raises NEEDS_OWNER.
///
/// Boxed, see [`spawn::launch_locked`].
pub fn relaunch_or_fail<'a>(
    ctx: &'a SpawnCtx,
    r: &'a RunRef,
    o: &'a SpawnOverrides,
) -> Pin<Box<dyn Future<Output = Result<Option<TrustTask>>> + Send + 'a>> {
    Box::pin(relaunch_or_fail_inner(ctx, r, o))
}

async fn relaunch_or_fail_inner(
    ctx: &SpawnCtx,
    r: &RunRef,
    o: &SpawnOverrides,
) -> Result<Option<TrustTask>> {
    let run = find(ctx, r).await?;
    let seen = latest(ctx, &run).await?.map(|l| l.id);
    let lock = ctx.run_locks.lock_for(run.id);
    let _guard = lock.lock().await;
    let mode = Mode {
        asked: None,
        defer: true,
        opened: None,
        claimed: None,
        force: false,
    };
    relaunch_or_fail_held(ctx, o, &run, seen, mode).await
}

/// [`relaunch_or_fail`] for a caller that holds the run's lock since before it wrote what the
/// launch takes along.
pub(crate) async fn relaunch_or_fail_locked(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let seen = latest(ctx, run).await?.map(|l| l.id);
    let mode = Mode {
        asked: None,
        defer: true,
        opened: None,
        claimed: None,
        force: false,
    };
    let o = SpawnOverrides::default();
    // the detached trust watcher of a started launch needs nothing here
    Box::pin(relaunch_or_fail_held(ctx, &o, run, seen, mode))
        .await
        .map(drop)
}

/// [`relaunch_or_fail`] for a caller that must not wait for the launch: `guard` is the run's
/// lock, taken by the caller, and it moves into the task that does the whole of it (see
/// [`spawn::detach`]). Returns once only opencode's first message is left to wait for.
pub(crate) async fn relaunch_or_fail_detached(
    ctx: &SpawnCtx,
    run: &RunRow,
    o: SpawnOverrides,
    guard: tokio::sync::OwnedMutexGuard<()>,
) -> Result<()> {
    // the pass drops what this returns, and no task logs it before one is started
    let seen = latest(ctx, run)
        .await
        .inspect_err(|e| tracing::warn!(run = run.id, error = %e, "relaunch retry not started"))?
        .map(|l| l.id);
    let (id, run) = (run.id, run.clone());
    let work = move |ctx: SpawnCtx, opened| async move {
        let mode = Mode {
            asked: None,
            defer: true,
            opened: Some(opened),
            claimed: None,
            force: false,
        };
        // the detached trust watcher of a started launch needs nothing here
        Box::pin(relaunch_or_fail_held(&ctx, &o, &run, seen, mode))
            .await
            .map(drop)
    };
    spawn::detach(ctx, id, guard, "relaunch retry failed", work)
        .await
        .map(drop)
}

/// [`relaunch_or_fail`] with the run's lock already held: the launch and what it leaves behind
/// (retry key, `failed`, items) are one step under it.
pub(crate) async fn relaunch_or_fail_held(
    ctx: &SpawnCtx,
    o: &SpawnOverrides,
    run: &RunRow,
    seen: Option<String>,
    mode: Mode,
) -> Result<Option<TrustTask>> {
    let id = run.id;
    let detached = mode.opened.is_some();
    let launch = relaunch_held(ctx, run, seen, true, true, o, mode, None, None);
    let launched = match detached {
        false => launch.await,
        true => match AssertUnwindSafe(launch).catch_unwind().await {
            Ok(res) => res,
            Err(panic) => {
                // the payload is not `Sync`: it must not be borrowed across the read
                let panic = std::sync::Mutex::new(panic);
                // before the run was claimed it is a failed try like any other, or the due
                // key would start it again at every tick
                if ctx.store.get_run(id).await?.state == RunState::Spawning {
                    resume_unwind(panic.into_inner().unwrap_or_else(|p| p.into_inner()));
                }
                Err(Error::Terminal("the launch panicked".to_owned()))
            }
        },
    };
    // by id: a run closed meanwhile may have been followed by another one of the ticket
    let e = match launched {
        Ok(v) => {
            ctx.store.meta_delete(&relaunch_retry_key(id)).await?;
            return Ok(v);
        }
        Err(e) => e,
    };
    let run = ctx.store.get_run(id).await?;
    if !matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    ) {
        return Err(e);
    }
    let key = relaunch_retry_key(run.id);
    let attempt = match ctx.store.meta_get(&key).await? {
        Some(v) => parse_relaunch_retry(&v).map_or(1, |(n, _)| n.saturating_add(1)),
        None => 1,
    };
    // a login that keeps timing out is not retried for ever; other failures are not counted
    let timeouts = match e {
        Error::LoginTimeout(_) => Some(spawn::login_tries(ctx, run.id).await?.saturating_add(1)),
        _ => None,
    };
    let max = (ctx.cfg_for)(&run.project).liveness.relaunch_max;
    let gave_up = timeouts.is_some_and(|n| n >= max);
    if e.is_transient() && !gave_up {
        let next_at = ctx.clock.now().as_second() + relaunch_backoff_secs(attempt);
        ctx.store
            .meta_set(&key, &format!("{attempt}:{next_at}"))
            .await?;
        if let Some(n) = timeouts {
            let key = spawn::login_retry_key(run.id);
            ctx.store.meta_set(&key, &format!("{n}:{next_at}")).await?;
        }
        // the retry relaunches the same way; a new streak forgets an old one's overrides
        let saved = relaunch_overrides_key(run.id);
        if *o != SpawnOverrides::default() {
            let json = serde_json::to_string(o).map_err(|e| Error::Other(e.to_string()))?;
            ctx.store.meta_set(&saved, &json).await?;
        } else if attempt == 1 {
            ctx.store.meta_delete(&saved).await?;
        }
        if attempt == 1 {
            let text = format!("relaunch failed, retrying with backoff: {e}");
            let reason = crate::reviewq::Reason::FailoverRelaunch.as_str();
            // one notice per streak
            let once = format!("{reason}/{next_at}");
            if crate::link::worker::hub_notice(&*ctx.store, run.id, &once, reason, &text)
                .await?
                .is_none()
                && let Err(err) = crate::reviewq::daemon_item(
                    &ctx.hub,
                    Some(&run),
                    &run.project,
                    &run.ticket,
                    reason,
                    &text,
                    None,
                )
                .await
            {
                tracing::warn!(error = %err, "filing the relaunch item failed");
            }
        }
        return Ok(None);
    }
    ctx.store.meta_delete(&key).await?;
    ctx.store
        .meta_delete(&spawn::login_retry_key(run.id))
        .await?;
    let text = match timeouts.filter(|_| gave_up) {
        Some(n) => format!("spawn failed: {e}, {n} timeouts"),
        None => format!("relaunch refused: {e}"),
    };
    if gave_up {
        write_status(&run, &format!("failed\n{text}\n"));
    }
    let failed = ctx
        .store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some(text.clone()))
        .await?;
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        &failed,
        "relaunch_refused",
        &text,
    )
    .await?;
    Err(e)
}

/// Whether the run still has the 0.4.x open guard: an empty `secrets_allow` that allows every
/// op reference. An adopted bash run keeps it in the `secrets_allow` file instead.
fn legacy_open_guard(run_dir: &Path) -> bool {
    if let Some(spec) = crate::guard::read_spec(run_dir) {
        return spec.legacy_open();
    }
    std::fs::read_to_string(run_dir.join("secrets_allow")).is_ok_and(|t| {
        let (allow, closed) = crate::guard::parse_allow(&t);
        allow.is_empty() && !closed
    })
}

/// Every relaunch fails closed: a 0.4.x open guard is closed before the new launch.
pub(crate) fn close_legacy_guard(run_dir: &Path, fleet_bin: &Path) -> Result<()> {
    if !legacy_open_guard(run_dir) {
        return Ok(());
    }
    if let Some(mut spec) = crate::guard::read_spec(run_dir) {
        spec.secrets_closed = true;
        return crate::guard::write_run_files(run_dir, &spec, fleet_bin);
    }
    let path = run_dir.join("secrets_allow");
    let io = |e| Error::Io {
        path: path.clone(),
        source: e,
    };
    let text = std::fs::read_to_string(&path).map_err(io)?;
    std::fs::write(&path, format!("{}\n{text}", crate::guard::CLOSED_MARKER)).map_err(io)
}

/// Warning for a relaunch of a run opened by 0.4.x with an empty `secrets_allow`: from the
/// relaunch on its op references are denied. `None` for any other run.
pub fn relaunch_secrets_warning(run_dir: &str) -> Option<&'static str> {
    legacy_open_guard(Path::new(run_dir))
        .then_some("secrets_allow is empty: op references are denied from this relaunch on")
}

/// Reopen a run: a failed run (`Relaunch`), a running or blocked one with `replace`
/// (`RelaunchReplace`: the old tab closes, its launch is booked `relaunched`), or a queued one
/// from its row (never booked). Overrides replace the stored runtime, persona, model, effort;
/// exec may only tighten. `if_open` makes a closed run a silent no-op. Returns the trust
/// watcher of the new launch, when one started.
pub async fn relaunch(
    ctx: &SpawnCtx,
    r: &RunRef,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
) -> Result<Option<TrustTask>> {
    relaunch_inner(ctx, r, replace, if_open, o, false, None, None).await
}

/// A manual relaunch that starts at once, over the worker limit: [`relaunch`], but refused with
/// the battery no-spawn reason while it holds, as the queue does, unless `force`. Only a
/// relaunch that would start a launch is refused.
pub async fn relaunch_manual(
    ctx: &SpawnCtx,
    r: &RunRef,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    force: bool,
) -> Result<Option<TrustTask>> {
    let done = relaunch_gated(ctx, r, replace, if_open, o, force, None, None).await?;
    Ok(done.trust)
}

/// What a manual relaunch started and has to say.
#[derive(Default)]
pub struct Relaunched {
    pub trust: Option<TrustTask>,
    /// Lines for the operator, safe to print.
    pub notes: Vec<String>,
    /// The run has no slot and waits in the queue: why.
    pub queued: Option<String>,
}

/// `relaunch --host`: [`relaunch`] on `host` (`local` is the hub), moving the run there first
/// when it is elsewhere. Moving needs no `replace` and works while the old host is down: the
/// old launch ends here, and its host stops the worker when it hears of it. No `force` gets
/// past the target's placement rules, only past the battery of this machine.
pub async fn relaunch_to(
    ctx: &SpawnCtx,
    r: &RunRef,
    host: &str,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    force: bool,
) -> Result<Relaunched> {
    relaunch_gated(ctx, r, replace, if_open, o, force, Some(host), None).await
}

/// The relaunch a person asked for: [`relaunch_manual`], or [`relaunch_to`] with a `host`.
/// With a `gate`, a run that holds no slot yet goes to the queue first and starts only when
/// the queue gives it one; a run with a live slot keeps it. No `gate` is `--force`.
#[allow(clippy::too_many_arguments)]
pub async fn relaunch_gated(
    ctx: &SpawnCtx,
    r: &RunRef,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    force: bool,
    host: Option<&str>,
    gate: Option<&dyn SlotGate>,
) -> Result<Relaunched> {
    let waiting = Arc::default();
    relaunch_watched(
        ctx, r, replace, if_open, o, force, host, gate, None, waiting,
    )
    .await
}

/// [`relaunch_gated`] that tells `claimed` once nothing can refuse it any more.
#[allow(clippy::too_many_arguments)]
async fn relaunch_watched(
    ctx: &SpawnCtx,
    r: &RunRef,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    force: bool,
    host: Option<&str>,
    gate: Option<&dyn SlotGate>,
    claimed: Option<oneshot::Sender<Vec<String>>>,
    waiting: Arc<AtomicBool>,
) -> Result<Relaunched> {
    if !force {
        let run = find(ctx, r).await?;
        // the battery of this machine says nothing about a worker host
        let will_launch = match host {
            Some(host) => {
                let cfg = (ctx.cfg_for)(&run.project);
                let hub = host == "local" || Some(host) == cfg.machine.name.as_deref();
                hub && run.state != RunState::Closed
            }
            None => {
                routed(&run).is_none()
                    && !queued_for_elsewhere(ctx, &run)
                    && match run.state {
                        RunState::Queued | RunState::Failed => true,
                        RunState::Running | RunState::Blocked | RunState::Review => replace,
                        _ => false,
                    }
            }
        };
        if will_launch && let Some(why) = crate::queue::no_spawn_reason_now(&*ctx.store).await? {
            return Err(spawns_paused(&run, &why));
        }
    }
    let mut manual = Manual {
        gate,
        force,
        waiting,
        wait: None,
        queued: None,
        claimed: claimed.map(|tx| Claimed {
            notes: Vec::new(),
            tx,
        }),
    };
    let mut notes = Vec::new();
    let to = host.map(|h| (h, &mut notes));
    let trust = relaunch_inner(ctx, r, replace, if_open, o, false, to, Some(&mut manual)).await?;
    Ok(Relaunched {
        trust,
        notes,
        queued: manual.queued,
    })
}

/// What the daemon answers a `relaunch` with.
pub enum RelaunchAnswer {
    Done(Relaunched),
    /// The launch goes on in a task of its own; a failure shows in the run.
    Launching(Vec<String>),
}

/// [`relaunch_gated`] for the daemon: refusals come back at once, and a launch that takes more
/// than `wait` goes on by itself. A run whose launch is under way gets no second one.
pub async fn relaunch_answering(
    ctx: &SpawnCtx,
    p: RelaunchParams,
    gate: Option<Arc<dyn SlotGate>>,
    wait: Duration,
) -> Result<RelaunchAnswer> {
    let asked = tokio::time::Instant::now();
    let found = find(ctx, &p.run).await.ok();
    let id = found.as_ref().map(|r| r.id);
    let mine = id.map(|id| ctx.run_locks.relaunching(id));
    if let Some(run) = &found {
        let other = match &mine {
            Some(Err(waiting)) => Some(*waiting),
            _ => None,
        };
        let spawning =
            run.state == RunState::Spawning && ctx.run_locks.lock_for(run.id).try_lock().is_err();
        if other.is_some() || spawning {
            // nothing this call asks for would reach that launch: say so, never drop it
            if p.force || p.replace || p.host.is_some() || !plain(&p.overrides) {
                return Err(err(format!(
                    "{} has a launch or relaunch under way, the flags of this one are not \
                     applied: try again in a moment",
                    run.ticket
                )));
            }
            return Ok(match other {
                Some(true) => RelaunchAnswer::Done(waits_for_a_slot(Vec::new())),
                _ => RelaunchAnswer::Launching(Vec::new()),
            });
        }
    }
    let mine = mine.and_then(|m| m.ok());
    let waiting = mine.as_ref().map(|m| m.waiting.clone()).unwrap_or_default();
    let slot_wait = waiting.clone();
    let (tx, claimed) = oneshot::channel();
    let owned = ctx.clone();
    let work = async move {
        let _mine = mine;
        let work = Box::pin(relaunch_watched(
            &owned,
            &p.run,
            p.replace,
            p.if_open,
            &p.overrides,
            p.force,
            p.host.as_deref(),
            gate.as_deref(),
            Some(tx),
            waiting,
        ));
        let res = match AssertUnwindSafe(work).catch_unwind().await {
            Ok(res) => res,
            Err(_) => match id {
                Some(id) => Err(spawn::fail_panicked(&owned, id).await),
                None => Err(err("the launch panicked".to_owned())),
            },
        };
        if let Err(e) = &res {
            tracing::warn!(ticket = %p.run.ticket, error = %e, "relaunch failed");
        }
        res
    };
    let Some(mut task) = ctx.run_locks.spawn_launch(work) else {
        return Err(err("fleetd is shutting down".to_owned()));
    };
    let slow = async {
        // dropped unsent: the relaunch ends without a claim, and `task` has its answer
        let Ok(notes) = claimed.await else {
            return std::future::pending().await;
        };
        tokio::time::sleep_until(asked + wait).await;
        notes
    };
    tokio::select! {
        biased;
        res = &mut task => {
            let done = res.map_err(|e| err(format!("launch task: {e}")))??;
            Ok(RelaunchAnswer::Done(done))
        }
        notes = slow => Ok(match slot_wait.load(Ordering::SeqCst) {
            true => RelaunchAnswer::Done(waits_for_a_slot(notes)),
            false => RelaunchAnswer::Launching(notes),
        }),
    }
}

/// The answer for a run that is queued and whose turn in the queue has not come yet.
fn waits_for_a_slot(notes: Vec<String>) -> Relaunched {
    Relaunched {
        trust: None,
        notes,
        queued: Some("waiting: for the queue to give it a slot".into()),
    }
}

/// No override that a launch already under way could miss.
fn plain(o: &SpawnOverrides) -> bool {
    o.runtime.is_none()
        && o.persona.is_none()
        && o.model.is_none()
        && o.effort.is_none()
        && o.exec.is_none()
        && o.account.is_none()
        && o.resume_session.is_none()
}

/// A manual relaunch on its way through [`relaunch_held`].
struct Manual<'a> {
    gate: Option<&'a dyn SlotGate>,
    force: bool,
    /// Set from when the run is queued until the gate answers.
    waiting: Arc<AtomicBool>,
    /// The run was put in the queue: it now asks `gate` for a slot, without its lock.
    wait: Option<RunId>,
    queued: Option<String>,
    claimed: Option<Claimed>,
}

/// Kept with the state change a manual relaunch makes.
pub const ASKED: &str = "asked by fleet relaunch";

/// `spawn --force`: start the queued run now, over the worker limit. A run that only another
/// machine may start goes to the front of the queue instead.
pub async fn force_start(ctx: &SpawnCtx, id: RunId) -> Result<()> {
    let run = ctx.store.get_run(id).await?;
    if run.state != RunState::Queued {
        return Ok(());
    }
    if queued_for_elsewhere(ctx, &run) {
        return jump_queue(ctx, &run).await;
    }
    let lock = ctx.run_locks.lock_for(id);
    let work = move |ctx: SpawnCtx, opened| async move {
        let mode = Mode {
            asked: Some("asked by fleet spawn --force"),
            defer: false,
            opened: Some(opened),
            claimed: None,
            force: true,
        };
        let o = SpawnOverrides::default();
        spawn::launch_held(&ctx, id, Cause::Scheduler, mode, &o)
            .await
            .map(drop)
    };
    // Not awaited: a queue pass may hold the run's lock, and `detach` returns only once the tab
    // is open; either can outlast the caller's read timeout. The run is recorded already, and a
    // failed start shows in its state.
    let owned = ctx.clone();
    tokio::spawn(async move {
        let guard = lock.lock_owned().await;
        if let Err(e) = spawn::detach(&owned, id, guard, "forced launch failed", work).await {
            tracing::warn!(run = id, error = %e, "forced launch failed");
        }
    });
    Ok(())
}

async fn jump_queue(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let params = RunParams {
        priority: Some(run.priority.max(0).saturating_add(1)),
        ..Default::default()
    };
    ctx.store.update_run_params(run.id, params).await?;
    Ok(())
}

/// Put the run in the queue for a manual relaunch that needs a slot: its old tabs on this
/// machine close, and the queue owns it from here.
async fn queue_for_slot(ctx: &SpawnCtx, id: RunId, o: &SpawnOverrides) -> Result<()> {
    let run = ctx.store.get_run(id).await?;
    if let Some(account) = &o.account
        && !o.unpinned
    {
        ctx.store.set_run_account(id, Some(account)).await?;
    }
    // before the run shows as queued: a pass must not see it unpinned
    let key = crate::queue::owner_relaunch_key(id);
    let host = run.host.as_deref().unwrap_or("");
    ctx.store.meta_set(&key, host).await?;
    // the owner asks now: no login backoff holds it
    ctx.store.meta_delete(&spawn::login_retry_key(id)).await?;
    if run.state == RunState::Queued {
        return Ok(());
    }
    if run.host.is_none() {
        let cfg = (ctx.cfg_for)(&run.project);
        let launches = ctx.store.list_launches(id).await?;
        spawn::retire_hub_tabs(ctx, &cfg, &run, &launches).await?;
    }
    let note = Some(ASKED.to_owned());
    if run.state == RunState::Failed {
        ctx.store
            .transition(id, RunState::Queued, Cause::Relaunch, note)
            .await?;
    } else {
        ctx.store
            .transition(id, RunState::Spawning, Cause::RelaunchReplace, note)
            .await?;
        ctx.store
            .transition(id, RunState::Queued, Cause::SpawnAborted, None)
            .await?;
    }
    write_status(&run, "queued\n");
    ctx.store.meta_delete(&relaunch_retry_key(id)).await?;
    ctx.store
        .meta_delete(&crate::liveness::spawn_recovery_key(id))
        .await
}

/// Ask for a slot for a run [`queue_for_slot`] queued, and launch it when it gets one.
async fn start_when_free(
    ctx: &SpawnCtx,
    id: RunId,
    o: &SpawnOverrides,
    manual: &mut Manual<'_>,
) -> Result<Option<TrustTask>> {
    let Some(gate) = manual.gate else {
        return Ok(None);
    };
    // no lock of the run is held: the pass starts other runs, each under its own
    let claim = gate.claim(id).await;
    manual.waiting.store(false, Ordering::SeqCst);
    if !claim? {
        let run = ctx.store.get_run(id).await?;
        if run.state == RunState::Queued {
            manual.queued = Some(run.waiting_reason.unwrap_or_else(|| "queued".into()));
        }
        return Ok(None);
    }
    let lock = ctx.run_locks.lock_for(id);
    let _guard = lock.lock().await;
    let mode = Mode {
        asked: Some(ASKED),
        defer: false,
        opened: None,
        claimed: None,
        force: false,
    };
    let trust = spawn::launch_held(ctx, id, Cause::Scheduler, mode, o).await?;
    let run = ctx.store.get_run(id).await?;
    if run.state == RunState::Failed {
        // the queue's launch fails the run quietly: the caller hears why
        let status = std::fs::read_to_string(Path::new(&run.run_dir).join("status"));
        let why = status
            .ok()
            .and_then(|s| s.lines().nth(1).map(str::to_owned));
        return Err(err(why.unwrap_or_else(|| "spawn failed".into())));
    }
    if run.state == RunState::Queued {
        manual.queued = Some(run.waiting_reason.unwrap_or_else(|| "queued".into()));
    }
    Ok(trust)
}

fn spawns_paused(run: &RunRow, why: &str) -> Error {
    err(format!(
        "{} not relaunched, spawns are paused: {why} (pass --force to launch anyway)",
        run.ticket
    ))
}

/// [`relaunch`] under the run's lock for the whole retire-and-launch. Relaunches that raced for
/// the lock do not stack: one that waited while another relaunch started a launch of the run
/// is satisfied by it and does nothing. `defer` is `relaunch_or_fail`'s transient handling;
/// `to` is the machine of [`relaunch_to`] and its notes.
#[allow(clippy::too_many_arguments)]
async fn relaunch_inner(
    ctx: &SpawnCtx,
    r: &RunRef,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    defer: bool,
    to: Option<(&str, &mut Vec<String>)>,
    mut manual: Option<&mut Manual<'_>>,
) -> Result<Option<TrustTask>> {
    let run = find(ctx, r).await?;
    let seen = latest(ctx, &run).await?.map(|l| l.id);
    let lock = ctx.run_locks.lock_for(run.id);
    let guard = lock.lock().await;
    let mode = Mode {
        asked: manual.is_some().then_some(ASKED),
        defer,
        opened: None,
        claimed: None,
        force: manual.as_deref().is_some_and(|m| m.force),
    };
    let slot = manual.as_deref_mut();
    let trust = relaunch_held(ctx, &run, seen, replace, if_open, o, mode, to, slot).await?;
    drop(guard);
    if let Some(manual) = manual {
        if let Some(id) = manual.wait {
            // the queue owns the run now, whatever it answers
            manual.waiting.store(true, Ordering::SeqCst);
            if let Some(claimed) = manual.claimed.take() {
                claimed.send();
            }
            return start_when_free(ctx, id, o, manual).await;
        }
        // held back by the launch itself (an account, a slow login)
        let now = ctx.store.get_run(run.id).await?;
        if manual.queued.is_none() && now.state == RunState::Queued {
            manual.queued = now.waiting_reason;
        }
    }
    Ok(trust)
}

/// [`relaunch_inner`] with the run's lock already held. `run` and `seen`, its latest launch,
/// are from before the lock was asked for.
#[allow(clippy::too_many_arguments)]
async fn relaunch_held(
    ctx: &SpawnCtx,
    run: &RunRow,
    seen: Option<String>,
    replace: bool,
    if_open: bool,
    o: &SpawnOverrides,
    mut mode: Mode,
    to: Option<(&str, &mut Vec<String>)>,
    mut manual: Option<&mut Manual<'_>>,
) -> Result<Option<TrustTask>> {
    let defer = mode.defer;
    let now_latest = latest(ctx, run).await?.map(|l| l.id);
    if seen != now_latest && to.is_none() {
        // another relaunch started a launch while this one waited: it satisfies a plain
        // relaunch, but never swallows overrides (model, runtime, persona, effort, exec,
        // account, session): those are applied by relaunching under the lock again
        if plain(o) {
            return Ok(None);
        }
    }
    // the run the lock is for: the ticket may have a newer one by now
    let run = ctx.store.get_run(run.id).await?;
    if run.state == RunState::Closed {
        if if_open {
            return Ok(None);
        }
        return Err(err(format!(
            "{} is closed: spawn it again with {} spawn",
            run.ticket,
            crate::BIN_NAME
        )));
    }
    let cfg = (ctx.cfg_for)(&run.project);
    if to.is_some() && matches!(run.state, RunState::Spawning | RunState::Closing) {
        return Err(err(format!(
            "{} is {}: cannot relaunch",
            run.ticket,
            run.state.as_str()
        )));
    }
    let (moving, stay, notes) = match to {
        // boxed, as below: every relaunch would carry these futures on its stack
        Some((host, notes)) => {
            let plan = Box::pin(relocate::plan(ctx, &cfg, &run, host, o)).await?;
            (plan.go, Some(plan.stay), Some(notes))
        }
        None => (None, None, None),
    };
    // the operator named the machine: that replaces the live worker
    let replace = replace || moving.is_some();
    let will_launch = match run.state {
        RunState::Queued | RunState::Failed => true,
        RunState::Running | RunState::Blocked | RunState::Review => replace,
        _ => false,
    };
    // the queue pass places it: it never starts here
    let stays_queued = moving.is_none() && queued_for_elsewhere(ctx, &run);
    // an away host is told to the caller before anything about the run changes
    if will_launch
        && moving.is_none()
        && run.state != RunState::Queued
        && let Some(host) = routed(&run)
    {
        ready(ctx, &run, host).await?;
    }
    if will_launch && o.exec.is_none() {
        // the run keeps its level, but the project may have excluded its host since spawn
        spawn::resolve_exec(&cfg, &run.project, run.exec, run.exec_host.as_deref(), None)?;
    }
    // the operator replacing a live worker: ask for the account first, a hold must not cost it
    // its tab. The daemon's own relaunches (`defer`) are queued by the hold instead: nothing
    // else would come back for them.
    if !defer
        && replace
        && moving.is_none()
        && matches!(
            run.state,
            RunState::Running | RunState::Blocked | RunState::Review
        )
        && spawn::live_launch(ctx, &run).await?.is_some()
    {
        let runtime = o.runtime.as_deref().or(run.runtime.as_deref());
        let runtime = runtime.unwrap_or(&cfg.defaults.runtime);
        let requested = o
            .account
            .as_deref()
            .or_else(|| spawn::sticky_account(&cfg, runtime, run.account.as_deref()));
        if let Pick::Hold(reason) =
            spawn::pick_account(ctx, &cfg, &run.project, runtime, requested).await?
        {
            return Err(Error::Held(reason));
        }
    }
    let cause = match run.state {
        RunState::Queued => Cause::Scheduler,
        RunState::Failed => Cause::Relaunch,
        RunState::Running | RunState::Blocked if replace => Cause::RelaunchReplace,
        RunState::Review if replace => Cause::RelaunchReplace,
        RunState::Running | RunState::Blocked | RunState::Review => {
            return Err(err(format!(
                "{} is {}: pass --replace to close its tab and start a new launch",
                run.ticket,
                run.state.as_str()
            )));
        }
        s => {
            return Err(err(format!(
                "{} is {}: cannot relaunch",
                run.ticket,
                s.as_str()
            )));
        }
    };
    if let Some(rt) = &o.runtime
        && !cfg.runtimes.contains_key(rt)
    {
        return Err(err(format!("unknown runtime {rt:?}")));
    }
    let (exec, exec_host) = match &o.exec {
        Some(s) => {
            let (level, host) = spawn::resolve_exec(
                &cfg,
                &run.project,
                run.exec,
                run.exec_host.as_deref(),
                Some(s),
            )?;
            (Some(level), host)
        }
        None => (None, None),
    };
    // a runtime switch without a model starts the new runtime on its own default
    let model = match (&o.model, &o.runtime) {
        (None, Some(rt)) if run.runtime.as_deref() != Some(rt.as_str()) => {
            let persona = o.persona.as_deref().or(run.persona.as_deref());
            let persona = persona.unwrap_or(&cfg.defaults.persona);
            match crate::opencode::driver::default_model_for(&cfg, persona, rt) {
                Some(m) => Some(m),
                None if rt == "opencode" => {
                    return Err(err(
                        "opencode needs a model: pass --model or set opencode.default_model",
                    ));
                }
                None => None,
            }
        }
        _ => o.model.clone(),
    };
    // The guard must follow the tightened level (and host), not the one spawn wrote. It keeps the
    // run's own secrets_allow (never the project's, which may be wider now) and its block list
    // grows by the new level's.
    let new_guard = match exec {
        Some(level) => {
            let run_dir = Path::new(&run.run_dir);
            let Some(old) = crate::guard::read_spec(run_dir) else {
                return Err(err(
                    "run has no guard file; close and respawn to change exec",
                ));
            };
            let mut spec = spawn::guard_spec(&cfg, level, exec_host.clone());
            spec.secrets_allow = old.secrets_allow;
            spec.secrets_closed = true;
            for b in old.block {
                if !spec.block.contains(&b) {
                    spec.block.push(b);
                }
            }
            Some(spec)
        }
        None => None,
    };
    if exec.is_some()
        || o.runtime.is_some()
        || o.persona.is_some()
        || o.model.is_some()
        || o.effort.is_some()
    {
        ctx.store
            .update_run_params(
                run.id,
                RunParams {
                    exec,
                    exec_host: exec_host.clone(),
                    runtime: o.runtime.clone(),
                    persona: o.persona.clone(),
                    model,
                    effort: o.effort.clone(),
                    ..Default::default()
                },
            )
            .await?;
    }
    if let Some(spec) = &new_guard {
        crate::guard::write_run_files(Path::new(&run.run_dir), spec, &ctx.paths.fleet_bin)?;
    }
    // only now: a refused override leaves the review as it was
    if run.state == RunState::Review {
        resume_from_review(ctx, &run).await?;
    }
    // A manual relaunch retires a stale failure kind (`relaunch_cap`, `process_exited`).
    ctx.store.set_fail_kind(run.id, None).await?;
    ctx.store.set_limited_until(run.id, None).await?;
    // a move writes it down when the run is there
    if let Some(stay) = stay.as_ref().filter(|_| moving.is_none()) {
        Box::pin(stay.save(ctx, &run)).await?;
    }
    if stays_queued {
        if let Some(account) = &o.account
            && !o.unpinned
        {
            ctx.store.set_run_account(run.id, Some(account)).await?;
        }
        jump_queue(ctx, &run).await?;
        if let Some(manual) = manual {
            manual.queued = Some(format!(
                "waiting: first in the queue, it starts when {} can take it",
                hosts_of(ctx, &run)
            ));
        }
        return Ok(None);
    }
    let mut claimed = manual.as_deref_mut().and_then(|m| m.claimed.take());
    // a run that holds a slot exchanges it; any other one asks the queue for one. A move to a
    // worker host was checked against its room already
    let waits = manual.filter(|m| {
        let to_hub = moving.as_ref().map(|go| go.to_hub());
        m.gate.is_some() && to_hub.unwrap_or_else(|| !crate::queue::holds_slot(&run))
    });
    // a placed run's reply may come late or after a restart: where the run came from is stored.
    // A queued run keeps what the command that queued it said.
    let origin = spawn::from_review_key(run.id);
    let placed = run.host.is_some() && run.state != RunState::Queued;
    if let (Some(m), Some(stay), Some(notes)) = (&moving, &stay, notes) {
        // no worker is left on the new machine for a failed launch to go back to
        ctx.store.meta_delete(&origin).await?;
        if let Err(e) = Box::pin(relocate::apply(ctx, &cfg, &run, m, stay, notes)).await {
            return Err(Box::pin(relocate::broken(ctx, run.id, notes, e)).await);
        }
        if let Some(c) = &mut claimed {
            c.notes.clone_from(notes);
        }
        if let Some(manual) = waits {
            if let Err(e) = Box::pin(queue_for_slot(ctx, run.id, o)).await {
                return Err(Box::pin(relocate::stranded(ctx, run.id, m, notes, e)).await);
            }
            manual.wait = Some(run.id);
            manual.claimed = claimed;
            return Ok(None);
        }
        mode.claimed = claimed;
        let launched = spawn::launch_held(ctx, run.id, cause, mode, o).await;
        return match launched {
            Ok(trust) => Ok(trust),
            Err(e) => Err(Box::pin(relocate::stranded(ctx, run.id, m, notes, e)).await),
        };
    }
    if placed && run.state == RunState::Review {
        ctx.store.meta_set(&origin, "1").await?;
    } else if placed {
        ctx.store.meta_delete(&origin).await?;
    }
    if let Some(manual) = waits {
        Box::pin(queue_for_slot(ctx, run.id, o)).await?;
        manual.wait = Some(run.id);
        manual.claimed = claimed;
        return Ok(None);
    }
    mode.claimed = claimed;
    let launched = spawn::launch_held(ctx, run.id, cause, mode, o).await;
    // refused before the claim: nothing is left to settle
    if launched.is_err() && placed {
        ctx.store.meta_delete(&origin).await?;
    }
    launched
}

/// A queued run that only another machine may start: placed, asked for one by `spawn --host`,
/// or of a project that gives its runs to worker hosts only.
fn queued_for_elsewhere(ctx: &SpawnCtx, run: &RunRow) -> bool {
    let cfg = (ctx.cfg_for)(&run.project);
    let name = cfg.machine.name.as_deref();
    let layers: Vec<_> = [&cfg.requires]
        .into_iter()
        .chain(run.requires.iter().map(|g| &g.requires))
        .collect();
    let workers = cfg
        .hosts
        .iter()
        .filter(|h| h.role == crate::config::HostRole::Worker);
    run.state == RunState::Queued
        && (routed(run).is_some()
            || crate::queue::asked_elsewhere(run, name).is_some()
            || !crate::placement::hub_is_candidate(&layers, workers, name))
}

/// The machines a run that [`queued_for_elsewhere`] holds may start on, for the owner to read.
fn hosts_of(ctx: &SpawnCtx, run: &RunRow) -> String {
    if let Some(host) = routed(run) {
        return host.to_owned();
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let asked = run.requires.iter().rev();
    asked
        .filter_map(|g| g.requires.hosts.as_ref())
        .next()
        .or(cfg.requires.hosts.as_ref())
        .map_or_else(|| "its host".into(), |l| l.join(", "))
}

/// Close a run: the worker's `done` (closing) or any open state goes to closed through
/// closing; a queued run is cancelled (nothing to book). Every unbooked launch gets its outcome
/// once; `*.log` files in the run dir are redacted; the tab closes; `brief.md` and `report.md`
/// stay. Returns the tab that could not be closed (id and why); the run is closed all the same.
///
/// Boxed, see [`spawn::launch_locked`].
pub fn close<'a>(
    ctx: &'a SpawnCtx,
    r: &'a RunRef,
    verdict: Verdict,
    note: Option<&'a str>,
) -> Pin<Box<dyn Future<Output = Result<Option<String>>> + Send + 'a>> {
    Box::pin(close_inner(ctx, r, verdict, note))
}

async fn close_inner(
    ctx: &SpawnCtx,
    r: &RunRef,
    verdict: Verdict,
    note: Option<&str>,
) -> Result<Option<String>> {
    let mut run = find(ctx, r).await?;
    // a run with business on a host is closed under its lock: no reply of a launch and no
    // queue pass acts on it until every stop is booked
    let remote = match run.state {
        RunState::Spawning => routed(&run).is_some(),
        RunState::Queued => {
            !open_on_hosts(ctx, &run).await?.is_empty()
                || all_owed(ctx).await?.iter().any(|o| o.run == run.id)
        }
        _ => false,
    };
    let _guard = match remote {
        true => Some(ctx.run_locks.lock_for(run.id).lock_owned().await),
        false => None,
    };
    if remote {
        run = ctx.store.get_run(run.id).await?;
    }
    let final_state = run.state.as_str();
    // the launches whose stop was not confirmed, and why
    let mut lost = Vec::new();
    match run.state {
        RunState::Closed => return Err(closed(&run.ticket)),
        RunState::Queued => {
            // Cancel first: a run the owner asked to close must never be launchable, even when
            // booking its launches fails below. A run that never ran has nothing to book.
            let has_launches = !ctx.store.list_launches(run.id).await?.is_empty();
            // a worker left open on a host is asked first: the transition says how it went
            lost = stop_on_hosts(ctx, &run, resolve_verdict(verdict, &run), note, false).await?;
            ctx.store
                .transition(run.id, RunState::Closed, Cause::Cancel, joined(note, &lost))
                .await?;
            write_status(&run, "closed\ncancelled\n");
            if !has_launches {
                enqueue_close_state(ctx, &run, verdict).await;
                return Ok(None);
            }
        }
        RunState::Closing => {}
        RunState::Spawning => {
            let owed = all_owed(ctx).await?;
            let to_closed = async {
                // recorded first: once the run is closed, nothing else knows of a worker on a host
                owe_on_hosts(ctx, &run, resolve_verdict(verdict, &run)).await?;
                // no worker yet: stop opening the tab (launch sees the closed state)
                ctx.store
                    .transition(run.id, RunState::Closed, Cause::Stop, None)
                    .await
            };
            if let Err(e) = to_closed.await {
                if ctx.store.get_run(run.id).await?.state == RunState::Closed {
                    return Err(e);
                }
                // the run goes on: a later start must not stop its worker
                for o in all_owed(ctx).await? {
                    if o.run == run.id && !owed.iter().any(|x| x.launch == o.launch) {
                        clear_owed_stop(ctx, &o.launch).await?;
                    }
                }
                return Err(e);
            }
        }
        _ => {
            ctx.store
                .transition(run.id, RunState::Closing, Cause::Close, None)
                .await?;
        }
    }
    // a worker's `done` already stored its verdict; an explicit one given here wins
    let run = ctx.store.get_run(run.id).await?;
    let verdict = resolve_verdict(verdict, &run);
    // the hub window is picked before booking ends the launches
    let tab = hub_tab(ctx, &run).await?;
    // a first launch still in its call gets its stop from the task that waits for the reply
    if final_state != "queued" {
        let opened_only = final_state == "spawning";
        lost = stop_on_hosts(ctx, &run, verdict, note, opened_only).await?;
    }
    let note = joined(note, &lost);
    book_all(ctx, &run, verdict, final_state, note.as_deref()).await?;
    ctx.store.set_run_verdict(run.id, Some(verdict)).await?;
    ctx.store.meta_delete(&relaunch_retry_key(run.id)).await?;
    park::clear(&*ctx.store, run.id).await?;
    cancel_review(ctx, &run).await?;
    redact_logs(Path::new(&run.run_dir));
    let mut tab_open = None;
    if let Some((session, l)) = tab
        && let Some(w) = &l.window_id
        && let Err(e) = ctx.term.close_window(&session, w).await
        // a tab that is already gone is closed
        && !matches!(e, RexError::NotFound { .. })
    {
        tracing::warn!(error = %e, ticket = %run.ticket, "closing the tab failed");
        tab_open = Some(format!("{w}: {e}"));
    }
    // only after the tab is gone: the live opencode keeps its db and shim until then
    if run.runtime.as_deref() == Some("opencode") {
        crate::opencode::driver::remove_private_dirs(Path::new(&run.run_dir));
    }
    let now = ctx.store.get_run(run.id).await?;
    if now.state == RunState::Closing {
        ctx.store
            .transition(run.id, RunState::Closed, Cause::Close, note)
            .await?;
    }
    let closed_run = ctx.store.get_run(run.id).await?;
    enqueue_close_state(ctx, &closed_run, verdict).await;
    if let Err(e) = crate::reviewq::close_unseen(&ctx.hub, &closed_run).await {
        tracing::warn!(error = %e, ticket = %run.ticket, "closing unseen items failed");
    }
    if let Err(e) = crate::reviewq::auto_fyi(&ctx.hub, &ctx.store.get_run(run.id).await?).await {
        tracing::warn!(error = %e, ticket = %run.ticket, "auto fyi failed");
    }
    if !lost.is_empty() {
        // after the unseen items are closed: this one must stay
        let launches: Vec<&str> = lost.iter().map(|(l, _)| l.as_str()).collect();
        let text = joined(None, &lost).unwrap_or_default();
        tell_owner(ctx, &closed_run, &text, &launches).await;
    }
    // a cancelled queued run keeps its `cancelled` status
    write_status(
        &run,
        if final_state == "queued" {
            "closed\ncancelled\n"
        } else {
            "closed\n"
        },
    );
    spawn::close_left_tabs(ctx, &closed_run).await?;
    Ok(tab_open)
}

/// The tab of this machine that a close takes down: of the latest launch or, for a run that
/// also ran on a worker host, of the last launch here that is open or whose tab a relaunch
/// could not close (ended as relaunched, not booked).
async fn hub_tab(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<(String, LaunchRow)>> {
    let launches = ctx.store.list_launches(run.id).await?;
    if launches.iter().all(LaunchRow::on_hub) {
        return target(ctx, run).await;
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    let booked = ctx.store.list_outcomes(run.id).await?;
    let left = |l: &LaunchRow| {
        l.verdict == Some(Verdict::Relaunched) && booked.iter().all(|o| o.launch_id != l.id)
    };
    Ok(launches
        .into_iter()
        .rev()
        .find(|l| l.on_hub() && l.block_id.is_some() && (l.ended_at.is_none() || left(l)))
        .map(|l| (session, l)))
}

/// Record a stop for every open launch of the run on a host. Returns those launches.
async fn owe_on_hosts(ctx: &SpawnCtx, run: &RunRow, verdict: Verdict) -> Result<Vec<LaunchRow>> {
    let mut open = Vec::new();
    for (host, l) in open_on_hosts(ctx, run).await? {
        owe_stop(ctx, &OwedStop::new(&host, &launch_ref(run, &l), verdict)).await?;
        open.push(l);
    }
    Ok(open)
}

/// Ask every host with an open launch of the run, or one still owed a stop, to close it, and
/// keep the tokens it counted. All of them are owed before the first call, so a restart loses
/// none. A close never waits for a host: what is returned names each launch whose stop could
/// not be confirmed and says why, and that stop stays owed. `opened_only` leaves out a launch
/// whose call is still open: its stop is sent by the task that waits for the reply.
async fn stop_on_hosts(
    ctx: &SpawnCtx,
    run: &RunRow,
    verdict: Verdict,
    note: Option<&str>,
    opened_only: bool,
) -> Result<Vec<(String, String)>> {
    let open = owe_on_hosts(ctx, run, verdict).await?;
    let mut lost = Vec::new();
    for owed in all_owed(ctx).await? {
        if owed.run != run.id {
            continue;
        }
        let listed = open.iter().find(|l| l.id == owed.launch);
        let send = match listed {
            Some(l) => !opened_only || l.block_id.is_some() || is_unclear(ctx, l),
            None => !ctx.run_locks.call_open(&owed.launch),
        };
        if send && let Some(why) = settle_owed(ctx, run, &owed, listed.and(note)).await {
            lost.push((owed.launch, why));
        }
    }
    // told in the order of the launches
    lost.reverse();
    Ok(lost)
}

/// The note given to a close with what it could not confirm.
pub(crate) fn joined(note: Option<&str>, lost: &[(String, String)]) -> Option<String> {
    let all: Vec<&str> = note
        .into_iter()
        .chain(lost.iter().map(|(_, why)| why.as_str()))
        .collect();
    (!all.is_empty()).then(|| all.join("; "))
}

/// The tracker state a closed work run leaves behind: a pass with no PR, or with a merged one,
/// is `done`; an abandoned run is `cancelled`. A pass with an open PR waits for the merge
/// (the checks task queues `done` then); other verdicts leave the ticket as it is.
async fn enqueue_close_state(ctx: &SpawnCtx, run: &RunRow, verdict: Verdict) {
    if run.kind != RunKind::Work {
        return;
    }
    let state = match verdict {
        Verdict::Pass if run.pr.is_none() || run.merged_at.is_some() => TicketState::Done,
        Verdict::Abandoned => TicketState::Cancelled,
        _ => return,
    };
    // a merge already queued its `done` (checks): never a second one after it was delivered
    if state == TicketState::Done
        && run.merged_at.is_some()
        && !ctx
            .store
            .notify_once(run.id, "merged-done")
            .await
            .unwrap_or(true)
    {
        return;
    }
    crate::tracker::outbox::enqueue_logged(
        &*ctx.store,
        &*ctx.clock,
        &run.project,
        &run.ticket,
        crate::tracker::outbox::OutboxOp::SetState(state),
    )
    .await;
}

/// A worker's `done` already stored its verdict; an explicit one given to `close` wins.
fn resolve_verdict(given: Verdict, run: &RunRow) -> Verdict {
    match (given, run.verdict.as_deref().and_then(Verdict::parse)) {
        (Verdict::Unverified, Some(v)) => v,
        (v, _) => v,
    }
}

fn redact_logs(dir: &Path) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.extension().is_none_or(|x| x != "log") || !p.is_file() {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&p) else {
            continue;
        };
        let out = redact(&text);
        if out != text
            && let Err(e) = std::fs::write(&p, out)
        {
            tracing::warn!(path = %p.display(), error = %e, "log redaction failed");
        }
    }
}

/// Save a daemon message in the run's `inbox.md` (read at the next launch). The caller holds the
/// run's lock.
pub fn inbox_note(ctx: &SpawnCtx, run_dir: &Path, text: &str) -> Result<()> {
    append(&run_dir.join("inbox.md"), &entry(ctx, text))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_whole_entry_and_a_slash_command_are_told_apart() {
        let inbox = "\n## t manager\nstop\nafter the tests\n\n## t manager\nbravo\n";
        assert!(super::holds_entry(inbox, "stop\nafter the tests"));
        assert!(super::holds_entry(inbox, "bravo"));
        assert!(!super::holds_entry(inbox, "stop"));
        for yes in ["/compact", "/goal ship it", "/a:b"] {
            assert!(super::is_slash_command(yes), "{yes}");
        }
        for no in ["/tmp/x is broken", "/ no", "run /compact", "/"] {
            assert!(!super::is_slash_command(no), "{no}");
        }
    }
}
