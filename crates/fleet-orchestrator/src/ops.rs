//! Operator commands on runs: get, ls, say, peek, stop, relaunch, close. Each takes the spawn
//! context (store, terminal, hub, notifier, clock, paths) and a `RunRef`; fleetd's handlers and
//! the tests call them directly.

use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::daemon::run_view;
use crate::events::{EventKind, clear_needs_owner, raise_needs_owner};
use crate::paths::RunKind;
use crate::protocol::{ListParams, RunRef, RunView, SpawnOverrides};
use crate::redact::redact;
use crate::review;
use crate::rex::{ProcState, ProgStatus, RexError};
use crate::spawn::{self, SpawnCtx, TrustTask};
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, Outcome, RunFilter, RunParams, RunRow, Tokens, Verdict};
use crate::tracker::TicketState;
use crate::{Error, Result};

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

/// Wire view plus the project's `review.auto`.
fn view_of(ctx: &SpawnCtx, run: RunRow, launch: Option<LaunchRow>) -> RunView {
    let auto = (ctx.cfg_for)(&run.project).review.auto;
    view_with(run, launch, auto)
}

fn view_with(run: RunRow, launch: Option<LaunchRow>, auto: bool) -> RunView {
    RunView {
        review_auto: auto,
        ..run_view(run, launch)
    }
}

pub async fn get(ctx: &SpawnCtx, r: &RunRef) -> Result<RunView> {
    let run = find(ctx, r).await?;
    let launch = ctx.store.latest_launch(run.id).await?;
    Ok(view_of(ctx, run, launch))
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
        let launch = ctx.store.latest_launch(r.id).await?;
        let a = *auto
            .entry(r.project.clone())
            .or_insert_with(|| (ctx.cfg_for)(&r.project).review.auto);
        out.push(view_with(r, launch, a));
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
pub fn format_ls(views: &[RunView], now: i64) -> String {
    let mut out = String::new();
    let mut projects: Vec<&str> = views.iter().map(|v| v.project.as_str()).collect();
    projects.sort();
    projects.dedup();
    for p in projects {
        out.push_str(&format!("{p}\n"));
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
            } else {
                waiting.to_owned()
            };
            let line = format!(
                "  {:<12} {:<9} {:<9} {:<34} {:<10} {:<5} {}",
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

fn append(path: &Path, text: &str) -> Result<()> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| io(path, e))?;
    f.write_all(text.as_bytes()).map_err(|e| io(path, e))
}

fn entry(ctx: &SpawnCtx, text: &str) -> String {
    format!("\n## {} manager\n{text}\n", stamp(ctx))
}

/// Rex session and latest launch of a run.
async fn target(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<(String, LaunchRow)>> {
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    Ok(ctx
        .store
        .latest_launch(run.id)
        .await?
        .filter(|l| l.block_id.is_some())
        .map(|l| (session, l)))
}

/// Is the launch's process running? A missing block or an exited process is dead; an
/// unreachable Rex is an error (never read as dead, so nothing is relaunched on a guess).
async fn alive(ctx: &SpawnCtx, session: &str, block: &str) -> Result<bool> {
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

fn prompt_is_empty(screen: &str) -> bool {
    prompt_row(screen).is_some_and(|l| l == "\u{276f}" || l == ">")
}

/// The manager asked a `review` run for changes: back to `running`, and the open reviewer of
/// the ticket is abandoned, so the next `review` gets a fresh one (the worker `set` path does
/// the same through `review::after_set`).
async fn resume_from_review(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    ctx.store
        .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
        .await?;
    review::on_changes_asked(ctx, run.id).await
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
    let run = find(ctx, r).await?;
    let dir = PathBuf::from(&run.run_dir);
    let res = |outcome, message: String| SayResult { outcome, message };
    match run.state {
        RunState::Closed => return Err(closed(&run.ticket)),
        RunState::Queued => {
            append(&dir.join("inbox.md"), &entry(ctx, text))?;
            return Ok(res(
                SayOutcome::QueuedInbox,
                "queued: message saved to inbox".into(),
            ));
        }
        _ => {}
    }
    let tgt = target(ctx, &run).await?;
    let live = match &tgt {
        Some((session, l)) => alive(ctx, session, l.block_id.as_deref().unwrap_or("")).await?,
        None => false,
    };
    let Some((session, launch)) = tgt.filter(|_| live) else {
        append(&dir.join("inbox.md"), &entry(ctx, text))?;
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
                // the trust watcher runs detached
                spawn::launch(ctx, run.id, c).await?;
                Ok(res(
                    SayOutcome::InboxedRelaunched,
                    format!(
                        "worker not running: relaunched {}, message saved to inbox",
                        run.ticket
                    ),
                ))
            }
            None => Ok(res(
                SayOutcome::Inboxed,
                "worker not running: message saved to inbox".into(),
            )),
        };
    };
    let block = launch.block_id.clone().unwrap_or_default();
    let idle = ctx
        .term
        .program_status(&session, &block)
        .await
        .map_err(rex)?
        .iter()
        // fleet's own tab badge is not the program's state
        .filter(|s| !s.is_fleet_badge())
        // Done = the program finished its turn and waits for input, same as Idle
        .all(|s| matches!(s.state, ProgStatus::Idle | ProgStatus::Done));
    let screen = ctx.term.capture(&session, &block, 60).await.map_err(rex)?;
    if !(idle && prompt_is_empty(&screen)) {
        append(&dir.join("inbox.md"), &entry(ctx, text))?;
        return Ok(res(
            SayOutcome::Inboxed,
            "busy: message saved to inbox".into(),
        ));
    }
    // the answer ends the wait: blocked -> running (spec "answered"); review -> running
    let resume = match run.state {
        RunState::Blocked => Some((Cause::Answered, "blocked")),
        RunState::Review => Some((Cause::ChangesAsked, "review")),
        _ => None,
    };
    if resume.is_some() {
        // the worker's /goal cleared itself on blocked or review: set it again FIRST, while the
        // worker is idle, so it is not queued behind the message and run a second time
        let goal = spawn::goal_command(ctx, &run)?;
        let sets = |s: &str| s.matches("Goal set").count();
        let before = sets(&screen);
        ctx.term.paste(&session, &block, &goal).await.map_err(rex)?;
        ctx.term.key(&session, &block, "enter").await.map_err(rex)?;
        for _ in 0..30 {
            tokio::time::sleep(ctx.trust_poll / 2).await;
            let now = ctx
                .term
                .capture(&session, &block, 60)
                .await
                .unwrap_or_default();
            if sets(&now) > before {
                break;
            }
        }
    }
    ctx.term.paste(&session, &block, text).await.map_err(rex)?;
    ctx.term.key(&session, &block, "enter").await.map_err(rex)?;
    append(&dir.join("inbox.delivered.md"), &entry(ctx, text))?;
    ctx.store.bump_launch_messages(&launch.id, 1).await?;
    if let Some((cause, reason)) = resume {
        // the hook badge reads this word: without it Rex keeps showing the old blocked state
        set_status_word(&run, "working");
        if run.state == RunState::Review {
            resume_from_review(ctx, &run).await?;
        } else {
            ctx.store
                .transition(run.id, RunState::Running, cause, None)
                .await?;
        }
        clear_needs_owner(ctx.notifier.as_ref(), &run, reason);
    }
    Ok(res(SayOutcome::Typed, format!("sent to {}", run.ticket)))
}

/// Last `lines` lines of the tab, secrets masked.
pub async fn peek(ctx: &SpawnCtx, r: &RunRef, lines: u32) -> Result<String> {
    let run = find(ctx, r).await?;
    let Some((session, l)) = target(ctx, &run).await? else {
        return Err(err(format!("{} has no tab", run.ticket)));
    };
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
    let tokens: Option<Tokens> = match launch.tokens {
        Some(t) => Some(t),
        None if run.runtime.as_deref() == Some("claude") => {
            crate::tokens::claude(&ctx.paths.claude_home, &launch.id)
                .inspect_err(|e| tracing::warn!(error = %e, "token read failed"))
                .ok()
                .flatten()
        }
        None => None,
    };
    if launch.ended_at.is_none() {
        ctx.store.end_launch(&launch.id, verdict, tokens).await?;
    }
    let now = ctx.clock.now().as_second();
    let started = launch.started_at.unwrap_or(now);
    let fresh = ctx
        .store
        .insert_outcome(Outcome {
            launch_id: launch.id.clone(),
            run_id: run.id,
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

/// One ctrl+c: Claude interrupts the turn; the run is booked `stopped` and closed, the tab stays.
pub async fn stop(ctx: &SpawnCtx, r: &RunRef) -> Result<()> {
    let run = find(ctx, r).await?;
    if !matches!(
        run.state,
        RunState::Spawning
            | RunState::Running
            | RunState::Blocked
            | RunState::Review
            | RunState::Closing
    ) {
        return Err(err(format!(
            "{} is {}: nothing to stop",
            run.ticket,
            run.state.as_str()
        )));
    }
    let final_state = run.state.as_str();
    // no block yet (spawning) or a dead one: nothing to interrupt, the run still closes
    let tab = target(ctx, &run).await?;
    if let Some((session, launch)) = &tab {
        let block = launch.block_id.clone().unwrap_or_default();
        if alive(ctx, session, &block).await? {
            ctx.term.key(session, &block, "ctrl+c").await.map_err(rex)?;
        }
    }
    book_all(ctx, &run, Verdict::Stopped, final_state, None).await?;
    ctx.store
        .transition(run.id, RunState::Closed, Cause::Stop, None)
        .await?;
    ctx.store
        .set_run_verdict(run.id, Some(Verdict::Stopped))
        .await?;
    cancel_review(ctx, &run).await?;
    write_status(&run, "closed\nstopped\n");
    if let Some((session, launch)) = &tab
        && let Some(w) = &launch.window_id
        && let Err(e) = ctx
            .term
            .set_label(session, w, &format!("{} stopped", run.ticket))
            .await
    {
        tracing::warn!(error = %e, ticket = %run.ticket, "label update failed");
    }
    Ok(())
}

/// `relaunch --replace --if-open` for the daemon's own callers (red CI, failover). A refusal
/// must not leave the run `running` with no launch: it ends `failed` and raises NEEDS_OWNER.
pub async fn relaunch_or_fail(
    ctx: &SpawnCtx,
    r: &RunRef,
    o: &SpawnOverrides,
) -> Result<Option<TrustTask>> {
    let e = match relaunch(ctx, r, true, true, o).await {
        Ok(v) => return Ok(v),
        Err(e) => e,
    };
    if let Some(run) = ctx.store.find_run(&r.project, &r.ticket, r.kind).await?
        && matches!(
            run.state,
            RunState::Running | RunState::Blocked | RunState::Review
        )
    {
        let text = format!("relaunch refused: {e}");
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
    }
    Err(e)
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
    let run = find(ctx, r).await?;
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
    let will_launch = match run.state {
        RunState::Queued | RunState::Failed => true,
        RunState::Running | RunState::Blocked | RunState::Review => replace,
        _ => false,
    };
    if will_launch && o.exec.is_none() {
        // the run keeps its level, but the project may have excluded its host since spawn
        spawn::resolve_exec(&cfg, &run.project, run.exec, run.exec_host.as_deref(), None)?;
    }
    let cause = match run.state {
        RunState::Queued => Cause::Scheduler,
        RunState::Failed => Cause::Relaunch,
        RunState::Running | RunState::Blocked if replace => Cause::RelaunchReplace,
        RunState::Review if replace => {
            resume_from_review(ctx, &run).await?;
            Cause::RelaunchReplace
        }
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
                    model: o.model.clone(),
                    effort: o.effort.clone(),
                    ..Default::default()
                },
            )
            .await?;
    }
    if let Some(level) = exec {
        // the guard must follow the tightened level (and host), not the one spawn wrote
        let spec = spawn::guard_spec(&cfg, level, exec_host);
        crate::guard::write_run_files(Path::new(&run.run_dir), &spec, &ctx.paths.fleet_bin)?;
    }
    // A manual relaunch retires a stale failure kind (`relaunch_cap`, `process_exited`).
    ctx.store.set_fail_kind(run.id, None).await?;
    ctx.store.set_limited_until(run.id, None).await?;
    spawn::launch(ctx, run.id, cause).await
}

/// Close a run: the worker's `done` (closing) or any open state goes to closed through
/// closing; a queued run is cancelled (nothing to book). Every unbooked launch gets its outcome
/// once; `*.log` files in the run dir are redacted; the tab closes; `brief.md` and `report.md`
/// stay.
pub async fn close(ctx: &SpawnCtx, r: &RunRef, verdict: Verdict, note: Option<&str>) -> Result<()> {
    let run = find(ctx, r).await?;
    let final_state = run.state.as_str();
    match run.state {
        RunState::Closed => return Err(closed(&run.ticket)),
        RunState::Queued => {
            // Cancel first: a run the owner asked to close must never be launchable, even when
            // booking its launches fails below. A run that never ran has nothing to book.
            let has_launches = ctx.store.latest_launch(run.id).await?.is_some();
            ctx.store
                .transition(
                    run.id,
                    RunState::Closed,
                    Cause::Cancel,
                    note.map(str::to_owned),
                )
                .await?;
            write_status(&run, "closed\ncancelled\n");
            if !has_launches {
                enqueue_close_state(ctx, &run, verdict).await;
                return Ok(());
            }
        }
        RunState::Closing => {}
        RunState::Spawning => {
            // no worker yet: stop opening the tab (launch sees the closed state)
            ctx.store
                .transition(run.id, RunState::Closed, Cause::Stop, None)
                .await?;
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
    book_all(ctx, &run, verdict, final_state, note).await?;
    ctx.store.set_run_verdict(run.id, Some(verdict)).await?;
    cancel_review(ctx, &run).await?;
    redact_logs(Path::new(&run.run_dir));
    if let Some((session, l)) = target(ctx, &run).await?
        && let Some(w) = &l.window_id
        && let Err(e) = ctx.term.close_window(&session, w).await
    {
        tracing::warn!(error = %e, ticket = %run.ticket, "closing the tab failed");
    }
    let now = ctx.store.get_run(run.id).await?;
    if now.state == RunState::Closing {
        ctx.store
            .transition(
                run.id,
                RunState::Closed,
                Cause::Close,
                note.map(str::to_owned),
            )
            .await?;
    }
    let closed_run = ctx.store.get_run(run.id).await?;
    enqueue_close_state(ctx, &closed_run, verdict).await;
    if let Err(e) = crate::reviewq::auto_fyi(&ctx.hub, &ctx.store.get_run(run.id).await?).await {
        tracing::warn!(error = %e, ticket = %run.ticket, "auto fyi failed");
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
    Ok(())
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

/// Save a daemon message in the run's `inbox.md` (read at the next launch).
pub fn inbox_note(ctx: &SpawnCtx, run_dir: &Path, text: &str) -> Result<()> {
    append(&run_dir.join("inbox.md"), &entry(ctx, text))
}
