//! Startup reconciliation and Rex event handling. Never spawns, never types.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::json;

use crate::clock::Clock;
use crate::events::{EventKind, Hub, raise_needs_owner};
use crate::link::wire::SignalBody;
use crate::link::worker;
use crate::notify::{Notifier, Quiet};
use crate::rex::{BlockInfo, ProcState, ProgStatus, ResumeRecord, RexError, RexEvent, Terminal};
use crate::spawn;
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, NewEvent, RunFilter, RunId, RunRow, Verdict};
use crate::{Error, Result};

#[derive(Debug, Default)]
pub struct ReconcileReport {
    pub reattached: Vec<RunId>,
    pub adopted: Vec<RunId>,
    pub missing: Vec<RunId>,
    pub strays: Vec<BlockInfo>,
    /// Rex was unreachable: nothing was changed, run again on the next tick.
    pub deferred: bool,
}

fn is_live(s: RunState) -> bool {
    matches!(
        s,
        RunState::Spawning
            | RunState::Running
            | RunState::Blocked
            | RunState::Review
            | RunState::Closing
    )
}

fn rex_err(e: RexError) -> Error {
    Error::Other(e.to_string())
}

fn first_word(label: &str) -> &str {
    label.split_whitespace().next().unwrap_or("")
}

pub(crate) fn matches_record(r: &ResumeRecord, run: &RunRow, launch_id: &str) -> bool {
    r.trusted
        && r.chosen
        && r.env.get("FLEET_RUN").map(String::as_str) == Some(run.run_dir.as_str())
        && r.env.get("FLEET_LAUNCH").map(String::as_str) == Some(launch_id)
}

enum Decision {
    Reattach,
    Adopt(BlockInfo),
    Lose {
        own_block_exited: bool,
    },
    Ambiguous(Vec<String>),
    /// A `spawning` run whose launch never got a block, but a tab labelled with its ticket
    /// exists: the spawn was cut off after the window opened (F17). Never requeued.
    Interrupted(Vec<String>),
}

/// A transition refused by the store is logged; reconcile carries on.
async fn try_transition(hub: &Hub, run: &RunRow, to: RunState, cause: Cause, note: &str) -> bool {
    match hub
        .store()
        .transition(run.id, to, cause, Some(note.into()))
        .await
    {
        Ok(_) => true,
        Err(e) => {
            tracing::warn!(run = run.id, "transition to {} refused: {e}", to.as_str());
            false
        }
    }
}

/// Open runs stored with a session label (before fleet resolved it at spawn) get the id, and
/// so do those stored with no session whose project configures a label. One that cannot be
/// resolved is left as it is, with one warning. `false`: Rex did not answer, try again later.
pub async fn resolve_sessions(ctx: &crate::spawn::SpawnCtx) -> Result<bool> {
    let open = RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(open).await? {
        // a placed run's session is on its host: the local Rex knows nothing of it
        if run.host.is_some() {
            continue;
        }
        let cfg = (ctx.cfg_for)(&run.project);
        // one queued that may still go to a worker host keeps its label until it is placed
        if run.state == RunState::Queued
            && crate::placement::may_leave(&cfg, &run.requires)
            && !ctx
                .store
                .latest_launch(run.id)
                .await?
                .is_some_and(|l| l.on_hub())
        {
            continue;
        }
        let Some(given) = run.rex_session.clone().or_else(|| cfg.rex_session.clone()) else {
            continue;
        };
        match crate::rex::resolve_session(&*ctx.term, &given).await {
            // a configured id stays unstored, so the run keeps following the config
            Ok(id) if id != given => ctx.store.set_run_rex_session(run.id, &id).await?,
            Ok(_) => {}
            Err(e @ Error::Terminal(_)) => {
                tracing::debug!(error = %e, "session labels wait for rex");
                return Ok(false);
            }
            Err(e) => {
                tracing::warn!(ticket = %run.ticket, error = %e, "run keeps its session label")
            }
        }
    }
    Ok(true)
}

/// Reconcile the store with the blocks Rex has right now. All Rex reads happen
/// first; the store is only touched when every read succeeded.
pub async fn startup(
    hub: &Hub,
    notifier: &dyn Notifier,
    term: &dyn Terminal,
    clock: &dyn Clock,
) -> Result<ReconcileReport> {
    startup_mode(hub, notifier, term, clock, false).await
}

/// `reconnect`: fleetd is already running, so a `spawning` run whose launch has no block yet
/// may be a spawn in flight. It is left alone instead of being requeued.
async fn startup_mode(
    hub: &Hub,
    notifier: &dyn Notifier,
    term: &dyn Terminal,
    clock: &dyn Clock,
    reconnect: bool,
) -> Result<ReconcileReport> {
    let mut report = ReconcileReport::default();
    match plan(hub, term, reconnect).await? {
        None => {
            report.deferred = true;
            Ok(report)
        }
        Some(p) => {
            apply(hub, notifier, clock, p, &mut report).await?;
            Ok(report)
        }
    }
}

struct Plan {
    all: Vec<RunRow>,
    blocks: Vec<BlockInfo>,
    decisions: Vec<(RunRow, LaunchRow, Decision)>,
    /// Blocks that belong to a run (claimed, own-and-exited, or ambiguous): never strays.
    known: HashSet<String>,
    records: HashMap<String, Vec<ResumeRecord>>,
}

async fn plan(hub: &Hub, term: &dyn Terminal, reconnect: bool) -> Result<Option<Plan>> {
    macro_rules! reach {
        ($e:expr) => {
            match $e {
                Err(RexError::Unreachable(m)) => {
                    tracing::warn!("reconcile deferred, rex unreachable: {m}");
                    return Ok(None);
                }
                other => other,
            }
        };
    }
    let blocks = match reach!(term.list_blocks(None).await) {
        Ok(b) => b,
        Err(e) => return Err(rex_err(e)),
    };
    let all = hub.store().list_runs(RunFilter::default()).await?;
    let mut records: HashMap<String, Vec<ResumeRecord>> = HashMap::new();
    for b in &blocks {
        match reach!(term.resume_records(&b.session, &b.block_id).await) {
            Ok(r) => {
                records.insert(b.block_id.clone(), r);
            }
            Err(e) => tracing::warn!(block = %b.block_id, "resume records unreadable: {e}"),
        }
    }

    let mut live: Vec<(RunRow, LaunchRow)> = Vec::new();
    for run in all.iter().filter(|r| is_live(r.state)) {
        // A live run without a launch row is mid-claim: nothing to reconcile yet.
        let Some(launch) = hub.store().latest_launch(run.id).await? else {
            continue;
        };
        // Rex came back during a launch: that launch still waits for its tab or for opencode
        if reconnect
            && run.state == RunState::Spawning
            && (launch.block_id.is_none() || crate::opencode::launch::unstarted(&launch))
        {
            continue;
        }
        // a host's window and block ids name nothing here, and a placed run whose launch is not
        // recorded yet is not run by the hub tab it had before
        if !launch.on_hub() || (run.host.is_some() && run.state == RunState::Spawning) {
            continue;
        }
        live.push((run.clone(), launch));
    }

    let mut claimed: HashSet<String> = HashSet::new();
    let mut known: HashSet<String> = HashSet::new();
    let mut decisions: Vec<(RunRow, LaunchRow, Option<Decision>)> = Vec::new();
    for (run, launch) in live {
        let mut d = None;
        if let Some(bid) = launch.block_id.as_deref()
            && let Some(b) = blocks.iter().find(|b| b.block_id == bid)
        {
            known.insert(bid.to_string());
            match reach!(term.process(&b.session, bid).await) {
                Ok(ProcState::Running { .. }) => {
                    claimed.insert(bid.to_string());
                    d = Some(Decision::Reattach);
                }
                Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. }) => {
                    d = Some(Decision::Lose {
                        own_block_exited: true,
                    });
                }
                Err(e) => return Err(rex_err(e)),
            }
        }
        decisions.push((run, launch, d));
    }

    let mut out = Vec::new();
    for (run, launch, d) in decisions {
        if let Some(d) = d {
            // An exited own block can still be replaced by a restored one below.
            if !matches!(d, Decision::Lose { .. }) {
                out.push((run, launch, d));
                continue;
            }
            let cands = candidates(&blocks, &records, &claimed, &run, &launch);
            match cands.as_slice() {
                [] => out.push((run, launch, d)),
                [one] => {
                    claimed.insert(one.block_id.clone());
                    out.push((run, launch, Decision::Adopt((*one).clone())));
                }
                many => {
                    let mut ids: Vec<String> = many.iter().map(|b| b.block_id.clone()).collect();
                    ids.sort();
                    known.extend(ids.iter().cloned());
                    out.push((run, launch, Decision::Ambiguous(ids)));
                }
            }
            continue;
        }
        let cands = candidates(&blocks, &records, &claimed, &run, &launch);
        match cands.as_slice() {
            [] => {
                // F17: requeue only when no tab is labelled with the ticket, else the tab the
                // cut-off spawn opened would be joined by a second one.
                let labelled: Vec<String> =
                    if run.state == RunState::Spawning && launch.block_id.is_none() {
                        let mut ids: Vec<String> = blocks
                            .iter()
                            .filter(|b| {
                                !claimed.contains(&b.block_id) && first_word(&b.label) == run.ticket
                            })
                            .map(|b| b.block_id.clone())
                            .collect();
                        ids.sort();
                        ids
                    } else {
                        Vec::new()
                    };
                if labelled.is_empty() {
                    out.push((
                        run,
                        launch,
                        Decision::Lose {
                            own_block_exited: false,
                        },
                    ));
                } else {
                    known.extend(labelled.iter().cloned());
                    out.push((run, launch, Decision::Interrupted(labelled)));
                }
            }
            [one] => {
                claimed.insert(one.block_id.clone());
                out.push((run, launch, Decision::Adopt((*one).clone())));
            }
            many => {
                let mut ids: Vec<String> = many.iter().map(|b| b.block_id.clone()).collect();
                ids.sort();
                known.extend(ids.iter().cloned());
                out.push((run, launch, Decision::Ambiguous(ids)));
            }
        }
    }
    known.extend(claimed);
    Ok(Some(Plan {
        all,
        blocks,
        decisions: out,
        known,
        records,
    }))
}

fn candidates<'a>(
    blocks: &'a [BlockInfo],
    records: &HashMap<String, Vec<ResumeRecord>>,
    claimed: &HashSet<String>,
    run: &RunRow,
    launch: &LaunchRow,
) -> Vec<&'a BlockInfo> {
    blocks
        .iter()
        .filter(|b| {
            !claimed.contains(&b.block_id)
                && launch.block_id.as_deref() != Some(b.block_id.as_str())
                && first_word(&b.label) == run.ticket
                && records
                    .get(&b.block_id)
                    .is_some_and(|rs| rs.iter().any(|r| matches_record(r, run, &launch.id)))
        })
        .collect()
}

async fn apply(
    hub: &Hub,
    notifier: &dyn Notifier,
    clock: &dyn Clock,
    plan: Plan,
    report: &mut ReconcileReport,
) -> Result<()> {
    for (run, launch, d) in &plan.decisions {
        if matches!(d, Decision::Reattach | Decision::Adopt(_))
            && run.state == RunState::Spawning
            && crate::opencode::launch::unstarted(launch)
        {
            // the tab is left for a relaunch to close
            let mut text = format!("spawn failed: {}", crate::opencode::launch::UNSTARTED);
            let linked = worker::linked_launch(&**hub.store(), run.id)
                .await?
                .is_some();
            if linked && let Decision::Adopt(b) = d {
                hub.store()
                    .set_launch_rex(&launch.id, b.window_id.as_deref(), &b.block_id)
                    .await?;
            }
            if try_transition(hub, run, RunState::Failed, Cause::SpawnFailed, &text).await {
                if let Err(e) = crate::spawn::redeliver_inbox(Path::new(&run.run_dir)) {
                    tracing::warn!(ticket = %run.ticket, error = %e, "messages not put back in the inbox");
                }
                let mut notifier = notifier;
                if linked {
                    // As a launch that fails here: the hub is not to take the idle tab for a
                    // worker, a stop or the next open closes it, and only the hub is told.
                    hub.store()
                        .end_launch(&launch.id, Verdict::Abandoned, None)
                        .await?;
                    tracing::warn!(ticket = %run.ticket, %text, "launch failed");
                    notifier = &Quiet;
                    text = spawn::LINKED_FAILED.into();
                }
                raise_needs_owner(hub, notifier, run, "spawn_failed", &text).await?;
            }
            continue;
        }
        match d {
            Decision::Reattach => {
                report.reattached.push(run.id);
                spawn_confirmed(hub, run).await;
            }
            Decision::Adopt(b) => {
                hub.store()
                    .set_launch_rex(&launch.id, b.window_id.as_deref(), &b.block_id)
                    .await?;
                report.adopted.push(run.id);
                spawn_confirmed(hub, run).await;
            }
            Decision::Lose { own_block_exited } => {
                link_exited(hub, run).await?;
                let text = if *own_block_exited {
                    "worker process exited"
                } else {
                    "tab missing after restart"
                };
                match run.state {
                    RunState::Spawning => {
                        report.missing.push(run.id);
                        try_transition(hub, run, RunState::Queued, Cause::SpawnAborted, text).await;
                    }
                    RunState::Running | RunState::Blocked => {
                        report.missing.push(run.id);
                        if try_transition(hub, run, RunState::Failed, Cause::Daemon, text).await {
                            // A live tab labelled with the ticket that no run owns may be the
                            // real worker: relaunching would put a second one beside it, so
                            // the owner decides.
                            let lookalike = plan.blocks.iter().any(|b| {
                                first_word(&b.label) == run.ticket
                                    && !plan.known.contains(&b.block_id)
                            });
                            if lookalike {
                                let reason = if *own_block_exited {
                                    "process_exited"
                                } else {
                                    "tab_missing"
                                };
                                raise_needs_owner(hub, notifier, run, reason, text).await?;
                            } else {
                                // Died while fleetd was down: the liveness pass relaunches
                                // it, capped.
                                hub.store()
                                    .set_fail_kind(run.id, Some("process_exited"))
                                    .await?;
                            }
                        }
                    }
                    // F7: the close flow (the owner's `fleet close`, or the startup sweep of
                    // reviewers) books the outcome and closes; a gone tab is only logged.
                    RunState::Closing => {
                        tracing::info!(run = run.id, "closing run has no tab: {text}");
                    }
                    // Review: the worker is done, a missing tab is normal.
                    _ => {}
                }
            }
            Decision::Interrupted(ids) => {
                report.missing.push(run.id);
                let text = format!(
                    "spawn interrupted for {}: a tab may be open ({})",
                    run.ticket,
                    ids.join(",")
                );
                if try_transition(hub, run, RunState::Failed, Cause::SpawnFailed, &text).await {
                    raise_needs_owner(hub, notifier, run, "spawn_interrupted", &text).await?;
                }
            }
            Decision::Ambiguous(ids) => {
                let key = format!("ambiguous/{}", ids.join(","));
                if hub.store().notify_once(run.id, &key).await? {
                    let text = format!("ambiguous tabs for {}", run.ticket);
                    raise_needs_owner(hub, notifier, run, "ambiguous_tabs", &text).await?;
                }
            }
        }
    }

    // Strays: never adopted. Linked to the newest attempt of the ticket.
    let tickets: HashSet<&str> = plan.all.iter().map(|r| r.ticket.as_str()).collect();
    for b in &plan.blocks {
        if plan.known.contains(&b.block_id) {
            continue;
        }
        let word = first_word(&b.label);
        let stray = tickets.contains(word)
            || plan.records.get(&b.block_id).is_some_and(|rs| {
                rs.iter()
                    .any(|r| r.trusted && r.env.contains_key("FLEET_RUN"))
            });
        if !stray {
            continue;
        }
        let run = plan
            .all
            .iter()
            .filter(|r| r.ticket == word)
            .max_by_key(|r| (r.attempt, r.id));
        // Strays dedupe on run 0: the same block links to a different attempt over time.
        if !hub
            .store()
            .notify_once(0, &format!("stray/{}", b.block_id))
            .await?
        {
            continue;
        }
        tracing::warn!(block = %b.block_id, label = %b.label, "stray block, not adopting");
        hub.emit(NewEvent {
            project: run.map(|r| r.project.clone()),
            run_id: run.map(|r| r.id),
            ticket: run.map(|r| r.ticket.clone()),
            kind: EventKind::Stray.wire().into(),
            judgment: EventKind::Stray.judgment(),
            payload: Some(json!({
                "detail": format!("stray block {} ({})", b.block_id, b.label),
                "block_id": b.block_id, "window_id": b.window_id, "label": b.label,
                "session": b.session, "ts": clock.now().to_string()
            })),
        })
        .await?;
        report.strays.push(b.clone());
    }
    Ok(())
}

/// The launch has a live block, so a `spawning` run is in fact running.
async fn spawn_confirmed(hub: &Hub, run: &RunRow) {
    if run.state == RunState::Spawning {
        if let Err(e) = hub
            .store()
            .meta_delete(&spawn::login_retry_key(run.id))
            .await
        {
            tracing::warn!(run = run.id, error = %e, "login retry not cleared");
        }
        try_transition(
            hub,
            run,
            RunState::Running,
            Cause::SpawnOk,
            "block alive after restart",
        )
        .await;
    }
}

/// A live run's worker is gone while fleetd was watching.
async fn worker_gone(hub: &Hub, notifier: &dyn Notifier, run: &RunRow, text: &str) -> Result<()> {
    link_exited(hub, run).await?;
    let (to, cause) = match run.state {
        RunState::Spawning => (RunState::Failed, Cause::SpawnFailed),
        RunState::Running | RunState::Blocked => (RunState::Failed, Cause::Daemon),
        // F7: a worker exits after `set done` as a matter of course; the close flow is
        // still to run, so the exit is only logged.
        RunState::Closing => {
            tracing::info!(run = run.id, "closing run's worker is gone: {text}");
            return Ok(());
        }
        // Review: exit or tab close is normal.
        _ => return Ok(()),
    };
    if try_transition(hub, run, to, cause, text).await {
        // A running or blocked worker that died is relaunched by the liveness pass (capped);
        // the owner hears of it only when that gives up. A failed spawn is never relaunched.
        if matches!(run.state, RunState::Running | RunState::Blocked) {
            hub.store()
                .set_fail_kind(run.id, Some("process_exited"))
                .await?;
        } else {
            raise_needs_owner(
                hub,
                notifier,
                run,
                "process_exited",
                &format!("process_exited {}", run.ticket),
            )
            .await?;
        }
    }
    Ok(())
}

/// Tell the hub, once, that the tab of a linked launch is gone without the hub asking for it.
async fn link_exited(hub: &Hub, run: &RunRow) -> Result<()> {
    let store = &**hub.store();
    let Some(link) = worker::linked_launch(store, run.id).await? else {
        return Ok(());
    };
    let latest = store.latest_launch(run.id).await?;
    let Some(launch) = latest.filter(|l| l.id == link.launch_id) else {
        return Ok(());
    };
    let once = format!("link_exited/{}", launch.id);
    if link.stopped_at.is_none() {
        let body = SignalBody::Exited {
            tokens: spawn::launch_tokens_in(hub.claude_home(), run, &launch).await,
        };
        worker::push_signal_once(store, &link, &once, body).await?;
    }
    Ok(())
}

async fn find_run(
    hub: &Hub,
    session: Option<&str>,
    by: impl Fn(&LaunchRow) -> bool,
) -> Result<Option<(RunRow, LaunchRow)>> {
    for run in hub.store().list_runs(RunFilter::default()).await? {
        if !is_live(run.state) {
            continue;
        }
        if let (Some(s), Some(rs)) = (session, run.rex_session.as_deref())
            && s != rs
        {
            continue;
        }
        // An ended launch (relaunched, abandoned) no longer owns its window or block.
        if let Some(l) = hub.store().latest_launch(run.id).await?
            && l.ended_at.is_none()
            && l.on_hub()
            && by(&l)
        {
            return Ok(Some((run, l)));
        }
    }
    Ok(None)
}

/// Apply one Rex event. `Disconnected` is handled by [`run_events`].
pub async fn on_event(
    hub: &Hub,
    notifier: &dyn Notifier,
    term: &dyn Terminal,
    ev: RexEvent,
) -> Result<()> {
    match ev {
        RexEvent::BlockExited {
            session, block_id, ..
        } => {
            if let Some((run, _)) = find_run(hub, session.as_deref(), |l| {
                l.block_id.as_deref() == Some(&block_id)
            })
            .await?
            {
                worker_gone(hub, notifier, &run, "worker process exited").await?;
            }
        }
        RexEvent::BlockClosed { session, block_id } => {
            if let Some((run, _)) = find_run(hub, session.as_deref(), |l| {
                l.block_id.as_deref() == Some(&block_id)
            })
            .await?
            {
                worker_gone(hub, notifier, &run, "block closed").await?;
            }
        }
        RexEvent::WindowClosed { session, window_id } => {
            if let Some((run, _)) = find_run(hub, session.as_deref(), |l| {
                l.window_id.as_deref() == Some(&window_id)
            })
            .await?
            {
                worker_gone(hub, notifier, &run, "window closed").await?;
            }
        }
        RexEvent::ProcessChanged { session, block_id } => {
            if let Some((run, _)) = find_run(hub, session.as_deref(), |l| {
                l.block_id.as_deref() == Some(&block_id)
            })
            .await?
            {
                let Some(s) = session.or_else(|| run.rex_session.clone()) else {
                    return Ok(());
                };
                match term.process(&s, &block_id).await {
                    Ok(ProcState::Running { .. }) | Err(RexError::Unreachable(_)) => {}
                    Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. }) => {
                        worker_gone(hub, notifier, &run, "worker process exited").await?;
                    }
                    Err(e) => tracing::warn!("process check failed: {e}"),
                }
            }
        }
        RexEvent::ProgramStatus {
            session,
            block_id,
            id: None,
            state,
            kind,
            msg,
            app,
            ..
        } => {
            if crate::rex::is_fleet_badge(None, app.as_deref()) {
                return Ok(());
            }
            if let Some((run, launch)) = find_run(hub, session.as_deref(), |l| {
                l.block_id.as_deref() == Some(&block_id)
            })
            .await?
            {
                let name = prog_name(state);
                let msg = msg.map(|m| crate::redact::redact(&m));
                // a record that only repeats opencode's plugin without its kind changes nothing
                let kept = hub
                    .store()
                    .set_rex_program_status(run.id, name, kind.as_deref(), msg.as_deref())
                    .await?;
                if !kept {
                    if run.prog_state.as_deref() != Some(name)
                        && let Some(link) = worker::linked_launch(&**hub.store(), run.id).await?
                    {
                        let body = SignalBody::Program {
                            status: name.into(),
                        };
                        worker::push_signal(&**hub.store(), &link, body).await?;
                    }
                    hub.emit(NewEvent {
                        project: Some(run.project.clone()),
                        run_id: Some(run.id),
                        ticket: Some(run.ticket.clone()),
                        kind: EventKind::ProgramStatus.wire().into(),
                        judgment: EventKind::ProgramStatus.judgment(),
                        payload: Some(
                            json!({"detail": name, "state": name, "kind": kind, "msg": msg}),
                        ),
                    })
                    .await?;
                }
                // Once per launch: the dedupe key is separate from the reason.
                if state == ProgStatus::Error
                    && hub
                        .store()
                        .notify_once(run.id, &format!("program_error_seen/{}", launch.id))
                        .await?
                {
                    let text = msg.unwrap_or_else(|| "program reported an error".into());
                    // The reason carries the launch, so each launch can alert once.
                    raise_needs_owner(
                        hub,
                        notifier,
                        &run,
                        &format!("program_error/{}", launch.id),
                        &text,
                    )
                    .await?;
                }
            }
        }
        RexEvent::ProgramStatusRemoved {
            session,
            block_id,
            id: None,
        } => {
            if let Some((run, _)) = find_run(hub, session.as_deref(), |l| {
                l.block_id.as_deref() == Some(&block_id)
            })
            .await?
            {
                // an empty status means none
                if run.prog_state.is_some()
                    && let Some(link) = worker::linked_launch(&**hub.store(), run.id).await?
                {
                    let body = SignalBody::Program {
                        status: String::new(),
                    };
                    worker::push_signal(&**hub.store(), &link, body).await?;
                }
                hub.store()
                    .set_program_status(run.id, None, None, None)
                    .await?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn prog_name(s: ProgStatus) -> &'static str {
    match s {
        ProgStatus::Idle => "idle",
        ProgStatus::Working => "working",
        ProgStatus::Done => "done",
        ProgStatus::Blocked => "blocked",
        ProgStatus::Error => "error",
    }
}

/// Consume `term.events()` until the stream ends. On `Disconnected` the stream
/// has already reconnected with backoff (Task 7); run `startup` again.
pub async fn run_events(
    hub: &Hub,
    notifier: &dyn Notifier,
    term: &dyn Terminal,
    clock: &dyn Clock,
) -> Result<()> {
    let mut rx = term.events().await.map_err(rex_err)?;
    while let Some(ev) = rx.recv().await {
        if matches!(ev, RexEvent::Disconnected) {
            if let Err(e) = startup_mode(hub, notifier, term, clock, true).await {
                tracing::warn!("reconcile after reconnect failed: {e}");
            }
            continue;
        }
        if let Err(e) = on_event(hub, notifier, term, ev).await {
            tracing::warn!("event handling failed: {e}");
        }
    }
    Ok(())
}
