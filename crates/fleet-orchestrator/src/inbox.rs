//! Messages `say` kept for a busy worker reach it once it is idle (#147). Only an idle worker
//! with an empty input box gets them, and nothing is ever launched for them.

use std::path::Path;

use crate::link::worker;
use crate::rex::{ProgStatus, ProgramStatus};
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{RunFilter, RunId, RunRow};
use crate::{Error, Result, ops};

/// One look at every open run of this machine; a failing run does not stop the others.
pub async fn pass(ctx: &SpawnCtx) -> Result<()> {
    let open = RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(open).await? {
        // the file first: most runs have no mail, and they cost nothing more
        if waits(&run)
            && let Err(e) = flush(ctx, run.id).await
        {
            tracing::warn!(ticket = %run.ticket, error = %e, "the inbox pass failed");
        }
    }
    Ok(())
}

/// A live run of this machine with something in its inbox.
fn waits(run: &RunRow) -> bool {
    run.host.is_none()
        && matches!(
            run.state,
            RunState::Running | RunState::Blocked | RunState::Review
        )
        && std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.md"))
            .is_ok_and(|t| !t.trim().is_empty())
}

async fn flush(ctx: &SpawnCtx, id: RunId) -> Result<()> {
    let lock = ctx.run_locks.lock_for(id);
    // held: a say, a launch or a close is at work; the next pass looks again
    if lock.try_lock().is_err() {
        return Ok(());
    }
    let run = ctx.store.get_run(id).await?;
    if run.state == RunState::Review {
        // an automatic note never reopens a review
        crate::checks::drop_untold_ci_note(ctx, &run).await?;
    }
    let Ok(_guard) = lock.try_lock() else {
        return Ok(());
    };
    let run = ctx.store.get_run(id).await?;
    if !waits(&run)
        || run
            .limited_until
            .is_some_and(|u| u > ctx.clock.now().as_second())
        || ops::relaunch_pending(ctx, &run).await?
        // automatic text alone never unblocks a run
        || (run.state == RunState::Blocked && crate::checks::only_ci_note(ctx, &run).await?)
    {
        return Ok(());
    }
    let is_oc = run.runtime.as_deref() == Some("opencode");
    // opencode: a running worker gets its mail from `on_idle`, which a turn that ended in an
    // error never calls; an interrupted one waits
    let on_idle_comes =
        run.state == RunState::Running && run.prog_state.as_deref() != Some("error");
    if is_oc && (on_idle_comes || run.prog_kind.as_deref() == Some("interrupted")) {
        return Ok(());
    }
    let Some((session, launch)) = ops::target(ctx, &run).await? else {
        return Ok(());
    };
    let Some(block) = launch.block_id.as_deref() else {
        return Ok(());
    };
    // ended: parked, or stopped
    if launch.ended_at.is_some() || !ops::alive(ctx, &session, block).await? {
        return Ok(());
    }
    let Some((screen, behind)) = idle_screen(ctx, &run, &session, block).await? else {
        return Ok(());
    };
    ops::reset_goal(ctx, &run, &session, block, &screen).await?;
    // the owner may have started to type meanwhile
    let still_empty = match behind {
        // the goal just set may run by now, so `working` still passes
        true => {
            let status = ctx.term.program_status(&session, block).await;
            let status = status.map_err(|e| Error::Terminal(e.to_string()))?;
            ops::still_takes_a_message(&status, &capture(ctx, &session, block).await?)
        }
        false => empty_box(ctx, &run, &session, block).await?.is_some(),
    };
    if !still_empty {
        return Ok(());
    }
    let typed = ops::paste_inbox(ctx, &run, &session, &launch, None, false).await?;
    let Some(delivered) = typed else {
        return Ok(());
    };
    ops::resume_answered(ctx, &run).await?;
    // on a worker host the hub's run waits as well
    if matches!(run.state, RunState::Blocked | RunState::Review) {
        worker::hub_resumed(&*ctx.store, run.id, &delivered).await?;
    }
    Ok(())
}

/// The screen of a worker that can take a message: it said it is idle and has an empty input box,
/// or (`true`) it rests behind a shell or monitor ([`ops::rests_behind_background`]). No record is
/// not idle, and neither is a worker that waits on a dialog.
async fn idle_screen(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    block: &str,
) -> Result<Option<(String, bool)>> {
    let term = |e: crate::rex::RexError| Error::Terminal(e.to_string());
    if run.runtime.as_deref() == Some("opencode") {
        if !matches!(run.prog_state.as_deref(), Some("idle" | "done" | "error")) {
            return Ok(None);
        }
        let screen = empty_box(ctx, run, session, block).await?;
        return Ok(screen.map(|s| (s, false)));
    }
    let status = ctx
        .term
        .program_status(session, block)
        .await
        .map_err(term)?;
    if says_idle(&status) {
        let screen = empty_box(ctx, run, session, block).await?;
        return Ok(screen.map(|s| (s, false)));
    }
    let screen = capture(ctx, session, block).await?;
    let behind = ops::rests_behind_background(run.state, &status, &screen);
    Ok(behind.then_some((screen, true)))
}

async fn capture(ctx: &SpawnCtx, session: &str, block: &str) -> Result<String> {
    let screen = ctx.term.capture(session, block, 60).await;
    screen.map_err(|e| Error::Terminal(e.to_string()))
}

/// The screen of a tab whose input box is empty, with no draft set aside; `None` otherwise.
async fn empty_box(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    block: &str,
) -> Result<Option<String>> {
    if run.runtime.as_deref() == Some("opencode") {
        return empty_composer(ctx, session, block).await;
    }
    let screen = capture(ctx, session, block).await?;
    Ok(ops::no_draft(&screen).then_some(screen))
}

/// The screen of an opencode tab whose input box is empty; `None` otherwise.
pub(crate) async fn empty_composer(
    ctx: &SpawnCtx,
    session: &str,
    block: &str,
) -> Result<Option<String>> {
    let term = |e: crate::rex::RexError| Error::Terminal(e.to_string());
    // all rows, since the cursor's row counts from the top
    let screen = ctx.term.capture(session, block, u32::MAX).await;
    let screen = screen.map_err(term)?;
    // after the screen: a dialog that opens in between has the cursor by now
    let cursor = ctx.term.cursor(session, block).await.map_err(term)?;
    let empty = crate::opencode::launch::at_empty_composer(&screen, cursor);
    Ok(empty.then_some(screen))
}

/// Every record of the program says idle or done, and there is one; fleet's own tab badge is not
/// the program's state.
fn says_idle(status: &[ProgramStatus]) -> bool {
    let mut records = status.iter().filter(|s| !s.is_fleet_badge()).peekable();
    records.peek().is_some()
        && records.all(|s| matches!(s.state, ProgStatus::Idle | ProgStatus::Done))
}
