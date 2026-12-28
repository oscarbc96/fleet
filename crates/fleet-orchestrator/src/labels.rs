//! The Rex tab label follows the run: fleetd's tick compares the text each tab should show with
//! the one last written and writes only a change, so a state change never waits for Rex.

use crate::Result;
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{LaunchRow, RunFilter, RunRow};

/// Seconds before a label Rex refused is written again.
const RETRY_S: i64 = 60;

/// `meta` key of the label last written for a launch: `<retry after, 0 = written>\t<text>`.
fn key(launch: &str) -> String {
    format!("label:{launch}")
}

/// What opencode's plugin reports where it says more than the run state.
fn program(run: &RunRow) -> Option<&'static str> {
    if run.runtime.as_deref() != Some("opencode") || run.state != RunState::Running {
        return None;
    }
    match (run.prog_state.as_deref()?, run.prog_kind.as_deref()) {
        ("idle", Some("interrupted")) => Some("interrupted"),
        ("idle", _) => Some("idle"),
        ("working", Some("retry")) => Some("retry"),
        ("working", Some("network")) => Some("network"),
        ("error", _) => Some("error"),
        _ => None,
    }
}

/// `<ticket> <state>[ (<program>)] <title>[ ci:<checks>]`.
fn text(run: &RunRow) -> String {
    let title = crate::link::exec::spawn_file(run).map_or_else(|_| String::new(), |s| s.title);
    let mut state = run.state.as_str().to_owned();
    if let Some(p) = program(run) {
        state = format!("{state} ({p})");
    }
    let base = crate::spawn::label(&run.ticket, &state, &title);
    crate::checks::label_with_ci(base.trim_end(), run.checks.as_deref())
}

/// Note that the tab of `launch` shows `label`.
pub(crate) async fn written(ctx: &SpawnCtx, launch: &str, label: &str) {
    if let Err(e) = ctx
        .store
        .meta_set(&key(launch), &format!("0\t{label}"))
        .await
    {
        tracing::warn!(error = %e, "label record failed");
    }
}

/// Write the label of `run`'s tab if its text changed. A failure is logged, never returned by
/// Rex: the same text is tried again after [`RETRY_S`], a tab that is gone not at all.
pub(crate) async fn sync(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    // before a launch the tab is the last one's, and a closed run's is closed or says `stopped`
    if matches!(
        run.state,
        RunState::Queued | RunState::Spawning | RunState::Closed
    ) {
        return Ok(());
    }
    let Some(launch) = ctx.store.latest_launch(run.id).await? else {
        return Ok(());
    };
    // a host's window id names nothing here: the host writes that label
    let LaunchRow {
        id,
        window_id: Some(window),
        host: None,
        ..
    } = launch
    else {
        return Ok(());
    };
    let Some(session) = run
        .rex_session
        .clone()
        .or_else(|| (ctx.cfg_for)(&run.project).rex_session)
    else {
        return Ok(());
    };
    let label = text(run);
    let now = ctx.clock.now().as_second();
    if let Some(last) = ctx.store.meta_get(&key(&id)).await?
        && let Some((retry, shown)) = last.split_once('\t')
        && shown == label
        && retry.parse().is_ok_and(|t: i64| t == 0 || now < t)
    {
        return Ok(());
    }
    match ctx.term.set_label(&session, &window, &label).await {
        Ok(()) | Err(crate::rex::RexError::NotFound { .. }) => written(ctx, &id, &label).await,
        Err(e) => {
            tracing::warn!(error = %e, ticket = %run.ticket, "label update failed");
            let v = format!("{}\t{label}", now + RETRY_S);
            ctx.store.meta_set(&key(&id), &v).await?;
        }
    }
    Ok(())
}

/// Every open run with a tab on this machine.
pub async fn pass(ctx: &SpawnCtx) -> Result<()> {
    let open = RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(open).await? {
        sync(ctx, &run).await?;
    }
    Ok(())
}
