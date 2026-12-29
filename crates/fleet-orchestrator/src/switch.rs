//! Moving a run to another account: `fleet switch`, and what the account step of failover
//! shares with it.

use std::path::Path;

use crate::accounts::{self, Pick};
use crate::config::{ClaudeSwitch, Config};
use crate::events::EventKind;
use crate::ops;
use crate::protocol::{SpawnOverrides, SwitchParams, SwitchView};
use crate::spawn::{self, Mode, SpawnCtx};
use crate::state::RunState;
use crate::store::{LaunchRow, RunId, RunRow, Verdict};
use crate::{Error, Result};

const HANDOFF: &str = include_str!("../templates/handoff.md");

/// One switch at a time: an immediate request and a tick never both relaunch a run.
static SWITCHING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn runtime_of<'a>(cfg: &'a Config, run: &'a RunRow) -> &'a str {
    run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime)
}

/// How a run of `runtime` moves: opencode keeps its session and only switches auth.
fn how(cfg: &Config, runtime: &str) -> &'static str {
    match (runtime, cfg.switch.claude) {
        ("opencode", _) => "auth",
        (_, ClaudeSwitch::Resume) => "resume",
        (_, ClaudeSwitch::Handoff) => "handoff",
    }
}

/// Leave the handoff note in the run's inbox, read by the next launch.
pub(crate) fn handoff_note(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    from: &str,
    to: &str,
) -> Result<()> {
    let text = cfg
        .templates
        .0
        .get("handoff")
        .map_or(HANDOFF, String::as_str)
        .trim_end()
        .replace("{run}", &run.id.to_string())
        .replace("{ticket}", &run.ticket)
        .replace("{old}", from)
        .replace("{new}", to)
        .replace("{run_dir}", &run.run_dir);
    ops::inbox_note(ctx, Path::new(&run.run_dir), &text)
}

/// The last launch that ran: an abandoned one never opened, so it has no session and its
/// account never took over.
pub(crate) fn source(launches: &[LaunchRow]) -> Option<&LaunchRow> {
    launches
        .iter()
        .rev()
        .find(|l| l.verdict != Some(Verdict::Abandoned))
}

/// The account the run is on: its last launch's, else the one it asks for.
fn current_account<'a>(run: &'a RunRow, latest: Option<&'a LaunchRow>) -> Option<&'a str> {
    latest
        .and_then(|l| l.account.as_deref())
        .or(run.account.as_deref())
}

/// The relaunch overrides that move `run` to account `to`. In handoff mode the note goes to the
/// inbox here.
pub(crate) fn overrides(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    latest: Option<&LaunchRow>,
    to: &str,
) -> Result<SpawnOverrides> {
    let mut o = SpawnOverrides {
        account: Some(to.to_owned()),
        ..Default::default()
    };
    match (how(cfg, runtime_of(cfg, run)), latest) {
        ("auth", _) => {}
        ("resume", Some(l)) => o.resume_session = Some(accounts::launch_session(l).to_owned()),
        _ => {
            let from = current_account(run, latest).unwrap_or("default");
            handoff_note(ctx, cfg, run, from, to)?;
        }
    }
    Ok(o)
}

/// Refuse a target account that does not exist, is of another runtime or cannot take a launch.
async fn check(ctx: &SpawnCtx, cfg: &Config, run: &RunRow, name: &str) -> Result<()> {
    let refuse = |m: String| Err(Error::Other(m));
    let Some(account) = cfg.accounts.get(name) else {
        return refuse(format!("no account {name}"));
    };
    let runtime = runtime_of(cfg, run);
    if account.runtime != runtime {
        return refuse(format!(
            "account {name} is {}, run {} is {runtime}",
            account.runtime, run.ticket
        ));
    }
    let now = ctx.clock.now().as_second();
    let view = accounts::view(
        &*ctx.store,
        cfg,
        &ctx.paths,
        Some(ctx.cswap_source()),
        Some(ctx.opencode_source()),
        now,
    )
    .await?;
    if let Some(state) = view.states.get(name) {
        if let Some(until) = state.limited_until.filter(|u| *u > now) {
            return refuse(format!(
                "account {name} is limited until {}",
                accounts::clock_time(until)
            ));
        }
        if state.paused {
            return refuse(format!("account {name} is paused"));
        }
    }
    // budget and projects: a relaunch that would only be held must not cost the live worker
    match accounts::pick(
        cfg,
        &ctx.paths,
        &view,
        runtime,
        &run.project,
        Some(name),
        now,
    ) {
        Pick::Hold(reason) => refuse(reason),
        _ => Ok(()),
    }
}

async fn finish(
    ctx: &SpawnCtx,
    run: &RunRow,
    from: Option<&str>,
    to: &str,
    mode: &str,
) -> Result<()> {
    ctx.store.set_run_account(run.id, Some(to)).await?;
    ctx.store.clear_switch_to(run.id, to).await?;
    let text = format!("{} -> {to} ({mode})", from.unwrap_or("default"));
    ctx.hub
        .emit(EventKind::Switched.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &text,
        ))
        .await?;
    Ok(())
}

/// Relaunch `run` on `to`, then finish or roll back the switch. `false`: the relaunch was
/// deferred, the switch is still pending. The caller holds the run's lock and read `run` under it.
async fn act(ctx: &SpawnCtx, cfg: &Config, run: &RunRow, to: &str, mode: Mode) -> Result<bool> {
    let launches = ctx.store.list_launches(run.id).await?;
    let latest = launches.last();
    let ran = source(&launches);
    let from = current_account(run, ran).map(str::to_owned);
    let o = overrides(ctx, cfg, run, ran, to)?;
    let seen = latest.map(|l| l.id.clone());
    // the trust watcher runs detached
    if let Err(e) = Box::pin(ops::relaunch_or_fail_held(ctx, &o, run, seen, mode)).await {
        ctx.store.clear_switch_to(run.id, to).await?;
        return Err(e);
    }
    let after = ctx.store.latest_launch(run.id).await?;
    let launched = after.is_some_and(|l| {
        latest.is_none_or(|b| b.id != l.id)
            && l.ended_at.is_none()
            && l.account.as_deref() == Some(to)
    });
    // a held relaunch is queued and keeps the account: the queue launches it there
    let queued = ctx.store.get_run(run.id).await?.state == RunState::Queued;
    if launched || queued {
        finish(
            ctx,
            run,
            from.as_deref(),
            to,
            how(cfg, runtime_of(cfg, run)),
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

/// Only a live run of this machine can switch.
fn switchable(run: &RunRow) -> Result<()> {
    if ops::routed(run).is_some() {
        return Err(Error::Other(
            "switch is not available for runs on a worker host yet".into(),
        ));
    }
    if !matches!(run.state, RunState::Running | RunState::Blocked) {
        return Err(Error::Other(format!(
            "{} is {}: only a live run can switch",
            run.ticket,
            run.state.as_str()
        )));
    }
    Ok(())
}

/// `switch`: validate, then act at once (`now`) or when the worker is next idle.
pub async fn request(ctx: &SpawnCtx, p: SwitchParams) -> Result<SwitchView> {
    let _one = SWITCHING.lock().await;
    let mut run = crate::prloop::work_run(ctx, p.project.as_deref(), &p.run).await?;
    switchable(&run)?;
    // `--now` waits for the run and holds it until the switch is over
    let _guard = match p.now {
        true => Some(ctx.run_locks.lock_for(run.id).lock_owned().await),
        false => None,
    };
    if p.now {
        // what was read before the lock may be over
        run = ctx.store.get_run(run.id).await?;
        switchable(&run)?;
    }
    let cfg = (ctx.cfg_for)(&run.project);
    check(ctx, &cfg, &run, &p.account).await?;
    let launches = ctx.store.list_launches(run.id).await?;
    let mut view = SwitchView {
        run: run.ticket.clone(),
        from: current_account(&run, source(&launches)).map(str::to_owned),
        to: p.account.clone(),
        mode: how(&cfg, runtime_of(&cfg, &run)).to_owned(),
        pending: true,
    };
    let waiting = Mode {
        asked: None,
        defer: true,
        opened: None,
        claimed: None,
        force: false,
    };
    // a blocked worker waits on the owner: a relaunch would drop its question
    if p.now && run.state == RunState::Running {
        // stored before the launch: an older pending switch must not outlive this one
        ctx.store.set_switch_to(run.id, Some(&p.account)).await?;
        match act(ctx, &cfg, &run, &p.account, waiting).await {
            Ok(done) => view.pending = !done,
            // the operator hears of the failure: nothing goes on behind their back
            Err(e) => {
                ctx.store.clear_switch_to(run.id, &p.account).await?;
                return Err(e);
            }
        }
    } else {
        ctx.store.set_switch_to(run.id, Some(&p.account)).await?;
    }
    Ok(view)
}

/// Act on the pending switches whose worker is idle. Never waits for a launch: a relaunch goes
/// on in its own task, and what is busy is looked at next time.
pub async fn tick(ctx: &SpawnCtx) -> Result<()> {
    let Ok(_one) = SWITCHING.try_lock() else {
        tracing::debug!("busy: the pending switches wait");
        return Ok(());
    };
    for run in ctx.store.runs_with_switch().await? {
        if let Err(e) = step(ctx, run.id).await {
            tracing::warn!(ticket = %run.ticket, error = %e, "account switch failed");
        }
    }
    Ok(())
}

/// Idle, or an opencode turn that ended in an error, which no `idle` follows. An error that
/// failover has still to answer is left to it.
fn at_rest(run: &RunRow) -> bool {
    match run.prog_state.as_deref() {
        Some("idle") => true,
        Some("error") => {
            run.runtime.as_deref() == Some("opencode") && !crate::failover::unanswered(run)
        }
        _ => false,
    }
}

async fn step(ctx: &SpawnCtx, id: RunId) -> Result<()> {
    let Ok(guard) = ctx.run_locks.lock_for(id).try_lock_owned() else {
        tracing::debug!(run = id, "busy: the switch waits");
        return Ok(());
    };
    // read under the lock: what the pass listed may be over
    let run = ctx.store.get_run(id).await?;
    let Some(to) = run.switch_to.clone() else {
        return Ok(());
    };
    if ops::routed(&run).is_some() {
        return ctx.store.set_switch_to(run.id, None).await;
    }
    match run.state {
        RunState::Running | RunState::Blocked => {}
        // nothing left to move
        RunState::Failed | RunState::Closing | RunState::Closed => {
            return ctx.store.set_switch_to(run.id, None).await;
        }
        _ => return Ok(()),
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let launches = ctx.store.list_launches(run.id).await?;
    // a deferred relaunch or a failover already got there
    if let Some((l, before)) = launches.split_last()
        && l.ended_at.is_none()
        && l.account.as_deref() == Some(to.as_str())
    {
        let from = source(before).and_then(|l| l.account.as_deref());
        return finish(ctx, &run, from, &to, how(&cfg, runtime_of(&cfg, &run))).await;
    }
    // the question stays until it is answered; the switch stays pending
    if run.state == RunState::Blocked || !at_rest(&run) {
        return Ok(());
    }
    // a deferred relaunch is the liveness retry's: it holds that relaunch's overrides
    if ctx
        .store
        .meta_get(&ops::relaunch_retry_key(run.id))
        .await?
        .is_some()
    {
        return Ok(());
    }
    if let Err(e) = check(ctx, &cfg, &run, &to).await {
        // an account gone from the config, or of another runtime, never becomes valid
        if cfg
            .accounts
            .get(&to)
            .is_none_or(|a| a.runtime != runtime_of(&cfg, &run))
        {
            ctx.store.set_switch_to(run.id, None).await?;
            return Err(e);
        }
        tracing::debug!(ticket = %run.ticket, error = %e, "switch waits");
        return Ok(());
    }
    // shutting down: the switch stays pending for the next daemon
    if ctx.run_locks.launches.is_closed() {
        return Ok(());
    }
    let work = move |ctx: SpawnCtx, opened| async move {
        let mode = Mode {
            asked: None,
            defer: true,
            opened: Some(opened),
            claimed: None,
            force: false,
        };
        act(&ctx, &cfg, &run, &to, mode).await.map(drop)
    };
    // the task logs its own failure
    let _ = spawn::detach(ctx, id, guard, "account switch failed", work).await;
    Ok(())
}
