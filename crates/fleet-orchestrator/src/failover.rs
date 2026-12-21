//! Failover: classify a worker's error, move the run to the next model or runtime of its
//! persona's chain, or wait out a rate limit.

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::Result;
use crate::config::{Config, FailoverStep, OnLimit};
use crate::events::{EventKind, raise_needs_owner};
use crate::ops;
use crate::protocol::{HookStatusParams, RunRef, SpawnOverrides};
use crate::spawn::SpawnCtx;
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, RunRow};

/// What an error kind asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Failover,
    Limit,
    /// The model refused the request: pause, never fail over.
    Refusal,
    /// A connectivity error: the network pause handles it, nothing to fail over.
    Network,
    Other,
}

pub fn classify(kind: &str) -> Class {
    match kind {
        "billing_error" | "authentication_failed" | "server_error" => Class::Failover,
        "rate_limit" => Class::Limit,
        "refusal" | "model_refusal" => Class::Refusal,
        "network" => Class::Network,
        _ => Class::Other,
    }
}

/// [`classify`], reading the error text when the kind says nothing (`unknown` or empty).
pub fn classify_kind_or_text(kind: &str, text: Option<&str>) -> Class {
    if (kind.is_empty() || kind == "unknown")
        && let Some(t) = text
    {
        return classify(crate::classify::classify_text(t).kind());
    }
    classify(kind)
}

fn entry(e: &str) -> Option<(&str, &str)> {
    e.split_once(':')
}

/// The next `(runtime, model)` of the persona's chain after the current one, by the configured
/// steps in order (`account` is skipped: no accounts yet). `None` is the end of the chain.
pub fn next(
    cfg: &Config,
    persona: &str,
    runtime: &str,
    model: Option<&str>,
) -> Option<(String, Option<String>)> {
    next_excluding(cfg, persona, runtime, model, &[])
}

/// What the run's launches already ran, as `(runtime, model)`, read from the launch rows only:
/// the run's current runtime and model (which an edit or a failover may have changed since)
/// never stand in for a launch. Every launch records its effective values; a legacy launch
/// without them counts as `<default runtime>:<default model>` when the config names a default
/// model, else as the runtime alone.
pub fn used_entries(cfg: &Config, launches: &[LaunchRow]) -> Vec<(String, Option<String>)> {
    launches
        .iter()
        .map(|l| {
            (
                l.runtime
                    .clone()
                    .unwrap_or_else(|| cfg.defaults.runtime.clone()),
                l.model.clone().or_else(|| cfg.defaults.model.clone()),
            )
        })
        .collect()
}

/// [`next`], never returning an entry in `used`: a chain that loops (an old config or DB) ends
/// instead of cycling.
pub fn next_excluding(
    cfg: &Config,
    persona: &str,
    runtime: &str,
    model: Option<&str>,
    used: &[(String, Option<String>)],
) -> Option<(String, Option<String>)> {
    let chain = cfg.failover_chain.get(persona)?;
    // The first entry equal to the run's; a run outside the chain starts before entry 0.
    let after = model
        .and_then(|m| {
            chain
                .iter()
                .position(|e| entry(e) == Some((runtime, m)))
                .map(|i| i + 1)
        })
        .unwrap_or(0);
    let rest = || {
        chain
            .iter()
            .skip(after)
            .filter_map(|e| entry(e))
            .filter(|(rt, m)| {
                !used
                    .iter()
                    .any(|(ur, um)| ur == rt && um.as_deref() == Some(m))
            })
    };
    for step in &cfg.failover {
        let hit = match step {
            FailoverStep::Account => None,
            FailoverStep::Model => rest().find(|(rt, _)| *rt == runtime),
            FailoverStep::Runtime => rest().find(|(rt, _)| *rt != runtime),
        };
        if let Some((rt, m)) = hit {
            return Some((rt.to_owned(), Some(m.to_owned())));
        }
    }
    None
}

pub(crate) fn current(cfg: &Config, run: &RunRow) -> (String, Option<String>, String) {
    (
        run.runtime
            .clone()
            .unwrap_or_else(|| cfg.defaults.runtime.clone()),
        run.model.clone().or_else(|| cfg.defaults.model.clone()),
        run.persona
            .clone()
            .unwrap_or_else(|| cfg.defaults.persona.clone()),
    )
}

pub(crate) fn label(runtime: &str, model: Option<&str>) -> String {
    match model {
        Some(m) => format!("{runtime}:{m}"),
        None => runtime.to_owned(),
    }
}

/// Overrides for the relaunch of a worker that died after a failover-class error.
pub fn on_exit(cfg: &Config, run: &RunRow) -> SpawnOverrides {
    on_exit_excluding(cfg, run, &[])
}

/// [`on_exit`] skipping entries the run's launches already used.
pub fn on_exit_excluding(
    cfg: &Config,
    run: &RunRow,
    used: &[(String, Option<String>)],
) -> SpawnOverrides {
    let failover = run
        .prog_kind
        .as_deref()
        .is_some_and(|k| classify(k) == Class::Failover);
    if !failover {
        return SpawnOverrides::default();
    }
    let (rt, model, persona) = current(cfg, run);
    match next_excluding(cfg, &persona, &rt, model.as_deref(), used) {
        Some((runtime, model)) => SpawnOverrides {
            runtime: Some(runtime),
            model,
            ..Default::default()
        },
        None => SpawnOverrides::default(),
    }
}

/// `resets at HH:MM` in the message: the next such local time after `now`.
fn reset_time(msg: &str, now: Timestamp, tz: TimeZone) -> Option<i64> {
    let rest = msg.split("resets at ").nth(1)?;
    let (h, rest) = rest.split_once(':')?;
    let h: i64 = h.trim().parse().ok()?;
    let m: i64 = rest.get(..2)?.parse().ok()?;
    if !(0..24).contains(&h) || !(0..60).contains(&m) {
        return None;
    }
    let local = now.as_second() + i64::from(tz.to_offset(now).seconds());
    let ahead = (h * 3600 + m * 60 - local.rem_euclid(86_400)).rem_euclid(86_400);
    Some(now.as_second() + if ahead == 0 { 86_400 } else { ahead })
}

/// A status from the run's current launch was applied. Only `error` acts. The caller checks
/// that the status belongs to the latest launch ([`after_status`] does).
pub async fn on_status(
    ctx: &SpawnCtx,
    run: &RunRow,
    state: &str,
    kind: Option<&str>,
) -> Result<()> {
    if state != "error" {
        return Ok(());
    }
    let kind = kind.unwrap_or("");
    // an `unknown` kind with text is read from the text (the hook already does it; a status
    // that arrived another way is classified here)
    let class = classify_kind_or_text(kind, run.prog_msg.as_deref());
    if matches!(class, Class::Other | Class::Network) {
        return Ok(());
    }
    // the row handed in may be stale: a run that already moved on is left alone
    let run = ctx.store.get_run(run.id).await?;
    if !matches!(run.state, RunState::Running | RunState::Blocked) {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
    if class == Class::Refusal {
        return refuse(ctx, &run).await;
    }
    if class == Class::Failover && kind == "authentication_failed" {
        let (rt, _, _) = current(&cfg, &run);
        if rt == "claude" {
            claude_login(ctx, &run, kind).await?;
        }
    }
    match (class, cfg.on_limit) {
        (Class::Failover, _) | (Class::Limit, OnLimit::Failover) => {
            fail_over(ctx, &cfg, &run, kind).await
        }
        _ => {
            let now = ctx.clock.now();
            let until = run
                .prog_msg
                .as_deref()
                .and_then(|m| reset_time(m, now, TimeZone::system()))
                .unwrap_or(now.as_second() + cfg.liveness.limit_wait.as_secs() as i64);
            ctx.store.set_limited_until(run.id, Some(until)).await
        }
    }
}

/// Waiting reason of a run paused on a refusal.
pub const REFUSAL_PAUSE: &str = "paused: refusal";

/// Hours between two Claude login notifications, machine-wide.
const CLAUDE_LOGIN_EVERY_S: i64 = 6 * 3600;

/// The model refused: the run is paused (no failover, no limit wait). The event, the
/// notification and the review item come once per launch.
async fn refuse(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    ctx.store
        .set_waiting_reason(run.id, Some(REFUSAL_PAUSE.to_owned()))
        .await?;
    let launch = ctx
        .store
        .latest_launch(run.id)
        .await?
        .map(|l| l.id)
        .unwrap_or_default();
    if !ctx
        .store
        .notify_once(run.id, &format!("refusal:{launch}"))
        .await?
    {
        return Ok(());
    }
    let text = format!("{}: request refused by model safeguards", run.ticket);
    ctx.hub
        .emit(EventKind::Refusal.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &text,
        ))
        .await?;
    if let Err(e) = ctx.notifier.notify("fleet", &text) {
        tracing::warn!(error = %e, "refusal notification failed");
    }
    if let Err(e) = crate::reviewq::daemon_item(
        &ctx.hub,
        Some(run),
        &run.project,
        &run.ticket,
        "refusal",
        &text,
        None,
    )
    .await
    {
        tracing::warn!(error = %e, "filing the refusal item failed");
    }
    Ok(())
}

/// A Claude authentication error: tell the owner to log in, at most once per 6 h on this
/// machine, besides the failover.
async fn claude_login(ctx: &SpawnCtx, run: &RunRow, why: &str) -> Result<()> {
    let now = ctx.clock.now().as_second();
    let last = ctx
        .store
        .meta_get("claude_login.last")
        .await?
        .and_then(|v| v.parse::<i64>().ok());
    if last.is_some_and(|l| now - l < CLAUDE_LOGIN_EVERY_S) {
        return Ok(());
    }
    ctx.store
        .meta_set("claude_login.last", &now.to_string())
        .await?;
    let text = format!("Claude account problem ({why}): run /login in a Claude tab");
    if let Err(e) = ctx.notifier.notify("fleet", &text) {
        tracing::warn!(error = %e, "claude login notification failed");
    }
    if let Err(e) = crate::reviewq::daemon_item(
        &ctx.hub,
        Some(run),
        &run.project,
        &run.ticket,
        "claude-login",
        &text,
        None,
    )
    .await
    {
        tracing::warn!(error = %e, "filing the claude-login item failed");
    }
    Ok(())
}

async fn fail_over(ctx: &SpawnCtx, cfg: &Config, run: &RunRow, kind: &str) -> Result<()> {
    let (rt, model, persona) = current(cfg, run);
    let from = label(&rt, model.as_deref());
    let used = used_entries(cfg, &ctx.store.list_launches(run.id).await?);
    match next_excluding(cfg, &persona, &rt, model.as_deref(), &used) {
        Some((to_rt, to_model)) => {
            let to = label(&to_rt, to_model.as_deref());
            let r = RunRef {
                project: run.project.clone(),
                ticket: run.ticket.clone(),
                kind: run.kind,
            };
            let o = SpawnOverrides {
                runtime: Some(to_rt),
                model: to_model,
                ..Default::default()
            };
            // the trust watcher runs detached
            ops::relaunch_or_fail(ctx, &r, &o).await?;
            ctx.hub
                .emit(EventKind::Failover.new_event(
                    Some(&run.project),
                    Some(run.id),
                    Some(&run.ticket),
                    &format!("{from} -> {to} ({kind})"),
                ))
                .await?;
        }
        None => {
            ctx.store
                .transition(
                    run.id,
                    RunState::Failed,
                    Cause::Daemon,
                    Some(format!("failover chain ended after {kind}")),
                )
                .await?;
            ctx.store
                .set_fail_kind(run.id, Some("failover_end"))
                .await?;
            raise_needs_owner(
                &ctx.hub,
                ctx.notifier.as_ref(),
                run,
                crate::reviewq::Reason::FailoverEnd.as_str(),
                &format!("{kind}: no next model or runtime"),
            )
            .await?;
        }
    }
    Ok(())
}

/// The daemon's hook for an applied `hook_status`: failover acts only on an error of the run's
/// latest launch. Failures are logged; the status itself already applied.
pub async fn after_status(ctx: &SpawnCtx, p: &HookStatusParams) {
    if p.state != "error" {
        return;
    }
    let res: Result<()> = async {
        let Some(run) = ctx.store.run_by_dir(&p.run_dir).await? else {
            return Ok(());
        };
        let current = ctx.store.latest_launch(run.id).await?;
        if current.is_none_or(|l| l.id != p.launch_id) {
            return Ok(());
        }
        on_status(ctx, &run, &p.state, p.kind.as_deref()).await
    }
    .await;
    if let Err(e) = res {
        tracing::warn!(error = %e, run_dir = %p.run_dir, "failover after status failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_time_is_the_next_occurrence() {
        let now: Timestamp = "2026-12-19T10:00:00Z".parse().unwrap();
        let t = |m| reset_time(m, now, TimeZone::UTC).unwrap();
        assert_eq!(
            t("limit hit, resets at 14:30"),
            now.as_second() + 4 * 3600 + 1800
        );
        assert_eq!(t("resets at 9:05"), now.as_second() + 23 * 3600 + 5 * 60);
        assert!(reset_time("no time here", now, TimeZone::UTC).is_none());
    }
}
