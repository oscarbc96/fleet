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
    Other,
}

pub fn classify(kind: &str) -> Class {
    match kind {
        "billing_error" | "authentication_failed" | "server_error" => Class::Failover,
        "rate_limit" => Class::Limit,
        _ => Class::Other,
    }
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

/// What the run's launches already ran, as `(runtime, model)`.
///
/// A launch with no recorded runtime/model ran the run's own, else the config defaults.
pub fn used_entries(
    cfg: &Config,
    run: &RunRow,
    launches: &[LaunchRow],
) -> Vec<(String, Option<String>)> {
    launches
        .iter()
        .map(|l| {
            (
                l.runtime
                    .clone()
                    .or_else(|| run.runtime.clone())
                    .unwrap_or_else(|| cfg.defaults.runtime.clone()),
                l.model
                    .clone()
                    .or_else(|| run.model.clone())
                    .or_else(|| cfg.defaults.model.clone()),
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
    let class = classify(kind);
    if class == Class::Other {
        return Ok(());
    }
    // the row handed in may be stale: a run that already moved on is left alone
    let run = ctx.store.get_run(run.id).await?;
    if !matches!(run.state, RunState::Running | RunState::Blocked) {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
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

async fn fail_over(ctx: &SpawnCtx, cfg: &Config, run: &RunRow, kind: &str) -> Result<()> {
    let (rt, model, persona) = current(cfg, run);
    let from = label(&rt, model.as_deref());
    let used = used_entries(cfg, run, &ctx.store.list_launches(run.id).await?);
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
                "failover_end",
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
