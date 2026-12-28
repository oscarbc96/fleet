//! Failover: classify a worker's error, move the run to the next model or runtime of its
//! persona's chain, or wait out a rate limit.

use std::collections::BTreeMap;

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::Result;
use crate::accounts;
use crate::config::{Config, FailoverStep, OnLimit};
use crate::events::{EventKind, raise_needs_owner};
use crate::link::worker;
use crate::ops;
use crate::protocol::{HookStatusParams, RunRef, SpawnOverrides};
use crate::spawn::SpawnCtx;
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, RunRow};
use crate::switch;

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
/// steps in order (`account` is skipped, see [`next_hop`]). `None` is the end of the chain.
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
    next_hop(cfg, persona, runtime, model, used, &[]).map(|h| (h.runtime, h.model))
}

/// Where a failover goes. An `account` hop keeps the runtime and model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hop {
    pub runtime: String,
    pub model: Option<String>,
    pub account: Option<String>,
}

/// The next hop by the configured steps in order. `accounts` are the eligible accounts of the
/// runtime other than the current one, best first.
pub fn next_hop(
    cfg: &Config,
    persona: &str,
    runtime: &str,
    model: Option<&str>,
    used: &[(String, Option<String>)],
    accounts: &[String],
) -> Option<Hop> {
    let chain: &[String] = cfg.failover_chain.get(persona).map_or(&[], Vec::as_slice);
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
            FailoverStep::Account => {
                if let Some(first) = accounts.first() {
                    return Some(Hop {
                        runtime: runtime.to_owned(),
                        model: model.map(str::to_owned),
                        account: Some(first.clone()),
                    });
                }
                None
            }
            FailoverStep::Model => rest().find(|(rt, _)| *rt == runtime),
            FailoverStep::Runtime => rest().find(|(rt, _)| *rt != runtime),
        };
        if let Some((rt, m)) = hit {
            return Some(Hop {
                runtime: rt.to_owned(),
                model: Some(m.to_owned()),
                account: None,
            });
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
    // the account and limits of a placed run are its host's business
    if state != "error" || run.host.is_some() {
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
            claude_login(ctx, &cfg, &run, kind).await?;
        }
    }
    if class == Class::Limit {
        limit_account(ctx, &cfg, &run, "rate_limit", reset_of(ctx, &run)).await?;
    }
    if blocks_account(&current(&cfg, &run).0, class, kind) {
        // a broken login or billing stays broken: selection skips the account, as for a limit
        limit_account(ctx, &cfg, &run, kind, None).await?;
    }
    if class == Class::Failover
        && kind == "billing_error"
        && current(&cfg, &run).0 == "opencode"
        && opencode_used_up(run.prog_msg.as_deref())
    {
        // an opencode Go limit used up: mark the account until its reset, else limit_wait.
        // Other opencode billing errors (an unavailable model) do not block the account.
        let reset = match reset_of(ctx, &run) {
            Some(at) => Some(at),
            None => usage_reset(ctx, &cfg, &run).await?,
        };
        limit_account(ctx, &cfg, &run, kind, reset).await?;
    }
    match (class, cfg.on_limit) {
        (Class::Failover, _) | (Class::Limit, OnLimit::Failover) => {
            fail_over(ctx, &cfg, &run, class, kind).await
        }
        _ => wait_out(ctx, &cfg, &run).await,
    }
}

/// An error of the account itself, not of the model or the server. Claude only: opencode also
/// reports an unavailable model as `billing_error`.
fn blocks_account(runtime: &str, class: Class, kind: &str) -> bool {
    runtime == "claude"
        && class == Class::Failover
        && matches!(kind, "authentication_failed" | "billing_error")
}

/// An opencode `billing_error` that says the account's Go limit is used up (a quota
/// exceeded), not one that only reports an unavailable model or a missing subscription.
fn opencode_used_up(text: Option<&str>) -> bool {
    let Some(t) = text.map(str::to_lowercase) else {
        return false;
    };
    [
        "quotaexceeded",
        "rate-limited",
        "quota exhausted",
        "limit is used up",
    ]
    .iter()
    .any(|m| t.contains(m))
        && !t.contains("entitlementerror")
}

/// When the limit of the run's error message resets, if it says.
fn reset_of(ctx: &SpawnCtx, run: &RunRow) -> Option<i64> {
    let msg = run.prog_msg.as_deref()?;
    reset_time(msg, ctx.clock.now(), TimeZone::system())
}

/// When the last Go usage reading of the run's account says its full window resets.
async fn usage_reset(ctx: &SpawnCtx, cfg: &Config, run: &RunRow) -> Result<Option<i64>> {
    let launch = ctx.store.latest_launch(run.id).await?;
    let Some(name) = launch.and_then(|l| l.account) else {
        return Ok(None);
    };
    Ok(accounts::opencode_limit(
        ctx.opencode_source().snapshot().get(&name),
        cfg.cswap.threshold,
        ctx.clock.now().as_second(),
    ))
}

fn fallback_reset(ctx: &SpawnCtx, cfg: &Config) -> i64 {
    ctx.clock.now().as_second() + cfg.liveness.limit_wait.as_secs() as i64
}

/// Whether [`on_status`] has still to answer the reported error: it is one it acts on, and the
/// run neither waits out a limit nor is paused.
pub(crate) fn unanswered(run: &RunRow) -> bool {
    let kind = run.prog_kind.as_deref().unwrap_or("");
    let class = classify_kind_or_text(kind, run.prog_msg.as_deref());
    !matches!(class, Class::Other | Class::Network)
        && run.limited_until.is_none()
        && run.waiting_reason.as_deref() != Some(REFUSAL_PAUSE)
}

/// The run waits out its rate limit.
async fn wait_out(ctx: &SpawnCtx, cfg: &Config, run: &RunRow) -> Result<()> {
    let until = reset_of(ctx, run).unwrap_or_else(|| fallback_reset(ctx, cfg));
    ctx.store.set_limited_until(run.id, Some(until)).await
}

/// Mark the account of the run's launch limited until `parsed`, else for `limit_wait`. The event
/// comes once per account and window, and so does the notification that
/// every account of the runtime is limited.
async fn limit_account(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    reason: &str,
    parsed: Option<i64>,
) -> Result<()> {
    let launch = ctx.store.latest_launch(run.id).await?;
    let Some(name) = launch.and_then(|l| l.account) else {
        return Ok(());
    };
    let now = ctx.clock.now().as_second();
    let limited: BTreeMap<String, i64> = ctx
        .store
        .account_states()
        .await?
        .into_iter()
        .filter_map(|s| Some((s.name, s.limited_until.filter(|u| *u > now)?)))
        .collect();
    let known = limited.get(&name).copied();
    // a guessed reset never moves one already known
    let until = parsed.or(known).unwrap_or_else(|| fallback_reset(ctx, cfg));
    accounts::mark_limited(&*ctx.store, &name, until, reason, now).await?;
    if known.is_none() {
        let text = format!(
            "account {name} limited until {}",
            accounts::clock_time(until)
        );
        ctx.hub
            .emit(EventKind::AccountLimited.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &text,
            ))
            .await?;
    }
    let (runtime, _, _) = current(cfg, run);
    let resets: Option<Vec<i64>> = cfg
        .accounts
        .iter()
        .filter(|(_, a)| a.runtime == runtime)
        .map(|(n, _)| {
            if *n == name {
                Some(until)
            } else {
                limited.get(n).copied()
            }
        })
        .collect();
    let Some(first) = resets.and_then(|r| r.into_iter().min()) else {
        return Ok(());
    };
    // run 0: once per window on this machine, however many runs hit it
    if ctx
        .store
        .notify_once(0, &format!("accounts-limited:{runtime}:{first}"))
        .await?
    {
        let text = format!(
            "all {runtime} accounts limited until {}",
            accounts::clock_time(first)
        );
        if let Err(e) = ctx.notifier.notify("fleet", &text) {
            tracing::warn!(error = %e, "accounts limited notification failed");
        }
    }
    Ok(())
}

/// The accounts an `account` hop may take: eligible, not the current one and, after an error
/// that blocks no account, not one this runtime and model already ran on.
async fn hop_accounts(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    blocked: bool,
    launches: &[LaunchRow],
) -> Result<Vec<String>> {
    let Some(current_name) = switch::source(launches).and_then(|l| l.account.as_deref()) else {
        return Ok(Vec::new());
    };
    let (rt, model, _) = current(cfg, run);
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
    let mut out = accounts::eligible(cfg, &view, &rt, &run.project, now);
    out.retain(|n| n != current_name);
    if !blocked {
        // else two failing accounts would hand the run back and forth for ever
        let used = used_entries(cfg, launches);
        out.retain(|n| {
            !launches
                .iter()
                .zip(&used)
                .any(|(l, (r, m))| l.account.as_ref() == Some(n) && *r == rt && *m == model)
        });
    }
    Ok(out)
}

/// The chain entries that cannot launch now: their runtime has accounts and none is eligible.
async fn limited_entries(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    persona: &str,
) -> Result<Vec<(String, Option<String>)>> {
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
    Ok(cfg
        .failover_chain
        .get(persona)
        .into_iter()
        .flatten()
        .filter_map(|e| entry(e))
        .filter(|(rt, _)| {
            cfg.accounts.values().any(|a| a.runtime == *rt)
                && accounts::eligible(cfg, &view, rt, &run.project, now).is_empty()
        })
        .map(|(rt, m)| (rt.to_owned(), Some(m.to_owned())))
        .collect())
}

/// An owner's pin yields to limit failover: a run leaving a limited pinned account is no longer
/// pinned (`fleet switch` pins it again). Without this the launch would still ask for it.
async fn yield_pin(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let Some(pin) = run.account.as_deref() else {
        return Ok(());
    };
    let now = ctx.clock.now().as_second();
    let limited = ctx
        .store
        .account_states()
        .await?
        .iter()
        .any(|s| s.name == pin && s.limited_until.is_some_and(|u| u > now));
    if limited {
        ctx.store.set_run_account(run.id, None).await?;
    }
    Ok(())
}

/// Waiting reason of a run paused on a refusal.
pub const REFUSAL_PAUSE: &str = "paused: refusal";

/// Seconds between two Claude login notifications of one account.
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
    let text = format!("{}: request refused by model safeguards", run.ticket);
    let key = format!("refusal/{launch}");
    let linked = worker::hub_notice(&*ctx.store, run.id, &key, &key, &text).await?;
    let fresh = match linked {
        Some(queued) => queued,
        None => {
            ctx.store
                .notify_once(run.id, &format!("refusal:{launch}"))
                .await?
        }
    };
    if !fresh {
        return Ok(());
    }
    ctx.hub
        .emit(EventKind::Refusal.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &text,
        ))
        .await?;
    if linked.is_some() {
        return Ok(());
    }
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

/// A Claude authentication error: tell the owner to log in, at most once per 6 h and account
/// on this machine, besides the failover.
async fn claude_login(ctx: &SpawnCtx, cfg: &Config, run: &RunRow, why: &str) -> Result<()> {
    let now = ctx.clock.now().as_second();
    let latest = ctx.store.latest_launch(run.id).await?;
    let launch = latest.as_ref().map(|l| l.id.clone()).unwrap_or_default();
    let account = latest.and_then(|l| l.account);
    let linked = ctx.store.link_launch_of_run(run.id).await?.is_some();
    let mut key = match &account {
        Some(name) => format!("claude_login.last:{name}"),
        None => "claude_login.last".to_owned(),
    };
    // a notice sent to the hub and one shown here do not silence each other
    if linked {
        key.push_str(":link");
    }
    let last = ctx
        .store
        .meta_get(&key)
        .await?
        .and_then(|v| v.parse::<i64>().ok());
    if last.is_some_and(|l| now - l < CLAUDE_LOGIN_EVERY_S) {
        return Ok(());
    }
    if linked {
        // the account goes by name: its selector can be an address
        let host = cfg.machine_name();
        let fix = match &account {
            Some(name) => format!("account {name} needs a login on host {host}"),
            None => format!("run /login in a Claude tab on host {host}"),
        };
        let text = format!("Claude account problem ({why}): {fix}");
        let once = format!("claude-login/{launch}");
        worker::hub_notice(&*ctx.store, run.id, &once, &once, &text).await?;
        ctx.store.meta_set(&key, &now.to_string()).await?;
        return Ok(());
    }
    ctx.store.meta_set(&key, &now.to_string()).await?;
    // `/login` in a plain tab signs in the default home only; `account add` opens the account's
    // cswap owns the login of its accounts
    let fix = match &account {
        Some(name) => match cfg.accounts.get(name).and_then(|a| a.cswap.as_deref()) {
            Some(sel) => format!("account {name} needs a login: run cswap login {sel}"),
            None => format!(
                "account {name} needs a login: run $FLEET_BIN account add {name} --runtime claude"
            ),
        },
        None => "run /login in a Claude tab".to_owned(),
    };
    let text = format!("Claude account problem ({why}): {fix}");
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

async fn fail_over(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    class: Class,
    kind: &str,
) -> Result<()> {
    let (rt, model, persona) = current(cfg, run);
    let mut from = label(&rt, model.as_deref());
    let launches = ctx.store.list_launches(run.id).await?;
    let used = used_entries(cfg, &launches);
    // a limit or a broken login: the account is out, not the model
    let blocked = class == Class::Limit || blocks_account(&rt, class, kind);
    let accounts = hop_accounts(ctx, cfg, run, blocked, &launches).await?;
    let ran = switch::source(&launches);
    let mut skip = used;
    if blocked && ran.is_some_and(|l| l.account.is_some()) {
        skip.extend(limited_entries(ctx, cfg, run, &persona).await?);
    }
    match next_hop(cfg, &persona, &rt, model.as_deref(), &skip, &accounts) {
        Some(hop) => {
            let mut to = label(&hop.runtime, hop.model.as_deref());
            let r = RunRef {
                project: run.project.clone(),
                ticket: run.ticket.clone(),
                kind: run.kind,
            };
            let o = match &hop.account {
                // same runtime and model: only the account changes
                Some(account) => {
                    if let Some(old) = ran.and_then(|l| l.account.as_deref()) {
                        from = format!("{from}@{old}");
                    }
                    to = format!("{to}@{account}");
                    SpawnOverrides {
                        unpinned: true,
                        ..switch::overrides(ctx, cfg, run, ran, account)?
                    }
                }
                None => SpawnOverrides {
                    runtime: Some(hop.runtime),
                    model: hop.model,
                    ..Default::default()
                },
            };
            if blocked {
                yield_pin(ctx, run).await?;
            }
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
        // a limit on an account passes: wait for it instead of failing the run
        None if class == Class::Limit && ran.is_some_and(|l| l.account.is_some()) => {
            wait_out(ctx, cfg, run).await?;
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
        if run.host.is_some() {
            return Ok(());
        }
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

    #[test]
    fn opencode_quota_errors_are_used_up() {
        assert!(opencode_used_up(Some(
            "QuotaExceeded: monthly token quota exhausted for this account"
        )));
        assert!(opencode_used_up(Some(
            "rate-limited: your Go limit is used up"
        )));
        assert!(opencode_used_up(Some("quota exhausted, resets at 14:30")));
        // an unavailable model or a missing subscription is not the limit being used up
        assert!(!opencode_used_up(Some("model foo is not available")));
        assert!(!opencode_used_up(Some(
            "EntitlementError: OpenCode Go subscription required."
        )));
        assert!(!opencode_used_up(None));
    }
}
