//! Liveness: a stall flag for quiet runs, a reset after the machine slept, and a capped
//! relaunch of workers that died. A stall is a flag on the run (`stalled_at`), not a state.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Mutex;

use jiff::Timestamp;

use crate::Result;
use crate::events::{EventKind, clear_needs_owner, raise_needs_owner};
use crate::protocol::RunRef;
use crate::spawn::SpawnCtx;
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, RunFilter, RunParams, RunRow};

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PassReport {
    pub stalled: Vec<i64>,
    pub cleared: Vec<i64>,
    pub relaunched: Vec<i64>,
    pub capped: Vec<i64>,
}

#[derive(Debug, Default)]
pub struct Liveness {
    /// Wall and monotonic readings of the previous pass.
    last_tick: Mutex<Option<(Timestamp, std::time::Duration)>>,
    reset_at: Mutex<Option<Timestamp>>,
    /// Failed `continue` attempts per run since its limit wait ended.
    say_fails: Mutex<std::collections::HashMap<i64, u32>>,
}

/// How much further the wall clock may move than the monotonic clock between two passes
/// before the machine counts as having slept (clock steps and timer jitter stay below it).
const SLEEP_SLACK_MS: i128 = 5_000;

/// Priority a requeued dead worker gets, so the next queue pass places it first.
pub const RELAUNCH_PRIORITY: i64 = 1000;

/// Failed `say continue` attempts after a limit wait before the run is flagged stalled.
pub const CONTINUE_ATTEMPTS: u32 = 3;

/// Run dirs of the build-lock holders whose process still exists. A holder killed without a
/// release (a dead tab, a lost RPC) must not keep its run looking busy.
pub fn live_holder_dirs(
    holders: impl IntoIterator<Item = (u32, Option<String>)>,
) -> HashSet<String> {
    holders
        .into_iter()
        .filter(|(pid, _)| crate::buildlock::pid_alive(*pid))
        .filter_map(|(_, d)| d)
        .collect()
}

fn mtime(p: &Path) -> Option<Timestamp> {
    let m = std::fs::metadata(p).ok()?.modified().ok()?;
    Timestamp::try_from(m).ok()
}

/// The newest sign of life: the launch start, the last progress, and the mtimes of `beat`,
/// `status` and `report.md` in the run dir.
pub fn last_activity(run: &RunRow, launch: &LaunchRow, run_dir: &Path) -> Timestamp {
    let secs = |s: Option<i64>| s.and_then(|s| Timestamp::from_second(s).ok());
    [
        secs(launch.started_at),
        secs(run.prog_at),
        mtime(&run_dir.join("beat")),
        mtime(&run_dir.join("status")),
        mtime(&run_dir.join("report.md")),
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(Timestamp::UNIX_EPOCH)
}

/// Timestamp (seconds) written by the `tool` marker: `<secs> <command>`.
fn tool_started(run_dir: &Path) -> Option<i64> {
    let text = std::fs::read_to_string(run_dir.join("tool")).ok()?;
    text.split_whitespace().next()?.parse().ok()
}

impl Liveness {
    pub fn new() -> Liveness {
        Liveness::default()
    }

    /// One liveness pass. `lock_run_dirs` are the run dirs that hold a build slot (a waiter is
    /// covered by its `tool` marker). A second stall of the same run emits the event but no new
    /// notification (notifications dedupe per run and reason). A tab the owner closes by hand
    /// counts as a death and relaunches under the cap; `stop` never does.
    pub async fn pass(
        &self,
        ctx: &SpawnCtx,
        lock_run_dirs: &HashSet<String>,
    ) -> Result<PassReport> {
        let now = ctx.clock.now();
        let now_s = now.as_second();
        let mut report = PassReport::default();
        {
            let mono = ctx.clock.monotonic();
            let mut last = self.last_tick.lock().expect("last_tick lock");
            // The first pass counts as a wake: workers kept running while fleetd was away.
            // After that a sleep is wall time the monotonic clock did not see; a slow pass
            // (inline launches, a gate wait) moves both clocks alike and is not a sleep.
            let slept = last.is_none_or(|(wall, m)| {
                let wall_ms = i128::from(now.as_millisecond() - wall.as_millisecond());
                let mono_ms = mono.saturating_sub(m).as_millis() as i128;
                wall_ms - mono_ms > SLEEP_SLACK_MS
            });
            if slept {
                *self.reset_at.lock().expect("reset_at lock") = Some(now);
            }
            *last = Some((now, mono));
        }
        let reset_at = *self.reset_at.lock().expect("reset_at lock");

        for run in ctx
            .store
            .list_runs(RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await?
        {
            let cfg = (ctx.cfg_for)(&run.project).liveness;
            if run.state != RunState::Running && run.stalled_at.is_some() {
                ctx.store.set_stalled(run.id, None).await?;
                clear_needs_owner(ctx.notifier.as_ref(), &run, "stalled");
                report.cleared.push(run.id);
            }
            match run.state {
                RunState::Running => {
                    if let Some(until) = run.limited_until {
                        if until > now_s {
                            continue;
                        }
                        // The wait is over: tell a worker still stopped on the limit to go on
                        // (a failed say keeps the wait, so the next pass retries), and restart
                        // its activity clock so it is not flagged for the quiet it spent waiting.
                        let mut said = true;
                        if matches!(run.prog_state.as_deref(), Some("idle" | "error")) {
                            let r = RunRef {
                                project: run.project.clone(),
                                ticket: run.ticket.clone(),
                                kind: run.kind,
                            };
                            if let Err(e) = crate::ops::say(ctx, &r, "continue").await {
                                tracing::warn!(error = %e, ticket = %run.ticket, "continue after the limit failed");
                                said = false;
                            } else {
                                let at = std::time::UNIX_EPOCH
                                    + std::time::Duration::from_secs(now_s as u64);
                                let _ = crate::hooks::touch(Path::new(&run.run_dir), at);
                            }
                        }
                        if said {
                            self.say_fails
                                .lock()
                                .expect("say_fails lock")
                                .remove(&run.id);
                            ctx.store.set_limited_until(run.id, None).await?;
                        } else {
                            let n = {
                                let mut m = self.say_fails.lock().expect("say_fails lock");
                                let n = m.entry(run.id).or_insert(0);
                                *n += 1;
                                *n
                            };
                            if n >= CONTINUE_ATTEMPTS {
                                // stop retrying: the owner has to look at this run
                                self.say_fails
                                    .lock()
                                    .expect("say_fails lock")
                                    .remove(&run.id);
                                ctx.store.set_limited_until(run.id, None).await?;
                                if run.stalled_at.is_none() {
                                    ctx.store.set_stalled(run.id, Some(now_s)).await?;
                                    raise_needs_owner(
                                        &ctx.hub,
                                        ctx.notifier.as_ref(),
                                        &run,
                                        "stalled",
                                        &format!(
                                            "could not send continue after the limit ({n} attempts)"
                                        ),
                                    )
                                    .await?;
                                    report.stalled.push(run.id);
                                }
                            }
                        }
                        continue;
                    }
                    let Some(launch) = ctx.store.latest_launch(run.id).await? else {
                        continue;
                    };
                    let dir = Path::new(&run.run_dir);
                    // Real activity only: a reset (sleep, restart) moves the stall timer
                    // forward but is never a sign of life, so it cannot clear a raised stall.
                    let mut real = last_activity(&run, &launch, dir);
                    if lock_run_dirs.contains(&run.run_dir) {
                        real = now;
                    }
                    if let Some(ts) = tool_started(dir)
                        && now_s - ts >= 0
                        && ((now_s - ts) as u64) < cfg.tool_max.as_secs()
                    {
                        real = now;
                    }
                    let timer = reset_at.map_or(real, |r| real.max(r));
                    let quiet = now_s - timer.as_second();
                    let hooks = {
                        let full = (ctx.cfg_for)(&run.project);
                        let (rt, _, _) = crate::failover::current(&full, &run);
                        full.runtimes.get(&rt).is_none_or(|r| r.hooks)
                    };
                    // A runtime without hooks sends no beats: its silence says nothing.
                    let stale = hooks && quiet > cfg.stale_after.as_secs() as i64;
                    if stale && run.stalled_at.is_none() {
                        ctx.store.set_stalled(run.id, Some(now_s)).await?;
                        raise_needs_owner(
                            &ctx.hub,
                            ctx.notifier.as_ref(),
                            &run,
                            "stalled",
                            &format!("no activity for {} min", quiet / 60),
                        )
                        .await?;
                        report.stalled.push(run.id);
                    } else if !stale && run.stalled_at.is_some_and(|at| real.as_second() > at) {
                        ctx.store.set_stalled(run.id, None).await?;
                        clear_needs_owner(ctx.notifier.as_ref(), &run, "stalled");
                        report.cleared.push(run.id);
                    }
                }
                RunState::Blocked if run.limited_until.is_some_and(|u| u <= now_s) => {
                    // nothing to continue: the worker waits for its owner
                    ctx.store.set_limited_until(run.id, None).await?;
                }
                RunState::Failed if run.fail_kind.as_deref() == Some("process_exited") => {
                    let window = cfg.relaunch_window.as_secs() as i64;
                    // Dead-worker relaunches in the window; the first launch, failovers and
                    // owner relaunches are not counted.
                    let n = ctx
                        .store
                        .count_scheduler_relaunches(run.id, now_s - window)
                        .await?;
                    // A worker that died on a rate limit waits it out: the same model would
                    // hit the limit again at once.
                    if run.limited_until.is_some_and(|u| u > now_s) {
                        continue;
                    }
                    if n < cfg.relaunch_max {
                        // Everything the placement reads is written while the run is still
                        // `failed` (never claimable); the move to `queued` is the last step, so
                        // a queue pass can never place the old model or leave the priority
                        // behind. A placement that fails ends in `failed` without the
                        // `process_exited` kind, so it is never retried here.
                        let cfg_full = (ctx.cfg_for)(&run.project);
                        let used = crate::failover::used_entries(
                            &cfg_full,
                            &run,
                            &ctx.store.list_launches(run.id).await?,
                        );
                        let o = crate::failover::on_exit_excluding(&cfg_full, &run, &used);
                        ctx.store
                            .update_run_params(
                                run.id,
                                RunParams {
                                    priority: Some(RELAUNCH_PRIORITY),
                                    runtime: o.runtime.clone(),
                                    model: o.model.clone(),
                                    ..Default::default()
                                },
                            )
                            .await?;
                        ctx.store.set_limited_until(run.id, None).await?;
                        ctx.store
                            .transition(
                                run.id,
                                RunState::Queued,
                                Cause::Relaunch,
                                Some("worker died, requeued".into()),
                            )
                            .await?;
                        // The kind is only a label now; a crash before this leaves it set.
                        ctx.store.set_fail_kind(run.id, None).await?;
                        if let Some(rt) = &o.runtime {
                            let (cur_rt, cur_model, _) = crate::failover::current(&cfg_full, &run);
                            let from = crate::failover::label(&cur_rt, cur_model.as_deref());
                            let to = crate::failover::label(rt, o.model.as_deref());
                            ctx.hub
                                .emit(EventKind::Failover.new_event(
                                    Some(&run.project),
                                    Some(run.id),
                                    Some(&run.ticket),
                                    &format!(
                                        "{from} -> {to} ({})",
                                        run.prog_kind.as_deref().unwrap_or("")
                                    ),
                                ))
                                .await?;
                        }
                        report.relaunched.push(run.id);
                    } else {
                        raise_needs_owner(
                            &ctx.hub,
                            ctx.notifier.as_ref(),
                            &run,
                            "relaunch_cap",
                            &format!("{n} relaunches in {} min", window / 60),
                        )
                        .await?;
                        ctx.store
                            .set_fail_kind(run.id, Some("relaunch_cap"))
                            .await?;
                        report.capped.push(run.id);
                    }
                }
                _ => {}
            }
        }
        Ok(report)
    }
}
