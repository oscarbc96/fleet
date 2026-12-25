//! Runs nobody is watching: a run in `blocked`, `failed` or `review` with neither the default
//! manager of its project nor its own manager attached gets one review item and one
//! notification per (run, state, launch, note).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use jiff::Timestamp;

use crate::Result;
use crate::events::EventKind;
use crate::manager;
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{RunFilter, RunRow};

fn watched_state(s: RunState) -> bool {
    matches!(s, RunState::Blocked | RunState::Failed | RunState::Review)
}

fn note_of(run: &RunRow) -> String {
    run.prog_msg
        .clone()
        .or_else(|| run.waiting_reason.clone())
        .or_else(|| run.fail_kind.clone())
        .unwrap_or_default()
}

fn note_hash(note: &str) -> String {
    let mut h = sha1_smol::Sha1::new();
    h.update(note.as_bytes());
    h.digest().to_string().chars().take(8).collect()
}

/// Wall time beyond the monotonic clock that counts as a sleep.
const SLEEP_SLACK_MS: i128 = 5_000;
/// Consecutive ticks a run's managers must be absent before it is reported.
const ABSENT_TICKS: u32 = 2;

/// The grace state of the unseen pass: a manager is only absent after two consecutive ticks,
/// never on the first tick after fleetd starts (managers have not resubscribed yet) and never
/// on the tick after a sleep.
#[derive(Default)]
pub struct Unseen {
    last_tick: Mutex<Option<(Timestamp, Duration)>>,
    /// Ticks of absence by project and manager of the run.
    absent: Mutex<HashMap<(String, Option<String>), u32>>,
}

impl Unseen {
    pub fn new() -> Self {
        Self::default()
    }

    /// One pass over every open run. Returns how many runs were reported this pass.
    pub async fn pass(&self, ctx: &SpawnCtx) -> Result<usize> {
        let now = ctx.clock.now();
        let mono = ctx.clock.monotonic();
        let skip = {
            let mut last = self.last_tick.lock().expect("last_tick lock");
            let slept = last.is_none_or(|(wall, m)| {
                let wall_ms = i128::from(now.as_millisecond() - wall.as_millisecond());
                let mono_ms = mono.saturating_sub(m).as_millis() as i128;
                wall_ms - mono_ms > SLEEP_SLACK_MS
            });
            *last = Some((now, mono));
            slept
        };
        if skip {
            self.absent.lock().expect("absent lock").clear();
            return Ok(0);
        }
        let runs = ctx
            .store
            .list_runs(RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await?;
        let mut counts = HashMap::new();
        {
            let prev = self.absent.lock().expect("absent lock");
            for run in &runs {
                if watched_state(run.state) && !attached(ctx, run) {
                    let key = key_of(run);
                    let ticks = prev.get(&key).copied().unwrap_or(0) + 1;
                    counts.insert(key, ticks);
                }
            }
        }
        *self.absent.lock().expect("absent lock") = counts.clone();
        let mut reported = 0;
        for run in runs {
            if !watched_state(run.state)
                || counts.get(&key_of(&run)).copied().unwrap_or(0) < ABSENT_TICKS
            {
                continue;
            }
            // the hub's own pass covers a linked run; no manager ever attaches on its host
            if ctx.store.link_launch_of_run(run.id).await?.is_some() {
                continue;
            }
            if report(ctx, &run).await? {
                reported += 1;
            }
        }
        Ok(reported)
    }
}

fn key_of(run: &RunRow) -> (String, Option<String>) {
    (run.project.clone(), run.manager.clone())
}

/// The default manager of the run's project or the run's own manager is attached.
fn attached(ctx: &SpawnCtx, run: &RunRow) -> bool {
    ctx.hub.is_attached(&manager::base_consumer(&run.project))
        || run.manager.as_deref().is_some_and(|m| {
            ctx.hub
                .is_attached(&manager::lane_consumer(&run.project, m))
        })
}

/// Who is not there, for a run whose own manager and default manager are both away.
fn away(ctx: &SpawnCtx, run: &RunRow) -> String {
    match &run.manager {
        Some(m) => format!("neither manager {m} nor the default manager is attached"),
        None if ctx.hub.named_attached(&run.project) => {
            "the default manager is not attached".to_owned()
        }
        None => "no manager is attached".to_owned(),
    }
}

async fn report(ctx: &SpawnCtx, run: &RunRow) -> Result<bool> {
    {
        let launch = ctx
            .store
            .latest_launch(run.id)
            .await?
            .map(|l| l.id)
            .unwrap_or_default();
        let note = note_of(run);
        let state = run.state.as_str();
        let key = format!("unseen:{state}:{launch}:{}", note_hash(&note));
        if !ctx.store.notify_once(run.id, &key).await? {
            return Ok(false);
        }
        let mut text = format!("{} is {state} and {}", run.ticket, away(ctx, run));
        if !note.is_empty() {
            text = format!("{text}: {note}");
        }
        ctx.hub
            .emit(EventKind::Unseen.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &text,
            ))
            .await?;
        if let Err(e) = ctx.notifier.notify("fleet", &text) {
            tracing::warn!(error = %e, "unseen notification failed");
        }
        if let Err(e) = crate::reviewq::daemon_item(
            &ctx.hub,
            Some(run),
            &run.project,
            &run.ticket,
            &format!("unseen-{state}"),
            &text,
            None,
        )
        .await
        {
            tracing::warn!(error = %e, "filing the unseen item failed");
        }
    }
    Ok(true)
}
