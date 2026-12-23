//! Runs nobody is watching: a project with no attached manager whose run sits in `blocked`,
//! `failed` or `review` gets one review item and one notification per (run, state, launch,
//! note).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use jiff::Timestamp;

use crate::Result;
use crate::events::EventKind;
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
/// Consecutive ticks a project's manager must be absent before its runs are reported.
const ABSENT_TICKS: u32 = 2;

/// The grace state of the unseen pass: a manager is only absent after two consecutive ticks,
/// never on the first tick after fleetd starts (managers have not resubscribed yet) and never
/// on the tick after a sleep.
#[derive(Default)]
pub struct Unseen {
    last_tick: Mutex<Option<(Timestamp, Duration)>>,
    absent: Mutex<HashMap<String, u32>>,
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
                if watched_state(run.state)
                    && !ctx.hub.is_attached(&format!("manager:{}", run.project))
                {
                    counts
                        .entry(run.project.clone())
                        .or_insert_with(|| prev.get(&run.project).copied().unwrap_or(0) + 1);
                }
            }
        }
        *self.absent.lock().expect("absent lock") = counts.clone();
        let mut reported = 0;
        for run in runs {
            if !watched_state(run.state)
                || counts.get(&run.project).copied().unwrap_or(0) < ABSENT_TICKS
            {
                continue;
            }
            if report(ctx, &run).await? {
                reported += 1;
            }
        }
        Ok(reported)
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
        let text = if note.is_empty() {
            format!("{} is {state} and no manager is attached", run.ticket)
        } else {
            format!(
                "{} is {state} and no manager is attached: {note}",
                run.ticket
            )
        };
        ctx.hub
            .emit(EventKind::Unseen.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &text,
            ))
            .await?;
        let reason = format!("unseen-{state}");
        if crate::link::worker::hub_notice(&*ctx.store, run.id, &key, &reason, &text)
            .await?
            .is_some()
        {
            return Ok(true);
        }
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
