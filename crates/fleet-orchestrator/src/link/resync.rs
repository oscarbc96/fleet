//! What the hub does when a worker host says hello: it compares its runs with the launches the
//! host holds and repairs the difference.
//!
//! The plan comes from the store alone, so the hello reply waits on nothing else. Everything
//! that calls the host runs afterwards, in a task of its own, and looks at the run again under
//! its lock: a plan may be old by then, and every step is safe to repeat.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::Result;
use crate::hosts::{LaunchOnHost, RunOnHost, resync};
use crate::link::wire::{HeldLaunch, LaunchRef};
use crate::ops;
use crate::spawn::{self, SpawnCtx};
use crate::state::RunState;
use crate::store::{LaunchId, LaunchRow, RunFilter, RunRow, Verdict};

/// How long the repair of one launch waits for a call of the old connection to end.
const CALL_WAIT: Duration = Duration::from_secs(30);
const STEP: Duration = Duration::from_millis(50);

#[derive(Debug, Default)]
pub(crate) struct Plan {
    /// For the hello reply.
    pub stop: Vec<LaunchId>,
    /// Opened on the host, but the hub never had the answer.
    adopt: Vec<HeldLaunch>,
    resend: Vec<LaunchRef>,
    lost: Vec<LaunchRef>,
    /// Workers that run: text waiting on the hub goes to them.
    alive: Vec<LaunchRef>,
}

fn is_live(s: RunState) -> bool {
    matches!(s, RunState::Running | RunState::Blocked | RunState::Review)
}

/// The run as the table wants it; `None` when it has nothing to do with `host`.
fn on_host(run: &RunRow, launches: &[LaunchRow], host: &str) -> Option<RunOnHost> {
    let here = |l: &&LaunchRow| l.host.as_deref() == Some(host);
    let last = launches.last()?;
    launches.iter().find(here)?;
    let live = is_live(run.state);
    let on = |l: &LaunchRow| {
        // a host may relaunch without naming the block: the run is live, so it did open
        let opened = l.block_id.is_some() || (live && l.id == last.id && l.ended_at.is_none());
        // a run still live after its launch was given up: losing it was cut short
        let half_lost = live && opened && l.verdict == Some(Verdict::Abandoned);
        LaunchOnHost {
            id: l.id.clone(),
            n: l.n,
            opened,
            ended: l.ended_at.is_some() && !half_lost,
        }
    };
    Some(RunOnHost {
        run: run.id,
        state: run.state,
        current_here: run.host.as_deref() == Some(host) && here(&last),
        launches: launches.iter().filter(here).map(on).collect(),
    })
}

/// Decide from the store alone.
pub(crate) async fn plan(ctx: &SpawnCtx, host: &str, held: &[HeldLaunch]) -> Result<Plan> {
    let filter = RunFilter {
        open_only: true,
        ..Default::default()
    };
    let mut runs = Vec::new();
    let mut known: HashMap<LaunchId, LaunchRow> = HashMap::new();
    for run in ctx.store.list_runs(filter).await? {
        let launches = ctx.store.list_launches(run.id).await?;
        runs.extend(on_host(&run, &launches, host));
        known.extend(launches.into_iter().map(|l| (l.id.clone(), l)));
    }
    let owed: HashSet<LaunchId> = ops::owed_stops(ctx, host)
        .await?
        .into_iter()
        .map(|o| o.launch)
        .collect();
    // A launch of a run that is closed by now, or the id of another run: a rebuilt hub gives run
    // ids out again. Taken out first, so that its number supersedes no launch of this run.
    let mut foreign = Vec::new();
    let mut ours = Vec::new();
    for h in held {
        let id = &h.at.launch_id;
        let other = match known.get(id) {
            Some(l) => l.run_id != h.at.run,
            None => ctx.store.launch_run(id).await?.is_some(),
        };
        if other {
            foreign.push(id.clone());
        } else {
            ours.push(h.clone());
        }
    }
    let table = resync(&runs, &ours);
    let stop = table.stop.into_iter().map(|at| at.launch_id);
    let mut plan = Plan {
        stop: foreign.into_iter().chain(stop).collect(),
        resend: table.resend,
        lost: table.lost,
        ..Default::default()
    };
    for at in table.adopt {
        let Some(h) = ours.iter().find(|h| h.at == at) else {
            continue;
        };
        // One the hub has not heard of is the host's own relaunch: the host announces it with
        // the launch it replaces, which this list does not name.
        let Some(launch) = known.get(&at.launch_id) else {
            continue;
        };
        if launch.ended_at.is_some() || owed.contains(&at.launch_id) {
            plan.stop.push(at.launch_id);
            continue;
        }
        let state = runs.iter().find(|r| r.run == at.run).map(|r| r.state);
        let settled = state.is_some_and(is_live)
            || (launch.block_id.is_some() && state != Some(RunState::Spawning));
        if settled {
            continue;
        }
        if h.spawned.is_some() {
            plan.adopt.push(h.clone());
        } else {
            // received, but not open or not recorded: the same request again settles both
            plan.resend.push(at);
        }
    }
    plan.alive = held
        .iter()
        .filter(|h| h.alive && !plan.stop.contains(&h.at.launch_id))
        .map(|h| h.at.clone())
        .collect();
    Ok(plan)
}

/// Carry the plan out. A step that fails is logged and holds no other.
pub(crate) fn start(ctx: Arc<SpawnCtx>, host: String, plan: Plan) {
    tokio::spawn(async move {
        ops::settle_host_owed(&ctx, &host).await;
        for h in plan.adopt {
            call_over(&ctx, &h.at.launch_id).await;
            report(&h.at, spawn::adopt_held(&ctx, &host, h.clone()).await);
        }
        for at in plan.resend {
            call_over(&ctx, &at.launch_id).await;
            report(&at, spawn::resend_placed(&ctx, &host, &at).await);
        }
        for at in plan.lost {
            report(&at, spawn::lose_placed(&ctx, &host, &at).await);
        }
        for at in plan.alive {
            report(&at, spawn::send_waiting(&ctx, &host, &at).await);
        }
    });
}

fn report(at: &LaunchRef, done: Result<()>) {
    if let Err(e) = done {
        tracing::warn!(run = at.run, launch = %at.launch_id, error = %e, "resync step failed");
    }
}

/// The new connection closed the old one, so a call from before ends at once. One that does not
/// is on the new connection: its own reply settles the launch.
async fn call_over(ctx: &SpawnCtx, launch: &str) {
    let until = tokio::time::Instant::now() + CALL_WAIT;
    while ctx.run_locks.call_open(launch) && tokio::time::Instant::now() < until {
        tokio::time::sleep(STEP).await;
    }
}
