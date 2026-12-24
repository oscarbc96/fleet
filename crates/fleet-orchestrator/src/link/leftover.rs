//! Open runs that a role or a changed host list leaves without anyone to work on them. They are
//! only told of: nothing here starts, closes or moves a run.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::Result;
use crate::config;
use crate::events::EventKind;
use crate::hosts::{OWN_RUNS_REASON, UNLISTED_REASON, named_runs, shown};
use crate::notify::Handoff;
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{RunFilter, RunRow, Store};

/// Why a run of this machine's own stays queued while it is a worker host.
pub const WORKER_ROLE_WAIT: &str = "this machine is a worker host: it only starts runs of its hub";

/// Meta key of the ids of the own runs the owner was told of, joined by commas.
const OWN_TOLD: &str = "own_runs_told";
/// Meta key prefix of a host the owner was told of.
const UNLISTED_TOLD: &str = "host_unlisted:";
/// Runs named in a notice; a larger rest is a count.
const NAMED: usize = 5;

async fn open_runs(store: &dyn Store) -> Result<Vec<RunRow>> {
    let open = RunFilter {
        open_only: true,
        ..Default::default()
    };
    store.list_runs(open).await
}

/// The open runs of a worker host that did not come from its hub, by id.
async fn own_open(store: &dyn Store) -> Result<Vec<RunRow>> {
    let links = store.link_launches().await?;
    let linked: HashSet<i64> = links.iter().map(|l| l.local_run).collect();
    let mut runs = open_runs(store).await?;
    runs.retain(|r| !linked.contains(&r.id));
    runs.sort_by_key(|r| r.id);
    Ok(runs)
}

/// Give the queued own runs of a worker host the reason they wait. The queue pass, which only
/// runs without that role, replaces it.
pub async fn explain_queued(store: &dyn Store) -> Result<()> {
    for run in own_open(store).await? {
        if run.state == RunState::Queued && run.waiting_reason.as_deref() != Some(WORKER_ROLE_WAIT)
        {
            store
                .set_waiting_reason(run.id, Some(WORKER_ROLE_WAIT.into()))
                .await?;
        }
    }
    Ok(())
}

/// On start of a worker host: tell the owner of its own open runs, unless all were told of.
pub async fn own_runs(ctx: &SpawnCtx) -> Result<()> {
    let runs = own_open(&*ctx.store).await?;
    if runs.is_empty() {
        return ctx.store.meta_delete(OWN_TOLD).await;
    }
    let told = ctx.store.meta_get(OWN_TOLD).await?.unwrap_or_default();
    let told: HashSet<&str> = told.split(',').collect();
    let ids: Vec<String> = runs.iter().map(|r| r.id.to_string()).collect();
    if ids.iter().all(|id| told.contains(id.as_str())) {
        return Ok(());
    }
    let (cfg, _) = config::load(&ctx.paths, None, &toml::Table::new())?;
    let text = format!(
        "{OWN_RUNS_REASON}: this machine is a worker host and has open runs that are not of its \
         hub: {}. It starts none of them. Close them with `fleet close RUN`, or remove \
         role = \"worker\" from its config",
        named(&runs)
    );
    tell(ctx, &cfg.machine_name(), OWN_RUNS_REASON, &text).await?;
    ctx.store.meta_set(OWN_TOLD, &ids.join(",")).await
}

/// On start of the hub: tell the owner once of each host that has open runs or owed stops and is
/// not one of `workers`, the worker hosts of the config.
pub async fn unlisted_hosts(ctx: &SpawnCtx, workers: &[String]) -> Result<()> {
    let mut lost: BTreeMap<String, (Vec<RunRow>, usize)> = BTreeMap::new();
    for run in open_runs(&*ctx.store).await? {
        if let Some(host) = run.host.clone() {
            lost.entry(host).or_default().0.push(run);
        }
    }
    for owed in crate::ops::all_owed(ctx).await? {
        lost.entry(owed.host).or_default().1 += 1;
    }
    lost.retain(|host, _| !workers.contains(host));

    let told: BTreeSet<String> = ctx
        .store
        .meta_keys(UNLISTED_TOLD)
        .await?
        .into_iter()
        .collect();
    let key = |host: &str| format!("{UNLISTED_TOLD}{host}");
    let current: BTreeSet<String> = lost.keys().map(|h| key(h)).collect();
    for old in told.difference(&current) {
        ctx.store.meta_delete(old).await?;
    }
    for (host, (mut runs, stops)) in lost {
        if told.contains(&key(&host)) {
            continue;
        }
        runs.sort_by_key(|r| r.id);
        let mut left = Vec::new();
        if !runs.is_empty() {
            left.push(format!("open runs: {}", named(&runs)));
        }
        if stops > 0 {
            let s = if stops == 1 { "" } else { "s" };
            left.push(format!("{stops} stop{s} it did not get yet"));
        }
        let text = format!(
            "{UNLISTED_REASON}: host {} is not a worker host of the config, but has {}. Put it \
             back in [[hosts]] until its runs are closed or moved",
            shown(&host),
            left.join(" and ")
        );
        tell(ctx, &host, UNLISTED_REASON, &text).await?;
        ctx.store.meta_set(&key(&host), "1").await?;
    }
    Ok(())
}

fn named(runs: &[RunRow]) -> String {
    let runs: Vec<_> = runs.iter().map(|r| (r.id, r.ticket.clone())).collect();
    named_runs(&runs, NAMED)
}

/// One NEEDS_OWNER of `host` that belongs to no run. A crash after it tells it again.
async fn tell(ctx: &SpawnCtx, host: &str, reason: &str, text: &str) -> Result<()> {
    let event = EventKind::NeedsOwner.new_event(None, None, Some(host), text);
    ctx.hub.emit(event).await?;
    let title = format!("fleet: host {host} needs you");
    let lost = match ctx.notifier.host_notice(host, reason, &title, text) {
        Ok(Handoff::Delivered) => return Ok(()),
        Ok(Handoff::Undelivered) => "no dash attached and macOS notifications are off",
        Err(_) => "the notification failed",
    };
    let event =
        EventKind::Undelivered.new_event(None, None, Some(host), &format!("{reason}: {lost}"));
    ctx.hub.emit(event).await.map(|_| ())
}
