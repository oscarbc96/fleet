//! "No live manager": judgment events wait while nobody is attached as `manager:<project>`.
//! The events of a named manager count too once its lane is detached.
//! After `auto_manage.after` the owner is told once per absence and a review item is filed;
//! with `auto_manage.enabled` a manager tab is opened once per absence, and again no sooner than
//! 60 minutes later while the manager is still absent. Nothing pending resets the absence; the
//! reopen gap is reset only by a manager that stayed attached for `auto_manage.healthy_after`,
//! so a manager that attaches and crashes does not get a new tab every pass. Opens are capped at
//! `auto_manage.max_per_day` per project and day; past the cap the owner is told once a day
//! (NEEDS_OWNER `manager_crash_loop`) and no tab opens until the next day or a `fleet manage`.

use crate::Result;
use crate::events::EventKind;
use crate::manager::{self, Consumer};
use crate::spawn::SpawnCtx;
use crate::store::{EventFilter, ManagerFilter};

/// Minimum gap between two automatic manager tabs of one absence.
const REOPEN_SECS: i64 = 3600;

fn since_key(p: &str) -> String {
    format!("automanage.since.{p}")
}
/// Why two keys: this one paces automatic opens (a retry gap that only a healthy manager clears);
/// meta `manager_opened:<p>` (any open, manual too) is what `fleet manage --all` checks, and an
/// automatic open also waits while that one is younger than `manage::RECENT_SECS`.
fn opened_key(p: &str) -> String {
    format!("automanage.opened.{p}")
}
/// When the current attached stretch of the project's manager began.
fn attached_key(p: &str) -> String {
    format!("automanage.attached.{p}")
}
/// Automatic opens of the project on one local day (same clock as `drain.log`).
fn opens_key(p: &str, day: &str) -> String {
    format!("manager_opens:{p}:{day}")
}

async fn meta_i64(ctx: &SpawnCtx, key: &str) -> Result<Option<i64>> {
    Ok(ctx
        .store
        .meta_get(key)
        .await?
        .and_then(|v| v.parse::<i64>().ok()))
}

/// One pass over the adopted projects. Returns the projects acted on (alerted or opened).
pub async fn pass(ctx: &SpawnCtx) -> Result<Vec<String>> {
    let now = ctx.clock.now().as_second();
    let mut acted = Vec::new();
    for p in ctx.store.list_projects().await? {
        if p.adopted_at.is_none() {
            continue;
        }
        let consumer = manager::base_consumer(&p.name);
        let cfg = (ctx.cfg_for)(&p.name);
        let am = &cfg.auto_manage;
        if ctx.hub.is_attached(&consumer) {
            // the absence is over, but the reopen gap stays until the manager proves healthy
            clear(ctx, &since_key(&p.name)).await?;
            let stretch = match meta_i64(ctx, &attached_key(&p.name)).await? {
                Some(t) => t,
                None => {
                    ctx.store
                        .meta_set(&attached_key(&p.name), &now.to_string())
                        .await?;
                    now
                }
            };
            let healthy = i64::try_from(am.healthy_after.as_secs()).unwrap_or(i64::MAX);
            if now - stretch >= healthy {
                clear(ctx, &opened_key(&p.name)).await?;
            }
            continue;
        }
        clear(ctx, &attached_key(&p.name)).await?;
        let mut pending = waiting(ctx, &p.name, &consumer, ManagerFilter::Default).await?;
        let mut scanned = Vec::new();
        for name in ctx.hub.detached_lanes(&p.name).await? {
            if pending {
                break;
            }
            let lane = manager::lane_consumer(&p.name, &name);
            pending = waiting(ctx, &p.name, &lane, ManagerFilter::Named(name)).await?;
            scanned.push(lane);
        }
        if !pending {
            // a lane inside its grace may still turn out unwatched: the absence goes on
            if !waiting_in_grace(ctx, &p.name, &scanned).await? {
                clear(ctx, &since_key(&p.name)).await?;
            }
            continue;
        }
        let since = match meta_i64(ctx, &since_key(&p.name)).await? {
            Some(s) => s,
            None => {
                ctx.store
                    .meta_set(&since_key(&p.name), &now.to_string())
                    .await?;
                now
            }
        };
        let waited = now - since;
        if waited < i64::try_from(am.after.as_secs()).unwrap_or(i64::MAX) {
            continue;
        }
        let mut did = false;
        let key = format!("no_manager:{}:{since}", p.name);
        if ctx.store.notify_once_on(0, &key, "rex").await? {
            let text = format!(
                "{}: judgment events waiting, no manager for {} min",
                p.name,
                waited / 60
            );
            if let Err(e) = ctx.notifier.needs_owner(
                "-",
                crate::reviewq::Reason::NoManager.as_str(),
                &p.name,
                &text,
            ) {
                tracing::warn!(error = %e, "no_manager notification failed");
            }
            crate::reviewq::daemon_item(
                &ctx.hub,
                None,
                &p.name,
                "-",
                crate::reviewq::Reason::NoManager.as_str(),
                &text,
                None,
            )
            .await?;
            did = true;
        }
        if am.enabled {
            let opened = meta_i64(ctx, &opened_key(&p.name)).await?;
            if opened.is_none_or(|o| now - o >= REOPEN_SECS) {
                if cfg.rex_session.is_none() {
                    // no Rex session configured: nowhere to open the tab
                    tracing::warn!(project = %p.name, "no rex session: manager tab not opened");
                    if did {
                        acted.push(p.name.clone());
                    }
                    continue;
                }
                // a `fleet manage` tab may be up but not attached yet: leave it alone
                let manual = meta_i64(ctx, &crate::manage::opened_key(&p.name, None)).await?;
                if manual.is_some_and(|m| now - m < crate::manage::RECENT_SECS) {
                    if did {
                        acted.push(p.name.clone());
                    }
                    continue;
                }
                let day = crate::queue::local_day(ctx.clock.now());
                let opens = meta_i64(ctx, &opens_key(&p.name, &day)).await?.unwrap_or(0);
                if opens >= i64::from(am.max_per_day) {
                    did |= crash_loop(ctx, &p.name, &day, opens).await?;
                } else {
                    // record the attempt first: a slow or failing open waits out the backoff too
                    ctx.store
                        .meta_set(&opened_key(&p.name), &now.to_string())
                        .await?;
                    match crate::manage::open_manager(ctx, &p, None, None).await {
                        Ok(_) => {
                            ctx.store
                                .meta_set(&opens_key(&p.name, &day), &(opens + 1).to_string())
                                .await?;
                            did = true;
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, project = %p.name, "manager tab failed")
                        }
                    }
                }
            }
        }
        if did {
            acted.push(p.name.clone());
        }
    }
    Ok(acted)
}

/// True when a judgment event of the project waits past the cursor of `consumer`.
async fn waiting(
    ctx: &SpawnCtx,
    project: &str,
    consumer: &str,
    manager: ManagerFilter,
) -> Result<bool> {
    let cursor = ctx.store.cursor(consumer).await?;
    // project-scoped: the machine-wide NO_SPAWN events (no project) never count here
    let filter = EventFilter {
        project: Some(project.to_owned()),
        judgment_only: true,
        manager,
        ..Default::default()
    };
    Ok(!ctx.store.events_after(cursor, filter, 1).await?.is_empty())
}

/// True when a judgment event waits in a lane whose manager is not attached. `scanned` are the
/// detached lanes, which turned out empty, so such a lane is inside its grace.
async fn waiting_in_grace(ctx: &SpawnCtx, project: &str, scanned: &[String]) -> Result<bool> {
    for consumer in ctx.store.list_consumers().await? {
        let Some(Consumer {
            project: of,
            name: Some(name),
            shared: false,
        }) = manager::parse_consumer(&consumer)
        else {
            continue;
        };
        if of != project || ctx.hub.is_attached(&consumer) || scanned.contains(&consumer) {
            continue;
        }
        let lane = ManagerFilter::Named(name.to_owned());
        if waiting(ctx, project, &consumer, lane).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Empty value means unset.
async fn clear(ctx: &SpawnCtx, key: &str) -> Result<()> {
    if meta_i64(ctx, key).await?.is_some() {
        ctx.store.meta_set(key, "").await?;
    }
    Ok(())
}

/// The day's cap is reached: tell the owner once per day. True when it did.
async fn crash_loop(ctx: &SpawnCtx, project: &str, day: &str, opens: i64) -> Result<bool> {
    let reason = crate::reviewq::Reason::ManagerCrashLoop.as_str();
    let key = format!("{reason}:{project}:{day}");
    if !ctx.store.notify_once_on(0, &key, "rex").await? {
        return Ok(false);
    }
    let text = format!(
        "{project}: {opens} manager tabs opened today and none stayed up; no more until tomorrow, or run `fleet manage`"
    );
    ctx.hub
        .emit(EventKind::NeedsOwner.new_event(
            Some(project),
            None,
            None,
            &format!("{reason}: {text}"),
        ))
        .await?;
    if let Err(e) = ctx.notifier.needs_owner(
        "-",
        crate::reviewq::Reason::ManagerCrashLoop.as_str(),
        project,
        &text,
    ) {
        tracing::warn!(error = %e, "manager_crash_loop notification failed");
    }
    crate::reviewq::daemon_item(&ctx.hub, None, project, "-", reason, &text, None).await?;
    Ok(true)
}
