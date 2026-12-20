//! "No live manager": judgment events wait while nobody is attached as `manager:<project>`.
//! After `auto_manage.after` the owner is told once per absence and a review item is filed;
//! with `auto_manage.enabled` a manager tab is opened once per absence, and again no sooner than
//! 60 minutes later while the manager is still absent. Seeing a manager attached (or nothing
//! pending) resets both.

use crate::Result;
use crate::rex::OpenWindow;
use crate::spawn::SpawnCtx;
use crate::store::EventFilter;

/// Minimum gap between two automatic manager tabs of one absence.
const REOPEN_SECS: i64 = 3600;

fn since_key(p: &str) -> String {
    format!("automanage.since.{p}")
}
fn opened_key(p: &str) -> String {
    format!("automanage.opened.{p}")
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
        let consumer = format!("manager:{}", p.name);
        let cursor = ctx.store.cursor(&consumer).await?;
        let pending = ctx
            .store
            .events_after(
                cursor,
                EventFilter {
                    project: Some(p.name.clone()),
                    judgment_only: true,
                    ..Default::default()
                },
                1,
            )
            .await?
            .len();
        if pending == 0 || ctx.hub.is_attached(&consumer) {
            // empty value means unset
            if meta_i64(ctx, &since_key(&p.name)).await?.is_some() {
                ctx.store.meta_set(&since_key(&p.name), "").await?;
            }
            if meta_i64(ctx, &opened_key(&p.name)).await?.is_some() {
                ctx.store.meta_set(&opened_key(&p.name), "").await?;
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
        let cfg = (ctx.cfg_for)(&p.name);
        let am = &cfg.auto_manage;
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
            if let Err(e) = ctx.notifier.needs_owner("-", "no_manager", &p.name, &text) {
                tracing::warn!(error = %e, "no_manager notification failed");
            }
            crate::reviewq::daemon_item(&ctx.hub, None, &p.name, "-", "no_manager", &text, None)
                .await?;
            did = true;
        }
        if am.enabled {
            let opened = meta_i64(ctx, &opened_key(&p.name)).await?;
            if opened.is_none_or(|o| now - o >= REOPEN_SECS) {
                let root = p.root.display().to_string();
                let argv: Vec<String> = am
                    .command
                    .iter()
                    .map(|a| a.replace("{project}", &p.name).replace("{root}", &root))
                    .collect();
                let Some(session) = cfg.rex_session.clone() else {
                    // no Rex session configured: nowhere to open the tab
                    tracing::warn!(project = %p.name, "no rex session: manager tab not opened");
                    if did {
                        acted.push(p.name.clone());
                    }
                    continue;
                };
                // record the attempt first: a slow or failing open waits out the backoff too
                ctx.store
                    .meta_set(&opened_key(&p.name), &now.to_string())
                    .await?;
                match ctx
                    .term
                    .open_window(OpenWindow {
                        session,
                        label: format!("{} manager", p.name),
                        cwd: root,
                        env: Vec::new(),
                        keep_open: true,
                        argv,
                    })
                    .await
                {
                    Ok(_) => did = true,
                    Err(e) => tracing::warn!(error = %e, project = %p.name, "manager tab failed"),
                }
            }
        }
        if did {
            acted.push(p.name.clone());
        }
    }
    Ok(acted)
}
