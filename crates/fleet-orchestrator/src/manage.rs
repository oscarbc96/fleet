//! `fleet manage`: open a manager tab for a project. `automanage` uses the same open path.

use crate::manager;
use crate::rex::OpenWindow;
use crate::spawn::SpawnCtx;
use crate::store::{ProjectRow, RunFilter};
use crate::{Error, Result};

/// `fleet manage --all` leaves a project alone when its manager tab was opened less than this
/// long ago.
pub const RECENT_SECS: i64 = 300;

/// Meta key: when a tab of that manager was last opened. Only the default manager's (`None`)
/// paces `manage --all` and auto manage.
pub fn opened_key(project: &str, name: Option<&str>) -> String {
    match name {
        Some(n) => format!("manager_opened:{project}/{n}"),
        None => format!("manager_opened:{project}"),
    }
}

/// Open the tab `<project>-manager` in the project root, running `auto_manage.command` with
/// `{project}` and `{root}` filled in. The tab has `$FLEET_BIN`, as a worker's does. A named
/// manager's tab is `<project>-<name>-manager` and has [`manager::ENV`] set to the name;
/// `{project}-manager` in the command stands for that label. `session` defaults to the project's
/// `rex_session`. The folder-trust prompt is accepted in the background. Returns the Rex window
/// id.
pub async fn open_manager(
    ctx: &SpawnCtx,
    project: &ProjectRow,
    session: Option<&str>,
    name: Option<&str>,
) -> Result<String> {
    let cfg = (ctx.cfg_for)(&project.name);
    let session = session
        .map(str::to_owned)
        .or(cfg.rex_session.clone())
        .ok_or_else(|| {
            Error::Other(format!(
                "{}: no Rex session (set rex_session or pass a session)",
                project.name
            ))
        })?;
    let root = project.root.display().to_string();
    let label = match name {
        Some(n) => format!("{}-{n}-manager", project.name),
        None => format!("{}-manager", project.name),
    };
    let argv: Vec<String> = cfg
        .auto_manage
        .command
        .iter()
        .map(|a| {
            // a named manager's session is called like its tab
            let a = match name {
                Some(_) => a.replace("{project}-manager", &label),
                None => a.clone(),
            };
            a.replace("{project}", &project.name)
                .replace("{root}", &root)
        })
        .collect();
    // a manager's shell may carry an old install first on PATH
    let mut env = vec![("FLEET_BIN".to_owned(), ctx.paths.tab_fleet_bin())];
    env.extend(name.map(|n| (manager::ENV.to_owned(), n.to_owned())));
    let w = ctx
        .term
        .open_window(OpenWindow {
            session: session.clone(),
            label: label.clone(),
            cwd: root,
            env,
            keep_open: true,
            argv,
        })
        .await
        .map_err(|e| Error::Terminal(e.to_string()))?;
    ctx.store
        .meta_set(
            &opened_key(&project.name, name),
            &ctx.clock.now().as_second().to_string(),
        )
        .await?;
    let (term, poll, block) = (ctx.term.clone(), ctx.trust_poll, w.block_id.clone());
    // no run dir and no status file: the watcher only ends when the dialog is gone or it gives up
    let none = ctx.paths.runs_dir.join(".manager-no-run-dir");
    tokio::spawn(async move {
        crate::spawn::accept_trust(term.as_ref(), poll, &session, &block, &none, "", "manager")
            .await;
    });
    Ok(w.window_id)
}

/// `fleet manage --all`: open a default manager tab for every project that has open or queued
/// runs nobody watches: the default manager is not attached, and the run is the default's or
/// its manager's lane is detached. One opened less than five minutes ago is left out. One output line per
/// project acted on or skipped for being recent; a single line when nothing is needed.
pub async fn manage_all(ctx: &SpawnCtx) -> Result<Vec<String>> {
    let now = ctx.clock.now().as_second();
    let mut lines = Vec::new();
    for p in ctx.store.list_projects().await? {
        if ctx.hub.is_attached(&manager::base_consumer(&p.name)) {
            continue;
        }
        let open = ctx
            .store
            .list_runs(RunFilter {
                project: Some(p.name.clone()),
                open_only: true,
                ..Default::default()
            })
            .await?;
        let detached = ctx.hub.detached_lanes(&p.name).await?;
        let unwatched = open
            .iter()
            .any(|r| r.manager.as_ref().is_none_or(|m| detached.contains(m)));
        if !unwatched {
            continue;
        }
        let opened = ctx
            .store
            .meta_get(&opened_key(&p.name, None))
            .await?
            .and_then(|v| v.parse::<i64>().ok());
        if let Some(o) = opened.filter(|o| now - o < RECENT_SECS) {
            lines.push(format!(
                "skip {}: manager opened {} min ago",
                p.name,
                (now - o) / 60
            ));
            continue;
        }
        lines.push(open_line(ctx, &p, None, None).await);
    }
    if lines.is_empty() {
        lines.push("no project needs a manager".into());
    }
    Ok(lines)
}

/// Open one manager and describe the result as an output line.
pub async fn open_line(
    ctx: &SpawnCtx,
    p: &ProjectRow,
    session: Option<&str>,
    name: Option<&str>,
) -> String {
    match open_manager(ctx, p, session, name).await {
        Ok(w) => {
            let tab = match name {
                Some(_) => format!("{} tab", manager::label(name)),
                None => "manager tab".into(),
            };
            format!("opened {}: {tab} {w}", p.name)
        }
        Err(e) => format!("failed {}: {e}", p.name),
    }
}
