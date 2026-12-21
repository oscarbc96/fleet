//! `fleet manage`: open a manager tab for a project. `automanage` uses the same open path.

use crate::rex::OpenWindow;
use crate::spawn::SpawnCtx;
use crate::store::{ProjectRow, RunFilter};
use crate::{Error, Result};

/// `fleet manage --all` leaves a project alone when its manager tab was opened less than this
/// long ago.
pub const RECENT_SECS: i64 = 300;

/// Meta key: when a manager tab of the project was last opened (by `manage` or auto manage).
pub fn opened_key(project: &str) -> String {
    format!("manager_opened:{project}")
}

/// Open the tab `<project>-manager` in the project root, running `auto_manage.command` with
/// `{project}` and `{root}` filled in. `session` defaults to the project's `rex_session`. The
/// folder-trust prompt is accepted in the background. Returns the Rex window id.
pub async fn open_manager(
    ctx: &SpawnCtx,
    project: &ProjectRow,
    session: Option<&str>,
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
    let argv: Vec<String> = cfg
        .auto_manage
        .command
        .iter()
        .map(|a| {
            a.replace("{project}", &project.name)
                .replace("{root}", &root)
        })
        .collect();
    let label = format!("{}-manager", project.name);
    let w = ctx
        .term
        .open_window(OpenWindow {
            session: session.clone(),
            label: label.clone(),
            cwd: root,
            env: Vec::new(),
            keep_open: true,
            argv,
        })
        .await
        .map_err(|e| Error::Terminal(e.to_string()))?;
    ctx.store
        .meta_set(
            &opened_key(&project.name),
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

/// `fleet manage --all`: open a tab for every project that has open or queued runs and no
/// attached manager, except one opened less than five minutes ago. One output line per
/// project acted on or skipped for being recent; a single line when nothing is needed.
pub async fn manage_all(ctx: &SpawnCtx) -> Result<Vec<String>> {
    let now = ctx.clock.now().as_second();
    let mut lines = Vec::new();
    for p in ctx.store.list_projects().await? {
        if ctx.hub.is_attached(&format!("manager:{}", p.name)) {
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
        if open.is_empty() {
            continue;
        }
        let opened = ctx
            .store
            .meta_get(&opened_key(&p.name))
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
        lines.push(open_line(ctx, &p, None).await);
    }
    if lines.is_empty() {
        lines.push("no project needs a manager".into());
    }
    Ok(lines)
}

/// Open one manager and describe the result as an output line.
pub async fn open_line(ctx: &SpawnCtx, p: &ProjectRow, session: Option<&str>) -> String {
    match open_manager(ctx, p, session).await {
        Ok(w) => format!("opened {}: manager tab {w}", p.name),
        Err(e) => format!("failed {}: {e}", p.name),
    }
}
