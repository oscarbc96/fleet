//! The `review.*` RPC handlers. One entry point so the daemon only routes the method names.

use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use super::{AddOutcome, SetOp};
use crate::checks::Runner;
use crate::events::Hub;
use crate::protocol::{
    ERR_BAD_PARAMS, ERR_NOT_FOUND, ReviewAddParams, ReviewAddReply, ReviewItemView, ReviewLsParams,
    ReviewLsReply, ReviewRenderReply, ReviewSetParams, ReviewSyncReply, RpcError,
};
use crate::spawn::SpawnCtx;
use crate::store::{NewReviewItem, ReviewFilter, ReviewKind, ReviewState};

/// The methods this module answers.
pub const METHODS: [&str; 5] = [
    "review.add",
    "review.ls",
    "review.set",
    "review.render",
    "review.sync",
];

/// How long a title lookup may take before the item is filed without one.
const TITLE_TIMEOUT: Duration = Duration::from_secs(10);

fn bad(m: impl std::fmt::Display) -> RpcError {
    RpcError::new(ERR_BAD_PARAMS, m.to_string())
}

fn internal(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(-32603, e.to_string())
}

fn fail(e: crate::Error) -> RpcError {
    match e {
        crate::Error::Other(m) if m.starts_with("no review item") => {
            RpcError::new(ERR_NOT_FOUND, m)
        }
        crate::Error::NotFound(m) => RpcError::new(ERR_NOT_FOUND, m),
        crate::Error::Other(m) => bad(m),
        e => internal(e),
    }
}

fn views(items: &[crate::store::ReviewItem]) -> Vec<ReviewItemView> {
    items.iter().map(ReviewItemView::from).collect()
}

/// The project name of the clone at `root`; `-` when the caller named none.
async fn project_name(root: Option<String>) -> Result<String, RpcError> {
    let Some(root) = root else {
        return Ok("-".into());
    };
    let root = std::path::PathBuf::from(root);
    tokio::task::spawn_blocking(move || crate::project::resolve(Path::new(&root), &[]))
        .await
        .map_err(internal)?
        .map(|p| p.name)
        .map_err(bad)
}

async fn add(ctx: &SpawnCtx, checks: &Runner, p: ReviewAddParams) -> Result<Value, RpcError> {
    let kind = match p.kind.as_deref() {
        None => ReviewKind::Pr,
        Some(k) => ReviewKind::parse(k).ok_or_else(|| {
            bad(format!(
                "kind must be one of: pr ticket decision doc, not {k}"
            ))
        })?,
    };
    let hub: &Hub = &ctx.hub;
    let project = project_name(p.project_root).await?;
    let mut title = p.title.unwrap_or_default();
    if title.is_empty()
        && kind == ReviewKind::Pr
        && let Some((repo, n)) = super::parse_pr_url(&p.url)
    {
        // a failed lookup leaves the title empty: the item is still worth queueing
        let looked = tokio::time::timeout(TITLE_TIMEOUT, async {
            let forge = checks
                .forge(ctx, &project, None)
                .await
                .ok_or_else(|| crate::Error::Other("no GitHub client".into()))?;
            forge.pr_title(&repo, n).await
        })
        .await;
        match looked {
            Ok(Ok(t)) => title = t,
            Ok(Err(e)) => {
                if matches!(e, crate::Error::Unauthorized(_)) {
                    checks.invalidate_forge().await;
                }
                tracing::warn!(error = %e, url = %p.url, "review add: no PR title");
            }
            Err(_) => tracing::warn!(url = %p.url, "review add: PR title lookup timed out"),
        }
    }
    let item = NewReviewItem {
        project,
        run_id: None,
        ticket: p.ticket,
        kind,
        url: p.url,
        title,
        note: p.note.unwrap_or_default(),
        state: if p.fyi {
            ReviewState::Fyi
        } else {
            ReviewState::Pending
        },
        reason: String::new(),
    };
    let (outcome, item) = match super::file(hub, item).await.map_err(fail)? {
        AddOutcome::Added(i) => ("added", i),
        AddOutcome::Duplicate(i) => ("duplicate", i),
        AddOutcome::InChanges(i) => ("changes", i),
    };
    serde_json::to_value(ReviewAddReply {
        outcome: outcome.into(),
        item: (&item).into(),
    })
    .map_err(internal)
}

/// An item's manager is its run's, else that of the ticket's latest work run.
async fn manager_of(
    store: &dyn crate::store::Store,
    item: &crate::store::ReviewItem,
) -> crate::Result<Option<String>> {
    let run = match item.run_id {
        Some(id) => match store.get_run(id).await {
            Ok(run) => Some(run),
            Err(crate::Error::NotFound(_)) => None,
            Err(e) => return Err(e),
        },
        None if item.ticket == "-" => None,
        None => {
            store
                .find_run(&item.project, &item.ticket, crate::paths::RunKind::Work)
                .await?
        }
    };
    Ok(run.and_then(|r| r.manager))
}

/// The rows `review ls` shows: pending, changes and FYI, or everything with `all`.
pub async fn ls(
    store: &dyn crate::store::Store,
    bash_home: &Path,
    p: &ReviewLsParams,
) -> crate::Result<ReviewLsReply> {
    let states = if p.all {
        Vec::new()
    } else {
        vec![ReviewState::Pending, ReviewState::Changes, ReviewState::Fyi]
    };
    let mut items = store
        .list_review_items(ReviewFilter {
            project: p.project.clone(),
            states,
            ..Default::default()
        })
        .await?;
    items.sort_by_key(|i| i.id);
    let mut shown = views(&items);
    for (view, item) in shown.iter_mut().zip(&items) {
        view.manager = manager_of(store, item).await?;
    }
    Ok(ReviewLsReply {
        items: shown,
        bash_pending: super::bash_pending_count(bash_home),
    })
}

fn set_op(p: &ReviewSetParams) -> Result<SetOp, RpcError> {
    let note = p.note.clone();
    Ok(match p.op.as_str() {
        "done" => SetOp::Done(note.unwrap_or_default()),
        "changes" => SetOp::Changes(
            note.filter(|n| !n.trim().is_empty())
                .ok_or_else(|| bad("changes needs a note"))?,
        ),
        "yes" => SetOp::Yes,
        "no" => SetOp::No,
        "seen" => SetOp::Seen,
        "seen_all" => SetOp::SeenAll,
        "reopen" => SetOp::Reopen(note),
        o => return Err(bad(format!("unknown review op {o}"))),
    })
}

/// Answer one `review.*` call. GitHub access comes from the daemon's shared checks client.
pub async fn handle(
    ctx: &SpawnCtx,
    checks: &Runner,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    let (hub, paths) = (&*ctx.hub, &ctx.paths);
    match method {
        "review.add" => add(ctx, checks, serde_json::from_value(params).map_err(bad)?).await,
        "review.ls" => {
            let p: ReviewLsParams = serde_json::from_value(params).map_err(bad)?;
            let r = ls(hub.store().as_ref(), &paths.bash_home, &p)
                .await
                .map_err(fail)?;
            serde_json::to_value(r).map_err(internal)
        }
        "review.set" => {
            let p: ReviewSetParams = serde_json::from_value(params).map_err(bad)?;
            let op = set_op(&p)?;
            let r = p.reference.as_deref().map(super::parse_ref);
            if matches!(op, SetOp::Yes | SetOp::No | SetOp::Done(_))
                && let Some(r) = &r
            {
                let item = super::resolve(hub.store().as_ref(), r)
                    .await
                    .map_err(fail)?;
                if item.reason == super::Reason::PrComment.as_str() {
                    // follow or dismiss the comment, never a plain store move
                    let follow = matches!(op, SetOp::Yes);
                    let out = crate::prloop::decide_item(ctx, &item, follow)
                        .await
                        .map_err(fail)?;
                    return serde_json::to_value(views(&[out])).map_err(internal);
                }
                if matches!(op, SetOp::Yes) {
                    return Err(bad("review yes only applies to pr_comment items"));
                }
            }
            let out = super::set(hub, r.as_ref(), op).await.map_err(fail)?;
            serde_json::to_value(views(&out)).map_err(internal)
        }
        "review.render" => {
            let path = super::render_now(hub).await.map_err(internal)?;
            serde_json::to_value(ReviewRenderReply {
                path: path.to_string_lossy().into_owned(),
            })
            .map_err(internal)
        }
        "review.sync" => {
            // the project of the first queued PR picks the config the token comes from
            let project = hub
                .store()
                .list_review_items(ReviewFilter {
                    states: vec![ReviewState::Pending, ReviewState::Changes],
                    ..Default::default()
                })
                .await
                .map_err(fail)?
                .into_iter()
                .find(|i| i.kind == ReviewKind::Pr)
                .map_or_else(|| "-".to_owned(), |i| i.project);
            let forge = checks.forge(ctx, &project, None).await.ok_or_else(|| {
                internal("no GitHub token: set [github] token or run gh auth login")
            })?;
            let moved = super::sync::pass(hub.store().as_ref(), forge.as_ref())
                .await
                .map_err(fail)?;
            if moved > 0 {
                super::changed(hub, "").await;
            }
            serde_json::to_value(ReviewSyncReply { moved }).map_err(internal)
        }
        _ => Err(RpcError::new(
            crate::protocol::ERR_UNKNOWN_METHOD,
            format!("unknown method {method}"),
        )),
    }
}
