//! Daemon side of the `ticket.*` and `tracker.*` RPCs. Self-contained: the daemon's handler
//! only routes the method names here.

use std::collections::BTreeSet;
use std::path::Path;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::config::{self, TrackerBackend};
use crate::paths::{Paths, RunKind};
use crate::project::Project;
use crate::protocol::{
    ERR_BAD_PARAMS, ERR_NOT_FOUND, ERR_TRACKER_AUTH, ERR_TRACKER_LOCKED, ERR_TRACKER_TIMEOUT,
    ERR_TRACKER_UNAVAILABLE, RpcError, TicketParams, TicketReply, TicketView, TrackerStatusParams,
    TrackerStatusView, TrackerSyncParams, TrackerSyncReply,
};
use crate::spawn::SpawnCtx;
use crate::store::{RunFilter, SyncRow};
use crate::tracker::sync::SyncRunner;
use crate::tracker::{
    NewTicket, Ticket, TicketState, Tracker, TrackerError, TrackerOpener, ready as ready_of,
};

/// Methods this module serves.
pub fn serves(method: &str) -> bool {
    matches!(
        method,
        "ticket.new"
            | "ticket.get"
            | "ticket.list"
            | "ticket.comment"
            | "ticket.status"
            | "ticket.ready"
            | "tracker.status"
            | "tracker.sync"
    )
}

pub struct Ctx<'a> {
    pub spawn: &'a SpawnCtx,
    pub paths: &'a Paths,
    pub opener: &'a dyn TrackerOpener,
    pub runner: &'a SyncRunner,
    /// Remember a project's root so the sync pass finds its config.
    pub note_root: &'a (dyn Fn(&str, &Path) + Send + Sync),
}

fn bad(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(ERR_BAD_PARAMS, e.to_string())
}

fn internal(e: impl std::fmt::Display) -> RpcError {
    RpcError::new(-32603, e.to_string())
}

fn tracker_err(e: TrackerError) -> RpcError {
    match e {
        TrackerError::NotFound(m) => RpcError::new(ERR_NOT_FOUND, m),
        TrackerError::Locked => RpcError::new(ERR_TRACKER_LOCKED, "1Password locked"),
        TrackerError::Auth(m) => RpcError::new(ERR_TRACKER_AUTH, format!("auth failed: {m}")),
        e @ (TrackerError::OpMissing
        | TrackerError::Network(_)
        | TrackerError::Http { .. }
        | TrackerError::RateLimited { .. }) => {
            RpcError::new(ERR_TRACKER_UNAVAILABLE, e.to_string())
        }
        other => RpcError::new(ERR_BAD_PARAMS, other.to_string()),
    }
}

/// Longest a tracker call (open, `op read` and the request) may take inside fleetd; below the
/// CLI's 60 s so the reply arrives before the client gives up. Tests shorten it.
fn call_limit() -> std::time::Duration {
    std::env::var("FLEET_TRACKER_CALL_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map_or(
            std::time::Duration::from_secs(30),
            std::time::Duration::from_millis,
        )
}

/// Limit for `ticket.status`: above the explicit write's own bound (plus room to wait out a
/// drain), so the caller normally sees its definite outcome, and still below the CLI's 60 s.
fn status_limit() -> std::time::Duration {
    call_limit()
        .max(crate::tracker::outbox::EXPLICIT_WRITE_LIMIT + std::time::Duration::from_secs(15))
}

/// Run one tracker call under the time limit. An auth failure drops the cached adapter so the
/// next call re-reads the token; a locked 1Password raises the shared alert.
async fn guard<T>(
    ctx: &Ctx<'_>,
    root: &Path,
    fut: impl std::future::Future<Output = Result<T, TrackerError>>,
) -> Result<T, RpcError> {
    guard_within(ctx, root, call_limit(), fut).await
}

/// `guard` with an explicit limit.
async fn guard_within<T>(
    ctx: &Ctx<'_>,
    root: &Path,
    limit: std::time::Duration,
    fut: impl std::future::Future<Output = Result<T, TrackerError>>,
) -> Result<T, RpcError> {
    match tokio::time::timeout(limit, fut).await {
        Err(_) => Err(RpcError::new(
            ERR_TRACKER_TIMEOUT,
            format!(
                "tracker call timed out after {}s; a write may still land",
                limit.as_secs_f64().ceil()
            ),
        )),
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => {
            match &e {
                TrackerError::Auth(_) => ctx.opener.invalidate(root),
                TrackerError::Locked => ctx.runner.note_locked(),
                TrackerError::OpMissing => ctx.runner.note_op_missing(),
                _ => {}
            }
            Err(tracker_err(e))
        }
    }
}

fn parse<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(bad)
}

fn need<'a>(v: &'a Option<String>, what: &str) -> Result<&'a str, RpcError> {
    v.as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad(format!("{what} is required")))
}

fn view(backend: TrackerBackend, t: Ticket) -> TicketView {
    // bash has no `ready` status on a local tracker: a todo ticket is ready
    let state = if backend == TrackerBackend::Local && t.state == TicketState::Ready {
        "todo"
    } else {
        t.state.as_str()
    };
    TicketView {
        id: t.id,
        title: t.title,
        state: state.to_string(),
        url: t.url,
        labels: t.labels,
        body: t.body,
    }
}

struct Opened {
    tracker: std::sync::Arc<dyn Tracker>,
    backend: TrackerBackend,
    project: Project,
    ready_label: String,
}

async fn open(ctx: &Ctx<'_>, root: &str) -> Result<Opened, RpcError> {
    let dir = std::path::PathBuf::from(root);
    let project = tokio::task::spawn_blocking(move || crate::project::resolve(&dir, &[]))
        .await
        .map_err(internal)?
        .map_err(bad)?;
    (ctx.note_root)(&project.name, &project.root);
    let (cfg, _) = config::load(ctx.paths, Some(&project), &toml::Table::new()).map_err(bad)?;
    let tracker = guard(
        ctx,
        &project.root,
        ctx.opener.open(&cfg.tracker, &project.root),
    )
    .await?;
    Ok(Opened {
        tracker,
        backend: cfg.tracker.backend,
        project,
        ready_label: cfg.tracker.ready_label.clone(),
    })
}

pub async fn handle(ctx: &Ctx<'_>, method: &str, params: Value) -> Result<Value, RpcError> {
    match method {
        "tracker.status" => tracker_status(ctx, parse(params)?).await,
        "tracker.sync" => tracker_sync(ctx, parse(params)?).await,
        _ => ticket(ctx, method, parse(params)?).await,
    }
}

async fn ticket(ctx: &Ctx<'_>, method: &str, p: TicketParams) -> Result<Value, RpcError> {
    let o = open(ctx, &p.project_root).await?;
    let mut reply = TicketReply::default();
    match method {
        "ticket.new" => {
            let nt = NewTicket {
                title: need(&p.title, "title")?.to_string(),
                body: p.body.clone().unwrap_or_default(),
                kind: p.kind.clone(),
                priority: p.priority,
                labels: Vec::new(),
            };
            let t = guard(ctx, &o.project.root, o.tracker.create(nt)).await?;
            reply.tickets.push(view(o.backend, t));
        }
        "ticket.get" => {
            let id = need(&p.id, "id")?;
            let t = guard(ctx, &o.project.root, o.tracker.get(id)).await?;
            let local_file = (o.backend == TrackerBackend::Local).then(|| t.url.clone());
            let mut v = view(o.backend, t);
            if let Some(file) = local_file {
                // bash `ticket get` prints the raw file, front matter included
                v.body = tokio::task::spawn_blocking(move || std::fs::read_to_string(file))
                    .await
                    .map_err(internal)?
                    .map_err(internal)?;
            }
            reply.tickets.push(v);
        }
        "ticket.list" => {
            let want = match p.status.as_deref().filter(|s| !s.is_empty()) {
                Some(s) => Some(
                    TicketState::parse(s).ok_or_else(|| bad(format!("unknown status {s:?}")))?,
                ),
                None => None,
            };
            let all = guard(ctx, &o.project.root, o.tracker.list(None)).await?;
            let local = o.backend == TrackerBackend::Local;
            reply.tickets = all
                .into_iter()
                .filter(|t| match want {
                    None => true,
                    // a local `todo` is the ready state
                    Some(TicketState::Todo) if local => {
                        matches!(t.state, TicketState::Todo | TicketState::Ready)
                    }
                    Some(s) => t.state == s,
                })
                .map(|t| view(o.backend, t))
                .collect();
        }
        "ticket.comment" => {
            let id = need(&p.id, "id")?;
            let text = need(&p.text, "text")?;
            guard(ctx, &o.project.root, o.tracker.comment(id, text)).await?;
            reply.text = Some(format!("commented {id}"));
        }
        "ticket.status" => {
            let id = need(&p.id, "id")?;
            let s = need(&p.status, "status")?;
            let state =
                TicketState::parse(s).ok_or_else(|| bad(format!("unknown status {s:?}")))?;
            // serialized with the drain; queued state writes are closed once this lands or is
            // queued itself (tracker unreachable)
            let outcome = guard_within(
                ctx,
                &o.project.root,
                status_limit(),
                crate::tracker::outbox::set_state_explicit(
                    ctx.spawn,
                    &o.project.name,
                    o.tracker.clone(),
                    id,
                    state,
                ),
            )
            .await?;
            reply.text = Some(match outcome {
                crate::tracker::outbox::Explicit::Written => format!("{id} status={s}"),
                crate::tracker::outbox::Explicit::Queued => {
                    format!("{id} status={s} (tracker unreachable; queued for retry)")
                }
            });
        }
        "ticket.ready" => {
            // live from the tracker, not the mirror
            let all = guard(ctx, &o.project.root, o.tracker.list(None)).await?;
            let open: BTreeSet<String> = ctx
                .spawn
                .store
                .list_runs(RunFilter {
                    project: Some(o.project.name.clone()),
                    kind: Some(RunKind::Work),
                    open_only: true,
                    ..Default::default()
                })
                .await
                .map_err(internal)?
                .into_iter()
                .map(|r| r.ticket)
                .collect();
            reply.tickets = ready_of(&all, &o.ready_label, &open)
                .into_iter()
                .map(|t| view(o.backend, t))
                .collect();
        }
        other => return Err(RpcError::new(crate::protocol::ERR_UNKNOWN_METHOD, other)),
    }
    serde_json::to_value(reply).map_err(internal)
}

/// Adopted projects, optionally only `name`; an unknown or unadopted name is an error.
async fn projects(
    ctx: &Ctx<'_>,
    name: Option<&str>,
) -> Result<Vec<crate::store::ProjectRow>, RpcError> {
    let all = ctx.spawn.store.list_projects().await.map_err(internal)?;
    for p in &all {
        (ctx.note_root)(&p.name, &p.root);
    }
    let adopted: Vec<_> = all.into_iter().filter(|p| p.adopted_at.is_some()).collect();
    match name {
        None => Ok(adopted),
        Some(n) => {
            let hit: Vec<_> = adopted.into_iter().filter(|p| p.name == n).collect();
            if hit.is_empty() {
                Err(bad(format!("project {n} is not adopted")))
            } else {
                Ok(hit)
            }
        }
    }
}

async fn tracker_status(ctx: &Ctx<'_>, p: TrackerStatusParams) -> Result<Value, RpcError> {
    let store = &ctx.spawn.store;
    let mut out = Vec::new();
    for pr in projects(ctx, p.project.as_deref()).await? {
        let project = Project {
            name: pr.name.clone(),
            root: pr.root.clone(),
        };
        let backend = match config::load(ctx.paths, Some(&project), &toml::Table::new()) {
            Ok((c, _)) => c.tracker.backend.as_str().to_string(),
            Err(_) => "unknown".into(),
        };
        let row: SyncRow = store
            .get_sync(&pr.name)
            .await
            .map_err(internal)?
            .unwrap_or_default();
        let outbox = store.outbox_depth(Some(&pr.name)).await.map_err(internal)?;
        out.push(TrackerStatusView {
            project: pr.name,
            backend,
            last_ok: row.last_ok,
            // stored as `<backend>:<value>`; the view shows the value
            cursor: row
                .cursor
                .map(|c| c.split_once(':').map_or(c.clone(), |(_, v)| v.to_string())),
            last_err: row.last_err,
            next_at: row.next_at,
            outbox,
        });
    }
    serde_json::to_value(out).map_err(internal)
}

async fn tracker_sync(ctx: &Ctx<'_>, p: TrackerSyncParams) -> Result<Value, RpcError> {
    let mut reply = TrackerSyncReply::default();
    // the tick's rule: no sync while the network is down (and nothing counted as a failure)
    let net = tokio::task::spawn_blocking(|| crate::power::network_up(&crate::power::route_bin()))
        .await
        .ok()
        .flatten();
    for pr in projects(ctx, p.project.as_deref()).await? {
        if net == Some(false) {
            reply.skipped.push((pr.name, "offline".into()));
            continue;
        }
        if p.full {
            ctx.runner
                .reset(ctx.spawn, &pr.name)
                .await
                .map_err(internal)?;
        }
        let rep = ctx
            .runner
            .pass(ctx.spawn, ctx.opener, net, Some(&pr.name))
            .await
            .map_err(internal)?;
        reply.synced.extend(rep.synced);
        reply.skipped.extend(rep.skipped);
    }
    Ok(json!(reply))
}
