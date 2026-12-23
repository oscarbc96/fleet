//! Tracker sync in fleetd: mirrors each adopted project's tracker into the store, raises
//! NEW_ISSUE for tickets that became ready and TICKET_CLOSED for tickets closed under a live
//! run, and owns the daemon-wide "1Password locked" alert shared with the checks runner.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{Cursor, Ticket, TicketState, Tracker, TrackerError, TrackerOpener, is_ready};
type Result<T, E = crate::Error> = std::result::Result<T, E>;
use crate::config::{TrackerBackend, TrackerCfg};
use crate::events::{EventKind, Hub, clear_needs_owner, raise_needs_owner};
use crate::notify::Notifier;
use crate::paths::RunKind;
use crate::secrets::{LockSink, SecretSource};
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{MirrorChange, MirrorTicket, RunFilter, RunRow, Store, SyncRow};

/// Meta flag: 1Password is locked and the alert is up.
pub const OP_LOCKED_META: &str = "tracker.op_locked";
/// NEEDS_OWNER reason of the daemon-wide lock alert (run 0).
pub const OP_LOCKED: &str = crate::reviewq::Reason::OpLocked.as_str();
const OP_LOCKED_TEXT: &str = "1Password locked: tracker sync paused";
/// Longest backoff after errors.
const MAX_BACKOFF_SECS: i64 = 30 * 60;

fn alert_run() -> RunRow {
    let mut r = crate::janitor::reserved_run();
    r.ticket = "1password".into();
    r
}

/// The one daemon-wide "1Password locked" alert. The checks runner and the tracker sync both
/// report into it; the meta flag makes the alert fire only when it goes from 0 to 1.
pub struct OpLockAlert {
    inner: Arc<AlertInner>,
    /// Lock edges, applied in order by one task.
    edges: tokio::sync::mpsc::UnboundedSender<Edge>,
}

enum Edge {
    Locked,
    Unlocked,
    /// Answered once every earlier edge is applied.
    Flush(tokio::sync::oneshot::Sender<()>),
}

struct AlertInner {
    store: Arc<dyn Store>,
    hub: Arc<Hub>,
    notifier: Arc<dyn Notifier>,
    gate: tokio::sync::Mutex<()>,
}

impl OpLockAlert {
    /// Must run inside a tokio runtime (it starts the task that orders the edges).
    pub fn new(store: Arc<dyn Store>, hub: Arc<Hub>, notifier: Arc<dyn Notifier>) -> OpLockAlert {
        let inner = Arc::new(AlertInner {
            store,
            hub,
            notifier,
            gate: tokio::sync::Mutex::new(()),
        });
        let (edges, mut rx) = tokio::sync::mpsc::unbounded_channel::<Edge>();
        let worker = inner.clone();
        tokio::spawn(async move {
            while let Some(edge) = rx.recv().await {
                let r = match edge {
                    Edge::Locked => worker.raise().await,
                    Edge::Unlocked => worker.clear().await,
                    Edge::Flush(done) => {
                        let _ = done.send(());
                        Ok(())
                    }
                };
                if let Err(e) = r {
                    tracing::warn!(error = %e, "updating the 1Password alert failed");
                }
            }
        });
        OpLockAlert { inner, edges }
    }

    pub fn from_ctx(ctx: &SpawnCtx) -> OpLockAlert {
        OpLockAlert::new(ctx.store.clone(), ctx.hub.clone(), ctx.notifier.clone())
    }

    /// Queue a lock edge behind the earlier ones (what `LockSink::op_locked` does).
    pub fn queue_locked(&self) {
        let _ = self.edges.send(Edge::Locked);
    }

    /// Wait until every edge queued so far is applied.
    pub async fn flush(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.edges.send(Edge::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Raise the alert unless it is already up.
    pub async fn raise(&self) -> Result<()> {
        self.inner.raise().await
    }

    /// Clear the alert and the flag when it is up.
    pub async fn clear(&self) -> Result<()> {
        self.inner.clear().await
    }
}

impl AlertInner {
    async fn flagged(&self) -> Result<bool> {
        Ok(self.store.meta_get(OP_LOCKED_META).await?.as_deref() == Some("1"))
    }

    async fn raise(&self) -> Result<()> {
        let _g = self.gate.lock().await;
        if self.flagged().await? {
            return Ok(());
        }
        self.store.meta_set(OP_LOCKED_META, "1").await?;
        raise_needs_owner(
            &self.hub,
            &*self.notifier,
            &alert_run(),
            OP_LOCKED,
            OP_LOCKED_TEXT,
        )
        .await
    }

    async fn clear(&self) -> Result<()> {
        let _g = self.gate.lock().await;
        if !self.flagged().await? {
            return Ok(());
        }
        self.store.meta_set(OP_LOCKED_META, "").await?;
        clear_needs_owner(&*self.notifier, &alert_run(), OP_LOCKED);
        self.store.clear_notified(0, OP_LOCKED).await
    }
}

/// The trait is not async: the edge is queued and one task applies them in order.
impl LockSink for Arc<OpLockAlert> {
    fn op_locked(&self) {
        crate::link::worker::op_lock_seen();
        let _ = self.edges.send(Edge::Locked);
    }

    fn op_unlocked(&self) {
        let _ = self.edges.send(Edge::Unlocked);
    }
}

type Cached = (TrackerCfg, Arc<dyn Tracker>);

/// Builds trackers through [`super::open`], one per project root, and keeps them until the
/// config changes or an auth error invalidates them. [`RealOpener::invalidate_all`] is for a
/// config reload hook; the daemon has none yet, so nothing calls it today.
pub struct RealOpener {
    secrets: Arc<dyn SecretSource>,
    /// `Config.github.token`: the GitHub token reference when `tracker.auth.token` is empty.
    github_ref: Option<String>,
    cache: Mutex<HashMap<PathBuf, Cached>>,
}

impl RealOpener {
    pub fn new(secrets: Arc<dyn SecretSource>) -> RealOpener {
        RealOpener {
            secrets,
            github_ref: None,
            cache: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_github_ref(mut self, reference: Option<String>) -> RealOpener {
        self.github_ref = reference;
        self
    }

    /// Drop every cached tracker and its cached token.
    pub fn invalidate_all(&self) {
        let roots: Vec<PathBuf> = self.cache.lock().unwrap().keys().cloned().collect();
        for r in roots {
            TrackerOpener::invalidate(self, &r);
        }
    }

    fn token_ref(&self, cfg: &TrackerCfg) -> Option<String> {
        let own = cfg.auth.token.trim();
        if !own.is_empty() {
            return Some(own.to_string());
        }
        self.github_ref.clone()
    }
}

#[async_trait]
impl TrackerOpener for RealOpener {
    async fn open(&self, cfg: &TrackerCfg, root: &Path) -> Result<Arc<dyn Tracker>, TrackerError> {
        if let Some((c, t)) = self.cache.lock().unwrap().get(root)
            && c == cfg
        {
            return Ok(t.clone());
        }
        let mut effective = cfg.clone();
        if effective.backend == TrackerBackend::Github && effective.auth.token.trim().is_empty() {
            effective.auth.token = self.github_ref.clone().unwrap_or_default();
        }
        let t = super::open(&effective, root, self.secrets.clone()).await?;
        self.cache
            .lock()
            .unwrap()
            .insert(root.to_path_buf(), (cfg.clone(), t.clone()));
        Ok(t)
    }

    fn invalidate(&self, root: &Path) {
        let gone = self.cache.lock().unwrap().remove(root);
        let reference = match &gone {
            Some((c, _)) => self.token_ref(c),
            None => self.github_ref.clone(),
        };
        if let Some(r) = reference {
            self.secrets.invalidate(&r);
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncReport {
    /// Projects whose tracker answered.
    pub synced: Vec<String>,
    /// `(project, reason)`.
    pub skipped: Vec<(String, String)>,
    /// Tickets that raised NEW_ISSUE.
    pub new_issues: Vec<String>,
    /// Tickets that raised TICKET_CLOSED.
    pub closed: Vec<String>,
}

pub struct SyncRunner {
    alert: Arc<OpLockAlert>,
    busy: tokio::sync::Mutex<()>,
}

enum Outcome {
    Done,
    Locked,
    Limited,
    Failed(String),
}

impl SyncRunner {
    pub fn new(alert: Arc<OpLockAlert>) -> SyncRunner {
        SyncRunner {
            alert,
            busy: tokio::sync::Mutex::new(()),
        }
    }

    /// A caller outside the pass (a ticket RPC) met a locked 1Password: raise the shared alert.
    pub fn note_locked(&self) {
        self.alert.queue_locked();
    }

    /// The daemon's tick: skipped when the previous pass still runs.
    pub async fn tick(&self, ctx: &SpawnCtx, opener: &dyn TrackerOpener, net_up: Option<bool>) {
        let Ok(_busy) = self.busy.try_lock() else {
            return;
        };
        if let Err(e) = self.run(ctx, opener, net_up, None).await {
            tracing::warn!(error = %e, "tracker sync failed");
        }
    }

    /// One pass, waiting for a running one. `force` syncs that project now, due or not.
    pub async fn pass(
        &self,
        ctx: &SpawnCtx,
        opener: &dyn TrackerOpener,
        net_up: Option<bool>,
        force: Option<&str>,
    ) -> Result<SyncReport> {
        let _busy = self.busy.lock().await;
        self.run(ctx, opener, net_up, force).await
    }

    /// `fleet tracker sync --full`: forget the cursor so the next pass lists everything.
    /// Mirror flags stay, so no second NEW_ISSUE.
    pub async fn reset(&self, ctx: &SpawnCtx, project: &str) -> Result<()> {
        let mut row = ctx.store.get_sync(project).await?.unwrap_or_default();
        row.project = project.to_string();
        row.cursor = None;
        row.etag = None;
        row.next_at = None;
        ctx.store.put_sync(row).await
    }

    async fn run(
        &self,
        ctx: &SpawnCtx,
        opener: &dyn TrackerOpener,
        net_up: Option<bool>,
        force: Option<&str>,
    ) -> Result<SyncReport> {
        let now = ctx.clock.now().as_second();
        let mut rep = SyncReport::default();
        let projects: Vec<_> = ctx
            .store
            .list_projects()
            .await?
            .into_iter()
            .filter(|p| p.adopted_at.is_some() && force.is_none_or(|f| f == p.name))
            .collect();
        if net_up == Some(false) {
            for p in projects {
                rep.skipped.push((p.name, "offline".into()));
            }
            return Ok(rep);
        }
        let mut locked = false;
        for p in projects {
            let row = ctx.store.get_sync(&p.name).await?.unwrap_or(SyncRow {
                project: p.name.clone(),
                ..Default::default()
            });
            if locked {
                // `next_at` stays: retried on the next tick
                ctx.store
                    .put_sync(SyncRow {
                        last_err: Some("1Password locked".into()),
                        ..row
                    })
                    .await?;
                rep.skipped.push((p.name, "1Password locked".into()));
                continue;
            }
            let cfg = (ctx.cfg_for)(&p.name);
            if force.is_none() && row.next_at.unwrap_or(0) > now {
                rep.skipped.push((p.name, "not due".into()));
                continue;
            }
            let poll = (cfg.tracker.poll.as_secs() as i64).max(1);
            match self
                .sync_one(ctx, opener, &p, &cfg, row.clone(), now, &mut rep)
                .await?
            {
                Outcome::Done => {
                    rep.synced.push(p.name);
                }
                Outcome::Locked => {
                    locked = true;
                    // `next_at` stays: the project is retried on the next tick
                    ctx.store
                        .put_sync(SyncRow {
                            last_err: Some("1Password locked".into()),
                            ..row
                        })
                        .await?;
                    rep.skipped.push((p.name, "1Password locked".into()));
                    self.alert.queue_locked();
                }
                Outcome::Limited => rep.skipped.push((p.name, "rate limited".into())),
                Outcome::Failed(msg) => {
                    let failures = row.failures.saturating_add(1);
                    let wait = poll
                        .saturating_mul(1i64 << failures.min(16))
                        .min(MAX_BACKOFF_SECS);
                    ctx.store
                        .put_sync(SyncRow {
                            last_err: Some(msg.clone()),
                            next_at: Some(now + wait),
                            failures,
                            ..row
                        })
                        .await?;
                    rep.skipped.push((p.name, format!("error: {msg}")));
                }
            }
        }
        Ok(rep)
    }

    #[allow(clippy::too_many_arguments)]
    async fn sync_one(
        &self,
        ctx: &SpawnCtx,
        opener: &dyn TrackerOpener,
        p: &crate::store::ProjectRow,
        cfg: &crate::config::Config,
        row: SyncRow,
        now: i64,
        rep: &mut SyncReport,
    ) -> Result<Outcome> {
        let poll = (cfg.tracker.poll.as_secs() as i64).max(1);
        let tracker = match opener.open(&cfg.tracker, &p.root).await {
            Ok(t) => t,
            Err(e) => return self.error(ctx, opener, p, row, e).await,
        };
        // a cursor from another backend means nothing here: list everything again
        let backend = tracker.backend().as_str();
        let own = row
            .cursor
            .as_deref()
            .and_then(|c| c.strip_prefix(backend))
            .and_then(|c| c.strip_prefix(':'))
            .map(str::to_owned);
        let since = if own.is_some() || row.cursor.is_none() {
            Cursor {
                value: own,
                etag: row.etag.clone(),
            }
        } else {
            Cursor::default()
        };
        let changed = match tracker.list_changed(&since).await {
            Ok(c) => c,
            Err(e) => return self.error(ctx, opener, p, row, e).await,
        };
        if changed.not_modified {
            ctx.store
                .put_sync(SyncRow {
                    last_ok: Some(now),
                    last_err: None,
                    failures: 0,
                    next_at: Some(now + poll),
                    ..row
                })
                .await?;
            return Ok(Outcome::Done);
        }
        let open_tickets: BTreeMap<String, RunState> = ctx
            .store
            .list_runs(RunFilter {
                project: Some(p.name.clone()),
                kind: Some(RunKind::Work),
                open_only: true,
                ..Default::default()
            })
            .await?
            .into_iter()
            .map(|r| (r.ticket, r.state))
            .collect();
        let touched = changed.tickets.len();
        for t in &changed.tickets {
            self.ticket(ctx, cfg, &p.name, t, &open_tickets, now, rep)
                .await?;
        }
        if touched > 0 {
            let detail = format!("{touched} tickets changed");
            ctx.hub
                .emit(EventKind::TrackerSync.new_event(Some(&p.name), None, None, &detail))
                .await?;
        }
        ctx.store
            .put_sync(SyncRow {
                project: p.name.clone(),
                cursor: changed.cursor.value.map(|v| format!("{backend}:{v}")),
                etag: changed.cursor.etag,
                last_ok: Some(now),
                last_err: None,
                next_at: Some(now + poll),
                failures: 0,
            })
            .await?;
        Ok(Outcome::Done)
    }

    #[allow(clippy::too_many_arguments)]
    async fn ticket(
        &self,
        ctx: &SpawnCtx,
        cfg: &crate::config::Config,
        project: &str,
        t: &Ticket,
        open_tickets: &BTreeMap<String, RunState>,
        now: i64,
        rep: &mut SyncReport,
    ) -> Result<()> {
        let change = ctx
            .store
            .upsert_mirror(MirrorTicket {
                project: project.to_string(),
                id: t.id.clone(),
                title: t.title.clone(),
                state: t.state.as_str().to_string(),
                labels: t.labels.clone(),
                url: t.url.clone(),
                updated_at: t.updated_at,
                synced_at: now,
                first_seen: now,
                new_issue_at: None,
                auto_fail_at: None,
            })
            .await?;
        if !is_ready(t, &cfg.tracker.ready_label) {
            // seen not ready: the next time it is ready auto start may take it again
            ctx.store
                .meta_delete(&crate::autostart::stamp_key(project, &t.id))
                .await?;
        }
        let run_state = open_tickets.get(&t.id).copied();
        let has_run = run_state.is_some();
        if is_ready(t, &cfg.tracker.ready_label)
            && !has_run
            && !cfg.auto_start.enabled
            && ctx.store.mark_new_issue(project, &t.id, now).await?
        {
            let detail = format!("{} {}", t.id, t.title);
            ctx.hub
                .emit(EventKind::NewIssue.new_event(Some(project), None, Some(&t.id), &detail))
                .await?;
            rep.new_issues.push(t.id.clone());
        }
        if let MirrorChange::Changed { old_state } = change
            && t.state.is_closed()
            && !TicketState::parse(&old_state).is_some_and(TicketState::is_closed)
            && has_run
        {
            let run = run_state.map_or("", RunState::as_str);
            let detail = format!(
                "{} {} on tracker; run {run} left running",
                t.id,
                t.state.as_str()
            );
            ctx.hub
                .emit(EventKind::TicketClosed.new_event(Some(project), None, Some(&t.id), &detail))
                .await?;
            rep.closed.push(t.id.clone());
        }
        Ok(())
    }

    /// Map a tracker error to what the pass does next.
    async fn error(
        &self,
        ctx: &SpawnCtx,
        opener: &dyn TrackerOpener,
        p: &crate::store::ProjectRow,
        row: SyncRow,
        e: TrackerError,
    ) -> Result<Outcome> {
        match e {
            TrackerError::Locked => Ok(Outcome::Locked),
            TrackerError::RateLimited { retry_at } => {
                ctx.store
                    .put_sync(SyncRow {
                        last_err: Some(e.to_string()),
                        next_at: Some(retry_at),
                        ..row
                    })
                    .await?;
                Ok(Outcome::Limited)
            }
            TrackerError::Auth(_) => {
                // read the token again from 1Password on the next pass
                opener.invalidate(&p.root);
                Ok(Outcome::Failed(e.to_string()))
            }
            e => Ok(Outcome::Failed(e.to_string())),
        }
    }
}
