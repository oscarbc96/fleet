//! Auto start: start the oldest ready tickets of a project with a templated brief.
//!
//! One pass per project: [`pass`] reads the ticket mirror, queues up to `auto_start.max` runs
//! through `spawn::prepare_run` (so they take the normal queue path and fair share) and
//! reports what it did. The daemon calls it on its tick after the tracker sync; the RPC
//! `auto_start.run` calls it on demand.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::events::EventKind;
use crate::paths::RunKind;
use crate::placement::{self, Ask, LocalRoom, Place, WorkerHost};
use crate::project::Project;
use crate::protocol::{SpawnParams, WorktreeReq};
use crate::queue::{self, RecentSpawns};
use crate::spawn::{self, SpawnCtx};
use crate::store::{MirrorTicket, ProjectRow, RunFilter, RunRow};
use crate::tracker::TrackerOpener;

const AUTO_BRIEF: &str = include_str!("../templates/auto-brief.md");
/// Longest wait for the tracker (open plus read) per pass.
const TRACKER_WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct AutoOpts {
    /// Report what would start; change nothing. Ignores `auto_start.enabled`.
    #[serde(default)]
    pub dry_run: bool,
    /// Run even when `auto_start.every` has not passed since the last pass.
    #[serde(default)]
    pub now_even_if_not_due: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoReport {
    /// `AUTO-STARTED <id> :: <title>`: queued with a free slot, the queue starts it next.
    #[serde(default)]
    pub started: Vec<String>,
    /// `AUTO-QUEUED <id> :: <title>`: queued behind the free slots, or waiting for a remote host.
    #[serde(default)]
    pub queued: Vec<String>,
    /// `(id, error)`.
    #[serde(default)]
    pub failed: Vec<(String, String)>,
    /// `<id> <title>` (dry run).
    #[serde(default)]
    pub would: Vec<String>,
    #[serde(default)]
    pub skipped_reason: Option<String>,
}

impl AutoReport {
    fn skipped(why: impl Into<String>) -> AutoReport {
        AutoReport {
            skipped_reason: Some(why.into()),
            ..Default::default()
        }
    }
}

/// Meta key: when the last pass of the project ran.
pub fn last_key(project: &str) -> String {
    format!("autostart.last.{project}")
}

/// Meta key: when auto start last took a ticket (the IDLE timer reads it).
pub fn started_key(project: &str) -> String {
    format!("autostart.started_at.{project}")
}

/// Meta key: `<updated_at secs>:<ready_sig>` of the ticket when auto start took it. Auto start
/// takes a ticket again only when its readiness signature changed since (a reopen, a label),
/// so a failed `in_progress` write, or fleet's own PR link comment bumping `updated_at`,
/// cannot make a closed ticket start again. A plain `<secs>` value is the older format and
/// carries no signature.
pub fn stamp_key(project: &str, ticket: &str) -> String {
    format!("autostarted.{project}.{ticket}")
}

/// The brief: placeholders `{id} {title} {url} {body} {worktree} {branch}` filled in one pass.
pub fn brief(tpl: &str, t: &MirrorTicket, body: &str, worktree: &Path, branch: &str) -> String {
    let wt = worktree.display().to_string();
    crate::review::render(
        tpl,
        &[
            ("id", &t.id),
            ("title", &t.title),
            ("url", &t.url),
            ("body", body),
            ("worktree", &wt),
            ("branch", branch),
        ],
    )
}

/// `fleet/<id lowercase>`.
pub fn branch_for(id: &str) -> String {
    format!("fleet/{}", id.to_lowercase())
}

fn last_line(e: &str) -> String {
    let l = e.lines().rev().find(|l| !l.trim().is_empty()).unwrap_or("");
    l.trim().chars().take(160).collect()
}

/// The one ready check (`tracker::is_ready`) on the mirrored state.
fn is_candidate(t: &MirrorTicket, ready_label: &str) -> bool {
    let Some(state) = crate::tracker::TicketState::parse(&t.state) else {
        return false;
    };
    let tk = crate::tracker::Ticket {
        id: t.id.clone(),
        title: t.title.clone(),
        state,
        labels: t.labels.clone(),
        body: String::new(),
        url: t.url.clone(),
        updated_at: t.updated_at,
    };
    crate::tracker::is_ready(&tk, ready_label)
}

/// Hash of what makes a ticket ready: state, sorted labels and title. Stable across runs.
pub fn ready_sig(t: &MirrorTicket) -> String {
    let mut labels = t.labels.clone();
    labels.sort();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut feed = |bytes: &[u8]| {
        for b in bytes.iter().chain(&[0u8]) {
            h = (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
        }
    };
    feed(t.state.as_bytes());
    for l in &labels {
        feed(l.as_bytes());
    }
    feed(b"");
    feed(t.title.as_bytes());
    format!("{h:016x}")
}

/// The stored stamp: `(secs, sig)`; `sig` is `None` for the older plain value.
fn parse_stamp(v: &str) -> Option<(i64, Option<String>)> {
    match v.split_once(':') {
        Some((secs, sig)) => Some((secs.parse().ok()?, Some(sig.to_string()))),
        None => Some((v.parse().ok()?, None)),
    }
}

fn stamp_value(t: &MirrorTicket) -> String {
    format!("{}:{}", t.updated_at.unwrap_or(0), ready_sig(t))
}

async fn meta_secs(ctx: &SpawnCtx, key: &str) -> Result<Option<i64>> {
    Ok(ctx
        .store
        .meta_get(key)
        .await?
        .and_then(|v| v.parse::<i64>().ok()))
}

/// Whether the queue pass would place a new work run of `project` on a worker host while
/// this machine takes none.
fn worker_takes(
    ctx: &SpawnCtx,
    cfg: &crate::config::Config,
    project: &str,
    open: &[RunRow],
) -> bool {
    let workers = ctx.link.get().map(|l| l.hosts()).unwrap_or_default();
    if workers.is_empty() {
        return false;
    }
    let runtime = cfg.defaults.runtime.as_str();
    let light = queue::slot_class(cfg.exec.level) != queue::SlotClass::Local;
    let ask = Ask {
        project,
        layers: vec![&cfg.requires],
        runtime,
        account: spawn::sticky_account(cfg, runtime, None),
        needs_op: true,
        light,
        prefer: None,
    };
    let room = LocalRoom {
        name: cfg.machine.name.as_deref(),
        free: 0,
    };
    let live = open
        .iter()
        .filter(|r| r.project == project && queue::holds_slot(r))
        .count() as u32;
    let probes = crate::probe::all();
    let zoned = ctx.clock.now().to_zoned_datetime(TimeZone::system());
    let gate = |w: &WorkerHost| queue::placed_gate(&[], cfg, &probes, w, &zoned, live);
    matches!(
        placement::place_gated(&ask, &workers, &room, &cfg.capacity, &gate),
        Place::On(_)
    )
}

/// Whether [`pass`] would get past the enabled and due checks (the daemon samples the machine
/// only then).
pub async fn wants_pass(ctx: &SpawnCtx, project: &ProjectRow, opts: AutoOpts) -> Result<bool> {
    let cfg = (ctx.cfg_for)(&project.name);
    if !cfg.auto_start.enabled && !opts.dry_run {
        return Ok(false);
    }
    if opts.now_even_if_not_due || opts.dry_run {
        return Ok(true);
    }
    let every = i64::try_from(cfg.auto_start.every.as_secs()).unwrap_or(i64::MAX);
    let now = ctx.clock.now().as_second();
    Ok(meta_secs(ctx, &last_key(&project.name))
        .await?
        .is_none_or(|last| now - last >= every))
}

/// One auto start pass for `project`. `opener` builds the project's tracker (ticket bodies);
/// `recent` is the daemon's recent spawns, for the capacity formula.
pub async fn pass(
    ctx: &SpawnCtx,
    opener: &dyn TrackerOpener,
    sample: &crate::probe::SystemSample,
    recent: &RecentSpawns,
    project: &ProjectRow,
    opts: AutoOpts,
) -> Result<AutoReport> {
    let cfg = (ctx.cfg_for)(&project.name);
    let auto = &cfg.auto_start;
    if !auto.enabled && !opts.dry_run {
        return Ok(AutoReport::skipped("auto start is not enabled"));
    }
    let now = ctx.clock.now().as_second();
    let last_key = last_key(&project.name);
    if !opts.now_even_if_not_due && !opts.dry_run {
        let every = i64::try_from(auto.every.as_secs()).unwrap_or(i64::MAX);
        if let Some(last) = meta_secs(ctx, &last_key).await?
            && now - last < every
        {
            return Ok(AutoReport::skipped("not due"));
        }
    }
    if !opts.dry_run {
        ctx.store.meta_set(&last_key, &now.to_string()).await?;
    }
    let open = ctx
        .store
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await?;
    if open
        .iter()
        .any(|r| r.project == project.name && r.state == crate::state::RunState::Queued)
    {
        return Ok(AutoReport::skipped("project has a queued run"));
    }
    let hub_held = queue::no_spawn_reason_now(&*ctx.store).await?;
    let class = queue::slot_class(cfg.exec.level);
    let recent_counts = recent.counts(
        ctx.clock.now(),
        Duration::from_secs(cfg.capacity.recent_spawn_secs),
    );
    let mut free =
        queue::class_slots_free(sample, &cfg.capacity, &open, recent_counts, class) as usize;
    let mut max = auto.max as usize;
    let held = hub_held.or_else(|| (free == 0).then(|| "no free slot".to_string()));
    if let Some(why) = held {
        // a worker host may still take one
        if !worker_takes(ctx, &cfg, &project.name, &open) {
            return Ok(AutoReport::skipped(why));
        }
        (free, max) = (1, max.min(1));
    } else if class == queue::SlotClass::Remote {
        // no local slot to take: reported as queued, the host decides when it starts
        free = 0;
    }

    let busy: BTreeSet<&str> = open
        .iter()
        .filter(|r| r.project == project.name && r.kind == RunKind::Work)
        .map(|r| r.ticket.as_str())
        .collect();
    let retry = i64::try_from(auto.retry_after.as_secs()).unwrap_or(i64::MAX);
    let mut cands: Vec<MirrorTicket> = Vec::new();
    for t in ctx.store.list_mirror(&project.name, None).await? {
        let key = stamp_key(&project.name, &t.id);
        if !is_candidate(&t, &cfg.tracker.ready_label) {
            continue;
        }
        if busy.contains(t.id.as_str()) || !t.auto_fail_at.is_none_or(|at| now - at >= retry) {
            continue;
        }
        let stamp = ctx
            .store
            .meta_get(&key)
            .await?
            .as_deref()
            .and_then(parse_stamp);
        match stamp {
            None => cands.push(t),
            Some((_, Some(sig))) if sig != ready_sig(&t) => cands.push(t),
            Some((secs, None)) => {
                // older plain value: remember the signature, never re-arm on it
                if !opts.dry_run {
                    ctx.store
                        .meta_set(&key, &format!("{secs}:{}", ready_sig(&t)))
                        .await?;
                }
            }
            Some(_) => {}
        }
    }
    cands.sort_by(|a, b| a.first_seen.cmp(&b.first_seen).then(a.id.cmp(&b.id)));
    cands.truncate(max);

    let mut rep = AutoReport::default();
    if opts.dry_run {
        rep.would = cands
            .iter()
            .map(|t| format!("{} {}", t.id, t.title))
            .collect();
        return Ok(rep);
    }
    if cands.is_empty() {
        return Ok(rep);
    }

    let tracker =
        match tokio::time::timeout(TRACKER_WAIT, opener.open(&cfg.tracker, &project.root)).await {
            Ok(Ok(t)) => Some(t),
            Ok(Err(e)) => {
                if matches!(e, crate::tracker::TrackerError::Auth(_)) {
                    opener.invalidate(&project.root);
                }
                None
            }
            Err(_) => None,
        };
    let tpl = cfg
        .templates
        .0
        .get("auto_brief")
        .map_or(AUTO_BRIEF, String::as_str);
    let proj = Project {
        name: project.name.clone(),
        root: project.root.clone(),
    };
    let staging = ctx.paths.state_dir.join("autostart");
    for (i, t) in cands.iter().enumerate() {
        let line = format!("{} :: {}", t.id, t.title);
        match start_one(
            ctx,
            &proj,
            &cfg,
            tracker.as_deref(),
            opener,
            tpl,
            &staging,
            t,
        )
        .await
        {
            Ok(()) => {
                ctx.store.mark_new_issue(&project.name, &t.id, now).await?;
                ctx.store
                    .meta_set(&stamp_key(&project.name, &t.id), &stamp_value(t))
                    .await?;
                ctx.store
                    .meta_set(&started_key(&project.name), &now.to_string())
                    .await?;
                let (kind, bucket) = if i < free {
                    (EventKind::AutoStarted, &mut rep.started)
                } else {
                    (EventKind::AutoQueued, &mut rep.queued)
                };
                bucket.push(format!("{} {line}", kind.wire()));
                queue::append_drain_log(
                    &ctx.paths,
                    &project.name,
                    ctx.clock.now(),
                    kind.wire(),
                    &t.id,
                    &t.title,
                );
                ctx.hub
                    .emit(kind.new_event(Some(&project.name), None, Some(&t.id), &line))
                    .await?;
            }
            Err(e) => {
                let msg = last_line(&e.to_string());
                queue::append_drain_log(
                    &ctx.paths,
                    &project.name,
                    ctx.clock.now(),
                    EventKind::AutoStartFailed.wire(),
                    &t.id,
                    &msg,
                );
                ctx.store
                    .set_auto_fail(&project.name, &t.id, Some(now))
                    .await?;
                ctx.hub
                    .emit(EventKind::AutoStartFailed.new_event(
                        Some(&project.name),
                        None,
                        Some(&t.id),
                        &format!("{}: {msg}", t.id),
                    ))
                    .await?;
                rep.failed.push((t.id.clone(), msg));
            }
        }
    }
    Ok(rep)
}

#[allow(clippy::too_many_arguments)]
async fn start_one(
    ctx: &SpawnCtx,
    project: &Project,
    cfg: &crate::config::Config,
    tracker: Option<&dyn crate::tracker::Tracker>,
    opener: &dyn TrackerOpener,
    tpl: &str,
    staging: &Path,
    t: &MirrorTicket,
) -> Result<()> {
    let body = match tracker {
        Some(tr) => match tokio::time::timeout(TRACKER_WAIT, tr.get(&t.id)).await {
            Ok(Ok(x)) => Some(x.body),
            Ok(Err(crate::tracker::TrackerError::Auth(_))) => {
                // read the token again from 1Password on the next pass
                opener.invalidate(&project.root);
                None
            }
            _ => None,
        },
        None => None,
    }
    .filter(|b| !b.trim().is_empty())
    .unwrap_or_else(|| t.title.clone());
    let branch = branch_for(&t.id);
    let worktree = crate::worktree::sibling(&project.root, &branch);
    let text = brief(tpl, t, &body, &worktree, &branch);
    // the run dir does not exist before `prepare_run`: stage the brief, which copies it there
    std::fs::create_dir_all(staging).map_err(|e| crate::Error::Io {
        path: staging.to_path_buf(),
        source: e,
    })?;
    let file = staging.join(format!("{}-{}.md", project.name, t.id.replace('/', "_")));
    std::fs::write(&file, &text).map_err(|e| crate::Error::Io {
        path: file.clone(),
        source: e,
    })?;
    let params = SpawnParams {
        manager: None,
        host: None,
        account: None,
        requires: None,
        project_root: project.root.display().to_string(),
        ticket: t.id.clone(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        exec: None,
        brief_path: Some(file.display().to_string()),
        goal: None,
        worktree: Some(WorktreeReq { branch, base: None }),
        cwd: None,
        rex_session: None,
        force: false,
        rounds: None,
    };
    let r = spawn::prepare_run(ctx, project, cfg, &params).await;
    let _ = std::fs::remove_file(&file);
    r.map(|_| ())
}
