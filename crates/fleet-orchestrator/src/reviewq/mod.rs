//! The owner review queue on top of the store: add with dedupe, resolve a reference, move items
//! between states, and the daemon's own items (decisions and the automatic FYI on close).
//! Every change that lands in the queue goes through [`changed`], the one seam where the
//! REVIEW.md render hook is called.

use std::path::Path;

pub mod render;
pub mod rpc;
pub mod sync;

pub use render::{render, write};

use serde_json::json;

use crate::events::{EventKind, Hub};
use crate::forge::RepoRef;
use crate::redact::redact;
use crate::store::{
    NewReviewItem, ReviewFilter, ReviewItem, ReviewKind, ReviewState, ReviewUpdate, RunRow, Store,
    Verdict,
};
use crate::{Error, Result};

/// Every reason a review decision item carries. One wire spelling (snake_case) for the item
/// reason, the NEEDS_OWNER slot key, the `review_added` payload and ntfy pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    ReadyToMerge,
    RelaunchCap,
    FailoverEnd,
    WorkerFailed,
    TrackerWriteFailed,
    OpLocked,
    OpMissing,
    DiskLow,
    NoManager,
    Stalled,
    NudgeCap,
    HolderStalled,
    FailoverRelaunch,
    ManagerCrashLoop,
    OpencodePlugin,
    PrComment,
    PrFixCap,
}

impl Reason {
    /// The wire spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadyToMerge => "ready_to_merge",
            Self::RelaunchCap => "relaunch_cap",
            Self::FailoverEnd => "failover_end",
            Self::WorkerFailed => "worker_failed",
            Self::TrackerWriteFailed => "tracker_write_failed",
            Self::OpLocked => "op_locked",
            Self::OpMissing => "op_missing",
            Self::DiskLow => "disk_low",
            Self::NoManager => "no_manager",
            Self::Stalled => "stalled",
            Self::NudgeCap => "nudge_cap",
            Self::HolderStalled => "holder_stalled",
            Self::FailoverRelaunch => "failover_relaunch",
            Self::ManagerCrashLoop => "manager_crash_loop",
            Self::OpencodePlugin => "opencode_plugin",
            Self::PrComment => "pr_comment",
            Self::PrFixCap => "pr_fix_cap",
        }
    }
}

const ALL: &[Reason] = &[
    Reason::ReadyToMerge,
    Reason::RelaunchCap,
    Reason::FailoverEnd,
    Reason::WorkerFailed,
    Reason::TrackerWriteFailed,
    Reason::OpLocked,
    Reason::OpMissing,
    Reason::DiskLow,
    Reason::NoManager,
    Reason::Stalled,
    Reason::NudgeCap,
    Reason::HolderStalled,
    Reason::FailoverRelaunch,
    Reason::ManagerCrashLoop,
    Reason::OpencodePlugin,
    Reason::PrComment,
    Reason::PrFixCap,
];

impl Reason {
    /// Parse either spelling: the snake_case wire form or the kebab-case one that v0.3.x
    /// stores and bash-imported items carry.
    pub fn parse(s: &str) -> Option<Reason> {
        let snake = s.replace('-', "_");
        ALL.iter().copied().find(|r| r.as_str() == snake)
    }
}

/// The canonical spelling of a known reason; anything else comes back unchanged.
pub fn normalize(reason: &str) -> &str {
    match Reason::parse(reason) {
        Some(r) => r.as_str(),
        None => reason,
    }
}

/// Is `reason` (either spelling) one `raise_needs_owner` files a decision item for?
pub fn is_decision(reason: &str) -> bool {
    DECISION_REASONS.iter().any(|d| *d == normalize(reason))
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reasons filed as decision items whose NEEDS_OWNER (when one is raised) and `review_added`
/// pair into a single ntfy push. `OpencodePlugin` is a plain item with no NEEDS_OWNER.
pub const DECISION_REASONS: &[&str] = &[
    Reason::ReadyToMerge.as_str(),
    Reason::RelaunchCap.as_str(),
    Reason::FailoverEnd.as_str(),
    Reason::WorkerFailed.as_str(),
    Reason::TrackerWriteFailed.as_str(),
    Reason::OpLocked.as_str(),
    Reason::OpMissing.as_str(),
    Reason::DiskLow.as_str(),
    Reason::NoManager.as_str(),
    Reason::Stalled.as_str(),
    Reason::NudgeCap.as_str(),
    Reason::HolderStalled.as_str(),
    Reason::FailoverRelaunch.as_str(),
    Reason::ManagerCrashLoop.as_str(),
    Reason::PrFixCap.as_str(),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemRef {
    Id(i64),
    Url(String),
    Ticket(String),
}

/// `#n` or all digits = id, `http(s)://` = URL, anything else = ticket.
pub fn parse_ref(s: &str) -> ItemRef {
    let s = s.trim();
    let digits = s.strip_prefix('#').unwrap_or(s);
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && let Ok(n) = digits.parse()
    {
        return ItemRef::Id(n);
    }
    if s.starts_with("http://") || s.starts_with("https://") {
        return ItemRef::Url(s.to_owned());
    }
    ItemRef::Ticket(s.to_owned())
}

/// The latest row the reference names.
pub async fn resolve(store: &dyn Store, r: &ItemRef) -> Result<ReviewItem> {
    let mut f = ReviewFilter::default();
    match r {
        ItemRef::Id(_) => {}
        ItemRef::Url(u) => f.url = Some(u.clone()),
        ItemRef::Ticket(t) => f.ticket = Some(t.clone()),
    }
    let items = store.list_review_items(f).await?;
    let found = match r {
        ItemRef::Id(n) => items.into_iter().find(|i| i.id == *n),
        _ => items.into_iter().max_by_key(|i| i.id),
    };
    found.ok_or_else(|| {
        let shown = match r {
            ItemRef::Id(n) => format!("#{n}"),
            ItemRef::Url(s) | ItemRef::Ticket(s) => s.clone(),
        };
        Error::Other(format!("no review item {shown}"))
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum AddOutcome {
    Added(ReviewItem),
    /// The same URL is already queued in the same state.
    Duplicate(ReviewItem),
    /// The same URL is already in `changes`: reopen it instead.
    InChanges(ReviewItem),
}

async fn get(store: &dyn Store, id: i64) -> Result<ReviewItem> {
    resolve(store, &ItemRef::Id(id)).await
}

/// Add an item. A pending add dedupes on the same URL in pending or changes, an `fyi` add on
/// the same URL in `fyi`. An empty URL never dedupes.
pub async fn add(store: &dyn Store, item: NewReviewItem) -> Result<AddOutcome> {
    if !item.url.is_empty() {
        let states = if item.state == ReviewState::Fyi {
            vec![ReviewState::Fyi]
        } else {
            vec![ReviewState::Pending, ReviewState::Changes]
        };
        let existing = store
            .list_review_items(ReviewFilter {
                url: Some(item.url.clone()),
                states,
                ..Default::default()
            })
            .await?;
        if let Some(e) = existing.into_iter().max_by_key(|i| i.id) {
            return Ok(if e.state == ReviewState::Changes {
                AddOutcome::InChanges(e)
            } else {
                AddOutcome::Duplicate(e)
            });
        }
    }
    let id = store.add_review_item(item).await?;
    Ok(AddOutcome::Added(get(store, id).await?))
}

/// [`add`] plus the `review_added` event and the render seam. Producers inside the daemon and
/// the CLI call this one.
pub async fn file(hub: &Hub, item: NewReviewItem) -> Result<AddOutcome> {
    let out = add(hub.store().as_ref(), item).await?;
    if let AddOutcome::Added(i) = &out {
        if i.state == ReviewState::Pending {
            announce(hub, i).await?;
        } else {
            changed(hub, &i.project).await;
        }
    }
    Ok(out)
}

/// The `review_added` event (matched by the ntfy sink) and the render seam.
async fn announce(hub: &Hub, i: &ReviewItem) -> Result<()> {
    // no title: ntfy pushes this detail
    let detail = format!("#{} {} {}", i.id, i.ticket, i.kind.as_str());
    let mut ev =
        EventKind::ReviewAdded.new_event(Some(&i.project), i.run_id, Some(&i.ticket), &detail);
    ev.payload = Some(json!({
        "detail": detail,
        "id": i.id,
        "kind": i.kind.as_str(),
        "state": i.state.as_str(),
        "reason": i.reason,
        "title": i.title,
        "url": i.url,
    }));
    hub.emit(ev).await?;
    changed(hub, &i.project).await;
    Ok(())
}

/// Rewrite REVIEW.md from the whole queue and return its path. List, render and write are one
/// step under one lock, so the newest list always writes last.
pub async fn render_now(hub: &Hub) -> Result<std::path::PathBuf> {
    static RENDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let dir = hub
        .state_dir()
        .ok_or_else(|| Error::Other("no state dir to write REVIEW.md in".into()))?;
    let path = dir.join("REVIEW.md");
    let _guard = RENDER.lock().await;
    let items = hub
        .store()
        .list_review_items(ReviewFilter::default())
        .await?;
    let now = hub.clock().now();
    render::write_to(&path, &items, now).map_err(|e| Error::Io {
        path: path.clone(),
        source: e,
    })?;
    Ok(path)
}

/// The one place after an add or a state change where REVIEW.md is rendered. The whole queue is
/// rewritten, so `project` only says what changed. Silent without a state dir; a failure is
/// logged, never returned (the queue itself is already saved).
pub async fn changed(hub: &Hub, project: &str) {
    // a plain event (not judgment): live dashes resync their review rows on it
    let ev = EventKind::ReviewChanged.new_event(Some(project), None, None, "review queue changed");
    if let Err(e) = hub.emit(ev).await {
        tracing::warn!(error = %e, project, "review_changed: could not emit");
    }
    if hub.state_dir().is_none() {
        return;
    }
    if let Err(e) = render_now(hub).await {
        tracing::warn!(error = %e, project, "REVIEW.md: could not write");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetOp {
    Done(String),
    /// Store only: the owner said yes (the daemon acts on `pr_comment` items first).
    Yes,
    /// Store only: the owner said no.
    No,
    Changes(String),
    Seen,
    SeenAll,
    Reopen(Option<String>),
}

/// Move items. `r` is required except for `SeenAll`. Nothing else relaunches or closes.
pub async fn set(hub: &Hub, r: Option<&ItemRef>, op: SetOp) -> Result<Vec<ReviewItem>> {
    let store = hub.store().as_ref();
    let mut out = Vec::new();
    if op == SetOp::SeenAll {
        let fyis = store
            .list_review_items(ReviewFilter {
                states: vec![ReviewState::Fyi],
                ..Default::default()
            })
            .await?;
        for i in fyis {
            let u = ReviewUpdate {
                state: Some(ReviewState::Seen),
                ..Default::default()
            };
            out.push(store.update_review_item(i.id, u).await?);
        }
    } else {
        let r = r.ok_or_else(|| Error::Other("a review item reference is required".into()))?;
        let item = resolve(store, r).await?;
        let u = match &op {
            SetOp::Done(n) => ReviewUpdate {
                state: Some(ReviewState::Reviewed),
                review_note: Some(n.clone()),
                ..Default::default()
            },
            SetOp::Yes | SetOp::No => ReviewUpdate {
                state: Some(ReviewState::Reviewed),
                review_note: Some(if op == SetOp::Yes { "yes" } else { "no" }.to_owned()),
                ..Default::default()
            },
            SetOp::Changes(n) => ReviewUpdate {
                state: Some(ReviewState::Changes),
                review_note: Some(n.clone()),
                ..Default::default()
            },
            SetOp::Seen => ReviewUpdate {
                state: Some(ReviewState::Seen),
                ..Default::default()
            },
            SetOp::Reopen(n) => ReviewUpdate {
                state: Some(ReviewState::Pending),
                review_note: n.clone(),
                ..Default::default()
            },
            SetOp::SeenAll => unreachable!(),
        };
        let upd = store.update_review_item(item.id, u).await?;
        if let SetOp::Changes(note) = &op {
            hub.emit(EventKind::Changes.new_event(
                Some(&upd.project),
                upd.run_id,
                Some(&upd.ticket),
                note,
            ))
            .await?;
        }
        out.push(upd);
    }
    let mut projects: Vec<&str> = out.iter().map(|i| i.project.as_str()).collect();
    projects.sort();
    projects.dedup();
    for p in projects {
        changed(hub, p).await;
    }
    Ok(out)
}

/// `https://github.com/<owner>/<repo>/pull/<n>`: the single PR URL helper.
pub fn pr_url(repo: &RepoRef, number: u64) -> String {
    format!(
        "https://github.com/{}/{}/pull/{number}",
        repo.owner, repo.name
    )
}

/// Inverse of [`pr_url`]: `https://github.com/<owner>/<repo>/pull/<n>`, a trailing path such as
/// `/files` allowed.
pub fn parse_pr_url(url: &str) -> Option<(RepoRef, u64)> {
    let rest = url.trim().strip_prefix("https://github.com/")?;
    let mut parts = rest.split('/');
    let (owner, name) = (parts.next()?, parts.next()?);
    if parts.next()? != "pull" {
        return None;
    }
    let digits = parts.next()?;
    if owner.is_empty() || name.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n = digits.parse().ok()?;
    Some((
        RepoRef {
            owner: owner.into(),
            name: name.into(),
        },
        n,
    ))
}

/// The run's PR URL, derived from the origin of its worktree; `None` without a PR or a GitHub
/// origin. A placed run's repo is the one its host reported.
pub async fn run_pr_url(store: &dyn Store, run: &RunRow) -> Option<String> {
    let n = run.pr?;
    if run.host.is_some() {
        let row = crate::placed::row(store, run).await.ok()??;
        return Some(pr_url(&crate::placed::repo(&row)?, n));
    }
    let cwd = run.cwd.as_deref()?;
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["remote", "get-url", "origin"])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let repo = RepoRef::from_remote(String::from_utf8_lossy(&out.stdout).trim())?;
    Some(pr_url(&repo, n))
}

async fn mirror_url(store: &dyn Store, run: &RunRow) -> Option<String> {
    let t = store.get_mirror(&run.project, &run.ticket).await.ok()??;
    (!t.url.is_empty()).then_some(t.url)
}

async fn run_url(store: &dyn Store, run: &RunRow) -> String {
    if let Some(u) = run_pr_url(store, run).await {
        return u;
    }
    if let Some(u) = mirror_url(store, run).await {
        return u;
    }
    format!("file://{}/report.md", run.run_dir)
}

/// A decision item the daemon files. Deduped while pending on (project, run, ticket, reason).
/// Returns the id of the new or the existing item.
pub async fn daemon_item(
    hub: &Hub,
    run: Option<&RunRow>,
    project: &str,
    ticket: &str,
    reason: &str,
    text: &str,
    url: Option<String>,
) -> Result<i64> {
    let store = hub.store().as_ref();
    let ticket = ticket.to_owned();
    let run_id = run.map(|r| r.id);
    let pending = store
        .list_review_items(ReviewFilter {
            project: Some(project.to_owned()),
            states: vec![ReviewState::Pending],
            ..Default::default()
        })
        .await?;
    if let Some(e) = pending.iter().find(|i| {
        i.run_id == run_id && i.ticket == ticket && normalize(&i.reason) == normalize(reason)
    }) {
        return Ok(e.id);
    }
    let url = match (url, run) {
        (Some(u), _) => u,
        (None, Some(r)) => run_url(store, r).await,
        (None, None) => String::new(),
    };
    let item = NewReviewItem {
        project: project.to_owned(),
        run_id,
        ticket,
        kind: ReviewKind::Decision,
        url,
        title: normalize(reason).to_owned(),
        note: redact(text),
        state: ReviewState::Pending,
        reason: normalize(reason).to_owned(),
    };
    // the item's own dedupe is on (run, reason); a URL clash must not drop a new decision
    let id = hub.store().add_review_item(item).await?;
    let added = get(store, id).await?;
    announce(hub, &added).await?;
    Ok(id)
}

/// The review item of a notice a worker host sent for its run. Standalone fleet files these two
/// kinds where it raises them; a host has no review queue of its own.
pub(crate) async fn file_notice(hub: &Hub, run: &RunRow, reason: &str, text: &str) -> Result<()> {
    let kind = match reason.split_once('/') {
        Some((k @ ("refusal" | "claude-login"), _)) => k,
        _ => return Ok(()),
    };
    daemon_item(hub, Some(run), &run.project, &run.ticket, kind, text, None).await?;
    Ok(())
}

/// A daemon item that ends with its run: `unseen-*` whatever the verdict, `worker_failed` when
/// the owner judged the work a pass. It never stands for the closing item.
fn ends_with_run(reason: &str, run: &RunRow) -> bool {
    reason.starts_with("unseen-")
        || (reason == Reason::WorkerFailed.as_str()
            && run.verdict.as_deref() == Some(Verdict::Pass.as_str()))
}

/// Close the daemon's pending items of a run that ended ([`ends_with_run`]).
pub async fn close_unseen(hub: &Hub, run: &RunRow) -> Result<()> {
    let store = hub.store().as_ref();
    let mut any = false;
    for i in store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            ..Default::default()
        })
        .await?
        .iter()
        .filter(|i| ends_with_run(&i.reason, run) && i.state == ReviewState::Pending)
    {
        store
            .update_review_item(
                i.id,
                ReviewUpdate {
                    state: Some(ReviewState::Closed),
                    ..Default::default()
                },
            )
            .await?;
        any = true;
    }
    if any {
        changed(hub, &run.project).await;
    }
    Ok(())
}

/// On close with verdict pass, fail, abandoned or unverified and no item for the run (or for its
/// ticket and URL): add an `fyi` for the PR, else for the ticket.
pub async fn auto_fyi(hub: &Hub, run: &RunRow) -> Result<Option<i64>> {
    let store = hub.store().as_ref();
    let verdict = run.verdict.as_deref().and_then(Verdict::parse);
    if !matches!(
        verdict,
        Some(Verdict::Pass | Verdict::Fail | Verdict::Abandoned | Verdict::Unverified)
    ) || run.kind != crate::paths::RunKind::Work
    {
        return Ok(None);
    }
    let by_run = store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            ..Default::default()
        })
        .await?;
    // what ended with the run never stands for the closing item
    let mut by_run = by_run;
    by_run.retain(|i| !ends_with_run(&i.reason, run));
    if !by_run.is_empty() {
        return Ok(None);
    }
    let (kind, url) = match run_pr_url(store, run).await {
        Some(u) => (ReviewKind::Pr, u),
        None => (ReviewKind::Ticket, run_url(store, run).await),
    };
    let by_url = store
        .list_review_items(ReviewFilter {
            ticket: Some(run.ticket.clone()),
            url: Some(url.clone()),
            ..Default::default()
        })
        .await?;
    if by_url.iter().any(|i| !ends_with_run(&i.reason, run)) {
        return Ok(None);
    }
    let title = match store.get_mirror(&run.project, &run.ticket).await {
        Ok(Some(t)) if !t.title.is_empty() => t.title,
        _ => run.ticket.clone(),
    };
    let word = verdict.map_or("closed", Verdict::as_str);
    let out = file(
        hub,
        NewReviewItem {
            project: run.project.clone(),
            run_id: Some(run.id),
            ticket: run.ticket.clone(),
            kind,
            url,
            title,
            note: format!("closed: {word}"),
            state: ReviewState::Fyi,
            reason: "closed".into(),
        },
    )
    .await?;
    Ok(match out {
        AddOutcome::Added(i) => Some(i.id),
        _ => None,
    })
}

/// Pending items in the bash ledger, read only; `None` when it is missing.
pub fn bash_pending_count(bash_home: &Path) -> Option<usize> {
    let text = std::fs::read_to_string(bash_home.join("review.jsonl")).ok()?;
    Some(
        text.lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .filter(|v| v.get("state").and_then(|s| s.as_str()) == Some("pending"))
            .count(),
    )
}

#[cfg(test)]
mod reason_tests {
    use super::*;

    /// Exhaustive on purpose: a new variant fails to compile here until it is added to `ALL`.
    fn index(r: Reason) -> usize {
        match r {
            Reason::ReadyToMerge => 0,
            Reason::RelaunchCap => 1,
            Reason::FailoverEnd => 2,
            Reason::WorkerFailed => 3,
            Reason::TrackerWriteFailed => 4,
            Reason::OpLocked => 5,
            Reason::OpMissing => 6,
            Reason::DiskLow => 7,
            Reason::NoManager => 8,
            Reason::Stalled => 9,
            Reason::NudgeCap => 10,
            Reason::HolderStalled => 11,
            Reason::FailoverRelaunch => 12,
            Reason::ManagerCrashLoop => 13,
            Reason::OpencodePlugin => 14,
            Reason::PrComment => 15,
            Reason::PrFixCap => 16,
        }
    }

    #[test]
    fn all_covers_every_variant_and_round_trips() {
        let mut seen: Vec<usize> = ALL.iter().map(|r| index(*r)).collect();
        seen.sort_unstable();
        assert_eq!(seen, (0..17).collect::<Vec<_>>(), "ALL misses a variant");
        for r in ALL {
            assert_eq!(Reason::parse(r.as_str()), Some(*r));
            assert_eq!(Reason::parse(&r.as_str().replace('_', "-")), Some(*r));
        }
    }
}
