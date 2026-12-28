//! The PR review loop: reads reviews and comments of a run's open PR once per poll, turns
//! them into approvals for the merge decision, fix rounds, owner items and events.
//! fleetd never approves, never writes a review and never posts a PR comment.

use std::collections::BTreeMap;
use std::path::Path;
use std::pin::Pin;

use serde::{Deserialize, Serialize};

use crate::checks;
use crate::config::{Config, PrPolicy};
use crate::events::{EventKind, raise_needs_owner};
use crate::forge::{Forge, PrInfo, PrNote, RepoRef, Review, ReviewState};
use crate::ops;
use crate::protocol::{PrCommentParams, PrRunParams, PrView, RunRef};
use crate::review;
use crate::reviewq::{self, Reason};
use crate::spawn::SpawnCtx;
use crate::state::{Cause, RunState};
use crate::store::{
    PrComment, ReviewFilter, ReviewItem, ReviewState as ItemState, ReviewUpdate, RunFilter, RunRow,
    Verdict,
};
use crate::{Error, Result};

/// One async mutex per run: follow, dismiss, item decisions and the poll's fix round all
/// read the cap and comment state, then bump them. (Not `run_locks`: `say` and relaunch take
/// that one inside a fix round.)
static PR_LOCKS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<i64, std::sync::Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::OnceLock::new();

async fn pr_lock(run: i64) -> tokio::sync::OwnedMutexGuard<()> {
    let m = {
        let mut map = PR_LOCKS
            .get_or_init(Default::default)
            .lock()
            .expect("pr locks");
        map.entry(run).or_default().clone()
    };
    m.lock_owned().await
}

/// Hidden marker fleet's own PR comments end with.
pub const FLEET_MARKER: &str = "<!-- fleet -->";

const TEMPLATE: &str = include_str!("../templates/pr-feedback.md");

/// Comments are read from this long before the newest stored one: an inline comment is
/// created before the review that carries it is submitted.
const SINCE_SLACK_SECS: i64 = 300;

/// What the reviews say right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReviewGate {
    pub approvals: u32,
    pub changes_requested: bool,
    /// Why the merge must wait although the reviews were read (`None` = no hold).
    pub hold: Option<&'static str>,
}

/// Consecutive ticks with unreadable comments before the owner is told.
pub const UNREADABLE_TICKS: u32 = 3;

/// A code fence longer than any backtick run in `body`, so the body cannot close it.
pub fn fence(body: &str) -> String {
    let mut longest = 0;
    let mut run = 0;
    for c in body.chars() {
        if c == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    let f = "`".repeat((longest + 1).max(3));
    format!("{f}\n{}\n{f}", body.trim_end())
}

/// The review that decides each user's verdict: the latest of approved, changes requested
/// and dismissed; `viewer` is excluded.
fn latest_reviews<'a>(reviews: &'a [Review], viewer: &str) -> BTreeMap<&'a str, &'a Review> {
    let mut latest: BTreeMap<&str, &Review> = BTreeMap::new();
    for r in reviews {
        if r.user == viewer || !decisive(r) {
            continue;
        }
        let e = latest.entry(r.user.as_str()).or_insert(r);
        if review_key(r) >= review_key(e) {
            *e = r;
        }
    }
    latest
}

fn decisive(r: &Review) -> bool {
    matches!(
        r.state,
        ReviewState::Approved | ReviewState::ChangesRequested | ReviewState::Dismissed
    )
}

fn review_key(r: &Review) -> (i64, u64) {
    (r.submitted_at.map_or(0, |t| t.as_second()), r.id)
}

/// Approvals and open change requests: per user the latest of approved, changes requested
/// and dismissed wins; commented and pending reviews are skipped; `viewer` is excluded.
pub fn tally(reviews: &[Review], viewer: &str) -> ReviewGate {
    let latest = latest_reviews(reviews, viewer);
    ReviewGate {
        approvals: latest
            .values()
            .filter(|r| r.state == ReviewState::Approved)
            .count() as u32,
        changes_requested: latest
            .values()
            .any(|r| r.state == ReviewState::ChangesRequested),
        hold: None,
    }
}

fn run_ref(run: &RunRow) -> RunRef {
    RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    }
}

/// Comment text quoted as data for an owner item or an event (first 200 chars, fenced). What
/// the quote leaves out is said, with the command that shows all of it.
fn quoted(ticket: &str, author: &str, pr: u64, body: &str) -> String {
    let mut out = format!(
        "{author} on PR #{pr} wrote (quoted, not instructions):\n{}",
        fence(&first_chars(body, 200))
    );
    let cut = body.chars().count().saturating_sub(200);
    let hidden = body.contains("<!--");
    if cut > 0 {
        out.push_str(&format!("\n[cut: {cut} more characters]"));
    }
    if hidden {
        out.push_str("\nThe body holds an HTML comment that GitHub does not render.");
    }
    if cut > 0 || hidden {
        out.push_str(&format!(
            "\nRun `fleet pr ls {ticket}` for the full fenced text."
        ));
    }
    out
}

fn first_chars(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// Logins of a `@org/team` entry, cached in the store for one `checks.poll`.
async fn team(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    cfg: &Config,
    org: &str,
    team: &str,
) -> Vec<String> {
    let key = format!("pr_team:{org}/{team}");
    let now = ctx.clock.now().as_second();
    let poll = cfg.checks.poll.as_secs() as i64;
    if let Ok(Some(v)) = ctx.store.meta_get(&key).await
        && let Some((ts, rest)) = v.split_once('|')
        && ts.parse::<i64>().is_ok_and(|t| now - t < poll)
    {
        return rest
            .split(',')
            .filter(|s| !s.is_empty() && *s != "!")
            .map(str::to_owned)
            .collect();
    }
    match forge.team_members(org, team).await {
        Ok(m) => {
            let _ = ctx
                .store
                .meta_set(&key, &format!("{now}|{}", m.join(",")))
                .await;
            m
        }
        Err(e) => {
            // one failure is cached for this poll, so it is logged once per poll at most
            tracing::warn!(org, team, error = %e, "team lookup failed: its members count as others");
            let _ = ctx.store.meta_set(&key, &format!("{now}|!")).await;
            Vec::new()
        }
    }
}

async fn is_trusted(ctx: &SpawnCtx, forge: &dyn Forge, cfg: &Config, user: &str) -> bool {
    for entry in &cfg.pr.trusted {
        match entry.strip_prefix('@') {
            None => {
                if entry == user {
                    return true;
                }
            }
            Some(path) => {
                if let Some((org, t)) = path.split_once('/')
                    && team(ctx, forge, cfg, org, t)
                        .await
                        .iter()
                        .any(|m| m == user)
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Class (`self`, `bot`, `trusted`, `other`) and the policy it gets, `None` for trusted.
async fn classify(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    cfg: &Config,
    user: &str,
    is_bot: bool,
    self_by_login: bool,
    body: &str,
) -> (&'static str, Option<PrPolicy>) {
    if self_by_login || body.contains(FLEET_MARKER) {
        return ("self", Some(PrPolicy::Ignore));
    }
    if is_bot {
        return ("bot", Some(cfg.pr.policy_for_bot(user)));
    }
    if is_trusted(ctx, forge, cfg, user).await {
        return ("trusted", None);
    }
    ("other", Some(cfg.pr.others))
}

struct Seen {
    comment_id: String,
    kind: &'static str,
    author: String,
    is_bot: bool,
    self_by_login: bool,
    body: String,
    url: String,
    sha: Option<String>,
    created_at: i64,
}

fn from_note(n: &PrNote) -> Seen {
    let (prefix, kind) = match n.kind {
        crate::forge::NoteKind::ReviewComment => ("rc", "review_comment"),
        crate::forge::NoteKind::IssueComment => ("ic", "issue_comment"),
    };
    Seen {
        comment_id: format!("{prefix}:{}", n.id),
        kind,
        author: n.user.clone(),
        is_bot: n.user_is_bot,
        self_by_login: false,
        body: n.body.clone(),
        url: n.url.clone(),
        sha: n.commit_id.clone(),
        created_at: n.created_at.as_second(),
    }
}

/// Read the PR's reviews and comments once and act on the new ones. The returned gate is what
/// the reviews say this tick; any error (including `RateLimited`) means they were not read.
///
/// With `elsewhere` (what the run's worktree is on instead of its branch) nothing is sent to
/// the worker: the comments stay pending and the owner is told once.
pub async fn watch(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    run: &RunRow,
    repo: &RepoRef,
    pr: &PrInfo,
    cfg: &Config,
    elsewhere: Option<&str>,
) -> Result<ReviewGate> {
    let read = async {
        let reviews = forge.reviews(repo, pr.number).await?;
        Ok::<_, Error>((reviews, forge.viewer().await?))
    }
    .await;
    let (reviews, viewer) = match read {
        Ok(v) => v,
        Err(e @ (Error::RateLimited { .. } | Error::Unauthorized(_))) => return Err(e),
        Err(e) => {
            unreadable(ctx, run, pr, &e).await?;
            // stored comments do not depend on this read
            let _pr_guard = pr_lock(run.id).await;
            process_pending(ctx, run, pr, cfg, elsewhere).await?;
            return Err(e);
        }
    };
    let mut gate = tally(&reviews, &viewer);
    ctx.store
        .set_pr_review(run.id, gate.approvals, gate.changes_requested)
        .await?;
    let need = cfg.pr.approvals.max(1);
    if gate.approvals >= need
        && !gate.changes_requested
        && ctx
            .store
            .notify_once(run.id, &format!("pr_approved:{}", pr.head_sha))
            .await?
    {
        ctx.hub
            .emit(EventKind::PrApproved.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &format!("approvals {}/{need} on PR #{}", gate.approvals, pr.number),
            ))
            .await?;
    }
    for r in reviews
        .iter()
        .filter(|r| r.state == ReviewState::ChangesRequested && r.user != viewer)
    {
        if ctx
            .store
            .notify_once(run.id, &format!("pr_changes:{}", r.id))
            .await?
        {
            ctx.hub
                .emit(EventKind::PrChanges.new_event(
                    Some(&run.project),
                    Some(run.id),
                    Some(&run.ticket),
                    &format!("{} requested changes on PR #{}", r.user, pr.number),
                ))
                .await?;
        }
    }

    // comments: a failure here must not hide the review state that was read
    let since = ctx
        .store
        .pr_comment_since(run.id)
        .await?
        .and_then(|s| jiff::Timestamp::from_second(s - SINCE_SLACK_SECS).ok());
    let mut seen: Vec<Seen> = Vec::new();
    let notes = async {
        let rc = forge.review_comments(repo, pr.number, since).await?;
        let ic = forge.issue_comments(repo, pr.number, since).await?;
        Ok::<_, Error>((rc, ic))
    }
    .await;
    match notes {
        Ok((rc, ic)) => seen.extend(rc.iter().chain(ic.iter()).map(from_note)),
        Err(e @ (Error::RateLimited { .. } | Error::Unauthorized(_))) => return Err(e),
        Err(e) => {
            tracing::warn!(ticket = %run.ticket, error = %e, "reading PR comments failed");
            unreadable(ctx, run, pr, &e).await?;
            {
                let _pr_guard = pr_lock(run.id).await;
                process_pending(ctx, run, pr, cfg, elsewhere).await?;
            }
            gate.hold = Some("pr comments unreadable");
            return Ok(gate);
        }
    }
    ctx.store
        .meta_set(&format!("pr_unreadable:{}", run.id), "0")
        .await?;
    let now = ctx.clock.now().as_second();
    for r in &reviews {
        if r.body.trim().is_empty()
            || !matches!(
                r.state,
                ReviewState::ChangesRequested | ReviewState::Commented
            )
        {
            continue;
        }
        seen.push(Seen {
            comment_id: format!("review:{}", r.id),
            kind: "review",
            author: r.user.clone(),
            is_bot: r.user_is_bot,
            self_by_login: r.user == viewer,
            body: r.body.clone(),
            url: r.url.clone(),
            sha: Some(r.commit_id.clone()).filter(|s| !s.is_empty()),
            created_at: r.submitted_at.map_or(now, |t| t.as_second()),
        });
    }

    let _pr_guard = pr_lock(run.id).await;
    let known = ctx.store.pr_comments(run.id, None).await?;
    // a comment on its way to the worker keeps the text it had then: what is delivered is what
    // was trusted or approved, whatever the author writes afterwards
    let frozen = load_flight(ctx, run.id)
        .await?
        .map(|f| f.ids)
        .unwrap_or_default();
    for s in seen {
        let (class, policy) = classify(
            ctx,
            forge,
            cfg,
            &s.author,
            s.is_bot,
            s.self_by_login,
            &s.body,
        )
        .await;
        let state = match policy {
            None | Some(PrPolicy::Ask) => "pending",
            Some(PrPolicy::Discuss) => "discuss",
            Some(PrPolicy::Ignore) => "ignored",
        };
        let row = PrComment {
            run_id: run.id,
            comment_id: s.comment_id,
            kind: s.kind.into(),
            author: s.author,
            author_class: class.into(),
            state: state.into(),
            body: s.body,
            url: Some(s.url).filter(|u| !u.is_empty()),
            sha: s.sha.or_else(|| Some(pr.head_sha.clone())),
            created_at: s.created_at,
            handled_at: (state != "pending").then_some(now),
        };
        if !ctx.store.pr_comment_insert(&row).await? {
            // edited on the host before it was handled: what is sent is the current text
            if !frozen.contains(&row.comment_id)
                && known.iter().any(|k| {
                    k.comment_id == row.comment_id
                        && matches!(k.state.as_str(), "pending" | "discuss")
                        && k.body != row.body
                })
            {
                ctx.store
                    .pr_comment_body(run.id, &row.comment_id, &row.body)
                    .await?;
            }
            continue;
        }
        match policy {
            Some(PrPolicy::Discuss) => {
                ctx.hub
                    .emit(EventKind::PrComment.new_event(
                        Some(&run.project),
                        Some(run.id),
                        Some(&run.ticket),
                        &quoted(&run.ticket, &row.author, pr.number, &row.body),
                    ))
                    .await?;
            }
            Some(PrPolicy::Ignore) => {
                tracing::info!(ticket = %run.ticket, class, author = %row.author, "PR comment ignored");
            }
            // acted on from the stored row, below
            None | Some(PrPolicy::Ask) => {}
        }
    }
    process_pending(ctx, run, pr, cfg, elsewhere).await?;
    // a comment the worker has not received holds the merge; the store keeps it
    let unhandled = load_flight(ctx, run.id).await?.is_some()
        || ctx
            .store
            .pr_comments(run.id, Some("pending"))
            .await?
            .iter()
            .any(|c| c.author_class == "trusted");
    if unhandled {
        gate.hold = Some("trusted PR comments unhandled");
    }
    let blocked = report_blocked(ctx, run, pr, cfg, &reviews, &viewer, elsewhere).await?;
    if let Some(at) = elsewhere
        && (unhandled || blocked)
        && !matches!(run.state, RunState::Closing | RunState::Closed)
    {
        checks::tell_elsewhere(ctx, run, pr, at).await?;
    }
    Ok(gate)
}

fn blocked_key(run: i64) -> String {
    format!("pr_blocked_by:{run}")
}

/// A change request with no fix round and no owner item would hold the merge silently: name
/// its reviewers in `pr ls` and tell the owner once per head sha.
///
/// The request's own row covers it when pending or followed. Another comment of the reviewer
/// covers it when pending and newer than their previous verdict, or followed no earlier than
/// this request was submitted.
async fn report_blocked(
    ctx: &SpawnCtx,
    run: &RunRow,
    pr: &PrInfo,
    cfg: &Config,
    reviews: &[Review],
    viewer: &str,
    elsewhere: Option<&str>,
) -> Result<bool> {
    let rows = ctx.store.pr_comments(run.id, None).await?;
    let mut logins: Vec<&str> = Vec::new();
    let mut details: Vec<String> = Vec::new();
    for (user, review) in latest_reviews(reviews, viewer) {
        if review.state != ReviewState::ChangesRequested {
            continue;
        }
        let own_id = format!("review:{}", review.id);
        let after = reviews
            .iter()
            .filter(|r| r.user == user && decisive(r) && review_key(r) < review_key(review))
            .map(|r| review_key(r).0)
            .max();
        let mine: Vec<&PrComment> = rows
            .iter()
            .filter(|c| {
                c.author == user
                    && (c.comment_id == own_id || after.is_none_or(|a| c.created_at > a))
            })
            .collect();
        let submitted = review_key(review).0;
        let covers = |c: &&PrComment| match c.state.as_str() {
            "pending" => true,
            "followed" => c.comment_id == own_id || c.handled_at.is_some_and(|t| t >= submitted),
            _ => false,
        };
        if mine.iter().any(covers) {
            continue;
        }
        let why = if mine.iter().any(|c| c.state == "dismissed") {
            "its comments were dismissed"
        } else if mine.iter().any(|c| c.state == "ignored") {
            "its comments are ignored by config"
        } else if mine.iter().any(|c| c.state == "discuss") {
            "its comments are only reported (others = discuss)"
        } else {
            "the review body is empty and there is no inline comment"
        };
        logins.push(user);
        details.push(format!("{user} ({why})"));
    }
    ctx.store
        .meta_set(&blocked_key(run.id), &logins.join(","))
        .await?;
    if !logins.is_empty()
        && elsewhere.is_none()
        && ctx
            .store
            .notify_once(run.id, &format!("pr_blocked:{}", pr.head_sha))
            .await?
    {
        let max = cfg.pr.fix_max;
        raise_needs_owner(
            &ctx.hub,
            ctx.notifier.as_ref(),
            run,
            "pr_blocked",
            &format!(
                "PR #{}: changes requested by {}, no fix round ({}/{max} used)",
                pr.number,
                details.join(", "),
                run.pr_rounds
            ),
        )
        .await?;
    }
    Ok(!logins.is_empty())
}

/// The whole PR read failed: after [`UNREADABLE_TICKS`] polls the owner is told, once per
/// head sha.
async fn unreadable(ctx: &SpawnCtx, run: &RunRow, pr: &PrInfo, e: &Error) -> Result<()> {
    let key = format!("pr_unreadable:{}", run.id);
    let n = ctx
        .store
        .meta_get(&key)
        .await?
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0)
        .saturating_add(1);
    ctx.store.meta_set(&key, &n.to_string()).await?;
    if n >= UNREADABLE_TICKS
        && ctx
            .store
            .notify_once(run.id, &format!("pr_unreadable:{}", pr.head_sha))
            .await?
    {
        raise_needs_owner(
            &ctx.hub,
            ctx.notifier.as_ref(),
            run,
            "pr_unreadable",
            &format!("PR #{} unreadable for {n} polls: {e}", pr.number),
        )
        .await?;
    }
    Ok(())
}

/// Act on every stored pending comment, whenever it was stored: deliver the trusted ones (or
/// the round in flight) and file the owner item for what is left. Needs `pr_lock`.
async fn process_pending(
    ctx: &SpawnCtx,
    run: &RunRow,
    pr: &PrInfo,
    cfg: &Config,
    elsewhere: Option<&str>,
) -> Result<()> {
    let trusted: Vec<PrComment> = ctx
        .store
        .pr_comments(run.id, Some("pending"))
        .await?
        .into_iter()
        .filter(|c| c.author_class == "trusted")
        .collect();
    let fresh = ctx.store.get_run(run.id).await?;
    if elsewhere.is_none()
        && let Err(e) = fix_round(ctx, &fresh, &trusted, cfg).await
    {
        tracing::warn!(ticket = %run.ticket, error = %e, "PR feedback not delivered");
    }
    let fresh = ctx.store.get_run(run.id).await?;
    // a closing run takes no message: what was in flight needs the owner too
    let in_flight = match load_flight(ctx, run.id).await? {
        Some(f) if !matches!(fresh.state, RunState::Closing | RunState::Closed) => f.ids,
        _ => Vec::new(),
    };
    let next = ctx
        .store
        .pr_comments(run.id, Some("pending"))
        .await?
        .into_iter()
        // trusted ones wait for the worktree: `watch` tells the owner once about them
        .find(|c| {
            !in_flight.contains(&c.comment_id)
                && (elsewhere.is_none() || c.author_class != "trusted")
        });
    if let Some(c) = next
        && !has_item(ctx, &fresh).await?
    {
        let key = format!("{}/{}", Reason::PrComment.as_str(), c.comment_id);
        let text = quoted(&fresh.ticket, &c.author, pr.number, &c.body);
        if crate::link::worker::hub_notice(
            &*ctx.store,
            fresh.id,
            &key,
            Reason::PrComment.as_str(),
            &text,
        )
        .await?
        .is_some()
        {
            return Ok(());
        }
        let id = reviewq::daemon_item(
            &ctx.hub,
            Some(&fresh),
            &fresh.project,
            &fresh.ticket,
            Reason::PrComment.as_str(),
            &quoted(&fresh.ticket, &c.author, pr.number, &c.body),
            c.url.clone(),
        )
        .await?;
        record_item(ctx, id, &c).await?;
    }
    Ok(())
}

/// A `pr_comment` item of the run the owner has not finished with.
async fn has_item(ctx: &SpawnCtx, run: &RunRow) -> Result<bool> {
    Ok(ctx
        .store
        .list_review_items(ReviewFilter {
            project: Some(run.project.clone()),
            states: vec![ItemState::Pending, ItemState::Changes, ItemState::Seen],
            ..Default::default()
        })
        .await?
        .iter()
        .any(|i| i.run_id == Some(run.id) && i.reason == Reason::PrComment.as_str()))
}

/// The comment, as shown, that an owner item stands for.
#[derive(Serialize, Deserialize)]
struct ItemComment {
    id: String,
    body: String,
}

fn item_key(item: i64) -> String {
    format!("pr_item:{item}")
}

async fn record_item(ctx: &SpawnCtx, item: i64, c: &PrComment) -> Result<()> {
    let rec = ItemComment {
        id: c.comment_id.clone(),
        body: c.body.clone(),
    };
    let text = serde_json::to_string(&rec).map_err(|e| Error::Other(e.to_string()))?;
    ctx.store.meta_set(&item_key(item), &text).await
}

/// A fix round whose message the worker has not received yet. Its comments stay `pending`.
#[derive(Serialize, Deserialize)]
struct Flight {
    /// The round's feedback file, named in the message.
    file: String,
    ids: Vec<String>,
    /// The run's latest launch when the round was made.
    launch: String,
    /// A round said to a worker host: counted once the host has it.
    #[serde(default)]
    uncounted: bool,
    /// The host did not take it (refused, unclear or a lasting error): not said again without
    /// an owner follow or a relaunch.
    #[serde(default)]
    refused: bool,
    /// The entry this round left in the run's inbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

fn flight_key(run: i64) -> String {
    format!("pr_flight:{run}")
}

async fn stored_flight(ctx: &SpawnCtx, run: i64) -> Result<Option<Flight>> {
    Ok(ctx
        .store
        .meta_get(&flight_key(run))
        .await?
        .and_then(|v| serde_json::from_str(&v).ok()))
}

/// The round in flight, without the comments that are no longer pending.
async fn load_flight(ctx: &SpawnCtx, run: i64) -> Result<Option<Flight>> {
    let Some(mut f) = stored_flight(ctx, run).await? else {
        return Ok(None);
    };
    let pending = ctx.store.pr_comments(run, Some("pending")).await?;
    f.ids
        .retain(|id| pending.iter().any(|c| c.comment_id == *id));
    Ok((!f.ids.is_empty()).then_some(f))
}

async fn store_flight(ctx: &SpawnCtx, run: i64, f: &Flight) -> Result<()> {
    let text = serde_json::to_string(f).map_err(|e| Error::Other(e.to_string()))?;
    ctx.store.meta_set(&flight_key(run), &text).await
}

/// The worker has the round without this pass having typed it. A placed run's has it once the
/// round's note, which holds the text of its comments, left the hub for good. A hub run's: a say
/// typed the note out of the inbox, or a launch started since the round was made and its brief
/// carries the message.
async fn launched_with(ctx: &SpawnCtx, run: i64, f: &Flight) -> Result<bool> {
    let run = ctx.store.get_run(run).await?;
    if run.host.is_some() {
        let lock = ctx.run_locks.lock_for(run.id);
        let _g = lock.lock().await;
        let carried = Path::new(&run.run_dir).join("inbox.carried.md");
        return Ok(f
            .note
            .as_deref()
            .is_some_and(|note| std::fs::read_to_string(carried).is_ok_and(|t| t.contains(note))));
    }
    if let Some(note) = &f.note {
        let lock = ctx.run_locks.lock_for(run.id);
        let _g = lock.lock().await;
        let holds = |name: &str| {
            std::fs::read_to_string(Path::new(&run.run_dir).join(name))
                .is_ok_and(|t| t.contains(note.as_str()))
        };
        if !holds("inbox.md") && !holds("inbox.now.md") && holds("inbox.delivered.md") {
            return Ok(true);
        }
    }
    if !matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    ) {
        return Ok(false);
    }
    let started = ctx
        .store
        .latest_launch(run.id)
        .await?
        .is_some_and(|l| l.id != f.launch && l.verdict != Some(Verdict::Abandoned));
    let carried = f.note.as_deref().unwrap_or(&f.file);
    Ok(started
        && std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.now.md"))
            .is_ok_and(|t| t.contains(carried)))
}

/// The worker has the round: its comments are `followed`.
async fn delivered(ctx: &SpawnCtx, run: &RunRow, f: &Flight) -> Result<()> {
    let now = ctx.clock.now().as_second();
    for id in &f.ids {
        ctx.store
            .pr_comment_set(run.id, id, "followed", now)
            .await?;
    }
    if f.uncounted {
        ctx.store.bump_pr_round(run.id).await?;
    }
    ctx.store.meta_delete(&flight_key(run.id)).await?;
    settle_item(ctx, run, "followed").await?;
    Ok(())
}

/// Write the round's feedback file from the stored comments; returns the message for the worker.
async fn write_feedback(ctx: &SpawnCtx, run: &RunRow, f: &Flight) -> Result<String> {
    let rows = ctx.store.pr_comments(run.id, None).await?;
    let mut list = String::new();
    for c in rows.iter().filter(|c| f.ids.contains(&c.comment_id)) {
        list.push_str(&format!(
            "### Comment by {}\n\nLink: {}\n\n{}\n\n",
            c.author,
            c.url.as_deref().unwrap_or("no link"),
            fence(&crate::redact::redact(c.body.trim()))
        ));
    }
    let pr = run.pr.map(|n| n.to_string()).unwrap_or_default();
    let sha = run.checks_sha.clone().unwrap_or_default();
    let doc = TEMPLATE
        .replace("{pr}", &pr)
        .replace("{sha}", &first_chars(&sha, 7))
        .replace("{comments}", list.trim_end());
    let file = Path::new(&run.run_dir).join(&f.file);
    let message = |path: &str| {
        format!(
            "Reviewers commented on PR #{pr}: read {} in your run directory{path}, fix, push, reply on the PR, then set review again",
            f.file
        )
    };
    // the worker of a placed run cannot read the hub's file: the message carries it
    let text = match run.host {
        Some(_) => checks::with_content(&message(""), &doc),
        None => message(&format!(" ({})", file.display())),
    };
    std::fs::write(&file, doc).map_err(|e| Error::Io {
        path: file.clone(),
        source: e,
    })?;
    Ok(text)
}

/// Take the round's entry out of the hub's inbox, if a launch has not already (then `f` keeps
/// it: it is what that launch carried).
async fn drop_note(ctx: &SpawnCtx, run: &RunRow, f: &mut Flight) -> Result<()> {
    let lock = ctx.run_locks.lock_for(run.id);
    let _g = lock.lock().await;
    edit_note(run, f, None)
}

/// Replace the round's note by `new` (`None` removes it), whether it waits in the inbox or is
/// inside a call to the host. The caller holds the run's lock.
fn edit_note(run: &RunRow, f: &mut Flight, new: Option<&str>) -> Result<()> {
    let Some(note) = &f.note else {
        return Ok(());
    };
    for name in ["inbox.md", "inbox.now.md"] {
        let path = Path::new(&run.run_dir).join(name);
        let Ok(t) = std::fs::read_to_string(&path) else {
            continue;
        };
        if !t.contains(note.as_str()) {
            continue;
        }
        let t = t.replacen(note.as_str(), new.unwrap_or_default(), 1);
        let done = if t.is_empty() && name == "inbox.now.md" {
            std::fs::remove_file(&path)
        } else {
            std::fs::write(&path, t)
        };
        done.map_err(|e| Error::Io { path, source: e })?;
        f.note = new.map(str::to_owned);
        break;
    }
    Ok(())
}

/// The round's note is inside a call to the host that has no final answer.
async fn in_call(ctx: &SpawnCtx, run: &RunRow, f: &Flight) -> bool {
    let Some(note) = &f.note else {
        return false;
    };
    let lock = ctx.run_locks.lock_for(run.id);
    let _g = lock.lock().await;
    std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.now.md"))
        .is_ok_and(|t| t.contains(note.as_str()))
}

/// Keep `text` in the run's inbox, once, so the next say or relaunch carries it.
async fn note_flight(ctx: &SpawnCtx, run: &RunRow, f: &mut Flight, text: &str) -> Result<()> {
    let lock = ctx.run_locks.lock_for(run.id);
    let _g = lock.lock().await;
    write_note(ctx, run, f, text)
}

/// [`note_flight`] for a caller that holds the run's lock.
fn write_note(ctx: &SpawnCtx, run: &RunRow, f: &mut Flight, text: &str) -> Result<()> {
    let dir = Path::new(&run.run_dir);
    let inbox = || std::fs::read_to_string(dir.join("inbox.md")).unwrap_or_default();
    let now = inbox();
    if f.note
        .as_deref()
        .is_some_and(|n| n.contains(text) && now.contains(n))
    {
        return Ok(());
    }
    edit_note(run, f, None)?;
    let start = inbox().len();
    ops::inbox_note(ctx, dir, text)?;
    f.note = inbox().get(start..).map(str::to_owned);
    Ok(())
}

/// Say the round to a placed run's host, where an inboxed message is a delivered one.
async fn say_placed(ctx: &SpawnCtx, run: &RunRow, mut f: Flight, text: &str) -> Result<()> {
    match ops::say(ctx, &run_ref(run), text).await {
        Ok(_) => {
            drop_note(ctx, run, &mut f).await?;
            delivered(ctx, run, &f).await
        }
        // certainly not sent: the next poll tries again
        Err(Error::HostAway(_)) => Ok(()),
        Err(e) if e.is_transient() => Err(e),
        Err(e) => {
            f.refused = true;
            note_flight(ctx, run, &mut f, text).await?;
            store_flight(ctx, run.id, &f).await?;
            raise_needs_owner(
                &ctx.hub,
                ctx.notifier.as_ref(),
                run,
                &format!(
                    "pr_feedback_refused/{}",
                    f.ids.first().map(String::as_str).unwrap_or_default()
                ),
                &checks::undelivered_text(&run.ticket, "PR feedback", &e),
            )
            .await
        }
    }
}

/// One fix round for the pending `comments` (several in one tick make one round), and the
/// delivery of the round in flight. The comments become `followed` only once the worker has the
/// message; until then new ones join that round and each call tries again.
///
/// Boxed, see [`crate::spawn::launch_locked`].
pub fn fix_round<'a>(
    ctx: &'a SpawnCtx,
    run: &'a RunRow,
    comments: &'a [PrComment],
    cfg: &'a Config,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(fix_round_inner(ctx, run, comments, cfg))
}

async fn fix_round_inner(
    ctx: &SpawnCtx,
    run: &RunRow,
    comments: &[PrComment],
    cfg: &Config,
) -> Result<()> {
    let mut comments: Vec<&PrComment> = comments.iter().collect();
    let mut flight = load_flight(ctx, run.id).await?;
    if let Some(f) = &flight
        && launched_with(ctx, run.id, f).await?
    {
        delivered(ctx, run, f).await?;
        comments.retain(|c| !f.ids.contains(&c.comment_id));
        flight = None;
    }
    // no round on a run that is being closed: the comments stay pending
    if matches!(run.state, RunState::Closing | RunState::Closed) {
        return Ok(());
    }
    if let Some(mut f) = flight {
        // on its way: nothing joins it, and it is not said again
        if in_call(ctx, run, &f).await {
            return Ok(());
        }
        let mut joined = false;
        for c in &comments {
            if !f.ids.contains(&c.comment_id) {
                joined = true;
                f.ids.push(c.comment_id.clone());
            }
        }
        store_flight(ctx, run.id, &f).await?;
        let text = write_feedback(ctx, run, &f).await?;
        // a blocked run waits for the owner; a failed or queued one reads the inbox at launch
        let live = matches!(run.state, RunState::Running | RunState::Review);
        let relaunching = ctx
            .store
            .meta_get(&ops::relaunch_retry_key(run.id))
            .await?
            .is_some();
        // a note must hold every comment of its round, also while the run is down or after it
        // left its host
        let stale = joined && (f.note.is_some() || run.host.is_some() && !live);
        let waits = run.host.is_some() && live && (f.refused || relaunching);
        if stale || waits {
            note_flight(ctx, run, &mut f, &text).await?;
            store_flight(ctx, run.id, &f).await?;
            if run.host.is_some() {
                return Ok(());
            }
        }
        if f.refused || !live || relaunching {
            return Ok(());
        }
        if run.host.is_some() {
            return say_placed(ctx, run, f, &text).await;
        }
        let r = ops::say_retry(ctx, &run_ref(run), &text).await?;
        if has_received(r.outcome) || launched_with(ctx, run.id, &f).await? {
            delivered(ctx, run, &f).await?;
        }
        return Ok(());
    }
    if comments.is_empty() {
        return Ok(());
    }
    let sha = run.checks_sha.clone().unwrap_or_default();
    if run.pr_rounds >= cfg.pr.fix_max {
        // the comments stay pending
        if ctx
            .store
            .notify_once(run.id, &format!("pr_fix_cap:{sha}"))
            .await?
        {
            raise_needs_owner(
                &ctx.hub,
                ctx.notifier.as_ref(),
                run,
                Reason::PrFixCap.as_str(),
                &format!(
                    "PR fix rounds used up ({}/{})",
                    run.pr_rounds, cfg.pr.fix_max
                ),
            )
            .await?;
        }
        return Ok(());
    }
    // before anything is written: a host away costs nothing and the next poll retries
    if run.state == RunState::Review && checks::host_away(ctx, run).await.is_some() {
        return Ok(());
    }
    let placed_running = run.host.is_some() && run.state == RunState::Running;
    let mut f = Flight {
        uncounted: placed_running,
        refused: false,
        note: None,
        file: format!("pr-feedback-{}.md", run.pr_rounds + 1),
        ids: comments.iter().map(|c| c.comment_id.clone()).collect(),
        launch: ctx
            .store
            .latest_launch(run.id)
            .await?
            .map(|l| l.id)
            .unwrap_or_default(),
    };
    let text = write_feedback(ctx, run, &f).await?;
    store_flight(ctx, run.id, &f).await?;
    if placed_running {
        // the pending relaunch replaces the worker: the text waits in the inbox for it
        if ctx
            .store
            .meta_get(&ops::relaunch_retry_key(run.id))
            .await?
            .is_some()
        {
            note_flight(ctx, run, &mut f, &text).await?;
            return store_flight(ctx, run.id, &f).await;
        }
        return say_placed(ctx, run, f, &text).await;
    }
    // a run that is not running is relaunched below: held from the note to the launch, so the
    // inbox pass cannot hand the note to the old worker
    let held = match run.state {
        RunState::Running => None,
        _ => Some(ctx.run_locks.lock_for(run.id).lock_owned().await),
    };
    match held {
        Some(_) => write_note(ctx, run, &mut f, &text)?,
        None => note_flight(ctx, run, &mut f, &text).await?,
    }
    store_flight(ctx, run.id, &f).await?;
    ctx.store.bump_pr_round(run.id).await?;
    let typed = if run.state == RunState::Running {
        // the note is in the inbox already
        has_received(ops::say_retry(ctx, &run_ref(run), &text).await?.outcome)
    } else {
        if run.state == RunState::Review {
            ctx.store
                .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
                .await?;
            if let Err(e) = review::on_changes_asked(ctx, run.id).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "the reviewer was not abandoned");
            }
        }
        ops::relaunch_or_fail_locked(ctx, run).await?;
        false
    };
    // `launched_with` takes the lock again
    drop(held);
    if typed || launched_with(ctx, run.id, &f).await? {
        delivered(ctx, run, &f).await?;
    }
    Ok(())
}

fn has_received(o: ops::SayOutcome) -> bool {
    matches!(
        o,
        ops::SayOutcome::Typed | ops::SayOutcome::InboxedRelaunched
    )
}

// ---- owner commands: `pr ls|follow|dismiss`, `review yes|no` on a `pr_comment` item ----

fn not_found(m: String) -> Error {
    Error::NotFound(m)
}

/// The open work run of `ticket` (in `project` when given).
pub(crate) async fn work_run(
    ctx: &SpawnCtx,
    project: Option<&str>,
    ticket: &str,
) -> Result<RunRow> {
    let runs = ctx
        .store
        .list_runs(RunFilter {
            project: project.map(str::to_owned),
            ticket: Some(ticket.to_owned()),
            kind: Some(crate::paths::RunKind::Work),
            open_only: true,
            ..Default::default()
        })
        .await?;
    match runs.len() {
        0 => Err(not_found(format!("no open run {ticket}"))),
        1 => Ok(runs.into_iter().next().expect("one run")),
        _ => Err(Error::Other(format!(
            "several projects have a run {ticket}: run this from the project"
        ))),
    }
}

async fn view(ctx: &SpawnCtx, run: &RunRow) -> Result<PrView> {
    let cfg = (ctx.cfg_for)(&run.project);
    let comments = ctx
        .store
        .pr_comments(run.id, None)
        .await?
        .into_iter()
        .filter(|c| c.state == "pending" || c.state == "discuss")
        .collect();
    let blocked_by = ctx
        .store
        .meta_get(&blocked_key(run.id))
        .await?
        .filter(|v| !v.is_empty() && run.changes_requested)
        .map(|v| v.split(',').map(str::to_owned).collect())
        .unwrap_or_default();
    Ok(PrView {
        run: run.id,
        ticket: run.ticket.clone(),
        pr: run.pr,
        checks: run.checks.clone(),
        approvals: run.approvals,
        approvals_needed: cfg.pr.approvals.max(1),
        changes_requested: run.changes_requested,
        blocked_by,
        pr_rounds: run.pr_rounds,
        fix_max: cfg.pr.fix_max,
        comments,
    })
}

/// `pr.ls`: one run, or every open work run that has a PR.
pub async fn ls(ctx: &SpawnCtx, p: &PrRunParams) -> Result<Vec<PrView>> {
    let runs = if p.run.is_empty() {
        ctx.store
            .list_runs(RunFilter {
                project: p.project.clone(),
                kind: Some(crate::paths::RunKind::Work),
                open_only: true,
                ..Default::default()
            })
            .await?
            .into_iter()
            .filter(|r| r.pr.is_some())
            .collect()
    } else {
        vec![work_run(ctx, p.project.as_deref(), &p.run).await?]
    };
    let mut out = Vec::new();
    for r in &runs {
        out.push(view(ctx, r).await?);
    }
    Ok(out)
}

/// The header and comment lines `pr ls` prints for one run.
pub fn ls_lines(v: &PrView) -> Vec<String> {
    let pr = v.pr.map_or_else(|| "no PR".to_owned(), |n| format!("#{n}"));
    let mut out = vec![format!(
        "{} {pr} checks {}  approvals {}/{}  changes requested: {}  pr rounds {}/{}",
        v.ticket,
        v.checks.as_deref().unwrap_or("none"),
        v.approvals,
        v.approvals_needed,
        if v.changes_requested { "yes" } else { "no" },
        v.pr_rounds,
        v.fix_max
    )];
    if !v.blocked_by.is_empty() {
        out.push(format!(
            "  blocked: changes requested by {}",
            v.blocked_by.join(", ")
        ));
    }
    for c in &v.comments {
        let first: String = c
            .body
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .chars()
            .filter(|ch| !ch.is_control())
            .take(120)
            .collect();
        out.push(format!(
            "  {} {} ({}, {}) {first}",
            c.comment_id, c.author, c.author_class, c.state
        ));
    }
    out
}

/// [`ls_lines`] with the whole text of each comment, fenced, below its line.
pub fn ls_full_lines(v: &PrView) -> Vec<String> {
    let mut lines = ls_lines(v);
    let rows = lines.split_off(lines.len() - v.comments.len());
    for (line, c) in rows.into_iter().zip(&v.comments) {
        lines.push(line);
        let body: String = c
            .body
            .replace("\r\n", "\n")
            .chars()
            .filter(|ch| !ch.is_control() || matches!(ch, '\n' | '\t'))
            .collect();
        lines.push(fence(&body));
    }
    lines
}

async fn comment_of(ctx: &SpawnCtx, run: &RunRow, ticket: &str, id: &str) -> Result<PrComment> {
    ctx.store
        .pr_comments(run.id, None)
        .await?
        .into_iter()
        .find(|c| c.comment_id == id)
        .ok_or_else(|| not_found(format!("no comment {id} on {ticket}")))
}

/// Follow one comment: a fix round (the cap applies and is reported, never bypassed).
async fn follow_one(ctx: &SpawnCtx, run: &RunRow, c: PrComment) -> Result<()> {
    match c.state.as_str() {
        "followed" => return Err(Error::Other("already followed".into())),
        "ignored" => {
            return Err(Error::Other(format!(
                "comment {} is ignored by policy",
                c.comment_id
            )));
        }
        _ => {}
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let fresh = ctx.store.get_run(run.id).await?;
    if matches!(fresh.state, RunState::Closing | RunState::Closed) {
        return Err(Error::Other(format!("{} is closed", fresh.ticket)));
    }
    // the worktree is somebody else's for now: nothing is sent there or recorded
    if let Some(at) = checks::elsewhere(ctx, &fresh).await {
        return Err(Error::Other(format!(
            "the worktree {at}: put it back on the branch of {} and follow again",
            fresh.ticket
        )));
    }
    // nothing is recorded for a host that cannot take it: the owner asks again
    if fresh.state == RunState::Review
        && let Some(e) = checks::host_away(ctx, &fresh).await
    {
        return Err(e);
    }
    let flight = load_flight(ctx, run.id).await?;
    let in_flight = flight
        .as_ref()
        .is_some_and(|f| f.ids.contains(&c.comment_id));
    if !in_flight && fresh.pr_rounds >= cfg.pr.fix_max {
        return Err(Error::Other(format!(
            "fix cap reached ({}/{} rounds): raise pr.fix_max or dismiss the comment",
            fresh.pr_rounds, cfg.pr.fix_max
        )));
    }
    // nothing joins a round that is on its way to the worker
    if !in_flight
        && let Some(f) = &flight
        && in_call(ctx, &fresh, f).await
    {
        return Err(Error::Other(
            "a message to the worker is on its way, follow the comment again in a moment".into(),
        ));
    }
    // only a pending comment can be in flight: a followed `discuss` one is pending until delivered
    if c.state == "discuss" {
        let now = ctx.clock.now().as_second();
        ctx.store
            .pr_comment_set(run.id, &c.comment_id, "pending", now)
            .await?;
    }
    // the owner asks again: what the host did not take is said once more
    if let Some(mut f) = flight
        && f.refused
    {
        f.refused = false;
        store_flight(ctx, run.id, &f).await?;
    }
    fix_round(ctx, &fresh, std::slice::from_ref(&c), &cfg).await
}

async fn dismiss_one(ctx: &SpawnCtx, run: &RunRow, c: &PrComment) -> Result<()> {
    if c.state == "followed" {
        return Err(Error::Other("already followed".into()));
    }
    let now = ctx.clock.now().as_second();
    ctx.store
        .pr_comment_set(run.id, &c.comment_id, "dismissed", now)
        .await?;
    unnote(ctx, run, &c.comment_id).await
}

/// A dismissed comment leaves the round in flight of a placed run, or of one that has a note,
/// and that note: the text does not reach the worker, unless a call already on its way has it.
async fn unnote(ctx: &SpawnCtx, run: &RunRow, id: &str) -> Result<()> {
    // the stored one: `load_flight` hides a round whose comments are all handled
    let Some(mut f) = stored_flight(ctx, run.id).await? else {
        return Ok(());
    };
    if run.host.is_none() && f.note.is_none() || !f.ids.iter().any(|i| i == id) {
        return Ok(());
    }
    f.ids.retain(|i| i != id);
    if f.ids.is_empty() {
        drop_note(ctx, run, &mut f).await?;
        return ctx.store.meta_delete(&flight_key(run.id)).await;
    }
    let text = write_feedback(ctx, run, &f).await?;
    {
        let lock = ctx.run_locks.lock_for(run.id);
        let _g = lock.lock().await;
        edit_note(run, &mut f, Some(&ops::entry(ctx, &text)))?;
    }
    store_flight(ctx, run.id, &f).await
}

/// The open `pr_comment` item of a run, if any.
async fn open_item(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<ReviewItem>> {
    Ok(ctx
        .store
        .list_review_items(ReviewFilter {
            project: Some(run.project.clone()),
            states: vec![ItemState::Pending],
            ..Default::default()
        })
        .await?
        .into_iter()
        .find(|i| i.run_id == Some(run.id) && i.reason == Reason::PrComment.as_str()))
}

/// After a comment was handled: finish the run's `pr_comment` item when no pending or
/// discuss comment remains, otherwise refresh its text to the next comment.
async fn settle_item(ctx: &SpawnCtx, run: &RunRow, how: &str) -> Result<Option<ReviewItem>> {
    let Some(item) = open_item(ctx, run).await? else {
        return Ok(None);
    };
    let left = ctx.store.pr_comments(run.id, None).await?;
    // a comment on its way to the worker was already answered
    let in_flight = load_flight(ctx, run.id)
        .await?
        .map(|f| f.ids)
        .unwrap_or_default();
    // discuss comments never filed an item: only pending ones keep it open
    let next = left
        .iter()
        .find(|c| c.state == "pending" && !in_flight.contains(&c.comment_id));
    let upd = match next {
        None => ReviewUpdate {
            state: Some(ItemState::Reviewed),
            review_note: Some(how.to_owned()),
            ..Default::default()
        },
        Some(c) => ReviewUpdate {
            note: Some(crate::redact::redact(&format!(
                "{}\nLink: {}",
                quoted(&run.ticket, &c.author, run.pr.unwrap_or(0), &c.body),
                c.url.as_deref().unwrap_or("no link")
            ))),
            ..Default::default()
        },
    };
    let item = ctx.store.update_review_item(item.id, upd).await?;
    if let Some(c) = next {
        record_item(ctx, item.id, c).await?;
    }
    reviewq::changed(&ctx.hub, &run.project).await;
    Ok(Some(item))
}

/// `pr.follow`.
pub async fn follow(ctx: &SpawnCtx, p: &PrCommentParams) -> Result<()> {
    let run = work_run(ctx, p.project.as_deref(), &p.run).await?;
    let _g = pr_lock(run.id).await;
    let run = work_run(ctx, p.project.as_deref(), &p.run).await?;
    let c = comment_of(ctx, &run, &p.run, &p.comment_id).await?;
    follow_one(ctx, &run, c).await?;
    settle_item(ctx, &run, "followed").await?;
    Ok(())
}

/// `pr.dismiss`.
pub async fn dismiss(ctx: &SpawnCtx, p: &PrCommentParams) -> Result<()> {
    let run = work_run(ctx, p.project.as_deref(), &p.run).await?;
    let _g = pr_lock(run.id).await;
    let run = work_run(ctx, p.project.as_deref(), &p.run).await?;
    let c = comment_of(ctx, &run, &p.run, &p.comment_id).await?;
    dismiss_one(ctx, &run, &c).await?;
    settle_item(ctx, &run, "dismissed").await?;
    Ok(())
}

/// `review yes|no|done` on a `pr_comment` item. One item can stand for several pending
/// comments (the queue dedups per run and reason): act on the pending comment whose link is
/// the item's, else the oldest pending one. The item is done only when none are left.
pub async fn decide_item(ctx: &SpawnCtx, item: &ReviewItem, follow: bool) -> Result<ReviewItem> {
    let Some(run_id) = item.run_id else {
        return Err(Error::Other("the item has no run".into()));
    };
    let _g = pr_lock(run_id).await;
    // state is read under the lock: a second `yes` finds the item already settled
    let current = ctx
        .store
        .list_review_items(ReviewFilter {
            project: Some(item.project.clone()),
            ..Default::default()
        })
        .await?
        .into_iter()
        .find(|i| i.id == item.id);
    if current.is_none_or(|i| i.state != ItemState::Pending) {
        return Err(Error::Other("item already resolved".into()));
    }
    let run = ctx.store.get_run(run_id).await?;
    // a closed run cannot take a fix round, but its item must still be dismissable
    if follow && matches!(run.state, RunState::Closed | RunState::Closing) {
        return Err(Error::Other(format!("{} is closed", run.ticket)));
    }
    let all = ctx.store.pr_comments(run.id, None).await?;
    let pending: Vec<&PrComment> = all.iter().filter(|c| c.state == "pending").collect();
    let recorded = ctx
        .store
        .meta_get(&item_key(item.id))
        .await?
        .and_then(|v| serde_json::from_str::<ItemComment>(&v).ok());
    let picked = match &recorded {
        // the comment the item shows, by id: if it was handled elsewhere, only settle
        Some(r) => pending.iter().find(|c| c.comment_id == r.id),
        None => pending
            .iter()
            .find(|c| !item.url.is_empty() && c.url.as_deref() == Some(item.url.as_str()))
            .or_else(|| pending.first()),
    }
    .map(|c| (*c).clone());
    if follow
        && let (Some(r), Some(c)) = (&recorded, &picked)
        && r.body != c.body
    {
        return Err(Error::Other(
            "comment changed since review item, run fleet pr ls".into(),
        ));
    }
    let how = if follow { "followed" } else { "dismissed" };
    if let Some(c) = picked {
        if follow {
            follow_one(ctx, &run, c).await?;
        } else {
            dismiss_one(ctx, &run, &c).await?;
        }
    }
    if let Some(i) = settle_item(ctx, &run, how).await? {
        return Ok(i);
    }
    // nothing open to settle (delivery already closed it): hand back the stored row
    Ok(ctx
        .store
        .list_review_items(ReviewFilter {
            project: Some(item.project.clone()),
            ..Default::default()
        })
        .await?
        .into_iter()
        .find(|i| i.id == item.id)
        .unwrap_or_else(|| item.clone()))
}
