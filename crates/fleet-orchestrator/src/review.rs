//! Review flow: when a work run enters `review`, queue a reviewer run on the same worktree;
//! when the reviewer finishes, book it and tell the manager (`REVIEW_DONE`). The daemon never
//! closes the work run for a verdict: the manager decides, except after a merge it made itself
//! on a pass verdict (task 20).

use std::path::{Path, PathBuf};

use crate::config::{Config, ExecLevel, HostRole};
use crate::events::{EventKind, raise_needs_owner};
use crate::link::wire::LaunchRef;
use crate::ops::{self, OwedStop};
use crate::paths::RunKind;
use crate::protocol::{SetParams, WorktreeReq};
use crate::spawn::{SpawnCtx, SpawnFile, enqueue_run};
use crate::state::{Cause, RunState, WorkerState};
use crate::store::{LaunchRow, NewRun, Outcome, RunGate, RunId, RunRow, Store, Verdict};
use crate::{Error, Result};

const TEMPLATE: &str = include_str!("../templates/review-brief.md");

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// Fill `{name}` placeholders in one pass, so text inside a value is never expanded again.
pub(crate) fn render(tpl: &str, vars: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(tpl.len());
    let mut rest = tpl;
    'scan: while let Some(i) = rest.find('{') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        for (k, v) in vars {
            if let Some(after) = rest
                .strip_prefix('{')
                .and_then(|r| r.strip_prefix(*k))
                .and_then(|r| r.strip_prefix('}'))
            {
                out.push_str(v);
                rest = after;
                continue 'scan;
            }
        }
        out.push('{');
        rest = &rest[1..];
    }
    out.push_str(rest);
    out
}

async fn head_sha(cwd: &str) -> Result<String> {
    let cwd = PathBuf::from(cwd);
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(&cwd)
        .args(["rev-parse", "HEAD"])
        .output()
        .await
        .map_err(|e| err(format!("git rev-parse in {}: {e}", cwd.display())))?;
    if !out.status.success() {
        return Err(err(format!(
            "git rev-parse HEAD in {}: {}",
            cwd.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Outcome of the verdict carry over check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Carry {
    /// The pass verdict moved to HEAD; this many lines changed.
    Done(u32),
    /// Small fix, but HEAD is not pushed yet: wait for the PR head to reach HEAD.
    Wait,
    /// Not eligible: queue the reviewer.
    No,
}

fn pending_key(id: RunId) -> String {
    format!("ci_fix_pending:{id}")
}

fn wait_key(id: RunId) -> String {
    format!("ci_carry_wait:{id}")
}

/// A CI fix round started for this run: its next return to `review` may carry the verdict over.
pub async fn mark_ci_fix(ctx: &SpawnCtx, run: RunId) -> Result<()> {
    ctx.store.meta_set(&pending_key(run), "1").await
}

/// The run waits for its CI fix to be pushed before the verdict carries over.
pub async fn carry_waiting(ctx: &SpawnCtx, run: RunId) -> bool {
    ctx.store
        .meta_get(&wait_key(run))
        .await
        .ok()
        .flatten()
        .is_some_and(|v| !v.is_empty())
}

async fn git_out(cwd: &str, args: &[&str]) -> Option<String> {
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .await
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Insertions plus deletions of `git diff --shortstat <old> HEAD`.
async fn changed_lines(cwd: &str, old: &str) -> Option<u32> {
    let out = git_out(cwd, &["diff", "--shortstat", old, "HEAD"]).await?;
    let mut total = 0u32;
    for part in out.split(',') {
        let part = part.trim();
        if (part.contains("insertion") || part.contains("deletion"))
            && let Some(n) = part
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u32>().ok())
        {
            total += n;
        }
    }
    Some(total)
}

/// Verdict carry over: after a `CI_FIX` round a small change keeps the earlier `pass`.
/// `pushed` is `None` to check `refs/remotes/origin/<branch>` against HEAD, or the caller's
/// answer (the tick compares the PR head with HEAD).
pub async fn try_carry_over(
    ctx: &SpawnCtx,
    cfg: &Config,
    work: &RunRow,
    pushed: Option<bool>,
) -> Result<Carry> {
    // a placed run's diff is on its host: it is always reviewed again
    if work.host.is_some() {
        return Ok(Carry::No);
    }
    let pending = ctx.store.meta_get(&pending_key(work.id)).await?;
    if pending.is_none_or(|v| v.is_empty()) {
        return Ok(Carry::No);
    }
    let passed = work.verdict.as_deref().and_then(Verdict::parse) == Some(Verdict::Pass);
    let (Some(old), Some(cwd), true) = (work.review_sha.as_deref(), work.cwd.as_deref(), passed)
    else {
        return Ok(Carry::No);
    };
    // a detached HEAD (a stopped rebase) is not the commit to review: ask again later
    if git_out(cwd, &["symbolic-ref", "-q", "HEAD"])
        .await
        .is_none()
    {
        return Ok(Carry::Wait);
    }
    let Some(n) = changed_lines(cwd, old).await else {
        return Ok(Carry::No);
    };
    if n > cfg.checks.rereview_lines {
        return Ok(Carry::No);
    }
    let head = head_sha(cwd).await?;
    let pushed = match pushed {
        Some(p) => p,
        None => match git_out(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).await {
            Some(b) => {
                git_out(cwd, &["rev-parse", &format!("refs/remotes/origin/{b}")]).await
                    == Some(head.clone())
            }
            None => false,
        },
    };
    if !pushed {
        return Ok(Carry::Wait);
    }
    ctx.store.set_review_sha(work.id, Some(&head)).await?;
    ctx.store.meta_set(&pending_key(work.id), "").await?;
    ctx.store.meta_set(&wait_key(work.id), "").await?;
    ctx.hub
        .emit(EventKind::ReviewDone.new_event(
            Some(&work.project),
            Some(work.id),
            Some(&work.ticket),
            &format!("pass carried over ({n} lines)"),
        ))
        .await?;
    Ok(Carry::Done(n))
}

/// Where the reviewer of a placed pair gets the work run's code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReviewSource {
    /// The work run's worktree on the hub.
    Cwd(String),
    /// The work run's worktree on the same worker host.
    Reuse(RunId),
    /// A new worktree from the branch of the pull request.
    Worktree(WorktreeReq),
}

pub(crate) async fn source(ctx: &SpawnCtx, run: &RunRow) -> Result<ReviewSource> {
    let ticket = &run.ticket;
    let gone = || err(format!("{ticket}: the work run of this review is gone"));
    let parent = match run.parent_run {
        Some(id) => ctx.store.get_run(id).await.map_err(|e| match e {
            Error::NotFound(_) => gone(),
            e => e,
        })?,
        None => return Err(gone()),
    };
    match (parent.host.as_deref(), run.host.as_deref()) {
        (None, None) => {
            return parent
                .cwd
                .map(ReviewSource::Cwd)
                .ok_or_else(|| err(format!("{ticket}: the work run has no worktree")));
        }
        (Some(a), Some(b)) if a == b => return Ok(ReviewSource::Reuse(parent.id)),
        _ => {}
    }
    let branch = match (&parent.host, &parent.cwd) {
        (Some(_), _) => crate::placed::row(&*ctx.store, &parent)
            .await?
            .and_then(|p| p.branch),
        (None, Some(cwd)) => git_out(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).await,
        (None, None) => None,
    };
    let unknown = || {
        err(format!(
            "{ticket}: the branch of its pull request is not known yet"
        ))
    };
    let base = branch
        .filter(|b| !matches!(b.as_str(), "" | "HEAD" | "main" | "master"))
        .ok_or_else(unknown)?;
    let sha: String = run
        .review_sha
        .as_deref()
        .ok_or_else(|| err(format!("{ticket}: the review has no commit")))?
        .chars()
        .take(8)
        .collect();
    Ok(ReviewSource::Worktree(WorktreeReq {
        branch: format!("review/{ticket}-{sha}"),
        base: Some(base),
    }))
}

/// The branch of the hub worktree of a work run: the one it was made for.
fn own_branch(work: &RunRow) -> Option<String> {
    let text = std::fs::read_to_string(Path::new(&work.run_dir).join("spawn.json")).ok()?;
    let file: SpawnFile = serde_json::from_str(&text).ok()?;
    file.worktree.map(|w| w.branch)
}

/// The branch checked out in the run's hub worktree, `Some(None)` for a detached HEAD.
fn head_branch(work: &RunRow) -> Option<Option<String>> {
    let cwd = work.cwd.as_deref().filter(|_| work.host.is_none())?;
    let out = std::process::Command::new("git")
        .args(["-C", cwd, "symbolic-ref", "--short", "-q", "HEAD"])
        .output()
        .ok()?;
    match out.status.code() {
        Some(0) => Some(Some(
            String::from_utf8_lossy(&out.stdout).trim().to_string(),
        )),
        Some(1) => Some(None),
        _ => None,
    }
}

/// Whether the work run's worktree is stopped in a rebase of the run's own branch.
pub(crate) fn stopped_rebase(work: &RunRow) -> bool {
    let (Some(None), Some(cwd)) = (head_branch(work), work.cwd.as_deref()) else {
        return false;
    };
    let own = own_branch(work);
    crate::worktree::rebasing(Path::new(cwd)).is_some_and(|b| own.is_none_or(|o| o == b))
}

/// Whether the worktree is back on the run's branch.
fn on_own_branch(work: &RunRow) -> bool {
    let own = own_branch(work);
    head_branch(work)
        .flatten()
        .is_some_and(|b| own.is_none_or(|o| o == b))
}

/// A worker host's refusal to open a reviewer in a stopped rebase, as the end of its error.
pub(crate) const REBASING: &str = "the worktree is stopped in a rebase of its branch";
/// After [`REBASING`] or [`MOVED`]'s head when the run's reviewer on the host is still alive: the
/// hub leaves the run with it, and does not make it wait.
pub(crate) const STILL_RUNS: &str = "; its worker still runs";
/// The same after the rebase, for a review of another commit: followed by the worktree's head.
pub(crate) const MOVED: &str = "the worktree is now at ";

/// Meta key on a worker host: the hub may hold a commit of a half done rebase of this work run.
pub(crate) fn rebase_seen_key(local_run: RunId) -> String {
    format!("rebase_seen:{local_run}")
}

/// Meta key on the hub: a reviewer waits for a rebase on its host, `<asks>:<not before>`.
pub(crate) fn rebase_retry_key(review_run: RunId) -> String {
    format!("rebase_retry:{review_run}")
}

/// On a worker host, before a reviewer is opened in the worktree of `work`: refused while a
/// rebase of the run's branch is stopped there, and once after it when `sha` is not the head.
pub(crate) async fn check_reuse(store: &dyn Store, work: &RunRow, sha: Option<&str>) -> Result<()> {
    let key = rebase_seen_key(work.id);
    if stopped_rebase(work) {
        store.meta_set(&key, "1").await?;
        return Err(Error::Other(REBASING.into()));
    }
    let seen = store.meta_get(&key).await?.is_some_and(|v| !v.is_empty());
    if let Some(cwd) = work.cwd.as_deref().filter(|_| seen && on_own_branch(work)) {
        let head = head_sha(cwd).await?;
        if sha != Some(head.as_str()) {
            return Err(Error::Other(format!("{MOVED}{head}")));
        }
        store.meta_delete(&key).await?;
    }
    Ok(())
}

/// The host of a placed reviewer's worktree while it waits for a rebase there.
pub(crate) struct RebaseWait {
    pub host: String,
    /// Unix seconds: the host is not asked before.
    pub not_before: i64,
}

pub(crate) async fn rebase_wait(store: &dyn Store, run: &RunRow) -> Result<Option<RebaseWait>> {
    let (RunKind::Review, Some(parent)) = (run.kind, run.parent_run) else {
        return Ok(None);
    };
    let Some(v) = store.meta_get(&rebase_retry_key(run.id)).await? else {
        return Ok(None);
    };
    let Some((_, not_before)) = crate::ops::parse_relaunch_retry(&v) else {
        return Ok(None);
    };
    let host = store.get_run(parent).await?.host;
    Ok(host.map(|host| RebaseWait { host, not_before }))
}

pub(crate) fn rebase_reason(host: &str) -> String {
    format!("waiting: the worktree on {host} is stopped in a rebase")
}

/// What a host said when it refused a reviewer because of a rebase in the worktree it reads.
pub(crate) enum RebaseRefusal {
    Stopped,
    /// The rebase is over, on another head than the review names.
    Moved(String),
}

pub(crate) fn rebase_refusal(why: &str) -> Option<RebaseRefusal> {
    if why.ends_with(REBASING) {
        return Some(RebaseRefusal::Stopped);
    }
    let (_, head) = why.rsplit_once(MOVED)?;
    crate::link::apply::is_sha(head).then(|| RebaseRefusal::Moved(head.to_string()))
}

/// Book a refusal of a placed reviewer before it goes back to the queue. A stopped rebase is
/// asked about again after 1, 2, 4, then every 5 minutes, and the owner hears of it once; a
/// moved head is taken into the review and sent at the next pass. Returns why the run waits.
pub(crate) async fn wait_for_rebase(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    refusal: RebaseRefusal,
) -> Result<String> {
    let parent = run
        .parent_run
        .ok_or_else(|| err(format!("{}: the review has no work run", run.ticket)))?;
    let work = ctx.store.get_run(parent).await?;
    let key = rebase_retry_key(run.id);
    let asked = ctx
        .store
        .meta_get(&key)
        .await?
        .and_then(|v| crate::ops::parse_relaunch_retry(&v))
        .map_or(0, |(n, _)| n);
    let now = ctx.clock.now().as_second();
    let (asked, not_before) = match refusal {
        RebaseRefusal::Moved(head) => {
            ctx.store.meta_set(&rebase_head_key(run.id), &head).await?;
            (asked, now)
        }
        RebaseRefusal::Stopped => {
            let delay = (60_i64 << asked.min(3)).min(300);
            (asked.saturating_add(1), now + delay)
        }
    };
    // told before the count is saved: a crash between the two tells again
    if asked == 1 && not_before > now {
        let text = format!(
            "{} is in review but its worktree on {host} has a stopped rebase: the review waits \
             for it to end",
            work.ticket
        );
        let notifier = ctx.notifier.as_ref();
        raise_needs_owner(&ctx.hub, notifier, &work, crate::checks::ELSEWHERE, &text).await?;
    }
    ctx.store
        .meta_set(&key, &format!("{asked}:{not_before}"))
        .await?;
    Ok(rebase_reason(host))
}

/// The record of a launch whose reviewer may have read one of several commits.
const UNKNOWN_COMMIT: &str = "?";

/// The commit the brief of one launch of a placed reviewer names: empty when it names none,
/// `UNKNOWN_COMMIT` when the hub cannot know it. A launch without a record is unknown too.
fn launch_commit_key(launch: &str) -> String {
    format!("launch_sha:{launch}")
}

async fn launch_commit(store: &dyn Store, launch: &str) -> Result<Option<String>> {
    let v = store.meta_get(&launch_commit_key(launch)).await?;
    Ok(v.filter(|v| v != UNKNOWN_COMMIT))
}

/// Keep the commit sent with `launch`, before it is sent. One launch sent with two commits
/// reads an unknown one: the host may have either.
pub(crate) async fn name_launch(store: &dyn Store, launch: &str, sha: Option<&str>) -> Result<()> {
    let key = launch_commit_key(launch);
    let sha = sha.unwrap_or_default();
    let v = match store.meta_get(&key).await? {
        Some(old) if old != sha => UNKNOWN_COMMIT,
        _ => sha,
    };
    store.meta_set(&key, v).await
}

/// The host opened `launch` by itself in place of `replaces`, with the brief it last stored:
/// that of `replaces` or of a launch sent since. Known only when all of these name one commit.
pub(crate) async fn name_adopted(
    store: &dyn Store,
    launches: &[LaunchRow],
    replaces: &LaunchRow,
    launch: &str,
) -> Result<()> {
    let mut named = launch_commit(store, &replaces.id).await?;
    for l in launches.iter().filter(|l| l.n >= replaces.n) {
        if launch_commit(store, &l.id).await? != named {
            named = None;
        }
    }
    let named = named.as_deref().unwrap_or(UNKNOWN_COMMIT);
    name_launch(store, launch, Some(named)).await
}

/// The launch the host opened by itself is the run's reviewer. A moved head it read is taken
/// into the review.
pub(crate) async fn adopted(ctx: &SpawnCtx, run: &RunRow, launch: &str) -> Result<()> {
    let pending = ctx.store.meta_get(&rebase_head_key(run.id)).await?;
    if pending.is_some() && pending != launch_commit(&*ctx.store, launch).await? {
        return Ok(());
    }
    rebase_over(ctx, run).await
}

/// The commit a verdict of `review` is about: the one the brief of its current launch names.
/// `None` when a host's reviewer gave it and the hub cannot know which commit that one read.
async fn verdict_commit(store: &dyn Store, review: &RunRow) -> Result<Option<Option<String>>> {
    let launches = store.list_launches(review.id).await?;
    match crate::link::apply::current_launch(&launches).filter(|l| !l.on_hub()) {
        Some(l) => Ok(launch_commit(store, &l.id)
            .await?
            .map(|sha| Some(sha).filter(|s| !s.is_empty()))),
        None => Ok(Some(review.review_sha.clone())),
    }
}

/// The head the next launch of a waiting review reads. The row and the brief keep the old one
/// until that launch opened: the old launch can still report until then.
fn rebase_head_key(review: RunId) -> String {
    format!("rebase_head:{review}")
}

/// The commit and the brief the next launch of `review` gets.
pub(crate) async fn next_review(
    store: &dyn Store,
    review: &RunRow,
    brief: String,
) -> Result<(Option<String>, String)> {
    let Some(head) = store.meta_get(&rebase_head_key(review.id)).await? else {
        return Ok((review.review_sha.clone(), brief));
    };
    let brief = match review.review_sha.as_deref().filter(|s| !s.is_empty()) {
        Some(old) => brief.replace(old, &head),
        None => brief,
    };
    Ok((Some(head), brief))
}

/// The same for the work run's placed row. Takes that run's lock: the caller holds none.
pub(crate) async fn take_work_head(
    ctx: &SpawnCtx,
    work: RunId,
    host: &str,
    head: &str,
) -> Result<()> {
    let lock = ctx.run_locks.lock_for(work);
    let _guard = lock.lock().await;
    let work = ctx.store.get_run(work).await?;
    // moved since the refusal: the row is another host's
    if work.host.as_deref() != Some(host) {
        return Ok(());
    }
    let Some(mut row) = crate::placed::row(&*ctx.store, &work).await? else {
        return Ok(());
    };
    row.host = host.to_string();
    row.head_sha = Some(head.to_string());
    row.updated_at = ctx.clock.now().as_second();
    ctx.store.upsert_placed(&row).await
}

/// The reviewer opened: its wait is over, and a later rebase is told again.
pub(crate) async fn rebase_over(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let (RunKind::Review, Some(parent)) = (run.kind, run.parent_run) else {
        return Ok(());
    };
    // the new launch opened: the review now names the head it reads
    let head_key = rebase_head_key(run.id);
    if ctx.store.meta_get(&head_key).await?.is_some() {
        let path = Path::new(&run.run_dir).join("brief.md");
        let (head, brief) = next_review(&*ctx.store, run, read(&path)).await?;
        crate::worker::atomic_write(&path, brief.as_bytes())?;
        ctx.store.set_review_sha(run.id, head.as_deref()).await?;
        ctx.store.meta_delete(&head_key).await?;
    }
    let key = rebase_retry_key(run.id);
    if ctx.store.meta_get(&key).await?.is_none() {
        return Ok(());
    }
    ctx.store
        .clear_notified(parent, crate::checks::ELSEWHERE)
        .await?;
    ctx.store.meta_delete(&key).await
}

/// The owner hears of a review that waits for a rebase: once, until the branch is back.
async fn tell_waiting(ctx: &SpawnCtx, work: &RunRow) -> Result<()> {
    let text = format!(
        "{} is in review but its worktree has a stopped rebase: the review waits for it to end",
        work.ticket
    );
    crate::checks::tell_detour(ctx, work, &text).await
}

/// Queue the reviewer that waited for a rebase to end. A carry over that waits is finished by
/// the PR poll instead.
pub(crate) async fn resume_deferred(ctx: &SpawnCtx, cfg: &Config, work: &RunRow) -> Result<()> {
    if work.state != RunState::Review || !carry_waiting(ctx, work.id).await {
        return Ok(());
    }
    let pending = ctx.store.meta_get(&pending_key(work.id)).await?;
    if pending.is_some_and(|v| !v.is_empty()) || !on_own_branch(work) {
        return Ok(());
    }
    ctx.store
        .clear_notified(work.id, crate::checks::ELSEWHERE)
        .await?;
    queue_or_tell(ctx, cfg, work).await
}

/// [`on_worker_review`]; a reviewer that cannot be queued is the owner's to sort out.
async fn queue_or_tell(ctx: &SpawnCtx, cfg: &Config, run: &RunRow) -> Result<()> {
    if let Err(e) = on_worker_review(ctx, cfg, run.id).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "could not queue the reviewer");
        raise_needs_owner(
            &ctx.hub,
            ctx.notifier.as_ref(),
            run,
            "review",
            &format!("no reviewer queued: {e}"),
        )
        .await?;
    }
    Ok(())
}

/// A work run entered `review`: queue a reviewer run unless `review.auto` is off or a review
/// run of the ticket is still open. Returns the new review run.
pub async fn on_worker_review(
    ctx: &SpawnCtx,
    cfg: &Config,
    work_run: RunId,
) -> Result<Option<RunId>> {
    if !cfg.review.auto {
        return Ok(None);
    }
    let work = ctx.store.get_run(work_run).await?;
    if work.kind != RunKind::Work || work.state != RunState::Review {
        return Ok(None);
    }
    match try_carry_over(ctx, cfg, &work, None).await? {
        Carry::Done(_) => return Ok(None),
        Carry::Wait => {
            ctx.store.meta_set(&wait_key(work.id), "1").await?;
            if stopped_rebase(&work) {
                tell_waiting(ctx, &work).await?;
            }
            return Ok(None);
        }
        // the reviewer reads the worktree: not while a rebase of the run's branch is stopped
        // there (any other detached HEAD is reviewed as it is)
        Carry::No if stopped_rebase(&work) => {
            ctx.store.meta_set(&pending_key(work.id), "").await?;
            ctx.store.meta_set(&wait_key(work.id), "1").await?;
            tell_waiting(ctx, &work).await?;
            return Ok(None);
        }
        Carry::No => {
            ctx.store.meta_set(&pending_key(work.id), "").await?;
            ctx.store.meta_set(&wait_key(work.id), "").await?;
        }
    }
    let prev = ctx
        .store
        .find_run(&work.project, &work.ticket, RunKind::Review)
        .await?;
    let prev = match prev {
        Some(r) if r.state == RunState::Failed => {
            // a failed reviewer holds no slot: close it so a fresh one can be queued
            let stops = owe_stops(ctx, &r, Verdict::Abandoned).await?;
            let closed = close_failed(ctx, &r).await;
            let r = closed_or_undo(ctx, &stops, closed).await?;
            let note = Some("abandoned");
            let closed = book_launches(ctx, r.clone(), Verdict::Abandoned, note, stops).await;
            send_stops(ctx, closed);
            Some(r)
        }
        other => other,
    };
    if prev.as_ref().is_some_and(|r| r.state != RunState::Closed) {
        return Ok(None);
    }
    let (cwd, sha) = match work.host.as_deref() {
        Some(host) => {
            let head = crate::placed::row(&*ctx.store, &work)
                .await?
                .and_then(|p| p.head_sha)
                .ok_or_else(|| {
                    err(format!(
                        "{}: the head of its branch on {host} is not known yet",
                        work.ticket
                    ))
                })?;
            (None, head)
        }
        None => {
            let cwd = work
                .cwd
                .clone()
                .ok_or_else(|| err(format!("{} has no worktree to review", work.ticket)))?;
            let head = head_sha(&cwd).await?;
            (Some(cwd), head)
        }
    };
    let attempt = prev.map_or(1, |r| r.attempt + 1);
    let work_dir = PathBuf::from(&work.run_dir);
    let sf_work: Option<SpawnFile> = std::fs::read_to_string(work_dir.join("spawn.json"))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok());
    let title = sf_work
        .as_ref()
        .map(|s| s.title.clone())
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| work.ticket.clone());
    // the session comes from the work run: none when that is on a host
    let session_unresolved =
        work.host.is_some() || sf_work.as_ref().is_some_and(|s| s.session_unresolved);
    let project_root = sf_work.map(|s| s.project_root).unwrap_or_default();

    let verdict_cmd = "$FLEET_BIN set done --verdict pass|fail \"<one line>\"";
    let brief = render(
        cfg.templates
            .0
            .get("review_brief")
            .map(String::as_str)
            .unwrap_or(TEMPLATE),
        &[
            ("ticket", &work.ticket),
            ("sha", &sha),
            ("brief", &read(&work_dir.join("brief.md"))),
            ("report", &read(&work_dir.join("report.md"))),
            ("verdict_cmd", verdict_cmd),
        ],
    );
    let mut exec = cfg.exec.level.tighten(cfg.review.exec)?;
    // the reviewer never has a wider guard than the work run: its secrets and block list are
    // the work run's, and its exec is tightened to the work run's
    let Some(work_guard) = crate::guard::read_spec(&work_dir) else {
        return Err(Error::Other(
            "run has no guard file; close and respawn the work run".into(),
        ));
    };
    if let Ok(l) = exec.tighten(work.exec) {
        exec = l;
    }
    let run_dir = ctx
        .paths
        .run_dir(&work.project, &work.ticket, RunKind::Review, attempt);
    let exec_host = (exec == ExecLevel::Remote)
        .then(|| work.exec_host.clone().or_else(|| cfg.exec.host.clone()))
        .flatten();
    let mut spec = crate::spawn::guard_spec(cfg, exec, exec_host.clone());
    spec.secrets_allow = work_guard.secrets_allow;
    for b in work_guard.block {
        if !spec.block.contains(&b) {
            spec.block.push(b);
        }
    }
    let sf = SpawnFile {
        title: format!("review: {title}"),
        goal: Some(format!(
            "{rd}/report.md holds your review and {rd}/status line 1 is done with a pass or fail verdict",
            rd = run_dir.display()
        )),
        project_root,
        worktree: None,
        session_unresolved,
    };
    let requires = match &cwd {
        Some(cwd) => unpushed_gate(cfg, cwd, &sha).await,
        None => Vec::new(),
    };
    let rex_session = work.rex_session.clone().filter(|_| work.host.is_none());
    let new = NewRun {
        requires,
        project: work.project.clone(),
        ticket: work.ticket.clone(),
        kind: RunKind::Review,
        parent_run: Some(work.id),
        exec,
        exec_host,
        runtime: Some(cfg.review.runtime.clone()),
        persona: Some(cfg.review.persona.clone()),
        model: Some(cfg.review.model.clone()),
        effort: None,
        cwd: cwd.map(PathBuf::from),
        rex_session,
        run_dir,
        priority: 0,
        review_sha: Some(sha),
        rounds: None,
        oc_session: None,
    };
    let run = enqueue_run(ctx, new, None, None, &brief, &spec, &sf).await?;
    Ok(Some(run.id))
}

/// A commit no worker host can fetch is reviewed on the hub.
async fn unpushed_gate(cfg: &Config, cwd: &str, sha: &str) -> Vec<RunGate> {
    if !cfg.hosts.iter().any(|h| h.role == HostRole::Worker) {
        return Vec::new();
    }
    let origin = match git_out(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).await {
        Some(b) => git_out(cwd, &["rev-parse", &format!("refs/remotes/origin/{b}")]).await,
        None => None,
    };
    if origin.as_deref() == Some(sha) {
        return Vec::new();
    }
    let hub = cfg.machine.name.as_deref().unwrap_or("local");
    match crate::placement::narrow_to(cfg, hub) {
        Ok(requires) => vec![RunGate {
            source: "review".into(),
            requires,
        }],
        Err(_) => Vec::new(),
    }
}

/// Close a `failed` review run (`failed -> closing -> closed`, both `Close`).
async fn close_failed(ctx: &SpawnCtx, run: &RunRow) -> Result<RunRow> {
    // One transaction: a crash between the two writes must not leave the run `closing`.
    ctx.store
        .transition_chain(
            run.id,
            &[
                (RunState::Closing, Cause::Close),
                (RunState::Closed, Cause::Close),
            ],
            None,
        )
        .await
}

/// The stops of a reviewer that is being closed.
struct Stops {
    /// Launches of the run a stop was owed for before this close.
    before: Vec<String>,
    /// The stops of the open launches, and whether each is on record.
    open: Vec<(OwedStop, bool)>,
}

/// What a closed reviewer leaves to do on its hosts.
struct Closed {
    run: RunRow,
    /// The launches this close booked.
    booked: Vec<String>,
    /// The stops to send, newest launch first.
    stops: Vec<OwedStop>,
    /// Those of `stops` that are not on record: nothing else ever sends them.
    unrecorded: Vec<String>,
}

/// Owe the stop of an open launch on a worker host, unless this close did so already. One that
/// cannot be recorded is still sent, but does not outlive this process.
async fn owe(ctx: &SpawnCtx, run: &RunRow, l: &LaunchRow, verdict: Verdict, stops: &mut Stops) {
    let Some(host) = l.host.as_deref().filter(|_| l.ended_at.is_none()) else {
        return;
    };
    if stops.open.iter().any(|(o, _)| o.launch == l.id) {
        return;
    }
    let at = LaunchRef {
        run: run.id,
        launch_id: l.id.clone(),
        launch_n: l.n,
    };
    let owed = OwedStop::new(host, &at, verdict);
    let recorded = ops::owe_stop(ctx, &owed).await.inspect_err(|e| {
        tracing::warn!(error = %e, run = run.id, "could not record the reviewer's stop");
    });
    stops.open.push((owed, recorded.is_ok()));
}

/// Owe the stop of every open launch of the run on a worker host. Called before the run is
/// closed, as `ops::close` does: once it is closed, nothing else knows of a worker on a host.
async fn owe_stops(ctx: &SpawnCtx, run: &RunRow, verdict: Verdict) -> Result<Stops> {
    let mut before = ops::all_owed(ctx).await?;
    before.retain(|o| o.run == run.id);
    let mut stops = Stops {
        before: before.into_iter().map(|o| o.launch).collect(),
        open: Vec::new(),
    };
    for l in ctx.store.list_launches(run.id).await? {
        owe(ctx, run, &l, verdict, &mut stops).await;
    }
    Ok(stops)
}

/// The result of the close the stops were owed for. When it failed the reviewer goes on, and a
/// later start must not stop it: what this close owed is taken back.
async fn closed_or_undo(ctx: &SpawnCtx, stops: &Stops, closed: Result<RunRow>) -> Result<RunRow> {
    let Err(e) = closed else {
        return closed;
    };
    for (o, recorded) in &stops.open {
        if !recorded || stops.before.contains(&o.launch) {
            continue;
        }
        // closed by someone else meanwhile: the stop is still wanted
        if let Ok(run) = ctx.store.get_run(o.run).await
            && run.state == RunState::Closed
        {
            break;
        }
        if let Err(e) = ops::clear_owed_stop(ctx, &o.launch).await {
            tracing::warn!(error = %e, run = o.run, "the reviewer's stop is still owed");
        }
    }
    Err(e)
}

/// Book the open launches of the closed run with `verdict`, all of them before any stop is
/// sent: the booking writes the tokens a host's reply then raises. A booking that failed does
/// not hold the stops back. The tab of a launch on the hub is closed, best effort.
async fn book_launches(
    ctx: &SpawnCtx,
    run: RunRow,
    verdict: Verdict,
    note: Option<&str>,
    mut stops: Stops,
) -> Closed {
    let launches = ctx.store.list_launches(run.id).await.unwrap_or_else(|e| {
        tracing::warn!(error = %e, run = run.id, "could not read the review launches");
        Vec::new()
    });
    let last = launches.iter().map(|l| l.n).max();
    let (mut booked, mut opened) = (Vec::new(), Vec::new());
    for l in &launches {
        if l.ended_at.is_some() || (l.on_hub() && Some(l.n) != last) {
            continue;
        }
        let cfg = (ctx.cfg_for)(&run.project);
        if let (Some(session), Some(w)) =
            (run.rex_session.clone().or(cfg.rex_session), &l.window_id)
            && l.on_hub()
        {
            let _ = ctx.term.close_window(&session, w).await;
        }
        // one that was launched while the run was being closed
        owe(ctx, &run, l, verdict, &mut stops).await;
        record_launch(ctx, &run, l, verdict, note.map(str::to_owned)).await;
        booked.push(l.id.clone());
        if l.block_id.is_some() {
            opened.push(l.id.clone());
        }
    }
    let (recorded, unrecorded): (Vec<_>, Vec<_>) = stops.open.into_iter().partition(|(_, r)| *r);
    // As `ops::close` does, also the stops still owed for launches that ended before. One that
    // is gone was settled by the reply of its launch.
    let mut stops = match ops::all_owed(ctx).await {
        Ok(all) => all.into_iter().filter(|o| o.run == run.id).collect(),
        Err(_) => recorded.into_iter().map(|(o, _)| o).collect::<Vec<_>>(),
    };
    let unrecorded: Vec<OwedStop> = unrecorded
        .into_iter()
        .map(|(o, _)| o)
        .filter(|o| stops.iter().all(|s| s.launch != o.launch))
        .collect();
    let ids = unrecorded.iter().map(|o| o.launch.clone()).collect();
    stops.extend(unrecorded);
    // Without a tab on record the host may have opened one all the same. A call still open
    // leaves the stop to the task that waits for the reply.
    stops.retain(|o| opened.contains(&o.launch) || !ctx.run_locks.call_open(&o.launch));
    stops.sort_by_key(|o| std::cmp::Reverse(o.n));
    Closed {
        run,
        booked,
        stops,
        unrecorded: ids,
    }
}

/// Send the stops of a booked reviewer in a task of its own: a hook never waits on the link.
fn send_stops(ctx: &SpawnCtx, closed: Closed) {
    if !closed.stops.is_empty() {
        let ctx = ctx.clone();
        tokio::spawn(async move { Box::pin(stop_launches(&ctx, &closed)).await });
    }
}

/// One after the other, newest launch first: a host calls an older launch stale once a newer
/// one opened, and that is final only when the newer one is settled. What is not confirmed goes
/// on every outcome of this close and, in one event, to the owner, as `ops::close` does.
async fn stop_launches(ctx: &SpawnCtx, closed: &Closed) {
    let run = &closed.run;
    let mut lost = Vec::new();
    for owed in &closed.stops {
        if let Some(why) = ops::settle_owed(ctx, run, owed, None).await {
            lost.push((owed.launch.clone(), why));
        }
    }
    // told in the order of the launches
    lost.reverse();
    let Some(text) = ops::joined(None, &lost) else {
        return;
    };
    for l in &closed.booked {
        if let Err(e) = ctx.store.append_outcome_note(l, &text).await {
            tracing::warn!(ticket = %run.ticket, error = %e, "outcome note not written");
        }
    }
    let launches: Vec<&str> = lost.iter().map(|(l, _)| l.as_str()).collect();
    for l in &launches {
        let told = ctx.store.was_notified(run.id, &ops::told_key(l)).await;
        if !told.unwrap_or(false) {
            ops::tell_owner(ctx, run, &text, &launches).await;
            return;
        }
    }
}

/// End the reviewer's launch and record its outcome.
async fn record_launch(
    ctx: &SpawnCtx,
    run: &RunRow,
    l: &LaunchRow,
    verdict: Verdict,
    note: Option<String>,
) {
    let tokens = crate::spawn::launch_tokens(ctx, run, l).await;
    if let Err(e) = ctx.store.end_launch(&l.id, verdict, tokens).await {
        tracing::warn!(error = %e, run = run.id, "could not end the review launch");
        return;
    }
    let now = ctx.clock.now().as_second();
    let started = l.started_at.unwrap_or(now);
    let outcome = Outcome {
        launch_id: l.id.clone(),
        run_id: Some(run.id),
        ts: now,
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        // what this launch ran, not what the run holds now
        runtime: l.runtime.clone().or_else(|| run.runtime.clone()),
        persona: run.persona.clone(),
        model: l.model.clone().or_else(|| run.model.clone()),
        effort: run.effort.clone(),
        started,
        closed: now,
        duration_s: (now - started).max(0),
        final_state: "closed".into(),
        verdict: Some(verdict),
        launches: i64::from(l.n),
        messages: l.messages,
        note,
        tokens,
        source: None,
        account: l.account.clone(),
    };
    if let Err(e) = ctx.store.insert_outcome(outcome).await {
        tracing::warn!(error = %e, run = run.id, "could not record the review outcome");
    }
}

/// The reviewer reported done with a verdict: close its run, book its launch, store the verdict
/// on the work run and raise `REVIEW_DONE <ticket> <pass|fail> <note>`. The work run stays in
/// `review`: the manager decides what happens to it.
pub async fn on_reviewer_done(
    ctx: &SpawnCtx,
    review_run: RunId,
    verdict: Verdict,
    note: Option<&str>,
) -> Result<()> {
    if let Some(closed) = close_reviewer(ctx, review_run, verdict, note).await? {
        send_stops(ctx, closed);
    }
    Ok(())
}

/// [`on_reviewer_done`] for a run a fleetd before this one left `closing`. No host is connected
/// yet: the stops stay owed, for [`ops::send_owed_stops`] to send after this.
pub(crate) async fn finish_reviewer(
    ctx: &SpawnCtx,
    review_run: RunId,
    verdict: Verdict,
) -> Result<()> {
    if let Some(mut closed) = close_reviewer(ctx, review_run, verdict, None).await? {
        // one that could not be recorded would never be sent
        let unrecorded = &closed.unrecorded;
        closed.stops.retain(|o| unrecorded.contains(&o.launch));
        send_stops(ctx, closed);
    }
    Ok(())
}

/// Close the reviewer's run with its verdict, and book it; `None` when it is closed already.
async fn close_reviewer(
    ctx: &SpawnCtx,
    review_run: RunId,
    verdict: Verdict,
    note: Option<&str>,
) -> Result<Option<Closed>> {
    if !matches!(verdict, Verdict::Pass | Verdict::Fail) {
        return Err(err("review runs must give --verdict pass|fail"));
    }
    let run = ctx.store.get_run(review_run).await?;
    if run.kind != RunKind::Review {
        return Err(err(format!("run {review_run} is not a review run")));
    }
    if run.state == RunState::Closed {
        return Ok(None);
    }
    // Verdict and REVIEW_DONE first, the close last: a retry after a crash never loses the event.
    ctx.store.set_run_verdict(run.id, Some(verdict)).await?;
    let commit = verdict_commit(&*ctx.store, &run).await?;
    // a pass of an unknown commit is no pass: the review is asked for again
    let unread = verdict == Verdict::Pass && commit.is_none();
    let owed = run.parent_run.filter(|_| unread);
    if let Some(parent) = run.parent_run.filter(|_| !unread) {
        // a verdict never lands on a work run that was closed or sent back to work meanwhile
        let parent_row = ctx.store.get_run(parent).await?;
        if matches!(parent_row.state, RunState::Review | RunState::Closing) {
            ctx.store.set_run_verdict(parent, Some(verdict)).await?;
            // the merge guard compares the work run's review_sha with the PR head
            ctx.store
                .set_review_sha(parent, commit.flatten().as_deref())
                .await?;
        }
    }
    let uncounted = unread.then(|| {
        let mut text = "not counted: the commit its reviewer read is not known".to_string();
        if (ctx.cfg_for)(&run.project).review.auto {
            text.push_str("; reviewing again");
        }
        if let Some(own) = note.map(str::trim).filter(|n| !n.is_empty()) {
            text.push_str(&format!(" (reviewer: {own})"));
        }
        text
    });
    let note = uncounted.as_deref().or(note);
    let detail = match note.map(str::trim).filter(|n| !n.is_empty()) {
        Some(n) => format!("{} {n}", verdict.as_str()),
        None => verdict.as_str().to_string(),
    };
    ctx.hub
        .emit(EventKind::ReviewDone.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &detail,
        ))
        .await?;
    let cause = if run.state == RunState::Closing {
        Cause::Close
    } else {
        Cause::Stop
    };
    let stops = owe_stops(ctx, &run, verdict).await?;
    let closed = match owed {
        Some(work) => ctx.store.close_owing(run.id, cause, &owed_key(work)).await,
        None => {
            ctx.store
                .transition(run.id, RunState::Closed, cause, None)
                .await
        }
    };
    let run = closed_or_undo(ctx, &stops, closed).await?;
    let closed = book_launches(ctx, run, verdict, note, stops).await;
    if let Some(work) = owed
        && let Err(e) = fulfil_owed(ctx, work).await
    {
        // still owed: the daemon's pass tries again
        tracing::warn!(run = work, error = %e, "the review was not asked again");
    }
    Ok(Some(closed))
}

/// Set with the close of a reviewer whose pass did not count, until its work run got another.
fn owed_key(work: RunId) -> String {
    format!("review_owed:{work}")
}

/// Queue the review owed to `work`, or say why there is none. Once: the record goes only after.
pub(crate) async fn fulfil_owed(ctx: &SpawnCtx, work: RunId) -> Result<()> {
    // the close that owes it and the daemon's pass must not both queue it
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one = ONE.lock().await;
    let key = owed_key(work);
    if ctx.store.meta_get(&key).await?.is_none() {
        return Ok(());
    }
    let work = ctx.store.get_run(work).await?;
    let cfg = (ctx.cfg_for)(&work.project);
    if cfg.review.auto {
        queue_or_tell(ctx, &cfg, &work).await?;
    } else if work.state == RunState::Review {
        let text = "the reviewer's pass did not count: the commit it read is not known. \
                    review.auto is off, so no review is queued";
        raise_needs_owner(&ctx.hub, ctx.notifier.as_ref(), &work, "review", text).await?;
    }
    ctx.store.meta_delete(&key).await
}

/// Book the moved head kept for `launch`, outside its call. The work run's row is written by a
/// task of its own, as that takes the work run's lock.
pub(crate) async fn take_kept_head(
    ctx: &SpawnCtx,
    run: RunId,
    host: &str,
    launch: &str,
) -> Result<()> {
    if let Some((work, head)) = crate::link::apply::heard_moved(ctx, run, host, launch).await? {
        let (ctx, host) = (ctx.clone(), host.to_string());
        tokio::spawn(async move {
            if let Err(e) = take_work_head(&ctx, work, &host, &head).await {
                tracing::warn!(error = %e, run = work, "the moved head was not written");
            }
        });
    }
    Ok(())
}

/// What a fleetd before this one left of the reviews.
pub async fn on_start(ctx: &SpawnCtx) {
    if let Err(e) = settle_left_reviews(ctx).await {
        tracing::warn!(error = %e, "could not settle the reviews left over");
    }
}

async fn settle_left_reviews(ctx: &SpawnCtx) -> Result<()> {
    let filter = crate::store::RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(filter).await? {
        match (run.kind, run.host.as_deref()) {
            (RunKind::Work, _) => fulfil_owed(ctx, run.id).await?,
            // it died between the reply that opened the launch and the news kept for it
            (RunKind::Review, Some(host)) if run.state == RunState::Running => {
                let _one = ctx.run_locks.lock_for(run.id).lock_owned().await;
                let launches = ctx.store.list_launches(run.id).await?;
                if let Some(l) = crate::link::apply::current_launch(&launches) {
                    take_kept_head(ctx, run.id, host, &l.id).await?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The work run left `review` for work (changes asked): round N's verdict and pinned sha are
/// cleared so round N+1 starts clean (the dash keys "still being reviewed" on no verdict), and
/// the open review run of the ticket is abandoned.
pub async fn on_changes_asked(ctx: &SpawnCtx, work_run: RunId) -> Result<()> {
    ctx.store.set_run_verdict(work_run, None).await?;
    ctx.store.set_review_sha(work_run, None).await?;
    on_worker_working(ctx, work_run).await
}

/// The work run went back to work after `review` (changes asked): an open review run of the
/// ticket is closed as `abandoned`.
pub async fn on_worker_working(ctx: &SpawnCtx, work_run: RunId) -> Result<()> {
    let work = ctx.store.get_run(work_run).await?;
    let mut tries = 0;
    let (rv, stops) = loop {
        let Some(rv) = ctx
            .store
            .find_run(&work.project, &work.ticket, RunKind::Review)
            .await?
        else {
            return Ok(());
        };
        if rv.state == RunState::Closed {
            return Ok(());
        }
        // The reply of a launch still in its call settles its stop once the run is closed.
        let stops = owe_stops(ctx, &rv, Verdict::Abandoned).await?;
        let closed = match rv.state {
            RunState::Failed => close_failed(ctx, &rv).await,
            state => {
                let cause = match state {
                    RunState::Queued => Cause::Cancel,
                    _ => Cause::Stop,
                };
                let note = Some("abandoned".into());
                ctx.store
                    .transition(rv.id, RunState::Closed, cause, note)
                    .await
            }
        };
        match closed_or_undo(ctx, &stops, closed).await {
            Ok(rv) => break (rv, stops),
            // it moved on (its launch started) since the read: close it from where it is now
            Err(e) => {
                tries += 1;
                if tries >= 3 || ctx.store.get_run(rv.id).await?.state == rv.state {
                    return Err(e);
                }
            }
        }
    };
    ctx.store
        .set_run_verdict(rv.id, Some(Verdict::Abandoned))
        .await?;
    let note = Some("abandoned");
    let closed = book_launches(ctx, rv, Verdict::Abandoned, note, stops).await;
    send_stops(ctx, closed);
    Ok(())
}

/// What the daemon calls after a worker `set` was applied: `was` is the run's state before it.
/// Sets must be applied and handed here one at a time (the spool replays in order): the
/// review run is decided from the run's current state and the one-open-review check.
/// A reviewer that cannot be queued (no git head, exec level refused) raises NEEDS_OWNER
/// `review` on the work run instead of failing the already applied set.
pub async fn after_set(ctx: &SpawnCtx, cfg: &Config, p: &SetParams, was: RunState) -> Result<()> {
    let Some(run) = ctx.store.run_by_dir(&p.run_dir).await? else {
        return Ok(());
    };
    match (run.kind, p.state) {
        (RunKind::Work, WorkerState::Review) if was != RunState::Review => {
            if let Err(e) = crate::checks::drop_untold_ci_note(ctx, &run).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "the CI note stays in the inbox");
            }
            crate::tracker::outbox::enqueue_logged(
                &*ctx.store,
                &*ctx.clock,
                &run.project,
                &run.ticket,
                crate::tracker::outbox::OutboxOp::SetState(crate::tracker::TicketState::Review),
            )
            .await;
            queue_or_tell(ctx, cfg, &run).await?;
            Ok(())
        }
        (RunKind::Work, WorkerState::Working) if was == RunState::Review => {
            on_changes_asked(ctx, run.id).await
        }
        (_, WorkerState::Failed) if was != RunState::Failed => {
            // the worker gave up: same owner path as a failover end
            ctx.store
                .set_fail_kind(run.id, Some("worker_failed"))
                .await?;
            let note = p.note.as_deref().filter(|n| !n.is_empty());
            raise_needs_owner(
                &ctx.hub,
                ctx.notifier.as_ref(),
                &run,
                crate::reviewq::Reason::WorkerFailed.as_str(),
                note.unwrap_or("the worker reported failed"),
            )
            .await
        }
        (RunKind::Review, WorkerState::Done) if was != RunState::Closing => match p.verdict {
            Some(v) => on_reviewer_done(ctx, run.id, v, p.note.as_deref()).await,
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Set after one whole pass of [`backfill_tokens`]: a transcript that is gone stays gone, so
/// the old reviews are not read again on every start.
const BACKFILLED_KEY: &str = "backfill:review_tokens";

/// Book the transcript tokens of the hub's closed reviews that have none, once. A `stop` ends
/// the pass between two launches, and the next start does it again.
pub async fn backfill_tokens(
    ctx: &SpawnCtx,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    if ctx.store.meta_get(BACKFILLED_KEY).await?.is_some() {
        return Ok(());
    }
    let filter = crate::store::RunFilter {
        kind: Some(RunKind::Review),
        state: Some(RunState::Closed),
        ..Default::default()
    };
    let (mut booked, mut unread) = (0_u32, 0_u32);
    for run in ctx.store.list_runs(filter).await? {
        for l in ctx.store.list_launches(run.id).await? {
            if l.tokens.is_some() || !l.on_hub() {
                continue;
            }
            if *stop.borrow() {
                return Ok(());
            }
            match crate::spawn::launch_tokens(ctx, &run, &l).await {
                Some(t) => {
                    ctx.store.raise_launch_tokens(&l.id, t).await?;
                    booked += 1;
                }
                None => unread += 1,
            }
            // a transcript is read without yielding: let the daemon's other tasks in
            tokio::task::yield_now().await;
        }
    }
    ctx.store.meta_set(BACKFILLED_KEY, "1").await?;
    tracing::info!(booked, unread, "review token backfill done");
    Ok(())
}
