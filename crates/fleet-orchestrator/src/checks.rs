//! PR checks: one tick watches the pull request of every open work run, reruns infrastructure
//! failures, starts fix rounds on red, and merges on green when the config says so.
//! Forge errors are logged and change nothing; they never raise NEEDS_OWNER.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::Result;
use crate::config::{Config, Merge};
use crate::events::{EventKind, raise_needs_owner};
use crate::forge::{CheckRun, CheckState, Forge, PrInfo, PrState, RepoRef, Rerun};
use crate::ops;
use crate::paths::RunKind;
use crate::protocol::RunRef;
use crate::redact::redact;
use crate::review::{self, Carry};
use crate::secrets::{self, Cached, LockSink, OpCli, SecretError};
use crate::spawn::{SpawnCtx, SpawnFile};
use crate::state::{Cause, RunState};
use crate::store::{RunFilter, RunRow, Verdict};

pub use crate::forge::summarize;

/// Longest tab label, in characters.
const MAX_LABEL: usize = 128;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TickReport {
    pub watched: u32,
    pub red: u32,
    pub reruns: u32,
    pub fixes: u32,
    pub merged: u32,
    /// A poll failed with HTTP 401: the cached token is stale.
    pub auth_failed: bool,
}

/// Keeps the per-run poll times between ticks.
#[derive(Default)]
pub struct Checker {
    last_poll: Mutex<HashMap<i64, i64>>,
    /// The poll error last warned about, per run.
    warned: Mutex<HashMap<i64, String>>,
}

/// One tick without poll gating (every watched run is polled).
pub async fn tick(ctx: &SpawnCtx, forge: &dyn Forge) -> Result<TickReport> {
    Checker::default().tick(ctx, forge).await
}

/// ` ci:red`, ` ci:pending` or ` ci:green` for a stored check state.
pub fn label_suffix(checks: Option<&str>) -> &'static str {
    match checks {
        Some("red") => " ci:red",
        Some("pending") => " ci:pending",
        Some("green") => " ci:green",
        _ => "",
    }
}

/// Tab label with the CI suffix, at most 128 characters (the base is cut, never the suffix).
pub fn label_with_ci(base: &str, checks: Option<&str>) -> String {
    let suffix = label_suffix(checks);
    let room = MAX_LABEL - suffix.chars().count();
    let base: String = base.chars().take(room).collect();
    format!("{base}{suffix}")
}

async fn git(cwd: &str, args: &[&str]) -> Option<String> {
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

fn run_ref(run: &RunRow) -> RunRef {
    RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    }
}

impl Checker {
    pub fn new() -> Checker {
        Checker::default()
    }

    pub async fn tick(&self, ctx: &SpawnCtx, forge: &dyn Forge) -> Result<TickReport> {
        let mut rep = TickReport::default();
        let runs = ctx
            .store
            .list_runs(RunFilter {
                kind: Some(RunKind::Work),
                open_only: true,
                ..Default::default()
            })
            .await?;
        for run in runs {
            if !matches!(
                run.state,
                RunState::Running | RunState::Review | RunState::Closing
            ) {
                continue;
            }
            if run.merged_at.is_some() {
                // a merge this daemon made whose close did not finish
                if let Err(e) = ops::close(ctx, &run_ref(&run), Verdict::Pass, Some("merged")).await
                {
                    tracing::warn!(ticket = %run.ticket, error = %e, "closing a merged run failed");
                }
                continue;
            }
            let cfg = (ctx.cfg_for)(&run.project);
            if !cfg.checks.enabled {
                continue;
            }
            let poll = cfg.checks.poll.as_secs() as i64;
            let now = ctx.clock.now().as_second();
            {
                let mut g = self.last_poll.lock().unwrap();
                if g.get(&run.id).is_some_and(|t| now - t < poll) {
                    continue;
                }
                g.insert(run.id, now);
            }
            match watch(ctx, forge, &cfg, &run, &mut rep).await {
                Ok(()) => {
                    self.warned.lock().unwrap().remove(&run.id);
                }
                Err(crate::Error::RateLimited { until }) => {
                    tracing::debug!(ticket = %run.ticket, until, "checks poll skipped: rate limited");
                }
                Err(e) => {
                    if self.first_failure(run.id, &e.to_string()) {
                        tracing::warn!(ticket = %run.ticket, error = %e, "checks poll failed");
                    } else {
                        tracing::debug!(ticket = %run.ticket, error = %e, "checks poll failed again");
                    }
                    if matches!(e, crate::Error::Unauthorized(_)) {
                        rep.auth_failed = true;
                    }
                }
            }
        }
        // one token renewal per poll: after a 401 the closed runs wait for the next one
        if let Err(e) = watch_closed(ctx, forge, &self.last_poll, rep.auth_failed).await {
            rep.auth_failed |= matches!(e, crate::Error::Unauthorized(_));
            tracing::warn!(error = %e, "watching closed runs failed");
        }
        Ok(rep)
    }

    /// Whether this run's poll error is new: not the text of its last failed poll.
    fn first_failure(&self, run: i64, error: &str) -> bool {
        let mut g = self.warned.lock().unwrap();
        g.insert(run, error.to_string()).as_deref() != Some(error)
    }
}

/// Where the run's pull request is looked for.
struct Located {
    repo: RepoRef,
    /// The run's own branch.
    branch: String,
    /// The local head of that branch, `None` once the branch is deleted here.
    head: Option<String>,
    /// What the worktree is on when that is not the run's branch: it is somebody else's now,
    /// and nothing may be started there.
    elsewhere: Option<String>,
    /// The name of that other branch, when it can carry a pull request.
    other: Option<String>,
}

/// The `needs_owner` reason, and dedupe slot, of a worktree that left its run's branch.
pub(crate) const ELSEWHERE: &str = "worktree_elsewhere";

/// What the run's worktree is on when that is not the run's branch.
pub(crate) async fn elsewhere(ctx: &SpawnCtx, run: &RunRow) -> Option<String> {
    locate(ctx, run).await?.elsewhere
}

fn spawn_file(run: &RunRow) -> Option<SpawnFile> {
    let text = std::fs::read_to_string(Path::new(&run.run_dir).join("spawn.json")).ok()?;
    serde_json::from_str(&text).ok()
}

/// Repo and branch of the run, `None` when it is not watchable. The branch is the one the run's
/// worktree was made for; a run started in a plain directory has the one checked out there.
///
/// A placed run's come from what its host reported (`placed_runs`).
async fn locate(ctx: &SpawnCtx, run: &RunRow) -> Option<Located> {
    let watchable = |b: &str| !matches!(b, "main" | "master" | "HEAD" | "");
    if run.host.is_some() {
        let row = crate::placed::row(&*ctx.store, run).await.ok()??;
        let repo = crate::placed::repo(&row)?;
        let branch = row.branch.filter(|b| watchable(b))?;
        return Some(Located {
            repo,
            branch,
            head: Some(row.head_sha?),
            elsewhere: None,
            other: None,
        });
    }
    let cwd = run.cwd.as_deref()?;
    let url = git(cwd, &["remote", "get-url", "origin"]).await?;
    let repo = RepoRef::from_remote(&url)?;
    let mut checked_out = git(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).await?;
    // a worker stopped on a conflict in its own rebase is still on its branch
    let mut stopped = false;
    if checked_out == "HEAD"
        && let Some(b) = crate::worktree::rebasing(Path::new(cwd))
    {
        checked_out = b;
        stopped = true;
    }
    let own = spawn_file(run).and_then(|s| s.worktree).map(|w| w.branch);
    let branch = own.unwrap_or_else(|| checked_out.clone());
    if !watchable(&branch) {
        return None;
    }
    let local = format!("refs/heads/{branch}");
    let head = git(cwd, &["rev-parse", "--verify", "-q", &local]).await;
    let elsewhere = (checked_out != branch).then(|| match checked_out.as_str() {
        "HEAD" => "has a detached HEAD".to_string(),
        other => format!("is on {other}"),
    });
    // outside `running` a fix round relaunches: not into a half done rebase
    let elsewhere = elsewhere.or_else(|| {
        (stopped && run.state != RunState::Running).then(|| "has a stopped rebase".into())
    });
    let other = Some(checked_out).filter(|b| *b != branch && watchable(b));
    Some(Located {
        repo,
        branch,
        head,
        elsewhere,
        other,
    })
}

/// One owner item for a pull request that needs work while its worktree is on something else.
pub(crate) async fn tell_elsewhere(
    ctx: &SpawnCtx,
    run: &RunRow,
    pr: &PrInfo,
    elsewhere: &str,
) -> Result<()> {
    let text = format!(
        "{} PR #{} needs work but its worktree {elsewhere}: nothing was started",
        run.ticket, pr.number
    );
    tell_detour(ctx, run, &text).await
}

/// Told once per detour: `watch` clears the slot when the branch is back.
pub(crate) async fn tell_detour(ctx: &SpawnCtx, run: &RunRow, text: &str) -> Result<()> {
    if ctx.store.was_notified(run.id, ELSEWHERE).await? {
        return Ok(());
    }
    raise_needs_owner(&ctx.hub, ctx.notifier.as_ref(), run, ELSEWHERE, text).await
}

async fn watch(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    cfg: &Config,
    run: &RunRow,
    rep: &mut TickReport,
) -> Result<()> {
    let Some(Located {
        repo,
        branch,
        head: local_head,
        elsewhere,
        other,
    }) = locate(ctx, run).await
    else {
        return Ok(());
    };
    let elsewhere = elsewhere.as_deref();
    if elsewhere.is_none() && ctx.store.was_notified(run.id, ELSEWHERE).await? {
        ctx.store.clear_notified(run.id, ELSEWHERE).await?;
    }
    rep.watched += 1;
    let Some(pr) = forge.pr_for_branch(&repo, &branch).await? else {
        // a PR opened from a renamed or new branch is not followed: the owner is told
        if let Some(other) = other
            && run.state != RunState::Closing
            && !ctx.store.was_notified(run.id, ELSEWHERE).await?
            && let Some(pr) = forge.pr_for_branch(&repo, &other).await?
            && pr.open
        {
            let text = format!(
                "{} has no PR on {branch}; its worktree is on {other}, whose PR #{} is not followed",
                run.ticket, pr.number
            );
            tell_detour(ctx, run, &text).await?;
        }
        return Ok(());
    };
    if pr.merged {
        // the branch's newest PR may be an older attempt's: it must be this run's
        if local_head.as_ref() != Some(&pr.head_sha) && Some(pr.number) != run.pr {
            return Ok(());
        }
        // merged by hand: the ticket is done once (a pass verdict is the worker's word)
        if run.verdict.as_deref().and_then(Verdict::parse) == Some(Verdict::Pass) {
            if run.merged_at.is_none() {
                ctx.store.set_merged_at(run.id).await?;
            }
            if ctx.store.notify_once(run.id, "merged-done").await? {
                queue_done(ctx, run).await;
            }
        }
        return Ok(());
    }
    if !pr.open {
        return Ok(());
    }
    // a small CI fix that was not pushed when the worker set review: finish the carry over
    if elsewhere.is_none()
        && run.state == RunState::Review
        && review::carry_waiting(ctx, run.id).await
    {
        let pushed = local_head.as_ref() == Some(&pr.head_sha);
        if pushed {
            match review::try_carry_over(ctx, cfg, run, Some(true)).await? {
                Carry::Done(_) | Carry::Wait => {}
                Carry::No => {
                    review::on_worker_review(ctx, cfg, run.id).await?;
                }
            }
        }
    }
    let checks = forge.checks(&repo, &pr.head_sha).await?;
    let required = forge.required(&repo, &pr.base).await?;
    let state = summarize(&checks, required.as_deref(), &cfg.checks.ignore);
    let still_red = (state != CheckState::Green).then_some(pr.head_sha.as_str());
    drop_ci_note(ctx, run, still_red).await?;

    // re-read: the carry over may have changed the row
    let run = ctx.store.get_run(run.id).await?;
    if run.pr.is_none() {
        // first sight of the PR: record it on the ticket
        crate::tracker::outbox::enqueue_logged(
            &*ctx.store,
            &*ctx.clock,
            &run.project,
            &run.ticket,
            crate::tracker::outbox::OutboxOp::LinkPr(crate::reviewq::pr_url(&repo, pr.number)),
        )
        .await;
    }
    let changed = run.checks.as_deref() != Some(state.as_str())
        || run.checks_sha.as_deref() != Some(&pr.head_sha)
        || run.pr != Some(pr.number);
    // the number means nothing without its repo, and the worktree may not outlive the run
    let (key, name) = (pr_repo_key(run.id), repo.to_string());
    if ctx.store.meta_get(&key).await?.as_ref() != Some(&name) {
        ctx.store.meta_set(&key, &name).await?;
    }
    ctx.store
        .set_checks(run.id, Some(pr.number), Some(state), Some(&pr.head_sha))
        .await?;
    if changed {
        let sha7: String = pr.head_sha.chars().take(7).collect();
        let kind = match state {
            CheckState::Red => Some(EventKind::CiRed),
            CheckState::Green => Some(EventKind::CiGreen),
            _ => None,
        };
        let same_report = run.checks_sha.as_deref() == Some(&pr.head_sha)
            && run.checks.as_deref() == Some(state.as_str());
        if let Some(k) = kind
            && !same_report
        {
            ctx.hub
                .emit(k.new_event(
                    Some(&run.project),
                    Some(run.id),
                    Some(&run.ticket),
                    &format!("PR #{} {sha7} checks {}", pr.number, state.as_str()),
                ))
                .await?;
        }
        update_label(ctx, &run, state).await;
    }
    // the review state is read this tick, before the merge decision: never merge on a stale one
    let fresh = ctx.store.get_run(run.id).await?;
    let gate = match crate::prloop::watch(ctx, forge, &fresh, &repo, &pr, cfg, elsewhere).await {
        Ok(g) => Some(g),
        Err(crate::Error::RateLimited { .. }) => return Ok(()),
        Err(e @ crate::Error::Unauthorized(_)) => return Err(e),
        Err(e) => {
            tracing::warn!(ticket = %run.ticket, error = %e, "reading PR reviews failed");
            None
        }
    };
    // counters of the stored sha: a new sha reset them in `set_checks`
    let run = ctx.store.get_run(run.id).await?;
    match state {
        CheckState::Pending => Ok(()),
        CheckState::Green => green(ctx, forge, cfg, &repo, &run, &pr, gate.as_ref(), rep).await,
        CheckState::Red | CheckState::Cancelled => {
            red(
                ctx,
                forge,
                cfg,
                &repo,
                &run,
                &pr,
                &checks,
                required.as_deref(),
                elsewhere,
                rep,
            )
            .await
        }
    }
}

fn pr_repo_key(run: i64) -> String {
    format!("pr_repo:{run}")
}

/// The repo the run's PR number belongs to: the one recorded with it, else the one its worktree
/// or host still names. `None` when neither is there.
async fn pr_repo(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<RepoRef>> {
    let stored = ctx.store.meta_get(&pr_repo_key(run.id)).await?;
    if let Some((owner, name)) = stored.as_deref().and_then(|s| s.split_once('/')) {
        return Ok(Some(RepoRef {
            owner: owner.into(),
            name: name.into(),
        }));
    }
    if run.host.is_some() {
        let row = crate::placed::row(&*ctx.store, run).await?;
        return Ok(row.as_ref().and_then(crate::placed::repo));
    }
    let Some(cwd) = run.cwd.as_deref() else {
        return Ok(None);
    };
    let url = git(cwd, &["remote", "get-url", "origin"]).await;
    Ok(url.and_then(|u| RepoRef::from_remote(&u)))
}

async fn queue_done(ctx: &SpawnCtx, run: &RunRow) {
    crate::tracker::outbox::enqueue_logged(
        &*ctx.store,
        &*ctx.clock,
        &run.project,
        &run.ticket,
        crate::tracker::outbox::OutboxOp::SetState(crate::tracker::TicketState::Done),
    )
    .await;
}

/// Closed runs that passed with a PR nobody saw merged yet are still watched for a week:
/// a merge by hand after the close is the usual way a ticket gets done.
const CLOSED_WATCH_SECS: i64 = 7 * 24 * 3600;

/// The closed runs [`watch_closed`] still has to read. Reads the store only.
async fn closed_to_watch(ctx: &SpawnCtx) -> Result<Vec<RunRow>> {
    let now = ctx.clock.now().as_second();
    let mut runs = ctx
        .store
        .list_runs(RunFilter {
            kind: Some(RunKind::Work),
            state: Some(RunState::Closed),
            ..Default::default()
        })
        .await?;
    runs.retain(|run| {
        run.pr.is_some()
            && run.merged_at.is_none()
            && run.updated_at.is_some_and(|t| now - t < CLOSED_WATCH_SECS)
            && run.verdict.as_deref().and_then(Verdict::parse) == Some(Verdict::Pass)
            && (ctx.cfg_for)(&run.project).checks.enabled
    });
    Ok(runs)
}

async fn watch_closed(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    last_poll: &Mutex<HashMap<i64, i64>>,
    stale_token: bool,
) -> Result<()> {
    let now = ctx.clock.now().as_second();
    let runs = closed_to_watch(ctx).await?;
    let ids: Vec<i64> = runs.iter().map(|r| r.id).collect();
    let all_polled = || {
        let mut g = last_poll.lock().unwrap();
        g.extend(ids.iter().map(|id| (*id, now)));
    };
    if stale_token {
        all_polled();
        return Ok(());
    }
    for run in runs {
        let Some(number) = run.pr else {
            continue;
        };
        let cfg = (ctx.cfg_for)(&run.project);
        {
            let mut g = last_poll.lock().unwrap();
            if g.get(&run.id)
                .is_some_and(|t| now - t < cfg.checks.poll.as_secs() as i64)
            {
                continue;
            }
            g.insert(run.id, now);
        }
        let Some(repo) = pr_repo(ctx, &run).await? else {
            continue;
        };
        let state = match forge.pr_state(&repo, number).await {
            Err(e @ crate::Error::Unauthorized(_)) => {
                all_polled();
                return Err(e);
            }
            state => state?,
        };
        if state == PrState::Merged {
            ctx.store.set_merged_at(run.id).await?;
            if ctx.store.notify_once(run.id, "merged-done").await? {
                queue_done(ctx, &run).await;
            }
        }
    }
    Ok(())
}

async fn update_label(ctx: &SpawnCtx, run: &RunRow, state: CheckState) {
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return;
    };
    let Ok(Some(l)) = ctx.store.latest_launch(run.id).await else {
        return;
    };
    // a host's window id names nothing here
    if !l.on_hub() {
        return;
    }
    let Some(window) = l.window_id else {
        return;
    };
    let title = spawn_file(run)
        .map(|s| s.title)
        .filter(|t| !t.is_empty())
        .unwrap_or_default();
    let base = crate::spawn::label(&run.ticket, run.state.as_str(), &title);
    let label = label_with_ci(base.trim_end(), Some(state.as_str()));
    if let Err(e) = ctx.term.set_label(&session, &window, &label).await {
        tracing::warn!(error = %e, ticket = %run.ticket, "label update failed");
    }
}

/// The entries the CI passes left in a run's inbox for a red `sha`.
#[derive(Serialize, Deserialize, Default)]
struct CiNote {
    sha: String,
    entries: Vec<String>,
}

fn ci_note_key(run: i64) -> String {
    format!("ci_note:{run}")
}

async fn ci_note(ctx: &SpawnCtx, run: i64) -> Result<Option<CiNote>> {
    Ok(ctx
        .store
        .meta_get(&ci_note_key(run))
        .await?
        .and_then(|v| serde_json::from_str(&v).ok()))
}

async fn leave_ci_note(ctx: &SpawnCtx, run: &RunRow, sha: &str, text: &str) -> Result<()> {
    let lock = ctx.run_locks.lock_for(run.id);
    let _guard = lock.lock().await;
    write_ci_note(ctx, run, sha, text).await
}

/// [`leave_ci_note`] for a caller that holds the run's lock.
async fn write_ci_note(ctx: &SpawnCtx, run: &RunRow, sha: &str, text: &str) -> Result<()> {
    let mut note = ci_note(ctx, run.id)
        .await?
        .filter(|n| n.sha == sha)
        .unwrap_or_default();
    note.sha = sha.to_owned();
    let entry = ops::entry(ctx, text);
    ops::append(&Path::new(&run.run_dir).join("inbox.md"), &entry)?;
    note.entries.push(entry);
    let value = serde_json::to_string(&note).map_err(|e| crate::Error::Other(e.to_string()))?;
    ctx.store.meta_set(&ci_note_key(run.id), &value).await
}

/// Take the CI note out of the inbox, unless it is about the sha `keep`: the PR moved on, CI is
/// green or the run is in review, so the worker must not be told it is red. Returns the sha of a
/// note the worker never took.
pub(crate) async fn drop_ci_note(
    ctx: &SpawnCtx,
    run: &RunRow,
    keep: Option<&str>,
) -> Result<Option<String>> {
    // most runs have no note, and the lock may be held for long
    if ci_note(ctx, run.id).await?.is_none() {
        return Ok(None);
    }
    let lock = ctx.run_locks.lock_for(run.id);
    let _guard = lock.lock().await;
    let Some(note) = ci_note(ctx, run.id).await? else {
        return Ok(None);
    };
    if keep == Some(note.sha.as_str()) {
        return Ok(None);
    }
    let mut untold = false;
    let dir = Path::new(&run.run_dir);
    let path = dir.join("inbox.md");
    if let Ok(mut text) = std::fs::read_to_string(&path) {
        for e in &note.entries {
            untold |= text.contains(e.as_str());
            text = text.replacen(e.as_str(), "", 1);
        }
        std::fs::write(&path, text).map_err(|e| crate::Error::Io { path, source: e })?;
    }
    // inside a launch: it may come back, so it stays known
    let now = std::fs::read_to_string(dir.join("inbox.now.md")).unwrap_or_default();
    if !note.entries.iter().any(|e| now.contains(e.as_str())) {
        ctx.store.meta_delete(&ci_note_key(run.id)).await?;
    }
    Ok(untold.then_some(note.sha))
}

fn ci_paid_key(run: i64) -> String {
    format!("ci_fix_paid:{run}")
}

/// [`drop_ci_note`] for a run that enters review. A worker that never took the note does not
/// know its sha is red: while it stays red, the next poll tells it again, for the round that
/// was already counted.
pub(crate) async fn drop_untold_ci_note(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let Some(sha) = drop_ci_note(ctx, run, None).await? else {
        return Ok(());
    };
    let sha_key = format!("ci_fix_sha:{}", run.id);
    if ctx.store.meta_get(&sha_key).await?.as_ref() == Some(&sha) {
        ctx.store.meta_set(&ci_paid_key(run.id), &sha).await?;
        ctx.store.meta_delete(&sha_key).await?;
    }
    Ok(())
}

/// Does the inbox hold the CI note and nothing else?
pub(crate) async fn only_ci_note(ctx: &SpawnCtx, run: &RunRow) -> Result<bool> {
    let Some(note) = ci_note(ctx, run.id).await? else {
        return Ok(false);
    };
    let inbox = std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.md"));
    let mut rest = inbox.unwrap_or_default();
    for e in &note.entries {
        rest = rest.replacen(e.as_str(), "", 1);
    }
    Ok(rest.trim().is_empty())
}

/// A say or a launch took the note of `sha` out of the inbox.
async fn ci_note_taken(ctx: &SpawnCtx, run: &RunRow, sha: &str) -> Result<bool> {
    let Some(note) = ci_note(ctx, run.id).await?.filter(|n| n.sha == sha) else {
        return Ok(false);
    };
    let inbox = std::fs::read_to_string(Path::new(&run.run_dir).join("inbox.md"));
    let inbox = inbox.unwrap_or_default();
    Ok(!note.entries.iter().any(|e| inbox.contains(e.as_str())))
}

#[allow(clippy::too_many_arguments)]
async fn red(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    cfg: &Config,
    repo: &RepoRef,
    run: &RunRow,
    pr: &PrInfo,
    checks: &[CheckRun],
    required: Option<&[String]>,
    elsewhere: Option<&str>,
    rep: &mut TickReport,
) -> Result<()> {
    rep.red += 1;
    // a closing run is watched for merge only (F62)
    if run.state == RunState::Closing {
        return Ok(());
    }
    let counted = |c: &&CheckRun| match required {
        Some(req) => req.contains(&c.name),
        None => !cfg.checks.ignore.contains(&c.name),
    };
    let failing: Vec<&CheckRun> = checks
        .iter()
        .filter(counted)
        .filter(|c| matches!(c.state, CheckState::Red | CheckState::Cancelled))
        .collect();
    // infrastructure failures are rerun while the budget of this sha lasts
    let infra: Vec<&&CheckRun> = failing.iter().filter(|c| c.is_infra()).collect();
    let reruns = if run.checks_sha.as_deref() == Some(&pr.head_sha) {
        run.ci_reruns
    } else {
        0
    };
    if !infra.is_empty() && reruns < cfg.checks.rerun {
        let ids: BTreeSet<u64> = infra.iter().filter_map(|c| c.workflow_run_id).collect();
        if !ids.is_empty() {
            let mut started = false;
            for id in &ids {
                started |= forge.rerun_failed(repo, *id).await? == Rerun::Started;
            }
            if started {
                ctx.store.bump_ci_rerun(run.id, &pr.head_sha).await?;
                rep.reruns += 1;
                let names: Vec<&str> = infra.iter().map(|c| c.name.as_str()).collect();
                ctx.hub
                    .emit(EventKind::CiRerun.new_event(
                        Some(&run.project),
                        Some(run.id),
                        Some(&run.ticket),
                        &format!("rerun failed jobs of {}", names.join(", ")),
                    ))
                    .await?;
                return Ok(());
            }
            // refused while a job is still going: nothing was spent, the next poll asks again.
            // A real failure does not wait for it.
            if failing.iter().all(|c| c.is_infra()) {
                let key = format!("ci_rerun_wait:{}", run.id);
                if ctx.store.meta_get(&key).await?.as_ref() != Some(&pr.head_sha) {
                    tracing::info!(ticket = %run.ticket, "rerun waits for the running jobs");
                    ctx.store.meta_set(&key, &pr.head_sha).await?;
                }
                return Ok(());
            }
        }
    }
    let sha_key = format!("ci_fix_sha:{}", run.id);
    let say_key = format!("ci_say_pending:{}", run.id);
    let done_sha = ctx.store.meta_get(&sha_key).await?.unwrap_or_default();
    if let Some(at) = elsewhere {
        // a sha that had its fix round needs nothing more from anybody
        if done_sha != pr.head_sha {
            tell_elsewhere(ctx, run, pr, at).await?;
        }
        return Ok(());
    }
    let text = fix_text(&pr.head_sha);
    if done_sha == pr.head_sha {
        // this sha already had its fix round: only a say that found the worker busy retries
        if ctx.store.meta_get(&say_key).await?.as_deref() == Some(&pr.head_sha)
            && run.state == RunState::Running
            && run.host.is_none()
            && (ci_note_taken(ctx, run, &pr.head_sha).await?
                || ops::say_retry(ctx, &run_ref(run), &text).await?.outcome
                    != ops::SayOutcome::Inboxed)
        {
            ctx.store.meta_set(&say_key, "").await?;
        }
        return Ok(());
    }
    let names: Vec<&str> = failing.iter().map(|c| c.name.as_str()).collect();
    // a round counted before, whose note never reached the worker (`drop_untold_ci_note`)
    let paid = ctx.store.meta_get(&ci_paid_key(run.id)).await?.as_ref() == Some(&pr.head_sha);
    if !paid && run.fix_rounds >= cfg.checks.fix_max {
        if !ctx.store.was_notified(run.id, "ci").await? {
            raise_needs_owner(
                &ctx.hub,
                ctx.notifier.as_ref(),
                run,
                "ci",
                &format!(
                    "{} CI red after {} fix rounds: {}",
                    run.ticket,
                    run.fix_rounds,
                    names.join(", ")
                ),
            )
            .await?;
        }
        return Ok(());
    }
    let placed = run.host.is_some();
    // before anything is written: a host away costs nothing and the next poll retries
    if run.state == RunState::Review && host_away(ctx, run).await.is_some() {
        return Ok(());
    }
    // logs first: a forge error here changes nothing
    let mut doc = String::new();
    for c in &failing {
        doc.push_str(&format!("# {}\n\n", c.name));
        match c.job_id {
            Some(job) => {
                match forge.job_log_tail(repo, job, cfg.checks.log_lines).await {
                    Ok(tail) => {
                        doc.push_str(&format!("```\n{}\n```\n\n", redact(tail.trim_end())));
                    }
                    // GitHub has none for this job: the check is red all the same
                    Err(crate::Error::NotFound(_)) => doc.push_str("(log not available)\n\n"),
                    Err(e) => return Err(e),
                }
            }
            None => doc.push_str("(no job log: a commit status)\n\n"),
        }
    }
    let dir = Path::new(&run.run_dir);
    let file = dir.join("ci-failure.md");
    // the worker of a placed run cannot read the hub's file: the message carries it
    let message = match placed {
        true => with_content(&text, &doc),
        false => text,
    };
    std::fs::write(&file, doc).map_err(|e| crate::Error::Io {
        path: file.clone(),
        source: e,
    })?;
    // the pending relaunch replaces the worker: the text waits in the inbox for it
    let relaunching = placed
        && run.state == RunState::Running
        && ctx
            .store
            .meta_get(&ops::relaunch_retry_key(run.id))
            .await?
            .is_some();
    // said before the round is counted: a host away costs nothing and the next poll retries
    let mut undelivered = None;
    if placed && run.state == RunState::Running && !relaunching {
        match ops::say(ctx, &run_ref(run), &message).await {
            Ok(_) => {}
            Err(crate::Error::HostAway(_)) => return Ok(()),
            Err(e) if e.is_transient() => return Err(e),
            Err(e) => undelivered = Some(e),
        }
    }
    // a review run is relaunched below: held from the first note to the launch, so the inbox
    // pass cannot hand the note to the old worker
    let held = match run.state {
        RunState::Review => Some(ctx.run_locks.lock_for(run.id).lock_owned().await),
        _ => None,
    };
    if relaunching {
        leave_ci_note(ctx, run, &pr.head_sha, &message).await?;
    }
    if !placed {
        let see = format!(
            "CI is red on {}: see {}",
            sha7(&pr.head_sha),
            file.display()
        );
        match held {
            Some(_) => write_ci_note(ctx, run, &pr.head_sha, &see).await?,
            None => leave_ci_note(ctx, run, &pr.head_sha, &see).await?,
        }
    }
    let round = if paid {
        ctx.store.meta_delete(&ci_paid_key(run.id)).await?;
        run.fix_rounds
    } else {
        ctx.store.bump_fix_round(run.id).await?;
        run.fix_rounds + 1
    };
    ctx.store.meta_set(&sha_key, &pr.head_sha).await?;
    review::mark_ci_fix(ctx, run.id).await?;
    rep.fixes += 1;
    ctx.hub
        .emit(EventKind::CiFix.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &format!("fix round {round} on {}", names.join(", ")),
        ))
        .await?;
    // the host may have done part of it: never sent again on our own
    if let Some(e) = undelivered {
        raise_needs_owner(
            &ctx.hub,
            ctx.notifier.as_ref(),
            run,
            &format!("ci_say_refused/{}", sha7(&pr.head_sha)),
            &undelivered_text(&run.ticket, "CI fix", &e),
        )
        .await?;
    }
    match run.state {
        RunState::Running if !placed => {
            // kept once, however long the worker stays busy; the say types it from there
            leave_ci_note(ctx, run, &pr.head_sha, &message).await?;
            // the sha is already marked handled: a failed say must stay retryable
            let r = match ops::say_retry(ctx, &run_ref(run), &message).await {
                Ok(r) => r,
                Err(e) => {
                    ctx.store.meta_set(&say_key, &pr.head_sha).await?;
                    return Err(e);
                }
            };
            if r.outcome == ops::SayOutcome::Inboxed {
                ctx.store.meta_set(&say_key, &pr.head_sha).await?;
            }
        }
        RunState::Review => {
            ctx.store
                .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
                .await?;
            if let Err(e) = review::on_changes_asked(ctx, run.id).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "the reviewer was not abandoned");
            }
            write_ci_note(ctx, run, &pr.head_sha, &message).await?;
            ops::relaunch_or_fail_locked(ctx, run).await?;
        }
        _ => {}
    }
    Ok(())
}

/// The error of a placed run whose host nothing can be sent to now.
pub(crate) async fn host_away(ctx: &SpawnCtx, run: &RunRow) -> Option<crate::Error> {
    let (host, link) = (run.host.as_deref()?, ctx.link.get()?);
    link.ready(host)
        .await
        .err()
        .filter(|e| matches!(e, crate::Error::HostAway(_)))
}

/// The owner's text for a message to a worker host that is not sent again.
pub(crate) fn undelivered_text(ticket: &str, what: &str, e: &crate::Error) -> String {
    match e {
        crate::Error::HostUnclear(_) => {
            format!("{ticket} {what} may have arrived, look at the tab first: {e}")
        }
        crate::Error::HostRefused(_) => format!("{ticket} {what} not sent: {e}"),
        _ => format!("{ticket} {what} could not be sent, a retry cannot help: {e}"),
    }
}

/// The most of a file sent in a message to a worker host.
const HOST_TEXT_MAX: usize = 8 * 1024;
const CUT: &str = "(cut, read the rest on the pull request)";

/// `head`, a blank line and `content`, cut at a line end to [`HOST_TEXT_MAX`] bytes.
pub(crate) fn with_content(head: &str, content: &str) -> String {
    let content = content.trim_end();
    if content.len() <= HOST_TEXT_MAX {
        return format!("{head}\n\n{content}");
    }
    let mut end = HOST_TEXT_MAX - CUT.len() - 1;
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    let end = content[..end].rfind('\n').filter(|i| *i > 0).unwrap_or(end);
    format!("{head}\n\n{}\n{CUT}", &content[..end])
}

fn sha7(sha: &str) -> String {
    sha.chars().take(7).collect()
}

fn fix_text(sha: &str) -> String {
    format!(
        "CI is red on {}: read ci-failure.md in your run directory, fix, push, then set review again",
        sha7(sha)
    )
}

#[allow(clippy::too_many_arguments)]
async fn green(
    ctx: &SpawnCtx,
    forge: &dyn Forge,
    cfg: &Config,
    repo: &RepoRef,
    run: &RunRow,
    pr: &PrInfo,
    gate: Option<&crate::prloop::ReviewGate>,
    rep: &mut TickReport,
) -> Result<()> {
    // a run back at work keeps its old verdict: only review and closing runs are finished
    if !matches!(run.state, RunState::Review | RunState::Closing) {
        return Ok(());
    }
    let passed = run.verdict.as_deref().and_then(Verdict::parse) == Some(Verdict::Pass);
    if !passed || run.review_sha.as_deref() != Some(&pr.head_sha) {
        return Ok(());
    }
    match cfg.merge {
        Merge::Never => {
            if ctx
                .store
                .notify_once(run.id, &format!("ready:{}", pr.head_sha))
                .await?
            {
                let text = format!("ready to merge: PR #{}", pr.number);
                let reason = crate::reviewq::Reason::ReadyToMerge.as_str();
                let key = format!("ready:{}", pr.head_sha);
                if crate::link::worker::hub_notice(&*ctx.store, run.id, &key, reason, &text)
                    .await?
                    .is_some()
                {
                    return Ok(());
                }
                crate::reviewq::daemon_item(
                    &ctx.hub,
                    Some(run),
                    &run.project,
                    &run.ticket,
                    crate::reviewq::Reason::ReadyToMerge.as_str(),
                    &text,
                    Some(crate::reviewq::pr_url(repo, pr.number)),
                )
                .await?;
                if let Err(e) = ctx
                    .notifier
                    .notify(&format!("fleet: {} ready to merge", run.ticket), &text)
                {
                    tracing::warn!(error = %e, "ready to merge notification failed");
                }
            }
        }
        Merge::OnGreen => {
            // no merge on a review state that was not read this tick
            let Some(gate) = gate else {
                return Ok(());
            };
            if gate.approvals < cfg.pr.approvals || gate.changes_requested || gate.hold.is_some() {
                return Ok(());
            }
            let refused_key = format!("merge_refused:{}", run.id);
            if ctx.store.meta_get(&refused_key).await?.as_deref() == Some(&pr.head_sha) {
                // this sha was refused for a lasting reason: wait for a new push
                return Ok(());
            }
            match forge.merge(repo, pr.number, &pr.head_sha).await {
                Ok(()) => {}
                Err(crate::Error::MergeRefused(why)) => {
                    ctx.store.meta_set(&refused_key, &pr.head_sha).await?;
                    raise_needs_owner(
                        &ctx.hub,
                        ctx.notifier.as_ref(),
                        run,
                        "merge_refused",
                        &format!("PR #{} cannot be merged: {why}", pr.number),
                    )
                    .await?;
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
            ctx.store.set_merged_at(run.id).await?;
            rep.merged += 1;
            if run.verdict.as_deref().and_then(Verdict::parse) == Some(Verdict::Pass)
                && ctx.store.notify_once(run.id, "merged-done").await?
            {
                queue_done(ctx, run).await;
            }
            ctx.hub
                .emit(EventKind::Merged.new_event(
                    Some(&run.project),
                    Some(run.id),
                    Some(&run.ticket),
                    &format!("PR #{} merged", pr.number),
                ))
                .await?;
            ops::close(ctx, &run_ref(run), Verdict::Pass, Some("merged")).await?;
        }
    }
    Ok(())
}

/// The one client all projects share, and the token lookups that failed so far.
#[derive(Default)]
struct ForgeState {
    /// Provisional while `failed` has a lookup to try again: it came after that one failed.
    ready: Option<std::sync::Arc<dyn Forge>>,
    /// In the order they were first asked.
    failed: Vec<FailedToken>,
    /// No `op` read before this: 1Password was locked or missing.
    op_retry_at: i64,
}

struct FailedToken {
    /// The configured reference, `None` for `gh`.
    reference: Option<String>,
    /// A project that reads it.
    project: String,
    /// `None`: never.
    retry_at: Option<i64>,
}

impl ForgeState {
    fn fail(&mut self, reference: Option<String>, project: &str, retry_at: Option<i64>) {
        match self.failed.iter_mut().find(|f| f.reference == reference) {
            Some(f) => f.retry_at = retry_at,
            None => self.failed.push(FailedToken {
                reference,
                project: project.to_owned(),
                retry_at,
            }),
        }
    }
}

/// What one token resolution means for the checks task.
#[derive(Debug, PartialEq, Eq)]
pub enum TokenStep {
    Found(String),
    /// 1Password is locked: ask again at `retry_at`.
    Locked {
        retry_at: i64,
    },
    /// There is no `op` to run: ask again at `retry_at`.
    OpMissing {
        retry_at: i64,
    },
    /// A transient failure: ask again at `retry_at`.
    Retry {
        retry_at: i64,
    },
    /// No token configured and no `gh` to ask: checks stay off.
    Disabled,
}

/// The daemon's checks task: resolves the forge once, then ticks gated by `checks.poll`.
pub struct Runner {
    secrets: std::sync::Arc<Cached<OpCli>>,
    lock_sink: Option<std::sync::Arc<dyn LockSink>>,
    checker: Checker,
    forge: tokio::sync::Mutex<ForgeState>,
    busy: tokio::sync::Mutex<()>,
    /// References (`None`: `gh`) whose failure was warned about and that did not work since.
    token_warned: Mutex<BTreeSet<Option<String>>>,
    /// Clock seconds of the last review queue sync (throttle).
    last_sync: std::sync::Mutex<Option<i64>>,
}

impl Default for Runner {
    fn default() -> Self {
        Runner {
            secrets: std::sync::Arc::new(Cached::new(OpCli::from_env())),
            lock_sink: None,
            checker: Checker::default(),
            forge: tokio::sync::Mutex::new(ForgeState::default()),
            token_warned: Mutex::default(),
            busy: tokio::sync::Mutex::new(()),
            last_sync: std::sync::Mutex::new(None),
        }
    }
}

/// At most one review queue sync per this many seconds: it costs one GitHub call per queued PR.
const REVIEW_SYNC_EVERY: i64 = 300;

impl Runner {
    pub fn new() -> Runner {
        Runner::default()
    }

    /// Route "1Password is locked" to a daemon-wide sink (the single `op_locked` alert)
    /// instead of one `1password` needs-owner alert per run.
    pub fn with_lock_sink(mut self, sink: std::sync::Arc<dyn LockSink>) -> Runner {
        // the secrets layer reports every answer from `op`, which is what clears the alert
        self.secrets = std::sync::Arc::new(Cached::new(OpCli::from_env().with_sink(sink.clone())));
        self.lock_sink = Some(sink);
        self
    }

    /// Use the daemon-wide 1Password cache (also read by the tracker opener) and report locks
    /// to `sink`: one cache means one lock verdict, so an unlock cannot flap back into a
    /// second alert.
    pub fn with_shared_secrets(
        mut self,
        secrets: std::sync::Arc<Cached<OpCli>>,
        sink: std::sync::Arc<dyn LockSink>,
    ) -> Runner {
        self.secrets = secrets;
        self.lock_sink = Some(sink);
        self
    }

    /// Drop the cached token so the next resolve asks 1Password again; call after a GitHub
    /// auth error so a cached value or lock cannot outlive the real state.
    pub fn invalidate_token(&self) {
        self.secrets.invalidate_all();
    }

    /// Drop the cached token and the client: the next `forge` call resolves them again. Call
    /// after a GitHub auth error.
    pub async fn invalidate_forge(&self) {
        self.invalidate_token();
        *self.forge.lock().await = ForgeState::default();
    }

    /// Resolve the GitHub token and say what to do next. Only a setup with no token configured
    /// and no `gh` disables checks; every failed lookup is retried after `poll`. Tells the lock sink when the vault is locked; unlock news comes
    /// from the secrets layer (`OpCli::with_sink`).
    pub async fn token_step(&self, cfg: &Config, now: i64) -> TokenStep {
        let retry_at = now + (cfg.checks.poll.as_secs() as i64).max(1);
        let reference = cfg.github.token.clone();
        let configured = reference.is_some();
        let key = reference.clone();
        let src = self.secrets.clone();
        let r = tokio::task::spawn_blocking(move || {
            let r = secrets::github_token(&*src, reference.as_deref());
            let none = r.is_err() && reference.is_none() && secrets::gh_missing();
            (r, none)
        })
        .await;
        let (r, no_source) = match r {
            Ok((r, none)) => (Ok(r), none),
            Err(e) => (Err(e), false),
        };
        match r {
            Ok(Ok(t)) => {
                self.token_warned.lock().unwrap().remove(&key);
                TokenStep::Found(t)
            }
            Ok(Err(SecretError::Locked)) => {
                if let Some(sink) = &self.lock_sink {
                    sink.op_locked();
                }
                TokenStep::Locked { retry_at }
            }
            Ok(Err(SecretError::OpMissing)) => {
                if let Some(sink) = &self.lock_sink {
                    sink.op_missing();
                }
                TokenStep::OpMissing { retry_at }
            }
            Ok(Err(_)) if no_source => {
                tracing::warn!(
                    "PR checks disabled: no GitHub token (set [github] token or run gh auth login)"
                );
                TokenStep::Disabled
            }
            Ok(Err(e @ (SecretError::NotARef(_) | SecretError::Missing(_)))) => {
                let text = if configured {
                    format!(
                        "PR checks: the configured [github] token reference failed, will retry: {e}"
                    )
                } else {
                    "PR checks: no GitHub token, will retry (set [github] token or run gh auth login)"
                        .to_string()
                };
                // said once: a setup that stays broken is asked again every poll
                if self.token_warned.lock().unwrap().insert(key) {
                    tracing::warn!("{text}");
                } else {
                    tracing::debug!("{text}");
                }
                TokenStep::Retry { retry_at }
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "PR checks: could not resolve the GitHub token, will retry");
                TokenStep::Retry { retry_at }
            }
            Err(e) => {
                tracing::warn!(error = %e, "PR checks: token lookup task failed, will retry");
                TokenStep::Retry { retry_at }
            }
        }
    }

    /// One pass; skipped when the previous one still runs.
    pub async fn run_once(&self, ctx: &SpawnCtx) {
        let Ok(_busy) = self.busy.try_lock() else {
            return;
        };
        let runs = match ctx
            .store
            .list_runs(RunFilter {
                kind: Some(RunKind::Work),
                open_only: true,
                ..Default::default()
            })
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "checks: could not list runs");
                return;
            }
        };
        // a review that waited for a rebase needs neither checks nor a forge
        for run in runs.iter().filter(|r| r.merged_at.is_none()) {
            let cfg = (ctx.cfg_for)(&run.project);
            if let Err(e) = Box::pin(review::fulfil_owed(ctx, run.id)).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "queueing an owed review failed");
            }
            if let Err(e) = review::resume_deferred(ctx, &cfg, run).await {
                tracing::warn!(ticket = %run.ticket, error = %e, "resuming a waiting review failed");
            }
        }
        let first = runs.iter().find(|r| {
            matches!(
                r.state,
                RunState::Running | RunState::Review | RunState::Closing
            ) && (ctx.cfg_for)(&r.project).checks.enabled
        });
        // a PR may merge after the last open run was closed: its ticket is not done yet
        let closed = closed_to_watch(ctx).await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, "checks: could not list closed runs");
            Vec::new()
        });
        // the review queue sync needs a forge even when no run is open (C21)
        let now = ctx.clock.now().as_second();
        let sync_due = self
            .last_sync
            .lock()
            .expect("last_sync lock")
            .is_none_or(|t| now - t >= REVIEW_SYNC_EVERY);
        let sync_project =
            if sync_due && first.is_none() && crate::reviewq::sync::has_work(&*ctx.store).await {
                ctx.store
                    .list_review_items(crate::store::ReviewFilter {
                        states: vec![
                            crate::store::ReviewState::Pending,
                            crate::store::ReviewState::Changes,
                        ],
                        ..Default::default()
                    })
                    .await
                    .ok()
                    .and_then(|v| {
                        v.into_iter()
                            .find(|i| i.kind == crate::store::ReviewKind::Pr)
                    })
                    .map(|i| i.project)
            } else {
                None
            };
        let watched = first.is_some() || !closed.is_empty();
        let open = runs.iter().filter(|r| {
            matches!(
                r.state,
                RunState::Running | RunState::Review | RunState::Closing
            ) && (ctx.cfg_for)(&r.project).checks.enabled
        });
        // one project without a usable token must not stop the others: ask each in turn
        let projects = open.chain(&closed).map(|r| &r.project).chain(&sync_project);
        let mut forge = None;
        for project in projects {
            let alert = first.filter(|r| r.project == *project);
            forge = self.forge(ctx, project, alert).await;
            if forge.is_some() {
                break;
            }
        }
        let Some(forge) = forge else {
            return;
        };
        if watched {
            match self.checker.tick(ctx, forge.as_ref()).await {
                Ok(rep) if rep.auth_failed => {
                    // re-read the token from 1Password and rebuild the client on the next pass
                    self.invalidate_forge().await;
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "checks tick failed"),
            }
        }
        if !sync_due {
            return;
        }
        *self.last_sync.lock().expect("last_sync lock") = Some(now);
        match crate::reviewq::sync::pass(&*ctx.store, forge.as_ref()).await {
            Ok(0) => {}
            Ok(_) => crate::reviewq::changed(&ctx.hub, "").await,
            Err(e) => tracing::warn!(error = %e, "review sync failed"),
        }
    }

    /// The shared GitHub client: resolved once from a project's effective config and kept,
    /// so the checks tick, `review add` and `review sync` read the token (and ask 1Password)
    /// once. One found after another lookup failed is provisional: the failed ones are asked
    /// again after their pause and take over when they work. `first` only names the run to
    /// alert for when no daemon-wide lock sink is set.
    pub async fn forge(
        &self,
        ctx: &SpawnCtx,
        project: &str,
        first: Option<&RunRow>,
    ) -> Option<std::sync::Arc<dyn Forge>> {
        let mut g = self.forge.lock().await;
        if g.ready.is_none() {
            self.look_up(ctx, &mut g, project, first).await;
        } else {
            let now = ctx.clock.now().as_second();
            let due: Vec<String> = g
                .failed
                .iter()
                .filter(|f| f.retry_at.is_some_and(|t| now >= t))
                .map(|f| f.project.clone())
                .collect();
            for project in due {
                if self.look_up(ctx, &mut g, &project, None).await {
                    break;
                }
            }
        }
        g.ready.clone()
    }

    /// Ask for the token of `project`, unless its reference waits for a retry. True when it
    /// gave the client now in `g`.
    async fn look_up(
        &self,
        ctx: &SpawnCtx,
        g: &mut ForgeState,
        project: &str,
        first: Option<&RunRow>,
    ) -> bool {
        let now = ctx.clock.now().as_second();
        let cfg = (ctx.cfg_for)(project);
        let key = cfg.github.token.clone();
        // a config that changed its reference has nothing to wait for under the old one
        g.failed
            .retain(|f| f.project != project || f.reference == key);
        let waits = g
            .failed
            .iter()
            .any(|f| f.reference == key && f.retry_at.is_none_or(|t| now < t));
        if waits || (key.is_some() && now < g.op_retry_at) {
            return false;
        }
        match self.token_step(&cfg, now).await {
            TokenStep::Found(t) => {
                let api = std::env::var("FLEET_GITHUB_API").ok();
                match crate::forge::GithubForge::new(api.as_deref(), &t) {
                    Ok(f) => {
                        g.ready = Some(std::sync::Arc::new(f));
                        // what was asked after this one no longer matters
                        if let Some(i) = g.failed.iter().position(|f| f.reference == key) {
                            g.failed.truncate(i);
                        }
                        true
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "checks disabled: could not build the GitHub client");
                        g.fail(key, project, None);
                        false
                    }
                }
            }
            TokenStep::Locked { retry_at } => {
                g.op_retry_at = retry_at;
                g.fail(key, project, Some(retry_at));
                if self.lock_sink.is_none()
                    && let Some(first) = first
                    && !ctx
                        .store
                        .was_notified(first.id, "1password")
                        .await
                        .unwrap_or(true)
                    && let Err(e) = raise_needs_owner(
                        &ctx.hub,
                        ctx.notifier.as_ref(),
                        first,
                        "1password",
                        "1Password locked: cannot read the GitHub token, PR checks wait",
                    )
                    .await
                {
                    tracing::warn!(error = %e, "could not raise the 1Password alert");
                }
                false
            }
            TokenStep::OpMissing { retry_at } => {
                g.op_retry_at = retry_at;
                g.fail(key, project, Some(retry_at));
                if self.lock_sink.is_none()
                    && let Some(first) = first
                    && !ctx
                        .store
                        .was_notified(first.id, "op_missing")
                        .await
                        .unwrap_or(true)
                    && let Err(e) = raise_needs_owner(
                        &ctx.hub,
                        ctx.notifier.as_ref(),
                        first,
                        "op_missing",
                        secrets::OP_NOT_FOUND,
                    )
                    .await
                {
                    tracing::warn!(error = %e, "could not raise the missing `op` alert");
                }
                false
            }
            TokenStep::Retry { retry_at } => {
                g.fail(key, project, Some(retry_at));
                false
            }
            TokenStep::Disabled => {
                g.fail(key, project, None);
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Checker;

    #[test]
    fn a_poll_error_is_new_until_it_repeats() {
        let c = Checker::new();
        assert!(c.first_failure(1, "a"));
        assert!(!c.first_failure(1, "a"));
        assert!(c.first_failure(2, "a"));
        assert!(c.first_failure(1, "b"));
        assert!(c.first_failure(1, "a"));
        c.warned.lock().unwrap().remove(&1);
        assert!(c.first_failure(1, "a"));
    }
}
