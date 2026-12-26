//! Scripted [`Forge`] for tests: set what it answers, read back what it was asked.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;

use super::{CheckRun, Forge, NoteKind, PrInfo, PrNote, PrState, RepoRef, Rerun, Review};
use crate::{Error, Result};

#[derive(Default)]
struct Inner {
    pr: Option<PrInfo>,
    branch_prs: HashMap<String, PrInfo>,
    checks: Vec<CheckRun>,
    required: Option<Vec<String>>,
    logs: HashMap<u64, String>,
    fail: bool,
    rerun_running: bool,
    unauthorized: bool,
    titles: HashMap<u64, String>,
    states: HashMap<u64, PrState>,
    public: bool,
    refuse_merge: Option<String>,
    calls: Vec<String>,
    reviews: HashMap<(String, u64), Vec<Review>>,
    notes: HashMap<(String, u64), Vec<PrNote>>,
    review_errors: HashMap<(String, u64), Error>,
    viewer: String,
    viewer_read: bool,
    fail_notes: Option<Error>,
    fail_viewer: Option<String>,
    teams: HashMap<(String, String), Vec<String>>,
}

#[derive(Default)]
pub struct FakeForge(Mutex<Inner>);

impl FakeForge {
    pub fn new() -> FakeForge {
        FakeForge::default()
    }

    fn with<R>(&self, f: impl FnOnce(&mut Inner) -> R) -> R {
        f(&mut self.0.lock().expect("fake forge lock"))
    }

    pub fn set_pr(&self, pr: Option<PrInfo>) {
        self.with(|i| i.pr = pr);
    }

    /// The PR of one branch; branches without one answer `set_pr`.
    pub fn set_branch_pr(&self, branch: &str, pr: PrInfo) {
        self.with(|i| {
            i.branch_prs.insert(branch.into(), pr);
        });
    }

    /// Refuse reruns because the workflow run is still going.
    pub fn set_rerun_running(&self, running: bool) {
        self.with(|i| i.rerun_running = running);
    }

    pub fn set_checks(&self, checks: Vec<CheckRun>) {
        self.with(|i| i.checks = checks);
    }

    pub fn set_required(&self, required: Option<Vec<String>>) {
        self.with(|i| i.required = required);
    }

    pub fn set_log(&self, job: u64, log: &str) {
        self.with(|i| {
            i.logs.insert(job, log.into());
        });
    }

    /// `merge` is refused for a lasting reason with this message.
    pub fn set_merge_refused(&self, why: Option<&str>) {
        self.with(|i| i.refuse_merge = why.map(str::to_owned));
    }

    /// Every call fails as a 401 (a stale token).
    pub fn set_unauthorized(&self, on: bool) {
        self.with(|i| i.unauthorized = on);
    }

    pub fn set_pr_title(&self, pr: u64, title: &str) {
        self.with(|i| {
            i.titles.insert(pr, title.into());
        });
    }

    /// Unset PRs read as `Open`.
    pub fn set_pr_state(&self, pr: u64, state: PrState) {
        self.with(|i| {
            i.states.insert(pr, state);
        });
    }

    pub fn set_public(&self, public: bool) {
        self.with(|i| i.public = public);
    }

    /// Every call errors (network, 5xx, rate limit).
    pub fn set_failing(&self, fail: bool) {
        self.with(|i| i.fail = fail);
    }

    pub fn set_reviews(&self, repo: &RepoRef, pr: u64, reviews: Vec<Review>) {
        self.with(|i| {
            i.reviews.insert((repo.to_string(), pr), reviews);
        });
    }

    /// Add a comment; `note.kind` says whether it is inline or on the conversation.
    pub fn push_note(&self, repo: &RepoRef, pr: u64, note: PrNote) {
        self.with(|i| {
            i.notes
                .entry((repo.to_string(), pr))
                .or_default()
                .push(note)
        });
    }

    pub fn set_viewer(&self, login: &str) {
        self.with(|i| {
            i.viewer = login.into();
            i.viewer_read = false;
        });
    }

    /// `viewer` fails with `err` (`None` clears it).
    pub fn fail_viewer(&self, err: Option<Error>) {
        self.with(|i| i.fail_viewer = err.map(|e| e.to_string()));
    }

    /// Replace the comments of a PR (an edit on the host).
    pub fn set_notes(&self, repo: &RepoRef, pr: u64, notes: Vec<PrNote>) {
        self.with(|i| {
            i.notes.insert((repo.to_string(), pr), notes);
        });
    }

    pub fn set_team(&self, org: &str, team: &str, members: Vec<String>) {
        self.with(|i| {
            i.teams.insert((org.into(), team.into()), members);
        });
    }

    /// `reviews` of this PR fails with `err` until set again.
    pub fn fail_reviews(&self, repo: &RepoRef, pr: u64, err: Error) {
        self.with(|i| {
            i.review_errors.insert((repo.to_string(), pr), err);
        });
    }

    /// Both comment lists fail with `err` (`None` clears it).
    pub fn fail_notes(&self, err: Option<Error>) {
        self.with(|i| i.fail_notes = err);
    }

    fn notes_error(&self) -> Result<()> {
        self.with(|i| match &i.fail_notes {
            Some(Error::RateLimited { until }) => Err(Error::RateLimited { until: *until }),
            Some(e) => Err(Error::Other(e.to_string())),
            None => Ok(()),
        })
    }

    /// `reviews` of this PR works again.
    pub fn clear_fail_reviews(&self, repo: &RepoRef, pr: u64) {
        self.with(|i| {
            i.review_errors.remove(&(repo.to_string(), pr));
        });
    }

    fn notes_of(
        &self,
        repo: &RepoRef,
        pr: u64,
        kind: NoteKind,
        since: Option<jiff::Timestamp>,
    ) -> Vec<PrNote> {
        self.with(|i| {
            i.notes
                .get(&(repo.to_string(), pr))
                .into_iter()
                .flatten()
                .filter(|n| n.kind == kind && since.is_none_or(|s| n.created_at >= s))
                .cloned()
                .collect()
        })
    }

    /// `"<method> <args>"` lines in call order.
    pub fn calls(&self) -> Vec<String> {
        self.with(|i| i.calls.clone())
    }

    pub fn count(&self, method: &str) -> usize {
        self.with(|i| {
            i.calls
                .iter()
                .filter(|c| c.split(' ').next() == Some(method))
                .count()
        })
    }

    fn record(&self, call: String) -> Result<()> {
        self.with(|i| {
            i.calls.push(call);
            if i.unauthorized {
                Err(Error::Unauthorized(
                    "fake forge: 401 Bad credentials".into(),
                ))
            } else if i.fail {
                Err(Error::Other("fake forge: unavailable".into()))
            } else {
                Ok(())
            }
        })
    }
}

#[async_trait]
impl Forge for FakeForge {
    async fn pr_for_branch(&self, repo: &RepoRef, branch: &str) -> Result<Option<PrInfo>> {
        self.record(format!("pr_for_branch {repo} {branch}"))?;
        Ok(self.with(|i| i.branch_prs.get(branch).or(i.pr.as_ref()).cloned()))
    }

    async fn checks(&self, repo: &RepoRef, sha: &str) -> Result<Vec<CheckRun>> {
        self.record(format!("checks {repo} {sha}"))?;
        Ok(self.with(|i| i.checks.clone()))
    }

    async fn required(&self, repo: &RepoRef, base: &str) -> Result<Option<Vec<String>>> {
        self.record(format!("required {repo} {base}"))?;
        Ok(self.with(|i| i.required.clone()))
    }

    async fn job_log_tail(&self, repo: &RepoRef, job_id: u64, lines: usize) -> Result<String> {
        self.record(format!("job_log_tail {repo} {job_id} {lines}"))?;
        Ok(self.with(|i| i.logs.get(&job_id).cloned().unwrap_or_default()))
    }

    async fn rerun_failed(&self, repo: &RepoRef, workflow_run_id: u64) -> Result<Rerun> {
        self.record(format!("rerun_failed {repo} {workflow_run_id}"))?;
        Ok(match self.with(|i| i.rerun_running) {
            true => Rerun::StillRunning,
            false => Rerun::Started,
        })
    }

    async fn merge(&self, repo: &RepoRef, pr: u64, sha: &str) -> Result<()> {
        self.record(format!("merge {repo} {pr} {sha}"))?;
        if let Some(why) = self.with(|i| i.refuse_merge.clone()) {
            return Err(Error::MergeRefused(why));
        }
        self.with(|i| {
            if let Some(p) = i.pr.as_mut() {
                p.merged = true;
                p.open = false;
            }
        });
        Ok(())
    }

    async fn pr_title(&self, repo: &RepoRef, pr: u64) -> Result<String> {
        self.record(format!("pr_title {repo} {pr}"))?;
        Ok(self.with(|i| i.titles.get(&pr).cloned().unwrap_or_default()))
    }

    async fn pr_state(&self, repo: &RepoRef, pr: u64) -> Result<PrState> {
        self.record(format!("pr_state {repo} {pr}"))?;
        Ok(self.with(|i| i.states.get(&pr).copied().unwrap_or(PrState::Open)))
    }

    async fn repo_is_public(&self, repo: &RepoRef) -> Result<bool> {
        self.record(format!("repo_is_public {repo}"))?;
        Ok(self.with(|i| i.public))
    }

    async fn reviews(&self, repo: &RepoRef, pr: u64) -> Result<Vec<Review>> {
        self.record(format!("reviews {repo} {pr}"))?;
        self.with(|i| match i.review_errors.get(&(repo.to_string(), pr)) {
            Some(Error::Unauthorized(m)) => Err(Error::Unauthorized(m.clone())),
            Some(Error::RateLimited { until }) => Err(Error::RateLimited { until: *until }),
            Some(e) => Err(Error::Other(e.to_string())),
            None => Ok(i
                .reviews
                .get(&(repo.to_string(), pr))
                .cloned()
                .unwrap_or_default()),
        })
    }

    async fn review_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>> {
        self.record(format!("review_comments {repo} {pr}"))?;
        self.notes_error()?;
        Ok(self.notes_of(repo, pr, NoteKind::ReviewComment, since))
    }

    async fn issue_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>> {
        self.record(format!("issue_comments {repo} {pr}"))?;
        self.notes_error()?;
        Ok(self.notes_of(repo, pr, NoteKind::IssueComment, since))
    }

    async fn viewer(&self) -> Result<String> {
        // like the real forge: one request, then cached
        if self.with(|i| i.viewer_read) {
            return Ok(self.with(|i| i.viewer.clone()));
        }
        self.record("viewer".into())?;
        if let Some(why) = self.with(|i| i.fail_viewer.clone()) {
            return Err(Error::Other(why));
        }
        Ok(self.with(|i| {
            i.viewer_read = true;
            i.viewer.clone()
        }))
    }

    async fn team_members(&self, org: &str, team: &str) -> Result<Vec<String>> {
        self.record(format!("team_members {org} {team}"))?;
        Ok(self.with(|i| {
            i.teams
                .get(&(org.to_string(), team.to_string()))
                .cloned()
                .unwrap_or_default()
        }))
    }
}
