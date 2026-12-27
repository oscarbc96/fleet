//! Talking to the code forge (GitHub) about a run's pull request: find it, read its checks,
//! rerun failed jobs, merge. The daemon uses [`Forge`]; [`github::GithubForge`] is the real one
//! and [`fake::FakeForge`] the scripted one for tests.

use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Result;

pub mod fake;
pub mod github;

pub use fake::FakeForge;
pub use github::GithubForge;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RepoRef {
    pub owner: String,
    pub name: String,
}

impl RepoRef {
    /// `git@github.com:o/n.git`, `ssh://git@github.com/o/n`, `https://github.com/o/n(.git)`.
    /// Any other host gives `None`, so the run is not watched.
    pub fn from_remote(url: &str) -> Option<RepoRef> {
        let url = url.trim();
        let path = if let Some(p) = url.strip_prefix("git@github.com:") {
            p
        } else {
            let rest = url
                .strip_prefix("https://")
                .or_else(|| url.strip_prefix("http://"))
                .or_else(|| url.strip_prefix("ssh://"))
                .or_else(|| url.strip_prefix("git://"))?;
            // drop credentials, then require the exact host
            let rest = rest.rsplit_once('@').map_or(rest, |(_, r)| r);
            let (host, path) = rest.split_once('/')?;
            if host != "github.com" {
                return None;
            }
            path
        };
        let path = path.trim_matches('/');
        let path = path.strip_suffix(".git").unwrap_or(path);
        let (owner, name) = path.split_once('/')?;
        if owner.is_empty() || name.is_empty() || name.contains('/') {
            return None;
        }
        Some(RepoRef {
            owner: owner.into(),
            name: name.into(),
        })
    }
}

impl fmt::Display for RepoRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.owner, self.name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckState {
    Pending,
    Green,
    Red,
    Cancelled,
}

impl CheckState {
    pub fn as_str(self) -> &'static str {
        match self {
            CheckState::Pending => "pending",
            CheckState::Green => "green",
            CheckState::Red => "red",
            CheckState::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Option<CheckState> {
        match s {
            "pending" => Some(CheckState::Pending),
            "green" => Some(CheckState::Green),
            "red" => Some(CheckState::Red),
            "cancelled" => Some(CheckState::Cancelled),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckRun {
    pub id: u64,
    pub name: String,
    pub state: CheckState,
    pub conclusion: Option<String>,
    pub job_id: Option<u64>,
    pub workflow_run_id: Option<u64>,
}

impl CheckRun {
    /// A check run read from GitHub: `status` (`queued`, `in_progress`, `completed`) and the
    /// conclusion once completed.
    pub fn classify(status: &str, conclusion: Option<&str>) -> CheckState {
        if status != "completed" {
            return CheckState::Pending;
        }
        match conclusion {
            None => CheckState::Pending,
            Some("success" | "neutral" | "skipped") => CheckState::Green,
            Some("cancelled" | "timed_out" | "startup_failure" | "stale") => CheckState::Cancelled,
            // failure, action_required and anything unknown
            Some(_) => CheckState::Red,
        }
    }

    /// Infrastructure failure: the job did not run to a verdict (rerun-eligible).
    pub fn is_infra(&self) -> bool {
        self.state == CheckState::Cancelled
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrInfo {
    pub number: u64,
    pub head_sha: String,
    pub base: String,
    pub merged: bool,
    pub open: bool,
}

/// Where a pull request stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrState {
    Open,
    Merged,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReviewState {
    Approved,
    ChangesRequested,
    Commented,
    Dismissed,
    Pending,
}

/// A submitted (or pending) review of a pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Review {
    pub id: u64,
    pub user: String,
    pub user_is_bot: bool,
    pub state: ReviewState,
    pub body: String,
    pub commit_id: String,
    pub submitted_at: Option<jiff::Timestamp>,
    pub url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NoteKind {
    ReviewComment,
    IssueComment,
}

/// A comment on a pull request: inline (review comment) or on the conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrNote {
    pub id: u64,
    pub kind: NoteKind,
    pub user: String,
    pub user_is_bot: bool,
    pub body: String,
    pub created_at: jiff::Timestamp,
    pub url: String,
    pub commit_id: Option<String>,
    pub path: Option<String>,
    pub line: Option<u64>,
}

/// What asking to rerun the failed jobs of a workflow run came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rerun {
    Started,
    /// Refused: another job of that workflow run is still going. Nothing was rerun.
    StillRunning,
}

#[async_trait]
pub trait Forge: Send + Sync {
    async fn pr_for_branch(&self, repo: &RepoRef, branch: &str) -> Result<Option<PrInfo>>;
    /// Check runs plus legacy commit statuses of `sha`.
    async fn checks(&self, repo: &RepoRef, sha: &str) -> Result<Vec<CheckRun>>;
    /// Required check names of the base branch; `None` when it has no protection (every check
    /// counts).
    async fn required(&self, repo: &RepoRef, base: &str) -> Result<Option<Vec<String>>>;
    async fn job_log_tail(&self, repo: &RepoRef, job_id: u64, lines: usize) -> Result<String>;
    async fn rerun_failed(&self, repo: &RepoRef, workflow_run_id: u64) -> Result<Rerun>;
    /// Squash-merge `pr`; the forge sends `sha` so GitHub refuses a moved head. The head branch
    /// is deleted afterwards unless it is the base.
    async fn merge(&self, repo: &RepoRef, pr: u64, sha: &str) -> Result<()>;
    async fn pr_title(&self, repo: &RepoRef, pr: u64) -> Result<String>;
    async fn pr_state(&self, repo: &RepoRef, pr: u64) -> Result<PrState>;
    async fn repo_is_public(&self, repo: &RepoRef) -> Result<bool>;
    /// All reviews of `pr`, oldest first.
    async fn reviews(&self, repo: &RepoRef, pr: u64) -> Result<Vec<Review>>;
    /// Inline review comments created at or after `since`.
    async fn review_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>>;
    /// Conversation comments created at or after `since`.
    async fn issue_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>>;
    /// Login of the token's user (one request per forge).
    async fn viewer(&self) -> Result<String>;
    /// Logins of the members of team `team` (slug) of `org`.
    async fn team_members(&self, org: &str, team: &str) -> Result<Vec<String>>;
}

/// Pick the final summary of a set of checks. `ignore` applies only to checks that are not
/// required; a required check is never ignored. A required name with no run yet is `Pending`.
/// Precedence: `Red`, then `Pending`, then any `Cancelled`, else `Green`. No checks at all is
/// `Pending` (a fresh push has none yet).
pub fn summarize(runs: &[CheckRun], required: Option<&[String]>, ignore: &[String]) -> CheckState {
    let mut states: Vec<CheckState> = Vec::new();
    // protection with an empty required list says nothing: every check counts
    match required.filter(|r| !r.is_empty()) {
        Some(req) => {
            for name in req {
                let of_name: Vec<&CheckRun> = runs.iter().filter(|r| &r.name == name).collect();
                if of_name.is_empty() {
                    states.push(CheckState::Pending);
                }
                states.extend(of_name.iter().map(|r| r.state));
            }
        }
        None => {
            states.extend(
                runs.iter()
                    .filter(|r| !ignore.contains(&r.name))
                    .map(|r| r.state),
            );
            if states.is_empty() {
                return CheckState::Pending;
            }
        }
    }
    if states.contains(&CheckState::Red) {
        CheckState::Red
    } else if states.contains(&CheckState::Pending) {
        CheckState::Pending
    } else if states.contains(&CheckState::Cancelled) {
        CheckState::Cancelled
    } else {
        CheckState::Green
    }
}
