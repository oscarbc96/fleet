//! [`Forge`] on the GitHub REST API through octocrab (personal token, optional base URL for
//! tests). Raw routes with local response types: only the fields fleet reads.

use async_trait::async_trait;
use octocrab::Octocrab;
use serde::Deserialize;

use super::{CheckRun, CheckState, Forge, PrInfo, PrState, RepoRef};
use crate::{Error, Result};

pub struct GithubForge {
    api: Octocrab,
    /// The 403 on branch protection is logged once, not on every poll.
    warned_forbidden: std::sync::atomic::AtomicBool,
}

fn fail(what: &str, e: octocrab::Error) -> Error {
    // octocrab errors carry the HTTP status and GitHub's message, never the token
    let detail = match &e {
        octocrab::Error::GitHub { source, .. } => {
            format!("{} {}", source.status_code.as_u16(), source.message)
        }
        other => other.to_string(),
    };
    let msg = format!("github {what}: {detail}");
    match &e {
        octocrab::Error::GitHub { source, .. } if source.status_code.as_u16() == 401 => {
            Error::Unauthorized(msg)
        }
        _ => Error::Other(msg),
    }
}

fn is_not_found(e: &octocrab::Error) -> bool {
    matches!(e, octocrab::Error::GitHub { source, .. } if source.status_code.as_u16() == 404)
}

fn is_forbidden(e: &octocrab::Error) -> bool {
    matches!(e, octocrab::Error::GitHub { source, .. } if source.status_code.as_u16() == 403)
}

/// 405 (not mergeable) and 409 (head moved): retrying the same sha cannot help.
fn is_merge_refusal(e: &octocrab::Error) -> bool {
    matches!(e, octocrab::Error::GitHub { source, .. } if matches!(source.status_code.as_u16(), 405 | 409))
}

#[derive(Deserialize)]
struct PullHead {
    sha: String,
    #[serde(rename = "ref")]
    name: String,
}

#[derive(Deserialize)]
struct PullBase {
    #[serde(rename = "ref")]
    name: String,
}

#[derive(Deserialize)]
struct Pull {
    number: u64,
    state: String,
    #[serde(default)]
    merged_at: Option<String>,
    head: PullHead,
    base: PullBase,
}

#[derive(Deserialize)]
struct PullView {
    #[serde(default)]
    title: String,
    state: String,
    #[serde(default)]
    merged_at: Option<String>,
}

#[derive(Deserialize)]
struct RepoView {
    #[serde(default)]
    private: bool,
}

#[derive(Deserialize)]
struct CheckRuns {
    #[serde(default)]
    check_runs: Vec<ApiCheckRun>,
}

#[derive(Deserialize)]
struct ApiCheckRun {
    id: u64,
    name: String,
    status: String,
    conclusion: Option<String>,
    #[serde(default)]
    details_url: Option<String>,
}

#[derive(Deserialize)]
struct CombinedStatus {
    #[serde(default)]
    statuses: Vec<ApiStatus>,
}

#[derive(Deserialize)]
struct ApiStatus {
    id: u64,
    context: String,
    state: String,
}

#[derive(Deserialize)]
struct Protection {
    #[serde(default)]
    contexts: Vec<String>,
    #[serde(default)]
    checks: Vec<ProtectionCheck>,
}

#[derive(Deserialize)]
struct ProtectionCheck {
    context: String,
}

/// `.../actions/runs/<run>/job/<job>` gives the workflow run of a check run.
fn workflow_run_of(details_url: &str) -> Option<u64> {
    let rest = details_url.split("/actions/runs/").nth(1)?;
    rest.split('/').next()?.parse().ok()
}

impl GithubForge {
    /// `base` overrides `https://api.github.com` (tests); the token is only held in memory.
    pub fn new(base: Option<&str>, token: &str) -> Result<GithubForge> {
        let mut b = Octocrab::builder().personal_token(token.to_owned());
        if let Some(base) = base.filter(|b| !b.is_empty()) {
            b = b
                .base_uri(base)
                .map_err(|e| Error::Other(format!("bad GitHub API url: {e}")))?;
        }
        let api = b
            .build()
            .map_err(|e| Error::Other(format!("github client: {e}")))?;
        Ok(GithubForge {
            api,
            warned_forbidden: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn path(repo: &RepoRef, rest: &str) -> String {
        format!("/repos/{}/{}/{rest}", repo.owner, repo.name)
    }
}

#[async_trait]
impl Forge for GithubForge {
    async fn pr_for_branch(&self, repo: &RepoRef, branch: &str) -> Result<Option<PrInfo>> {
        let head = format!("{}:{branch}", repo.owner);
        let pulls: Vec<Pull> = self
            .api
            .get(
                Self::path(repo, "pulls"),
                Some(&[("head", head.as_str()), ("state", "all")]),
            )
            .await
            .map_err(|e| fail("list pulls", e))?;
        // an open PR wins over older closed ones of the same branch
        let pick = pulls
            .iter()
            .find(|p| p.state == "open")
            .or_else(|| pulls.first());
        Ok(pick.map(|p| PrInfo {
            number: p.number,
            head_sha: p.head.sha.clone(),
            base: p.base.name.clone(),
            merged: p.merged_at.is_some(),
            open: p.state == "open",
        }))
    }

    async fn checks(&self, repo: &RepoRef, sha: &str) -> Result<Vec<CheckRun>> {
        let runs: CheckRuns = self
            .api
            .get(
                Self::path(repo, &format!("commits/{sha}/check-runs")),
                Some(&[("per_page", "100")]),
            )
            .await
            .map_err(|e| fail("check runs", e))?;
        let mut out: Vec<CheckRun> = runs
            .check_runs
            .into_iter()
            .map(|r| {
                let state = CheckRun::classify(&r.status, r.conclusion.as_deref());
                let workflow_run_id = r.details_url.as_deref().and_then(workflow_run_of);
                CheckRun {
                    id: r.id,
                    name: r.name,
                    state,
                    conclusion: r.conclusion,
                    // an Actions job id is the id of its check run
                    job_id: workflow_run_id.map(|_| r.id),
                    workflow_run_id,
                }
            })
            .collect();
        // legacy commit statuses: no job to read a log from or to rerun
        match self
            .api
            .get::<CombinedStatus, _, _>(
                Self::path(repo, &format!("commits/{sha}/status")),
                None::<&()>,
            )
            .await
        {
            Ok(s) => out.extend(s.statuses.into_iter().map(|s| CheckRun {
                id: s.id,
                state: match s.state.as_str() {
                    "success" => CheckState::Green,
                    "pending" => CheckState::Pending,
                    _ => CheckState::Red,
                },
                conclusion: Some(s.state),
                name: s.context,
                job_id: None,
                workflow_run_id: None,
            })),
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(fail("commit status", e)),
        }
        Ok(out)
    }

    async fn required(&self, repo: &RepoRef, base: &str) -> Result<Option<Vec<String>>> {
        match self
            .api
            .get::<Protection, _, _>(
                Self::path(
                    repo,
                    &format!("branches/{base}/protection/required_status_checks"),
                ),
                None::<&()>,
            )
            .await
        {
            Ok(p) => {
                let mut names = p.contexts;
                for c in p.checks {
                    if !names.contains(&c.context) {
                        names.push(c.context);
                    }
                }
                Ok(Some(names))
            }
            // no protection, or required checks not configured
            Err(e) if is_not_found(&e) => Ok(None),
            // a token without admin read cannot see branch protection: every check counts
            Err(e) if is_forbidden(&e) => {
                if !self
                    .warned_forbidden
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(%repo, "branch protection is not readable (403): every check counts as required");
                }
                Ok(None)
            }
            Err(e) => Err(fail("required checks", e)),
        }
    }

    async fn job_log_tail(&self, repo: &RepoRef, job_id: u64, lines: usize) -> Result<String> {
        let res = self
            .api
            ._get(Self::path(repo, &format!("actions/jobs/{job_id}/logs")))
            .await
            .map_err(|e| fail("job log", e))?;
        let res = octocrab::map_github_error(res)
            .await
            .map_err(|e| fail("job log", e))?;
        let text = self
            .api
            .body_to_string(res)
            .await
            .map_err(|e| fail("job log", e))?;
        let all: Vec<&str> = text.lines().collect();
        let from = all.len().saturating_sub(lines);
        Ok(all[from..].join("\n"))
    }

    async fn rerun_failed(&self, repo: &RepoRef, workflow_run_id: u64) -> Result<()> {
        let res = self
            .api
            ._post(
                Self::path(
                    repo,
                    &format!("actions/runs/{workflow_run_id}/rerun-failed-jobs"),
                ),
                None::<&()>,
            )
            .await
            .map_err(|e| fail("rerun", e))?;
        octocrab::map_github_error(res)
            .await
            .map(|_| ())
            .map_err(|e| fail("rerun", e))
    }

    async fn merge(&self, repo: &RepoRef, pr: u64, sha: &str) -> Result<()> {
        let body = serde_json::json!({"merge_method": "squash", "sha": sha});
        let res = self
            .api
            ._put(Self::path(repo, &format!("pulls/{pr}/merge")), Some(&body))
            .await
            .map_err(|e| fail("merge", e))?;
        if let Err(e) = octocrab::map_github_error(res).await {
            return Err(if is_merge_refusal(&e) {
                match fail("merge", e) {
                    Error::Other(m) => Error::MergeRefused(m),
                    other => other,
                }
            } else {
                fail("merge", e)
            });
        }
        // delete the head branch unless it is the base; the merge itself already happened
        let pull: std::result::Result<Pull, _> = self
            .api
            .get(Self::path(repo, &format!("pulls/{pr}")), None::<&()>)
            .await;
        if let Ok(p) = pull
            && p.head.name != p.base.name
        {
            let del = self
                .api
                ._delete(
                    Self::path(repo, &format!("git/refs/heads/{}", p.head.name)),
                    None::<&()>,
                )
                .await;
            if let Err(e) = del {
                tracing::warn!(error = %e, pr, "could not delete the merged branch");
            }
        }
        Ok(())
    }

    async fn pr_title(&self, repo: &RepoRef, pr: u64) -> Result<String> {
        let p: PullView = self
            .api
            .get(Self::path(repo, &format!("pulls/{pr}")), None::<&()>)
            .await
            .map_err(|e| fail("pull request", e))?;
        Ok(p.title)
    }

    async fn pr_state(&self, repo: &RepoRef, pr: u64) -> Result<PrState> {
        let p: PullView = self
            .api
            .get(Self::path(repo, &format!("pulls/{pr}")), None::<&()>)
            .await
            .map_err(|e| fail("pull request", e))?;
        Ok(if p.merged_at.is_some() {
            PrState::Merged
        } else if p.state == "open" {
            PrState::Open
        } else {
            PrState::Closed
        })
    }

    async fn repo_is_public(&self, repo: &RepoRef) -> Result<bool> {
        let r: RepoView = self
            .api
            .get(format!("/repos/{}/{}", repo.owner, repo.name), None::<&()>)
            .await
            .map_err(|e| fail("repository", e))?;
        Ok(!r.private)
    }
}
