//! Scripted [`Forge`] for tests: set what it answers, read back what it was asked.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;

use super::{CheckRun, Forge, PrInfo, PrState, RepoRef};
use crate::{Error, Result};

#[derive(Default)]
struct Inner {
    pr: Option<PrInfo>,
    checks: Vec<CheckRun>,
    required: Option<Vec<String>>,
    logs: HashMap<u64, String>,
    fail: bool,
    unauthorized: bool,
    titles: HashMap<u64, String>,
    states: HashMap<u64, PrState>,
    public: bool,
    refuse_merge: Option<String>,
    calls: Vec<String>,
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
        Ok(self.with(|i| i.pr.clone()))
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

    async fn rerun_failed(&self, repo: &RepoRef, workflow_run_id: u64) -> Result<()> {
        self.record(format!("rerun_failed {repo} {workflow_run_id}"))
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
}
