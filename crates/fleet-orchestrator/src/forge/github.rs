//! [`Forge`] on the GitHub REST API through octocrab (personal token, optional base URL for
//! tests). Raw routes with local response types: only the fields fleet reads. Every request
//! goes through one gate: after a rate limit answer nothing is sent until GitHub's time.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use octocrab::Octocrab;
use serde::Deserialize;
use serde_json::Value;

use super::{
    CheckRun, CheckState, Forge, NoteKind, PrInfo, PrNote, PrState, RepoRef, Review, ReviewState,
};
use crate::clock::{Clock, SystemClock};
use crate::{Error, Result};

/// ETag, body and the `Link` header of one cached response.
type CachedGet = (String, String, Option<String>);

pub struct GithubForge {
    api: Octocrab,
    /// The 403 on branch protection is logged once, not on every poll.
    warned_forbidden: std::sync::atomic::AtomicBool,
    /// `ETag` and body of every conditional GET, keyed by request URI.
    cache: Mutex<HashMap<String, CachedGet>>,
    /// Epoch second until which GitHub asked us to stay quiet.
    blocked_until: Mutex<Option<i64>>,
    viewer: tokio::sync::OnceCell<String>,
    clock: Arc<dyn Clock>,
}

/// A raw GitHub answer: status, the headers fleet reads, the body.
struct Raw {
    status: u16,
    etag: Option<String>,
    link: Option<String>,
    body: String,
}

/// Answer of a conditional GET: `not_modified` when GitHub said 304 and the cached body is
/// served.
pub struct CondResp {
    pub status: u16,
    pub body: String,
    pub link: Option<String>,
    pub not_modified: bool,
}

#[derive(Clone, Copy)]
enum Verb {
    Get,
    Post,
    Put,
    Delete,
}

fn message_of(body: &str) -> String {
    let m = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("message").and_then(Value::as_str).map(String::from))
        .unwrap_or_else(|| body.trim().to_string());
    m.chars().take(300).collect()
}

/// The error of a non-success answer; the message never carries the token.
fn status_error(what: &str, status: u16, body: &str) -> Error {
    let msg = format!("github {what}: {status} {}", message_of(body));
    match status {
        401 => Error::Unauthorized(msg),
        405 | 409 if what == "merge" => Error::MergeRefused(msg),
        _ => Error::Other(msg),
    }
}

/// `Link: <url>; rel="next", <url>; rel="last"` gives the next page URL.
fn next_link(link: Option<&str>) -> Option<String> {
    link?.split(',').find_map(|part| {
        let (url, rest) = part.split_once(';')?;
        rest.contains("rel=\"next\"").then(|| {
            url.trim()
                .trim_start_matches('<')
                .trim_end_matches('>')
                .to_string()
        })
    })
}

fn ts(v: &Value) -> Option<jiff::Timestamp> {
    v.as_str()?.parse().ok()
}

fn user_of(v: &Value) -> (String, bool) {
    let u = &v["user"];
    (
        u["login"].as_str().unwrap_or_default().to_string(),
        u["type"].as_str() == Some("Bot"),
    )
}

fn note_of(v: &Value, kind: NoteKind) -> Option<PrNote> {
    let (user, user_is_bot) = user_of(v);
    Some(PrNote {
        id: v["id"].as_u64()?,
        kind,
        user,
        user_is_bot,
        body: v["body"].as_str().unwrap_or_default().to_string(),
        created_at: ts(&v["created_at"])?,
        url: v["html_url"].as_str().unwrap_or_default().to_string(),
        commit_id: v["commit_id"].as_str().map(String::from),
        path: v["path"].as_str().map(String::from),
        line: v["line"].as_u64().or_else(|| v["original_line"].as_u64()),
    })
}

fn review_of(v: &Value) -> Option<Review> {
    let (user, user_is_bot) = user_of(v);
    let state = match v["state"].as_str()?.to_ascii_uppercase().as_str() {
        "APPROVED" => ReviewState::Approved,
        "CHANGES_REQUESTED" => ReviewState::ChangesRequested,
        "DISMISSED" => ReviewState::Dismissed,
        "PENDING" => ReviewState::Pending,
        _ => ReviewState::Commented,
    };
    Some(Review {
        id: v["id"].as_u64()?,
        user,
        user_is_bot,
        state,
        body: v["body"].as_str().unwrap_or_default().to_string(),
        commit_id: v["commit_id"].as_str().unwrap_or_default().to_string(),
        submitted_at: ts(&v["submitted_at"]),
        url: v["html_url"].as_str().unwrap_or_default().to_string(),
    })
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
            cache: Mutex::new(HashMap::new()),
            blocked_until: Mutex::new(None),
            viewer: tokio::sync::OnceCell::new(),
            clock: Arc::new(SystemClock),
        })
    }

    /// The clock the rate gate reads (tests).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> GithubForge {
        self.clock = clock;
        self
    }

    fn path(repo: &RepoRef, rest: &str) -> String {
        format!("/repos/{}/{}/{rest}", repo.owner, repo.name)
    }

    fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    fn gate(&self) -> Result<()> {
        let mut g = self.blocked_until.lock().expect("rate gate lock");
        match *g {
            Some(until) if until > self.now() => Err(Error::RateLimited { until }),
            Some(_) => {
                *g = None;
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// One request through the rate gate. A 429, or a 403 that says it is a rate limit
    /// (`retry-after`, or `x-ratelimit-remaining: 0`), closes the gate and gives `RateLimited`.
    async fn send(
        &self,
        verb: Verb,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Raw> {
        self.gate()?;
        let net = |e: octocrab::Error| Error::Other(format!("github request: {e}"));
        let res = match verb {
            Verb::Get => {
                let map: HashMap<String, String> = headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                let hm = (&map)
                    .try_into()
                    .map_err(|e| Error::Other(format!("bad header: {e}")))?;
                self.api._get_with_headers(uri, Some(hm)).await
            }
            Verb::Post => self.api._post(uri, body).await,
            Verb::Put => self.api._put(uri, body).await,
            Verb::Delete => self.api._delete(uri, body).await,
        }
        .map_err(net)?;
        let status = res.status().as_u16();
        let h = |n: &str| {
            res.headers()
                .get(n)
                .and_then(|v| v.to_str().ok())
                .map(String::from)
        };
        let (etag, link, remaining, reset, retry_after) = (
            h("etag"),
            h("link"),
            h("x-ratelimit-remaining"),
            h("x-ratelimit-reset"),
            h("retry-after"),
        );
        let body = self.api.body_to_string(res).await.map_err(net)?;
        let retry_after: Option<i64> = retry_after.and_then(|v| v.trim().parse().ok());
        let exhausted = remaining.as_deref() == Some("0");
        let limit_msg = status == 403 && message_of(&body).to_lowercase().contains("rate limit");
        if status == 429 || (status == 403 && (exhausted || retry_after.is_some() || limit_msg)) {
            let until = match retry_after {
                Some(s) => self.now() + s,
                None if exhausted => reset
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or_else(|| self.now() + 60),
                None => self.now() + 60,
            };
            let mut g = self.blocked_until.lock().expect("rate gate lock");
            if g.is_none_or(|u| u <= self.now()) {
                tracing::warn!(until, "GitHub rate limit: requests paused");
            }
            *g = Some(until);
            return Err(Error::RateLimited { until });
        }
        Ok(Raw {
            status,
            etag,
            link,
            body,
        })
    }

    /// GET with `If-None-Match` from the last answer for `path`. A 304 serves the cached body.
    pub async fn get_cond(&self, path: &str) -> Result<CondResp> {
        let cached = self
            .cache
            .lock()
            .expect("etag cache lock")
            .get(path)
            .cloned();
        let hdrs: Vec<(&str, &str)> = cached
            .as_ref()
            .map(|(etag, _, _)| vec![("if-none-match", etag.as_str())])
            .unwrap_or_default();
        let r = self.send(Verb::Get, path, &hdrs, None).await?;
        if r.status == 304
            && let Some((_, body, link)) = cached
        {
            return Ok(CondResp {
                status: 200,
                body,
                link,
                not_modified: true,
            });
        }
        if (200..300).contains(&r.status)
            && let Some(etag) = &r.etag
        {
            self.cache.lock().expect("etag cache lock").insert(
                path.to_string(),
                (etag.clone(), r.body.clone(), r.link.clone()),
            );
        }
        Ok(CondResp {
            status: r.status,
            body: r.body,
            link: r.link,
            not_modified: false,
        })
    }

    /// A conditional GET that must succeed.
    async fn get_ok(&self, what: &str, path: &str) -> Result<CondResp> {
        let r = self.get_cond(path).await?;
        if (200..300).contains(&r.status) {
            Ok(r)
        } else {
            Err(status_error(what, r.status, &r.body))
        }
    }

    /// Every item of a paginated array: the first page through `get_cond`, then `rel="next"`.
    pub async fn get_paged(&self, path: &str) -> Result<Vec<Value>> {
        self.paged("list", path).await
    }

    async fn paged(&self, what: &str, path: &str) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut uri = path.to_string();
        // a malformed Link loop must not spin forever
        for _ in 0..50 {
            let r = self.get_ok(what, &uri).await?;
            let page: Vec<Value> = serde_json::from_str(&r.body)
                .map_err(|e| Error::Other(format!("github {what}: bad json: {e}")))?;
            out.extend(page);
            match next_link(r.link.as_deref()) {
                Some(next) => uri = next,
                None => break,
            }
        }
        Ok(out)
    }

    async fn get_json<T: serde::de::DeserializeOwned>(&self, what: &str, path: &str) -> Result<T> {
        let r = self.get_ok(what, path).await?;
        serde_json::from_str(&r.body)
            .map_err(|e| Error::Other(format!("github {what}: bad json: {e}")))
    }

    async fn notes(
        &self,
        what: &str,
        path: String,
        kind: NoteKind,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>> {
        let uri = match since {
            Some(t) => format!("{path}?since={}&per_page=100", urlencode(&t.to_string())),
            None => format!("{path}?per_page=100"),
        };
        Ok(self
            .paged(what, &uri)
            .await?
            .iter()
            .filter_map(|v| note_of(v, kind))
            .collect())
    }
}

#[async_trait]
impl Forge for GithubForge {
    async fn pr_for_branch(&self, repo: &RepoRef, branch: &str) -> Result<Option<PrInfo>> {
        let head = format!("{}:{branch}", repo.owner);
        let pulls: Vec<Pull> = self
            .get_json(
                "list pulls",
                &format!(
                    "{}?head={}&state=all",
                    Self::path(repo, "pulls"),
                    urlencode(&head)
                ),
            )
            .await?;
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
            .get_json(
                "check runs",
                &format!(
                    "{}?per_page=100",
                    Self::path(repo, &format!("commits/{sha}/check-runs"))
                ),
            )
            .await?;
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
        let r = self
            .get_cond(&Self::path(repo, &format!("commits/{sha}/status")))
            .await?;
        match r.status {
            404 => {}
            200..=299 => {
                let s: CombinedStatus = serde_json::from_str(&r.body)
                    .map_err(|e| Error::Other(format!("github commit status: bad json: {e}")))?;
                out.extend(s.statuses.into_iter().map(|s| CheckRun {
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
                }));
            }
            status => return Err(status_error("commit status", status, &r.body)),
        }
        Ok(out)
    }

    async fn required(&self, repo: &RepoRef, base: &str) -> Result<Option<Vec<String>>> {
        let r = self
            .get_cond(&Self::path(
                repo,
                &format!("branches/{base}/protection/required_status_checks"),
            ))
            .await?;
        match r.status {
            200..=299 => {
                let p: Protection = serde_json::from_str(&r.body)
                    .map_err(|e| Error::Other(format!("github required checks: bad json: {e}")))?;
                let mut names = p.contexts;
                for c in p.checks {
                    if !names.contains(&c.context) {
                        names.push(c.context);
                    }
                }
                Ok(Some(names))
            }
            // no protection, or required checks not configured
            404 => Ok(None),
            // a token without admin read cannot see branch protection: every check counts
            403 => {
                if !self
                    .warned_forbidden
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(%repo, "branch protection is not readable (403): every check counts as required");
                }
                Ok(None)
            }
            status => Err(status_error("required checks", status, &r.body)),
        }
    }

    async fn job_log_tail(&self, repo: &RepoRef, job_id: u64, lines: usize) -> Result<String> {
        let r = self
            .send(
                Verb::Get,
                &Self::path(repo, &format!("actions/jobs/{job_id}/logs")),
                &[],
                None,
            )
            .await?;
        if !(200..300).contains(&r.status) {
            return Err(match status_error("job log", r.status, &r.body) {
                Error::Other(msg) if matches!(r.status, 404 | 410) => Error::NotFound(msg),
                e => e,
            });
        }
        let all: Vec<&str> = r.body.lines().collect();
        let from = all.len().saturating_sub(lines);
        Ok(all[from..].join("\n"))
    }

    async fn rerun_failed(&self, repo: &RepoRef, workflow_run_id: u64) -> Result<super::Rerun> {
        let r = self
            .send(
                Verb::Post,
                &Self::path(
                    repo,
                    &format!("actions/runs/{workflow_run_id}/rerun-failed-jobs"),
                ),
                &[],
                None,
            )
            .await?;
        // GitHub reruns nothing while any job of the workflow run is still going
        let running = r.status == 403
            && message_of(&r.body)
                .to_lowercase()
                .contains("already running");
        if running {
            Ok(super::Rerun::StillRunning)
        } else if (200..300).contains(&r.status) {
            Ok(super::Rerun::Started)
        } else {
            Err(status_error("rerun", r.status, &r.body))
        }
    }

    async fn merge(&self, repo: &RepoRef, pr: u64, sha: &str) -> Result<()> {
        let body = serde_json::json!({"merge_method": "squash", "sha": sha});
        let r = self
            .send(
                Verb::Put,
                &Self::path(repo, &format!("pulls/{pr}/merge")),
                &[],
                Some(&body),
            )
            .await?;
        if !(200..300).contains(&r.status) {
            return Err(status_error("merge", r.status, &r.body));
        }
        // delete the head branch unless it is the base; the merge itself already happened
        let pull: Result<Pull> = self
            .get_json("pull request", &Self::path(repo, &format!("pulls/{pr}")))
            .await;
        if let Ok(p) = pull
            && p.head.name != p.base.name
        {
            let del = self
                .send(
                    Verb::Delete,
                    &Self::path(repo, &format!("git/refs/heads/{}", p.head.name)),
                    &[],
                    None,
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
            .get_json("pull request", &Self::path(repo, &format!("pulls/{pr}")))
            .await?;
        Ok(p.title)
    }

    async fn pr_state(&self, repo: &RepoRef, pr: u64) -> Result<PrState> {
        let p: PullView = self
            .get_json("pull request", &Self::path(repo, &format!("pulls/{pr}")))
            .await?;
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
            .get_json(
                "repository",
                &format!("/repos/{}/{}", repo.owner, repo.name),
            )
            .await?;
        Ok(!r.private)
    }

    async fn reviews(&self, repo: &RepoRef, pr: u64) -> Result<Vec<Review>> {
        let uri = format!(
            "{}?per_page=100",
            Self::path(repo, &format!("pulls/{pr}/reviews"))
        );
        Ok(self
            .paged("reviews", &uri)
            .await?
            .iter()
            .filter_map(review_of)
            .collect())
    }

    async fn review_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>> {
        self.notes(
            "review comments",
            Self::path(repo, &format!("pulls/{pr}/comments")),
            NoteKind::ReviewComment,
            since,
        )
        .await
    }

    async fn issue_comments(
        &self,
        repo: &RepoRef,
        pr: u64,
        since: Option<jiff::Timestamp>,
    ) -> Result<Vec<PrNote>> {
        self.notes(
            "issue comments",
            Self::path(repo, &format!("issues/{pr}/comments")),
            NoteKind::IssueComment,
            since,
        )
        .await
    }

    async fn viewer(&self) -> Result<String> {
        self.viewer
            .get_or_try_init(|| async {
                let v: Value = self.get_json("viewer", "/user").await?;
                Ok(v["login"].as_str().unwrap_or_default().to_string())
            })
            .await
            .cloned()
    }

    async fn team_members(&self, org: &str, team: &str) -> Result<Vec<String>> {
        let uri = format!("/orgs/{org}/teams/{team}/members?per_page=100");
        Ok(self
            .paged("team members", &uri)
            .await?
            .iter()
            .filter_map(|v| v["login"].as_str().map(String::from))
            .collect())
    }
}

/// Percent-encode a query value.
fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
