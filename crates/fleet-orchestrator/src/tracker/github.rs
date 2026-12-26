//! GitHub issues tracker (bash `fleet-ticket` github backend) through octocrab raw requests.
//!
//! Ids are `GH-<n>`. State lives in the issue state plus labels: closed with reason
//! `not_planned` is `Cancelled`, other closed is `Done`, open with a `status:<s>` label is
//! that state, open with the ready label (and no status label) is `Ready`, else `Todo`.
//! Requests go through `Octocrab::build_request` and `execute` so the status and headers
//! (etag, link, rate limit) stay visible; errors are mapped here and never carry the token.

use async_trait::async_trait;
use std::collections::HashMap;

use octocrab::Octocrab;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Changed, Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError};
use crate::config::TrackerBackend;
use crate::forge::RepoRef;

type R<T> = Result<T, TrackerError>;

const ID_PREFIX: &str = "GH-";
const STATUS_PREFIX: &str = "status:";

pub struct GithubTracker {
    api: Octocrab,
    repo: RepoRef,
    ready_label: String,
}

#[derive(Clone, Copy)]
enum Verb {
    Get,
    Post,
    Patch,
}

struct Resp {
    status: u16,
    etag: Option<String>,
    link: Option<String>,
    remaining: Option<String>,
    reset: Option<String>,
    retry_after: Option<String>,
    body: String,
}

#[derive(Deserialize)]
struct ApiLabel {
    name: String,
}

#[derive(Deserialize)]
struct ApiIssue {
    number: u64,
    title: String,
    #[serde(default)]
    body: Option<String>,
    state: String,
    #[serde(default)]
    state_reason: Option<String>,
    #[serde(default)]
    labels: Vec<ApiLabel>,
    #[serde(default)]
    html_url: Option<String>,
    #[serde(default)]
    updated_at: Option<String>,
    #[serde(default)]
    pull_request: Option<Value>,
}

fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b':' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn ts(s: &str) -> Option<jiff::Timestamp> {
    s.parse().ok()
}

fn message_of(body: &str) -> String {
    let m = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("message").and_then(Value::as_str).map(String::from))
        .unwrap_or_else(|| body.trim().to_string());
    m.chars().take(300).collect()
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

fn status_label(state: TicketState) -> String {
    format!("{STATUS_PREFIX}{}", state.as_str().replace('_', "-"))
}

impl GithubTracker {
    /// `base_uri` overrides `https://api.github.com` (tests, `FLEET_GITHUB_API`).
    pub fn new(
        repo: RepoRef,
        token: String,
        ready_label: String,
        base_uri: Option<String>,
    ) -> R<GithubTracker> {
        let limit = Some(std::time::Duration::from_secs(30));
        let mut b = Octocrab::builder()
            .personal_token(token)
            .set_connect_timeout(limit)
            .set_read_timeout(limit);
        if let Some(base) = base_uri.filter(|b| !b.is_empty()) {
            b = b
                .base_uri(base)
                .map_err(|e| TrackerError::Other(format!("bad GitHub API url: {e}")))?;
        }
        let api = b
            .build()
            .map_err(|e| TrackerError::Other(format!("github client: {e}")))?;
        Ok(GithubTracker {
            api,
            repo,
            ready_label,
        })
    }

    fn path(&self, rest: &str) -> String {
        format!("/repos/{}/{}/{rest}", self.repo.owner, self.repo.name)
    }

    fn number(id: &str) -> R<u64> {
        id.strip_prefix(ID_PREFIX)
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| TrackerError::NotFound(id.to_string()))
    }

    async fn send(
        &self,
        verb: Verb,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> R<Resp> {
        let net = |e: octocrab::Error| TrackerError::Network(e.to_string());
        let res = match verb {
            Verb::Get => {
                let map: HashMap<String, String> = headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                let hm = (&map)
                    .try_into()
                    .map_err(|e| TrackerError::Other(format!("bad header: {e}")))?;
                self.api._get_with_headers(uri, Some(hm)).await
            }
            Verb::Post => self.api._post(uri, body).await,
            Verb::Patch => self.api._patch(uri, body).await,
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
        Ok(Resp {
            status,
            etag,
            link,
            remaining,
            reset,
            retry_after,
            body,
        })
    }

    /// Success body, or the mapped error.
    async fn call(&self, verb: Verb, uri: &str, body: Option<&Value>) -> R<Resp> {
        let r = self.send(verb, uri, &[], body).await?;
        check(&r)?;
        Ok(r)
    }

    fn map(&self, i: ApiIssue) -> Ticket {
        let labels: Vec<String> = i.labels.into_iter().map(|l| l.name).collect();
        let state = if i.state == "closed" {
            if i.state_reason.as_deref() == Some("not_planned") {
                TicketState::Cancelled
            } else {
                TicketState::Done
            }
        } else if let Some(s) = labels.iter().find_map(|l| l.strip_prefix(STATUS_PREFIX)) {
            // a status label wins over the ready label; only the work states map from it,
            // `status:ready` counts as Ready only together with the ready label
            match s {
                "in-progress" | "in_progress" => TicketState::InProgress,
                "blocked" => TicketState::Blocked,
                "review" => TicketState::Review,
                "ready" if labels.contains(&self.ready_label) => TicketState::Ready,
                _ => TicketState::Todo,
            }
        } else if labels.contains(&self.ready_label) {
            TicketState::Ready
        } else {
            TicketState::Todo
        };
        Ticket {
            id: format!("{ID_PREFIX}{}", i.number),
            title: i.title,
            state,
            labels,
            body: i.body.unwrap_or_default(),
            url: i.html_url.unwrap_or_else(|| {
                format!(
                    "https://github.com/{}/{}/issues/{}",
                    self.repo.owner, self.repo.name, i.number
                )
            }),
            updated_at: i.updated_at.as_deref().and_then(ts).map(|t| t.as_second()),
        }
    }

    fn parse_issue(&self, r: &Resp) -> R<ApiIssue> {
        serde_json::from_str(&r.body)
            .map_err(|e| TrackerError::Other(format!("github issue json: {e}")))
    }

    async fn issue(&self, id: &str) -> R<ApiIssue> {
        let n = Self::number(id)?;
        let r = self
            .call(Verb::Get, &self.path(&format!("issues/{n}")), None)
            .await
            .map_err(|e| match e {
                TrackerError::NotFound(_) => TrackerError::NotFound(id.to_string()),
                e => e,
            })?;
        self.parse_issue(&r)
    }

    /// All pages from `first`; items that are pull requests are dropped. Returns the first
    /// response's etag and the issues, or `None` on 304.
    async fn pages(
        &self,
        first: &str,
        etag: Option<&str>,
    ) -> R<Option<(Option<String>, Vec<ApiIssue>)>> {
        let mut uri = first.to_string();
        let mut out = Vec::new();
        let mut first_etag = None;
        let mut page = 0;
        loop {
            let hdr: Vec<(&str, &str)> = match (page, etag) {
                (0, Some(e)) => vec![("if-none-match", e)],
                _ => vec![],
            };
            let r = self.send(Verb::Get, &uri, &hdr, None).await?;
            if r.status == 304 && page == 0 {
                return Ok(None);
            }
            check(&r)?;
            if page == 0 {
                first_etag = r.etag.clone();
            }
            let items: Vec<ApiIssue> = serde_json::from_str(&r.body)
                .map_err(|e| TrackerError::Other(format!("github issues json: {e}")))?;
            out.extend(items.into_iter().filter(|i| i.pull_request.is_none()));
            match next_link(r.link.as_deref()) {
                Some(n) => uri = n,
                None => break,
            }
            page += 1;
        }
        Ok(Some((first_etag, out)))
    }

    async fn ensure_labels(&self, names: &[String]) -> R<()> {
        for n in names {
            let r = self
                .send(
                    Verb::Post,
                    &self.path("labels"),
                    &[],
                    Some(&json!({"name": n})),
                )
                .await?;
            // 422 is "already exists"
            if r.status != 422 {
                check(&r)?;
            }
        }
        Ok(())
    }

    /// Send, and when GitHub answers 422 for a label that does not exist yet, create the
    /// labels in `labels` and send once more.
    async fn with_labels(&self, verb: Verb, uri: &str, body: &Value, labels: &[String]) -> R<Resp> {
        let r = self.send(verb, uri, &[], Some(body)).await?;
        if r.status == 422 && !labels.is_empty() {
            let low = r.body.to_lowercase();
            if low.contains("label") || low.contains("not_found") || low.contains("not found") {
                self.ensure_labels(labels).await?;
                let r = self.send(verb, uri, &[], Some(body)).await?;
                check(&r)?;
                return Ok(r);
            }
        }
        check(&r)?;
        Ok(r)
    }
}

/// Map a non-success response to a `TrackerError`.
fn check(r: &Resp) -> R<()> {
    if (200..300).contains(&r.status) {
        return Ok(());
    }
    let exhausted = r.remaining.as_deref() == Some("0");
    let retry_after: Option<i64> = r.retry_after.as_deref().and_then(|v| v.trim().parse().ok());
    if matches!(r.status, 403 | 429) && (exhausted || retry_after.is_some()) {
        let retry_at = match retry_after {
            Some(s) => jiff::Timestamp::now().as_second() + s,
            None => r
                .reset
                .as_deref()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or_else(|| jiff::Timestamp::now().as_second() + 60),
        };
        return Err(TrackerError::RateLimited { retry_at });
    }
    let msg = message_of(&r.body);
    Err(match r.status {
        401 => TrackerError::Auth(msg),
        404 => TrackerError::NotFound(msg),
        status => TrackerError::Http { status, msg },
    })
}

impl GithubTracker {
    /// Labels follow the state. `done` closes as completed and `cancelled` as not planned. The
    /// open states reopen a closed issue only when `reopen` is set (an explicit `ticket status`);
    /// the outbox never sets it and writes nothing on a closed issue, so an issue the owner
    /// closed stays closed and TICKET_CLOSED stays the signal.
    async fn write_state(&self, id: &str, s: TicketState, reopen: bool) -> R<()> {
        let n = Self::number(id)?;
        let cur = self.issue(id).await?;
        if !reopen && !s.is_closed() && cur.state == "closed" {
            return Ok(());
        }
        let mut labels: Vec<String> = cur
            .labels
            .into_iter()
            .map(|l| l.name)
            .filter(|l| !l.starts_with(STATUS_PREFIX))
            .collect();
        let mut add = Vec::new();
        match s {
            TicketState::Todo => {}
            TicketState::Ready => {
                if !labels.contains(&self.ready_label) {
                    labels.push(self.ready_label.clone());
                    add.push(self.ready_label.clone());
                }
            }
            TicketState::Done | TicketState::Cancelled => {}
            other => {
                let l = status_label(other);
                labels.push(l.clone());
                add.push(l);
            }
        }
        let mut body = json!({"labels": labels});
        match s {
            TicketState::Todo => {
                body["state"] = json!("open");
            }
            TicketState::Ready
            | TicketState::InProgress
            | TicketState::Blocked
            | TicketState::Review
                if reopen =>
            {
                body["state"] = json!("open");
            }
            TicketState::Done => {
                body["state"] = json!("closed");
                body["state_reason"] = json!("completed");
            }
            TicketState::Cancelled => {
                body["state"] = json!("closed");
                body["state_reason"] = json!("not_planned");
            }
            _ => {}
        }
        self.with_labels(Verb::Patch, &self.path(&format!("issues/{n}")), &body, &add)
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Tracker for GithubTracker {
    fn backend(&self) -> TrackerBackend {
        TrackerBackend::Github
    }

    async fn list_changed(&self, since: &Cursor) -> R<Changed> {
        let mut uri = self.path("issues?state=all&sort=updated&direction=asc&per_page=100");
        if let Some(v) = &since.value {
            uri.push_str(&format!("&since={}", enc(v)));
        }
        let Some((etag, issues)) = self.pages(&uri, since.etag.as_deref()).await? else {
            return Ok(Changed {
                tickets: vec![],
                cursor: since.clone(),
                not_modified: true,
            });
        };
        let mut max: Option<(jiff::Timestamp, String)> = None;
        for i in &issues {
            if let Some(raw) = &i.updated_at
                && let Some(t) = ts(raw)
                && max.as_ref().is_none_or(|(m, _)| t > *m)
            {
                max = Some((t, raw.clone()));
            }
        }
        let value = max.map(|(_, raw)| raw).or_else(|| since.value.clone());
        Ok(Changed {
            tickets: issues.into_iter().map(|i| self.map(i)).collect(),
            cursor: Cursor { value, etag },
            not_modified: false,
        })
    }

    async fn list(&self, state: Option<TicketState>) -> R<Vec<Ticket>> {
        let which = match state {
            None => "all",
            Some(s) if s.is_closed() => "closed",
            Some(_) => "open",
        };
        let uri = self.path(&format!("issues?state={which}&per_page=100"));
        let (_, issues) = self.pages(&uri, None).await?.unwrap_or_default();
        Ok(issues
            .into_iter()
            .map(|i| self.map(i))
            .filter(|t| state.is_none_or(|s| t.state == s))
            .collect())
    }

    async fn get(&self, id: &str) -> R<Ticket> {
        let i = self.issue(id).await?;
        if i.pull_request.is_some() {
            return Err(TrackerError::NotFound(format!("{id} is a pull request")));
        }
        Ok(self.map(i))
    }

    async fn set_state(&self, id: &str, s: TicketState) -> R<()> {
        self.write_state(id, s, false).await
    }

    async fn set_state_explicit(&self, id: &str, s: TicketState) -> R<()> {
        self.write_state(id, s, true).await
    }

    async fn comment(&self, id: &str, text: &str) -> R<()> {
        let n = Self::number(id)?;
        self.call(
            Verb::Post,
            &self.path(&format!("issues/{n}/comments")),
            Some(&json!({"body": text})),
        )
        .await?;
        Ok(())
    }

    async fn create(&self, t: NewTicket) -> R<Ticket> {
        let mut labels = t.labels.clone();
        if let Some(k) = &t.kind {
            labels.push(format!("type:{k}"));
        }
        let body = json!({"title": t.title, "body": t.body, "labels": labels});
        let r = self
            .with_labels(Verb::Post, &self.path("issues"), &body, &labels)
            .await?;
        Ok(self.map(self.parse_issue(&r)?))
    }

    async fn link_pr(&self, id: &str, url: &str) -> R<()> {
        self.comment(id, &format!("Pull request: {url}")).await
    }

    fn url(&self, id: &str) -> String {
        let n = id.strip_prefix(ID_PREFIX).unwrap_or(id);
        format!(
            "https://github.com/{}/{}/issues/{n}",
            self.repo.owner, self.repo.name
        )
    }
}
