//! Jira Cloud tracker over REST v3. Basic auth `email:token`, ADF bodies, JQL polling.
//! The token never appears in an error: errors carry the status and Jira's own messages only.

use async_trait::async_trait;
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde_json::{Value, json};

use super::{Changed, Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError};
use crate::clock::{Clock, SystemClock};
use crate::config::{TrackerBackend, TrackerStates};

type R<T> = Result<T, TrackerError>;

const FIELDS: &str = "summary,status,labels,updated,description";
const PAGE: &str = "100";
/// The stored cursor is the newest `updated` minus this, so an issue that shares a minute
/// with the newest one is fetched again (sync drops equal `updated_at`).
const BACKOFF_SECS: i64 = 60;

pub struct JiraTracker {
    base_url: String,
    project_key: String,
    email: String,
    token: String,
    ready_label: String,
    states: TrackerStates,
    http: reqwest::Client,
    clock: std::sync::Arc<dyn Clock>,
}

impl JiraTracker {
    pub fn new(
        base_url: String,
        project_key: String,
        email: String,
        token: String,
        ready_label: String,
        states: TrackerStates,
    ) -> Self {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .user_agent(crate::BIN_NAME)
            .build()
            .unwrap_or_default();
        JiraTracker {
            base_url: base_url.trim_end_matches('/').to_string(),
            project_key,
            email,
            token,
            ready_label,
            states,
            http,
            clock: std::sync::Arc::new(SystemClock),
        }
    }

    /// Replaces the clock that turns a cursor into a relative JQL bound (tests).
    pub fn with_clock(mut self, clock: std::sync::Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    fn req(&self, m: Method, path: &str) -> RequestBuilder {
        self.http
            .request(m, format!("{}{path}", self.base_url))
            .basic_auth(&self.email, Some(&self.token))
            .header("Accept", "application/json")
    }

    async fn send(&self, rb: RequestBuilder, what: &str) -> R<Response> {
        let resp = rb
            .send()
            .await
            .map_err(|e| TrackerError::Network(e.without_url().to_string()))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<i64>().ok());
        let body = resp.text().await.unwrap_or_default();
        Err(self.map_status(status, retry_after, &body, what))
    }

    fn map_status(
        &self,
        s: StatusCode,
        retry_after: Option<i64>,
        body: &str,
        what: &str,
    ) -> TrackerError {
        let msg = self.scrub(&jira_message(body));
        match s.as_u16() {
            429 => TrackerError::RateLimited {
                retry_at: jiff::Timestamp::now().as_second() + retry_after.unwrap_or(60).max(0),
            },
            401 | 403 => TrackerError::Auth(format!("jira {} for {what}", s.as_u16())),
            404 => TrackerError::NotFound(what.to_string()),
            n => TrackerError::Http { status: n, msg },
        }
    }

    fn scrub(&self, s: &str) -> String {
        let mut out = s.to_string();
        for secret in [&self.token, &self.email] {
            if !secret.is_empty() {
                out = out.replace(secret.as_str(), "[redacted]");
            }
        }
        let out = crate::redact::redact(&out);
        out.chars().take(300).collect()
    }

    async fn json(&self, rb: RequestBuilder, what: &str) -> R<Value> {
        self.send(rb, what)
            .await?
            .json::<Value>()
            .await
            .map_err(|e| TrackerError::Other(format!("bad json from jira: {}", e.without_url())))
    }

    fn ticket(&self, issue: &Value) -> Option<Ticket> {
        let key = issue.get("key")?.as_str()?;
        let f = issue.get("fields")?;
        let labels: Vec<String> = f
            .get("labels")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|l| l.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let status = f.get("status");
        let name = status
            .and_then(|s| s.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let cat = status
            .and_then(|s| s.get("statusCategory"))
            .and_then(|c| c.get("key"))
            .and_then(Value::as_str)
            .unwrap_or("new");
        Some(Ticket {
            id: key.to_string(),
            title: f
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            state: self.state_of(name, cat, &labels),
            labels,
            body: f.get("description").map(adf_text).unwrap_or_default(),
            url: self.url(key),
            updated_at: f.get("updated").and_then(Value::as_str).and_then(parse_ts),
        })
    }

    fn state_of(&self, name: &str, category: &str, labels: &[String]) -> TicketState {
        let is = |want: &str, default: &str| {
            let w = if want.is_empty() { default } else { want };
            name.eq_ignore_ascii_case(w)
        };
        match category {
            "new" => {
                if labels.iter().any(|l| l == &self.ready_label) {
                    TicketState::Ready
                } else {
                    TicketState::Todo
                }
            }
            "indeterminate" => {
                if is(&self.states.review, "In Review") {
                    TicketState::Review
                } else if name.eq_ignore_ascii_case("Blocked") {
                    TicketState::Blocked
                } else {
                    TicketState::InProgress
                }
            }
            "done" => {
                if is(&self.states.cancelled, "Cancelled") {
                    TicketState::Cancelled
                } else {
                    TicketState::Done
                }
            }
            _ => TicketState::Todo,
        }
    }

    fn target_name(&self, s: TicketState) -> String {
        let pick = |v: &str, d: &str| {
            if v.is_empty() {
                d.to_string()
            } else {
                v.to_string()
            }
        };
        match s {
            TicketState::Todo | TicketState::Ready => "To Do".into(),
            TicketState::InProgress => pick(&self.states.in_progress, "In Progress"),
            TicketState::Review => pick(&self.states.review, "In Review"),
            TicketState::Blocked => "Blocked".into(),
            TicketState::Done => pick(&self.states.done, "Done"),
            TicketState::Cancelled => pick(&self.states.cancelled, "Cancelled"),
        }
    }

    /// Runs a JQL search and follows `nextPageToken` to the end.
    async fn search(&self, jql: &str) -> R<Vec<Ticket>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let mut q = vec![
                ("jql", jql.to_string()),
                ("fields", FIELDS.to_string()),
                ("maxResults", PAGE.to_string()),
            ];
            if let Some(t) = &token {
                q.push(("nextPageToken", t.clone()));
            }
            let v = self
                .json(
                    self.req(Method::GET, "/rest/api/3/search/jql").query(&q),
                    "search",
                )
                .await?;
            if let Some(issues) = v.get("issues").and_then(Value::as_array) {
                out.extend(issues.iter().filter_map(|i| self.ticket(i)));
            }
            token = v
                .get("nextPageToken")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(String::from);
            // A token that comes back again would loop forever: stop at the first repeat.
            if token.as_ref().is_some_and(|t| !seen.insert(t.clone())) {
                break;
            }
            if token.is_none() || v.get("isLast").and_then(Value::as_bool) == Some(true) {
                break;
            }
        }
        Ok(out)
    }

    fn full_jql(&self) -> String {
        format!(
            "project = \"{}\" AND (statusCategory != Done OR updated >= -14d) ORDER BY updated ASC",
            self.project_key
        )
    }
}

#[async_trait]
impl Tracker for JiraTracker {
    fn backend(&self) -> TrackerBackend {
        TrackerBackend::Jira
    }

    async fn list_changed(&self, since: &Cursor) -> R<Changed> {
        let after: Option<i64> = since.value.as_deref().and_then(|v| v.parse().ok());
        let jql = match after {
            // Jira reads absolute JQL dates in the account's timezone, so use a relative
            // bound: whole minutes back from now, rounded up, plus one.
            Some(secs) => {
                let age = (self.clock.now().as_second() - secs).max(0);
                format!(
                    "project = \"{}\" AND updated >= \"-{}m\" ORDER BY updated ASC",
                    self.project_key,
                    ((age + 59) / 60 + 1).max(1)
                )
            }
            None => self.full_jql(),
        };
        let tickets = self.search(&jql).await?;
        let max = tickets.iter().filter_map(|t| t.updated_at).max();
        let value = match (max.map(|m| m - BACKOFF_SECS), after) {
            (Some(m), Some(a)) => Some(m.max(a)),
            (m, a) => m.or(a),
        };
        Ok(Changed {
            not_modified: after.is_some() && tickets.is_empty(),
            tickets,
            cursor: Cursor {
                value: value.map(|v| v.to_string()),
                etag: None,
            },
        })
    }

    async fn list(&self, state: Option<TicketState>) -> R<Vec<Ticket>> {
        let all = self.search(&self.full_jql()).await?;
        Ok(all
            .into_iter()
            .filter(|t| state.is_none_or(|s| t.state == s))
            .collect())
    }

    async fn get(&self, id: &str) -> R<Ticket> {
        let v = self
            .json(
                self.req(Method::GET, &format!("/rest/api/3/issue/{id}"))
                    .query(&[("fields", FIELDS)]),
                id,
            )
            .await?;
        self.ticket(&v)
            .ok_or_else(|| TrackerError::Other(format!("unexpected issue shape for {id}")))
    }

    /// A run-driven write never reopens a ticket the owner closed.
    async fn set_state(&self, id: &str, s: TicketState) -> R<()> {
        if !s.is_closed() && self.get(id).await?.state.is_closed() {
            return Ok(());
        }
        self.set_state_explicit(id, s).await
    }

    async fn set_state_explicit(&self, id: &str, s: TicketState) -> R<()> {
        let v = self
            .json(
                self.req(Method::GET, &format!("/rest/api/3/issue/{id}/transitions")),
                id,
            )
            .await?;
        let list = v
            .get("transitions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let want = self.target_name(s);
        let field = |t: &Value, path: &[&str]| {
            let mut c = t;
            for p in path {
                c = c.get(*p)?;
            }
            c.as_str().map(String::from)
        };
        let hit = list.iter().find(|t| {
            field(t, &["name"]).is_some_and(|n| n.eq_ignore_ascii_case(&want))
                || field(t, &["to", "name"]).is_some_and(|n| n.eq_ignore_ascii_case(&want))
        });
        let Some(t) = hit else {
            return Err(TrackerError::NoTransition {
                state: s.as_str().to_string(),
                available: list.iter().filter_map(|t| field(t, &["name"])).collect(),
            });
        };
        let tid = field(t, &["id"]).unwrap_or_default();
        self.send(
            self.req(Method::POST, &format!("/rest/api/3/issue/{id}/transitions"))
                .json(&json!({"transition": {"id": tid}})),
            id,
        )
        .await?;
        Ok(())
    }

    async fn comment(&self, id: &str, text: &str) -> R<()> {
        self.send(
            self.req(Method::POST, &format!("/rest/api/3/issue/{id}/comment"))
                .json(&json!({"body": adf(text)})),
            id,
        )
        .await?;
        Ok(())
    }

    async fn create(&self, t: NewTicket) -> R<Ticket> {
        let kind = match t.kind.as_deref() {
            Some("bug") => "Bug",
            Some("feature") => "Story",
            _ => "Task",
        };
        let body = json!({"fields": {
            "project": {"key": self.project_key},
            "summary": t.title,
            "description": adf(&t.body),
            "issuetype": {"name": kind},
            "labels": t.labels,
        }});
        let v = self
            .json(
                self.req(Method::POST, "/rest/api/3/issue").json(&body),
                "create",
            )
            .await?;
        let key = v
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| TrackerError::Other("jira create returned no key".into()))?
            .to_string();
        let state = if t.labels.iter().any(|l| l == &self.ready_label) {
            TicketState::Ready
        } else {
            TicketState::Todo
        };
        Ok(Ticket {
            url: self.url(&key),
            id: key,
            title: t.title,
            state,
            labels: t.labels,
            body: t.body,
            updated_at: Some(jiff::Timestamp::now().as_second()),
        })
    }

    async fn link_pr(&self, id: &str, url: &str) -> R<()> {
        self.comment(id, &format!("Pull request: {url}")).await
    }

    fn url(&self, id: &str) -> String {
        format!("{}/browse/{id}", self.base_url)
    }
}

/// One ADF paragraph per non-empty line.
fn adf(text: &str) -> Value {
    let content: Vec<Value> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| json!({"type": "paragraph", "content": [{"type": "text", "text": l}]}))
        .collect();
    json!({"type": "doc", "version": 1, "content": content})
}

/// Plain text of an ADF document (or a v2 string): text leaves, one line per block.
fn adf_text(v: &Value) -> String {
    fn walk(v: &Value, out: &mut String) {
        if let Some(t) = v.get("text").and_then(Value::as_str) {
            out.push_str(t);
        }
        if let Some(c) = v.get("content").and_then(Value::as_array) {
            for n in c {
                walk(n, out);
            }
            if v.get("type").and_then(Value::as_str) != Some("doc") {
                out.push('\n');
            }
        }
    }
    if let Some(s) = v.as_str() {
        return s.to_string();
    }
    let mut out = String::new();
    walk(v, &mut out);
    out.trim_end().to_string()
}

fn jira_message(body: &str) -> String {
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return String::new();
    };
    let mut parts: Vec<String> = v
        .get("errorMessages")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|m| m.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    if let Some(e) = v.get("errors").and_then(Value::as_object) {
        parts.extend(e.values().filter_map(|m| m.as_str().map(String::from)));
    }
    parts.join("; ")
}

/// `2026-12-19T10:00:00.000+0000` to epoch seconds.
fn parse_ts(s: &str) -> Option<i64> {
    let t = jiff::fmt::strtime::parse("%Y-%m-%dT%H:%M:%S%.f%z", s).ok()?;
    Some(t.to_timestamp().ok()?.as_second())
}
