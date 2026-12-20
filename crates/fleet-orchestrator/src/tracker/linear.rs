//! Linear tracker. Queries are typed with cynic against the vendored schema in
//! `schemas/linear.graphql` (a trimmed subset of Linear's schema, see `schemas/trim_linear.py`), so a field missing from the schema fails the build. Requests go
//! out through this crate's reqwest; cynic only builds the operation and decodes the reply.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cynic::{MutationBuilder, QueryBuilder};

use super::{Changed, Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError};
use crate::config::{TrackerBackend, TrackerStates};

pub const DEFAULT_ENDPOINT: &str = "https://api.linear.app/graphql";

#[cynic::schema("linear")]
mod schema {}

/// Linear's `DateTime` scalar (reads) and `DateTimeOrDuration` (filters), both carried as text.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[serde(transparent)]
struct DateTime(String);
cynic::impl_scalar!(DateTime, schema::DateTime);

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[serde(transparent)]
struct DateTimeOrDuration(String);
cynic::impl_scalar!(DateTimeOrDuration, schema::DateTimeOrDuration);

// ---- fragments -----------------------------------------------------------------------

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "WorkflowState")]
struct StateNode {
    id: cynic::Id,
    name: String,
    #[cynic(rename = "type")]
    type_: String,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "IssueLabel")]
struct LabelName {
    name: String,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "IssueLabelConnection")]
struct LabelNames {
    nodes: Vec<LabelName>,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Issue")]
struct IssueNode {
    identifier: String,
    title: String,
    description: Option<String>,
    url: String,
    updated_at: DateTime,
    state: StateRef,
    labels: LabelNames,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "WorkflowState")]
struct StateRef {
    name: String,
    #[cynic(rename = "type")]
    type_: String,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "PageInfo")]
struct PageInfoNode {
    has_next_page: bool,
    end_cursor: Option<String>,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "IssueConnection")]
struct IssuePage {
    nodes: Vec<IssueNode>,
    page_info: PageInfoNode,
}

// ---- inputs --------------------------------------------------------------------------

#[derive(cynic::InputObject, Debug, Clone)]
struct StringComparator {
    #[cynic(skip_serializing_if = "Option::is_none")]
    eq: Option<String>,
    #[cynic(skip_serializing_if = "Option::is_none")]
    nin: Option<Vec<String>>,
}

#[derive(cynic::InputObject, Debug, Clone)]
struct DateComparator {
    #[cynic(skip_serializing_if = "Option::is_none")]
    gt: Option<DateTimeOrDuration>,
}

#[derive(cynic::InputObject, Debug, Clone)]
struct TeamFilter {
    #[cynic(skip_serializing_if = "Option::is_none")]
    key: Option<StringComparator>,
}

#[derive(cynic::InputObject, Debug, Clone)]
struct WorkflowStateFilter {
    #[cynic(rename = "type", skip_serializing_if = "Option::is_none")]
    type_: Option<StringComparator>,
}

#[derive(cynic::InputObject, Debug, Clone)]
struct IssueFilter {
    #[cynic(skip_serializing_if = "Option::is_none")]
    team: Option<TeamFilter>,
    #[cynic(skip_serializing_if = "Option::is_none")]
    updated_at: Option<DateComparator>,
    #[cynic(skip_serializing_if = "Option::is_none")]
    state: Option<WorkflowStateFilter>,
}

#[derive(cynic::InputObject, Debug)]
struct IssueUpdateInput {
    #[cynic(skip_serializing_if = "Option::is_none")]
    state_id: Option<String>,
}

#[derive(cynic::InputObject, Debug)]
struct IssueCreateInput {
    team_id: String,
    title: Option<String>,
    #[cynic(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[cynic(skip_serializing_if = "Option::is_none")]
    label_ids: Option<Vec<String>>,
}

#[derive(cynic::InputObject, Debug)]
struct CommentCreateInput {
    issue_id: Option<String>,
    body: Option<String>,
}

// ---- operations ----------------------------------------------------------------------

#[derive(cynic::QueryVariables, Debug)]
struct ListIssuesVars {
    filter: IssueFilter,
    after: Option<String>,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Query", variables = "ListIssuesVars")]
struct ListIssues {
    #[arguments(filter: $filter, first: 250, after: $after, orderBy: "updatedAt")]
    issues: IssuePage,
}

#[derive(cynic::QueryVariables, Debug)]
struct IdVars {
    id: String,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Query", variables = "IdVars")]
struct GetIssue {
    #[arguments(id: $id)]
    issue: IssueNode,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "WorkflowStateConnection")]
struct StateList {
    nodes: Vec<StateNode>,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "IssueLabel")]
struct LabelEntry {
    id: cynic::Id,
    name: String,
    /// Null for a workspace label.
    team: Option<TeamId>,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "IssueLabelConnection")]
struct LabelList {
    nodes: Vec<LabelEntry>,
    page_info: PageInfoNode,
}

#[derive(cynic::QueryVariables, Debug)]
struct LabelsVars {
    after: Option<String>,
}

/// Every label the key can see: team labels and workspace labels.
#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Query", variables = "LabelsVars")]
struct ListLabels {
    #[arguments(first: 250, after: $after)]
    issue_labels: LabelList,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Team")]
struct TeamNode {
    id: cynic::Id,
    #[arguments(first: 100)]
    states: StateList,
}

#[derive(cynic::QueryFragment, Debug, Clone)]
#[cynic(graphql_type = "Team")]
struct TeamId {
    id: cynic::Id,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "TeamConnection")]
struct TeamIds {
    nodes: Vec<TeamId>,
}

#[derive(cynic::QueryVariables, Debug)]
struct TeamByKeyVars {
    filter: TeamFilter,
}

/// Resolves the team UUID from its key; `team(id:)` takes the UUID, never the key.
#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Query", variables = "TeamByKeyVars")]
struct TeamByKey {
    #[arguments(filter: $filter, first: 1)]
    teams: TeamIds,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Query", variables = "IdVars")]
struct TeamInfoQuery {
    #[arguments(id: $id)]
    team: TeamNode,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "IssuePayload")]
struct IssueUpdatePayload {
    success: bool,
}

#[derive(cynic::QueryVariables, Debug)]
struct IssueUpdateVars {
    id: String,
    input: IssueUpdateInput,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Mutation", variables = "IssueUpdateVars")]
struct IssueUpdate {
    #[arguments(id: $id, input: $input)]
    issue_update: IssueUpdatePayload,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "CommentPayload")]
struct CommentPayloadNode {
    success: bool,
}

#[derive(cynic::QueryVariables, Debug)]
struct CommentVars {
    input: CommentCreateInput,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Mutation", variables = "CommentVars")]
struct CommentCreate {
    #[arguments(input: $input)]
    comment_create: CommentPayloadNode,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "IssuePayload")]
struct IssueCreatePayload {
    success: bool,
    issue: Option<IssueNode>,
}

#[derive(cynic::QueryVariables, Debug)]
struct IssueCreateVars {
    input: IssueCreateInput,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Mutation", variables = "IssueCreateVars")]
struct IssueCreate {
    #[arguments(input: $input)]
    issue_create: IssueCreatePayload,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "AttachmentPayload")]
struct AttachmentPayloadNode {
    success: bool,
}

#[derive(cynic::QueryVariables, Debug)]
struct LinkVars {
    issue_id: String,
    url: String,
}

#[derive(cynic::QueryFragment, Debug)]
#[cynic(graphql_type = "Mutation", variables = "LinkVars")]
struct AttachmentLink {
    #[cynic(rename = "attachmentLinkURL")]
    #[arguments(issueId: $issue_id, url: $url)]
    attachment_link_url: AttachmentPayloadNode,
}

// ---- tracker -------------------------------------------------------------------------

type LabelRow = (String, String, Option<String>);

#[derive(Clone)]
struct TeamInfo {
    id: String,
    /// (id, name, type) in the order Linear returns them.
    states: Vec<(String, String, String)>,
}

pub struct LinearTracker {
    http: reqwest::Client,
    api_key: String,
    team_key: String,
    ready_label: String,
    states: TrackerStates,
    endpoint: String,
    team: Mutex<Option<Arc<TeamInfo>>>,
    /// Unix seconds before which Linear asked us to stay quiet.
    quiet_until: Mutex<i64>,
    /// (id, name, owning team uuid) for every label seen; refreshed on an unknown name.
    labels: Mutex<Option<Arc<Vec<LabelRow>>>>,
    urls: Mutex<HashMap<String, String>>,
}

impl LinearTracker {
    pub fn new(
        api_key: String,
        team_key: String,
        ready_label: String,
        states: TrackerStates,
        endpoint: Option<String>,
    ) -> LinearTracker {
        LinearTracker {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .user_agent(crate::BIN_NAME)
                .build()
                .unwrap_or_default(),
            api_key,
            team_key,
            ready_label,
            states,
            endpoint: endpoint.unwrap_or_else(|| DEFAULT_ENDPOINT.to_string()),
            team: Mutex::new(None),
            quiet_until: Mutex::new(0),
            labels: Mutex::new(None),
            urls: Mutex::new(HashMap::new()),
        }
    }

    async fn exec<Q, V>(&self, op: cynic::Operation<Q, V>) -> Result<Q, TrackerError>
    where
        Q: serde::de::DeserializeOwned,
        V: serde::Serialize,
    {
        let quiet = *self.quiet_until.lock().unwrap();
        if quiet > now_secs() {
            return Err(TrackerError::RateLimited { retry_at: quiet });
        }
        let resp = self
            .http
            .post(&self.endpoint)
            .header("Authorization", &self.api_key)
            .json(&op)
            .send()
            .await
            // reqwest errors can carry the URL only; the key is a header and never printed.
            .map_err(|e| TrackerError::Network(e.without_url().to_string()))?;
        let status = resp.status().as_u16();
        let reset = header_i64(resp.headers(), "x-ratelimit-requests-reset");
        let remaining = header_i64(resp.headers(), "x-ratelimit-requests-remaining");
        let text = resp
            .text()
            .await
            .map_err(|e| TrackerError::Network(e.without_url().to_string()))?;
        let body: Option<serde_json::Value> = serde_json::from_str(&text).ok();
        let codes: Vec<String> = body
            .as_ref()
            .and_then(|b| b.get("errors"))
            .and_then(|e| e.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|e| e.pointer("/extensions/code").and_then(|c| c.as_str()))
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let retry_at = reset.map(|ms| ms / 1000).unwrap_or_else(|| now_secs() + 60);
        if remaining == Some(0) {
            // The request that spends the last unit still succeeded: keep its result and
            // make the NEXT call wait. Retrying a write here would duplicate it.
            *self.quiet_until.lock().unwrap() = retry_at;
        }
        if codes.iter().any(|c| c == "RATELIMITED") || status == 429 {
            return Err(TrackerError::RateLimited { retry_at });
        }
        if codes.iter().any(|c| c == "AUTHENTICATION_ERROR") || status == 401 {
            return Err(TrackerError::Auth("linear rejected the api key".into()));
        }
        let Some(body) = body else {
            return Err(TrackerError::Http {
                status,
                msg: format!("unreadable response ({} bytes)", text.len()),
            });
        };
        let parsed: cynic::GraphQlResponse<Q> = serde_json::from_value(body)
            .map_err(|e| TrackerError::Other(format!("decode linear response: {e}")))?;
        if let Some(errs) = parsed.errors.as_ref().filter(|e| !e.is_empty()) {
            let msg = errs
                .iter()
                .map(|e| e.message.clone())
                .collect::<Vec<_>>()
                .join("; ");
            if msg.to_ascii_lowercase().contains("not found") {
                return Err(TrackerError::NotFound(msg));
            }
            return Err(TrackerError::Http { status, msg });
        }
        if status >= 400 {
            return Err(TrackerError::Http {
                status,
                msg: "request failed".into(),
            });
        }
        parsed
            .data
            .ok_or_else(|| TrackerError::Other("linear response had no data".into()))
    }

    async fn team_info(&self) -> Result<Arc<TeamInfo>, TrackerError> {
        if let Some(t) = self.team.lock().unwrap().clone() {
            return Ok(t);
        }
        let found = self
            .exec(TeamByKey::build(TeamByKeyVars {
                filter: TeamFilter {
                    key: Some(StringComparator {
                        eq: Some(self.team_key.clone()),
                        nin: None,
                    }),
                },
            }))
            .await?
            .teams
            .nodes;
        let uuid = found
            .into_iter()
            .next()
            .ok_or_else(|| {
                TrackerError::Other(format!("linear team {:?} not found", self.team_key))
            })?
            .id
            .into_inner();
        let q = self
            .exec(TeamInfoQuery::build(IdVars { id: uuid }))
            .await?
            .team;
        let info = Arc::new(TeamInfo {
            id: q.id.into_inner(),
            states: q
                .states
                .nodes
                .into_iter()
                .map(|s| (s.id.into_inner(), s.name, s.type_))
                .collect(),
        });
        *self.team.lock().unwrap() = Some(info.clone());
        Ok(info)
    }

    /// Every label the key can see (all teams and the workspace), all pages.
    async fn fetch_labels(&self) -> Result<Vec<LabelRow>, TrackerError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self
                .exec(ListLabels::build(LabelsVars {
                    after: after.clone(),
                }))
                .await?
                .issue_labels;
            out.extend(
                page.nodes
                    .into_iter()
                    .map(|l| (l.id.into_inner(), l.name, l.team.map(|t| t.id.into_inner()))),
            );
            match (page.page_info.has_next_page, page.page_info.end_cursor) {
                (true, Some(c)) if after.as_ref() != Some(&c) => after = Some(c),
                _ => return Ok(out),
            }
        }
    }

    /// The id of label `name` for `team`: this team's label first, else a workspace label.
    /// Labels of other teams never match. An unknown name refreshes the cache once.
    async fn label_id(&self, team: &str, name: &str) -> Result<Option<String>, TrackerError> {
        let find = |rows: &[LabelRow]| {
            let same = |r: &&LabelRow| r.1.eq_ignore_ascii_case(name);
            rows.iter()
                .filter(same)
                .find(|r| r.2.as_deref() == Some(team))
                .or_else(|| rows.iter().filter(same).find(|r| r.2.is_none()))
                .map(|r| r.0.clone())
        };
        let cached = self.labels.lock().unwrap().clone();
        if let Some(rows) = cached
            && let Some(id) = find(&rows)
        {
            return Ok(Some(id));
        }
        let rows = Arc::new(self.fetch_labels().await?);
        *self.labels.lock().unwrap() = Some(rows.clone());
        Ok(find(&rows))
    }

    fn to_ticket(&self, n: IssueNode) -> Ticket {
        let labels: Vec<String> = n.labels.nodes.into_iter().map(|l| l.name).collect();
        let state = map_state(
            &n.state.type_,
            &n.state.name,
            &labels,
            &self.ready_label,
            review_name(&self.states),
        );
        self.urls
            .lock()
            .unwrap()
            .insert(n.identifier.clone(), n.url.clone());
        Ticket {
            id: n.identifier,
            title: n.title,
            state,
            labels,
            body: n.description.unwrap_or_default(),
            url: n.url,
            updated_at: jiff::Timestamp::from_str_lossy(&n.updated_at.0),
        }
    }

    fn base_filter(&self) -> IssueFilter {
        IssueFilter {
            team: Some(TeamFilter {
                key: Some(StringComparator {
                    eq: Some(self.team_key.clone()),
                    nin: None,
                }),
            }),
            updated_at: None,
            state: None,
        }
    }

    /// All pages of `filter`, newest update first.
    async fn fetch_issues(&self, filter: IssueFilter) -> Result<Vec<IssueNode>, TrackerError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self
                .exec(ListIssues::build(ListIssuesVars {
                    filter: filter.clone(),
                    after: after.clone(),
                }))
                .await?
                .issues;
            out.extend(page.nodes);
            match (page.page_info.has_next_page, page.page_info.end_cursor) {
                (true, Some(c)) if after.as_ref() != Some(&c) => after = Some(c),
                _ => return Ok(out),
            }
        }
    }
}

trait TimestampLossy {
    fn from_str_lossy(s: &str) -> Option<i64>;
}
impl TimestampLossy for jiff::Timestamp {
    fn from_str_lossy(s: &str) -> Option<i64> {
        s.parse::<jiff::Timestamp>().ok().map(|t| t.as_second())
    }
}

fn open_states() -> WorkflowStateFilter {
    WorkflowStateFilter {
        type_: Some(StringComparator {
            eq: None,
            nin: Some(vec!["completed".into(), "canceled".into()]),
        }),
    }
}

fn header_i64(h: &reqwest::header::HeaderMap, name: &str) -> Option<i64> {
    h.get(name)?.to_str().ok()?.trim().parse().ok()
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn review_name(s: &TrackerStates) -> &str {
    if s.review.is_empty() {
        "In Review"
    } else {
        &s.review
    }
}

/// Workflow state type to ticket state. Ready is `unstarted` plus the ready label; backlog is
/// never Ready.
fn map_state(
    ty: &str,
    name: &str,
    labels: &[String],
    ready_label: &str,
    review: &str,
) -> TicketState {
    match ty {
        "unstarted" => {
            if labels.iter().any(|l| l.eq_ignore_ascii_case(ready_label)) {
                TicketState::Ready
            } else {
                TicketState::Todo
            }
        }
        "started" => {
            if name.eq_ignore_ascii_case(review) {
                TicketState::Review
            } else {
                TicketState::InProgress
            }
        }
        "completed" => TicketState::Done,
        "canceled" => TicketState::Cancelled,
        _ => TicketState::Todo,
    }
}

/// The workflow state type and configured (or default) name for a target state.
fn target(s: TicketState, st: &TrackerStates) -> Option<(&'static str, Option<String>)> {
    let pick = |v: &str, d: &str| {
        Some(if v.is_empty() {
            d.to_string()
        } else {
            v.to_string()
        })
    };
    Some(match s {
        TicketState::Todo | TicketState::Ready => ("unstarted", None),
        TicketState::InProgress => ("started", pick(&st.in_progress, "In Progress")),
        TicketState::Review => ("started", pick(&st.review, "In Review")),
        TicketState::Done => ("completed", pick(&st.done, "Done")),
        TicketState::Cancelled => ("canceled", pick(&st.cancelled, "Canceled")),
        TicketState::Blocked => return None,
    })
}

#[async_trait]
impl Tracker for LinearTracker {
    fn backend(&self) -> TrackerBackend {
        TrackerBackend::Linear
    }

    async fn list_changed(&self, since: &Cursor) -> Result<Changed, TrackerError> {
        let mut filter = self.base_filter();
        if let Some(v) = &since.value {
            filter.updated_at = Some(DateComparator {
                gt: Some(DateTimeOrDuration(v.clone())),
            });
        }
        if since.value.is_none() {
            // First sync: open issues only; closed ones arrive through the cursor later.
            filter.state = Some(open_states());
        }
        let nodes = self.fetch_issues(filter).await?;
        let newest = nodes
            .iter()
            .map(|n| n.updated_at.0.clone())
            .max()
            .or_else(|| since.value.clone());
        let tickets = nodes.into_iter().map(|n| self.to_ticket(n)).collect();
        Ok(Changed {
            tickets,
            cursor: Cursor {
                value: newest,
                etag: None,
            },
            not_modified: false,
        })
    }

    async fn list(&self, state: Option<TicketState>) -> Result<Vec<Ticket>, TrackerError> {
        let mut filter = self.base_filter();
        if state.is_none_or(|s| !s.is_closed()) {
            filter.state = Some(open_states());
        }
        let nodes = self.fetch_issues(filter).await?;
        Ok(nodes
            .into_iter()
            .map(|n| self.to_ticket(n))
            .filter(|t| state.is_none_or(|s| t.state == s))
            .collect())
    }

    async fn get(&self, id: &str) -> Result<Ticket, TrackerError> {
        let n = self
            .exec(GetIssue::build(IdVars { id: id.to_string() }))
            .await?
            .issue;
        Ok(self.to_ticket(n))
    }

    /// A run-driven write never reopens a ticket the owner closed.
    async fn set_state(&self, id: &str, s: TicketState) -> Result<(), TrackerError> {
        if !s.is_closed() && self.get(id).await?.state.is_closed() {
            return Ok(());
        }
        self.set_state_explicit(id, s).await
    }

    async fn set_state_explicit(&self, id: &str, s: TicketState) -> Result<(), TrackerError> {
        let info = self.team_info().await?;
        let no = || TrackerError::NoTransition {
            state: s.as_str().to_string(),
            available: info.states.iter().map(|x| x.1.clone()).collect(),
        };
        let (ty, name) = target(s, &self.states).ok_or_else(no)?;
        let chosen = name
            .as_deref()
            .and_then(|n| info.states.iter().find(|x| x.1.eq_ignore_ascii_case(n)))
            .or_else(|| info.states.iter().find(|x| x.2 == ty))
            .ok_or_else(no)?;
        let out = self
            .exec(IssueUpdate::build(IssueUpdateVars {
                id: id.to_string(),
                input: IssueUpdateInput {
                    state_id: Some(chosen.0.clone()),
                },
            }))
            .await?;
        if out.issue_update.success {
            Ok(())
        } else {
            Err(TrackerError::Other(
                "linear refused the state change".into(),
            ))
        }
    }

    async fn comment(&self, id: &str, text: &str) -> Result<(), TrackerError> {
        let out = self
            .exec(CommentCreate::build(CommentVars {
                input: CommentCreateInput {
                    issue_id: Some(id.to_string()),
                    body: Some(text.to_string()),
                },
            }))
            .await?;
        if out.comment_create.success {
            Ok(())
        } else {
            Err(TrackerError::Other("linear refused the comment".into()))
        }
    }

    async fn create(&self, t: NewTicket) -> Result<Ticket, TrackerError> {
        let info = self.team_info().await?;
        let mut label_ids: Vec<String> = Vec::new();
        if !t.labels.is_empty() {
            for l in &t.labels {
                match self.label_id(&info.id, l).await? {
                    Some(id) => label_ids.push(id),
                    None if l.eq_ignore_ascii_case(&self.ready_label) => {
                        return Err(TrackerError::Other(format!(
                            "ready label {l:?} does not exist in linear"
                        )));
                    }
                    None => tracing::warn!(label = %l, "linear label not found, dropped"),
                }
            }
        }
        let out = self
            .exec(IssueCreate::build(IssueCreateVars {
                input: IssueCreateInput {
                    team_id: info.id.clone(),
                    title: Some(t.title),
                    description: (!t.body.is_empty()).then_some(t.body),
                    label_ids: (!label_ids.is_empty()).then_some(label_ids),
                },
            }))
            .await?
            .issue_create;
        match out.issue {
            Some(n) if out.success => Ok(self.to_ticket(n)),
            _ => Err(TrackerError::Other("linear refused the new issue".into())),
        }
    }

    async fn link_pr(&self, id: &str, url: &str) -> Result<(), TrackerError> {
        let out = self
            .exec(AttachmentLink::build(LinkVars {
                issue_id: id.to_string(),
                url: url.to_string(),
            }))
            .await?;
        if out.attachment_link_url.success {
            Ok(())
        } else {
            Err(TrackerError::Other("linear refused the link".into()))
        }
    }

    fn url(&self, id: &str) -> String {
        self.urls
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_else(|| format!("https://linear.app/issue/{id}"))
    }
}
