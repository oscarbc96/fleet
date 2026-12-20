use std::path::PathBuf;

use fleet_orchestrator::config::TrackerStates;
use fleet_orchestrator::tracker::linear::LinearTracker;
use fleet_orchestrator::tracker::{Cursor, TicketState, Tracker, TrackerError};
use serde_json::{Value, json};
use wiremock::matchers::{header, method};
use wiremock::{Match, Mock, MockServer, Request, ResponseTemplate};

fn fixture(name: &str) -> Value {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/http/linear")
        .join(name);
    serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap()
}

/// Matches the GraphQL operation by the name cynic gives it (the fragment struct name).
struct Op(&'static str);
impl Match for Op {
    fn matches(&self, r: &Request) -> bool {
        let Ok(b) = serde_json::from_slice::<Value>(&r.body) else {
            return false;
        };
        b["query"].as_str().is_some_and(|q| {
            q.contains(&format!(" {}(", self.0))
                || q.contains(&format!(" {} ", self.0))
                || q.contains(&format!(" {}{{", self.0))
        })
    }
}

/// Matches when the request variables contain `needle`.
struct VarsHave(&'static str);
impl Match for VarsHave {
    fn matches(&self, r: &Request) -> bool {
        serde_json::from_slice::<Value>(&r.body)
            .is_ok_and(|b| b["variables"].to_string().contains(self.0))
    }
}

fn tracker(srv: &MockServer) -> LinearTracker {
    LinearTracker::new(
        "lin_key_example".into(),
        "ENG".into(),
        "fleet".into(),
        TrackerStates::default(),
        Some(format!("{}/graphql", srv.uri())),
    )
}

async fn mount_team(srv: &MockServer, info: &str) {
    mount(
        srv,
        "TeamByKey",
        json!({"data":{"teams":{"nodes":[{"id":"team-uuid-1"}]}}}),
    )
    .await;
    Mock::given(method("POST"))
        .and(Op("TeamInfoQuery"))
        .and(VarsHave("team-uuid-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture(info)))
        .mount(srv)
        .await;
}

async fn mount(srv: &MockServer, op: &'static str, body: Value) {
    Mock::given(method("POST"))
        .and(Op(op))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(srv)
        .await;
}

#[tokio::test]
async fn auth_header_without_bearer() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("authorization", "lin_key_example"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issue_one.json")))
        .expect(1)
        .mount(&srv)
        .await;
    let t = tracker(&srv).get("ENG-7").await.unwrap();
    assert_eq!(t.id, "ENG-7");
}

#[tokio::test]
async fn state_from_type_table() {
    let srv = MockServer::start().await;
    mount(&srv, "ListIssues", fixture("issues_page2.json")).await;
    let tr = tracker(&srv);
    let all = tr.list(None).await.unwrap();
    let by = |id: &str| all.iter().find(|t| t.id == id).unwrap().state;
    assert_eq!(by("ENG-1"), TicketState::Todo);
    assert_eq!(by("ENG-4"), TicketState::Review);

    let srv = MockServer::start().await;
    mount(&srv, "ListIssues", fixture("issues_page1.json")).await;
    // page 1 says hasNextPage; serve page 2 for the cursor.
    Mock::given(method("POST"))
        .and(Op("ListIssues"))
        .and(VarsHave("cur-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issues_page2.json")))
        .with_priority(1)
        .mount(&srv)
        .await;
    let all = tracker(&srv).list(None).await.unwrap();
    let by = |id: &str| all.iter().find(|t| t.id == id).unwrap();
    // unstarted plus the label is Ready; backlog is never Ready, even labelled.
    assert_eq!(by("ENG-3").state, TicketState::Ready);
    assert_eq!(by("ENG-2").state, TicketState::Todo);
    assert_eq!(by("ENG-1").state, TicketState::Todo);
    assert_eq!(by("ENG-4").state, TicketState::Review);
    assert_eq!(by("ENG-3").url, "https://linear.example/ENG-3");
    assert_eq!(by("ENG-3").body, "body three");
    assert_eq!(tracker(&srv).url("ENG-9"), "https://linear.app/issue/ENG-9");
}

async fn mount_issue(srv: &MockServer, state: Value) {
    let mut i = issue("ENG-3", "2026-12-19T10:00:00.000Z");
    i["state"] = state;
    mount(srv, "GetIssue", json!({"data": {"issue": i}})).await;
}

#[tokio::test]
async fn run_write_never_reopens_a_closed_issue() {
    // A-I4: an owner-cancelled issue stays cancelled; only the explicit write reopens it
    let srv = MockServer::start().await;
    mount_team(&srv, "team.json").await;
    mount_issue(&srv, json!({"name":"Canceled","type":"canceled"})).await;
    Mock::given(method("POST"))
        .and(Op("IssueUpdate"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"issueUpdate":{"success":true}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    let tr = tracker(&srv);
    tr.set_state("ENG-3", TicketState::Review).await.unwrap();
    tr.set_state_explicit("ENG-3", TicketState::Review)
        .await
        .unwrap();
}

#[tokio::test]
async fn set_state_by_name_then_type() {
    let srv = MockServer::start().await;
    mount_team(&srv, "team.json").await;
    mount_issue(&srv, json!({"name":"Todo","type":"unstarted"})).await;
    Mock::given(method("POST"))
        .and(Op("IssueUpdate"))
        .and(VarsHave("s-rev"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"issueUpdate":{"success":true}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    tracker(&srv)
        .set_state("ENG-3", TicketState::Review)
        .await
        .unwrap();

    // No state named "In Progress": falls back to the first `started` state.
    let srv = MockServer::start().await;
    mount_team(&srv, "team_started_only.json").await;
    mount_issue(&srv, json!({"name":"Todo","type":"unstarted"})).await;
    Mock::given(method("POST"))
        .and(Op("IssueUpdate"))
        .and(VarsHave("s-wip"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"issueUpdate":{"success":true}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    tracker(&srv)
        .set_state("ENG-3", TicketState::InProgress)
        .await
        .unwrap();
}

#[tokio::test]
async fn no_state_lists_available() {
    let srv = MockServer::start().await;
    mount_team(&srv, "team_started_only.json").await;
    let e = tracker(&srv)
        .set_state("ENG-3", TicketState::Done)
        .await
        .unwrap_err();
    assert_eq!(
        e,
        TrackerError::NoTransition {
            state: "done".into(),
            available: vec!["Todo".into(), "Doing".into()],
        }
    );
}

#[tokio::test]
async fn list_changed_filters_updated_at_and_pages() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(Op("ListIssues"))
        .and(VarsHave("cur-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issues_page2.json")))
        .expect(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .and(Op("ListIssues"))
        .and(VarsHave("2026-12-01T00:00:00.000Z"))
        .and(VarsHave("\"ENG\""))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issues_page1.json")))
        .expect(1)
        .mount(&srv)
        .await;
    let ch = tracker(&srv)
        .list_changed(&Cursor {
            value: Some("2026-12-01T00:00:00.000Z".into()),
            etag: None,
        })
        .await
        .unwrap();
    assert_eq!(ch.tickets.len(), 4);
    assert_eq!(ch.cursor.value.as_deref(), Some("2026-12-19T10:00:00.000Z"));
    assert!(!ch.not_modified);
}

#[tokio::test]
async fn link_pr_uses_attachment() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(Op("AttachmentLink"))
        .and(VarsHave("https://git.example/o/r/pull/9"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"attachmentLinkURL":{"success":true}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    tracker(&srv)
        .link_pr("ENG-3", "https://git.example/o/r/pull/9")
        .await
        .unwrap();
}

#[tokio::test]
async fn rate_limited_reset_parsed() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400)
                .insert_header("X-RateLimit-Requests-Reset", "1766140800000")
                .set_body_json(
                    json!({"errors":[{"message":"slow down","extensions":{"code":"RATELIMITED"}}]}),
                ),
        )
        .mount(&srv)
        .await;
    let e = tracker(&srv).get("ENG-7").await.unwrap_err();
    assert_eq!(
        e,
        TrackerError::RateLimited {
            retry_at: 1766140800
        }
    );

    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400)
                .insert_header("X-RateLimit-Requests-Remaining", "0")
                .insert_header("X-RateLimit-Requests-Reset", "1766140801000")
                .set_body_json(json!({"errors":[{"message":"x"}]})),
        )
        .mount(&srv)
        .await;
    let e = tracker(&srv).get("ENG-7").await.unwrap_err();
    // not a 429 and no RATELIMITED code: the real error shows through
    assert!(
        matches!(&e, TrackerError::Http { status: 400, msg } if msg == "x"),
        "{e:?}"
    );
}

#[tokio::test]
async fn auth_error_maps() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"errors":[{"message":"bad key","extensions":{"code":"AUTHENTICATION_ERROR"}}]}),
        ))
        .mount(&srv)
        .await;
    let e = tracker(&srv).get("ENG-7").await.unwrap_err();
    assert!(matches!(e, TrackerError::Auth(_)), "{e:?}");
    assert!(!e.to_string().contains("lin_key_example"));
}

fn page(nodes: Value, next: Option<&str>) -> Value {
    json!({"data":{"issues":{"nodes":nodes,"pageInfo":{"hasNextPage":next.is_some(),"endCursor":next}}}})
}

fn issue(id: &str, ts: &str) -> Value {
    json!({"identifier":id,"title":"t","description":"","url":format!("https://linear.example/{id}"),
        "updatedAt":ts,"state":{"name":"Todo","type":"unstarted"},"labels":{"nodes":[]}})
}

#[tokio::test]
async fn first_sync_lists_open_issues_across_three_pages() {
    let srv = MockServer::start().await;
    // first request: no cursor, and it must exclude closed states
    Mock::given(method("POST"))
        .and(Op("ListIssues"))
        .and(VarsHave("\"nin\":[\"completed\",\"canceled\"]"))
        .respond_with(ResponseTemplate::new(200).set_body_json(page(
            json!([issue("ENG-1", "2026-12-19T01:00:00.000Z")]),
            Some("c1"),
        )))
        .expect(1)
        .mount(&srv)
        .await;
    for (after, id, next, ts) in [
        ("c1", "ENG-2", Some("c2"), "2026-12-19T02:00:00.000Z"),
        ("c2", "ENG-3", None, "2026-12-19T03:00:00.000Z"),
    ] {
        Mock::given(method("POST"))
            .and(Op("ListIssues"))
            .and(VarsHave(after))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(page(json!([issue(id, ts)]), next)),
            )
            .with_priority(1)
            .expect(1)
            .mount(&srv)
            .await;
    }
    let ch = tracker(&srv)
        .list_changed(&Cursor::default())
        .await
        .unwrap();
    let ids: Vec<_> = ch.tickets.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, ["ENG-1", "ENG-2", "ENG-3"]);
    assert_eq!(ch.cursor.value.as_deref(), Some("2026-12-19T03:00:00.000Z"));
}

#[tokio::test]
async fn team_uuid_resolved_once_from_key() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(Op("TeamByKey"))
        .and(VarsHave("\"ENG\""))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"teams":{"nodes":[{"id":"team-uuid-1"}]}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .and(Op("TeamInfoQuery"))
        .and(VarsHave("team-uuid-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("team.json")))
        .expect(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .and(Op("IssueUpdate"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"issueUpdate":{"success":true}}})),
        )
        .mount(&srv)
        .await;
    let tr = tracker(&srv);
    tr.set_state("ENG-3", TicketState::Done).await.unwrap();
    tr.set_state("ENG-3", TicketState::Cancelled).await.unwrap();
}

#[tokio::test]
async fn success_with_zero_remaining_is_kept_and_next_call_waits() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("X-RateLimit-Requests-Remaining", "0")
                .insert_header("X-RateLimit-Requests-Reset", "4102444800000")
                .set_body_json(json!({"data":{"commentCreate":{"success":true}}})),
        )
        .expect(1)
        .mount(&srv)
        .await;
    let tr = tracker(&srv);
    tr.comment("ENG-3", "hello").await.unwrap();
    let e = tr.comment("ENG-3", "again").await.unwrap_err();
    assert_eq!(
        e,
        TrackerError::RateLimited {
            retry_at: 4102444800
        }
    );
}

#[tokio::test]
async fn plain_429_is_rate_limited_and_403_is_not_auth() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429).insert_header("X-RateLimit-Requests-Reset", "1766140800000"),
        )
        .mount(&srv)
        .await;
    let e = tracker(&srv).get("ENG-7").await.unwrap_err();
    assert_eq!(
        e,
        TrackerError::RateLimited {
            retry_at: 1766140800
        }
    );

    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(403).set_body_json(
            json!({"errors":[{"message":"no access to team","extensions":{"code":"FORBIDDEN"}}]}),
        ))
        .mount(&srv)
        .await;
    let e = tracker(&srv).get("ENG-7").await.unwrap_err();
    assert!(matches!(e, TrackerError::Http { status: 403, .. }), "{e:?}");
}

fn labels_page(mut nodes: Value, next: Option<&str>) -> Value {
    // Linear always sends `team`, null for a workspace label
    for n in nodes.as_array_mut().unwrap() {
        n.as_object_mut()
            .unwrap()
            .entry("team")
            .or_insert(Value::Null);
    }
    json!({"data":{"issueLabels":{"nodes":nodes,"pageInfo":{"hasNextPage":next.is_some(),"endCursor":next}}}})
}

async fn mount_create(srv: &MockServer) {
    mount_team(srv, "team.json").await;
    Mock::given(method("POST"))
        .and(Op("IssueCreate"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data":{"issueCreate":{
            "success":true,"issue":issue("ENG-9","2026-12-19T10:00:00.000Z")}}})),
        )
        .mount(srv)
        .await;
}

#[tokio::test]
async fn create_resolves_labels_across_pages_and_drops_unknown() {
    let srv = MockServer::start().await;
    mount_create(&srv).await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .and(VarsHave("lp1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(labels_page(json!([{"id":"l-fleet","name":"fleet"}]), None)),
        )
        .with_priority(1)
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(labels_page(
            json!([{"id":"l-bug","name":"bug"}]),
            Some("lp1"),
        )))
        .mount(&srv)
        .await;
    let t = tracker(&srv)
        .create(fleet_orchestrator::tracker::NewTicket {
            title: "x".into(),
            labels: vec!["Fleet".into(), "bug".into(), "nope".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(t.id, "ENG-9");
    let reqs = srv.received_requests().await.unwrap();
    let c = reqs
        .iter()
        .find(|r| String::from_utf8_lossy(&r.body).contains("IssueCreate"))
        .unwrap();
    let b: Value = serde_json::from_slice(&c.body).unwrap();
    assert_eq!(
        b["variables"]["input"]["labelIds"],
        json!(["l-fleet", "l-bug"])
    );
    assert_eq!(b["variables"]["input"]["teamId"], "team-uuid-1");
}

#[tokio::test]
async fn create_errors_when_ready_label_is_missing() {
    let srv = MockServer::start().await;
    mount_create(&srv).await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(labels_page(json!([{"id":"l-bug","name":"bug"}]), None)),
        )
        .mount(&srv)
        .await;
    let e = tracker(&srv)
        .create(fleet_orchestrator::tracker::NewTicket {
            title: "x".into(),
            labels: vec!["fleet".into()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(e, TrackerError::Other(m) if m.contains("ready label")));
}

fn new_ticket(labels: &[&str]) -> fleet_orchestrator::tracker::NewTicket {
    fleet_orchestrator::tracker::NewTicket {
        title: "x".into(),
        labels: labels.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

fn create_label_ids(reqs: &[Request]) -> Vec<Value> {
    reqs.iter()
        .filter(|r| String::from_utf8_lossy(&r.body).contains("IssueCreate"))
        .map(|r| {
            let b: Value = serde_json::from_slice(&r.body).unwrap();
            b["variables"]["input"]["labelIds"].clone()
        })
        .collect()
}

#[tokio::test]
async fn labels_of_other_teams_are_ignored_and_team_label_wins() {
    let srv = MockServer::start().await;
    mount_create(&srv).await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(labels_page(
            json!([
                {"id":"l-ws","name":"fleet","team":null},
                {"id":"l-other","name":"fleet","team":{"id":"team-uuid-2"}},
                {"id":"l-mine","name":"fleet","team":{"id":"team-uuid-1"}},
                {"id":"l-bug-other","name":"bug","team":{"id":"team-uuid-2"}}
            ]),
            None,
        )))
        .mount(&srv)
        .await;
    tracker(&srv)
        .create(new_ticket(&["fleet", "bug"]))
        .await
        .unwrap();
    let reqs = srv.received_requests().await.unwrap();
    assert_eq!(create_label_ids(&reqs), vec![json!(["l-mine"])]);
}

#[tokio::test]
async fn ready_label_only_in_another_team_is_an_error() {
    let srv = MockServer::start().await;
    mount_create(&srv).await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .respond_with(ResponseTemplate::new(200).set_body_json(labels_page(
            json!([{"id":"l-other","name":"fleet","team":{"id":"team-uuid-2"}}]),
            None,
        )))
        .mount(&srv)
        .await;
    let e = tracker(&srv)
        .create(new_ticket(&["fleet"]))
        .await
        .unwrap_err();
    assert!(matches!(e, TrackerError::Other(m) if m.contains("ready label")));
}

#[tokio::test]
async fn label_map_is_cached_and_refreshed_once_on_unknown_name() {
    let srv = MockServer::start().await;
    mount_create(&srv).await;
    Mock::given(method("POST"))
        .and(Op("ListLabels"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(labels_page(json!([{"id":"l-fleet","name":"fleet"}]), None)),
        )
        .mount(&srv)
        .await;
    let tr = tracker(&srv);
    let count = |reqs: &[Request]| {
        reqs.iter()
            .filter(|r| String::from_utf8_lossy(&r.body).contains("query ListLabels"))
            .count()
    };
    tr.create(new_ticket(&["fleet"])).await.unwrap();
    tr.create(new_ticket(&["fleet"])).await.unwrap();
    assert_eq!(count(&srv.received_requests().await.unwrap()), 1);
    // unknown name: one refresh, then dropped
    tr.create(new_ticket(&["fleet", "nope"])).await.unwrap();
    assert_eq!(count(&srv.received_requests().await.unwrap()), 2);
}
