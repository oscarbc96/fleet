//! GitHub issues tracker against a mocked API (wiremock), repo `example-org/demo`.
use std::path::Path;
use std::sync::Arc;

use fleet_orchestrator::config::{TrackerBackend, TrackerCfg};
use fleet_orchestrator::forge::RepoRef;
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::tracker::github::GithubTracker;
use fleet_orchestrator::tracker::{
    Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError, is_ready,
};
use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn fixture(name: &str) -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/http/github");
    serde_json::from_str(&std::fs::read_to_string(p.join(name)).unwrap()).unwrap()
}

fn tracker(server: &MockServer) -> GithubTracker {
    let repo = RepoRef {
        owner: "example-org".into(),
        name: "demo".into(),
    };
    GithubTracker::new(repo, "tok".into(), "fleet".into(), Some(server.uri())).unwrap()
}

const ISSUES: &str = "/repos/example-org/demo/issues";

fn issue_path(n: u32) -> String {
    format!("{ISSUES}/{n}")
}

fn json_resp(v: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(v)
}

fn by_id(ts: &[Ticket], id: &str) -> Ticket {
    ts.iter().find(|t| t.id == id).unwrap().clone()
}

#[tokio::test]
async fn state_mapping_table() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(json_resp(fixture("issues_all.json")))
        .mount(&s)
        .await;
    let ts = tracker(&s).list(None).await.unwrap();
    assert_eq!(ts.len(), 5, "the pull request is skipped");
    assert_eq!(by_id(&ts, "GH-1").state, TicketState::Todo);
    assert_eq!(by_id(&ts, "GH-2").state, TicketState::Ready);
    // ready label plus a status label reads as the status
    assert_eq!(by_id(&ts, "GH-3").state, TicketState::InProgress);
    assert_eq!(by_id(&ts, "GH-4").state, TicketState::Done);
    assert_eq!(by_id(&ts, "GH-5").state, TicketState::Cancelled);
    assert!(is_ready(&by_id(&ts, "GH-2"), "fleet"));
    assert!(!is_ready(&by_id(&ts, "GH-3"), "fleet"));
    let t = by_id(&ts, "GH-2");
    assert_eq!(t.title, "Open ready");
    assert_eq!(t.url, "https://github.com/example-org/demo/issues/2");
    assert!(t.updated_at.is_some());
    assert_eq!(tracker(&s).backend(), TrackerBackend::Github);
}

fn open_issue(n: u32, labels: &[&str]) -> Value {
    let mut v = fixture("issue_todo.json");
    v["number"] = json!(n);
    v["labels"] = json!(
        labels
            .iter()
            .map(|l| json!({"name": l}))
            .collect::<Vec<_>>()
    );
    v
}

#[tokio::test]
async fn status_labels_never_make_ready_by_themselves() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(json_resp(json!([
            open_issue(10, &["status:ready"]),
            open_issue(11, &["status:ready", "fleet"]),
            open_issue(12, &["status:done"]),
            open_issue(13, &["status:cancelled", "fleet"]),
            open_issue(14, &["status:blocked"]),
            open_issue(15, &["status:review"]),
            open_issue(16, &["status:bogus", "fleet"]),
        ])))
        .mount(&s)
        .await;
    let ts = tracker(&s).list(None).await.unwrap();
    assert_eq!(by_id(&ts, "GH-10").state, TicketState::Todo);
    assert_eq!(by_id(&ts, "GH-11").state, TicketState::Ready);
    assert_eq!(by_id(&ts, "GH-12").state, TicketState::Todo);
    assert_eq!(by_id(&ts, "GH-13").state, TicketState::Todo);
    assert_eq!(by_id(&ts, "GH-14").state, TicketState::Blocked);
    assert_eq!(by_id(&ts, "GH-15").state, TicketState::Review);
    assert_eq!(by_id(&ts, "GH-16").state, TicketState::Todo);
}

#[tokio::test]
async fn get_maps_one_issue() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(5)))
        .respond_with(json_resp(fixture("issue_cancelled.json")))
        .mount(&s)
        .await;
    let t = tracker(&s).get("GH-5").await.unwrap();
    assert_eq!(t.state, TicketState::Cancelled);
    assert!(matches!(
        tracker(&s).get("nope").await,
        Err(TrackerError::Other(_) | TrackerError::NotFound(_))
    ));
}

#[tokio::test]
async fn set_done_closes_completed_and_drops_status() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(3)))
        .respond_with(json_resp(fixture("issue_status.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(3)))
        .and(header("authorization", "Bearer tok"))
        .and(body_partial_json(json!({
            "state": "closed", "state_reason": "completed", "labels": ["fleet"]
        })))
        .respond_with(json_resp(fixture("issue_done.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-3", TicketState::Done)
        .await
        .unwrap();
}

#[tokio::test]
async fn set_cancelled_closes_not_planned() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(2)))
        .respond_with(json_resp(fixture("issue_ready.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(2)))
        .and(body_partial_json(json!({
            "state": "closed", "state_reason": "not_planned"
        })))
        .respond_with(json_resp(fixture("issue_cancelled.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-2", TicketState::Cancelled)
        .await
        .unwrap();
}

#[tokio::test]
async fn explicit_status_reopens_a_closed_issue() {
    for (state, label) in [
        (TicketState::InProgress, "status:in-progress"),
        (TicketState::Review, "status:review"),
    ] {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(issue_path(4)))
            .respond_with(json_resp(fixture("issue_done.json")))
            .mount(&s)
            .await;
        Mock::given(method("PATCH"))
            .and(path(issue_path(4)))
            .and(body_partial_json(
                json!({"state": "open", "labels": [label]}),
            ))
            .respond_with(json_resp(fixture("issue_status.json")))
            .expect(1)
            .mount(&s)
            .await;
        tracker(&s).set_state_explicit("GH-4", state).await.unwrap();
    }
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(4)))
        .respond_with(json_resp(fixture("issue_done.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(4)))
        .and(body_partial_json(
            json!({"state": "open", "labels": ["fleet"]}),
        ))
        .respond_with(json_resp(fixture("issue_ready.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state_explicit("GH-4", TicketState::Ready)
        .await
        .unwrap();
}

#[tokio::test]
async fn set_ready_adds_ready_label_and_todo_keeps_it() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(3)))
        .respond_with(json_resp(fixture("issue_status.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(3)))
        .and(body_partial_json(json!({"labels": ["fleet"]})))
        .respond_with(json_resp(fixture("issue_ready.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-3", TicketState::Ready)
        .await
        .unwrap();
    s.reset().await;
    Mock::given(method("GET"))
        .and(path(issue_path(3)))
        .respond_with(json_resp(fixture("issue_status.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(3)))
        .and(body_partial_json(json!({"labels": ["fleet"]})))
        .and(|r: &wiremock::Request| {
            serde_json::from_slice::<serde_json::Value>(&r.body)
                .map(|v| v.get("state").is_none())
                .unwrap_or(false)
        })
        .respond_with(json_resp(fixture("issue_todo.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-3", TicketState::Todo)
        .await
        .unwrap();
}

#[tokio::test]
async fn missing_status_label_is_created_on_422() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(1)))
        .respond_with(json_resp(fixture("issue_todo.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(1)))
        .respond_with(ResponseTemplate::new(422).set_body_json(json!({
            "message": "Validation Failed",
            "errors": [{"resource": "Label", "code": "not_found"}]
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("POST"))
        .and(path("/repos/example-org/demo/labels"))
        .and(body_partial_json(json!({"name": "status:blocked"})))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"name": "status:blocked"})))
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(1)))
        .respond_with(json_resp(fixture("issue_status.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-1", TicketState::Blocked)
        .await
        .unwrap();
}

#[tokio::test]
async fn list_changed_sends_since_and_etag() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .and(query_param("state", "all"))
        .and(query_param("sort", "updated"))
        .and(query_param("direction", "asc"))
        .and(query_param("per_page", "100"))
        .and(query_param("since", "2026-01-01T00:00:00Z"))
        .and(header("if-none-match", "\"abc\""))
        .respond_with(json_resp(fixture("issues_all.json")).insert_header("etag", "\"def\""))
        .expect(1)
        .mount(&s)
        .await;
    let since = Cursor {
        value: Some("2026-01-01T00:00:00Z".into()),
        etag: Some("\"abc\"".into()),
    };
    let c = tracker(&s).list_changed(&since).await.unwrap();
    assert!(!c.not_modified);
    assert_eq!(c.tickets.len(), 5);
    // the PR is skipped but the cursor is the max updated_at of the issues
    assert_eq!(c.cursor.value.as_deref(), Some("2026-01-05T00:00:00Z"));
    assert_eq!(c.cursor.etag.as_deref(), Some("\"def\""));
}

#[tokio::test]
async fn not_modified_on_304() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(ResponseTemplate::new(304))
        .mount(&s)
        .await;
    let since = Cursor {
        value: Some("2026-01-05T00:00:00Z".into()),
        etag: Some("\"abc\"".into()),
    };
    let c = tracker(&s).list_changed(&since).await.unwrap();
    assert!(c.not_modified);
    assert!(c.tickets.is_empty());
    assert_eq!(c.cursor, since);
}

#[tokio::test]
async fn pull_requests_skipped() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(json_resp(json!([
            fixture("issue_pr.json"),
            fixture("issue_todo.json")
        ])))
        .mount(&s)
        .await;
    let c = tracker(&s).list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(c.tickets.len(), 1);
    assert_eq!(c.tickets[0].id, "GH-1");
}

#[tokio::test]
async fn paginates_link_next() {
    let s = MockServer::start().await;
    let next = format!(
        "<{}{ISSUES}?page=2>; rel=\"next\", <{}{ISSUES}?page=2>; rel=\"last\"",
        s.uri(),
        s.uri()
    );
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .and(query_param("page", "2"))
        .respond_with(json_resp(fixture("issues_page2.json")))
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(json_resp(fixture("issues_page1.json")).insert_header("link", next.as_str()))
        .up_to_n_times(1)
        .expect(1)
        .mount(&s)
        .await;
    let c = tracker(&s).list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(c.tickets.len(), 5);
}

#[tokio::test]
async fn rate_limit_reset_parsed() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(
            ResponseTemplate::new(403)
                .insert_header("x-ratelimit-remaining", "0")
                .insert_header("x-ratelimit-reset", "1900000000")
                .set_body_json(json!({"message": "API rate limit exceeded"})),
        )
        .mount(&s)
        .await;
    let e = tracker(&s).list(None).await.unwrap_err();
    assert_eq!(
        e,
        TrackerError::RateLimited {
            retry_at: 1_900_000_000
        }
    );
}

#[tokio::test]
async fn retry_after_wins_over_reset() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("x-ratelimit-remaining", "0")
                .insert_header("x-ratelimit-reset", "1900000000")
                .insert_header("retry-after", "60"),
        )
        .mount(&s)
        .await;
    let before = jiff::Timestamp::now().as_second();
    let Err(TrackerError::RateLimited { retry_at }) = tracker(&s).list(None).await else {
        panic!("expected RateLimited");
    };
    assert!(
        (before + 59..=before + 70).contains(&retry_at),
        "{retry_at}"
    );
}

#[tokio::test]
async fn plain_403_is_http_not_rate_limit() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({"message": "forbidden"})))
        .mount(&s)
        .await;
    assert!(matches!(
        tracker(&s).list(None).await,
        Err(TrackerError::Http { status: 403, .. })
    ));
}

#[tokio::test]
async fn auth_401_is_auth() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ISSUES))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(json!({"message": "Bad credentials"})),
        )
        .mount(&s)
        .await;
    assert!(matches!(
        tracker(&s).list_changed(&Cursor::default()).await,
        Err(TrackerError::Auth(_))
    ));
}

#[tokio::test]
async fn link_pr_comments_url() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("{}/comments", issue_path(7))))
        .and(body_partial_json(
            json!({"body": "Pull request: https://github.com/example-org/demo/pull/9"}),
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id": 1})))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .link_pr("GH-7", "https://github.com/example-org/demo/pull/9")
        .await
        .unwrap();
}

#[tokio::test]
async fn comment_posts_text() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("{}/comments", issue_path(7))))
        .and(body_partial_json(json!({"body": "hello"})))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id": 1})))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s).comment("GH-7", "hello").await.unwrap();
}

#[tokio::test]
async fn create_adds_labels_and_type() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(ISSUES))
        .and(body_partial_json(json!({
            "title": "New", "body": "text", "labels": ["extra", "type:bug"]
        })))
        .respond_with(ResponseTemplate::new(201).set_body_json(fixture("issue_todo.json")))
        .expect(1)
        .mount(&s)
        .await;
    let t = tracker(&s)
        .create(NewTicket {
            title: "New".into(),
            body: "text".into(),
            kind: Some("bug".into()),
            priority: None,
            labels: vec!["extra".into()],
        })
        .await
        .unwrap();
    assert_eq!(t.id, "GH-1");
}

struct Fixed;
impl SecretSource for Fixed {
    fn read(&self, r: &str) -> Result<String, SecretError> {
        assert_eq!(r, "op://vault/item/token");
        Ok("from-op".into())
    }
}

#[tokio::test]
async fn open_builds_github_tracker_from_config() {
    // hermetic: no request is made, only repo and token resolution
    let cfg: TrackerCfg = toml::from_str(
        "backend = \"github\"\nrepo = \"example-org/demo\"\n[auth]\ntoken = \"op://vault/item/token\"\n",
    )
    .unwrap();
    let t = fleet_orchestrator::tracker::open(&cfg, Path::new("/nonexistent"), Arc::new(Fixed))
        .await
        .unwrap();
    assert_eq!(t.backend(), TrackerBackend::Github);
    assert_eq!(
        t.url("GH-3"),
        "https://github.com/example-org/demo/issues/3"
    );
}

#[tokio::test]
async fn ad_hoc_ticket_id_is_not_found() {
    // A-I2: an id that is not `GH-<n>` was never in the tracker (outbox drops it quietly)
    let s = MockServer::start().await;
    let t = tracker(&s);
    assert!(matches!(
        t.set_state("fix-login", TicketState::InProgress).await,
        Err(TrackerError::NotFound(_))
    ));
    assert!(matches!(
        t.get("fix-login").await,
        Err(TrackerError::NotFound(_))
    ));
    assert!(s.received_requests().await.unwrap().is_empty());
}

/// A run's late `in_progress` or `review` leaves a closed issue as it is, like every other
/// backend: no label comes back on it.
#[tokio::test]
async fn run_state_write_leaves_a_closed_issue_alone() {
    for state in [
        TicketState::InProgress,
        TicketState::Review,
        TicketState::Blocked,
        TicketState::Ready,
        TicketState::Todo,
    ] {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(issue_path(4)))
            .respond_with(json_resp(fixture("issue_done.json")))
            .mount(&s)
            .await;
        Mock::given(method("PATCH"))
            .and(path(issue_path(4)))
            .respond_with(json_resp(fixture("issue_status.json")))
            .mount(&s)
            .await;
        tracker(&s).set_state("GH-4", state).await.unwrap();
        let writes: Vec<String> = s
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() != "GET")
            .map(|r| String::from_utf8_lossy(&r.body).into_owned())
            .collect();
        assert!(writes.is_empty(), "{state:?} wrote {writes:?}");
    }
}

#[tokio::test]
async fn explicit_todo_reopens_a_closed_issue() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(issue_path(4)))
        .respond_with(json_resp(fixture("issue_done.json")))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(4)))
        .and(body_partial_json(json!({"state": "open"})))
        .respond_with(json_resp(fixture("issue_todo.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state_explicit("GH-4", TicketState::Todo)
        .await
        .unwrap();
}

#[tokio::test]
async fn done_on_a_closed_issue_clears_the_old_status_label() {
    let s = MockServer::start().await;
    let mut closed = fixture("issue_done.json");
    closed["labels"] = json!([{"name": "status:review"}, {"name": "bug"}]);
    Mock::given(method("GET"))
        .and(path(issue_path(4)))
        .respond_with(json_resp(closed))
        .mount(&s)
        .await;
    Mock::given(method("PATCH"))
        .and(path(issue_path(4)))
        .and(body_partial_json(
            json!({"labels": ["bug"], "state": "closed"}),
        ))
        .respond_with(json_resp(fixture("issue_done.json")))
        .expect(1)
        .mount(&s)
        .await;
    tracker(&s)
        .set_state("GH-4", TicketState::Done)
        .await
        .unwrap();
}
