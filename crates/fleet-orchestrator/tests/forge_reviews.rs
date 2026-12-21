//! The GitHub forge against a mocked API: reviews, comments, viewer, team members, conditional
//! GETs and the rate gate.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::Error;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::forge::{Forge, GithubForge, NoteKind, RepoRef, ReviewState};
use serde_json::{Value, json};
use wiremock::matchers::{header, header_exists, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn fixture(name: &str) -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/http/github")
            .join(name),
    )
    .unwrap()
}

fn repo() -> RepoRef {
    RepoRef::from_remote("git@github.com:example-org/demo.git").unwrap()
}

fn json_resp(name: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(fixture(name), "application/json")
}

async fn forge(gh: &MockServer) -> GithubForge {
    GithubForge::new(Some(&gh.uri()), "t").unwrap()
}

#[tokio::test]
async fn reviews_parsed_all_pages() {
    let gh = MockServer::start().await;
    let next = format!(
        "<{}/repos/example-org/demo/pulls/7/reviews?per_page=100&page=2>; rel=\"next\"",
        gh.uri()
    );
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7/reviews"))
        .and(query_param("page", "2"))
        .respond_with(json_resp("reviews_page2.json"))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7/reviews"))
        .respond_with(json_resp("reviews.json").insert_header("link", next.as_str()))
        .mount(&gh)
        .await;
    let r = forge(&gh).await.reviews(&repo(), 7).await.unwrap();
    let states: Vec<_> = r.iter().map(|r| r.state).collect();
    assert_eq!(
        states,
        [
            ReviewState::Approved,
            ReviewState::Commented,
            ReviewState::ChangesRequested,
            ReviewState::Dismissed
        ]
    );
    assert_eq!(r[0].user, "alice");
    assert!(!r[0].user_is_bot);
    assert!(r[1].user_is_bot);
    assert_eq!(r[0].commit_id, "abc123");
    assert!(r[0].submitted_at.is_some());
}

#[tokio::test]
async fn review_comments_send_since() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7/comments"))
        .and(query_param("since", "2026-12-19T10:00:00Z"))
        .and(query_param("per_page", "100"))
        .respond_with(json_resp("review_comments.json"))
        .expect(1)
        .mount(&gh)
        .await;
    let since = "2026-12-19T10:00:00Z".parse().unwrap();
    let n = forge(&gh)
        .await
        .review_comments(&repo(), 7, Some(since))
        .await
        .unwrap();
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].kind, NoteKind::ReviewComment);
    assert_eq!(n[0].path.as_deref(), Some("src/lib.rs"));
    assert_eq!(n[0].line, Some(12));
    assert_eq!(n[0].commit_id.as_deref(), Some("abc123"));
}

#[tokio::test]
async fn issue_comments_bot_flag() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/issues/7/comments"))
        .respond_with(json_resp("issue_comments.json"))
        .mount(&gh)
        .await;
    let n = forge(&gh)
        .await
        .issue_comments(&repo(), 7, None)
        .await
        .unwrap();
    assert_eq!(n.len(), 2);
    assert_eq!(n[0].kind, NoteKind::IssueComment);
    assert!(n[0].user_is_bot);
    assert!(!n[1].user_is_bot);
    assert_eq!(n[1].commit_id, None);
}

#[tokio::test]
async fn viewer_login() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user"))
        .respond_with(json_resp("user.json"))
        .mount(&gh)
        .await;
    assert_eq!(forge(&gh).await.viewer().await.unwrap(), "fleet-bot");
}

#[tokio::test]
async fn viewer_cached() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user"))
        .respond_with(json_resp("user.json"))
        .expect(1)
        .mount(&gh)
        .await;
    let f = forge(&gh).await;
    for _ in 0..3 {
        assert_eq!(f.viewer().await.unwrap(), "fleet-bot");
    }
    assert_eq!(gh.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn team_members_listed() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/orgs/example-org/teams/core/members"))
        .and(query_param("per_page", "100"))
        .respond_with(json_resp("team_members.json"))
        .mount(&gh)
        .await;
    let m = forge(&gh)
        .await
        .team_members("example-org", "core")
        .await
        .unwrap();
    assert_eq!(m, ["alice", "bob"]);
}

#[tokio::test]
async fn reviews_401_maps_unauthorized() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(json!({"message": "Bad credentials"})),
        )
        .mount(&gh)
        .await;
    let e = forge(&gh).await.reviews(&repo(), 7).await.unwrap_err();
    assert!(
        matches!(e, Error::Unauthorized(ref m) if m.contains("Bad credentials")),
        "{e:?}"
    );
}

#[tokio::test]
async fn conditional_get_sends_if_none_match() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/issues/7/comments"))
        .and(header("if-none-match", "\"v1\""))
        .respond_with(ResponseTemplate::new(304))
        .expect(1)
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/issues/7/comments"))
        .respond_with(json_resp("issue_comments.json").insert_header("etag", "\"v1\""))
        .expect(1)
        .mount(&gh)
        .await;
    let f = forge(&gh).await;
    let uri = "/repos/example-org/demo/issues/7/comments";
    let first = f.get_cond(uri).await.unwrap();
    assert!(!first.not_modified);
    let second = f.get_cond(uri).await.unwrap();
    assert!(second.not_modified);
}

#[tokio::test]
async fn not_modified_served_from_cache() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header_exists("if-none-match"))
        .respond_with(ResponseTemplate::new(304))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .respond_with(json_resp("issue_comments.json").insert_header("etag", "\"v1\""))
        .mount(&gh)
        .await;
    let f = forge(&gh).await;
    let a = f.issue_comments(&repo(), 7, None).await.unwrap();
    let b = f.issue_comments(&repo(), 7, None).await.unwrap();
    assert_eq!(a, b);
    assert_eq!(b.len(), 2);
    let all: Vec<Value> = f
        .get_paged("/repos/example-org/demo/issues/7/comments?per_page=100")
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
}

#[tokio::test]
async fn rate_limited_backs_off() {
    let gh = MockServer::start().await;
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let now = Clock::now(&*clock).as_second();
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7/reviews"))
        .respond_with(
            ResponseTemplate::new(403)
                .insert_header("x-ratelimit-remaining", "0")
                .insert_header("x-ratelimit-reset", (now + 120).to_string().as_str())
                .set_body_json(json!({"message": "API rate limit exceeded"})),
        )
        .up_to_n_times(1)
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7/reviews"))
        .respond_with(json_resp("reviews.json"))
        .mount(&gh)
        .await;
    let f = GithubForge::new(Some(&gh.uri()), "t")
        .unwrap()
        .with_clock(clock.clone());
    let e = f.reviews(&repo(), 7).await.unwrap_err();
    assert!(
        matches!(e, Error::RateLimited { until } if until == now + 120),
        "{e:?}"
    );
    assert!(
        e.to_string()
            .starts_with("GitHub rate limit, retry after 2026-12-19T10:02:00Z")
    );
    // blocked: no request reaches the server
    assert!(matches!(
        f.reviews(&repo(), 7).await,
        Err(Error::RateLimited { .. })
    ));
    assert!(matches!(
        f.merge(&repo(), 7, "abc").await,
        Err(Error::RateLimited { .. })
    ));
    assert_eq!(gh.received_requests().await.unwrap().len(), 1);
    // time passes: requests resume
    clock.advance(Duration::from_secs(121));
    assert_eq!(f.reviews(&repo(), 7).await.unwrap().len(), 2);
    assert_eq!(gh.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn retry_after_429_backs_off() {
    let gh = MockServer::start().await;
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "30"))
        .up_to_n_times(1)
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .respond_with(json_resp("user.json"))
        .mount(&gh)
        .await;
    let f = GithubForge::new(Some(&gh.uri()), "t")
        .unwrap()
        .with_clock(clock.clone());
    assert!(matches!(f.viewer().await, Err(Error::RateLimited { .. })));
    assert!(matches!(f.viewer().await, Err(Error::RateLimited { .. })));
    assert_eq!(gh.received_requests().await.unwrap().len(), 1);
    clock.advance(Duration::from_secs(31));
    assert_eq!(f.viewer().await.unwrap(), "fleet-bot");
}

#[tokio::test]
async fn retry_after_wins_over_reset_when_not_exhausted() {
    let gh = MockServer::start().await;
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let now = Clock::now(&*clock).as_second();
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("x-ratelimit-remaining", "50")
                .insert_header("x-ratelimit-reset", (now + 3000).to_string().as_str()),
        )
        .mount(&gh)
        .await;
    let f = GithubForge::new(Some(&gh.uri()), "t")
        .unwrap()
        .with_clock(clock);
    let e = f.viewer().await.unwrap_err();
    assert!(
        matches!(e, Error::RateLimited { until } if until == now + 60),
        "{e:?}"
    );
}

#[tokio::test]
async fn secondary_limit_403_by_message_trips_gate() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/user"))
        .respond_with(ResponseTemplate::new(403).set_body_json(
            json!({"message": "You have exceeded a secondary Rate Limit. Please wait"}),
        ))
        .mount(&gh)
        .await;
    let f = forge(&gh).await;
    assert!(matches!(f.viewer().await, Err(Error::RateLimited { .. })));
    assert!(matches!(f.viewer().await, Err(Error::RateLimited { .. })));
    assert_eq!(gh.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn paging_survives_not_modified() {
    let gh = MockServer::start().await;
    let next = format!(
        "<{}/repos/example-org/demo/pulls/7/reviews?per_page=100&page=2>; rel=\"next\"",
        gh.uri()
    );
    for page in [Some("2"), None] {
        let mut m = Mock::given(method("GET")).and(path("/repos/example-org/demo/pulls/7/reviews"));
        if let Some(p) = page {
            m = m.and(query_param("page", p));
        }
        let (name, tag) = if page.is_some() {
            ("reviews_page2.json", "\"p2\"")
        } else {
            ("reviews.json", "\"p1\"")
        };
        let mut ok = json_resp(name).insert_header("etag", tag);
        if page.is_none() {
            ok = ok.insert_header("link", next.as_str());
        }
        // conditional request first (mounted first wins), plain one after
        let mut c = Mock::given(method("GET"))
            .and(path("/repos/example-org/demo/pulls/7/reviews"))
            .and(header("if-none-match", tag));
        if let Some(p) = page {
            c = c.and(query_param("page", p));
        }
        c.respond_with(ResponseTemplate::new(304)).mount(&gh).await;
        m.respond_with(ok).mount(&gh).await;
    }
    let f = forge(&gh).await;
    assert_eq!(f.reviews(&repo(), 7).await.unwrap().len(), 4);
    assert_eq!(f.reviews(&repo(), 7).await.unwrap().len(), 4);
}
