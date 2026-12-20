use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{TrackerBackend, TrackerCfg, TrackerStates};
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::tracker::{
    Cursor, JiraTracker, NewTicket, TicketState, Tracker, TrackerError, open,
};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use wiremock::matchers::{body_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TOKEN: &str = "tok-SECRET-123";
const EMAIL: &str = "dev@example.com";

fn fx(name: &str) -> serde_json::Value {
    let p = format!(
        "{}/tests/fixtures/http/jira/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn jira(base: &str) -> JiraTracker {
    JiraTracker::new(
        base.to_string(),
        "DEMO".into(),
        EMAIL.into(),
        TOKEN.into(),
        "fleet".into(),
        TrackerStates::default(),
    )
}

fn transitions_mock(name: &str) -> Mock {
    Mock::given(method("GET"))
        .and(path("/rest/api/3/issue/DEMO-12/transitions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fx(name)))
}

#[tokio::test]
async fn basic_auth_header_sent() {
    let s = MockServer::start().await;
    use base64::Engine;
    let want = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{EMAIL}:{TOKEN}"))
    );
    Mock::given(method("GET"))
        .and(path("/rest/api/3/issue/DEMO-12"))
        .and(header("authorization", want.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(fx("issue.json")))
        .expect(1)
        .mount(&s)
        .await;
    let t = jira(&s.uri()).get("DEMO-12").await.unwrap();
    assert_eq!(t.id, "DEMO-12");
    assert_eq!(t.body, "First line\nSecond line");
    assert_eq!(t.url, format!("{}/browse/DEMO-12", s.uri()));
    assert_eq!(jira(&s.uri()).backend(), TrackerBackend::Jira);
}

fn issue(cat: &str, name: &str, labels: &[&str]) -> serde_json::Value {
    json!({"key":"DEMO-1","fields":{"summary":"s","labels":labels,"updated":"2026-12-19T10:00:00.000+0000",
        "status":{"name":name,"statusCategory":{"key":cat}}}})
}

#[tokio::test]
async fn state_from_status_category() {
    let cases = [
        ("new", "To Do", vec!["fleet"], TicketState::Ready),
        ("new", "To Do", vec![], TicketState::Todo),
        (
            "indeterminate",
            "In Progress",
            vec![],
            TicketState::InProgress,
        ),
        ("indeterminate", "In Review", vec![], TicketState::Review),
        ("indeterminate", "Blocked", vec![], TicketState::Blocked),
        ("done", "Done", vec![], TicketState::Done),
        ("done", "Cancelled", vec![], TicketState::Cancelled),
    ];
    for (cat, name, labels, want) in cases {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/api/3/issue/DEMO-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(issue(cat, name, &labels)))
            .mount(&s)
            .await;
        assert_eq!(
            jira(&s.uri()).get("DEMO-1").await.unwrap().state,
            want,
            "{cat} {name}"
        );
    }
}

fn issue_mock(cat: &str, name: &str) -> Mock {
    Mock::given(method("GET"))
        .and(path("/rest/api/3/issue/DEMO-12"))
        .respond_with(ResponseTemplate::new(200).set_body_json(issue(cat, name, &[])))
}

#[tokio::test]
async fn run_write_never_reopens_a_closed_issue() {
    // A-I4: an owner-closed issue stays closed; only the explicit write reopens it
    let s = MockServer::start().await;
    issue_mock("done", "Done").mount(&s).await;
    transitions_mock("transitions.json").mount(&s).await;
    Mock::given(method("POST"))
        .and(path("/rest/api/3/issue/DEMO-12/transitions"))
        .and(body_json(json!({"transition": {"id": "11"}})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&s)
        .await;
    let j = jira(&s.uri());
    j.set_state("DEMO-12", TicketState::Review).await.unwrap();
    j.set_state("DEMO-12", TicketState::InProgress)
        .await
        .unwrap();
    j.set_state_explicit("DEMO-12", TicketState::InProgress)
        .await
        .unwrap();
}

#[tokio::test]
async fn transition_by_name_or_target() {
    let s = MockServer::start().await;
    issue_mock("indeterminate", "In Progress").mount(&s).await;
    transitions_mock("transitions.json").mount(&s).await;
    Mock::given(method("POST"))
        .and(path("/rest/api/3/issue/DEMO-12/transitions"))
        .and(body_json(json!({"transition": {"id": "11"}})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("POST"))
        .and(path("/rest/api/3/issue/DEMO-12/transitions"))
        .and(body_json(json!({"transition": {"id": "31"}})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&s)
        .await;
    let j = jira(&s.uri());
    // Target "In Progress" matches `to.name` of the transition named "Start".
    j.set_state("DEMO-12", TicketState::InProgress)
        .await
        .unwrap();
    // "Done" matches `to.name` of "Finish work".
    j.set_state("DEMO-12", TicketState::Done).await.unwrap();
}

async fn set_with(states: TrackerStates, want: TicketState, id: &str) {
    let s = MockServer::start().await;
    issue_mock("indeterminate", "In Progress").mount(&s).await;
    transitions_mock("transitions.json").mount(&s).await;
    Mock::given(method("POST"))
        .and(path("/rest/api/3/issue/DEMO-12/transitions"))
        .and(body_json(json!({"transition": {"id": id}})))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&s)
        .await;
    let j = JiraTracker::new(
        s.uri(),
        "DEMO".into(),
        EMAIL.into(),
        TOKEN.into(),
        "fleet".into(),
        states,
    );
    j.set_state("DEMO-12", want).await.unwrap();
}

#[tokio::test]
async fn transition_target_match_is_case_insensitive() {
    // "dOnE" matches `to.name` "Done" of the transition named "Finish work".
    let states = TrackerStates {
        done: "dOnE".into(),
        ..Default::default()
    };
    set_with(states, TicketState::Done, "31").await;
}

#[tokio::test]
async fn transition_name_only_match_is_case_insensitive() {
    // "sTaRt" matches only the transition `name` "Start"; its `to.name` is "In Progress".
    let states = TrackerStates {
        in_progress: "sTaRt".into(),
        ..Default::default()
    };
    set_with(states, TicketState::InProgress, "11").await;
}

#[tokio::test]
async fn no_transition_lists_available() {
    let s = MockServer::start().await;
    transitions_mock("transitions_none.json").mount(&s).await;
    let e = jira(&s.uri())
        .set_state("DEMO-12", TicketState::Done)
        .await
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "no transition to done; available: Start, Stop"
    );
}

#[tokio::test]
async fn comment_is_adf_paragraphs() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rest/api/3/issue/DEMO-12/comment"))
        .and(body_json(
            json!({"body": {"type":"doc","version":1,"content":[
            {"type":"paragraph","content":[{"type":"text","text":"one"}]},
            {"type":"paragraph","content":[{"type":"text","text":"two"}]}]}}),
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({"id":"1"})))
        .expect(1)
        .mount(&s)
        .await;
    jira(&s.uri())
        .comment("DEMO-12", "one\n\ntwo\n")
        .await
        .unwrap();
}

#[tokio::test]
async fn create_maps_kind_to_issuetype() {
    for (kind, want) in [
        (Some("bug"), "Bug"),
        (Some("feature"), "Story"),
        (Some("chore"), "Task"),
        (None, "Task"),
    ] {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/rest/api/3/issue"))
            .and(body_json(json!({"fields": {
                "project": {"key": "DEMO"},
                "summary": "Title",
                "description": {"type":"doc","version":1,"content":[
                    {"type":"paragraph","content":[{"type":"text","text":"Body"}]}]},
                "issuetype": {"name": want},
                "labels": ["fleet"],
            }})))
            .respond_with(
                ResponseTemplate::new(201).set_body_json(json!({"id":"9","key":"DEMO-9"})),
            )
            .expect(1)
            .mount(&s)
            .await;
        let t = jira(&s.uri())
            .create(NewTicket {
                title: "Title".into(),
                body: "Body".into(),
                kind: kind.map(String::from),
                priority: None,
                labels: vec!["fleet".into()],
            })
            .await
            .unwrap();
        assert_eq!(t.id, "DEMO-9");
        assert_eq!(t.state, TicketState::Ready);
        assert_eq!(t.url, format!("{}/browse/DEMO-9", s.uri()));
    }
}

#[tokio::test]
async fn list_changed_jql_and_paging() {
    let s = MockServer::start().await;
    // Cursor 90 s before now: ceil(1.5) + 1 = 3 minutes back.
    let now: jiff::Timestamp = "2026-12-19T10:00:30Z".parse().unwrap();
    let since = "2026-12-19T09:59:00.000+0000"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_second();
    Mock::given(method("GET"))
        .and(path("/rest/api/3/search/jql"))
        .and(query_param(
            "jql",
            "project = \"DEMO\" AND updated >= \"-3m\" ORDER BY updated ASC",
        ))
        .and(query_param(
            "fields",
            "summary,status,labels,updated,description",
        ))
        .and(query_param("maxResults", "100"))
        .and(wiremock::matchers::query_param_is_missing("nextPageToken"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fx("search_page1.json")))
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/rest/api/3/search/jql"))
        .and(query_param("nextPageToken", "tok2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fx("search_page2.json")))
        .expect(1)
        .mount(&s)
        .await;
    let c = jira(&s.uri())
        .with_clock(Arc::new(FakeClock::new(now)))
        .list_changed(&Cursor {
            value: Some(since.to_string()),
            etag: None,
        })
        .await
        .unwrap();
    let ids: Vec<_> = c.tickets.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, ["DEMO-1", "DEMO-2", "DEMO-3"]);
    assert_eq!(c.tickets[0].state, TicketState::Ready);
    assert_eq!(c.tickets[2].state, TicketState::Review);
    let max = "2026-12-19T10:30:00.000+0000"
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_second();
    assert_eq!(c.cursor.value, Some((max - 60).to_string()));
    assert_eq!(c.tickets[2].updated_at, Some(max));
    assert!(!c.not_modified);
}

#[tokio::test]
async fn rate_limit_retry_after() {
    let s = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "30"))
        .mount(&s)
        .await;
    let before = jiff::Timestamp::now().as_second();
    match jira(&s.uri()).get("DEMO-1").await.unwrap_err() {
        TrackerError::RateLimited { retry_at } => {
            assert!(
                (before + 30..=before + 35).contains(&retry_at),
                "{retry_at}"
            )
        }
        e => panic!("{e:?}"),
    }
}

#[tokio::test]
async fn status_codes_map_to_typed_errors() {
    for (code, check) in [
        (401u16, "auth"),
        (403, "auth"),
        (404, "notfound"),
        (500, "http"),
    ] {
        let s = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(code).set_body_json(json!({"errorMessages":["nope"]})),
            )
            .mount(&s)
            .await;
        let e = jira(&s.uri()).get("DEMO-1").await.unwrap_err();
        let ok = match check {
            "auth" => matches!(e, TrackerError::Auth(_)),
            "notfound" => matches!(e, TrackerError::NotFound(_)),
            _ => matches!(e, TrackerError::Http { status: 500, .. }),
        };
        assert!(ok, "{code}: {e:?}");
    }
}

#[tokio::test]
async fn token_never_in_error_text() {
    let s = MockServer::start().await;
    // A hostile server echoing the credentials back in its error body.
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(500)
                .set_body_json(json!({"errorMessages":[format!("bad {TOKEN} for {EMAIL}")]})),
        )
        .mount(&s)
        .await;
    let e = jira(&s.uri()).get("DEMO-1").await.unwrap_err();
    assert!(!format!("{e} {e:?}").contains(TOKEN), "{e}");
    let s2 = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&s2)
        .await;
    let e = jira(&s2.uri()).get("DEMO-1").await.unwrap_err();
    assert!(!format!("{e} {e:?}").contains(TOKEN));
    // Connection failure.
    let e = jira("http://127.0.0.1:1").get("DEMO-1").await.unwrap_err();
    assert!(!format!("{e} {e:?}").contains(TOKEN));
}

#[tokio::test]
async fn repeated_page_token_stops_paging() {
    let s = MockServer::start().await;
    let page = json!({"nextPageToken": "same", "issues": [issue("new", "To Do", &[])]});
    Mock::given(method("GET"))
        .and(path("/rest/api/3/search/jql"))
        .respond_with(ResponseTemplate::new(200).set_body_json(page))
        .mount(&s)
        .await;
    let v = jira(&s.uri()).list(None).await.unwrap();
    assert_eq!(v.len(), 2);
}

struct Secrets(HashMap<String, String>);

impl SecretSource for Secrets {
    fn read(&self, r: &str) -> Result<String, SecretError> {
        self.0
            .get(r)
            .cloned()
            .ok_or_else(|| SecretError::Missing(r.into()))
    }
}

fn cfg(email: &str, token: &str) -> TrackerCfg {
    toml::from_str(&format!(
        "backend = \"jira\"\nbase_url = \"https://example.atlassian.net\"\nproject_key = \"DEMO\"\n[auth]\nemail = \"{email}\"\ntoken = \"{token}\"\n"
    ))
    .unwrap()
}

#[tokio::test]
async fn open_arm_reads_email_and_token() {
    let secrets = std::sync::Arc::new(Secrets(HashMap::from([
        ("op://v/i/token".to_string(), TOKEN.to_string()),
        ("op://v/i/email".to_string(), EMAIL.to_string()),
    ])));
    let root = Path::new("/nonexistent");
    // Plain email: not passed to the secret source (which would say NotARef or Missing).
    let t = open(
        &cfg("plain@example.com", "op://v/i/token"),
        root,
        secrets.clone(),
    )
    .await
    .unwrap();
    assert_eq!(t.backend(), TrackerBackend::Jira);
    assert_eq!(
        t.url("DEMO-1"),
        "https://example.atlassian.net/browse/DEMO-1"
    );
    // op:// email resolves through the source.
    open(
        &cfg("op://v/i/email", "op://v/i/token"),
        root,
        secrets.clone(),
    )
    .await
    .unwrap();
    // A missing secret is a typed auth error.
    let e = open(
        &cfg("op://v/i/none", "op://v/i/token"),
        root,
        secrets.clone(),
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(e, TrackerError::Auth(_)), "{e:?}");
    // An empty email is a config error, not a later 401.
    let e = open(&cfg("", "op://v/i/token"), root, secrets.clone())
        .await
        .err()
        .unwrap();
    assert_eq!(
        e,
        TrackerError::Other("tracker.auth.email is required for backend jira".into())
    );
}

#[tokio::test]
async fn open_arm_rejects_empty_token() {
    let secrets = std::sync::Arc::new(Secrets(HashMap::new()));
    let e = open(
        &cfg("plain@example.com", ""),
        Path::new("/nonexistent"),
        secrets,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(
        e,
        TrackerError::Other("tracker.auth.token is required for backend jira".into())
    );
}
