mod events_support;
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use events_support::{MemStore, mem};
use fleet_orchestrator::clock::{Clock, FakeClock, SystemClock};
use fleet_orchestrator::config::{NtfyCfg, NtfyWhen};
use fleet_orchestrator::ntfy::{AwayProbe, IoregAway, Ntfy, Push, SendResult, push_for};
use fleet_orchestrator::secrets::{SecretError, SecretSource};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventRow, Store};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const TOPIC_REF: &str = "op://v/i/topic";
const TOKEN_REF: &str = "op://v/i/token";
const TOPIC: &str = "secret-topic-4711";
const TOKEN: &str = "tk_secrettoken";

struct Secrets(HashMap<String, String>);

impl SecretSource for Secrets {
    fn read(&self, r: &str) -> Result<String, SecretError> {
        self.0
            .get(r)
            .cloned()
            .ok_or_else(|| SecretError::Missing(r.into()))
    }
}

fn secrets() -> Arc<dyn SecretSource> {
    Arc::new(Secrets(HashMap::from([
        (TOPIC_REF.to_owned(), TOPIC.to_owned()),
        (TOKEN_REF.to_owned(), TOKEN.to_owned()),
    ])))
}

struct FixedAway(Option<bool>);

impl AwayProbe for FixedAway {
    fn away(&self, _after: Duration) -> Option<bool> {
        self.0
    }
}

fn cfg(server: &MockServer) -> NtfyCfg {
    NtfyCfg {
        enabled: true,
        server: server.uri(),
        topic: TOPIC_REF.into(),
        ..NtfyCfg::default()
    }
}

fn ntfy(cfg: NtfyCfg) -> Ntfy {
    Ntfy::new(cfg, secrets(), Arc::new(FixedAway(Some(true))))
        .with_retry_delay(Duration::from_millis(20))
}

fn push(run: i64, key: &str) -> Push {
    Push {
        project: "demo".into(),
        ticket: "T-1".into(),
        run_id: run,
        reason: "NEEDS_OWNER".into(),
        text: "worker died".into(),
        url: None,
        high: true,
        dedupe: key.into(),
    }
}

async fn ok_server() -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&s)
        .await;
    s
}

async fn store_at(clock: Arc<FakeClock>) -> Arc<TursoStore> {
    let dir = tempfile::TempDir::new().unwrap();
    let p = dir.path().join("fleet.db");
    std::mem::forget(dir);
    Arc::new(TursoStore::open(&p, clock).await.unwrap())
}

fn fake_clock() -> Arc<FakeClock> {
    Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()))
}

#[tokio::test]
async fn posts_title_priority_tags_click() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let mut p = push(1, "process_exited");
    p.url = Some("https://example.com/pr/1".into());
    assert_eq!(n.send(&*store, &*clock, None, &p).await, SendResult::Sent);
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 1);
    let r = &reqs[0];
    assert_eq!(r.url.path(), format!("/{TOPIC}"));
    let h = |k: &str| r.headers.get(k).map(|v| v.to_str().unwrap().to_owned());
    assert_eq!(h("title").as_deref(), Some("demo T-1"));
    assert_eq!(h("priority").as_deref(), Some("high"));
    assert_eq!(h("tags").as_deref(), Some("needs_owner"));
    assert_eq!(h("click").as_deref(), Some("https://example.com/pr/1"));
    assert_eq!(String::from_utf8_lossy(&r.body), "worker died");

    // a review push: default priority, no Click without a url
    let mut q = push(2, "review:#1");
    q.reason = "review".into();
    q.high = false;
    assert_eq!(n.send(&*store, &*clock, None, &q).await, SendResult::Sent);
    let r = &server.received_requests().await.unwrap()[1];
    assert_eq!(r.headers.get("priority").unwrap(), "default");
    assert_eq!(r.headers.get("tags").unwrap(), "review");
    assert!(r.headers.get("click").is_none());
}

#[tokio::test]
async fn click_only_for_http_urls() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let urls = [
        "file:///home/owner/run/report.md",
        "/home/owner/.fleet/tickets/T-1.md",
        "ftp://example.com/x",
        "https://example.com/pr/1",
        "http://example.com/pr/2",
    ];
    for (i, u) in urls.iter().enumerate() {
        let mut p = push(i as i64 + 1, &format!("k{i}"));
        p.url = Some((*u).into());
        assert_eq!(n.send(&*store, &*clock, None, &p).await, SendResult::Sent);
    }
    let reqs = server.received_requests().await.unwrap();
    let clicks: Vec<Option<String>> = reqs
        .iter()
        .map(|r| {
            r.headers
                .get("click")
                .map(|v| v.to_str().unwrap().to_owned())
        })
        .collect();
    assert_eq!(
        clicks,
        [
            None,
            None,
            None,
            Some("https://example.com/pr/1".into()),
            Some("http://example.com/pr/2".into())
        ]
    );
}

#[tokio::test]
async fn body_redacted_and_capped() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let mut p = push(1, "k");
    p.text = format!("key AKIAABCDEFGHIJKLMNOP then {}", "é".repeat(300));
    assert_eq!(n.send(&*store, &*clock, None, &p).await, SendResult::Sent);
    let body = String::from_utf8(server.received_requests().await.unwrap()[0].body.clone())
        .expect("body is valid utf-8, cut on a char boundary");
    assert!(!body.contains("AKIAABCDEFGHIJKLMNOP"), "{body}");
    assert!(body.contains("[redacted]"));
    assert_eq!(body.chars().count(), 200);
}

#[tokio::test]
async fn bearer_only_with_token() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Sent
    );
    let mut c = cfg(&server);
    c.token = TOKEN_REF.into();
    let n = ntfy(c);
    assert_eq!(
        n.send(&*store, &*clock, None, &push(2, "a")).await,
        SendResult::Sent
    );
    let reqs = server.received_requests().await.unwrap();
    assert!(reqs[0].headers.get("authorization").is_none());
    assert_eq!(
        reqs[1].headers.get("authorization").unwrap(),
        &format!("Bearer {TOKEN}")
    );
}

#[tokio::test]
async fn deduped_per_run_reason_channel() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let p = push(1, "process_exited");
    assert_eq!(n.send(&*store, &*clock, None, &p).await, SendResult::Sent);
    assert_eq!(
        n.send(&*store, &*clock, None, &p).await,
        SendResult::Deduped
    );
    // another reason on the same run, and the same reason on another run, both go out
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "stalled")).await,
        SendResult::Sent
    );
    assert_eq!(
        n.send(&*store, &*clock, None, &push(2, "process_exited"))
            .await,
        SendResult::Sent
    );
    // the rex slot is another channel: it neither blocks nor is blocked
    store.notify_once(3, "process_exited").await.unwrap();
    assert_eq!(
        n.send(&*store, &*clock, None, &push(3, "process_exited"))
            .await,
        SendResult::Sent
    );
    // clearing the slot (run left NEEDS YOU) reopens both channels
    store.clear_notified(1, "process_exited").await.unwrap();
    assert_eq!(n.send(&*store, &*clock, None, &p).await, SendResult::Sent);
    assert_eq!(server.received_requests().await.unwrap().len(), 5);
}

#[tokio::test]
async fn hourly_cap_then_one_summary() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let mut results = Vec::new();
    for i in 0..50 {
        results.push(
            n.send(&*store, &*clock, None, &push(i + 1, "process_exited"))
                .await,
        );
    }
    let count = |r: SendResult| results.iter().filter(|x| **x == r).count();
    assert_eq!(count(SendResult::Sent), 20);
    assert_eq!(count(SendResult::Summary), 1);
    assert_eq!(count(SendResult::Capped), 29);
    // the boundary: the 20th goes out, the 21st is the one held
    assert_eq!(results[19], SendResult::Sent);
    assert_eq!(results[20], SendResult::Summary);
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 21);
    assert_eq!(
        String::from_utf8_lossy(&reqs[20].body),
        "fleet: more alerts held, see the dash"
    );
    // an hour later the window is clear again
    clock.advance(Duration::from_secs(3601));
    assert_eq!(
        n.send(&*store, &*clock, None, &push(99, "process_exited"))
            .await,
        SendResult::Sent
    );
}

#[tokio::test]
async fn cap_of_one_is_exact() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let mut c = cfg(&server);
    c.max_per_hour = 1;
    let n = ntfy(c);
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Sent
    );
    assert_eq!(
        n.send(&*store, &*clock, None, &push(2, "a")).await,
        SendResult::Summary
    );
    assert_eq!(
        n.send(&*store, &*clock, None, &push(3, "a")).await,
        SendResult::Capped
    );
}

#[tokio::test]
async fn away_mode_respects_idle_and_lock() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let mut c = cfg(&server);
    c.when = NtfyWhen::Away;
    c.away_after = Duration::from_secs(900);
    let fake = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/host-fakes/ioreg"
    );
    let probe = |idle_secs: u64, locked: bool| -> Arc<dyn AwayProbe> {
        Arc::new(IoregAway::new(fake).with_env(vec![
            (
                "FAKE_IOREG_IDLE_NS".into(),
                (idle_secs * 1_000_000_000).to_string(),
            ),
            (
                "FAKE_IOREG_LOCKED".into(),
                if locked { "1" } else { "0" }.into(),
            ),
        ]))
    };
    let mk = |p: Arc<dyn AwayProbe>| Ntfy::new(c.clone(), secrets(), p);
    // at the keyboard
    assert_eq!(
        mk(probe(10, false))
            .send(&*store, &*clock, None, &push(1, "a"))
            .await,
        SendResult::NotAway
    );
    // idle past the threshold
    assert_eq!(
        mk(probe(1000, false))
            .send(&*store, &*clock, None, &push(1, "a"))
            .await,
        SendResult::Sent
    );
    // screen locked, even with a recent keystroke
    assert_eq!(
        mk(probe(5, true))
            .send(&*store, &*clock, None, &push(2, "a"))
            .await,
        SendResult::Sent
    );
    // unknown counts as away
    assert_eq!(
        mk(Arc::new(FixedAway(None)))
            .send(&*store, &*clock, None, &push(3, "a"))
            .await,
        SendResult::Sent
    );
    // NotAway consumed no dedupe slot
    assert_eq!(
        mk(probe(2000, false))
            .send(&*store, &*clock, None, &push(4, "a"))
            .await,
        SendResult::Sent
    );
}

#[tokio::test]
async fn always_mode_ignores_idle() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = Ntfy::new(cfg(&server), secrets(), Arc::new(FixedAway(Some(false))));
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Sent
    );
}

#[tokio::test]
async fn offline_sends_nothing() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    assert_eq!(
        n.send(&*store, &*clock, Some(false), &push(1, "a")).await,
        SendResult::Offline
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    // unknown network state does not hold a push back
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Sent
    );
}

#[tokio::test]
async fn retry_once_then_failed() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("/{TOPIC}")))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let r = n.send(&*store, &*clock, None, &push(1, "a")).await;
    let SendResult::Failed(msg) = r else {
        panic!("expected Failed, got {r:?}")
    };
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    assert!(
        !msg.contains(TOPIC) && !msg.contains(&server.uri()),
        "{msg}"
    );
}

#[tokio::test]
async fn retry_can_succeed() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Sent
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn unreachable_server_error_hides_the_topic() {
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let mut c = NtfyCfg {
        enabled: true,
        server: "http://127.0.0.1:1".into(),
        topic: TOPIC_REF.into(),
        ..NtfyCfg::default()
    };
    c.token = TOKEN_REF.into();
    let r = ntfy(c).send(&*store, &*clock, None, &push(1, "a")).await;
    let SendResult::Failed(msg) = r else {
        panic!("expected Failed, got {r:?}")
    };
    assert!(!msg.contains(TOPIC) && !msg.contains(TOKEN), "{msg}");
}

#[tokio::test]
async fn events_filter_respected() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let mut c = cfg(&server);
    c.events = vec!["review".into()];
    let n = ntfy(c);
    assert_eq!(
        n.send(&*store, &*clock, None, &push(1, "a")).await,
        SendResult::Disabled
    );
    let mut q = push(1, "review:#1");
    q.reason = "review".into();
    assert_eq!(n.send(&*store, &*clock, None, &q).await, SendResult::Sent);
    // disabled as a whole
    let mut c = cfg(&server);
    c.enabled = false;
    assert_eq!(
        ntfy(c).send(&*store, &*clock, None, &push(5, "a")).await,
        SendResult::Disabled
    );
}

fn event(kind: &str, payload: serde_json::Value) -> EventRow {
    EventRow {
        manager: None,
        id: 1,
        ts: 0,
        project: Some("demo".into()),
        run_id: Some(7),
        ticket: Some("T-1".into()),
        kind: kind.into(),
        judgment: true,
        payload: Some(payload),
    }
}

#[test]
fn push_for_maps_events() {
    let p = push_for(&event(
        "NEEDS_OWNER",
        serde_json::json!({"detail": "process_exited: worker died"}),
    ))
    .unwrap();
    assert_eq!(p.reason, "NEEDS_OWNER");
    assert!(p.high);
    assert_eq!(p.dedupe, "process_exited");
    assert_eq!(p.run_id, 7);
    let p = push_for(&event(
        "BLOCKED",
        serde_json::json!({"detail": "needs a key"}),
    ))
    .unwrap();
    assert_eq!(p.reason, "BLOCKED");
    assert!(p.high);
    let p = push_for(&event(
        "review_added",
        serde_json::json!({"detail": "#3 T-1 pr", "url": "https://example.com/x"}),
    ))
    .unwrap();
    assert_eq!(p.reason, "review");
    assert!(!p.high);
    assert_eq!(p.url.as_deref(), Some("https://example.com/x"));
    assert_eq!(p.dedupe, "review:#3");
    assert!(push_for(&event("CI_RED", serde_json::json!({"detail": "x"}))).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn ntfy_failure_does_not_block_rex() {
    use fleet_orchestrator::events::{EventKind, Hub, raise_needs_owner};
    use fleet_orchestrator::notify::RecordingNotifier;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
        .mount(&server)
        .await;
    let store: Arc<MemStore> = mem().await;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let hub = Hub::new(store.clone(), clock.clone());
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let n = Arc::new(ntfy(cfg(&server)));
    let listener = tokio::spawn(fleet_orchestrator::ntfy::run_listener(
        n,
        store.clone(),
        clock,
        Duration::from_millis(20),
        stop_rx,
    ));
    // let the listener read its start cursor
    tokio::time::sleep(Duration::from_millis(300)).await;
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("notify.log");
    let notifier = RecordingNotifier::at(&log);
    let run = {
        let mut r = events_run();
        r.id = 1;
        r
    };
    let started = std::time::Instant::now();
    raise_needs_owner(&hub, &notifier, &run, "process_exited", "worker died")
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(std::fs::read_to_string(&log).unwrap().contains("T-1"));
    // the listener picked the event up and is stuck on the slow server, apart from the rex path
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.received_requests().await.unwrap().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "listener never posted"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = EventKind::NeedsOwner;
    let _ = stop_tx.send(true);
    listener.abort();
}

fn events_run() -> fleet_orchestrator::store::RunRow {
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::state::RunState;
    fleet_orchestrator::store::RunRow {
        manager: None,
        account: None,
        switch_to: None,
        host: None,
        requires: Vec::new(),
        approvals: 0,
        changes_requested: false,
        pr_rounds: 0,
        id: 1,
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
        attempt: 1,
        parent_run: None,
        state: RunState::Running,
        exec: ExecLevel::Local,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: "/x/run".into(),
        rex_session: None,
        priority: 0,
        enqueued_at: None,
        waiting_reason: None,
        review_sha: None,
        verdict: None,
        created_at: None,
        updated_at: None,
        prog_state: None,
        prog_kind: None,
        prog_msg: None,
        prog_at: None,
        pr: None,
        checks: None,
        checks_sha: None,
        ci_reruns: 0,
        fix_rounds: 0,
        merged_at: None,
        exec_host: None,
        stalled_at: None,
        limited_until: None,
        fail_kind: None,
        rounds: None,
        oc_session: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn notify_test_cli_reports_channels() {
    let server = ok_server().await;
    let env = Arc::new(support::TestEnv::new());
    let t = env.temp.path();
    std::fs::create_dir_all(t.join("config")).unwrap();
    std::fs::write(
        t.join("config/config.toml"),
        format!(
            "[ntfy]\nenabled = true\nserver = \"{}\"\ntopic = \"{TOPIC_REF}\"\n",
            server.uri()
        ),
    )
    .unwrap();
    std::fs::write(t.join("op/items/op:__v_i_topic"), TOPIC).unwrap();
    let e = env.clone();
    let out = tokio::task::spawn_blocking(move || {
        let mut d = e.start_fleetd();
        let both = e.fleet(&["notify", "test"]).output().unwrap();
        let only = e.fleet(&["notify", "test", "--ntfy"]).output().unwrap();
        d.stop();
        (both, only)
    })
    .await
    .unwrap();
    let both = String::from_utf8_lossy(&out.0.stdout).into_owned();
    let only = String::from_utf8_lossy(&out.1.stdout).into_owned();
    assert!(out.0.status.success(), "{both}");
    assert_eq!(both, "rex: ok\nntfy: ok\n");
    assert_eq!(only, "ntfy: ok\n");
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].url.path(), format!("/{TOPIC}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn notify_test_cli_reports_ntfy_error() {
    let env = Arc::new(support::TestEnv::new());
    let t = env.temp.path();
    std::fs::create_dir_all(t.join("config")).unwrap();
    std::fs::write(
        t.join("config/config.toml"),
        format!("[ntfy]\nenabled = true\ntopic = \"{TOPIC_REF}\"\n"),
    )
    .unwrap();
    // no item in the fake op: the lookup fails
    let e = env.clone();
    let out = tokio::task::spawn_blocking(move || {
        let mut d = e.start_fleetd();
        let o = e.fleet(&["notify", "test", "--ntfy"]).output().unwrap();
        d.stop();
        o
    })
    .await
    .unwrap();
    let s = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(s.starts_with("ntfy: ntfy topic:"), "{s}");
}

fn needs_owner(reason: &str) -> EventRow {
    event(
        "NEEDS_OWNER",
        serde_json::json!({"detail": format!("{reason}: some free text")}),
    )
}

fn review_added(reason: &str) -> EventRow {
    event(
        "review_added",
        serde_json::json!({"detail": "#1 T-1 needs", "reason": reason}),
    )
}

#[test]
fn pairing_only_decision_reasons_and_only_after_a_send() {
    use fleet_orchestrator::ntfy::Pairing;
    let na = needs_owner("relaunch_cap");
    let ra = review_added("relaunch_cap");
    // NEEDS_OWNER never sent: the review is not swallowed
    let mut p = Pairing::default();
    assert!(!p.skip(&na, 100));
    assert!(!p.skip(&ra, 101));
    // NEEDS_OWNER sent: the review is skipped; either order
    p.sent(&na, 100);
    assert!(p.skip(&ra, 101));
    let mut p = Pairing::default();
    p.sent(&ra, 100);
    assert!(p.skip(&na, 101));
    // outside the window and on another run both go out
    let mut p = Pairing::default();
    p.sent(&na, 100);
    assert!(!p.skip(&ra, 200));
    let mut other = ra.clone();
    other.run_id = Some(8);
    assert!(!p.skip(&other, 101));
    // a non-decision reason never pairs, and the reasons must match
    let mut p = Pairing::default();
    p.sent(&review_added("needs"), 100);
    assert!(!p.skip(&needs_owner("stalled"), 101));
    p.sent(&na, 100);
    assert!(!p.skip(&review_added("disk_low"), 101));
}

#[test]
fn pairing_covers_runless_decisions_and_the_judgment_reasons() {
    use fleet_orchestrator::ntfy::Pairing;
    use fleet_orchestrator::reviewq::{DECISION_REASONS, Reason};
    // a manager crash loop has a project and no run: one push, either order
    let mut na = needs_owner("manager_crash_loop");
    let mut ra = review_added("manager_crash_loop");
    for e in [&mut na, &mut ra] {
        e.run_id = None;
        e.ticket = None;
    }
    ra.ticket = Some("-".into());
    let mut p = Pairing::default();
    p.sent(&na, 100);
    assert!(p.skip(&ra, 101));
    // another project's loop still goes out
    let mut other = ra.clone();
    other.project = Some("side".into());
    assert!(!p.skip(&other, 101));
    // every reason that gets both a NEEDS_OWNER and a review item pairs
    for r in [
        Reason::Stalled,
        Reason::NudgeCap,
        Reason::HolderStalled,
        Reason::FailoverRelaunch,
        Reason::ManagerCrashLoop,
    ] {
        assert!(DECISION_REASONS.contains(&r.as_str()), "{r}");
        let mut p = Pairing::default();
        p.sent(&needs_owner(r.as_str()), 100);
        assert!(p.skip(&review_added(r.as_str()), 101), "{r}");
    }
    // one wire spelling: no kebab case
    assert!(DECISION_REASONS.iter().all(|r| !r.contains('-')));
}

#[test]
fn pairing_accepts_kebab_reasons_from_older_items() {
    use fleet_orchestrator::ntfy::Pairing;
    let mut p = Pairing::default();
    p.sent(&needs_owner("tracker_write_failed"), 100);
    assert!(p.skip(&review_added("tracker-write-failed"), 101));
    let mut p = Pairing::default();
    p.sent(&review_added("ready-to-merge"), 100);
    assert!(p.skip(&needs_owner("ready_to_merge"), 101));
}

struct Listener {
    server: MockServer,
    hub: Arc<fleet_orchestrator::events::Hub>,
    clock: Arc<FakeClock>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Listener {
    async fn start(events: Option<Vec<String>>) -> Listener {
        let server = ok_server().await;
        let store: Arc<MemStore> = mem().await;
        let clock = fake_clock();
        let hub = fleet_orchestrator::events::Hub::new(store.clone(), clock.clone());
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let mut c = cfg(&server);
        if let Some(e) = events {
            c.events = e;
        }
        let task = tokio::spawn(fleet_orchestrator::ntfy::run_listener(
            Arc::new(ntfy(c)),
            store,
            clock.clone(),
            Duration::from_millis(20),
            stop_rx,
        ));
        tokio::time::sleep(Duration::from_millis(300)).await;
        Listener {
            server,
            hub,
            clock,
            stop,
            task,
        }
    }

    async fn emit(&self, e: &EventRow) {
        use fleet_orchestrator::events::EventKind;
        let mut ev = EventKind::NeedsOwner.new_event(Some("demo"), e.run_id, Some("T-1"), "x");
        ev.kind = e.kind.clone();
        ev.judgment = e.judgment;
        ev.payload = e.payload.clone();
        self.hub.emit(ev).await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    async fn requests(&self) -> Vec<wiremock::Request> {
        self.server.received_requests().await.unwrap()
    }

    fn finish(self) {
        let _ = self.stop.send(true);
        self.task.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn listener_pushes_a_decision_once() {
    let l = Listener::start(None).await;
    l.emit(&needs_owner("relaunch_cap")).await;
    l.emit(&review_added("relaunch_cap")).await;
    let reqs = l.requests().await;
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].headers.get("priority").unwrap(), "high");
    l.finish();
}

#[tokio::test(flavor = "multi_thread")]
async fn filtered_needs_owner_does_not_swallow_the_review() {
    let l = Listener::start(Some(vec!["review".into()])).await;
    l.emit(&needs_owner("relaunch_cap")).await;
    l.emit(&review_added("relaunch_cap")).await;
    assert_eq!(l.requests().await.len(), 1);
    l.finish();
}

#[tokio::test(flavor = "multi_thread")]
async fn deduped_needs_owner_does_not_swallow_the_next_review() {
    let l = Listener::start(None).await;
    l.emit(&needs_owner("relaunch_cap")).await;
    l.emit(&review_added("relaunch_cap")).await;
    assert_eq!(l.requests().await.len(), 1);
    // a second relaunch_cap on the same run: NEEDS_OWNER is deduped, the new item still pushes
    l.clock.advance(Duration::from_secs(120));
    l.emit(&needs_owner("relaunch_cap")).await;
    l.emit(&review_added("relaunch_cap")).await;
    assert_eq!(l.requests().await.len(), 2);
    l.finish();
}

#[tokio::test(flavor = "multi_thread")]
async fn unrelated_needs_owner_is_not_paired_with_a_review() {
    let l = Listener::start(None).await;
    l.emit(&review_added("needs")).await;
    l.emit(&needs_owner("stalled")).await;
    assert_eq!(l.requests().await.len(), 2);
    l.finish();
}

struct NullNotifier;

impl fleet_orchestrator::notify::Notifier for NullNotifier {
    fn notify(&self, _title: &str, _body: &str) -> fleet_orchestrator::Result<()> {
        Ok(())
    }
}

/// The real stalled path: `raise_needs_owner` emits NEEDS_OWNER and files the decision item
/// (`review_added`). The listener pushes once.
#[tokio::test(flavor = "multi_thread")]
async fn real_stalled_path_pushes_once() {
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::reviewq::Reason;
    use fleet_orchestrator::store::NewRun;
    let server = ok_server().await;
    let store: Arc<MemStore> = mem().await;
    let clock = fake_clock();
    let hub = fleet_orchestrator::events::Hub::new(store.clone(), clock.clone());
    let dir = tempfile::tempdir().unwrap();
    hub.set_state_dir(dir.path().to_path_buf());
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(fleet_orchestrator::ntfy::run_listener(
        Arc::new(ntfy(cfg(&server))),
        store.clone(),
        clock.clone(),
        Duration::from_millis(20),
        stop_rx,
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let rd = dir.path().join("runs").join("T-1");
    std::fs::create_dir_all(&rd).unwrap();
    let run = store
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Work,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir: rd,
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    fleet_orchestrator::events::raise_needs_owner(
        &hub,
        &NullNotifier,
        &run,
        Reason::Stalled.as_str(),
        "no activity",
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let kinds: Vec<String> = store
        .events_after(0, Default::default(), 50)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert!(kinds.contains(&"NEEDS_OWNER".to_string()), "{kinds:?}");
    assert!(kinds.contains(&"review_added".to_string()), "{kinds:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    let _ = stop.send(true);
    task.abort();
}

#[test]
fn body_never_carries_free_text() {
    let secret_text = "fn main() { let pw = \"hunter2\"; }";
    let p = push_for(&event(
        "BLOCKED",
        serde_json::json!({"detail": secret_text}),
    ))
    .unwrap();
    assert_eq!(p.text, "blocked");
    let p = push_for(&needs_owner("relaunch_cap")).unwrap();
    assert_eq!(p.text, "relaunch_cap");
    let p = push_for(&review_added("needs")).unwrap();
    assert_eq!(p.text, "#1 T-1 needs");
    // title in the payload is never used
    let p = push_for(&event(
        "review_added",
        serde_json::json!({"detail": "#2 T-1 pr", "title": "secret title", "reason": "x"}),
    ))
    .unwrap();
    assert_eq!(p.text, "#2 T-1 pr");
}

/// A needs-owner event of a host: no run, the host where the ticket goes.
fn host_event(id: i64, kind: &str, host: &str) -> EventRow {
    let mut e = needs_owner(kind);
    (e.id, e.project, e.run_id, e.ticket) = (id, None, None, Some(host.into()));
    e
}

#[tokio::test]
async fn host_alerts_push_once_per_host_and_period() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    let n = ntfy(cfg(&server));
    let mut sent = 0;
    for (i, kind) in ["host_stranded", "host_skewed"].into_iter().enumerate() {
        let base = 100 * i as i64;
        // two hosts, then the first one again in a later period
        for (id, host) in [(1, "vm"), (2, "vm2"), (3, "vm")] {
            let p = push_for(&host_event(base + id, kind, host)).unwrap();
            assert_eq!(
                n.send(&*store, &*clock, None, &p).await,
                SendResult::Sent,
                "{kind} {host}"
            );
            // the same event again stays deduped
            assert_eq!(
                n.send(&*store, &*clock, None, &p).await,
                SendResult::Deduped,
                "{kind} {host}"
            );
            sent += 1;
        }
    }
    assert_eq!(server.received_requests().await.unwrap().len(), sent);
}

#[test]
fn events_of_a_run_keep_their_dedupe_key() {
    let mut e = needs_owner("host_stranded");
    e.run_id = Some(4);
    assert_eq!(push_for(&e).unwrap().dedupe, "host_stranded");
    // only a crash loop without a run has a key of its own
    let mut e = needs_owner("manager_crash_loop");
    e.run_id = Some(4);
    assert_eq!(push_for(&e).unwrap().dedupe, "manager_crash_loop");
    for other in ["hub_draining", "relaunch_cap"] {
        let mut e = needs_owner(other);
        e.run_id = None;
        assert_eq!(push_for(&e).unwrap().dedupe, other);
    }
}

#[tokio::test]
async fn every_manager_crash_loop_is_pushed_once() {
    let server = ok_server().await;
    let clock = fake_clock();
    let store = store_at(clock.clone()).await;
    // two projects, then the first one again on a later day
    let loops = [(1, "demo"), (2, "other"), (3, "demo")].map(|(id, project)| {
        let mut e = needs_owner("manager_crash_loop");
        (e.id, e.project, e.run_id, e.ticket) = (id, Some(project.into()), None, None);
        push_for(&e).unwrap()
    });
    let n = ntfy(cfg(&server));
    for p in &loops {
        for want in [SendResult::Sent, SendResult::Deduped] {
            assert_eq!(n.send(&*store, &*clock, None, p).await, want, "{p:?}");
        }
    }
    // after a restart too
    let n = ntfy(cfg(&server));
    for p in &loops {
        let again = n.send(&*store, &*clock, None, p).await;
        assert_eq!(again, SendResult::Deduped, "{p:?}");
    }
    assert_eq!(server.received_requests().await.unwrap().len(), loops.len());
}
