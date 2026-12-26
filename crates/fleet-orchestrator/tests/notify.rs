mod events_support;
mod support;

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;

use events_support::{MemStore, mem};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::{Hub, clear_needs_owner, raise_needs_owner};
use fleet_orchestrator::notify::{Handoff, Notifier, Osascript, RecordingNotifier, Rex};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{RunRow, Store};

fn hub(store: &Arc<MemStore>) -> Arc<Hub> {
    Hub::new(
        store.clone(),
        Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap())),
    )
}

fn run() -> RunRow {
    RunRow {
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

fn lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .map(|s| s.lines().map(str::to_owned).collect())
        .unwrap_or_default()
}

#[tokio::test]
async fn needs_owner_notifies_once() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("notify.log");
    let store = mem().await;
    let h = hub(&store);
    let n = RecordingNotifier::at(&log);
    raise_needs_owner(&h, &n, &run(), "process_exited", "worker died")
        .await
        .unwrap();
    raise_needs_owner(&h, &n, &run(), "process_exited", "worker died")
        .await
        .unwrap();
    let l = lines(&log);
    assert_eq!(l.len(), 1);
    assert!(l[0].contains("T-1"), "{l:?}");
    let events = store.events_after(0, Default::default(), 10).await.unwrap();
    assert_eq!(events.iter().filter(|e| e.kind == "NEEDS_OWNER").count(), 2);
    raise_needs_owner(&h, &n, &run(), "program_error", "boom")
        .await
        .unwrap();
    assert_eq!(lines(&log).len(), 2);
}

#[test]
fn osascript_escaping() {
    assert_eq!(
        Osascript::script("a\"b", "c\\d"),
        "display notification \"c\\\\d\" with title \"a\\\"b\""
    );
}

fn fake_osascript(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let log = dir.join("osa.log");
    let bin = dir.join("osascript");
    std::fs::write(
        &bin,
        format!(
            "#!/bin/sh\n/usr/bin/perl -e 'syswrite STDOUT, \"@ARGV\\n\"' -- \"$@\" >> '{}'\n",
            log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    (bin, log)
}

#[tokio::test]
async fn notify_goes_to_dash_when_attached() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let (mut rx, _acks) = h.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("dash".into()),
        project: None,
        judgment_only: true,
        tail: None,
        manager: None,
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin).with_limit(support::WAIT),
        true,
    );
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    let mut notify = None;
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
        if m["method"] == "notify" {
            notify = Some(m);
            break;
        }
    }
    let m = notify.expect("notify event");
    assert_eq!(
        m["params"],
        serde_json::json!({"ticket": "T-1", "reason": "process_exited", "state": "blocked"})
    );
    assert!(lines(&log).is_empty(), "no osascript with a dash attached");
}

#[tokio::test]
async fn notify_falls_back_to_osascript_without_dash() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin).with_limit(support::WAIT),
        true,
    );
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    let l = lines(&log);
    assert_eq!(l.len(), 1);
    assert!(l[0].contains("T-1"), "{l:?}");
}

/// A banner may be on screen before `osascript` hangs, so a timeout is a hand-off: once.
#[tokio::test]
async fn hung_osascript_hands_the_alert_off_once() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let flag = tmp.path().join("hang");
    let body = std::fs::read_to_string(&bin).unwrap()
        + &format!("if [ -f '{}' ]; then exec sleep 60; fi\n", flag.display());
    std::fs::write(&bin, body).unwrap();
    let warm = Osascript::new(&bin).with_limit(support::WAIT);
    warm.notify("fleet", "warm").unwrap();
    std::fs::write(&flag, "").unwrap();
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(&bin).with_limit(Duration::from_secs(2)),
        true,
    );
    for _ in 0..2 {
        raise_needs_owner(&h, &n, &run(), "process_exited", "died")
            .await
            .unwrap();
    }
    assert_eq!(lines(&log).len(), 2, "the warm up and one alert");
    assert!(store.was_notified(1, "process_exited").await.unwrap());
}

#[tokio::test]
async fn failing_osascript_is_retried() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let body = std::fs::read_to_string(&bin).unwrap() + "exit 1\n";
    std::fs::write(&bin, body).unwrap();
    let store = mem().await;
    let h = hub(&store);
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(&bin).with_limit(support::WAIT),
        true,
    );
    for _ in 0..2 {
        raise_needs_owner(&h, &n, &run(), "process_exited", "died")
            .await
            .unwrap();
    }
    assert_eq!(lines(&log).len(), 2);
    assert!(!store.was_notified(1, "process_exited").await.unwrap());
}

#[tokio::test]
async fn handled_item_sends_clear() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, _log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let (mut rx, _acks) = h.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("dash".into()),
        project: None,
        judgment_only: true,
        tail: None,
        manager: None,
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin).with_limit(support::WAIT),
        true,
    );
    clear_needs_owner(&n, &run(), "process_exited");
    let m = tokio::time::timeout(support::WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m["method"], "notify");
    assert_eq!(m["params"]["state"], "clear");
    assert_eq!(m["params"]["ticket"], "T-1");
}

struct Flaky(std::sync::Mutex<u32>);

impl Notifier for Flaky {
    fn notify(&self, _title: &str, _body: &str) -> fleet_orchestrator::Result<()> {
        let mut n = self.0.lock().unwrap();
        *n += 1;
        if *n == 1 {
            Err(fleet_orchestrator::Error::Other("down".into()))
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn failed_notification_is_retried() {
    let store = mem().await;
    let h = hub(&store);
    let n = Flaky(std::sync::Mutex::new(0));
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    assert!(!store.was_notified(1, "process_exited").await.unwrap());
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    assert!(store.was_notified(1, "process_exited").await.unwrap());
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    assert_eq!(*n.0.lock().unwrap(), 2, "no third attempt once delivered");
}

#[tokio::test]
async fn no_dash_and_macos_off_records_undelivered() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let n = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin).with_limit(support::WAIT),
        false,
    );
    assert_eq!(
        n.needs_owner("T-1", "r", "t", "b").unwrap(),
        Handoff::Undelivered
    );
    raise_needs_owner(&h, &n, &run(), "process_exited", "died")
        .await
        .unwrap();
    let kinds: Vec<String> = store
        .events_after(0, Default::default(), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert_eq!(kinds, vec!["NEEDS_OWNER", "undelivered"]);
    assert!(lines(&log).is_empty());
}

#[tokio::test]
async fn host_notice_reaches_the_screen_with_a_dash_attached() {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, log) = fake_osascript(tmp.path());
    let store = mem().await;
    let h = hub(&store);
    let macos_on = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin.clone()).with_limit(support::WAIT),
        true,
    );
    let macos_off = Rex::new(
        h.dashes.clone(),
        Osascript::new(bin).with_limit(support::WAIT),
        false,
    );
    let send = |n: &Rex| n.host_notice("vm", "host_stranded", "fleet: host vm", "down");
    // nobody to reach
    assert_eq!(send(&macos_off).unwrap(), Handoff::Undelivered);
    let (mut rx, _acks) = h.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("dash".into()),
        project: None,
        judgment_only: true,
        tail: None,
        manager: None,
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    // macOS notifications off: the dash shows it, and nothing else
    assert_eq!(send(&macos_off).unwrap(), Handoff::Delivered);
    assert!(lines(&log).is_empty());
    assert_eq!(send(&macos_on).unwrap(), Handoff::Delivered);
    assert_eq!(lines(&log).len(), 1, "{:?}", lines(&log));
    let m = tokio::time::timeout(support::WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m["method"], "notify");
}
