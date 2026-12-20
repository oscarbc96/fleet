//! No live manager alert and auto manage: real store in a temp dir, fake clock, fake-rex.
mod fake_store;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::automanage;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{ReviewFilter, ReviewState, Store};
use tempfile::TempDir;

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    notifier: Arc<RecordingNotifier>,
}

impl Fx {
    async fn new(enabled: bool) -> Fx {
        Fx::with(enabled, Some("fleet")).await
    }

    async fn with(enabled: bool, session: Option<&str>) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let home = t.join("home").display().to_string();
        let state = t.join("state").display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(home.clone()),
            "FLEET_STATE_DIR" => Some(state.clone()),
            _ => None,
        });
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        let mut cfg: Config = config::embedded_default().unwrap();
        cfg.auto_manage.enabled = enabled;
        cfg.auto_manage.after = Duration::from_secs(600);
        cfg.rex_session = session.map(str::to_owned);
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_backoff(Duration::from_millis(1), Duration::from_millis(1))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let store = fake_store::open(&t.join("state"), clock.clone()).await;
        let root = t.join("demo");
        fs::create_dir_all(&root).unwrap();
        store
            .upsert_project(&Project {
                name: "demo".into(),
                root,
            })
            .await
            .unwrap();
        store.mark_adopted("demo").await.unwrap();
        let notifier = Arc::new(RecordingNotifier::default());
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: notifier.clone(),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
        };
        Fx {
            dir,
            ctx,
            store,
            clock,
            notifier,
        }
    }

    async fn judgment(&self) {
        self.store
            .append_event(EventKind::NeedsOwner.new_event(Some("demo"), None, Some("T-1"), "x"))
            .await
            .unwrap();
    }

    fn advance(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
    }

    async fn pass(&self) -> Vec<String> {
        automanage::pass(&self.ctx).await.unwrap()
    }

    fn alerts(&self) -> usize {
        self.notifier
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains("no manager"))
            .count()
    }

    fn windows(&self) -> Vec<String> {
        fs::read_to_string(self.dir.path().join("rex/calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .map(str::to_owned)
            .collect()
    }
}

#[tokio::test]
async fn no_alert_before_after() {
    let fx = Fx::new(false).await;
    fx.judgment().await;
    assert!(fx.pass().await.is_empty());
    fx.advance(599);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
}

#[tokio::test]
async fn alert_once_after_10_min() {
    let fx = Fx::new(false).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    assert_eq!(fx.pass().await, vec!["demo".to_string()]);
    assert_eq!(fx.alerts(), 1);
    fx.advance(60);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 1);
}

#[tokio::test]
async fn attached_manager_resets() {
    let fx = Fx::new(false).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(500);
    let hub = fx.ctx.hub.clone();
    let (_rx, _ack) = hub.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    assert!(hub.is_attached("manager:demo"));
    assert!(fx.pass().await.is_empty());
    fx.advance(500);
    // the timer restarted while attached: detached again, still inside the window
    drop((_rx, _ack));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
}

#[tokio::test]
async fn review_item_filed() {
    let fx = Fx::new(false).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    let items = fx
        .store
        .list_review_items(ReviewFilter {
            project: Some("demo".into()),
            states: vec![ReviewState::Pending],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].reason, "no_manager");
    assert_eq!(items[0].ticket, "-");
}

#[tokio::test]
async fn auto_manage_off_opens_nothing() {
    let fx = Fx::new(false).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert!(fx.windows().is_empty());
}

#[tokio::test]
async fn auto_manage_on_opens_tab_once_per_absence_then_hourly() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    let w = fx.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("demo manager"), "{w:?}");
    // the manager never attaches: still one tab after 30 more minutes (a pass every 5 min)
    for _ in 0..6 {
        fx.advance(300);
        fx.pass().await;
    }
    assert_eq!(fx.windows().len(), 1);
    // an hour after the first open it tries again
    fx.advance(3600);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 2);
}

#[tokio::test]
async fn seeing_a_manager_resets_the_retry_gap() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 1);
    // a manager attaches for a moment, then goes away again
    let hub = fx.ctx.hub.clone();
    let sub = hub.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    fx.advance(60);
    fx.pass().await;
    drop(sub);
    tokio::time::sleep(Duration::from_millis(200)).await;
    // a new absence: the wait and the open both start over
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 2, "{:?}", fx.windows());
}

#[tokio::test]
async fn slow_open_across_two_passes_opens_one_tab() {
    let fx = Fx::new(true).await;
    let hook = fx.dir.path().join("rex/on_window");
    fs::write(&hook, "#!/bin/sh\nsleep 1\n").unwrap();
    std::os::unix::fs::PermissionsExt::set_mode(
        &mut fs::metadata(&hook).unwrap().permissions(),
        0o755,
    );
    fs::set_permissions(&hook, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    let (a, b) = tokio::join!(automanage::pass(&fx.ctx), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        automanage::pass(&fx.ctx).await
    });
    a.unwrap();
    b.unwrap();
    assert_eq!(fx.windows().len(), 1);
}

#[tokio::test]
async fn failing_open_is_not_retried_inside_the_window() {
    let fx = Fx::new(true).await;
    fs::write(fx.dir.path().join("rex/down"), "").unwrap();
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    let calls = |fx: &Fx| {
        fs::read_to_string(fx.dir.path().join("rex/calls.log"))
            .unwrap_or_default()
            .lines()
            .count()
    };
    let first = calls(&fx);
    fx.advance(60);
    fx.pass().await;
    assert_eq!(calls(&fx), first, "retried inside the backoff");
    fs::remove_file(fx.dir.path().join("rex/down")).unwrap();
    fx.advance(300);
    fx.pass().await;
    assert_eq!(calls(&fx), first, "retried before the 60 min gap");
    fx.advance(3600);
    fx.pass().await;
    assert!(calls(&fx) > first, "retry after the backoff");
}

#[tokio::test]
async fn no_session_skips_tab_but_still_alerts() {
    let fx = Fx::with(true, None).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    assert_eq!(fx.pass().await, vec!["demo".to_string()]);
    assert_eq!(fx.alerts(), 1);
    assert!(fx.windows().is_empty());
}
