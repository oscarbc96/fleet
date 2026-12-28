//! No live manager alert and auto manage: real store in a temp dir, fake clock, fake-rex.
mod fake_store;
mod support;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::automanage;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config};
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::manager::lane_consumer;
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
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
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
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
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

    /// Move the clock to the next local noon: day keys follow the system time zone, and a run of
    /// a few hours must not straddle midnight.
    fn to_local_noon(&self) {
        let z = self
            .ctx
            .clock
            .now()
            .to_zoned_datetime(jiff::tz::TimeZone::system());
        let secs = u64::try_from(z.hour()).unwrap() * 3600
            + u64::try_from(z.minute()).unwrap() * 60
            + u64::try_from(z.second()).unwrap();
        let noon = 12 * 3600;
        self.advance(if secs <= noon {
            noon - secs
        } else {
            86400 - secs + noon
        });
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
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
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
    assert!(w[0].contains("demo-manager"), "{w:?}");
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

fn attach(fx: &Fx) -> impl Sized {
    fx.ctx.hub.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
    })
}

#[tokio::test]
async fn automanage_attach_does_not_reset_opens() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 1);
    // a manager attaches for a moment, then goes away again: a crash loop, not a healthy manager
    let sub = attach(&fx);
    fx.advance(60);
    fx.pass().await;
    drop(sub);
    tokio::time::sleep(Duration::from_millis(200)).await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 1, "{:?}", fx.windows());
    // the hourly gap since the first open still applies
    fx.advance(3600);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 2, "{:?}", fx.windows());
}

#[tokio::test]
async fn automanage_healthy_manager_resets_opens() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 1);
    let sub = attach(&fx);
    fx.pass().await;
    // attached for longer than healthy_after (10m)
    fx.advance(400);
    fx.pass().await;
    fx.advance(400);
    fx.pass().await;
    drop(sub);
    tokio::time::sleep(Duration::from_millis(200)).await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 2, "{:?}", fx.windows());
}

#[tokio::test]
async fn automanage_caps_three_opens_per_day_then_needs_owner() {
    let fx = Fx::new(true).await;
    fx.to_local_noon();
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    for _ in 0..2 {
        fx.advance(3600);
        fx.pass().await;
    }
    assert_eq!(fx.windows().len(), 3, "{:?}", fx.windows());
    let items = |fx: &Fx| {
        let s = fx.store.clone();
        async move {
            s.list_review_items(ReviewFilter {
                project: Some("demo".into()),
                states: vec![ReviewState::Pending],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.reason == "manager_crash_loop")
            .count()
        }
    };
    fx.advance(3600);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 3, "over the cap");
    assert_eq!(items(&fx).await, 1);
    let evs = fx
        .store
        .events_after(0, Default::default(), 1000)
        .await
        .unwrap();
    assert!(
        evs.iter().any(|e| e.kind == "NEEDS_OWNER"
            && e.payload
                .as_ref()
                .is_some_and(|p| p.to_string().contains("manager_crash_loop"))),
        "{evs:?}"
    );
    // still capped, and only one item and one notification per day
    fx.advance(3600);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 3);
    assert_eq!(items(&fx).await, 1);
    // the next day opens again
    fx.advance(86400);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 4, "{:?}", fx.windows());
}

fn open_run() -> fleet_orchestrator::store::NewRun {
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    fleet_orchestrator::store::NewRun {
        requires: Vec::new(),
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: Some("claude".into()),
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: "/nonexistent/run".into(),
        rex_session: None,
        priority: 0,
        review_sha: None,
        rounds: None,
        oc_session: None,
    }
}

#[tokio::test]
async fn automanage_uses_open_manager() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    let w = fx.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("demo-manager"), "{w:?}");
    assert!(
        w[0].contains("--permission-mode bypassPermissions"),
        "{w:?}"
    );
    assert!(
        !fx.store
            .meta_get("manager_opened:demo")
            .await
            .unwrap()
            .unwrap_or_default()
            .is_empty()
    );
}

#[tokio::test]
async fn manage_all_skips_recent_and_attached() {
    let fx = Fx::new(false).await;
    async fn all(fx: &Fx) -> fleet_orchestrator::Result<Vec<String>> {
        fleet_orchestrator::manage::manage_all(&fx.ctx).await
    }
    assert_eq!(all(&fx).await.unwrap(), vec!["no project needs a manager"]);
    fx.store.insert_run(open_run()).await.unwrap();
    let first = all(&fx).await.unwrap();
    assert!(first[0].starts_with("opened demo"), "{first:?}");
    assert_eq!(fx.windows().len(), 1);
    let second = all(&fx).await.unwrap();
    assert_eq!(second, vec!["skip demo: manager opened 0 min ago"]);
    assert_eq!(fx.windows().len(), 1);
    fx.advance(301);
    let third = all(&fx).await.unwrap();
    assert!(third[0].starts_with("opened demo"), "{third:?}");
    // an attached manager needs no new tab
    fx.advance(301);
    let _sub = attach(&fx);
    assert_eq!(all(&fx).await.unwrap(), vec!["no project needs a manager"]);
    assert_eq!(fx.windows().len(), 2);
}

fn attach_named(fx: &Fx, name: &str) -> impl Sized {
    fx.ctx.hub.subscribe(SubscribeParams {
        lanes: true,
        consumer: Some(lane_consumer("demo", name)),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
    })
}

async fn alpha_run(fx: &Fx) -> fleet_orchestrator::store::RunRow {
    fx.store
        .insert_managed_run(open_run(), Some("alpha"))
        .await
        .unwrap()
}

#[tokio::test]
async fn named_tab_does_not_mark_the_default_opened() {
    let fx = Fx::new(false).await;
    let p = fx.store.list_projects().await.unwrap().remove(0);
    fleet_orchestrator::manage::open_manager(&fx.ctx, &p, None, Some("alpha"))
        .await
        .unwrap();
    assert_eq!(
        fx.store.meta_get("manager_opened:demo").await.unwrap(),
        None
    );
    assert!(
        fx.store
            .meta_get("manager_opened:demo/alpha")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn manage_all_skips_watched_runs() {
    let fx = Fx::new(false).await;
    alpha_run(&fx).await;
    let sub = attach_named(&fx, "alpha");
    fx.advance(61);
    let all = || fleet_orchestrator::manage::manage_all(&fx.ctx);
    assert_eq!(all().await.unwrap(), vec!["no project needs a manager"]);
    assert!(fx.windows().is_empty());
    // gone, but it may only be reconnecting
    drop(sub);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(all().await.unwrap(), vec!["no project needs a manager"]);
    fx.advance(61);
    let out = all().await.unwrap();
    assert!(out[0].starts_with("opened demo"), "{out:?}");
    let w = fx.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains(" demo-manager "), "{w:?}");
}

#[tokio::test]
async fn manage_all_opens_for_a_default_run_next_to_a_watched_one() {
    let fx = Fx::new(false).await;
    alpha_run(&fx).await;
    let _sub = attach_named(&fx, "alpha");
    let mut own = open_run();
    own.ticket = "T-2".into();
    fx.store.insert_run(own).await.unwrap();
    let out = fleet_orchestrator::manage::manage_all(&fx.ctx)
        .await
        .unwrap();
    assert!(out[0].starts_with("opened demo"), "{out:?}");
}

/// A judgment event of a run of `alpha`.
async fn alpha_judgment(fx: &Fx) -> i64 {
    let run = alpha_run(fx).await;
    fx.store
        .append_event(EventKind::NeedsOwner.new_event(Some("demo"), Some(run.id), Some("T-1"), "x"))
        .await
        .unwrap()
}

#[tokio::test]
async fn auto_manage_counts_detached_lanes() {
    let fx = Fx::new(true).await;
    alpha_judgment(&fx).await;
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    assert_eq!(fx.pass().await, vec!["demo".to_string()]);
    let w = fx.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains(" demo-manager "), "{w:?}");
    assert!(!w[0].contains("FLEET_MANAGER"), "{w:?}");
}

#[tokio::test]
async fn auto_manage_leaves_an_attached_lane_alone() {
    let fx = Fx::new(true).await;
    alpha_judgment(&fx).await;
    let _sub = attach_named(&fx, "alpha");
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
    assert!(fx.windows().is_empty());
}

#[tokio::test]
async fn auto_manage_reads_a_lane_from_its_own_cursor() {
    let fx = Fx::new(true).await;
    let id = alpha_judgment(&fx).await;
    fx.store
        .advance_cursor(&lane_consumer("demo", "alpha"), id)
        .await
        .unwrap();
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
}

/// The default manager is there: no lane is read for it.
#[tokio::test]
async fn attached_default_scans_no_lane() {
    let fx = Fx::new(true).await;
    alpha_judgment(&fx).await;
    let _sub = fx.ctx.hub.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
    });
    fx.advance(61);
    tokio::time::sleep(Duration::from_millis(200)).await;
    fx.store.take_event_reads();
    assert!(fx.pass().await.is_empty());
    let reads = fx.store.take_event_reads();
    assert!(reads.is_empty(), "{reads:?}");
}

/// A detached lane with nothing waiting is read once in a pass.
#[tokio::test]
async fn detached_lane_is_scanned_once_per_pass() {
    let fx = Fx::new(true).await;
    let id = alpha_judgment(&fx).await;
    let alpha = lane_consumer("demo", "alpha");
    fx.store.advance_cursor(&alpha, id).await.unwrap();
    fx.advance(61);
    fx.store.take_event_reads();
    assert!(fx.pass().await.is_empty());
    // the base consumer's and the lane's
    assert_eq!(fx.store.take_event_reads(), [0, id]);
}

#[tokio::test]
async fn prune_daily_once() {
    use fleet_orchestrator::state::{Cause, RunState};
    let fx = Fx::new(false).await;
    let run_dir = fx.ctx.paths.runs_dir.join("demo/T-1/work-1");
    fs::create_dir_all(&run_dir).unwrap();
    fs::write(run_dir.join("report.md"), "r").unwrap();
    let mut nr = open_run();
    nr.run_dir = run_dir.clone();
    let run = fx.store.insert_run(nr).await.unwrap();
    fx.store
        .transition(run.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    fx.advance(20 * 86400);
    let first = fleet_orchestrator::prune::daily(&fx.ctx, 14).await.unwrap();
    let lines = first.expect("ran");
    assert!(
        lines.iter().any(|l| l.starts_with("archived demo/T-1")),
        "{lines:?}"
    );
    assert!(
        fleet_orchestrator::prune::daily(&fx.ctx, 14)
            .await
            .unwrap()
            .is_none()
    );
    fx.advance(86400 + 1);
    assert!(
        fleet_orchestrator::prune::daily(&fx.ctx, 14)
            .await
            .unwrap()
            .is_some()
    );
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

#[tokio::test]
async fn prune_refuses_dotdot_and_shallow_run_dirs() {
    use fleet_orchestrator::state::{Cause, RunState};
    let fx = Fx::new(false).await;
    let runs = fx.ctx.paths.runs_dir.clone();
    // a real run dir so the `..` path resolves, plus a victim outside the runs dir
    let real = runs.join("demo/T-1/work-1");
    fs::create_dir_all(&real).unwrap();
    fs::write(real.join("report.md"), "keep").unwrap();
    let victim = fx.dir.path().join("state/victim");
    fs::create_dir_all(&victim).unwrap();
    fs::write(victim.join("f"), "x").unwrap();
    fs::write(runs.join("demo/drain.log"), "line\n").unwrap();
    for (ticket, dir) in [
        ("T-2", real.join("../../../../victim")),
        ("T-3", runs.join("demo")),
        ("T-4", runs.clone()),
    ] {
        let mut nr = open_run();
        nr.ticket = ticket.into();
        nr.run_dir = dir;
        let run = fx.store.insert_run(nr).await.unwrap();
        fx.store
            .transition(run.id, RunState::Closed, Cause::Cancel, None)
            .await
            .unwrap();
    }
    fx.advance(20 * 86400);
    let lines = fleet_orchestrator::prune::run(&fx.ctx, 14, false)
        .await
        .unwrap();
    assert!(lines.is_empty(), "{lines:?}");
    assert!(victim.join("f").is_file());
    assert!(runs.join("demo/drain.log").is_file());
    assert!(real.join("report.md").is_file());
    assert!(!fx.dir.path().join("state/archive").exists());
}

#[tokio::test]
async fn automanage_skips_while_a_manual_manager_is_recent() {
    let fx = Fx::new(true).await;
    fx.judgment().await;
    fx.pass().await;
    fx.advance(601);
    // `fleet manage` opened a tab just now; the manager has not attached yet
    fx.store
        .meta_set(
            "manager_opened:demo",
            &fx.ctx.clock.now().as_second().to_string(),
        )
        .await
        .unwrap();
    fx.pass().await;
    assert!(fx.windows().is_empty(), "{:?}", fx.windows());
    // once the manual open is older than the pacing window the tick may open one
    fx.advance(fleet_orchestrator::manage::RECENT_SECS as u64 + 1);
    fx.pass().await;
    assert_eq!(fx.windows().len(), 1, "{:?}", fx.windows());
}

#[tokio::test]
async fn no_spawn_reaches_project_managers_but_is_not_waiting_judgment() {
    use fleet_orchestrator::protocol::SubscribeParams;
    let fx = Fx::new(false).await;
    // the production write path: a machine-wide event with no project
    let power = config::embedded_default().unwrap().power;
    fleet_orchestrator::queue::sync_no_spawn(
        &*fx.store,
        &fx.ctx.hub,
        Some(false),
        Some(5.0),
        &power,
    )
    .await
    .unwrap();
    // automanage does not count it (and the project has no manager attached yet)
    fx.pass().await;
    fx.advance(601);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
    // a manager:<project> follower still receives it
    let (mut rx, _ack) = fx.ctx.hub.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
    });
    let v = tokio::time::timeout(support::WAIT, rx.recv())
        .await
        .expect("manager receives NO_SPAWN")
        .unwrap();
    assert!(v.to_string().contains("NO_SPAWN"), "{v}");
}

#[tokio::test]
async fn auto_manage_keeps_the_absence_over_a_restart() {
    let mut fx = Fx::new(false).await;
    alpha_judgment(&fx).await;
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.alerts(), 1);
    // a restarted daemon: the lane is inside its grace again
    fx.ctx.hub = Hub::new(fx.store.clone(), fx.clock.clone());
    assert!(fx.pass().await.is_empty());
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    fx.pass().await;
    assert_eq!(fx.alerts(), 1);
}

/// Schema v10 gives a project a `manager:<p>` row that no follower used (a cursor, never seen):
/// the next upgrade must not make it look like a manager is missing.
#[tokio::test]
async fn an_upgrade_raises_nothing_for_a_seeded_row() {
    let fx = Fx::new(true).await;
    fx.store
        .append_event(EventKind::Spawned.new_event(Some("demo"), None, Some("T-1"), "x"))
        .await
        .unwrap();
    let db = fx.dir.path().join("state/fleet.db");
    let db = ::turso::Builder::new_local(&db.to_string_lossy())
        .build()
        .await
        .unwrap();
    db.connect()
        .unwrap()
        .execute(
            "INSERT INTO consumers(name, cursor) VALUES ('manager:demo', 1)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(fx.ctx.hub.check_reload("0.6.0").await.unwrap(), 0);
    assert_eq!(fx.ctx.hub.check_reload("0.6.1").await.unwrap(), 0);
    fx.advance(61);
    fx.pass().await;
    fx.advance(601);
    assert!(fx.pass().await.is_empty());
    assert_eq!(fx.alerts(), 0);
    assert!(fx.windows().is_empty());
}
