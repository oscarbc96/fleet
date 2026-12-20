//! Auto start pass: real store in a temp dir, fake clock, fake tracker, no Rex, no network.
mod fake_store;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::autostart::{self, AutoOpts, AutoReport};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config, TrackerBackend};
use fleet_orchestrator::events::{Hub, IdleProbe};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::probe::SystemSample;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::queue::RecentSpawns;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{MirrorTicket, ProjectRow, Store};
use fleet_orchestrator::tracker::{FakeTracker, FixedOpener, Ticket, TicketState};

struct Fx {
    _dir: tempfile::TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    clock: Arc<FakeClock>,
    tracker: Arc<FakeTracker>,
    opener: FixedOpener,
    recent: RecentSpawns,
    row: ProjectRow,
}

fn sample() -> SystemSample {
    SystemSample {
        free_gb: 64.0,
        load1: 1.0,
        ncpu: 16,
        disk_free_gb: 500.0,
        ..Default::default()
    }
}

impl Fx {
    async fn new() -> Fx {
        Fx::with(TrackerBackend::Github, |_| {}).await
    }

    async fn with(backend: TrackerBackend, edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = tempfile::TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state").display().to_string();
        let home = t.join("home").display().to_string();
        let bin = t.join("bin/fleet-next").display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(home.clone()),
            "FLEET_STATE_DIR" => Some(state.clone()),
            "FLEET_BIN" => Some(bin.clone()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        cfg.auto_start.enabled = true;
        cfg.auto_start.max = 2;
        cfg.auto_start.every = Duration::from_secs(300);
        cfg.auto_start.retry_after = Duration::from_secs(3600);
        cfg.capacity.hard_max = 5;
        edit(&mut cfg);
        let clock = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let store = fake_store::open(&t.join("state"), clock.clone()).await;
        let root = t.join("demo");
        std::fs::create_dir_all(&root).unwrap();
        store
            .upsert_project(&Project {
                name: "demo".into(),
                root: root.clone(),
            })
            .await
            .unwrap();
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(RexCli::new(t.join("no-rex"))),
            notifier: Arc::new(RecordingNotifier::default()),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
        };
        let tracker = Arc::new(FakeTracker::with(vec![]).with_backend(backend));
        Fx {
            _dir: dir,
            ctx,
            store,
            clock,
            opener: FixedOpener(tracker.clone()),
            tracker,
            recent: RecentSpawns::default(),
            row: ProjectRow {
                name: "demo".into(),
                root,
                adopted_at: None,
            },
        }
    }

    fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    /// A ticket in the mirror first seen `age` seconds ago.
    async fn mirror(&self, id: &str, state: &str, age: i64) {
        self.mirror_with(id, state, age, &[]).await;
    }

    async fn mirror_with(&self, id: &str, state: &str, age: i64, labels: &[&str]) {
        let at = self.now() - age;
        self.store
            .upsert_mirror(MirrorTicket {
                project: "demo".into(),
                id: id.into(),
                title: format!("title {id}"),
                state: state.into(),
                labels: labels.iter().map(|s| s.to_string()).collect(),
                url: format!("https://example.test/{id}"),
                updated_at: None,
                synced_at: at,
                first_seen: at,
                new_issue_at: None,
                auto_fail_at: None,
            })
            .await
            .unwrap();
    }

    /// Set the tracker `updated_at` of a mirrored ticket (and its state).
    async fn touch(&self, id: &str, state: &str, updated_at: i64) {
        let mut m = self
            .store
            .list_mirror("demo", None)
            .await
            .unwrap()
            .into_iter()
            .find(|m| m.id == id)
            .unwrap();
        m.state = state.into();
        m.updated_at = Some(updated_at);
        self.store.upsert_mirror(m).await.unwrap();
    }

    async fn close_run(&self, ticket: &str) {
        let run = self
            .store
            .find_run("demo", ticket, RunKind::Work)
            .await
            .unwrap()
            .unwrap();
        self.store
            .transition(
                run.id,
                fleet_orchestrator::state::RunState::Closed,
                fleet_orchestrator::state::Cause::Cancel,
                None,
            )
            .await
            .unwrap();
    }

    async fn run(&self, opts: AutoOpts) -> AutoReport {
        autostart::pass(
            &self.ctx,
            &self.opener,
            &sample(),
            &self.recent,
            &self.row,
            opts,
        )
        .await
        .unwrap()
    }

    async fn go(&self) -> AutoReport {
        self.run(AutoOpts {
            dry_run: false,
            now_even_if_not_due: true,
        })
        .await
    }

    async fn events(&self, kind: &str) -> Vec<fleet_orchestrator::store::EventRow> {
        fake_store::all_events(&self.store)
            .await
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }

    async fn runs(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .store
            .list_runs(Default::default())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.ticket)
            .collect();
        v.sort();
        v
    }
}

fn t(id: &str, body: &str) -> Ticket {
    Ticket {
        id: id.into(),
        title: format!("title {id}"),
        state: TicketState::Ready,
        labels: vec![],
        body: body.into(),
        url: format!("https://example.test/{id}"),
        updated_at: None,
    }
}

#[tokio::test]
async fn starts_oldest_ready_up_to_max() {
    let fx = Fx::new().await;
    fx.tracker.push_change(t("A-1", "do the A thing"));
    fx.mirror("B-2", "ready", 100).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("C-3", "ready", 200).await;
    fx.mirror("D-4", "blocked", 900).await;
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec![
            "AUTO-STARTED A-1 :: title A-1".to_string(),
            "AUTO-STARTED C-3 :: title C-3".to_string()
        ]
    );
    assert!(rep.queued.is_empty() && rep.failed.is_empty());
    assert_eq!(fx.runs().await, vec!["A-1", "C-3"]);
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    let brief =
        std::fs::read_to_string(std::path::Path::new(&run.run_dir).join("brief.md")).unwrap();
    assert!(brief.contains("do the A thing"), "{brief}");
    assert!(brief.contains("Branch: fleet/a-1"), "{brief}");
    let ev = fx.events("AUTO-STARTED").await;
    assert_eq!(ev.len(), 2);
    assert!(
        fx.store
            .meta_get("autostart.started_at.demo")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn extra_candidates_beyond_free_slots_are_queued() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.capacity.hard_max = 1).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec!["AUTO-STARTED A-1 :: title A-1".to_string()]
    );
    assert_eq!(rep.queued, vec!["AUTO-QUEUED B-2 :: title B-2".to_string()]);
    assert_eq!(fx.events("AUTO-QUEUED").await.len(), 1);
}

#[tokio::test]
async fn todo_with_the_ready_label_is_not_ready() {
    // Linear backlog with the label, and a GitHub ticket whose status label maps to Todo:
    // the adapters store them as `todo`, and `tracker::is_ready` says no
    for backend in [TrackerBackend::Linear, TrackerBackend::Github] {
        let fx = Fx::with(backend, |c| c.tracker.backend = backend).await;
        let label = (fx.ctx.cfg_for)("demo").tracker.ready_label;
        fx.mirror_with("A-1", "todo", 10, &[&label]).await;
        fx.mirror_with("B-2", "todo", 20, &[&label, "status:blocked"])
            .await;
        let rep = fx.go().await;
        assert!(
            rep.started.is_empty() && rep.queued.is_empty(),
            "{backend:?}"
        );
        assert!(fx.runs().await.is_empty());
    }
}

#[derive(Default)]
struct Locking {
    invalidated: std::sync::Mutex<Vec<std::path::PathBuf>>,
    on_open: bool,
    tracker: Option<Arc<FakeTracker>>,
}

#[async_trait]
impl fleet_orchestrator::tracker::TrackerOpener for Locking {
    async fn open(
        &self,
        _: &fleet_orchestrator::config::TrackerCfg,
        _: &std::path::Path,
    ) -> Result<
        Arc<dyn fleet_orchestrator::tracker::Tracker>,
        fleet_orchestrator::tracker::TrackerError,
    > {
        if self.on_open {
            return Err(fleet_orchestrator::tracker::TrackerError::Auth(
                "bad".into(),
            ));
        }
        Ok(self.tracker.clone().unwrap())
    }

    fn invalidate(&self, root: &std::path::Path) {
        self.invalidated.lock().unwrap().push(root.to_path_buf());
    }
}

#[tokio::test]
async fn auth_error_invalidates_the_opener_and_still_starts() {
    for on_open in [true, false] {
        let fx = Fx::new().await;
        fx.mirror("A-1", "ready", 10).await;
        let tracker = Arc::new(FakeTracker::with(vec![t("A-1", "body")]));
        tracker.fail_next(fleet_orchestrator::tracker::TrackerError::Auth(
            "expired".into(),
        ));
        let opener = Locking {
            on_open,
            tracker: Some(tracker),
            ..Default::default()
        };
        let rep = autostart::pass(
            &fx.ctx,
            &opener,
            &sample(),
            &fx.recent,
            &fx.row,
            AutoOpts {
                dry_run: false,
                now_even_if_not_due: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            rep.started.len(),
            1,
            "a tracker outage never blocks the start"
        );
        assert_eq!(
            *opener.invalidated.lock().unwrap(),
            vec![fx.row.root.clone()]
        );
    }
}

#[tokio::test]
async fn wants_pass_only_when_enabled_and_due() {
    let fx = Fx::new().await;
    let due = AutoOpts::default();
    assert!(autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    fx.run(due).await;
    assert!(!autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    fx.clock.advance(Duration::from_secs(301));
    assert!(autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    let off = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    assert!(
        !autostart::wants_pass(&off.ctx, &off.row, due)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn skips_when_project_has_queued_run() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.max = 1).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    assert_eq!(fx.go().await.started.len(), 1);
    let rep = fx.go().await;
    assert_eq!(
        rep.skipped_reason.as_deref(),
        Some("project has a queued run")
    );
    assert_eq!(fx.runs().await, vec!["A-1"]);
}

#[tokio::test]
async fn skips_when_no_slot() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.capacity.hard_max = 0).await;
    fx.mirror("A-1", "ready", 300).await;
    let rep = fx.go().await;
    assert_eq!(rep.skipped_reason.as_deref(), Some("no free slot"));
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn disabled_project_is_skipped() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    fx.mirror("A-1", "ready", 300).await;
    let rep = fx.go().await;
    assert!(rep.skipped_reason.is_some());
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn every_and_retry_after_respected() {
    let fx = Fx::new().await;
    let due = AutoOpts::default();
    // nothing ready: the pass still stamps the time it ran
    assert_eq!(fx.run(due).await, AutoReport::default());
    fx.mirror("A-1", "ready", 10).await;
    fx.clock.advance(Duration::from_secs(299));
    assert_eq!(fx.run(due).await.skipped_reason.as_deref(), Some("not due"));
    fx.clock.advance(Duration::from_secs(2));
    assert_eq!(fx.run(due).await.started.len(), 1);

    // a failed ticket waits out retry_after
    let fx = Fx::new().await;
    fx.mirror("bad id", "ready", 10).await;
    assert_eq!(fx.go().await.failed.len(), 1);
    fx.mirror("A-1", "ready", 5).await;
    fx.clock.advance(Duration::from_secs(3599));
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec!["AUTO-STARTED A-1 :: title A-1".to_string()]
    );
    assert!(
        rep.failed.is_empty(),
        "failed ticket must not be retried yet"
    );
    fx.clock.advance(Duration::from_secs(2));
    // A-1 now holds a queued run: drop it so the pass reaches the retry
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    fx.store
        .transition(
            run.id,
            fleet_orchestrator::state::RunState::Closed,
            fleet_orchestrator::state::Cause::Cancel,
            None,
        )
        .await
        .unwrap();
    assert_eq!(fx.go().await.failed.len(), 1, "retried after retry_after");
}

#[tokio::test]
async fn closed_run_with_unchanged_ticket_is_not_taken_again() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.touch("A-1", "ready", 1000).await;
    assert_eq!(fx.go().await.started.len(), 1);
    // the in_progress write failed: the mirror still says ready with the same updated_at
    fx.close_run("A-1").await;
    let rep = fx.go().await;
    assert!(rep.started.is_empty() && rep.queued.is_empty(), "{rep:?}");
    assert_eq!(fx.runs().await, ["A-1"]);
}

#[tokio::test]
async fn reopened_ticket_with_newer_updated_at_is_taken_again() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.touch("A-1", "ready", 1000).await;
    assert_eq!(fx.go().await.started.len(), 1);
    fx.close_run("A-1").await;
    // the owner reopens it: the tracker bumps updated_at
    fx.touch("A-1", "ready", 2000).await;
    let rep = fx.go().await;
    assert_eq!(rep.started.len() + rep.queued.len(), 1, "{rep:?}");
    assert_eq!(
        fx.store
            .meta_get("autostarted.demo.A-1")
            .await
            .unwrap()
            .as_deref(),
        Some("2000")
    );
}

#[tokio::test]
async fn failed_spawn_sets_auto_fail_and_logs() {
    let fx = Fx::new().await;
    fx.mirror("bad id", "ready", 10).await;
    let rep = fx.go().await;
    assert_eq!(rep.failed.len(), 1);
    assert_eq!(rep.failed[0].0, "bad id");
    let row = fx
        .store
        .get_mirror("demo", "bad id")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.auto_fail_at, Some(fx.now()));
    let ev = fx.events("auto_start_failed").await;
    assert_eq!(ev.len(), 1);
    assert!(!ev[0].judgment);
    let line = fleet_orchestrator::events::format_line(&ev[0]);
    assert!(line.contains("bad id: invalid ticket id"), "{line}");
    assert!(
        fx.store
            .meta_get("autostart.started_at.demo")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn auto_started_ticket_never_new_issue() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.go().await;
    let row = fx.store.get_mirror("demo", "A-1").await.unwrap().unwrap();
    assert!(row.new_issue_at.is_some());
    assert!(
        !fx.store
            .mark_new_issue("demo", "A-1", fx.now())
            .await
            .unwrap()
    );
}

#[test]
fn brief_golden() {
    let tpl = include_str!("../templates/auto-brief.md");
    let tk = MirrorTicket {
        project: "demo".into(),
        id: "NEU-7".into(),
        title: "Fix the {thing}".into(),
        state: "ready".into(),
        labels: vec![],
        url: "https://example.test/NEU-7".into(),
        updated_at: None,
        synced_at: 0,
        first_seen: 0,
        new_issue_at: None,
        auto_fail_at: None,
    };
    let got = autostart::brief(
        tpl,
        &tk,
        "Body with {id} inside.",
        std::path::Path::new("/w/repo-wt-fleet-neu-7"),
        "fleet/neu-7",
    );
    let want = "\
# NEU-7: Fix the {thing}
Ticket: https://example.test/NEU-7   Worktree: /w/repo-wt-fleet-neu-7 (you may write here)   Branch: fleet/neu-7
Rules file: AGENTS.md or CLAUDE.md in the worktree if present

## Goal
Fix the {thing}

## Ticket
Body with {id} inside.

## Acceptance checks
Acceptance: as the ticket states; report per check.

## Limits
- PR: open as draft. Never merge, deploy or close the ticket.
- Secrets: 1Password only. Private data never goes into tests, fixtures, reports, tickets, commits or PRs.
";
    assert_eq!(got, want);
}

#[tokio::test]
async fn branch_is_lowercase_fleet_prefix() {
    assert_eq!(autostart::branch_for("NEU-12"), "fleet/neu-12");
    let fx = Fx::new().await;
    fx.mirror("NEU-12", "ready", 10).await;
    fx.go().await;
    let run = fx
        .store
        .find_run("demo", "NEU-12", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    let sf =
        std::fs::read_to_string(std::path::Path::new(&run.run_dir).join("spawn.json")).unwrap();
    assert!(sf.contains("\"branch\": \"fleet/neu-12\""), "{sf}");
}

struct Free;

#[async_trait]
impl IdleProbe for Free {
    async fn state(&self, _: &str) -> fleet_orchestrator::Result<(u32, u32)> {
        Ok((0, 3))
    }
}

#[tokio::test]
async fn idle_not_sent_after_start() {
    let fx = Fx::new().await;
    let (_rx, _acks) = fx.ctx.hub.subscribe(SubscribeParams {
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
    });
    let every = Duration::from_secs(1800);
    fx.mirror("A-1", "ready", 10).await;
    fx.go().await;
    // the queued run would stop IDLE anyway: close it so only the start stamp holds it back
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    fx.store
        .transition(
            run.id,
            fleet_orchestrator::state::RunState::Closed,
            fleet_orchestrator::state::Cause::Cancel,
            None,
        )
        .await
        .unwrap();
    fx.ctx.hub.idle_tick(&Free, every).await.unwrap();
    assert!(fx.events("IDLE").await.is_empty());
    fx.clock.advance(Duration::from_secs(1801));
    fx.ctx.hub.idle_tick(&Free, every).await.unwrap();
    assert_eq!(fx.events("IDLE").await.len(), 1);
}

#[tokio::test]
async fn dry_run_starts_nothing() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    let rep = fx
        .run(AutoOpts {
            dry_run: true,
            now_even_if_not_due: false,
        })
        .await;
    assert_eq!(rep.would, vec!["A-1 title A-1", "B-2 title B-2"]);
    assert!(rep.started.is_empty() && rep.queued.is_empty());
    assert!(fx.runs().await.is_empty());
    assert!(
        fx.store
            .meta_get("autostart.last.demo")
            .await
            .unwrap()
            .is_none()
    );
    assert!(fx.events("AUTO-STARTED").await.is_empty());
}

#[tokio::test]
async fn linear_backend_included() {
    let fx = Fx::with(TrackerBackend::Linear, |c| {
        c.tracker.backend = TrackerBackend::Linear
    })
    .await;
    fx.tracker.push_change(t("LIN-9", "linear body"));
    fx.mirror("LIN-9", "ready", 10).await;
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec!["AUTO-STARTED LIN-9 :: title LIN-9".to_string()]
    );
}
