//! The auto start rig shared by `autostart` and `parity`: a project, a fake tracker and a store.
// Shared by an owner test crate and `parity`; each crate uses a different subset.
#![allow(dead_code)]
use std::sync::Arc;
use std::time::Duration;

use crate::fake_store::{self, RecordingNotifier};
use fleet_orchestrator::autostart::{self, AutoOpts, AutoReport};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, Config, TrackerBackend};
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::probe::SystemSample;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::queue::RecentSpawns;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{MirrorTicket, ProjectRow, Store};
use fleet_orchestrator::tracker::{FakeTracker, FixedOpener, Ticket, TicketState};

pub struct Fx {
    pub _dir: tempfile::TempDir,
    pub ctx: SpawnCtx,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
    pub tracker: Arc<FakeTracker>,
    pub opener: FixedOpener,
    pub recent: RecentSpawns,
    pub row: ProjectRow,
}

pub fn sample() -> SystemSample {
    SystemSample {
        free_gb: 64.0,
        load1: 1.0,
        ncpu: 16,
        disk_free_gb: 500.0,
        ..Default::default()
    }
}

impl Fx {
    pub async fn new() -> Fx {
        Fx::with(TrackerBackend::Github, |_| {}).await
    }

    pub async fn with(backend: TrackerBackend, edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = tempfile::TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state").display().to_string();
        let home = t.join("home").display().to_string();
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
        let bin = t.join("bin/fleet").display().to_string();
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
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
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

    pub fn now(&self) -> i64 {
        self.clock.now().as_second()
    }

    /// A ticket in the mirror first seen `age` seconds ago.
    pub async fn mirror(&self, id: &str, state: &str, age: i64) {
        self.mirror_with(id, state, age, &[]).await;
    }

    pub async fn mirror_with(&self, id: &str, state: &str, age: i64, labels: &[&str]) {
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
    pub async fn touch(&self, id: &str, state: &str, updated_at: i64) {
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

    pub async fn set_labels(&self, id: &str, labels: &[&str]) {
        let mut m = self
            .store
            .list_mirror("demo", None)
            .await
            .unwrap()
            .into_iter()
            .find(|m| m.id == id)
            .unwrap();
        m.labels = labels.iter().map(|s| s.to_string()).collect();
        self.store.upsert_mirror(m).await.unwrap();
    }

    /// What tracker sync does when the mirror upsert sees a ticket that is not ready.
    pub async fn sync_saw_not_ready(&self, id: &str) {
        self.store
            .meta_delete(&autostart::stamp_key("demo", id))
            .await
            .unwrap();
    }

    pub async fn close_run(&self, ticket: &str) {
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

    pub async fn run(&self, opts: AutoOpts) -> AutoReport {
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

    pub async fn go(&self) -> AutoReport {
        self.run(AutoOpts {
            dry_run: false,
            now_even_if_not_due: true,
        })
        .await
    }

    pub async fn events(&self, kind: &str) -> Vec<fleet_orchestrator::store::EventRow> {
        fake_store::all_events(&self.store)
            .await
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }

    pub async fn runs(&self) -> Vec<String> {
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

pub fn t(id: &str, body: &str) -> Ticket {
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
