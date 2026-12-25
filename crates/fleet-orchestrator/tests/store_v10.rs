//! Schema v10: the manager of a run and of an event.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::{EventKind, Hub};
use fleet_orchestrator::manager::{base_consumer, lane_consumer};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{ManagerRow, ReviewItemView, SubscribeParams};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    EventFilter, EventId, EventRow, ManagerFilter, NewEvent, NewRun, RunId, Store,
};

fn clock() -> Arc<FakeClock> {
    Arc::new(FakeClock::new(
        jiff::Timestamp::from_second(1_800_000_000).unwrap(),
    ))
}

async fn raw(p: &Path) -> ::turso::Connection {
    let db = ::turso::Builder::new_local(&p.to_string_lossy())
        .build()
        .await
        .unwrap();
    db.connect().unwrap()
}

async fn user_version(p: &Path) -> i64 {
    let c = raw(p).await;
    let mut rows = c.query("PRAGMA user_version", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    *row.get_value(0).unwrap().as_integer().unwrap()
}

struct Fx {
    s: TursoStore,
    _dir: tempfile::TempDir,
}

async fn fx() -> Fx {
    let dir = tempfile::tempdir().unwrap();
    let s = TursoStore::open(&dir.path().join("fleet.db"), clock())
        .await
        .unwrap();
    s.upsert_project(&Project {
        name: "demo".into(),
        root: PathBuf::from("/tmp/demo"),
    })
    .await
    .unwrap();
    Fx { s, _dir: dir }
}

impl Fx {
    async fn insert(&self, ticket: &str, kind: RunKind, parent_run: Option<RunId>) -> RunId {
        self.s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: ticket.into(),
                kind,
                parent_run,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: PathBuf::from("/tmp/run"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap()
            .id
    }

    /// A work run of `manager`.
    async fn work(&self, ticket: &str, manager: Option<&str>) -> RunId {
        let id = self.insert(ticket, RunKind::Work, None).await;
        self.s.set_run_manager(id, manager).await.unwrap();
        id
    }

    async fn manager(&self, id: RunId) -> Option<String> {
        self.s.get_run(id).await.unwrap().manager
    }

    async fn close(&self, id: RunId) {
        self.s
            .transition(id, RunState::Closed, Cause::Cancel, None)
            .await
            .unwrap();
    }

    async fn add(&self, kind: EventKind, run: Option<RunId>, ticket: Option<&str>) -> EventId {
        self.s.append_event(event(kind, run, ticket)).await.unwrap()
    }

    async fn last(&self) -> EventId {
        self.s.max_event_id().await.unwrap().unwrap()
    }

    async fn after(&self, cursor: EventId, filter: EventFilter) -> Vec<EventRow> {
        self.s.events_after(cursor, filter, 100).await.unwrap()
    }

    async fn event(&self, id: EventId) -> EventRow {
        self.after(id - 1, EventFilter::default()).await.remove(0)
    }
}

fn event(kind: EventKind, run: Option<RunId>, ticket: Option<&str>) -> NewEvent {
    kind.new_event(Some("demo"), run, ticket, "x")
}

const ALPHA: Option<&str> = Some("alpha");

#[tokio::test]
async fn v9_upgrades_with_null_managers() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    {
        let c = raw(&p).await;
        for stmt in include_str!("fixtures/v9.sql").split(";\n") {
            if !stmt.trim().is_empty() {
                c.execute(stmt.trim(), ()).await.unwrap();
            }
        }
    }
    assert_eq!(user_version(&p).await, 9);
    let s = TursoStore::open(&p, clock()).await.unwrap();
    for id in [1, 2] {
        assert_eq!(s.get_run(id).await.unwrap().manager, None);
    }
    assert_eq!(s.get_run(2).await.unwrap().host.as_deref(), Some("vm"));
    let events = s
        .events_after(0, EventFilter::default(), 100)
        .await
        .unwrap();
    assert_eq!(events.len(), 3);
    assert!(events.iter().all(|e| e.manager.is_none()), "{events:?}");
    assert_eq!(
        s.list_consumers_seen().await.unwrap(),
        [("dash".into(), None), ("manager:demo".into(), Some(3))]
    );
    assert_eq!(s.cursor("manager:demo").await.unwrap(), 2);
    assert_eq!(s.cursor("dash").await.unwrap(), 1);
    drop(s);
    assert_eq!(user_version(&p).await, 10);
    assert_eq!(user_version(&dir.path().join("fleet.db.v9.bak")).await, 9);
}

#[tokio::test]
async fn reviewer_run_copies_the_parents_manager() {
    let f = fx().await;
    let work = f.work("T-1", ALPHA).await;
    let review = f.insert("T-1", RunKind::Review, Some(work)).await;
    assert_eq!(f.manager(review).await.as_deref(), ALPHA);
    let created = f.event(f.last().await).await;
    assert_eq!(
        (created.kind.as_str(), created.run_id),
        ("run_created", Some(review))
    );
    assert_eq!(created.manager.as_deref(), ALPHA);

    let plain = f.work("T-2", None).await;
    let review = f.insert("T-2", RunKind::Review, Some(plain)).await;
    assert_eq!(f.manager(review).await, None);
}

#[tokio::test]
async fn run_events_take_the_runs_manager() {
    let f = fx().await;
    let run = f.work("T-1", ALPHA).await;
    let id = f.add(EventKind::Blocked, Some(run), Some("T-1")).await;
    assert_eq!(f.event(id).await.manager.as_deref(), ALPHA);

    f.close(run).await;
    let closed = f.event(f.last().await).await;
    assert_eq!(closed.kind, "state_changed");
    assert_eq!(closed.manager.as_deref(), ALPHA);

    // the run decides, whatever the ticket's newest work run is
    f.work("T-1", Some("beta")).await;
    let id = f.add(EventKind::Blocked, Some(run), Some("T-1")).await;
    assert_eq!(f.event(id).await.manager.as_deref(), ALPHA);
}

#[tokio::test]
async fn runless_events_take_the_tickets_manager() {
    let f = fx().await;
    let old = f.work("T-1", Some("beta")).await;
    f.close(old).await;
    let run = f.work("T-1", ALPHA).await;
    f.close(run).await;
    for kind in [EventKind::Changes, EventKind::TicketClosed] {
        let id = f.add(kind, None, Some("T-1")).await;
        assert_eq!(f.event(id).await.manager.as_deref(), ALPHA);
    }
    for kind in [
        EventKind::NewIssue,
        EventKind::AutoStarted,
        EventKind::AutoQueued,
        EventKind::AutoStartFailed,
    ] {
        let id = f.add(kind, None, Some("T-1")).await;
        assert_eq!(f.event(id).await.manager, None);
    }
    let id = f.add(EventKind::Changes, None, Some("T-9")).await;
    assert_eq!(f.event(id).await.manager, None);
}

#[tokio::test]
async fn filters_split_events() {
    let f = fx().await;
    let plain = f.work("T-1", None).await;
    let alpha = f.work("T-2", ALPHA).await;
    let beta = f.work("T-3", Some("beta")).await;
    let start = f.last().await;
    let on_default = f.add(EventKind::Blocked, Some(plain), Some("T-1")).await;
    let on_alpha = f.add(EventKind::Blocked, Some(alpha), Some("T-2")).await;
    let on_beta = f.add(EventKind::Blocked, Some(beta), Some("T-3")).await;
    let machine =
        f.s.append_event(EventKind::NoSpawn.new_event(None, None, None, "low"))
            .await
            .unwrap();
    let reload = f.add(EventKind::Reload, None, None).await;
    // another project is nobody's business here
    f.s.append_event(EventKind::Reload.new_event(Some("side-app"), None, None, "x"))
        .await
        .unwrap();

    let ids = async |manager: ManagerFilter, with_global: bool| {
        let filter = EventFilter {
            project: Some("demo".into()),
            manager,
            with_global,
            ..Default::default()
        };
        let rows = f.after(start, filter).await;
        rows.iter().map(|e| e.id).collect::<Vec<_>>()
    };
    assert_eq!(
        ids(ManagerFilter::Default, true).await,
        [on_default, machine, reload]
    );
    assert_eq!(
        ids(ManagerFilter::Default, false).await,
        [on_default, reload]
    );
    for with_global in [true, false] {
        let named = ManagerFilter::Named("alpha".into());
        assert_eq!(ids(named, with_global).await, [on_alpha]);
        assert_eq!(
            ids(ManagerFilter::Shared, with_global).await,
            [machine, reload]
        );
    }
    assert_eq!(
        ids(ManagerFilter::Any, true).await,
        [on_default, on_alpha, on_beta, machine, reload]
    );
    assert_eq!(
        ids(ManagerFilter::Any, false).await,
        [on_default, on_alpha, on_beta, reload]
    );
}

/// The notice of a lost host names the projects with open runs there: it is for each of their
/// managers.
#[tokio::test]
async fn host_notices_are_for_every_manager() {
    let f = fx().await;
    let run = f.work("T-1", ALPHA).await;
    assert!(f.s.place_run(run, Some("vm")).await.unwrap());
    let start = f.last().await;
    let notice = EventKind::NeedsOwner.new_event(None, None, Some("vm"), "host_down: x");
    let id = f.s.append_event(notice).await.unwrap();
    let ids = async |project: &str, manager: ManagerFilter, with_global: bool| {
        let filter = EventFilter {
            project: Some(project.into()),
            manager,
            with_global,
            ..Default::default()
        };
        let rows = f.after(start, filter).await;
        rows.iter().map(|e| e.id).collect::<Vec<_>>()
    };
    assert_eq!(ids("demo", ManagerFilter::Shared, false).await, [id]);
    assert_eq!(ids("demo", ManagerFilter::Default, true).await, [id]);
    assert!(ids("demo", ManagerFilter::Default, false).await.is_empty());
    for m in [ManagerFilter::Shared, ManagerFilter::Default] {
        assert!(ids("side-app", m, true).await.is_empty());
    }

    let every_project = EventFilter {
        manager: ManagerFilter::Shared,
        ..Default::default()
    };
    let e = f.s.events_after(0, every_project, 100).await.unwrap_err();
    assert_eq!(e.to_string(), "shared events are read per project");
}

#[tokio::test]
async fn hand_over_moves_work_and_review() {
    let f = fx().await;
    let work = f.work("T-1", ALPHA).await;
    let review = f.insert("T-1", RunKind::Review, Some(work)).await;
    let other = f.work("T-2", ALPHA).await;
    let before = f.add(EventKind::Blocked, Some(work), Some("T-1")).await;
    let hand = async |to: Option<&str>, ticket: &str| {
        let reply = f.s.hand_over("demo", ticket, to).await.unwrap();
        reply.map(|r| r.moved)
    };

    assert_eq!(hand(Some("beta"), "T-1").await, Some(2));
    for id in [work, review] {
        assert_eq!(f.manager(id).await.as_deref(), Some("beta"));
    }
    assert_eq!(f.manager(other).await.as_deref(), ALPHA);
    let last = f.last().await;
    assert_eq!(last, before + 1);
    let e = f.event(last).await;
    assert_eq!(
        (e.kind.as_str(), e.manager.as_deref()),
        ("HANDOVER", Some("beta"))
    );
    assert_eq!(f.event(before).await.manager.as_deref(), ALPHA);
    let lane = lane_consumer("demo", "beta");
    assert!(f.s.list_consumers().await.unwrap().contains(&lane));

    // nothing to move: they already belong to beta
    assert_eq!(hand(Some("beta"), "T-1").await, Some(0));
    assert_eq!(f.last().await, last);

    // back to the default manager
    assert_eq!(hand(None, "T-1").await, Some(2));
    assert_eq!(f.manager(work).await, None);
    assert_eq!(f.event(f.last().await).await.manager, None);

    f.close(other).await;
    let last = f.last().await;
    assert_eq!(hand(Some("gamma"), "T-2").await, None);
    assert_eq!(f.last().await, last);
    assert_eq!(f.manager(other).await.as_deref(), ALPHA);
    let lane = lane_consumer("demo", "gamma");
    assert!(!f.s.list_consumers().await.unwrap().contains(&lane));
}

#[tokio::test]
async fn advance_cursor_never_goes_back() {
    let f = fx().await;
    f.s.advance_cursor("c", 20).await.unwrap();
    f.s.advance_cursor("c", 10).await.unwrap();
    assert_eq!(f.s.cursor("c").await.unwrap(), 20);
    f.s.advance_cursor("c", 21).await.unwrap();
    assert_eq!(f.s.cursor("c").await.unwrap(), 21);
    assert_eq!(
        f.s.list_consumers_seen().await.unwrap(),
        [("c".into(), Some(1_800_000_000))]
    );
}

#[tokio::test]
async fn first_name_creates_the_lane_row() {
    let f = fx().await;
    let run = f.work("T-1", None).await;
    assert!(f.s.list_consumers().await.unwrap().is_empty());
    let lane = lane_consumer("demo", "alpha");
    f.s.set_run_manager(run, ALPHA).await.unwrap();
    assert_eq!(
        f.s.list_consumers_seen().await.unwrap(),
        [(lane.clone(), None)]
    );
    assert_eq!(f.s.cursor(&lane).await.unwrap(), 0);
    f.s.set_cursor(&lane, 7).await.unwrap();
    f.s.set_run_manager(run, ALPHA).await.unwrap();
    assert_eq!(f.s.cursor(&lane).await.unwrap(), 7);
    assert!(f.s.set_run_manager(999, Some("beta")).await.is_err());
    assert_eq!(f.s.list_consumers().await.unwrap(), [lane]);
}

/// Output without a named manager stays as v0.6.0 wrote it.
#[tokio::test]
async fn no_manager_no_key() {
    let f = fx().await;
    let run = f.work("T-1", None).await;
    let view = async || fleet_orchestrator::daemon::run_view(f.s.get_run(run).await.unwrap(), None);
    let mut event = f.event(f.last().await).await;
    let mut item: ReviewItemView = serde_json::from_value(serde_json::json!({
        "id": 1, "project": "demo", "ticket": "T-1", "kind": "pr", "url": "", "title": "",
        "note": "", "state": "pending", "review_note": "", "reason": "", "created_at": 1,
        "updated_at": 1,
    }))
    .unwrap();
    let mut row: ManagerRow = serde_json::from_value(serde_json::json!({
        "project": "demo", "state": "up", "last_seen_s": 1, "open": 0, "queued": 0,
    }))
    .unwrap();
    let json = |v: serde_json::Result<serde_json::Value>| v.unwrap();
    for v in [
        json(serde_json::to_value(view().await)),
        json(serde_json::to_value(&event)),
        json(serde_json::to_value(&item)),
        json(serde_json::to_value(&row)),
    ] {
        let v = v.as_object().unwrap();
        assert!(
            !v.contains_key("manager") && !v.contains_key("name"),
            "{v:?}"
        );
    }
    f.s.set_run_manager(run, ALPHA).await.unwrap();
    event.manager = Some("alpha".into());
    item.manager = Some("alpha".into());
    row.name = Some("alpha".into());
    for (v, key) in [
        (json(serde_json::to_value(view().await)), "manager"),
        (json(serde_json::to_value(&event)), "manager"),
        (json(serde_json::to_value(&item)), "manager"),
        (json(serde_json::to_value(&row)), "name"),
    ] {
        assert_eq!(v[key], "alpha");
    }
}

#[test]
fn subscribe_without_lanes_is_an_old_client() {
    let old = r#"{"consumer":"manager:demo","project":"demo","judgment_only":true,"tail":null}"#;
    let p: SubscribeParams = serde_json::from_str(old).unwrap();
    assert!(!p.lanes);
}

/// A v9 file as a v0.6.0 manager leaves it: it followed as `manager`, up to event 5 of five.
/// `side-app` has a run or event but never had its own consumer.
async fn v9_followed_unnamed(p: &Path, unnamed: bool) {
    let c = raw(p).await;
    for stmt in include_str!("fixtures/v9.sql").split(";\n") {
        if !stmt.trim().is_empty() {
            c.execute(stmt.trim(), ()).await.unwrap();
        }
    }
    for (id, project) in [(4, "side-app"), (5, "side-app")] {
        let sql = format!(
            "INSERT INTO events(id, ts, project, run_id, ticket, kind, judgment, payload) \
             VALUES ({id}, 1, '{project}', NULL, 'T-9', 'BLOCKED', 1, 'old')"
        );
        c.execute(&sql, ()).await.unwrap();
    }
    if unnamed {
        c.execute(
            "INSERT INTO consumers(name, cursor, seen_at) VALUES ('manager', 5, 3)",
            (),
        )
        .await
        .unwrap();
    }
}

/// Ids the `--project` follower of `project` gets now.
async fn follow_project(hub: &Arc<Hub>, project: &str) -> Vec<EventId> {
    let (mut rx, _acks) = hub.subscribe(SubscribeParams {
        consumer: Some(base_consumer(project)),
        project: Some(project.into()),
        judgment_only: true,
        tail: None,
        lanes: true,
        manager: None,
    });
    let mut ids = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
        ids.push(m["params"]["id"].as_i64().unwrap());
    }
    ids
}

#[tokio::test]
async fn project_follower_starts_where_the_unnamed_one_was() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    v9_followed_unnamed(&p, true).await;
    let s = Arc::new(TursoStore::open(&p, clock()).await.unwrap());
    let hub = Hub::new(s.clone(), clock());
    // an existing row is kept, a missing one takes the cursor of `manager`
    assert_eq!(s.cursor("manager:demo").await.unwrap(), 2);
    assert_eq!(s.cursor("manager:side-app").await.unwrap(), 5);
    assert_eq!(s.cursor("manager").await.unwrap(), 5);
    assert_eq!(follow_project(&hub, "side-app").await, [] as [EventId; 0]);
    let next = hub
        .emit(EventKind::Blocked.new_event(Some("side-app"), None, Some("T-9"), "new"))
        .await
        .unwrap();
    assert_eq!(follow_project(&hub, "side-app").await, [next]);
    // a project first seen after the migration starts at the beginning
    let first = hub
        .emit(EventKind::Blocked.new_event(Some("work-app"), None, Some("T-1"), "new"))
        .await
        .unwrap();
    assert_eq!(s.cursor("manager:work-app").await.unwrap(), 0);
    // so it also gets the old event that names no project
    assert_eq!(follow_project(&hub, "work-app").await, [3, first]);
}

#[tokio::test]
async fn no_unnamed_consumer_adds_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    v9_followed_unnamed(&p, false).await;
    let s = TursoStore::open(&p, clock()).await.unwrap();
    assert_eq!(s.list_consumers().await.unwrap(), ["dash", "manager:demo"]);
}

/// RELOAD goes to the rows a follower used: a v0.6.0 one keeps it, a seeded one gets it from
/// the first time it is followed.
#[tokio::test]
async fn reload_skips_a_seeded_row_until_it_is_followed() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    v9_followed_unnamed(&p, true).await;
    let s = Arc::new(TursoStore::open(&p, clock()).await.unwrap());
    let hub = Hub::new(s.clone(), clock());
    hub.check_reload("0.6.0").await.unwrap();
    // `demo` followed in v0.6.0, `side-app` never did
    assert_eq!(hub.check_reload("0.6.1").await.unwrap(), 1);
    follow_project(&hub, "side-app").await;
    assert_eq!(hub.check_reload("0.6.2").await.unwrap(), 2);
}
