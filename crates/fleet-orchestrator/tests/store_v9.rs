//! Schema v9: placed runs, the host registry and the link outbox.

use fleet_orchestrator::events::EventKind;
use fleet_orchestrator::store::NewEvent;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SetParams;
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    ApplyResult, HostRow, LinkLaunch, NewLaunch, NewRun, OutboxEntry, PlacedRow, RunId, SpoolOp,
    Store, Verdict,
};

const V8: [&str; 8] = [
    include_str!("../src/store/schema.sql"),
    include_str!("../src/store/schema_v2.sql"),
    include_str!("../src/store/schema_v3.sql"),
    include_str!("../src/store/schema_v4.sql"),
    include_str!("../src/store/schema_v5.sql"),
    include_str!("../src/store/schema_v6.sql"),
    include_str!("../src/store/schema_v7.sql"),
    include_str!("../src/store/schema_v8.sql"),
];

fn clock() -> Arc<FakeClock> {
    Arc::new(FakeClock::new(
        jiff::Timestamp::from_second(1_800_000_000).unwrap(),
    ))
}

async fn raw(p: &Path, sql: &[&str]) {
    let db = ::turso::Builder::new_local(&p.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    for file in sql {
        for stmt in file.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
            c.execute(stmt, ()).await.unwrap();
        }
    }
}

/// Every row of `sql`, each column printed.
async fn dump(p: &Path, sql: &str) -> Vec<String> {
    let db = ::turso::Builder::new_local(&p.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    let mut rows = c.query(sql, ()).await.unwrap();
    let mut out = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        let cols: Vec<String> = (0..r.column_count())
            .map(|i| format!("{:?}", r.get_value(i).unwrap()))
            .collect();
        out.push(cols.join("|"));
    }
    out
}

async fn user_version(p: &Path) -> Vec<String> {
    dump(p, "PRAGMA user_version").await
}

const V8_ROWS: &str = "
INSERT INTO projects(name, root, adopted_at) VALUES ('demo', '/tmp/demo', 1);
INSERT INTO runs(id, project, ticket, kind, attempt, state, exec, run_dir, priority, enqueued_at, created_at, updated_at)
  VALUES (1, 'demo', 'T-1', 'work', 1, 'queued', 'local', '/tmp/r1', 0, 1, 1, 1);
INSERT INTO runs(id, project, ticket, kind, attempt, state, exec, run_dir, priority, created_at, updated_at)
  VALUES (2, 'demo', 'T-2', 'work', 1, 'running', 'local', '/tmp/r2', 0, 1, 1);
INSERT INTO launches(id, run_id, n, started_at, messages) VALUES ('l2', 2, 1, 1, 0);
INSERT INTO review_items(id, project, run_id, ticket, kind, url, title, note, state, reason, created_at, updated_at)
  VALUES (1, 'demo', 2, 'T-2', 'pr', 'https://example.com/1', 't', 'n', 'pending', 'r', 1, 1);
INSERT INTO spool_applied(uuid, applied_at, result) VALUES ('u1', 1, 'applied')";

const SNAPSHOTS: [&str; 5] = [
    "SELECT id, project, ticket, kind, attempt, state, exec, run_dir, priority, enqueued_at, created_at, updated_at FROM runs ORDER BY id",
    "SELECT id, run_id, n, window_id, block_id, started_at, ended_at, verdict, messages, tokens_in, tokens_out, tokens_cache_read, tokens_cache_write, account, runtime, model, nudges, nudged_at, nudge_sig, oc_base, plugin_seen_at, round, claude_home, session_id, cause FROM launches ORDER BY id",
    "SELECT * FROM review_items ORDER BY id",
    "SELECT * FROM spool_applied ORDER BY uuid",
    "SELECT * FROM projects ORDER BY name",
];

async fn snapshot(p: &Path) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for q in SNAPSHOTS {
        let rows = dump(p, q).await;
        assert!(!rows.is_empty(), "{q}");
        out.push(rows);
    }
    out
}

async fn make_v8(dir: &Path) -> PathBuf {
    let p = dir.join("fleet.db");
    raw(&p, &V8).await;
    raw(&p, &[V8_ROWS, "PRAGMA user_version = 8"]).await;
    p
}

#[tokio::test]
async fn v8_db_upgrades_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let p = make_v8(dir.path()).await;
    let before = snapshot(&p).await;
    let s = TursoStore::open(&p, clock()).await.unwrap();
    for (id, state) in [(1, RunState::Queued), (2, RunState::Running)] {
        let r = s.get_run(id).await.unwrap();
        assert_eq!((r.state, r.host), (state, None));
    }
    assert_eq!(s.latest_launch(2).await.unwrap().unwrap().id, "l2");
    assert!(s.list_hosts().await.unwrap().is_empty());
    drop(s);
    assert_eq!(user_version(&p).await, ["Integer(10)"]);
    assert_eq!(snapshot(&p).await, before);
    let bak = dir.path().join("fleet.db.v8.bak");
    assert_eq!(user_version(&bak).await, ["Integer(8)"]);
    assert_eq!(snapshot(&bak).await, before);
}

#[tokio::test]
async fn v9_failure_leaves_v8() {
    let dir = tempfile::tempdir().unwrap();
    let p = make_v8(dir.path()).await;
    raw(&p, &["CREATE TABLE link_outbox (x INTEGER)"]).await;
    let before = snapshot(&p).await;
    assert!(TursoStore::open(&p, clock()).await.is_err());
    assert_eq!(user_version(&p).await, ["Integer(8)"]);
    assert_eq!(snapshot(&p).await, before);
    // Nothing of v9 stayed behind, so the upgrade succeeds once the obstacle is gone.
    raw(&p, &["DROP TABLE link_outbox"]).await;
    let s = TursoStore::open(&p, clock()).await.unwrap();
    drop(s);
    assert_eq!(user_version(&p).await, ["Integer(10)"]);
    assert_eq!(snapshot(&p).await, before);
}

#[tokio::test]
async fn v9_reopen_is_a_noop() {
    let dir = tempfile::tempdir().unwrap();
    let p = make_v8(dir.path()).await;
    drop(TursoStore::open(&p, clock()).await.unwrap());
    let bak = dir.path().join("fleet.db.v8.bak");
    std::fs::remove_file(&bak).unwrap();
    drop(TursoStore::open(&p, clock()).await.unwrap());
    let baks: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".bak"))
        .collect();
    assert!(baks.is_empty(), "{baks:?}");
}

struct Fx {
    s: TursoStore,
    clock: Arc<FakeClock>,
    _dir: tempfile::TempDir,
}

async fn fx() -> Fx {
    let dir = tempfile::tempdir().unwrap();
    let clock = clock();
    let s = TursoStore::open(&dir.path().join("fleet.db"), clock.clone())
        .await
        .unwrap();
    s.upsert_project(&Project {
        name: "demo".into(),
        root: PathBuf::from("/tmp/demo"),
    })
    .await
    .unwrap();
    Fx {
        s,
        clock,
        _dir: dir,
    }
}

async fn run(s: &TursoStore, ticket: &str) -> RunId {
    s.insert_run(NewRun {
        requires: Vec::new(),
        project: "demo".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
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

async fn launch(s: &TursoStore, run: RunId, id: &str) {
    s.insert_launch(NewLaunch {
        id: id.into(),
        run_id: run,
        ..Default::default()
    })
    .await
    .unwrap();
}

/// A run in `running` with live launch `l1`.
async fn running(s: &TursoStore) -> RunId {
    let id = run(s, "T-1").await;
    assert!(s.claim_queued(id).await.unwrap());
    launch(s, id, "l1").await;
    s.transition(id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    id
}

fn entry(uuid: &str, body: &str) -> OutboxEntry {
    OutboxEntry {
        uuid: uuid.into(),
        kind: "signal".into(),
        launch_id: "l1".into(),
        body: body.into(),
        created_at: 5,
    }
}

fn set_blocked(launch: &str) -> SpoolOp {
    SpoolOp::Set(SetParams {
        launch_id: launch.into(),
        run_dir: "/tmp/run".into(),
        state: WorkerState::Blocked,
        note: Some("waiting".into()),
        verdict: None,
        entry: "e".into(),
    })
}

async fn uuids(s: &TursoStore) -> Vec<String> {
    s.link_outbox_head(100, usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.uuid)
        .collect()
}

async fn applied_rows(f: &Fx) -> i64 {
    let c = f.s.raw_connection().unwrap();
    let mut rows = c
        .query("SELECT COUNT(*) FROM spool_applied", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
}

#[tokio::test]
async fn apply_spool_linked_is_atomic() {
    let f = fx().await;
    let s = &f.s;
    let id = running(s).await;
    let ts = f.clock.now().as_millisecond();
    let out = [entry("o1", "a"), entry("o2", "b")];

    s.fail_next_linked_before_commit();
    let op = set_blocked("l1");
    assert!(
        s.apply_spool_linked("u1".into(), &op, ts, &out)
            .await
            .is_err()
    );
    assert_eq!(s.get_run(id).await.unwrap().state, RunState::Running);
    assert_eq!(applied_rows(&f).await, 0);
    assert!(uuids(s).await.is_empty());

    let r = s.apply_spool_linked("u1".into(), &op, ts, &out).await;
    assert_eq!(r.unwrap(), ApplyResult::Applied);
    assert_eq!(s.get_run(id).await.unwrap().state, RunState::Blocked);
    assert_eq!(applied_rows(&f).await, 1);
    assert_eq!(uuids(s).await, ["o1", "o2"]);

    let r = s
        .apply_spool_linked("u1".into(), &op, ts, &[entry("o3", "c")])
        .await;
    assert_eq!(r.unwrap(), ApplyResult::AlreadyApplied);
    assert_eq!(uuids(s).await, ["o1", "o2"]);

    let r = s
        .apply_spool_linked("u2".into(), &set_blocked("nope"), ts, &[entry("o4", "d")])
        .await;
    assert!(matches!(r.unwrap(), ApplyResult::Refused(_)));
    assert_eq!(uuids(s).await, ["o1", "o2"]);
    assert_eq!(applied_rows(&f).await, 2);
}

#[tokio::test]
async fn apply_spool_linked_refuses_a_uuid_collision() {
    let f = fx().await;
    let s = &f.s;
    let id = running(s).await;
    let ts = f.clock.now().as_millisecond();
    let out = [entry("o1", "report"), entry("o1", "signal")];
    let r = s
        .apply_spool_linked("u1".into(), &set_blocked("l1"), ts, &out)
        .await;
    assert!(r.is_err(), "{r:?}");
    assert_eq!(s.get_run(id).await.unwrap().state, RunState::Running);
    assert_eq!(applied_rows(&f).await, 0);
    assert!(uuids(s).await.is_empty());
}

#[tokio::test]
async fn outbox_is_fifo_and_bounded() {
    let f = fx().await;
    let s = &f.s;
    let all: Vec<String> = (0..40).map(|i| format!("u{:02}", 39 - i)).collect();
    for u in &all {
        assert!(s.link_outbox_push(&entry(u, "x")).await.unwrap());
    }
    assert!(!s.link_outbox_push(&entry(&all[0], "y")).await.unwrap());
    let head = s.link_outbox_head(32, 512 * 1024).await.unwrap();
    assert_eq!(head.len(), 32);
    assert_eq!(head[0], entry(&all[0], "x"));
    let got: Vec<&str> = head.iter().map(|e| e.uuid.as_str()).collect();
    assert_eq!(
        got,
        all[..32].iter().map(String::as_str).collect::<Vec<_>>()
    );

    let acked: Vec<String> = head.into_iter().map(|e| e.uuid).collect();
    s.link_outbox_ack(&acked).await.unwrap();
    assert_eq!(uuids(s).await, all[32..]);

    s.link_outbox_ack(&all[32..]).await.unwrap();
    let big = "x".repeat(100);
    for u in ["big", "next"] {
        s.link_outbox_push(&entry(u, &big)).await.unwrap();
    }
    let head = s.link_outbox_head(32, 10).await.unwrap();
    assert_eq!(head.len(), 1);
    assert_eq!(head[0].uuid, "big");
    assert_eq!(s.link_outbox_head(32, 200).await.unwrap().len(), 2);
    assert_eq!(s.link_outbox_head(32, 199).await.unwrap().len(), 1);
    assert!(s.link_outbox_head(0, 200).await.unwrap().is_empty());
}

#[tokio::test]
async fn place_run_refuses_spawning_without_a_launch() {
    let f = fx().await;
    let s = &f.s;
    let id = run(s, "T-1").await;
    assert!(s.claim_queued(id).await.unwrap());
    assert!(!s.place_run(id, Some("vm")).await.unwrap());
    assert_eq!(s.get_run(id).await.unwrap().host, None);
}

#[tokio::test]
async fn place_run_refuses_spawning_after_an_ended_launch() {
    let f = fx().await;
    let s = &f.s;
    let id = run(s, "T-1").await;
    assert!(s.claim_queued(id).await.unwrap());
    launch(s, id, "l1").await;
    s.end_launch("l1", Verdict::Stopped, None).await.unwrap();
    assert_eq!(s.get_run(id).await.unwrap().state, RunState::Spawning);
    assert!(!s.place_run(id, Some("vm")).await.unwrap());
    assert_eq!(s.get_run(id).await.unwrap().host, None);
}

#[tokio::test]
async fn place_run_accepts_a_queued_run_with_a_live_launch() {
    let f = fx().await;
    let s = &f.s;
    let id = run(s, "T-1").await;
    launch(s, id, "l1").await;
    assert_eq!(s.get_run(id).await.unwrap().state, RunState::Queued);
    assert!(s.place_run(id, Some("vm")).await.unwrap());
}

#[tokio::test]
async fn place_run_refuses_live_launch() {
    let f = fx().await;
    let s = &f.s;
    let queued = run(s, "T-2").await;
    assert!(s.place_run(queued, Some("vm")).await.unwrap());
    assert_eq!(s.get_run(queued).await.unwrap().host.as_deref(), Some("vm"));
    let view = fleet_orchestrator::daemon::run_view(s.get_run(queued).await.unwrap(), None);
    assert_eq!(view.placed_on.as_deref(), Some("vm"));
    assert!(s.place_run(queued, None).await.unwrap());
    assert_eq!(s.get_run(queued).await.unwrap().host, None);

    let id = running(s).await;
    assert!(!s.place_run(id, Some("vm")).await.unwrap());
    assert_eq!(s.get_run(id).await.unwrap().host, None);
    s.end_launch("l1", Verdict::Stopped, None).await.unwrap();
    assert!(s.place_run(id, Some("vm")).await.unwrap());
    assert_eq!(s.get_run(id).await.unwrap().host.as_deref(), Some("vm"));
    assert!(s.place_run(999, Some("vm")).await.is_err());
}

fn host(name: &str, state: &str) -> HostRow {
    HostRow {
        name: name.into(),
        state: state.into(),
        detail: Some("d".into()),
        version: Some("0.6.0".into()),
        link_major: Some(1),
        link_minor: Some(0),
        last_beat: Some(10),
        op_state: Some("unlocked".into()),
        beat: Some("{}".into()),
        drain: false,
        down_since: (state == "down").then_some(20),
        strand_notified_at: None,
        updated_at: 30,
    }
}

fn alert() -> NewEvent {
    EventKind::NeedsOwner.new_event(None, None, Some("vm"), "host_stranded: host vm")
}

#[tokio::test]
async fn claim_strand_alert_once() {
    let f = fx().await;
    let s = &f.s;
    assert!(!s.claim_strand_alert("vm", 1, alert()).await.unwrap());
    s.upsert_host(&host("vm", "up")).await.unwrap();
    assert!(!s.claim_strand_alert("vm", 1, alert()).await.unwrap());
    s.upsert_host(&host("vm", "down")).await.unwrap();
    assert!(s.claim_strand_alert("vm", 100, alert()).await.unwrap());
    assert!(!s.claim_strand_alert("vm", 101, alert()).await.unwrap());
    // Still the same down period.
    s.upsert_host(&host("vm", "down")).await.unwrap();
    assert!(!s.claim_strand_alert("vm", 102, alert()).await.unwrap());
    assert_eq!(
        s.list_hosts().await.unwrap()[0].strand_notified_at,
        Some(100)
    );
    s.upsert_host(&host("vm", "up")).await.unwrap();
    s.upsert_host(&host("vm", "down")).await.unwrap();
    assert!(s.claim_strand_alert("vm", 200, alert()).await.unwrap());
    // one event per claim that held, none for the refused ones
    let events = s.events_after(0, Default::default(), 100).await.unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
}

#[tokio::test]
async fn strand_alert_rearms_after_locked_only() {
    let f = fx().await;
    let s = &f.s;
    s.upsert_host(&host("vm", "down")).await.unwrap();
    assert!(s.claim_strand_alert("vm", 100, alert()).await.unwrap());
    // A locked host answered, so the next down is a new period.
    s.upsert_host(&host("vm", "locked")).await.unwrap();
    s.upsert_host(&host("vm", "down")).await.unwrap();
    assert!(s.claim_strand_alert("vm", 200, alert()).await.unwrap());
    for state in ["stale", "skewed"] {
        s.upsert_host(&host("vm", state)).await.unwrap();
        s.upsert_host(&host("vm", "down")).await.unwrap();
        assert!(
            !s.claim_strand_alert("vm", 300, alert()).await.unwrap(),
            "{state}"
        );
    }
}

#[tokio::test]
async fn hosts_roundtrip_and_drain_survives_upsert() {
    let f = fx().await;
    let s = &f.s;
    s.set_host_drain("zed", true).await.unwrap();
    s.upsert_host(&host("vm", "up")).await.unwrap();
    s.set_host_drain("vm", true).await.unwrap();
    s.upsert_host(&host("vm", "down")).await.unwrap();
    let hosts = s.list_hosts().await.unwrap();
    assert_eq!(hosts.len(), 2);
    assert_eq!(
        hosts[0],
        HostRow {
            drain: true,
            ..host("vm", "down")
        }
    );
    assert_eq!((hosts[1].name.as_str(), hosts[1].drain), ("zed", true));
    assert_eq!(hosts[1].state, "never");
    s.set_host_drain("vm", false).await.unwrap();
    assert!(!s.list_hosts().await.unwrap()[0].drain);
}

#[tokio::test]
async fn placed_and_link_launches_roundtrip() {
    let f = fx().await;
    let s = &f.s;
    let id = run(s, "T-1").await;
    assert_eq!(s.placed(id).await.unwrap(), None);
    let mut p = PlacedRow {
        run_id: id,
        host: "vm".into(),
        repo: Some("example/side-app".into()),
        branch: Some("b".into()),
        head_sha: Some("abc".into()),
        host_cwd: Some("/w".into()),
        rex_session: Some("s".into()),
        label: Some("l".into()),
        program_status: Some("running".into()),
        updated_at: 7,
    };
    s.upsert_placed(&p).await.unwrap();
    assert_eq!(s.placed(id).await.unwrap(), Some(p.clone()));
    p.head_sha = None;
    s.upsert_placed(&p).await.unwrap();
    assert_eq!(s.placed(id).await.unwrap(), Some(p));

    assert_eq!(s.link_launch("a").await.unwrap(), None);
    let mut l = LinkLaunch {
        launch_id: "a".into(),
        local_run: id,
        hub_run: 77,
        hub_n: 1,
        spawned: None,
        stopped_at: None,
    };
    s.insert_link_launch(&l).await.unwrap();
    // Writing the same launch again records what happened to it.
    l.spawned = Some("{}".into());
    l.stopped_at = Some(9);
    s.insert_link_launch(&l).await.unwrap();
    let second = LinkLaunch {
        launch_id: "b".into(),
        hub_n: 2,
        spawned: None,
        stopped_at: None,
        ..l.clone()
    };
    s.insert_link_launch(&second).await.unwrap();
    assert_eq!(s.link_launch("a").await.unwrap(), Some(l.clone()));
    assert_eq!(s.link_launches().await.unwrap(), [l, second]);
    let c = s.raw_connection().unwrap();
    let mut rows = c
        .query("SELECT local_run, hub_run FROM link_runs", ())
        .await
        .unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (r.get::<i64>(0).unwrap(), r.get::<i64>(1).unwrap()),
        (id, 77)
    );
    assert!(rows.next().await.unwrap().is_none());
}

fn link(launch: &str, hub_run: RunId, hub_n: u32) -> LinkLaunch {
    LinkLaunch {
        launch_id: launch.into(),
        local_run: 1,
        hub_run,
        hub_n,
        spawned: None,
        stopped_at: None,
    }
}

async fn link_runs(s: &TursoStore) -> Vec<(i64, i64)> {
    let c = s.raw_connection().unwrap();
    let mut rows = c
        .query("SELECT local_run, hub_run FROM link_runs", ())
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        out.push((r.get::<i64>(0).unwrap(), r.get::<i64>(1).unwrap()));
    }
    out
}

#[tokio::test]
async fn rewriting_an_old_launch_keeps_the_run_pair() {
    let f = fx().await;
    let s = &f.s;
    let mut a = link("a", 77, 1);
    s.insert_link_launch(&a).await.unwrap();
    s.insert_link_launch(&link("b", 78, 1)).await.unwrap();
    a.stopped_at = Some(9);
    s.insert_link_launch(&a).await.unwrap();
    assert_eq!(s.link_launch("a").await.unwrap(), Some(a));
    assert_eq!(link_runs(s).await, [(1, 78)]);
}

#[tokio::test]
async fn rewriting_a_launch_keeps_what_was_recorded() {
    let f = fx().await;
    let s = &f.s;
    let full = LinkLaunch {
        spawned: Some("{}".into()),
        stopped_at: Some(9),
        ..link("a", 77, 1)
    };
    s.insert_link_launch(&full).await.unwrap();
    // None says nothing, and a launch never moves to another run.
    let again = LinkLaunch {
        local_run: 2,
        ..link("a", 78, 2)
    };
    s.insert_link_launch(&again).await.unwrap();
    assert_eq!(s.link_launch("a").await.unwrap(), Some(full));
    assert_eq!(link_runs(s).await, [(1, 77)]);
}
