//! The shared pieces for runs placed on worker hosts: the host of a launch, `prefer` and the
//! fake link.

mod fake_store;
mod queue_fx;
mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{Config, ExecLevel, HostRole};
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::wire::{Beat, HostCall, HostReply, OpState};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::placement::{HostState, WorkerHost};
use fleet_orchestrator::queue::{RecentSpawns, pass_placed};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, RunId, Store, Verdict};
use queue_fx::*;
use support::fake_link::FakeLink;
use support::mem_store::MemStore;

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

fn worker(name: &str) -> WorkerHost {
    let mut cfg = vm_cfg(Some(2));
    cfg.name = name.into();
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["side-*".into()];
    let mut s = sample(64.0, 0.0);
    s.ncpu = 16;
    WorkerHost {
        cfg,
        state: HostState::Up,
        draining: false,
        beat: Some(Beat {
            sample: s,
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

fn listing(hosts: &'static [&'static str]) -> impl Fn(&str) -> Config + Sync {
    cfg_with(move |c| {
        c.requires.hosts = Some(hosts.iter().map(|h| h.to_string()).collect());
        c.machine.name = Some("mac".into());
    })
}

async fn pass(store: &MemStore, hosts: &'static [&'static str], workers: &[WorkerHost]) {
    pass_placed(
        &store.s,
        &FakeSampler(roomy()),
        &listing(hosts),
        &clock(),
        &FakeSpawner::default(),
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        workers,
    )
    .await
    .unwrap();
}

async fn queued(store: &MemStore, ticket: &str) -> RunId {
    store
        .add("side-app", ticket, RunState::Queued, ExecLevel::Local, 0, 0)
        .await
}

/// A launch on `host` that opened a tab.
async fn opened(s: &TursoStore, run: RunId, id: &str, host: Option<&str>) {
    s.insert_launch(NewLaunch {
        id: id.into(),
        run_id: run,
        host: host.map(str::to_owned),
        ..Default::default()
    })
    .await
    .unwrap();
    s.set_launch_rex(id, Some("w1"), "b1").await.unwrap();
}

async fn fail_and_requeue(s: &TursoStore, run: RunId) {
    for (to, cause) in [
        (RunState::Running, Cause::SpawnOk),
        (RunState::Failed, Cause::Daemon),
    ] {
        s.transition(run, to, cause, None).await.unwrap();
    }
    assert!(s.requeue_with_params(run, "{}", 0).await.unwrap());
}

/// A run that ran on `host` and is queued again.
async fn ran_on(store: &MemStore, ticket: &str, host: Option<&str>) -> RunId {
    let id = queued(store, ticket).await;
    assert!(store.s.place_run(id, host).await.unwrap());
    assert!(store.s.claim_queued(id).await.unwrap());
    opened(&store.s, id, &format!("l-{ticket}"), host).await;
    fail_and_requeue(&store.s, id).await;
    id
}

#[tokio::test]
async fn v9_adds_launch_host() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("fleet.db");
    {
        let db = ::turso::Builder::new_local(&p.to_string_lossy())
            .build()
            .await
            .unwrap();
        let c = db.connect().unwrap();
        let rows = "INSERT INTO projects(name, root, adopted_at) VALUES ('demo', '/tmp/demo', 1);\n\
            INSERT INTO runs(id, project, ticket, kind, attempt, state, exec, run_dir, priority, created_at, updated_at) \
            VALUES (2, 'demo', 'T-2', 'work', 1, 'running', 'local', '/tmp/r2', 0, 1, 1);\n\
            INSERT INTO launches(id, run_id, n, started_at, messages) VALUES ('old', 2, 1, 1, 0);\n\
            PRAGMA user_version = 8";
        for file in V8.iter().copied().chain([rows]) {
            for stmt in file.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
                c.execute(stmt, ()).await.unwrap();
            }
        }
    }
    let s = TursoStore::open(&p, Arc::new(clock())).await.unwrap();
    let old = s.latest_launch(2).await.unwrap().unwrap();
    assert_eq!((old.host.as_deref(), old.on_hub()), (None, true));
    let new = s
        .insert_launch(NewLaunch {
            id: "new".into(),
            run_id: 2,
            host: Some("vm".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(new.host.as_deref(), Some("vm"));
    let all = s.list_launches(2).await.unwrap();
    assert_eq!(all[1], new);
    assert!(!all[1].on_hub());
    assert_eq!(s.latest_launch(2).await.unwrap().unwrap(), new);
}

#[tokio::test]
async fn set_launch_ran_keeps_unset_columns() {
    let store = MemStore::new().await;
    let id = queued(&store, "T-1").await;
    let s = &store.s;
    s.insert_launch(NewLaunch {
        id: "l1".into(),
        run_id: id,
        account: Some("a".into()),
        model: Some("m".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let ran = async || {
        let l = s.latest_launch(id).await.unwrap().unwrap();
        (l.account.unwrap(), l.model.unwrap())
    };
    s.set_launch_ran("l1", None, None).await.unwrap();
    assert_eq!(ran().await, ("a".into(), "m".into()));
    s.set_launch_ran("l1", Some("b"), None).await.unwrap();
    assert_eq!(ran().await, ("b".into(), "m".into()));
    s.set_launch_ran("l1", None, Some("n")).await.unwrap();
    assert_eq!(ran().await, ("b".into(), "n".into()));
    assert!(s.set_launch_ran("nope", None, None).await.is_err());
}

async fn with_cwd(s: &TursoStore, ticket: &str, kind: RunKind, parent: Option<RunId>) -> RunId {
    s.insert_run(NewRun {
        requires: Vec::new(),
        project: "side-app".into(),
        ticket: ticket.into(),
        kind,
        parent_run: parent,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        cwd: Some(PathBuf::from("/tmp/side-app")),
        run_dir: PathBuf::from("/tmp/run"),
        rex_session: None,
        priority: 0,
        review_sha: Some("0123456789abcdef".into()),
        rounds: None,
        oc_session: None,
    })
    .await
    .unwrap()
    .id
}

#[tokio::test]
async fn placing_a_run_clears_its_cwd() {
    let store = MemStore::new().await;
    let s = &store.s;
    let a = with_cwd(s, "T-1", RunKind::Work, None).await;
    assert!(s.place_run(a, None).await.unwrap());
    assert_eq!(
        s.get_run(a).await.unwrap().cwd.as_deref(),
        Some("/tmp/side-app")
    );
    assert!(s.place_run(a, Some("vm")).await.unwrap());
    let r = s.get_run(a).await.unwrap();
    assert_eq!((r.host.as_deref(), r.cwd), (Some("vm"), None));
}

#[tokio::test]
async fn cloned_ctx_shares_run_locks() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let s = state.display().to_string();
    let clk: Arc<FakeClock> = Arc::new(clock());
    let store = fake_store::open(&state, clk.clone() as Arc<dyn Clock>).await;
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", dir.path().join("rex")),
        ),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clk.clone(),
        paths: Paths::from_lookup(|k| match k {
            "FLEET_STATE_DIR" => Some(s.clone()),
            "FLEET_OPENCODE_BIN" => Some(format!("{s}/no-opencode")),
            _ => None,
        }),
        cfg_for: Arc::new(|_| cfg()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clk),
        trust_poll: std::time::Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    let other = ctx.clone();
    // set after the clone, as the daemon does
    assert!(ctx.link.set(FakeLink::new(vec![])).is_ok());
    assert!(ctx.link.get().is_some());
    assert!(
        other.link.get().is_some(),
        "the clone does not see the link"
    );
    let lock = other.run_locks.lock_for(1);
    let held = lock.lock().await;
    assert!(ctx.run_locks.lock_for(1).try_lock().is_err());
    drop(held);
    assert!(ctx.run_locks.lock_for(1).try_lock().is_ok());
}

#[tokio::test]
async fn prefer_follows_the_last_launch() {
    // ran on a worker, then bound to another one that never launched it
    let store = MemStore::new().await;
    let id = ran_on(&store, "T-1", Some("vm")).await;
    assert!(store.s.place_run(id, Some("vm2")).await.unwrap());
    pass(&store, &["vm2", "vm"], &[worker("vm"), worker("vm2")]).await;
    assert_eq!(store.get(id).await.host.as_deref(), Some("vm"));

    // ran on a worker, then bound to the hub without a launch
    let store = MemStore::new().await;
    let id = ran_on(&store, "T-1", Some("vm")).await;
    assert!(store.s.place_run(id, None).await.unwrap());
    pass(&store, &["local", "vm"], &[worker("vm")]).await;
    assert_eq!(store.get(id).await.host.as_deref(), Some("vm"));

    // ran on the hub, then bound to a worker without a launch
    let store = MemStore::new().await;
    let id = ran_on(&store, "T-1", None).await;
    assert!(store.s.place_run(id, Some("vm")).await.unwrap());
    pass(&store, &["vm", "local"], &[worker("vm")]).await;
    assert_eq!(store.get(id).await.host, None);
}

#[tokio::test]
async fn refused_worker_after_hub_launch_prefers_hub() {
    let store = MemStore::new().await;
    let id = ran_on(&store, "T-1", None).await;
    assert!(store.s.place_run(id, Some("vm")).await.unwrap());
    store
        .s
        .insert_launch(NewLaunch {
            id: "refused".into(),
            run_id: id,
            host: Some("vm".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .s
        .end_launch("refused", Verdict::Abandoned, None)
        .await
        .unwrap();
    pass(&store, &["vm", "local"], &[worker("vm")]).await;
    assert_eq!(store.get(id).await.host, None);
}

#[tokio::test]
async fn review_prefers_work_host() {
    for (full, want) in [(false, "vm"), (true, "vm2")] {
        let store = MemStore::new().await;
        let work = queued(&store, "T-1").await;
        assert!(store.s.place_run(work, Some("vm")).await.unwrap());
        assert!(store.s.claim_queued(work).await.unwrap());
        opened(&store.s, work, "l-work", Some("vm")).await;
        store
            .s
            .transition(work, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
        let review = with_cwd(&store.s, "T-1", RunKind::Review, Some(work)).await;
        let mut vm = worker("vm");
        if full {
            vm.live = 2;
            vm.light_live = 100;
        }
        pass(&store, &["vm2", "vm"], &[vm, worker("vm2")]).await;
        assert_eq!(
            store.get(review).await.host.as_deref(),
            Some(want),
            "{full}"
        );
    }
}

#[tokio::test]
async fn fake_link_answers_in_order_and_holds() {
    let link = FakeLink::new(vec![worker("vm")]);
    assert_eq!(link.hosts().len(), 1);
    link.answer("doctor", Ok(HostReply::Checks(vec![])));
    assert!(link.call("vm", HostCall::Doctor).await.is_ok());
    let hold = link.hold("doctor");
    let l = link.clone();
    let open = tokio::spawn(async move { l.call("vm", HostCall::Doctor).await });
    tokio::task::yield_now().await;
    assert!(!open.is_finished());
    hold.send(Ok(HostReply::Checks(vec![]))).unwrap();
    assert!(open.await.unwrap().is_ok());
    assert_eq!(link.calls().len(), 2);
    link.away("vm", "host vm down");
    assert!(link.ready("vm").await.unwrap_err().is_transient());
    assert!(link.call("vm", HostCall::Doctor).await.is_err());
    assert_eq!(link.calls().len(), 2, "nothing was sent");
}
