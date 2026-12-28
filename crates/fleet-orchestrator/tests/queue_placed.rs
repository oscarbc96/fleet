//! The queue pass with worker hosts.

mod fake_store;
mod queue_fx;
mod support;

use std::path::Path;
use std::sync::Arc;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::Clock;
use fleet_orchestrator::config::{AccountCfg, Config, ExecLevel, HostRole, MaxWorkers};
use fleet_orchestrator::link::wire::{Beat, OpState};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::placement::{HostState as WorkerState, WorkerHost};
use fleet_orchestrator::probe::SystemSample;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::queue::{
    NO_SPAWN_KEY, PassReport, RecentSpawns, Spawner, live_counts, pass_placed, pass_with,
};
use fleet_orchestrator::remote::hostcache::{HostState, NoHosts};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{NewLaunch, RunFilter, RunId, RunRow, Store};
use queue_fx::*;
use support::mem_store::MemStore;

fn vm() -> WorkerHost {
    let mut cfg = vm_cfg(Some(2));
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["side-*".into()];
    let mut s = sample(64.0, 0.0);
    s.ncpu = 16;
    WorkerHost {
        cfg,
        state: WorkerState::Up,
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

async fn placed(
    store: &MemStore,
    mac: SystemSample,
    sp: &FakeSpawner,
    cfg_for: &(dyn Fn(&str) -> Config + Sync),
    workers: &[WorkerHost],
) -> PassReport {
    pass_placed(
        &store.s,
        &FakeSampler(mac),
        cfg_for,
        &clock(),
        sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        workers,
    )
    .await
    .unwrap()
}

async fn queued(store: &MemStore, project: &str, ticket: &str) -> i64 {
    store
        .add(project, ticket, RunState::Queued, ExecLevel::Local, 0, 0)
        .await
}

struct Stopping;

#[async_trait::async_trait]
impl Spawner for Stopping {
    async fn start(&self, _: RunId) -> fleet_orchestrator::Result<()> {
        panic!("started during a stop")
    }

    fn stopping(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn nothing_is_placed_once_a_stop_has_begun() {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    pass_placed(
        &store.s,
        &FakeSampler(sample(1.0, 0.0)),
        &listing(&["vm"]),
        &clock(),
        &Stopping,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        &[vm()],
    )
    .await
    .unwrap();
    let r = store.get(id).await;
    assert_eq!((r.state, r.host), (RunState::Queued, None));
}

#[tokio::test]
async fn placed_run_starts_when_hub_is_full() {
    let store = MemStore::new().await;
    let remote = queued(&store, "side-app", "T-1").await;
    let local = queued(&store, "work-app", "T-2").await;
    let sp = FakeSpawner::default();
    let f = |p: &str| {
        if p == "side-app" {
            listing(&["vm"])(p)
        } else {
            cfg()
        }
    };
    // no memory on the hub: no local and no light slot
    placed(&store, sample(1.0, 0.0), &sp, &f, &[vm()]).await;
    assert_eq!(sp.started(), vec![remote]);
    let r = store.get(remote).await;
    assert_eq!(r.host.as_deref(), Some("vm"));
    assert_eq!(r.state, RunState::Spawning);
    let l = store.get(local).await;
    assert_eq!(l.host, None);
    assert!(l.waiting_reason.unwrap().starts_with("waiting: memory "));
}

#[tokio::test]
async fn placed_run_ignores_hub_battery() {
    let store = MemStore::new().await;
    let remote = queued(&store, "side-app", "T-1").await;
    let local = queued(&store, "work-app", "T-2").await;
    store
        .s
        .meta_set(NO_SPAWN_KEY, "battery 10% (no spawn until AC or 25%)")
        .await
        .unwrap();
    let sp = FakeSpawner::default();
    let f = |p: &str| {
        if p == "side-app" {
            listing(&["local", "vm"])(p)
        } else {
            cfg()
        }
    };
    placed(&store, roomy(), &sp, &f, &[vm()]).await;
    assert_eq!(sp.started(), vec![remote]);
    assert_eq!(
        store.get(local).await.waiting_reason.as_deref(),
        Some("battery 10% (no spawn until AC or 25%)")
    );
}

#[tokio::test]
async fn placed_since_beat_counts_within_a_pass() {
    let store = MemStore::new().await;
    let a = queued(&store, "side-app", "T-1").await;
    let b = queued(&store, "side-app", "T-2").await;
    let mut h = vm();
    h.cfg.max_runs = Some(1);
    let sp = FakeSpawner::default();
    placed(&store, sample(1.0, 0.0), &sp, &listing(&["vm"]), &[h]).await;
    assert_eq!(sp.started(), vec![a]);
    assert_eq!(
        store.get(b).await.waiting_reason.as_deref(),
        Some("waiting: vm full (1 of 1)")
    );
}

#[tokio::test]
async fn a_placed_run_holds_no_hub_slot() {
    let store = MemStore::new().await;
    queued(&store, "side-app", "T-1").await;
    let sp = FakeSpawner::default();
    placed(&store, sample(1.0, 0.0), &sp, &listing(&["vm"]), &[vm()]).await;
    let open = store
        .s
        .list_runs(RunFilter {
            open_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(live_counts(&open), (0, 0));
}

#[tokio::test]
async fn project_cap_and_requires_hold_a_placed_run() {
    let store = MemStore::new().await;
    store
        .add("side-app", "T-0", RunState::Running, ExecLevel::Local, 0, 0)
        .await;
    let id = queued(&store, "side-app", "T-1").await;
    let sp = FakeSpawner::default();
    let capped = |p: &str| {
        let mut c = listing(&["vm"])(p);
        c.requires.max_workers = Some(MaxWorkers::Count(1));
        c
    };
    placed(&store, roomy(), &sp, &capped, &[vm()]).await;
    assert_eq!(
        store.get(id).await.waiting_reason.as_deref(),
        Some("project cap 1")
    );
    let strict = |p: &str| {
        let mut c = listing(&["vm"])(p);
        c.requires.min_free_gb = Some(100.0);
        c
    };
    placed(&store, roomy(), &sp, &strict, &[vm()]).await;
    let why = store.get(id).await.waiting_reason.unwrap();
    assert!(why.starts_with("waiting: vm memory"), "{why}");
    assert!(sp.started().is_empty());
}

#[tokio::test]
async fn m2_exec_unchanged() {
    for workers in [vec![], vec![vm()]] {
        let store = MemStore::new().await;
        let id = store
            .add_remote("side-app", "T-1", RunState::Queued, "builder")
            .await;
        let sp = FakeSpawner::default();
        let f = listing(&["builder"]);
        let rep = placed(&store, roomy(), &sp, &f, &workers).await;
        assert_eq!(
            rep.waiting,
            vec![(id, "waiting: host builder is not configured".to_string())]
        );
        assert_eq!(store.get(id).await.host, None);
    }
}

/// One pass over `remote:builder` runs, with a configured build host of one run that is up.
async fn builder_pass(store: &MemStore, sp: &FakeSpawner, workers: &[WorkerHost]) -> PassReport {
    let f = listing(&["builder"]);
    pass_placed(
        &store.s,
        &FakeSampler(roomy()),
        &f,
        &clock(),
        sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &FakeHostProbe(host_up(30.0, 100.0)),
        &|n| (n == "builder").then(|| vm_cfg(Some(1))),
        workers,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn m2_exec_starts_on_the_hub() {
    for workers in [vec![], vec![vm()]] {
        let store = MemStore::new().await;
        let id = store
            .add_remote("side-app", "T-1", RunState::Queued, "builder")
            .await;
        let sp = FakeSpawner::default();
        let rep = builder_pass(&store, &sp, &workers).await;
        assert_eq!(rep.started, vec![id]);
        assert_eq!(store.get(id).await.host, None);
    }
}

#[tokio::test]
async fn m2_exec_waits_for_a_full_build_host() {
    for workers in [vec![], vec![vm()]] {
        let store = MemStore::new().await;
        store
            .add_remote("side-app", "T-0", RunState::Running, "builder")
            .await;
        let id = store
            .add_remote("side-app", "T-1", RunState::Queued, "builder")
            .await;
        let sp = FakeSpawner::default();
        let rep = builder_pass(&store, &sp, &workers).await;
        assert!(sp.started().is_empty());
        let (run, why) = &rep.waiting[0];
        assert_eq!(*run, id);
        assert!(why.starts_with("waiting: host builder "), "{why}");
        assert_eq!(store.get(id).await.host, None);
    }
}

fn down(mut h: WorkerHost) -> WorkerHost {
    h.state = WorkerState::Down;
    h
}

/// The first launch of a claimed run, which then dies and is requeued.
async fn launch_and_requeue(store: &MemStore, id: i64) {
    store
        .s
        .insert_launch(NewLaunch {
            id: format!("launch-{id}"),
            run_id: id,
            account: None,
            runtime: None,
            model: None,
            claude_home: None,
            host: None,
        })
        .await
        .unwrap();
    store
        .s
        .set_launch_rex(&format!("launch-{id}"), Some("w1"), "b1")
        .await
        .unwrap();
    for (to, cause) in [
        (RunState::Running, Cause::SpawnOk),
        (RunState::Failed, Cause::Daemon),
    ] {
        store.s.transition(id, to, cause, None).await.unwrap();
    }
    assert!(store.s.requeue_with_params(id, "{}", 0).await.unwrap());
}

#[tokio::test]
async fn a_relaunched_hub_run_stays_on_the_hub() {
    for (listed, machine) in [
        ("local", None),
        ("local", Some("mac")),
        ("mac", Some("mac")),
    ] {
        let store = MemStore::new().await;
        let id = queued(&store, "side-app", "T-1").await;
        let sp = FakeSpawner::default();
        let f = cfg_with(move |c| {
            c.requires.hosts = Some(vec!["vm".into(), listed.into()]);
            c.machine.name = machine.map(str::to_owned);
        });
        placed(&store, roomy(), &sp, &f, &[down(vm())]).await;
        assert_eq!(store.get(id).await.host, None);
        launch_and_requeue(&store, id).await;
        placed(&store, roomy(), &sp, &f, &[vm()]).await;
        assert_eq!(sp.started(), vec![id, id]);
        assert_eq!(store.get(id).await.host, None, "its worktree is on the hub");
    }
}

/// `requires.hosts` with a CPU ceiling the workers may break.
fn cpu_capped(hosts: &'static [&'static str]) -> impl Fn(&str) -> Config + Sync {
    cfg_with(move |c| {
        c.requires.hosts = Some(hosts.iter().map(|h| h.to_string()).collect());
        c.requires.cpu_max_pct = Some(60.0);
        c.machine.name = Some("mac".into());
    })
}

/// `vm` under another name, at `pct` percent CPU (under the load limit of capacity, 85%).
fn loaded(name: &str, pct: f64) -> WorkerHost {
    let mut h = vm();
    h.cfg.name = name.into();
    let s = &mut h.beat.as_mut().unwrap().sample;
    s.load1 = f64::from(s.ncpu) * pct / 100.0;
    h
}

#[tokio::test]
async fn a_worker_refused_by_requires_falls_back_to_the_hub() {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    let sp = FakeSpawner::default();
    let f = cpu_capped(&["vm", "local"]);
    placed(&store, roomy(), &sp, &f, &[loaded("vm", 80.0)]).await;
    assert_eq!(sp.started(), vec![id]);
    assert_eq!(store.get(id).await.host, None);
}

#[tokio::test]
async fn a_worker_refused_by_requires_falls_back_to_a_second_worker() {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    let sp = FakeSpawner::default();
    let f = cpu_capped(&["vm", "vm2"]);
    let workers = [loaded("vm", 80.0), loaded("vm2", 10.0)];
    placed(&store, roomy(), &sp, &f, &workers).await;
    assert_eq!(sp.started(), vec![id]);
    assert_eq!(store.get(id).await.host.as_deref(), Some("vm2"));
}

#[tokio::test]
async fn every_worker_refused_keeps_the_best_ranked_reason() {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    let sp = FakeSpawner::default();
    let f = cpu_capped(&["vm2", "vm"]);
    let workers = [loaded("vm", 70.0), loaded("vm2", 80.0)];
    placed(&store, roomy(), &sp, &f, &workers).await;
    assert!(sp.started().is_empty());
    assert_eq!(
        store.get(id).await.waiting_reason.as_deref(),
        Some("waiting: vm2 cpu 80% > 60%")
    );
}

#[tokio::test]
async fn an_account_of_another_runtime_does_not_block_a_placed_run() {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    store.s.set_run_account(id, Some("oc")).await.unwrap();
    let sp = FakeSpawner::default();
    let f = cfg_with(|c| {
        c.requires.hosts = Some(vec!["vm".into()]);
        c.accounts.insert(
            "oc".into(),
            AccountCfg {
                runtime: "opencode".into(),
                config_dir: None,
                cswap: None,
                integration: None,
                credential: None,
                priority: 0,
                projects: vec![],
                budget_daily: None,
                reserve: 0.0,
            },
        );
    });
    placed(&store, roomy(), &sp, &f, &[vm()]).await;
    assert_eq!(sp.started(), vec![id]);
}

/// One pass over a mixed queue: the report and every run's reason.
async fn mixed(
    through_placed: bool,
    mac: SystemSample,
    host: HostState,
) -> (PassReport, Vec<(i64, Option<String>)>) {
    let store = MemStore::new().await;
    store
        .add("capped", "T-0", RunState::Running, ExecLevel::Local, 0, 0)
        .await;
    queued(&store, "capped", "T-1").await;
    queued(&store, "p", "T-2").await;
    store
        .add("p", "T-3", RunState::Queued, ExecLevel::Light, 0, 0)
        .await;
    store.add_remote("p", "T-4", RunState::Queued, "vm").await;
    queued(&store, "p", "T-5").await;
    let f = |p: &str| {
        let mut c = cfg();
        if p == "capped" {
            c.requires.max_workers = Some(MaxWorkers::Count(1));
        }
        c
    };
    let (s, clk, sp) = (FakeSampler(mac), clock(), FakeSpawner::default());
    let (machine, recent) = (cfg().capacity, RecentSpawns::default());
    let probe = FakeHostProbe(host);
    let hc = |n: &str| (n == "vm").then(|| vm_cfg(None));
    let report = if through_placed {
        pass_placed(
            &store.s,
            &s,
            &f,
            &clk,
            &sp,
            &machine,
            &recent,
            &probe,
            &hc,
            &[],
        )
        .await
    } else {
        pass_with(&store.s, &s, &f, &clk, &sp, &machine, &recent, &probe, &hc).await
    }
    .unwrap();
    let mut reasons = Vec::new();
    for r in store.s.list_runs(RunFilter::default()).await.unwrap() {
        reasons.push((r.id, r.waiting_reason));
    }
    (report, reasons)
}

#[tokio::test]
async fn pass_with_equals_pass_placed_empty() {
    for (mac, host) in [
        (roomy(), host_up(30.0, 100.0)),
        (sample(1.0, 0.0), host_up(30.0, 100.0)),
        (sample(7.5, 7.5), HostState::Unknown),
        (sample(4.5, 0.0), HostState::Unreachable("x".into())),
    ] {
        let a = mixed(false, mac.clone(), host.clone()).await;
        let b = mixed(true, mac, host).await;
        assert_eq!(a, b);
    }
}

struct Spawn {
    _dir: tempfile::TempDir,
    ctx: SpawnCtx,
    store: Arc<fleet_orchestrator::store::turso::TursoStore>,
    project: Project,
}

async fn spawn_fx() -> Spawn {
    let dir = tempfile::TempDir::new().unwrap();
    let t = dir.path();
    let state = t.join("state");
    let root = t.join("side-app");
    std::fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    std::fs::write(
        root.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Do the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    let (home, state_s) = (t.join("home"), state.display().to_string());
    let paths = Paths::from_lookup(|k| match k {
        "FLEET_OPENCODE_BIN" => Some(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/host-fakes/opencode"
            )
            .to_string(),
        ),
        "HOME" => Some(home.display().to_string()),
        "FLEET_STATE_DIR" => Some(state_s.clone()),
        _ => None,
    });
    let term = RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
        .with_env("FAKE_REX_DIR", t.join("rex"));
    let clk: Arc<fleet_orchestrator::clock::FakeClock> = Arc::new(clock());
    let store = fake_store::open(&state, clk.clone() as Arc<dyn Clock>).await;
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(term),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clk.clone(),
        paths,
        cfg_for: Arc::new(|_| cfg()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clk),
        trust_poll: std::time::Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    Spawn {
        _dir: dir,
        ctx,
        store,
        project: Project {
            name: "side-app".into(),
            root,
        },
    }
}

fn with_host(fx: &Spawn, host: &str) -> SpawnParams {
    SpawnParams {
        manager: None,
        host: Some(host.into()),
        account: None,
        requires: None,
        project_root: fx.project.root.display().to_string(),
        ticket: "T-1".into(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        exec: None,
        brief_path: None,
        goal: None,
        worktree: None,
        cwd: None,
        rex_session: Some("S-test".into()),
        force: false,
        rounds: None,
    }
}

fn hub_cfg(hosts: &[&str]) -> Config {
    let mut c = cfg();
    c.requires.hosts = Some(hosts.iter().map(|h| h.to_string()).collect());
    c.machine.name = Some("mac".into());
    c.hosts = vec![vm().cfg];
    c
}

#[tokio::test]
async fn cli_host_only_narrows() {
    let fx = spawn_fx().await;
    let p = with_host(&fx, "vm");
    let e = spawn::prepare_run(&fx.ctx, &fx.project, &hub_cfg(&["local"]), &p)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("vm is not in requires.hosts"), "{e}");
    let e = spawn::prepare_run(&fx.ctx, &fx.project, &cfg(), &p)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("vm is not in requires.hosts"), "{e}");
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &hub_cfg(&["local", "vm"]), &p)
        .await
        .unwrap();
    assert_eq!(run.requires.len(), 1);
    assert_eq!(run.requires[0].source, "cli");
    assert_eq!(
        run.requires[0].requires.hosts.as_deref(),
        Some(&["vm".to_string()][..])
    );
    assert_eq!(run.host, None, "placement is the queue's");

    // no worker hosts: a run asked onto vm waits, it never runs on the hub
    let sp = FakeSpawner::default();
    let f = |_: &str| hub_cfg(&["local", "vm"]);
    let pass = |workers: Vec<WorkerHost>| {
        let (store, sp) = (fx.store.clone(), &sp);
        async move {
            pass_placed(
                &*store,
                &FakeSampler(roomy()),
                &f,
                &clock(),
                sp,
                &cfg().capacity,
                &RecentSpawns::default(),
                &NoHosts,
                &|_| None,
                &workers,
            )
            .await
            .unwrap()
        }
    };
    let rep = pass(vec![]).await;
    assert_eq!(
        rep.waiting,
        vec![(run.id, "waiting: vm is not available".to_string())]
    );
    pass(vec![vm()]).await;
    assert_eq!(sp.started(), vec![run.id]);
}

#[tokio::test]
async fn start_refuses_a_placed_run() {
    let fx = spawn_fx().await;
    let mut p = with_host(&fx, "vm");
    p.host = None;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &cfg(), &p)
        .await
        .unwrap();
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    // no link to worker hosts: it fails, and is never launched here instead
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().state,
        RunState::Failed
    );
    assert_eq!(fx.store.latest_launch(run.id).await.unwrap(), None);
}

/// Counts the parks a pass asks for.
#[derive(Default)]
struct ParkSpawner(std::sync::Mutex<u32>);

#[async_trait::async_trait]
impl Spawner for ParkSpawner {
    async fn start(&self, _: RunId) -> fleet_orchestrator::Result<()> {
        Ok(())
    }

    async fn idle_reviews(&self, _: &[RunRow]) -> fleet_orchestrator::Result<u32> {
        Ok(1)
    }

    async fn park_one(&self, _: &[RunRow]) -> fleet_orchestrator::Result<Option<RunId>> {
        *self.0.lock().unwrap() += 1;
        Ok(None)
    }
}

/// Parks asked for by a pass of a hub without memory, and why its one queued run waits.
async fn parks(cfg_for: &(dyn Fn(&str) -> Config + Sync), host_gb: f64) -> (u32, String) {
    let store = MemStore::new().await;
    let id = queued(&store, "side-app", "T-1").await;
    let mut host = vm();
    host.beat.as_mut().unwrap().sample.free_gb = host_gb;
    let sp = ParkSpawner::default();
    pass_placed(
        &store.s,
        &FakeSampler(sample(1.0, 0.0)),
        cfg_for,
        &clock(),
        &sp,
        &cfg().capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        &[host],
    )
    .await
    .unwrap();
    let why = store.get(id).await.waiting_reason.unwrap_or_default();
    (sp.0.into_inner().unwrap(), why)
}

#[tokio::test]
async fn a_hub_parks_only_for_its_own_memory() {
    for hosts in [&["vm"][..], &["vm", "local"][..]] {
        let (n, why) = parks(&listing(hosts), 1.0).await;
        assert_eq!(n, 0, "it waits for the host: {why}");
        assert!(why.contains("vm") && !why.contains("review"), "{why}");
    }
    let (n, why) = parks(&listing(&["vm"]), 64.0).await;
    assert_eq!((n, why.as_str()), (0, ""), "it starts on the host");
    // local work, and work that may go to the host but prefers this machine
    for cfg_for in [listing(&["local"]), listing(&["local", "vm"])] {
        let (n, why) = parks(&cfg_for, 1.0).await;
        assert_eq!(n, 1, "{why}");
        assert!(why.starts_with("waiting: memory "), "{why}");
        assert!(why.contains("review"), "{why}");
    }
    let asked = cfg_with(|c| c.requires.max_workers = Some(MaxWorkers::Count(0)));
    assert_eq!(parks(&asked, 64.0).await.0, 0, "the project holds it too");
}

#[tokio::test]
async fn hub_disk_holds_only_a_run_the_hub_can_take() {
    for (hosts, held) in [(&["vm"][..], false), (&["vm", "local"][..], true)] {
        let store = MemStore::new().await;
        let id = queued(&store, "side-app", "T-1").await;
        let sp = FakeSpawner::default();
        let f = cfg_with(move |c| {
            c.requires.hosts = Some(hosts.iter().map(|h| h.to_string()).collect());
            c.requires.disk_min_gb = Some(200.0);
            c.machine.name = Some("mac".into());
        });
        let mut full = vm();
        full.live = 2;
        let rep = placed(&store, roomy(), &sp, &f, &[full]).await;
        assert!(sp.started().is_empty(), "{hosts:?}");
        assert!(store.get(id).await.waiting_reason.is_some(), "{hosts:?}");
        assert_eq!(rep.disk_held, held, "{hosts:?}");
    }
}
