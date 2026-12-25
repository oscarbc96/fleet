#![allow(dead_code)]
//! In-memory Store fake and a test server (`hello`, `subscribe`) standing in for fleetd.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_orchestrator::clock::{Clock, FakeClock, SystemClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::{EventKind, Hub, IdleProbe, serve_subscription};
use fleet_orchestrator::manager::{base_consumer, lane_consumer};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventId, NewEvent, NewRun, RunId, Store};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// The real store over a throwaway database file (kept for the life of the test process).
pub type MemStore = TursoStore;

pub async fn mem() -> Arc<MemStore> {
    mem_on(Arc::new(SystemClock)).await
}

async fn mem_on(clock: Arc<dyn Clock>) -> Arc<MemStore> {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = dir.path().join("fleet.db");
    std::mem::forget(dir);
    Arc::new(TursoStore::open(&path, clock).await.expect("open store"))
}

/// Accept loop that only knows `subscribe`.
pub fn serve(socket: &Path, hub: Arc<Hub>) -> JoinHandle<()> {
    let _ = std::fs::remove_file(socket);
    let listener = UnixListener::bind(socket).expect("bind");
    tokio::spawn(async move {
        loop {
            let Ok((conn, _)) = listener.accept().await else {
                return;
            };
            let hub = hub.clone();
            tokio::spawn(async move {
                let (r, mut w) = conn.into_split();
                let mut r = BufReader::new(r);
                let mut line = String::new();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let mut v: serde_json::Value = serde_json::from_str(&line).unwrap();
                // like the real server, the client greets first
                if v["method"] == "hello" {
                    let _ = tokio::io::AsyncWriteExt::write_all(
                        &mut w,
                        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"daemon_version\":\"t\",\"protocol\":[1,0],\"pid\":1,\"socket\":\"s\"}}\n",
                    )
                    .await;
                    line.clear();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    v = serde_json::from_str(&line).unwrap();
                }
                if v["method"] == "subscribe" {
                    let p: SubscribeParams = serde_json::from_value(v["params"].clone()).unwrap();
                    let _ = serve_subscription(hub, v["id"].as_u64(), p, r, w).await;
                }
            });
        }
    })
}

pub struct Probe(pub std::sync::Mutex<(u32, u32)>);

#[async_trait]
impl IdleProbe for Probe {
    async fn state(&self, _project: &str) -> fleet_orchestrator::Result<(u32, u32)> {
        Ok(*self.0.lock().unwrap())
    }
}

pub async fn idle_count(store: &MemStore) -> usize {
    store
        .events_after(0, Default::default(), 100)
        .await
        .unwrap()
        .iter()
        .filter(|e| e.kind == "IDLE")
        .count()
}

/// Project `demo` with one open run of the default manager, one of `alpha` and one of `beta`.
/// For tests on paused tokio time: a wait there ends as soon as the hub has nothing left to do.
pub struct Lanes {
    pub store: Arc<MemStore>,
    pub clock: Arc<FakeClock>,
    pub hub: Arc<Hub>,
    runs: [RunId; 3],
}

pub async fn lanes() -> Lanes {
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let store = mem_on(clock.clone()).await;
    store
        .upsert_project(&Project {
            name: "demo".into(),
            root: PathBuf::from("/tmp/demo"),
        })
        .await
        .unwrap();
    let mut runs = [0; 3];
    for (i, manager) in [None, Some("alpha"), Some("beta")].into_iter().enumerate() {
        let run = NewRun {
            requires: Vec::new(),
            project: "demo".into(),
            ticket: format!("T-{i}"),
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
        };
        runs[i] = store.insert_run(run).await.unwrap().id;
        store.set_run_manager(runs[i], manager).await.unwrap();
    }
    Lanes {
        hub: Hub::new(store.clone(), clock.clone()),
        store,
        clock,
        runs,
    }
}

impl Lanes {
    /// A BLOCKED event of the run of `manager`.
    pub async fn event(&self, manager: Option<&str>) -> EventId {
        self.hub.emit(self.new_event(manager)).await.unwrap()
    }

    /// The event of [`Lanes::event`], not written yet.
    pub fn new_event(&self, manager: Option<&str>) -> NewEvent {
        let i = match manager {
            None => 0,
            Some("alpha") => 1,
            Some(_) => 2,
        };
        let ticket = format!("T-{i}");
        EventKind::Blocked.new_event(Some("demo"), Some(self.runs[i]), Some(&ticket), "x")
    }

    /// An event with no run; `project: None` is machine-wide.
    pub async fn plain(&self, kind: EventKind, project: Option<&str>) -> EventId {
        let e = kind.new_event(project, None, None, "x");
        self.hub.emit(e).await.unwrap()
    }

    pub async fn follow_as(&self, consumer: &str, project: Option<&str>, lanes: bool) -> Follower {
        let (rx, acks) = self.hub.subscribe(SubscribeParams {
            consumer: Some(consumer.into()),
            project: project.map(Into::into),
            judgment_only: true,
            tail: None,
            lanes,
            manager: None,
        });
        settle().await;
        Follower { rx, acks }
    }

    pub async fn follow(&self, manager: Option<&str>) -> Follower {
        let consumer = match manager {
            Some(m) => lane_consumer("demo", m),
            None => base_consumer("demo"),
        };
        self.follow_as(&consumer, Some("demo"), true).await
    }

    /// Move the clock and run the daemon's tick, with work queued so that nothing is IDLE.
    pub async fn tick_after(&self, secs: u64) {
        self.clock.advance(Duration::from_secs(secs));
        self.tick(Probe(std::sync::Mutex::new((1, 0)))).await;
    }

    pub async fn tick(&self, probe: Probe) {
        self.hub
            .idle_tick(&probe, Duration::from_secs(1800))
            .await
            .unwrap();
    }

    pub async fn cursor(&self, manager: Option<&str>) -> EventId {
        let consumer = match manager {
            Some(m) => lane_consumer("demo", m),
            None => base_consumer("demo"),
        };
        self.store.cursor(&consumer).await.unwrap()
    }
}

/// Let the hub finish what it can do now.
pub async fn settle() {
    tokio::time::sleep(Duration::from_millis(100)).await;
}

pub struct Follower {
    rx: mpsc::Receiver<serde_json::Value>,
    acks: mpsc::UnboundedSender<EventId>,
}

impl Follower {
    /// Ids that arrived, in order, once nothing more comes.
    pub async fn got(&mut self) -> Vec<EventId> {
        let mut ids = Vec::new();
        while let Ok(Some(m)) =
            tokio::time::timeout(Duration::from_millis(100), self.rx.recv()).await
        {
            ids.push(m["params"]["id"].as_i64().unwrap());
        }
        ids
    }

    pub async fn ack(&self, id: EventId) {
        self.send_ack(id);
        settle().await;
    }

    pub fn send_ack(&self, id: EventId) {
        self.acks.send(id).unwrap();
    }

    /// End the subscription.
    pub async fn leave(self) {
        drop(self);
        settle().await;
    }
}
