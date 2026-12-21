#![allow(dead_code)]
//! In-memory Store fake and a test server (`hello`, `subscribe`) standing in for fleetd.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::events::{Hub, IdleProbe, serve_subscription};
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::turso::TursoStore;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixListener;
use tokio::task::JoinHandle;

/// The real store over a throwaway database file (kept for the life of the test process).
pub type MemStore = TursoStore;

pub async fn mem() -> Arc<MemStore> {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let path = dir.path().join("fleet.db");
    std::mem::forget(dir);
    Arc::new(
        TursoStore::open(&path, Arc::new(SystemClock))
            .await
            .expect("open store"),
    )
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
