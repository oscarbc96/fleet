//! Test support for spawn: a real `TursoStore` in a temp dir, plus peeks at what it recorded.
#![allow(dead_code)]

use std::path::Path;
use std::sync::{Arc, Mutex};

use fleet_orchestrator::Result;
use fleet_orchestrator::clock::Clock;
use fleet_orchestrator::notify::Notifier;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, EventRow, LaunchRow, Outcome, RunId, Store, Verdict};

pub async fn open(dir: &Path, clock: Arc<dyn Clock>) -> Arc<TursoStore> {
    Arc::new(
        TursoStore::open(&dir.join("fleet.db"), clock)
            .await
            .expect("open store"),
    )
}

/// The NEEDS_OWNER events, newest last (the store also writes its own bookkeeping events).
pub async fn events(s: &TursoStore) -> Vec<EventRow> {
    let all = s
        .events_after(0, EventFilter::default(), 1000)
        .await
        .unwrap();
    all.into_iter()
        .filter(|e| e.kind == "NEEDS_OWNER")
        .collect()
}

pub async fn all_events(s: &TursoStore) -> Vec<EventRow> {
    s.events_after(0, EventFilter::default(), 1000)
        .await
        .unwrap()
}

/// The note of the latest transition of the run that had one.
pub async fn note(s: &TursoStore, id: RunId) -> Option<String> {
    all_events(s)
        .await
        .into_iter()
        .rev()
        .filter(|e| e.run_id == Some(id) && e.kind == "state_changed")
        .find_map(|e| {
            e.payload
                .as_ref()
                .and_then(|p| p.get("note"))
                .and_then(|n| n.as_str().map(str::to_owned))
        })
}

pub async fn launches(s: &TursoStore) -> Vec<LaunchRow> {
    let mut out = Vec::new();
    for r in s.list_runs(Default::default()).await.unwrap() {
        out.extend(s.list_launches(r.id).await.unwrap());
    }
    out
}

/// True when the launch has a booked outcome (a second insert is refused).
pub async fn has_outcome(s: &TursoStore, launch: &LaunchRow, run: RunId) -> bool {
    let probe = Outcome {
        account: None,
        launch_id: launch.id.clone(),
        run_id: Some(run),
        ts: 0,
        project: String::new(),
        ticket: String::new(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        started: 0,
        closed: 0,
        duration_s: 0,
        final_state: "probe".into(),
        verdict: Some(Verdict::Stopped),
        launches: 0,
        messages: 0,
        note: None,
        tokens: None,
        source: None,
    };
    !s.insert_outcome(probe).await.unwrap()
}

#[derive(Default)]
pub struct RecordingNotifier(pub Mutex<Vec<String>>);

impl Notifier for RecordingNotifier {
    fn notify(&self, title: &str, body: &str) -> Result<()> {
        self.0.lock().unwrap().push(format!("{title}: {body}"));
        Ok(())
    }
}

pub fn exists(p: &Path) -> bool {
    p.exists()
}
