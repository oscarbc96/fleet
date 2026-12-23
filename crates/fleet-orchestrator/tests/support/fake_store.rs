#![allow(dead_code)]
//! Worker tests run against the real `TursoStore` over a temp file; this only builds the run
//! (in the wanted state, with the wanted latest launch) and peeks at the events.

use std::path::PathBuf;
use std::sync::Arc;

use uuid::Uuid;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SetParams;
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, EventRow, NewLaunch, NewRun, Store};

pub struct FakeStore {
    pub s: TursoStore,
    run_dir: String,
    _dir: tempfile::TempDir,
}

impl FakeStore {
    /// One run of ticket `T-1` at `run_dir`, in `state`, whose latest launch is `launch`.
    pub async fn with_run(run_dir: &str, state: RunState, launch: &str) -> FakeStore {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let s = TursoStore::open(&dir.path().join("fleet.db"), Arc::new(SystemClock))
            .await
            .expect("open store");
        s.upsert_project(&Project {
            name: "demo".into(),
            root: PathBuf::from("/tmp/demo"),
        })
        .await
        .unwrap();
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: PathBuf::from(run_dir),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        let t = |to, cause| s.transition(run.id, to, cause, None);
        assert!(s.claim_queued(run.id).await.unwrap());
        s.insert_launch(NewLaunch {
            claude_home: None,
            id: launch.into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        t(RunState::Running, Cause::SpawnOk).await.unwrap();
        match state {
            RunState::Running => {}
            RunState::Blocked => {
                t(RunState::Blocked, Cause::Worker).await.unwrap();
            }
            RunState::Review => {
                t(RunState::Review, Cause::Worker).await.unwrap();
            }
            RunState::Closed => {
                t(RunState::Closing, Cause::Close).await.unwrap();
                t(RunState::Closed, Cause::Close).await.unwrap();
            }
            other => panic!("fixture cannot reach {other:?}"),
        }
        FakeStore {
            s,
            run_dir: run_dir.into(),
            _dir: dir,
        }
    }

    pub async fn state(&self, run_dir: &str) -> RunState {
        self.s.run_by_dir(run_dir).await.unwrap().unwrap().state
    }

    /// Everything but the store's own `state_changed` and `run_created` bookkeeping, oldest first.
    pub async fn events(&self) -> Vec<EventRow> {
        self.s
            .events_after(0, EventFilter::default(), 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.kind != "state_changed" && e.kind != "run_created")
            .collect()
    }
}

/// `set` params for run dir `/r`.
pub fn set_params(launch: &str, state: WorkerState) -> SetParams {
    SetParams {
        run_dir: "/r".into(),
        launch_id: launch.into(),
        state,
        note: None,
        verdict: None,
        entry: Uuid::new_v4().to_string(),
    }
}
