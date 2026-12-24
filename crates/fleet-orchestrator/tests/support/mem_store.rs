use std::path::PathBuf;
use std::sync::Arc;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewRun, RunId, RunRow, Store};

/// Test store: the real `TursoStore` over a temp file. The fake clock ticks one second per
/// added run, so enqueue order is insertion order.
pub struct MemStore {
    pub s: TursoStore,
    clock: Arc<FakeClock>,
    _dir: tempfile::TempDir,
}

impl MemStore {
    pub async fn new() -> Self {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let clock = Arc::new(FakeClock::new(
            jiff::Timestamp::from_second(1_800_000_000).unwrap(),
        ));
        let s = TursoStore::open(&dir.path().join("fleet.db"), clock.clone())
            .await
            .expect("open store");
        MemStore {
            s,
            clock,
            _dir: dir,
        }
    }

    /// `_enqueued_at` is kept for call-site readability; order is insertion order.
    pub async fn add(
        &self,
        project: &str,
        ticket: &str,
        state: RunState,
        exec: ExecLevel,
        priority: i64,
        enqueued_at: i64,
    ) -> RunId {
        let _ = enqueued_at;
        let kind = RunKind::Work;
        self.add_on(project, ticket, state, kind, None, exec, None, priority)
            .await
    }

    /// A run placed on remote host `host` (`exec = Remote`).
    pub async fn add_remote(
        &self,
        project: &str,
        ticket: &str,
        state: RunState,
        host: &str,
    ) -> RunId {
        let (kind, exec) = (RunKind::Work, ExecLevel::Remote);
        self.add_on(project, ticket, state, kind, None, exec, Some(host), 0)
            .await
    }

    /// A local run of `kind` with `persona`.
    pub async fn add_as(
        &self,
        project: &str,
        ticket: &str,
        state: RunState,
        kind: RunKind,
        persona: Option<&str>,
        priority: i64,
    ) -> RunId {
        let exec = ExecLevel::Local;
        self.add_on(project, ticket, state, kind, persona, exec, None, priority)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_on(
        &self,
        project: &str,
        ticket: &str,
        state: RunState,
        kind: RunKind,
        persona: Option<&str>,
        exec: ExecLevel,
        exec_host: Option<&str>,
        priority: i64,
    ) -> RunId {
        self.clock.advance(std::time::Duration::from_secs(1));
        let row = self
            .s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: project.into(),
                ticket: ticket.into(),
                kind,
                parent_run: None,
                exec,
                exec_host: exec_host.map(str::to_owned),
                runtime: None,
                persona: persona.map(str::to_owned),
                model: None,
                effort: None,
                cwd: None,
                run_dir: PathBuf::from(format!("/tmp/{project}/{ticket}")),
                rex_session: None,
                priority,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .expect("insert run");
        let id = row.id;
        let to = |st, cause| async move {
            self.s
                .transition(id, st, cause, None)
                .await
                .expect("transition")
        };
        match state {
            RunState::Queued => {}
            RunState::Spawning => {
                assert!(self.s.claim_queued(id).await.unwrap());
            }
            RunState::Running => {
                assert!(self.s.claim_queued(id).await.unwrap());
                to(RunState::Running, Cause::SpawnOk).await;
            }
            RunState::Review => {
                assert!(self.s.claim_queued(id).await.unwrap());
                to(RunState::Running, Cause::SpawnOk).await;
                to(RunState::Review, Cause::Worker).await;
            }
            other => panic!("MemStore::add: unsupported state {other:?}"),
        }
        id
    }

    pub async fn get(&self, id: RunId) -> RunRow {
        self.s.get_run(id).await.expect("run")
    }
}
