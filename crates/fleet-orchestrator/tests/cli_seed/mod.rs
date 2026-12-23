//! Store seeding and JSON helpers shared by `cli_m4` and `parity`.
#![allow(dead_code)]

use std::sync::Arc;

use fleet_orchestrator::clock::Clock;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, Outcome, Store, Tokens, Verdict};
use serde_json::Value;

use crate::support::TestEnv;

pub fn now_s() -> i64 {
    jiff::Timestamp::now().as_second()
}

pub fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

pub async fn open(env: &TestEnv, clock: Arc<dyn Clock>) -> TursoStore {
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let s = TursoStore::open(&state.join("fleet.db"), clock)
        .await
        .unwrap();
    for p in ["demo", "side"] {
        s.upsert_project(&Project {
            name: p.into(),
            root: env.temp.path().join(p),
        })
        .await
        .unwrap();
    }
    s
}

pub fn new_run(project: &str, ticket: &str, run_dir: &str) -> NewRun {
    NewRun {
        requires: Vec::new(),
        project: project.into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: Some("claude".into()),
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: run_dir.into(),
        rex_session: None,
        priority: 0,
        review_sha: None,
        rounds: None,
        oc_session: None,
    }
}

/// A running run with launch `L-<ticket>`; returns its id.
pub async fn running(s: &TursoStore, project: &str, ticket: &str, run_dir: &str) -> i64 {
    let run = s
        .insert_run(new_run(project, ticket, run_dir))
        .await
        .unwrap();
    assert!(s.claim_queued(run.id).await.unwrap());
    s.insert_launch(NewLaunch {
        claude_home: None,
        id: format!("L-{ticket}"),
        run_id: run.id,
        account: None,
        runtime: None,
        model: None,
        host: None,
    })
    .await
    .unwrap();
    s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    run.id
}

pub fn json_out(mut c: assert_cmd::Command) -> Value {
    let o = c.assert().success().get_output().clone();
    serde_json::from_slice(&o.stdout).unwrap()
}

pub fn manager<'a>(v: &'a Value, project: &str) -> &'a Value {
    v["managers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["project"] == project)
        .unwrap_or_else(|| panic!("no manager {project} in {v}"))
}

#[allow(clippy::too_many_arguments)]
pub fn outcome(
    n: i64,
    project: &str,
    runtime: &str,
    persona: &str,
    model: &str,
    verdict: Verdict,
    dur: i64,
    launches: i64,
    messages: i64,
    ts: i64,
    tokens: Option<Tokens>,
) -> Outcome {
    let opt = |s: &str| (!s.is_empty()).then(|| s.to_owned());
    Outcome {
        account: None,
        launch_id: format!("L-{n}"),
        run_id: None,
        ts,
        project: project.into(),
        ticket: format!("T-{n}"),
        runtime: opt(runtime),
        persona: opt(persona),
        model: opt(model),
        effort: None,
        started: ts - dur,
        closed: ts,
        duration_s: dur,
        final_state: verdict.as_str().into(),
        verdict: Some(verdict),
        launches,
        messages,
        note: None,
        tokens,
        source: None,
    }
}

pub fn toks(input: u64, output: u64) -> Option<Tokens> {
    Some(Tokens {
        input,
        output,
        cache_read: 10,
        cache_write: 5,
    })
}

pub fn seed_outcomes(env: &TestEnv, list: Vec<Outcome>) {
    rt().block_on(async {
        let s = open(env, Arc::new(SystemClock)).await;
        for o in list {
            assert!(s.insert_outcome(o).await.unwrap());
        }
    });
}

pub fn group<'a>(v: &'a Value, runtime: &str, persona: &str, model: &str) -> &'a Value {
    v.as_array()
        .unwrap()
        .iter()
        .find(|g| g["runtime"] == runtime && g["persona"] == persona && g["model"] == model)
        .unwrap_or_else(|| panic!("no group {runtime}/{persona}/{model} in {v}"))
}
