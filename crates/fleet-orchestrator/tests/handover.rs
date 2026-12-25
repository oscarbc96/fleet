//! `handover`: a ticket's open runs move from one manager to another.

mod cli_seed;
mod fake_store;
mod placed_fx;
mod support;

use std::fs;
use std::sync::Arc;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::handover::handover;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::{AskParams, HandoverParams, HandoverReply, RunRef, SetParams};
use fleet_orchestrator::rpc::client::{Client, ClientError};
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{ApplyResult, EventRow, RunRow, SpoolOp, Store};
use placed_fx::Fx;
use support::TestEnv;

fn params(to: Option<&str>) -> HandoverParams {
    HandoverParams {
        run: RunRef {
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Work,
        },
        to: to.map(Into::into),
    }
}

/// A running work run of `T-1` owned by `manager`.
async fn owned(fx: &Fx, manager: Option<&str>) -> RunRow {
    let new = fx.insert("T-1", RunKind::Work, None).await;
    let run = fx.launched(new, None, "b1").await;
    fx.store.set_run_manager(run.id, manager).await.unwrap();
    fx.run(run.id).await
}

async fn handovers(fx: &Fx) -> Vec<EventRow> {
    fake_store::all_events(&fx.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "HANDOVER")
        .collect()
}

fn detail(e: &EventRow) -> &str {
    e.payload.as_ref().unwrap()["detail"].as_str().unwrap()
}

#[tokio::test]
async fn moves_the_run_and_tells_the_new_manager() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let review = fx.launched(new, None, "b2").await;
    assert_eq!(review.manager.as_deref(), Some("alpha"));
    fx.store
        .transition(work.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .set_waiting_reason(work.id, Some("which branch?".into()))
        .await
        .unwrap();

    let reply = handover(&fx.ctx, &params(Some("beta"))).await.unwrap();
    assert_eq!(
        reply,
        HandoverReply {
            from: Some("alpha".into()),
            moved: 2
        }
    );
    for id in [work.id, review.id] {
        assert_eq!(fx.run(id).await.manager.as_deref(), Some("beta"));
    }
    let ev = handovers(&fx).await;
    assert_eq!(ev.len(), 1);
    assert_eq!(detail(&ev[0]), "from manager alpha: blocked: which branch?");
    assert_eq!(ev[0].manager.as_deref(), Some("beta"));
    assert_eq!(ev[0].run_id, Some(work.id));
    assert_eq!(ev[0].ticket.as_deref(), Some("T-1"));
    assert!(ev[0].judgment);
}

/// The `ask` of the worker of an [`owned`] run.
fn ask(fx: &Fx, run: &RunRow, question: &str) -> SpoolOp {
    SpoolOp::Ask(AskParams {
        run_dir: fx.run_dir(run).display().to_string(),
        launch_id: format!("l-{}", run.id),
        question: question.into(),
        entry: Default::default(),
    })
}

/// The `set blocked` of the worker of an [`owned`] run.
fn set_blocked(fx: &Fx, run: &RunRow, note: Option<&str>) -> SpoolOp {
    SpoolOp::Set(SetParams {
        run_dir: fx.run_dir(run).display().to_string(),
        launch_id: format!("l-{}", run.id),
        state: WorkerState::Blocked,
        note: note.map(Into::into),
        verdict: None,
        entry: Default::default(),
    })
}

async fn apply(fx: &Fx, uuid: &str, op: SpoolOp) {
    assert_eq!(
        fx.store.apply_spool_once(uuid, op).await.unwrap(),
        ApplyResult::Applied
    );
}

#[tokio::test]
async fn blocked_reason_is_that_of_the_current_block() {
    for (note, want) in [
        (
            Some("signing fails"),
            "from manager alpha: blocked: signing fails",
        ),
        // the answered question is not a reason any more
        (None, "from manager alpha: blocked"),
    ] {
        let fx = Fx::new().await;
        let work = owned(&fx, Some("alpha")).await;
        apply(&fx, "ask", ask(&fx, &work, "which branch?")).await;
        // answered: the run works again
        fx.store
            .transition(work.id, RunState::Running, Cause::Answered, None)
            .await
            .unwrap();
        apply(&fx, "set", set_blocked(&fx, &work, note)).await;

        handover(&fx.ctx, &params(Some("beta"))).await.unwrap();
        assert_eq!(detail(&handovers(&fx).await[0]), want);
    }
}

#[tokio::test]
async fn block_written_just_before_the_move_reaches_the_new_manager() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    fx.store
        .write_before_next_hand_over("late", set_blocked(&fx, &work, Some("signing fails")));
    handover(&fx.ctx, &params(Some("beta"))).await.unwrap();
    assert_eq!(fx.run(work.id).await.state, RunState::Blocked);
    assert_eq!(
        detail(&handovers(&fx).await[0]),
        "from manager alpha: blocked: signing fails"
    );
}

#[tokio::test]
async fn to_default_clears_the_name() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    let reply = handover(&fx.ctx, &params(None)).await.unwrap();
    assert_eq!(reply.from.as_deref(), Some("alpha"));
    assert_eq!(reply.moved, 1);
    assert_eq!(fx.run(work.id).await.manager, None);
    let ev = handovers(&fx).await;
    assert_eq!(detail(&ev[0]), "from manager alpha: running");
    assert_eq!(ev[0].manager, None);

    // `default` is the same as no name
    handover(&fx.ctx, &params(Some("alpha"))).await.unwrap();
    let reply = handover(&fx.ctx, &params(Some("default"))).await.unwrap();
    assert_eq!((reply.moved, fx.run(work.id).await.manager), (1, None));
    assert_eq!(
        detail(&handovers(&fx).await[1]),
        "from the default manager: running"
    );
}

#[tokio::test]
async fn open_reviewer_of_a_closed_run_still_moves() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let review = fx.launched(new, None, "b2").await;
    for to in [RunState::Closing, RunState::Closed] {
        fx.store
            .transition(work.id, to, Cause::Close, None)
            .await
            .unwrap();
    }
    let reply = handover(&fx.ctx, &params(Some("beta"))).await.unwrap();
    assert_eq!((reply.from.as_deref(), reply.moved), (Some("alpha"), 1));
    assert_eq!(fx.run(review.id).await.manager.as_deref(), Some("beta"));
    assert_eq!(handovers(&fx).await[0].run_id, Some(review.id));
}

#[tokio::test]
async fn same_manager_is_a_no_op() {
    for name in [Some("alpha"), None] {
        let fx = Fx::new().await;
        owned(&fx, name).await;
        let reply = handover(&fx.ctx, &params(name)).await.unwrap();
        assert_eq!(
            reply,
            HandoverReply {
                from: name.map(Into::into),
                moved: 0
            }
        );
        assert!(handovers(&fx).await.is_empty());
    }
}

#[tokio::test]
async fn closed_run_is_refused() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    for to in [RunState::Closing, RunState::Closed] {
        fx.store
            .transition(work.id, to, Cause::Close, None)
            .await
            .unwrap();
    }
    let e = handover(&fx.ctx, &params(Some("beta")))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(e, "T-1 has no open run");
    assert_eq!(fx.run(work.id).await.manager.as_deref(), Some("alpha"));
    assert!(handovers(&fx).await.is_empty());
}

#[tokio::test]
async fn bad_name_is_refused() {
    let fx = Fx::new().await;
    let work = owned(&fx, Some("alpha")).await;
    let e = handover(&fx.ctx, &params(Some("A/b")))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.starts_with("invalid manager name \"A/b\""), "{e}");
    assert_eq!(fx.run(work.id).await.manager.as_deref(), Some("alpha"));
}

#[tokio::test]
async fn placed_run_moves_without_link_traffic() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    let reply = handover(&fx.ctx, &params(Some("beta"))).await.unwrap();
    assert_eq!(reply.moved, 1);
    assert_eq!(fx.run(work.id).await.manager.as_deref(), Some("beta"));
    assert!(fx.link.calls().is_empty());
}

#[test]
fn daemon_serves_handover() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&env.paths()).unwrap();
    let e = c
        .call::<_, HandoverReply>("handover", &params(Some("beta")))
        .unwrap_err();
    assert!(
        matches!(e, ClientError::Rpc(ref r) if r.message == "T-1 has no open run"),
        "{e:?}"
    );
}

#[tokio::test]
async fn daemon_moves_a_run() {
    let env = TestEnv::new();
    let db = env.paths().db_path;
    fs::create_dir_all(db.parent().unwrap()).unwrap();
    {
        let store = TursoStore::open(&db, Arc::new(SystemClock)).await.unwrap();
        let run = store
            .insert_run(cli_seed::new_run("demo", "T-1", "/nonexistent/T-1"))
            .await
            .unwrap();
        store.set_run_manager(run.id, Some("alpha")).await.unwrap();
    }
    let _d = env.start_fleetd();
    let mut c = Client::connect(&env.paths()).unwrap();
    let reply: HandoverReply = c.call("handover", &params(Some("beta"))).unwrap();
    assert_eq!(
        reply,
        HandoverReply {
            from: Some("alpha".into()),
            moved: 1
        }
    );
}
