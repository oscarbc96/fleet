//! Relaunch of linked runs on a worker host: hub requests, own relaunches and the signals.
mod fake_store;
mod link_fx;
mod support;

use std::collections::HashSet;
use std::fs;

use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, Signal, SignalBody, SpawnSpec, Spawned,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops::SayOutcome;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewRun, RunRow, Store};
use link_fx::*;

async fn relaunch(
    fx: &Fx,
    from: LaunchRef,
    spec: SpawnSpec,
) -> fleet_orchestrator::Result<Spawned> {
    let call = HostCall::Relaunch {
        from,
        spec: Box::new(spec),
    };
    match fx.call(call).await? {
        HostReply::Spawned(s) => Ok(s),
        other => panic!("unexpected reply {other:?}"),
    }
}

/// What the hub would receive, oldest first.
async fn signals(fx: &Fx) -> Vec<Signal> {
    fx.store
        .link_outbox_head(100, usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .map(|e| {
            let s: Signal = serde_json::from_str(&e.body).unwrap();
            assert_eq!((e.kind.as_str(), &e.uuid), ("signal", &s.uuid));
            assert_eq!(e.launch_id, s.at.launch_id);
            // the outbox age is counted in milliseconds
            assert!(e.created_at > 1_000_000_000_000, "{}", e.created_at);
            s
        })
        .collect()
}

async fn links(fx: &Fx) -> Vec<LinkLaunch> {
    fx.store.link_launches().await.unwrap()
}

/// A liveness pass, as after a daemon restart.
async fn pass(fx: &Fx) {
    Liveness::new()
        .pass(&fx.ctx, &HashSet::new())
        .await
        .unwrap();
}

/// The latest worker of the run dies, as liveness records it.
async fn kill(fx: &Fx) -> RunRow {
    let run = fx.runs().await.remove(0);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::remove_file(fx.t().join("rex/alive").join(l.block_id.unwrap())).unwrap();
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
    run
}

fn launched(s: &Signal) -> (&str, &Spawned) {
    match &s.body {
        SignalBody::Launched { replaces, spawned } => (replaces, spawned),
        other => panic!("not Launched: {other:?}"),
    }
}

#[tokio::test]
async fn hub_relaunch_starts_next_launch() {
    let fx = Fx::new().await;
    let first = fx.spawn(spec(7, 1)).await.unwrap();
    let run_dir = fx.runs().await[0].run_dir.clone();
    let mut s = spec(7, 2);
    s.brief = "again".into();
    // the hub's idea of the worktree does not move the host's
    s.worktree = None;
    let second = relaunch(&fx, at(7, 1), s).await.unwrap();
    assert_eq!(second.cwd, first.cwd);
    assert_eq!(second.window_id, "w2");
    assert!(!fx.t().join("rex/alive/b1").exists());
    let run = fx.runs().await.remove(0);
    assert_eq!(
        (run.state, run.run_dir),
        (RunState::Running, run_dir.clone())
    );
    assert_eq!(
        fs::read_to_string(format!("{run_dir}/brief.md")).unwrap(),
        "again"
    );
    assert_eq!(fx.tabs(), 2);
    assert!(signals(&fx).await.is_empty());
}

#[tokio::test]
async fn hub_relaunch_twice_starts_one() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let (a, b) = tokio::join!(
        relaunch(&fx, at(7, 1), spec(7, 2)),
        relaunch(&fx, at(7, 1), spec(7, 2))
    );
    assert_eq!(a.unwrap(), b.unwrap());
    assert_eq!(fx.tabs(), 2);
}

#[tokio::test]
async fn relaunch_of_an_old_launch_is_refused() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();
    for (from, n) in [(at(7, 1), 3), (at(8, 1), 3), (at(7, 1), 2)] {
        let e = relaunch(&fx, from, spec(7, n)).await;
        // the last one repeats launch 2, which answers as before
        if n == 2 {
            assert_eq!(e.unwrap().window_id, "w2");
        } else {
            assert!(e.is_err());
        }
    }
    assert_eq!(fx.tabs(), 2);
}

#[tokio::test]
async fn dead_worker_relaunches_without_a_queue_pass() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    assert_eq!(fx.tabs(), 2);
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
}

#[tokio::test]
async fn host_relaunch_emits_launched() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1);
    let new = links(&fx).await.pop().unwrap();
    assert_eq!((got[0].at.run, got[0].at.launch_n, new.hub_n), (7, 2, 2));
    assert_eq!(got[0].at.launch_id, new.launch_id);
    let (replaces, spawned) = launched(&got[0]);
    assert_eq!(replaces, at(7, 1).launch_id);
    assert_eq!(spawned.window_id, "w2");
    assert_eq!(spawned.label, "T-1 running Fix the thing");
    assert_eq!(spawned.branch.as_deref(), Some("feat/t-1"));
    assert_eq!(fx.exec.held().await.unwrap()[0].at, got[0].at);
}

#[tokio::test]
async fn say_to_a_dead_linked_run_relaunches_it() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fs::remove_file(fx.t().join("rex/alive/b1")).unwrap();
    let said = fx
        .call(HostCall::Say {
            at: at(7, 1),
            text: "hi".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(&said, HostReply::Said(s) if s.outcome == SayOutcome::InboxedRelaunched),
        "{said:?}"
    );
    assert_eq!(fx.tabs(), 2);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].at.launch_n, 2);
    assert_eq!(launched(&got[0]).0, at(7, 1).launch_id);
}

#[tokio::test]
async fn crash_before_the_tab_opens_recovers() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = kill(&fx).await;
    // the state a crash leaves: requeued, the next link row written, no launch and no tab
    fx.store.requeue_with_params(run.id, "{}", 0).await.unwrap();
    let mut row = links(&fx).await.remove(0);
    row.launch_id = uuid(999);
    row.hub_n = 2;
    row.spawned = None;
    fx.store.insert_link_launch(&row).await.unwrap();
    pass(&fx).await;
    pass(&fx).await;
    assert_eq!(links(&fx).await.len(), 2);
    let launches = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].id, uuid(999));
    assert_eq!(fx.tabs(), 2);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1);
    assert_eq!(
        (got[0].at.launch_n, launched(&got[0]).0),
        (2, at(7, 1).launch_id.as_str())
    );
}

#[tokio::test]
async fn cap_reached_emits_needs_owner_once() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    pass(&fx).await;
    kill(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(
        matches!(&got[1].body, SignalBody::NeedsOwner { reason, .. } if reason == "relaunch_cap"),
        "{:?}",
        got[1].body
    );
    assert_eq!(got[1].at.launch_n, 2);
    assert!(fx.notifier.0.lock().unwrap().is_empty());
    // the host still records it, as for its other owner notices: one event
    let events = fx
        .store
        .events_after(0, Default::default(), 100)
        .await
        .unwrap();
    let capped = events.iter().filter(|e| e.kind == "NEEDS_OWNER").count();
    assert_eq!(capped, 1, "{events:?}");
}

#[tokio::test]
async fn standalone_relaunch_is_unchanged() {
    let fx = Fx::new().await;
    // a run of this machine's own, not placed by any hub, with the files of a real one
    fx.spawn(spec(7, 1)).await.unwrap();
    let linked = fx.runs().await.remove(0);
    let dir = fx.t().join("state/own");
    fs::create_dir_all(&dir).unwrap();
    for f in fs::read_dir(&linked.run_dir).unwrap() {
        let f = f.unwrap();
        if f.path().is_file() {
            fs::copy(f.path(), dir.join(f.file_name())).unwrap();
        }
    }
    let own = fx
        .store
        .insert_run(NewRun {
            requires: Vec::new(),
            project: linked.project.clone(),
            ticket: "T-2".into(),
            kind: linked.kind,
            parent_run: None,
            exec: linked.exec,
            exec_host: None,
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            rex_session: linked.rex_session.clone(),
            run_dir: dir,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    spawn::launch(&fx.ctx, own.id, Cause::Scheduler)
        .await
        .unwrap();
    let l = fx.store.latest_launch(own.id).await.unwrap().unwrap();
    fs::remove_file(fx.t().join("rex/alive").join(l.block_id.unwrap())).unwrap();
    fx.store
        .transition(own.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(own.id, Some("process_exited"))
        .await
        .unwrap();
    pass(&fx).await;
    assert_eq!(
        fx.store.get_run(own.id).await.unwrap().state,
        RunState::Queued
    );
    assert_eq!(links(&fx).await.len(), 1);
    assert!(signals(&fx).await.is_empty());
}

#[tokio::test]
async fn spawn_creates_a_missing_session() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let made = |fx: &Fx| {
        fx.read("rex/calls.log")
            .lines()
            .filter(|l| l.ends_with("--autostart=false new fleet"))
            .count()
    };
    assert_eq!(made(&fx), 1);
    let calls = fx.read("rex/calls.log");
    assert!(
        calls.find(" new fleet").unwrap() < calls.find("window new").unwrap(),
        "{calls}"
    );
    let mut s = spec(8, 1);
    s.ticket = "T-2".into();
    s.worktree = None;
    fx.spawn(s).await.unwrap();
    assert_eq!(made(&fx), 1);
}

#[tokio::test]
async fn run_and_link_rows_are_atomic() {
    let fx = Fx::new().await;
    fx.store.fail_next_linked_before_commit();
    fx.err(spec(7, 1)).await;
    assert!(fx.runs().await.is_empty());
    assert!(links(&fx).await.is_empty());
    fx.spawn(spec(7, 1)).await.unwrap();
    assert_eq!(fx.tabs(), 1);
}
