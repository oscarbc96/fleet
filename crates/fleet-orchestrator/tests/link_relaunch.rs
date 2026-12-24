//! Relaunch of linked runs on a worker host: hub requests, own relaunches and the signals.
mod fake_store;
mod link_fx;
mod support;

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;

use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, Signal, SignalBody, SpawnSpec, Spawned,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops::{SayOutcome, relaunch_or_fail};
use fleet_orchestrator::protocol::RunRef;
use fleet_orchestrator::reconcile::startup;
use fleet_orchestrator::rex::OpenWindow;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, NewRun, RunRow, Store, Verdict};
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
    assert_eq!(links(&fx).await.pop().unwrap().hub_n, 2);
}

/// Launch 1 of hub run 7 is live; launch 2 is recorded, then the host cannot write its inbox.
async fn refused_second() -> Fx {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let inbox = std::path::Path::new(&fx.runs().await[0].run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fs::create_dir(&inbox).unwrap();
    let mut s = spec(7, 2);
    s.inbox = "hello".into();
    fx.err(s).await;
    fs::remove_dir(&inbox).unwrap();
    assert_eq!((links(&fx).await.len(), fx.tabs()), (2, 1));
    fx
}

#[tokio::test]
async fn hub_relaunch_replaces_the_worker_beside_a_launch_that_never_opened() {
    let fx = refused_second().await;
    let s = relaunch(&fx, at(7, 1), spec(7, 3)).await.unwrap();
    assert_eq!(s.window_id, "w2");
    assert!(!fx.t().join("rex/alive/b1").exists());
}

#[tokio::test]
async fn a_launch_stopped_before_it_opened_does_not_end_own_relaunches() {
    let fx = refused_second().await;
    fx.call(HostCall::Stop {
        at: at(7, 2),
        close: Some(Verdict::Abandoned),
        note: None,
    })
    .await
    .unwrap();
    kill(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1);
    // the hub judges it against launch 1, the last one that opened
    assert_eq!(launched(&got[0]).0, at(7, 1).launch_id);
    assert_eq!(got[0].at.launch_n, 2);
    // the stop of launch 2 comes again, then the worker is stopped under its own launch
    let stop = |at| HostCall::Stop {
        at,
        close: Some(Verdict::Pass),
        note: None,
    };
    fx.call(stop(at(7, 2))).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    fx.call(stop(got[0].at.clone())).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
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
    // `next_launch` marks an id of its own before it writes the row
    let own = format!("link_own:{}", row.launch_id);
    fx.store.meta_set(&own, "1").await.unwrap();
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

async fn stop(fx: &Fx, at: LaunchRef) -> fleet_orchestrator::Result<HostReply> {
    fx.call(HostCall::Stop {
        at,
        close: None,
        note: None,
    })
    .await
}

/// Stop and close: the tab goes too.
async fn close(fx: &Fx, at: LaunchRef) -> fleet_orchestrator::Result<HostReply> {
    fx.call(HostCall::Stop {
        at,
        close: Some(Verdict::Stopped),
        note: None,
    })
    .await
}

fn needs_owner(s: &Signal) -> &str {
    match &s.body {
        SignalBody::NeedsOwner { reason, .. } => reason,
        other => panic!("not NeedsOwner: {other:?}"),
    }
}

/// No tab of a closed run is left with a live worker.
async fn no_worker_on_a_closed_run(fx: &Fx) {
    for run in fx.runs().await {
        if run.state != RunState::Closed {
            continue;
        }
        for l in fx.store.list_launches(run.id).await.unwrap() {
            let alive = l
                .block_id
                .is_some_and(|b| fx.t().join("rex/alive").join(b).exists());
            assert!(!alive, "{} still has a worker", run.ticket);
        }
    }
}

#[tokio::test]
async fn relaunch_of_an_unaccepted_project_is_refused() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fx.revoke();
    let mut s = spec(7, 2);
    s.brief = "again".into();
    let e = relaunch(&fx, at(7, 1), s).await.unwrap_err().to_string();
    assert!(e.contains("does not accept work-app"), "{e}");
    let run = fx.runs().await.remove(0);
    let brief = fs::read_to_string(format!("{}/brief.md", run.run_dir)).unwrap();
    assert_eq!((brief.as_str(), fx.tabs()), ("do it", 1));
    assert!(fx.t().join("rex/alive/b1").exists());
    assert_eq!(links(&fx).await.len(), 1);
    stop(&fx, at(7, 1)).await.unwrap();
}

#[tokio::test]
async fn sweep_leaves_an_unaccepted_project_and_tells_the_hub_once() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.revoke();
    for _ in 0..3 {
        pass(&fx).await;
    }
    assert_eq!(fx.tabs(), 1);
    assert_eq!(links(&fx).await.len(), 1);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].at, at(7, 1));
    assert_eq!(needs_owner(&got[0]), "launch_waits");
    stop(&fx, at(7, 1)).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
}

/// The state `enqueue_run` leaves when writing the run dir fails.
async fn half_spawned(fx: &Fx) -> RunRow {
    fx.spawn(spec(7, 1)).await.unwrap();
    let first = fx.runs().await.remove(0);
    stop(fx, at(7, 1)).await.unwrap();
    let new = NewRun {
        requires: Vec::new(),
        project: first.project.clone(),
        ticket: "T-2".into(),
        kind: first.kind,
        parent_run: None,
        exec: first.exec,
        exec_host: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        rex_session: first.rex_session.clone(),
        run_dir: fx.t().join("state/half"),
        priority: 0,
        review_sha: None,
        rounds: None,
        oc_session: None,
    };
    let link = LinkLaunch {
        launch_id: at(8, 1).launch_id,
        local_run: 0,
        hub_run: 8,
        hub_n: 1,
        spawned: None,
        stopped_at: None,
    };
    let run = fx.store.insert_linked_run(new, &link).await.unwrap();
    fx.store
        .transition(run.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    run
}

#[tokio::test]
async fn resend_after_a_failed_run_dir_rebinds_the_launch() {
    let fx = Fx::new().await;
    let dead = half_spawned(&fx).await;
    let mut s = spec(8, 1);
    s.ticket = "T-2".into();
    s.worktree = None;
    fx.spawn(s).await.unwrap();
    let link = links(&fx).await.pop().unwrap();
    assert_ne!(link.local_run, dead.id);
    close(&fx, at(8, 1)).await.unwrap();
    assert!(!fx.t().join("rex/alive/b2").exists());
}

#[tokio::test]
async fn a_launched_run_is_never_rebound() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let first = links(&fx).await.remove(0);
    stop(&fx, at(7, 1)).await.unwrap();
    let mut other = first.clone();
    other.local_run = first.local_run + 50;
    fx.store.insert_link_launch(&other).await.unwrap();
    assert_eq!(links(&fx).await[0].local_run, first.local_run);
}

/// The hub's launch is 1; the host's next one got a tab and was never announced.
async fn unannounced(fx: &Fx) {
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(fx).await;
    fx.store.fail_next_linked_before_commit();
    pass(fx).await;
    assert_eq!(fx.tabs(), 2);
    assert!(signals(fx).await.is_empty());
}

#[tokio::test]
async fn a_failed_announce_is_sent_by_the_next_pass() {
    let fx = Fx::new().await;
    unannounced(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1);
    assert_eq!(
        (got[0].at.launch_n, launched(&got[0]).0),
        (2, at(7, 1).launch_id.as_str())
    );
}

#[tokio::test]
async fn an_unannounced_launch_does_not_skip_a_number() {
    let fx = Fx::new().await;
    unannounced(&fx).await;
    kill(&fx).await;
    pass(&fx).await;
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        (got[0].at.launch_n, launched(&got[0]).0),
        (2, at(7, 1).launch_id.as_str())
    );
}

#[tokio::test]
async fn host_relaunch_after_a_failed_hub_one_takes_the_next_number() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fx.rex("fail_new", true);
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();
    fx.rex("fail_new", false);
    fx.call(HostCall::Say {
        at: at(7, 2),
        text: "hi".into(),
    })
    .await
    .unwrap();
    let got = signals(&fx).await;
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(got[0].at, at(7, 2));
    assert_eq!(needs_owner(&got[0]), "spawn_failed");
    // the hub would go back to launch 1, whose tab was closed for launch 2
    assert_eq!(got[1].at, at(7, 1));
    assert_eq!(needs_owner(&got[1]), "spawn_failed");
    assert_eq!(
        (got[2].at.launch_n, launched(&got[2]).0),
        (3, at(7, 2).launch_id.as_str())
    );
}

#[tokio::test]
async fn the_last_launch_number_is_refused() {
    let fx = Fx::new().await;
    let mut s = spec(7, 1);
    s.at.launch_n = u32::MAX;
    let e = fx.err(s).await;
    assert!(e.contains("refused"), "{e}");
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn rex_outage_holds_the_relaunch_and_costs_no_cap() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("down_new", true);
    for _ in 0..3 {
        pass(&fx).await;
    }
    let run = fx.runs().await.remove(0);
    assert_eq!(run.state, RunState::Queued);
    assert!(run.waiting_reason.is_some());
    assert!(signals(&fx).await.is_empty());
    fx.rex("down_new", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        (got[0].at.launch_n, launched(&got[0]).0),
        (2, at(7, 1).launch_id.as_str())
    );
    // the one dead-worker relaunch of the window is used now, and only now
    kill(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    needs_owner(&signals(&fx).await[1]);
}

#[tokio::test]
async fn hub_can_stop_a_held_relaunch() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("down_new", true);
    pass(&fx).await;
    fx.rex("down_new", false);
    stop(&fx, at(7, 1)).await.unwrap();
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
    assert_eq!(fx.tabs(), 1 + 1);
    assert!(signals(&fx).await.is_empty());
    no_worker_on_a_closed_run(&fx).await;
}

#[tokio::test]
async fn a_failed_host_relaunch_tells_the_hub_once() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("fail_new", true);
    for _ in 0..3 {
        pass(&fx).await;
    }
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].at, at(7, 1));
    assert_eq!(needs_owner(&got[0]), "spawn_failed");
    assert_eq!(local_notices(&fx), 0);
    // the hub can still ask for the next launch: the run was not closed
    fx.rex("fail_new", false);
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Running);
}

/// The hub's launch 2 reached this host, which died before it wrote the launch down.
async fn cut_second(fx: &Fx) -> RunRow {
    let run = fx.runs().await.remove(0);
    let mut row = links(fx).await.remove(0);
    (row.launch_id, row.hub_n, row.spawned) = (at(7, 2).launch_id, 2, None);
    fx.store.insert_link_launch(&row).await.unwrap();
    fx.store.requeue_with_params(run.id, "{}", 0).await.unwrap();
    run
}

#[tokio::test]
async fn own_relaunch_takes_the_unanswered_hub_id_when_no_tab_ever_opened() {
    let fx = Fx::new().await;
    fx.rex("fail_new", true);
    fx.err(spec(7, 1)).await;
    fx.rex("fail_new", false);
    let run = cut_second(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    // the hub waits for launch 2 and knows no other
    assert_eq!(links(&fx).await.len(), 2);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.id, at(7, 2).launch_id);
    let mut held = fx.exec.held().await.unwrap();
    held.retain(|h| h.alive);
    assert_eq!((held.len(), &held[0].at), (1, &at(7, 2)));
}

#[tokio::test]
async fn own_relaunch_beside_an_unanswered_hub_id_replaces_the_launch_that_opened() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    let run = cut_second(&fx).await;
    pass(&fx).await;
    pass(&fx).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_ne!(l.id, at(7, 2).launch_id);
    let got = signals(&fx).await;
    let last = got.last().unwrap();
    assert_eq!((&last.at.launch_id, last.at.launch_n), (&l.id, 2));
    assert_eq!(launched(last).0, at(7, 1).launch_id);
}

#[tokio::test]
async fn late_resend_does_not_replace_a_newer_launch() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    // the state a crash leaves: the row of launch 2, no launch and no tab
    let mut row = links(&fx).await.remove(0);
    (row.launch_id, row.hub_n, row.spawned) = (at(7, 2).launch_id, 2, None);
    fx.store.insert_link_launch(&row).await.unwrap();
    relaunch(&fx, at(7, 2), spec(7, 3)).await.unwrap();
    let tabs = fx.tabs();
    let e = relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();
    assert_eq!(fx.tabs(), tabs, "{e}");
    let mut held = fx.exec.held().await.unwrap();
    held.retain(|h| h.alive);
    assert_eq!((held.len(), &held[0].at), (1, &at(7, 3)));
}

#[tokio::test]
async fn relaunch_with_a_held_account_keeps_the_worker() {
    let fx = Fx::with(&["work-app"], |c| {
        c.accounts.insert(
            "a".into(),
            fleet_orchestrator::config::AccountCfg {
                runtime: "claude".into(),
                ..Default::default()
            },
        );
    })
    .await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let mut s = spec(7, 2);
    s.account = Some("gone".into());
    s.brief = "again".into();
    relaunch(&fx, at(7, 1), s).await.unwrap_err();
    let run = fx.runs().await.remove(0);
    assert_eq!(run.state, RunState::Running);
    let brief = fs::read_to_string(format!("{}/brief.md", run.run_dir)).unwrap();
    assert_eq!(brief, "do it");
    assert!(fx.t().join("rex/alive/b1").exists());
    assert_eq!(links(&fx).await.len(), 1);
}

#[tokio::test]
async fn relaunch_writes_nothing_while_the_run_is_locked() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = fx.runs().await.remove(0);
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let held = lock.lock().await;
    let mut s = spec(7, 2);
    s.brief = "again".into();
    let brief = || fs::read_to_string(format!("{}/brief.md", run.run_dir)).unwrap();
    let mut call = std::pin::pin!(relaunch(&fx, at(7, 1), s));
    let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut call).await;
    assert!(early.is_err());
    assert_eq!(brief(), "do it");
    drop(held);
    call.await.unwrap();
    assert_eq!(brief(), "again");
}

#[tokio::test]
async fn one_unreadable_run_does_not_stop_the_sweep() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    // a link whose run is gone sorts before every real one
    let mut lost = links(&fx).await.remove(0);
    (lost.launch_id, lost.local_run, lost.hub_run) = (uuid(998), -1, 99);
    fx.store.insert_link_launch(&lost).await.unwrap();
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
}

#[tokio::test]
async fn a_failed_cap_is_told_by_the_next_pass() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    pass(&fx).await;
    kill(&fx).await;
    fx.store.fail_next_linked_before_commit();
    let _ = Liveness::new().pass(&fx.ctx, &HashSet::new()).await;
    assert_eq!(signals(&fx).await.len(), 1);
    pass(&fx).await;
    pass(&fx).await;
    let got = signals(&fx).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(needs_owner(&got[1]), "relaunch_cap");
}

#[tokio::test]
async fn stop_racing_a_relaunch_and_the_sweep_leaves_no_worker() {
    for order in 0..3 {
        let fx = Fx::new().await;
        fx.spawn(spec(7, 1)).await.unwrap();
        if order == 2 {
            kill(&fx).await;
        }
        let (a, b) = (close(&fx, at(7, 1)), relaunch(&fx, at(7, 1), spec(7, 2)));
        let _ = match order {
            0 => tokio::join!(a, b, pass(&fx)),
            _ => {
                let (b, a, p) = tokio::join!(b, a, pass(&fx));
                (a, b, p)
            }
        };
        // whichever won, a stop of the launch the hub now holds ends everything
        let at_now = links(&fx).await.pop().unwrap().hub_n;
        let _ = close(&fx, at(7, at_now)).await;
        pass(&fx).await;
        assert_eq!(fx.runs().await[0].state, RunState::Closed, "order {order}");
        no_worker_on_a_closed_run(&fx).await;
    }
}

#[tokio::test]
async fn resend_of_a_held_first_spawn_answers_with_the_launched_run() {
    let fx = Fx::with(&["work-app"], |c| {
        c.accounts.insert(
            "a".into(),
            fleet_orchestrator::config::AccountCfg {
                runtime: "claude".into(),
                ..Default::default()
            },
        );
    })
    .await;
    fx.store.set_account_paused("a", true, 0).await.unwrap();
    fx.err(spec(7, 1)).await;
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    fx.store.set_account_paused("a", false, 0).await.unwrap();
    pass(&fx).await;
    let spawned = fx.spawn(spec(7, 1)).await.unwrap();
    assert_eq!(spawned.window_id, "w1");
    assert_eq!((fx.runs().await.len(), fx.tabs()), (1, 1));
    assert!(signals(&fx).await.is_empty());
}

/// Past any backoff.
fn later(fx: &Fx) {
    fx.clock.advance(std::time::Duration::from_secs(3600));
}

fn local_notices(fx: &Fx) -> usize {
    fx.notifier.0.lock().unwrap().len()
}

/// Tabs with a running process.
fn workers(fx: &Fx) -> usize {
    fs::read_dir(fx.t().join("rex/alive")).unwrap().count()
}

#[tokio::test]
async fn a_lost_open_reply_leads_to_one_worker() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("lost_new", true);
    pass(&fx).await;
    fx.rex("lost_new", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    assert_eq!(workers(&fx), 1);
}

#[tokio::test]
async fn a_tab_left_while_rex_is_gone_is_closed_before_the_next_open() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fs::write(fx.t().join("rex/lost_new"), "down").unwrap();
    pass(&fx).await;
    fx.rex("lost_new", false);
    later(&fx);
    // still gone: nothing opens
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    fx.rex("down", false);
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    assert_eq!(workers(&fx), 1);
}

#[tokio::test]
async fn a_failed_close_is_retried_before_a_new_open() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    // the close of the dead worker's tab works; the one of the tab just opened does not
    fs::write(fx.t().join("rex/lost_new"), "fail_close").unwrap();
    pass(&fx).await;
    fx.rex("lost_new", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    fx.rex("fail_close", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.tabs(), 3);
    assert_eq!(workers(&fx), 1);
}

#[tokio::test]
async fn a_launch_that_waits_for_an_old_tab_tells_the_hub_it_waits() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("fail_close", true);
    for _ in 0..4 {
        pass(&fx).await;
        later(&fx);
    }
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(needs_owner(&got[0]), "launch_waits");
}

#[tokio::test]
async fn a_refused_open_backs_off_and_never_fails_the_run() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("down_new", true);
    pass(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    for _ in 0..4 {
        later(&fx);
        pass(&fx).await;
    }
    assert_eq!(fx.tabs(), 6);
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    assert!(signals(&fx).await.is_empty());
}

#[tokio::test]
async fn opens_with_no_answer_end_failed_with_one_notice() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("lost_new", true);
    for _ in 0..6 {
        pass(&fx).await;
        later(&fx);
    }
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    // the spawn and `relaunch_max` tries
    assert_eq!(fx.tabs(), 1 + 3);
    assert_eq!(workers(&fx), 0);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].at, at(7, 1));
    assert_eq!(needs_owner(&got[0]), "spawn_failed");
    assert_eq!(local_notices(&fx), 0);
}

#[tokio::test]
async fn say_to_a_dead_run_of_an_unaccepted_project_is_refused() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = kill(&fx).await;
    let inbox = std::path::Path::new(&run.run_dir).join("inbox.md");
    let before = fs::read_to_string(&inbox).unwrap_or_default();
    fx.revoke();
    for state in [RunState::Failed, RunState::Queued] {
        if state == RunState::Queued {
            fx.store.requeue_with_params(run.id, "{}", 0).await.unwrap();
        }
        assert_eq!(fx.runs().await[0].state, state);
        let say = HostCall::Say {
            at: at(7, 1),
            text: "hi".into(),
        };
        let e = fx.call(say).await.unwrap_err().to_string();
        assert!(e.contains("refused: vm does not accept work-app"), "{e}");
        assert_eq!(fs::read_to_string(&inbox).unwrap_or_default(), before);
    }
    assert_eq!(fx.tabs(), 1);
    assert_eq!(links(&fx).await.len(), 1);
}

#[tokio::test]
async fn say_to_a_live_worker_of_an_unaccepted_project_is_delivered() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fx.revoke();
    let say = HostCall::Say {
        at: at(7, 1),
        text: "hi".into(),
    };
    match fx.call(say).await.unwrap() {
        HostReply::Said(r) => assert_eq!(r.outcome, SayOutcome::Typed),
        other => panic!("unexpected reply {other:?}"),
    }
}

#[tokio::test]
async fn an_unannounced_launch_does_not_make_a_resend_stale() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    // the hub's launch 2 never opened; the host has a later one of its own, never announced
    let mut row = links(&fx).await.remove(0);
    (row.launch_id, row.hub_n, row.spawned) = (at(7, 2).launch_id, 2, None);
    fx.store.insert_link_launch(&row).await.unwrap();
    (row.launch_id, row.hub_n) = (uuid(999), 3);
    fx.store
        .meta_set(&format!("link_own:{}", row.launch_id), "1")
        .await
        .unwrap();
    fx.store.insert_link_launch(&row).await.unwrap();
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();
}

/// A tab as a launch of this host opens it.
async fn open_tab(fx: &Fx, label: String) {
    fx.ctx
        .term
        .open_window(OpenWindow {
            session: "S-fleet".into(),
            label,
            cwd: "/tmp".into(),
            env: vec![],
            keep_open: false,
            argv: vec!["claude".into()],
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn a_crash_between_open_and_store_leads_to_one_worker() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = kill(&fx).await;
    fx.store.requeue_with_params(run.id, "{}", 0).await.unwrap();
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    let mut row = links(&fx).await.remove(0);
    (row.launch_id, row.hub_n, row.spawned) = (uuid(999), 2, None);
    let own = format!("link_own:{}", uuid(999));
    fx.store.meta_set(&own, "1").await.unwrap();
    fx.store.insert_link_launch(&row).await.unwrap();
    fx.store
        .insert_launch(NewLaunch {
            id: uuid(999),
            run_id: run.id,
            account: None,
            runtime: Some("claude".into()),
            model: None,
            claude_home: None,
            host: None,
        })
        .await
        .unwrap();
    // the tab is open and the daemon dies before it stores the window
    open_tab(&fx, spawn::label("T-1", "spawning", "x")).await;
    startup(
        &fx.ctx.hub,
        fx.ctx.notifier.as_ref(),
        fx.ctx.term.as_ref(),
        fx.ctx.clock.as_ref(),
    )
    .await
    .unwrap();
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();
    assert_eq!(workers(&fx), 1);
}

/// A dead worker whose relaunch opened a tab, lost the reply and could not close the tab.
async fn left_tab(fx: &Fx) {
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(fx).await;
    fs::write(fx.t().join("rex/lost_new"), "fail_close").unwrap();
    pass(fx).await;
    fx.rex("lost_new", false);
}

#[tokio::test]
async fn a_hub_stop_closes_the_left_tab_or_fails() {
    let fx = Fx::new().await;
    left_tab(&fx).await;
    assert!(stop(&fx, at(7, 1)).await.is_err());
    // the hub asks again: still not ok while Rex cannot close it
    assert!(stop(&fx, at(7, 1)).await.is_err());
    fx.rex("fail_close", false);
    stop(&fx, at(7, 1)).await.unwrap();
    assert_eq!(workers(&fx), 0);
}

#[tokio::test]
async fn a_local_close_closes_the_left_tab() {
    let fx = Fx::new().await;
    left_tab(&fx).await;
    fx.rex("fail_close", false);
    let run = fx.runs().await.remove(0);
    let r = RunRef {
        project: run.project,
        ticket: run.ticket,
        kind: run.kind,
    };
    fleet_orchestrator::ops::close(&fx.ctx, &r, Verdict::Stopped, None)
        .await
        .unwrap();
    assert_eq!(workers(&fx), 0);
}

#[tokio::test]
async fn a_hub_stop_closes_the_tab_left_at_the_open_limit() {
    let fx = Fx::with(&["work-app"], |c| c.liveness.relaunch_max = 1).await;
    left_tab(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    assert_eq!(workers(&fx), 1);
    fx.rex("fail_close", false);
    stop(&fx, at(7, 1)).await.unwrap();
    assert_eq!(workers(&fx), 0);
}

#[tokio::test]
async fn a_second_failed_episode_is_told() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    fx.rex("fail_new", true);
    pass(&fx).await;
    fx.rex("fail_new", false);
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();
    kill(&fx).await;
    fx.rex("fail_new", true);
    pass(&fx).await;
    let got = signals(&fx).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!((got[0].at.launch_n, got[1].at.launch_n), (1, 2));
}

#[tokio::test]
async fn a_host_side_relaunch_of_an_unaccepted_project_fails_the_run() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = fx.runs().await.remove(0);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::remove_file(fx.t().join("rex/alive").join(l.block_id.unwrap())).unwrap();
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.revoke();
    let r = RunRef {
        project: run.project,
        ticket: run.ticket,
        kind: run.kind,
    };
    // what the checks runner does on red CI of a run in review
    let Err(e) = relaunch_or_fail(&fx.ctx, &r, &Default::default()).await else {
        panic!("not refused");
    };
    assert!(e.to_string().contains("does not accept"), "{e}");
    assert_eq!(fx.tabs(), 1);
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    assert_eq!(signals(&fx).await.len(), 1);
    assert_eq!(local_notices(&fx), 0);
}

#[tokio::test]
async fn a_left_tab_that_never_closes_is_told_once() {
    let fx = Fx::new().await;
    left_tab(&fx).await;
    for _ in 0..12 {
        later(&fx);
        pass(&fx).await;
    }
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    assert_eq!(fx.tabs(), 2);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(matches!(got[0].body, SignalBody::NeedsOwner { .. }));
}

#[tokio::test]
async fn unreadable_resume_records_hold_the_open() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    kill(&fx).await;
    // a tab of the ticket whose label alone does not say whose it is
    open_tab(&fx, "T-1 running x".into()).await;
    fx.rex("fail_records", true);
    fx.rex("lost_new", true);
    pass(&fx).await;
    let tabs = fx.tabs();
    fx.rex("lost_new", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.tabs(), tabs);
    assert_eq!(fx.runs().await[0].state, RunState::Queued);
    fx.rex("fail_records", false);
    later(&fx);
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
}

/// A run of the hub whose Rex session is gone gets the configured one, never a session labelled
/// with the old id.
#[tokio::test]
async fn relaunch_after_the_session_is_gone_resolves_the_label_again() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = fx.runs().await.remove(0);
    fx.store
        .set_run_rex_session(run.id, "session:gone")
        .await
        .unwrap();
    fs::remove_file(fx.t().join("rex/sessions/fleet")).unwrap();
    fs::write(fx.t().join("rex/calls.log"), "").unwrap();

    let s = relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();

    let calls = fx.read("rex/calls.log");
    let new: Vec<&str> = calls
        .lines()
        .filter_map(|l| l.split_once("=false new ").map(|(_, name)| name))
        .collect();
    assert_eq!(new, ["fleet"], "{calls}");
    assert_eq!(s.session, "S-fleet");
    assert_eq!(fx.runs().await[0].rex_session.as_deref(), Some("S-fleet"));
}

/// Rex loses the run's session, its tabs included: the next launch takes another one.
async fn lose_session(fx: &Fx) {
    let run = fx.runs().await.remove(0);
    fx.store
        .set_run_rex_session(run.id, "session:gone")
        .await
        .unwrap();
    fs::remove_file(fx.t().join("rex/sessions/fleet")).unwrap();
    fs::remove_file(fx.t().join("rex/alive/b1")).unwrap();
}

/// A relaunch whose `window new` reply is lost.
async fn lost_reply_relaunch(gone: bool) {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    if gone {
        lose_session(&fx).await;
    }
    fx.rex("lost_new", true);
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    assert_eq!(workers(&fx), 0, "{}", fx.read("rex/calls.log"));
}

/// A relaunch that fails after the new tab's window id is known.
async fn late_failure_relaunch(gone: bool) {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    if gone {
        lose_session(&fx).await;
    }
    // `meta.json` cannot be written once the tab is open
    let meta = std::path::Path::new(&fx.runs().await[0].run_dir).join("meta.json");
    let hook = fx.t().join("rex/on_window");
    let script = format!("#!/bin/sh\nrm -f '{0}'\nmkdir -p '{0}'\n", meta.display());
    fs::write(&hook, script).unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();

    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();

    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    let calls = fx.read("rex/calls.log");
    assert_eq!(fx.tabs(), 2, "{calls}");
    assert_eq!(workers(&fx), 0, "{calls}");
}

#[tokio::test]
async fn a_lost_open_reply_in_a_replaced_session_leaves_no_worker() {
    lost_reply_relaunch(true).await;
}

#[tokio::test]
async fn a_late_failure_in_a_replaced_session_closes_the_new_tab() {
    late_failure_relaunch(true).await;
}

#[tokio::test]
async fn a_failed_relaunch_in_the_stored_session_leaves_no_worker() {
    lost_reply_relaunch(false).await;
    late_failure_relaunch(false).await;
}

/// A label stored by an earlier version is replaced by the host's one, never created.
#[tokio::test]
async fn a_stored_session_label_is_replaced_by_the_hosts_own() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = kill(&fx).await;
    fx.store
        .set_run_rex_session(run.id, "stale-label")
        .await
        .unwrap();

    let s = fx.spawn(spec(7, 2)).await.unwrap();

    let calls = fx.read("rex/calls.log");
    assert!(!calls.contains("new stale-label"), "{calls}");
    assert_eq!(s.session, "S-fleet");
    assert_eq!(fx.runs().await[0].rex_session.as_deref(), Some("S-fleet"));
}
