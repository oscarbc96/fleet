//! Relaunch of linked runs on a worker host: hub requests, own relaunches and the signals.
mod fake_store;
mod link_fx;
mod move_fx;
mod queue_fx;
mod support;

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;

use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, Signal, SignalBody, SpawnSpec, Spawned,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops::{self, SayOutcome, relaunch_or_fail};
use fleet_orchestrator::protocol::RunRef;
use fleet_orchestrator::reconcile::startup;
use fleet_orchestrator::rex::OpenWindow;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, NewRun, RunRow, Store, Verdict};
use link_fx::*;
use move_fx::{Moves, at_of, opened, opened_on, run_ref, sent};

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

const REBASING: &str = "the worktree is stopped in a rebase of its branch";

/// Launch `n` of hub run 9: a review of `sha` in the worktree of hub run 7.
fn reviewer(n: u32, sha: &str) -> SpawnSpec {
    SpawnSpec {
        at: at(9, n),
        kind: fleet_orchestrator::paths::RunKind::Review,
        review_sha: Some(sha.into()),
        worktree: None,
        reuse_run: Some(7),
        ..spec(9, n)
    }
}

/// A work run and its reviewer, then a rebase that stops in their worktree.
async fn reviewed_then_rebased() -> (Fx, String, String) {
    let fx = Fx::new().await;
    let work = fx.spawn(spec(7, 1)).await.unwrap();
    let cwd = std::path::PathBuf::from(&work.cwd);
    let before = git(&cwd, &["rev-parse", "HEAD"]);
    fx.spawn(reviewer(1, &before)).await.unwrap();
    stop_rebase(&cwd);
    let half = git(&cwd, &["rev-parse", "HEAD"]);
    (fx, work.cwd, half)
}

#[tokio::test]
async fn a_hub_relaunch_opens_no_reviewer_in_a_stopped_rebase() {
    let (fx, cwd, half) = reviewed_then_rebased().await;
    let cwd = std::path::Path::new(&cwd);
    // its worker still runs: the refusal says so, by either call
    let alive = format!("{REBASING}; its worker still runs");
    let e = relaunch(&fx, at(9, 1), reviewer(2, &half)).await;
    let e = e.unwrap_err().to_string();
    assert!(e.ends_with(&alive), "{e}");
    let e = fx.err(reviewer(2, &half)).await;
    assert!(e.ends_with(&alive), "{e}");

    fs::remove_file(fx.t().join("rex/alive/b2")).unwrap();
    let e = relaunch(&fx, at(9, 1), reviewer(3, &half)).await;
    let e = e.unwrap_err().to_string();
    assert!(e.ends_with(REBASING), "{e}");
    assert_eq!(fx.tabs(), 2);

    git(cwd, &["commit", "-q", "--allow-empty", "-m", "rest"]);
    git(cwd, &["rebase", "--continue"]);
    let head = git(cwd, &["rev-parse", "HEAD"]);
    let e = relaunch(&fx, at(9, 1), reviewer(4, &half)).await;
    let e = e.unwrap_err().to_string();
    assert!(
        e.ends_with(&format!("the worktree is now at {head}")),
        "{e}"
    );
    relaunch(&fx, at(9, 1), reviewer(5, &head)).await.unwrap();
    assert_eq!(fx.tabs(), 3);
}

#[tokio::test]
async fn the_hosts_own_relaunch_of_a_reviewer_waits_for_the_rebase() {
    let (fx, cwd, _) = reviewed_then_rebased().await;
    let cwd = std::path::Path::new(&cwd);
    let id = fx
        .runs()
        .await
        .iter()
        .find(|r| r.parent_run.is_some())
        .unwrap()
        .id;
    fs::remove_file(fx.t().join("rex/alive/b2")).unwrap();
    fx.store
        .transition(id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(id, Some("process_exited"))
        .await
        .unwrap();
    for _ in 0..3 {
        pass(&fx).await;
    }
    let run = fx.store.get_run(id).await.unwrap();
    assert_eq!(run.state, RunState::Queued);
    let why = run.waiting_reason.unwrap();
    assert!(why.contains("stopped in a rebase"), "{why}");
    // no launch was tried, and the hub heard once
    assert_eq!(fx.store.list_launches(id).await.unwrap().len(), 1);
    assert_eq!(fx.tabs(), 2);
    let got = signals(&fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(
        matches!(&got[0].body, SignalBody::NeedsOwner { text, .. } if text.contains("rebase")),
        "{got:?}"
    );

    git(cwd, &["commit", "-q", "--allow-empty", "-m", "rest"]);
    git(cwd, &["rebase", "--continue"]);
    // back on the commit under review
    git(cwd, &["reset", "-q", "--hard", "HEAD~2"]);
    pass(&fx).await;
    assert_eq!(fx.store.get_run(id).await.unwrap().state, RunState::Running);
    assert_eq!(fx.tabs(), 3);
}

/// End the rebase that stopped in `cwd`; returns the head it leaves.
fn finish_rebase(cwd: &std::path::Path) -> String {
    git(cwd, &["commit", "-q", "--allow-empty", "-m", "rest"]);
    git(cwd, &["rebase", "--continue"]);
    git(cwd, &["rev-parse", "HEAD"])
}

/// A live reviewer read the old commit: its hub must not give its run another one.
#[tokio::test]
async fn a_moved_refusal_says_that_a_live_reviewer_still_runs() {
    let (fx, cwd, half) = reviewed_then_rebased().await;
    // the host sees the rebase while it is stopped
    relaunch(&fx, at(9, 1), reviewer(2, &half))
        .await
        .unwrap_err();
    let head = finish_rebase(std::path::Path::new(&cwd));
    let e = relaunch(&fx, at(9, 1), reviewer(3, &half)).await;
    let e = e.unwrap_err().to_string();
    let want = format!("the worktree is now at {head}; its worker still runs");
    assert!(e.ends_with(&want), "{e}");
}

#[tokio::test]
async fn a_reviewer_rex_cannot_answer_for_counts_as_running() {
    let (fx, _, half) = reviewed_then_rebased().await;
    fs::create_dir_all(fx.t().join("rex/procfail")).unwrap();
    fs::write(fx.t().join("rex/procfail/b2"), "4").unwrap();
    let e = relaunch(&fx, at(9, 1), reviewer(2, &half)).await;
    let e = e.unwrap_err().to_string();
    let want = format!("{REBASING}; its worker still runs");
    assert!(e.ends_with(&want), "{e}");
}

/// The host's own relaunch opens no reviewer on a commit it was not asked about: the hub is
/// told the new head, and its relaunch opens it.
#[tokio::test]
async fn the_hosts_own_relaunch_reports_a_moved_head() {
    let (fx, cwd, _) = reviewed_then_rebased().await;
    let cwd = std::path::Path::new(&cwd);
    let id = fx
        .runs()
        .await
        .iter()
        .find(|r| r.parent_run.is_some())
        .unwrap()
        .id;
    let die = |block: &'static str| {
        let fx = &fx;
        async move {
            fs::remove_file(fx.t().join("rex/alive").join(block)).unwrap();
            fx.store
                .transition(id, RunState::Failed, Cause::Daemon, Some("died".into()))
                .await
                .unwrap();
            fx.store
                .set_fail_kind(id, Some("process_exited"))
                .await
                .unwrap();
        }
    };
    die("b2").await;
    // the rebase is seen while it is stopped
    pass(&fx).await;
    let head = finish_rebase(cwd);
    for _ in 0..3 {
        pass(&fx).await;
    }
    assert_eq!(fx.tabs(), 2);
    assert_eq!(fx.store.get_run(id).await.unwrap().state, RunState::Queued);
    let moved = format!("the worktree is now at {head}");
    let got = signals(&fx).await;
    let told = got.iter().filter(
        |s| matches!(&s.body, SignalBody::NeedsOwner { text, .. } if text.ends_with(&moved)),
    );
    assert_eq!(told.count(), 1, "{got:?}");

    relaunch(&fx, at(9, 1), reviewer(2, &head)).await.unwrap();
    assert_eq!(fx.tabs(), 3);
    // the host's own relaunch knows the commit the hub sent last
    die("b3").await;
    pass(&fx).await;
    pass(&fx).await;
    assert_eq!(fx.tabs(), 4);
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
async fn text_of_a_launch_that_fails_waits_for_the_next_one() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fx.rex("fail_new", true);
    let mut second = spec(7, 2);
    second.inbox = "use the new name\n".into();
    relaunch(&fx, at(7, 1), second).await.unwrap_err();
    let run = fx.runs().await.remove(0);
    assert_eq!(run.state, RunState::Failed);
    let file = |n: &str| fs::read_to_string(format!("{}/{n}", run.run_dir)).unwrap_or_default();
    assert!(file("inbox.md").contains("use the new name"));
    abandon(&fx, at(7, 2)).await;
    fx.rex("fail_new", false);
    relaunch(&fx, at(7, 2), spec(7, 3)).await.unwrap();
    let run = fx.runs().await.into_iter().max_by_key(|r| r.id).unwrap();
    let file = |n: &str| fs::read_to_string(format!("{}/{n}", run.run_dir)).unwrap_or_default();
    assert_eq!(run.state, RunState::Running);
    assert_eq!(file("inbox.md"), "");
    assert!(file("inbox.now.md").contains("use the new name"));
}

#[tokio::test]
async fn unread_text_of_a_closed_run_reaches_the_next_attempt_once() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let first = fx.runs().await.remove(0);
    fs::write(format!("{}/inbox.md", first.run_dir), "HELD TEXT\n").unwrap();
    fx.rex("fail_new", true);
    relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();
    abandon(&fx, at(7, 2)).await;
    fx.rex("fail_new", false);
    relaunch(&fx, at(7, 2), spec(7, 3)).await.unwrap();
    let next = fx.runs().await.into_iter().max_by_key(|r| r.id).unwrap();
    assert_ne!(next.run_dir, first.run_dir);
    assert_eq!(next.state, RunState::Running);
    let got: String = ["inbox.md", "inbox.now.md"]
        .iter()
        .map(|n| fs::read_to_string(format!("{}/{n}", next.run_dir)).unwrap_or_default())
        .collect();
    assert_eq!(got.matches("HELD TEXT").count(), 1, "{got:?}");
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

/// Launch 1 of hub run 7 died, and launch 2 is held for lack of an account. The account is back.
async fn held_second() -> Fx {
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
    kill(&fx).await;
    fx.store.set_account_paused("a", true, 0).await.unwrap();
    let e = relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap_err();
    assert!(e.to_string().contains("did not start"), "{e}");
    fx.store.set_account_paused("a", false, 0).await.unwrap();
    fx
}

/// The hub was told that launch 1 has no worker any more, and of no other launch.
async fn only_the_dead_worker_is_told(fx: &Fx) {
    let got = signals(fx).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].at, at(7, 1));
    assert_eq!(needs_owner(&got[0]), "spawn_failed");
}

/// The hub gives up launch 2: it was refused.
async fn abandon(fx: &Fx, at: LaunchRef) {
    fx.call(HostCall::Stop {
        at,
        close: Some(Verdict::Abandoned),
        note: None,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_held_relaunch_the_hub_gave_up_never_starts_by_itself() {
    let fx = held_second().await;
    abandon(&fx, at(7, 2)).await;
    pass(&fx).await;
    later(&fx);
    pass(&fx).await;
    assert_eq!((fx.tabs(), workers(&fx)), (1, 0));
    only_the_dead_worker_is_told(&fx).await;
    assert_eq!(local_notices(&fx), 0);
    // the hub's stop of launch 1 still finds it
    close(&fx, at(7, 1)).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
}

#[tokio::test]
async fn a_held_relaunch_never_starts_before_the_hub_stops_it() {
    let fx = held_second().await;
    pass(&fx).await;
    later(&fx);
    pass(&fx).await;
    assert_eq!((fx.tabs(), workers(&fx)), (1, 0));
    only_the_dead_worker_is_told(&fx).await;
}

#[tokio::test]
async fn the_hub_relaunches_after_a_held_launch_it_gave_up() {
    let fx = held_second().await;
    abandon(&fx, at(7, 2)).await;
    relaunch(&fx, at(7, 1), spec(7, 3)).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    // the stop of launch 2 comes again
    abandon(&fx, at(7, 2)).await;
    pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    assert_eq!((fx.tabs(), workers(&fx)), (2, 1));
    assert_eq!(fx.exec.held().await.unwrap()[0].at, at(7, 3));
}

#[tokio::test]
async fn a_late_stop_of_a_held_launch_leaves_the_newer_held_one() {
    let fx = held_second().await;
    fx.store.set_account_paused("a", true, 0).await.unwrap();
    relaunch(&fx, at(7, 1), spec(7, 3)).await.unwrap_err();
    fx.store.set_account_paused("a", false, 0).await.unwrap();
    abandon(&fx, at(7, 2)).await;
    // the hub sends launch 3 again
    relaunch(&fx, at(7, 1), spec(7, 3)).await.unwrap();
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    assert_eq!(fx.exec.held().await.unwrap()[0].at, at(7, 3));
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

const LEFT: &str = "unpushed work on vm stays there: /home/w/side-app";

fn stopped() -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Stopped { tokens: None })
}

#[tokio::test]
async fn relaunch_local_after_host_down() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    fx.push("feature-x", "pushed.txt");
    fx.link.away("vm", "host vm down");

    let out = fx.relaunch_to(&run, "local").await.unwrap();

    assert!(out.notes.contains(&LEFT.to_owned()), "{:?}", out.notes);
    assert!(
        out.notes.iter().any(|n| n.contains("may still run")),
        "{:?}",
        out.notes
    );
    let moved = fx.run(run.id).await;
    assert_eq!((moved.state, moved.host), (RunState::Running, None));
    // from the pushed branch
    let cwd = fx.t().join("side-app-wt-feature-x");
    assert_eq!(moved.cwd.as_deref(), cwd.to_str());
    assert!(cwd.join("pushed.txt").exists());
    let l = fx.launches(run.id).await;
    assert_eq!(l.len(), 2);
    assert_eq!((l[1].n, l[1].host.as_deref()), (2, None));
    assert_eq!(l[0].verdict, Some(Verdict::Relaunched));
    assert!(l[0].ended_at.is_some() && l[1].ended_at.is_none());
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("may still run"), "{told:?}");
    // its stop waits for the host
    let owed = ops::owed_stops(&fx.ctx, "vm").await.unwrap();
    assert_eq!(owed.len(), 1);
    assert_eq!(
        (&owed[0].launch, owed[0].close),
        (&l[0].id, Verdict::Relaunched)
    );

    fx.link.back("vm");
    fx.exited("vm", at_of(&run, &l[0])).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(fx.launches(run.id).await[1], l[1]);
    assert_eq!(fx.launches(run.id).await[0].verdict, l[0].verdict);
}

#[tokio::test]
async fn relaunch_to_another_host() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    fx.push("feature-x", "pushed.txt");
    fx.link.answer("stop", stopped());
    fx.link.answer("spawn", opened("/srv/side-app"));

    let out = fx.relaunch_to(&run, "vm2").await.unwrap();

    assert_eq!(out.notes, [LEFT]);
    let moved = fx.state(run.id, RunState::Running).await;
    assert_eq!(moved.host.as_deref(), Some("vm2"));
    let calls = fx.link.calls();
    assert_eq!(calls.len(), 3, "{calls:?}");
    let l = fx.launches(run.id).await;
    assert_eq!(calls[1].0, "vm");
    assert!(
        matches!(&calls[1].1, HostCall::Stop { at, close: Some(Verdict::Relaunched), .. }
            if at.launch_id == l[0].id)
    );
    assert_eq!(calls[2].0, "vm2");
    let s = sent(&calls[2].1);
    assert_eq!(s.at.launch_n, 2);
    assert_eq!(s.worktree.as_ref().unwrap().branch, "feature-x");
    assert_eq!((l.len(), l[1].host.as_deref()), (2, Some("vm2")));
    assert_eq!(l[0].verdict, Some(Verdict::Relaunched));
    assert!(ops::owed_stops(&fx.ctx, "vm").await.unwrap().is_empty());
    assert_eq!(fx.rex_calls(), "");
    assert!(fx.needs_owner().await.is_empty());
}

/// Nothing about the run or its hosts changed.
async fn unmoved(fx: &Moves, before: &RunRow) {
    assert_eq!(&fx.run(before.id).await, before);
    let l = fx.launches(before.id).await;
    assert_eq!((l.len(), l[0].ended_at), (1, None));
    assert_eq!(fx.link.calls().len(), 1);
    assert_eq!(fx.rex_calls(), "");
    assert!(ops::owed_stops(&fx.ctx, "vm").await.unwrap().is_empty());
}

#[tokio::test]
async fn relaunch_host_respects_accept_and_not_hosts() {
    type Edit = fn(&mut fleet_orchestrator::placement::WorkerHost);
    let cases: [(Edit, &str); 4] = [
        (
            |w| w.cfg.accept = vec!["work-*".into()],
            "vm2 does not accept side-app",
        ),
        (|w| w.draining = true, "vm2 draining"),
        (
            |w| w.beat.as_mut().unwrap().runtimes.clear(),
            "vm2 lacks claude",
        ),
        (
            |w| w.state = fleet_orchestrator::placement::HostState::Down,
            "vm2 down",
        ),
    ];
    for (edit, want) in cases {
        let fx = Moves::with(edit).await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        let e = fx.refused(&run, "vm2").await;
        assert!(e.contains(want), "{e}");
        unmoved(&fx, &run).await;
    }

    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    fx.push("feature-x", "pushed.txt");
    fx.edit(|c| c.requires.not_hosts = vec!["vm2".into(), "local".into()]);
    for host in ["vm2", "local", "mac"] {
        let e = fx.refused(&run, host).await;
        assert!(
            e.contains(&format!("{host} is excluded by requires.not_hosts")),
            "{e}"
        );
    }
    fx.edit(|c| {
        c.requires.not_hosts.clear();
        c.requires.hosts = Some(vec!["vm".into()]);
    });
    for host in ["vm2", "local"] {
        let e = fx.refused(&run, host).await;
        assert!(
            e.contains(&format!("{host} is not in requires.hosts")),
            "{e}"
        );
    }
    unmoved(&fx, &run).await;
}

#[tokio::test]
async fn relaunch_unpushed_branch_is_refused() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    // refs of this clone and a remote branch that only ends in the name prove nothing
    git(&fx.project.root, &["branch", "feature-x"]);
    git(
        &fx.project.root,
        &["update-ref", "refs/remotes/origin/feature-x", "HEAD"],
    );
    fx.push("old/feature-x", "other.txt");
    for host in ["local", "vm2"] {
        let e = fx.refused(&run, host).await;
        assert!(e.contains("feature-x was never pushed"), "{e}");
        assert!(e.contains("vm in /home/w/side-app"), "{e}");
    }
    unmoved(&fx, &run).await;

    // no answer from the remote is not "never pushed"
    fs::remove_file(fx.t().join("ssh")).unwrap();
    let e = fx.refused(&run, "local").await;
    assert!(
        e.contains("cannot check") && !e.contains("never pushed"),
        "{e}"
    );
    unmoved(&fx, &run).await;
}

#[tokio::test]
async fn relaunch_unknown_host_is_refused() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    fx.push("feature-x", "pushed.txt");
    let e = fx.refused(&run, "nowhere").await;
    assert!(e.contains("nowhere is not a worker host"), "{e}");
    unmoved(&fx, &run).await;
}

#[tokio::test]
async fn relaunch_moves_waiting_text_once() {
    for host in ["local", "vm2"] {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        // the old host keeps this one in its own inbox
        fx.link.answer(
            "say",
            Ok(HostReply::Said(ops::SayResult {
                outcome: SayOutcome::Inboxed,
                message: "busy".into(),
            })),
        );
        ops::say(&fx.ctx, &run_ref(&run), "sent before")
            .await
            .unwrap();
        fx.say_later(&run, "still waiting\n");
        fx.link.answer("stop", stopped());
        if host == "vm2" {
            fx.link.answer("spawn", opened("/srv/side-app"));
        }
        let out = fx.relaunch_to(&run, host).await.unwrap();
        let run = fx.state(run.id, RunState::Running).await;

        let unread: Vec<_> = out.notes.iter().filter(|n| n.contains("unread")).collect();
        assert_eq!(unread.len(), 1, "{:?}", out.notes);
        assert!(unread[0].contains("inbox.carried.md"), "{unread:?}");
        assert!(fx.file(&run, "inbox.carried.md").contains("sent before"));
        assert_eq!(fx.file(&run, "inbox.md"), "");
        if host == "vm2" {
            let calls = fx.link.calls();
            assert_eq!(sent(&calls.last().unwrap().1).inbox, "still waiting\n");
            let carried = fx.file(&run, "inbox.carried.md");
            assert_eq!(carried.matches("still waiting").count(), 1, "{carried}");
            assert_eq!(fx.file(&run, "inbox.now.md"), "");
        } else {
            assert_eq!(fx.file(&run, "inbox.now.md"), "still waiting\n");
        }
    }
}

#[tokio::test]
async fn old_stop_refused_still_moves_and_tells_owner() {
    use fleet_orchestrator::Error;
    for reply in [
        Error::HostRefused("host vm: no\u{1b}[2J way".into()),
        Error::HostUnclear("stop: timed out".into()),
    ] {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        fx.link.answer("stop", Err(reply));

        let out = fx.relaunch_to(&run, "local").await.unwrap();

        let moved = fx.run(run.id).await;
        assert_eq!((moved.state, moved.host), (RunState::Running, None));
        assert_eq!(fx.launches(run.id).await[1].n, 2);
        let told = fx.needs_owner().await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("may still run"), "{told:?}");
        assert!(out.notes.contains(&LEFT.to_owned()));
        assert!(out.notes.iter().any(|n| n.contains("may still run")));
        assert!(!told[0].contains('\u{1b}'));
        assert!(out.notes.iter().all(|n| !n.contains('\u{1b}')));
        // and the stop goes out again when the host is back
        assert_eq!(ops::owed_stops(&fx.ctx, "vm").await.unwrap().len(), 1);
    }
}

/// A `say` waits for the run lock while `relaunch --host` moves the run from the hub to `vm`.
#[tokio::test]
async fn say_behind_a_move_reaches_the_new_host_once() {
    for state in ["idle", "busy", "dead"] {
        let fx = Moves::new().await;
        let run = fx.queued().await;
        spawn::start(&fx.ctx, run.id).await.unwrap();
        let run = fx.state(run.id, RunState::Running).await;
        match state {
            "busy" => {
                fs::write(fx.t().join("rex/screen.b1"), "\u{273b} Working\u{2026}\n").unwrap()
            }
            "dead" => fs::remove_file(fx.t().join("rex/alive/b1")).unwrap(),
            _ => {}
        }
        fx.link.answer("spawn", opened("/home/w/side-app"));
        let typed = ops::SayResult {
            outcome: SayOutcome::Typed,
            message: "sent".into(),
        };
        fx.link.answer("say", Ok(HostReply::Said(typed)));
        let lock = fx.ctx.run_locks.lock_for(run.id);
        let held = lock.lock().await;
        let r = run_ref(&run);
        // both wait for the lock, the move first
        let (moved, said, ()) = tokio::join!(
            fx.relaunch_to(&run, "vm"),
            async {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let say = ops::say(&fx.ctx, &r, "later please");
                tokio::time::timeout(std::time::Duration::from_secs(60), say).await
            },
            async {
                tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
                drop(held);
            }
        );
        moved.unwrap();
        said.expect("no deadlock").unwrap();
        fx.state(run.id, RunState::Running).await;
        // sent at once, or by the launch reply when the launch was still on its way
        let says = || {
            let calls = fx.link.calls().into_iter();
            calls
                .filter(|(h, c)| {
                    h == "vm"
                        && matches!(c, HostCall::Say { text, .. } if text.contains("later please"))
                })
                .count()
        };
        for _ in 0..support::polls(10) {
            if says() > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(says(), 1, "{state}: {:?}", fx.link.calls());
        // the reply that sent it empties the inbox under this lock
        drop(lock.lock().await);
        let after = fx.run(run.id).await;
        assert_eq!(after.host.as_deref(), Some("vm"), "{state}");
        let l = fx.launches(run.id).await;
        assert_eq!((l.len(), l[1].host.as_deref()), (2, Some("vm")), "{state}");
        assert!(
            !fx.file(&run, "inbox.md").contains("later please"),
            "{state}"
        );
        assert!(!fx.rex_calls().contains("later please"), "{state}");
    }
}

#[tokio::test]
async fn a_lost_old_host_does_not_block_a_move_to_another_host() {
    use fleet_orchestrator::Error;
    for reply in [
        None,
        Some(Error::HostRefused("host vm: no".into())),
        Some(Error::HostUnclear("stop: timed out".into())),
    ] {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        match reply {
            Some(e) => fx.link.answer("stop", Err(e)),
            None => fx.link.away("vm", "host vm down"),
        }
        fx.link.answer("spawn", opened("/srv/side-app"));

        let out = fx.relaunch_to(&run, "vm2").await.unwrap();

        let moved = fx.state(run.id, RunState::Running).await;
        assert_eq!(moved.host.as_deref(), Some("vm2"));
        assert_eq!(fx.launches(run.id).await.len(), 2);
        assert!(out.notes.contains(&LEFT.to_owned()), "{:?}", out.notes);
        assert!(out.notes.iter().any(|n| n.contains("may still run")));
        let told = fx.needs_owner().await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("may still run"), "{told:?}");
        assert_eq!(ops::owed_stops(&fx.ctx, "vm").await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn standalone_relaunch_unchanged() {
    // without --host nothing new goes over the wire
    let p = fleet_orchestrator::protocol::RelaunchParams {
        run: RunRef {
            project: "side-app".into(),
            ticket: "SIDE-1".into(),
            kind: fleet_orchestrator::paths::RunKind::Work,
        },
        replace: true,
        if_open: false,
        overrides: Default::default(),
        force: false,
        host: None,
    };
    let sent = serde_json::to_value(&p).unwrap();
    assert!(sent.get("host").is_none(), "{sent}");

    // a running run on the hub: refused without --replace, else the same worktree and session
    let fx = Moves::new().await;
    fx.edit(|c| c.requires.hosts = None);
    let run = fx.queued().await;
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = fx.state(run.id, RunState::Running).await;
    let o = Default::default();
    let e = ops::relaunch_manual(&fx.ctx, &run_ref(&run), false, false, &o, false)
        .await
        .err()
        .unwrap();
    assert_eq!(
        e.to_string(),
        "SIDE-1 is running: pass --replace to close its tab and start a new launch"
    );
    ops::relaunch_manual(&fx.ctx, &run_ref(&run), true, false, &o, false)
        .await
        .unwrap();
    let after = fx.run(run.id).await;
    assert_eq!((after.state, &after.cwd), (RunState::Running, &run.cwd));
    assert_eq!(fx.launches(run.id).await.len(), 2);
    assert!(fx.link.calls().is_empty());
    assert!(fx.needs_owner().await.is_empty());
}

/// The run goes back to a host that has an older copy of its branch.
#[tokio::test]
async fn a_run_that_returns_starts_from_the_pushed_branch() {
    let fx = Fx::new().await;
    let first = fx.spawn(spec(7, 1)).await.unwrap();
    let dir = std::path::PathBuf::from(&first.cwd);
    fx.call(HostCall::Stop {
        at: at(7, 1),
        close: Some(Verdict::Relaunched),
        note: None,
    })
    .await
    .unwrap();
    // the branch went on elsewhere
    let bare = fx.t().join("remotes/acme/work-app.git");
    let other = fx.t().join("other");
    git(
        &fx.t(),
        &[
            "clone",
            "-q",
            bare.to_str().unwrap(),
            other.to_str().unwrap(),
        ],
    );
    git(&other, &["checkout", "-q", "-b", "feat/t-1"]);
    git(
        &other,
        &["commit", "-q", "--allow-empty", "-m", "elsewhere"],
    );
    git(&other, &["push", "-q", "origin", "feat/t-1"]);

    let back = fx.spawn(spec(7, 3)).await.unwrap();
    assert_eq!(back.cwd, first.cwd);
    assert_eq!(
        git(&dir, &["rev-parse", "HEAD"]),
        git(&other, &["rev-parse", "HEAD"])
    );

    // unpushed work there is never thrown away
    fx.call(HostCall::Stop {
        at: at(7, 3),
        close: Some(Verdict::Relaunched),
        note: None,
    })
    .await
    .unwrap();
    git(&dir, &["commit", "-q", "--allow-empty", "-m", "not pushed"]);
    let mine = git(&dir, &["rev-parse", "HEAD"]);
    git(&other, &["commit", "-q", "--allow-empty", "-m", "more"]);
    git(&other, &["push", "-q", "origin", "feat/t-1"]);
    let e = fx.err(spec(7, 5)).await;
    assert!(e.contains("diverged"), "{e}");
    assert_eq!(git(&dir, &["rev-parse", "HEAD"]), mine);
}

fn refusal() -> fleet_orchestrator::Result<HostReply> {
    Err(fleet_orchestrator::Error::HostRefused(
        "host vm2: refused: side-app is not accepted here".into(),
    ))
}

/// `vm` is a real executor here: what the hub sends has to work on a host that closed the run.
#[tokio::test]
async fn a_run_goes_back_to_the_host_it_left() {
    let fx = Moves::new().await;
    let vm = std::sync::Arc::new(Fx::new().await);
    bare(&vm.t(), "example/side-app");
    let h = vm.clone();
    fx.link.drive(
        "vm",
        std::sync::Arc::new(move |call| {
            let h = h.clone();
            Box::pin(async move { h.call(call).await })
        }),
    );
    let run = fx
        .queued_with(|p| {
            p.worktree = Some(fleet_orchestrator::protocol::WorktreeReq {
                branch: "feature-x".into(),
                base: Some("main".into()),
            })
        })
        .await;
    let run = fx.start_on_vm(run).await;
    fx.push("feature-x", "pushed.txt");
    fx.link.answer("spawn", refusal());
    fx.relaunch_to(&run, "vm2").await.unwrap();
    fx.state(run.id, RunState::Failed).await;
    assert_eq!(vm.runs().await[0].state, RunState::Closed);

    fx.relaunch_to(&run, "vm").await.unwrap();

    let back = fx.state(run.id, RunState::Running).await;
    assert_eq!(back.host.as_deref(), Some("vm"));
    let l = fx.launches(run.id).await;
    assert_eq!(l.len(), 3);
    assert!(l[2].block_id.is_some() && l[2].ended_at.is_none(), "{l:?}");
    let live: Vec<_> = vm
        .runs()
        .await
        .into_iter()
        .filter(|r| r.state == RunState::Running)
        .collect();
    assert_eq!(live.len(), 1);
    assert_eq!((live[0].attempt, vm.tabs()), (2, 2));
}

/// A closed run starts again as a new attempt; the other rules of a relaunch hold for it too.
#[tokio::test]
async fn relaunch_of_a_run_closed_here_is_a_new_spawn() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    close(&fx, at(7, 1)).await.unwrap();
    let mut other = spec(7, 2);
    other.ticket = "T-2".into();
    let e = relaunch(&fx, at(7, 1), other).await.unwrap_err();
    assert!(e.to_string().contains("changed its project"), "{e}");

    let back = relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap();

    assert_eq!(relaunch(&fx, at(7, 1), spec(7, 2)).await.unwrap(), back);
    assert_eq!(fx.tabs(), 2);
    assert_eq!(fx.runs().await.len(), 2);
    let e = relaunch(&fx, at(7, 1), spec(7, 3)).await.unwrap_err();
    assert!(e.to_string().contains("stale launch"), "{e}");
}

#[tokio::test]
async fn a_run_on_the_default_branch_moves_again_after_a_failed_move() {
    // where it worked first, the refused host, where it goes then
    for (first, bad, then) in [
        ("vm", "vm2", "vm"),
        ("vm", "vm2", "local"),
        ("local", "vm", "vm2"),
        ("local", "vm", "local"),
    ] {
        let fx = Moves::new().await;
        let run = fx.queued().await;
        let run = if first == "vm" {
            fx.link
                .answer("spawn", opened_on("/home/w/side-app", "main"));
            fx.link.answer("stop", stopped());
            fx.start_on_vm(run).await
        } else {
            spawn::start(&fx.ctx, run.id).await.unwrap();
            fx.state(run.id, RunState::Running).await
        };
        fx.link.answer("spawn", refusal());
        fx.relaunch_to(&run, bad).await.unwrap();
        fx.state(run.id, RunState::Failed).await;

        if first == "vm" && then == "vm" {
            fx.link
                .answer("relaunch", opened_on("/home/w/side-app", "main"));
        } else {
            fx.link.answer("spawn", opened_on("/srv/side-app", "main"));
        }
        let moved = fx.relaunch_to(&run, then).await;
        assert!(
            moved.is_ok(),
            "{first} {bad} {then}: {:?}",
            moved.err().map(|e| e.to_string())
        );
        let after = fx.state(run.id, RunState::Running).await;
        let want = (then != "local").then_some(then);
        assert_eq!(after.host.as_deref(), want, "{first} {bad} {then}");
    }
}

/// `vm` answers a `say` only after the run has left it: its answer is about a worker that is
/// gone, so the text goes to the new one.
#[tokio::test]
async fn text_in_flight_while_the_run_moves_reaches_the_new_host() {
    use fleet_orchestrator::Error;
    const TEXT: &str = "do not lose this";
    let said = |outcome| {
        Ok(HostReply::Said(ops::SayResult {
            outcome,
            message: "said".into(),
        }))
    };
    for to in ["vm2", "local", "back"] {
        for late in ["typed", "inboxed", "stale", "away"] {
            let case = format!("{to} {late}");
            let fx = Moves::new().await;
            let run = fx.on_vm().await;
            fx.push("feature-x", "pushed.txt");
            let answer = fx.link.hold("say");
            fx.link.answer("say", said(SayOutcome::Typed));
            fx.link.answer("stop", stopped());
            fx.link.answer("stop", stopped());
            if to != "local" {
                fx.link.answer("spawn", opened("/srv/side-app"));
                fx.link.answer("spawn", opened("/home/w/side-app"));
            }
            let r = run_ref(&run);
            let (sent, ()) = tokio::join!(ops::say(&fx.ctx, &r, TEXT), async {
                while fx.link.calls().len() < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                let next = if to == "back" { "vm2" } else { to };
                fx.relaunch_to(&run, next).await.unwrap();
                fx.state(run.id, RunState::Running).await;
                if to == "back" {
                    fx.relaunch_to(&run, "vm").await.unwrap();
                    fx.state(run.id, RunState::Running).await;
                }
                let late = match late {
                    "typed" => said(SayOutcome::Typed),
                    "inboxed" => said(SayOutcome::Inboxed),
                    "stale" => Err(Error::HostRefused("host vm: stale launch".into())),
                    _ => Err(Error::HostAway("host vm down".into())),
                };
                assert!(answer.send(late).is_ok());
            });
            assert_eq!(sent.expect(&case).outcome, SayOutcome::Typed, "{case}");

            let l = fx.launches(run.id).await;
            let now = l.last().unwrap();
            let says: Vec<_> = fx
                .link
                .calls()
                .into_iter()
                .filter_map(|(h, c)| match c {
                    HostCall::Say { at, .. } => Some((h, at.launch_id)),
                    _ => None,
                })
                .collect();
            if to == "local" {
                assert_eq!(says.len(), 1, "{case}");
                assert!(fx.rex_calls().contains(TEXT), "{case}");
            } else {
                let host = if to == "back" { "vm" } else { "vm2" };
                assert_eq!(says.len(), 2, "{case}");
                assert_eq!(says[1], (host.to_owned(), now.id.clone()), "{case}");
            }
            // booked once, for the worker that has it
            assert_eq!(
                fx.file(&run, "inbox.delivered.md").matches(TEXT).count(),
                1,
                "{case}"
            );
            assert_eq!((l[0].messages, now.messages), (0, 1), "{case}");
            assert!(!fx.file(&run, "inbox.carried.md").contains(TEXT), "{case}");
            assert!(!fx.file(&run, "inbox.md").contains(TEXT), "{case}");
        }
    }
}

/// `fleet spawn --host vm` stores no session: the hub needs one before it takes the run.
#[tokio::test]
async fn relaunch_local_needs_a_session_before_anything_changes() {
    let fx = Moves::new().await;
    fx.link.answer("spawn", opened("/home/w/side-app"));
    let run = fx.queued_with(|p| p.rex_session = None).await;
    let run = fx.start_on_vm(run).await;
    assert_eq!(run.rex_session, None);
    fx.push("feature-x", "pushed.txt");
    fx.link.away("vm", "host vm down");

    let e = fx.refused(&run, "local").await;
    assert!(e.contains("not moved") && e.contains("Rex session"), "{e}");
    unmoved(&fx, &run).await;

    let o = fleet_orchestrator::protocol::SpawnOverrides {
        rex_session: Some("session:S-test".into()),
        ..Default::default()
    };
    ops::relaunch_to(&fx.ctx, &run_ref(&run), "local", false, false, &o, false)
        .await
        .unwrap();
    let moved = fx.run(run.id).await;
    assert_eq!((moved.state, moved.host), (RunState::Running, None));
    // later launches need it too
    assert_eq!(moved.rex_session.as_deref(), Some("session:S-test"));
}

#[tokio::test]
async fn relaunch_on_the_same_host_pins_the_run_there() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    // refused: nothing changes
    let e = fx.refused(&run, "vm").await;
    assert!(e.contains("--replace"), "{e}");
    assert_eq!(fx.run(run.id).await, run);

    fx.link.answer("relaunch", opened("/home/w/side-app"));
    let o = Default::default();
    ops::relaunch_to(&fx.ctx, &run_ref(&run), "vm", true, false, &o, false)
        .await
        .unwrap();
    let after = fx.state(run.id, RunState::Running).await;
    let pins: Vec<_> = after
        .requires
        .iter()
        .filter(|g| g.source == "cli")
        .map(|g| g.requires.hosts.clone())
        .collect();
    assert_eq!(pins, [Some(vec!["vm".to_owned()])]);
}

/// The old launch has ended, but the move cannot be written down.
#[tokio::test]
async fn a_move_that_breaks_half_way_leaves_no_running_run() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    fx.push("feature-x", "pushed.txt");
    fx.link.answer("stop", stopped());
    let file = std::path::Path::new(&run.run_dir).join("spawn.json");
    fs::set_permissions(&file, fs::Permissions::from_mode(0o444)).unwrap();

    let e = fx.refused(&run, "vm2").await;

    assert!(e.contains("spawn.json") && e.contains(LEFT), "{e}");
    let l = fx.launches(run.id).await;
    assert!(l.len() == 1 && l[0].ended_at.is_some(), "{l:?}");
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);

    // and the same command works once the cause is gone
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    fx.link.answer("spawn", opened("/srv/side-app"));
    fx.relaunch_to(&run, "vm2").await.unwrap();
    let moved = fx.state(run.id, RunState::Running).await;
    assert_eq!(moved.host.as_deref(), Some("vm2"));
}

const LATE: &str = "do not lose this";

fn said(outcome: SayOutcome) -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Said(ops::SayResult {
        outcome,
        message: "said".into(),
    }))
}

fn refuses_say() -> fleet_orchestrator::Result<HostReply> {
    Err(fleet_orchestrator::Error::HostRefused(
        "host vm: stale launch".into(),
    ))
}

/// One message to `run`. A resend without end fails here instead of hanging.
async fn say_once(fx: &Moves, run: &RunRow) -> fleet_orchestrator::Result<ops::SayResult> {
    let limit = support::WAIT;
    let r = run_ref(run);
    tokio::time::timeout(limit, ops::say(&fx.ctx, &r, LATE))
        .await
        .expect("the say does not end")
}

/// The hosts that were asked to say something, in order.
fn says(fx: &Moves) -> Vec<String> {
    let calls = fx.link.calls().into_iter();
    calls
        .filter(|(_, c)| matches!(c, HostCall::Say { .. }))
        .map(|(h, _)| h)
        .collect()
}

async fn said_to(fx: &Moves, n: usize) {
    while says(fx).len() < n {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

async fn new_launch(fx: &Moves, run: &RunRow, n: u32, host: &str) -> String {
    let l = NewLaunch {
        id: uuid(n),
        run_id: run.id,
        account: None,
        runtime: Some("claude".into()),
        model: None,
        claude_home: None,
        host: Some(host.into()),
    };
    fx.store.insert_launch(l).await.unwrap().id
}

/// What a fleetd killed in the middle of a move leaves: the run is bound to `vm2` and live, its
/// launch on `vm` has ended. `refused`: `vm2` had already refused launch 2.
#[tokio::test]
async fn say_after_a_move_that_was_cut_short_asks_the_host_once() {
    for refused in [false, true] {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        let first = fx.launches(run.id).await.remove(0);
        let ended = fx.store.end_launch(&first.id, Verdict::Relaunched, None);
        ended.await.unwrap();
        assert!(fx.store.place_run(run.id, Some("vm2")).await.unwrap());
        if refused {
            let second = new_launch(&fx, &run, 902, "vm2").await;
            let ended = fx.store.end_launch(&second, Verdict::Abandoned, None);
            ended.await.unwrap();
        }
        let before = fx.run(run.id).await;
        assert_eq!(before.state, RunState::Running);
        // slow enough for the time limit of `say_once` to work
        let vm = |_: HostCall| -> std::pin::Pin<Box<dyn Future<Output = _> + Send>> {
            Box::pin(async {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                refuses_say()
            })
        };
        fx.link.drive("vm", std::sync::Arc::new(vm));

        let e = say_once(&fx, &run).await.unwrap_err().to_string();

        assert!(e.contains("stale launch"), "{refused}: {e}");
        assert_eq!(says(&fx), ["vm"], "{refused}");
        assert_eq!(fx.run(run.id).await, before, "{refused}");
    }
}

/// The run moves during the first call and again during the second.
#[tokio::test]
async fn a_say_is_sent_again_only_once() {
    for refused in [false, true] {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        let one = fx.link.hold("say");
        let two = fx.link.hold("say");
        // a third one would be typed
        fx.link.answer("say", said(SayOutcome::Typed));
        for cwd in ["/srv/side-app", "/home/w/side-app"] {
            fx.link.answer("stop", stopped());
            fx.link.answer("spawn", opened(cwd));
        }
        let (sent, ()) = tokio::join!(say_once(&fx, &run), async {
            for (n, to, held) in [(1, "vm2", one), (2, "vm", two)] {
                said_to(&fx, n).await;
                fx.relaunch_to(&run, to).await.unwrap();
                fx.state(run.id, RunState::Running).await;
                let late = match refused {
                    true => refuses_say(),
                    false => said(SayOutcome::Typed),
                };
                assert!(held.send(late).is_ok());
            }
        });
        // the sender keeps the text and is told so
        let e = sent.unwrap_err().to_string();
        let want = match refused {
            true => "stale launch",
            false => "send it again",
        };
        assert!(e.contains(want), "{refused}: {e}");
        assert_eq!(says(&fx), ["vm", "vm2"], "{refused}");
        assert_eq!(fx.file(&run, "inbox.delivered.md"), "", "{refused}");
    }
}

/// A queued run is bound to no host, but its worker is still open on `vm` and exits while `vm`
/// has the message. That is not a move.
#[tokio::test]
async fn a_worker_that_exits_during_a_say_is_not_a_move() {
    for typed in [true, false] {
        let fx = Moves::new().await;
        let run = fx.queued().await;
        let id = new_launch(&fx, &run, 901, "vm").await;
        let open = fx.store.set_launch_rex(&id, Some("w7"), "b7");
        open.await.unwrap();
        let held = fx.link.hold("say");
        let (sent, ()) = tokio::join!(say_once(&fx, &run), async {
            said_to(&fx, 1).await;
            let ended = fx.store.end_launch(&id, Verdict::Abandoned, None);
            ended.await.unwrap();
            let late = if typed {
                said(SayOutcome::Typed)
            } else {
                refuses_say()
            };
            assert!(held.send(late).is_ok());
        });
        assert_eq!(fx.run(run.id).await.host, None);
        let booked = fx.file(&run, "inbox.delivered.md").matches(LATE).count();
        if typed {
            assert_eq!(sent.unwrap().outcome, SayOutcome::Typed);
            assert_eq!(booked, 1);
        } else {
            let e = sent.unwrap_err().to_string();
            assert!(e.contains("stale launch"), "{e}");
            assert_eq!(booked, 0);
        }
        assert_eq!(says(&fx), ["vm"]);
        assert!(!fx.file(&run, "inbox.md").contains(LATE), "{typed}");
    }
}

/// The host has the text: an error of the hub's own store must not make the sender repeat it.
#[tokio::test]
async fn a_store_error_after_the_host_answered_keeps_the_answer() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    let held = fx.link.hold("say");
    let (sent, ()) = tokio::join!(say_once(&fx, &run), async {
        said_to(&fx, 1).await;
        fx.store.fail_next_list_launches();
        assert!(held.send(said(SayOutcome::Typed)).is_ok());
    });
    assert_eq!(sent.unwrap().outcome, SayOutcome::Typed);
    assert_eq!(says(&fx), ["vm"]);
    assert_eq!(fx.file(&run, "inbox.delivered.md").matches(LATE).count(), 1);
}

// ---- a move cut short by a crash ----

/// The hub died in a move to `to` (`None`: to itself): the old launch has ended, the run is
/// bound to its new machine, and that one was never asked for a launch.
async fn cut_short(fx: &Moves, run: &RunRow, to: Option<&str>) {
    for l in fx.launches(run.id).await {
        fx.store
            .end_launch(&l.id, Verdict::Relaunched, None)
            .await
            .unwrap();
    }
    assert!(fx.store.place_run(run.id, to).await.unwrap());
}

/// What fleetd does with its runs when it starts.
async fn hub_starts(fx: &Moves) {
    ops::repair_moves(&fx.ctx).await.unwrap();
    spawn::settle_inboxes(&fx.ctx).await.unwrap();
}

async fn goes_to(fx: &Moves, run: &RunRow, state: RunState) {
    if state == RunState::Review {
        // as `fleet set review` leaves it
        fs::write(std::path::Path::new(&run.run_dir).join("report.md"), "done").unwrap();
    }
    if state != RunState::Running {
        fx.store
            .transition(run.id, state, Cause::Worker, None)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_move_cut_short_fails_at_the_next_start() {
    let states = [RunState::Running, RunState::Blocked, RunState::Review];
    for (to, name) in [(Some("vm2"), "vm2"), (None, "mac")] {
        for state in states {
            let fx = Moves::new().await;
            let run = fx.on_vm().await;
            fx.push("feature-x", "pushed.txt");
            goes_to(&fx, &run, state).await;
            fx.say_later(&run, "waits\n");
            fs::write(
                std::path::Path::new(&run.run_dir).join("inbox.now.md"),
                "in a call\n",
            )
            .unwrap();
            cut_short(&fx, &run, to).await;
            fx.link.away("vm", "host vm down");
            fx.link.away("vm2", "host vm2 down");

            hub_starts(&fx).await;

            let what = format!("{state:?} to {name}");
            let after = fx.run(run.id).await;
            assert_eq!(after.state, RunState::Failed, "{what}");
            assert_eq!(after.host.as_deref(), to, "{what}");
            let told = fx.needs_owner().await;
            assert_eq!(told.len(), 1, "{what}: {told:?}");
            let command = format!("`fleet relaunch SIDE-1 --host {name}`");
            assert!(told[0].contains(&command), "{what}: {told:?}");
            assert!(told[0].contains(&format!("run {}", run.id)), "{told:?}");
            assert!(fx.link.calls().len() == 1, "{what}: a host was asked");

            // a second start has nothing to say
            hub_starts(&fx).await;
            assert_eq!(fx.needs_owner().await, told, "{what}");
            assert_eq!(fx.run(run.id).await, after, "{what}");

            // and the command of the notice starts it with all of its text
            assert_eq!(fx.file(&run, "inbox.md"), "in a call\nwaits\n", "{what}");
            fx.link.back("vm2");
            fx.link.answer("spawn", opened("/srv/side-app"));
            fx.relaunch_to(&run, name).await.unwrap();
            let on = fx.state(run.id, RunState::Running).await;
            assert_eq!(on.host.as_deref(), to, "{what}");
            let l = fx.launches(run.id).await;
            assert_eq!((l.len(), l[1].host.as_deref()), (2, to), "{what}");
            if to.is_some() {
                let calls = fx.link.calls();
                assert_eq!(sent(&calls[1].1).inbox, "in a call\nwaits\n", "{what}");
            }
        }
    }
}

#[tokio::test]
async fn a_move_from_the_hub_cut_short_fails_at_the_next_start() {
    let fx = Moves::new().await;
    let run = fx.queued().await;
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    cut_short(&fx, &run, Some("vm")).await;
    hub_starts(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].contains("`fleet relaunch SIDE-1 --host vm`"),
        "{told:?}"
    );
}

/// The old launch was over and the new machine not written yet.
#[tokio::test]
async fn a_move_cut_short_before_it_was_placed_names_no_machine() {
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    let l = fx.launches(run.id).await[0].clone();
    fx.store
        .end_launch(&l.id, Verdict::Relaunched, None)
        .await
        .unwrap();
    hub_starts(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Failed);
    let told = fx.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(!told[0].contains("to vm"), "{told:?}");
    assert!(!told[0].contains("--host vm"), "{told:?}");
    assert!(
        told[0].contains("`fleet relaunch SIDE-1 --host NAME`"),
        "{told:?}"
    );
}

/// Runs that wait for something, or that no move left behind.
#[tokio::test]
async fn a_start_leaves_other_runs_alone() {
    async fn same(fx: &Moves, run: &RunRow, what: &str) {
        let before = (fx.run(run.id).await, fx.launches(run.id).await);
        let told = fx.needs_owner().await;
        ops::repair_moves(&fx.ctx).await.unwrap();
        let after = (fx.run(run.id).await, fx.launches(run.id).await);
        assert_eq!(after, before, "{what}");
        assert_eq!(fx.needs_owner().await, told, "{what}");
    }
    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    same(&fx, &run, "its launch is open").await;

    // the next hello of the host finishes this one
    let l = fx.launches(run.id).await[0].clone();
    fx.store
        .end_launch(&l.id, Verdict::Abandoned, None)
        .await
        .unwrap();
    same(&fx, &run, "a lost launch, cut short").await;

    let fx = Moves::new().await;
    let run = fx.on_vm().await;
    let unclear = Err(fleet_orchestrator::Error::HostUnclear("timed out".into()));
    fx.link.answer("relaunch", unclear);
    spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(fx.launches(run.id).await.len(), 2);
    same(&fx, &run, "a launch nobody answered").await;

    // reconcile and liveness look after the runs of this machine
    let fx = Moves::new().await;
    let run = fx.queued().await;
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.state(run.id, RunState::Running).await;
    cut_short(&fx, &run, None).await;
    same(&fx, &run, "a run that never left the hub").await;
}

/// The hub dies at any step of a move: after the next start the run has an open launch, or it
/// failed and its owner knows.
#[tokio::test(flavor = "multi_thread")]
async fn a_hub_that_dies_at_any_step_of_a_move_leaves_no_stuck_run() {
    /// The hub dies after `steps` polls of the move, or, with `None`, at the first poll boundary
    /// where the store shows no open launch: the old one ended and no new one yet. The move may
    /// have written more by then, as several writes can happen in one poll. Whether the move
    /// ended first, and whether the next start failed the run.
    async fn dies(steps: Option<usize>, to: &str) -> (bool, bool) {
        let fx = Moves::new().await;
        let run = fx.on_vm().await;
        fx.push("feature-x", "pushed.txt");
        fx.link.answer("stop", stopped());
        let _reply = fx.link.hold("spawn");
        let ended = {
            let mut f = Box::pin(fx.relaunch_to(&run, to));
            if let Some(mut left) = steps {
                std::future::poll_fn(|cx| {
                    if left == 0 {
                        return std::task::Poll::Ready(false);
                    }
                    left -= 1;
                    f.as_mut().poll(cx).map(|r| r.is_ok())
                })
                .await
            } else {
                // looked at before every poll of the move
                let gap = async {
                    while fx
                        .launches(run.id)
                        .await
                        .iter()
                        .any(|l| l.ended_at.is_none())
                    {
                        tokio::task::yield_now().await;
                    }
                };
                tokio::select! {
                    biased;
                    () = gap => false,
                    r = &mut f => r.is_ok(),
                }
            }
        };
        hub_starts(&fx).await;
        let now = fx.run(run.id).await;
        let open = fx
            .launches(run.id)
            .await
            .iter()
            .any(|l| l.ended_at.is_none());
        let told = fx.needs_owner().await;
        let repaired = now.state == RunState::Failed;
        // liveness or reconcile puts a run that was about to start back in the queue
        let starts = matches!(now.state, RunState::Spawning | RunState::Queued);
        assert!(
            open || repaired || starts,
            "{steps:?} steps to {to}: {now:?}"
        );
        assert_eq!(
            told.len(),
            usize::from(repaired),
            "{steps:?} steps: {told:?}"
        );
        (ended, repaired)
    }
    // sampled steps can jump over the gap, so it is aimed at too. Only the move to `vm2` is
    // sure to stop in it: a move to `local` ends the old launch, places the run and reaches
    // Spawning within one poll. `a_move_cut_short_fails_at_the_next_start` covers a move to
    // the hub cut short there.
    let (a, _) = tokio::join!(dies(None, "vm2"), dies(None, "local"));
    assert!(a.1, "no crash hit the gap");
    let mut steps = 1;
    loop {
        let (a, b) = tokio::join!(dies(Some(steps), "vm2"), dies(Some(steps), "local"));
        if a.0 && b.0 {
            break;
        }
        steps += 1 + steps / 12;
    }
}

/// A remote run takes a light slot on a worker host: cpu load, which gates local slots only,
/// does not refuse its move.
#[tokio::test]
async fn a_remote_run_moves_to_a_worker_host_without_local_slots() {
    let m = Moves::with(|w| w.beat.as_mut().unwrap().sample.load1 = 100.0).await;
    let remote = "remote:vm".to_string();
    m.link.answer("spawn", opened("/home/w/side-app"));
    let run = m.queued_with(|p| p.exec = Some(remote)).await;
    let run = m.start_on_vm(run).await;
    m.push("feature-x", "pushed.txt");
    m.link.answer("stop", stopped());
    m.link.answer("spawn", opened("/home/w/side-app"));
    m.relaunch_to(&run, "vm2").await.unwrap();
    assert_eq!(m.run(run.id).await.host.as_deref(), Some("vm2"));
}
