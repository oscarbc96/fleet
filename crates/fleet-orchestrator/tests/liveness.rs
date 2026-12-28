mod liveness_fx;
use liveness_fx::*;
mod fake_store;

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fleet_orchestrator::config::{self, AccountCfg, ExecLevel};
use fleet_orchestrator::hooks;
use fleet_orchestrator::link::apply::{apply_batch, apply_report};
use fleet_orchestrator::link::wire::{ReportParams, SignalEnvelope};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::protocol::RunRef;
use fleet_orchestrator::queue::{Asked, RecentSpawns, SlotGate, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::spawn::{self};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, NewRun, RunParams, Store, Verdict};

#[tokio::test]
async fn quiet_run_flagged_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    let rs = fx.run_for(9 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    let rs = fx.run_for(2 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1);
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["stalled".to_string()]);
    let rs = fx.run_for(60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert_eq!(fx.rec.raised.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn beat_clears_stall() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    hooks::touch(&fx.run_dir("T-1"), st(fx.now())).unwrap();
    let rs = fx.run_for(TICK, &none()).await;
    assert_eq!(rs.iter().map(|r| r.cleared.len()).sum::<usize>(), 1);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    assert_eq!(*fx.rec.cleared.lock().unwrap(), vec!["stalled".to_string()]);
}

#[tokio::test]
async fn blocked_run_never_stalls() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn long_tool_call_is_active() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let dir = fx.run_dir("T-1");
    hooks::beat(&dir, Some("gh run watch 1"), st(fx.now())).unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0, "a tool call 30 min old is one long call");
    let rs = fx.run_for(31 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1, "past tool_max the call no longer counts");
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test]
async fn lock_holder_is_active() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let locks: HashSet<String> = [run.run_dir.clone()].into();
    fx.pass(&locks).await;
    let rs = fx.run_for(30 * 60, &locks).await;
    assert_eq!(flagged(&rs), 0);
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn slow_pass_is_not_a_sleep() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(9 * 60, &none()).await;
    // a pass that took a minute (inline launches, a long gate wait): time really passed
    fx.clock.advance(Duration::from_secs(120));
    let r = fx.pass(&none()).await;
    assert_eq!(
        r.stalled,
        vec![run.id],
        "a slow tick must not reset the timers"
    );
}

#[tokio::test]
async fn sleep_never_clears_a_raised_stall() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.clock.sleep(Duration::from_secs(3600));
    let r = fx.pass(&none()).await;
    assert!(r.cleared.is_empty(), "a sleep is not activity");
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert!(fx.rec.cleared.lock().unwrap().is_empty());
    // real activity after the wake still clears it
    fx.clock.advance(Duration::from_secs(TICK));
    let f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(fx.run_dir("T-1").join("beat"))
        .unwrap();
    f.set_modified(st(fx.now())).unwrap();
    let r = fx.pass(&none()).await;
    assert_eq!(r.cleared, vec![run.id]);
}

#[tokio::test]
async fn restart_never_clears_a_raised_stall() {
    let mut fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.live = Liveness::with_ps_bin(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
    ); // fleetd restarted: its first pass counts as a wake
    fx.clock.advance(Duration::from_secs(TICK));
    let r = fx.pass(&none()).await;
    assert!(r.cleared.is_empty());
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test]
async fn dead_worker_requeued_with_priority_then_relaunched() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let before = fx.windows();
    kill(&fx, &run).await;
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued, "goes through the queue");
    assert!(row.priority > 0, "placed first");
    assert_eq!(row.fail_kind, None);
    assert_eq!(fx.windows(), before, "liveness never spawns");
    place(&fx, &run).await;
    assert_eq!(fx.windows(), before + 1);
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
}

#[tokio::test]
async fn dead_worker_keeps_its_slot_until_requeued() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    assert!(fleet_orchestrator::queue::holds_slot(&fx.row(run.id).await));
    fx.pass(&none()).await;
    assert!(!fleet_orchestrator::queue::holds_slot(
        &fx.row(run.id).await
    ));
}

#[tokio::test]
async fn relaunch_failing_before_a_launch_row_is_not_retried() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fs::remove_file(fx.run_dir("T-1").join("spawn.json")).unwrap();
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let _ = spawn::start(&fx.ctx, run.id).await;
    let mut attempts = 0;
    for _ in 0..20 {
        fx.clock.advance(Duration::from_secs(5));
        attempts += fx.pass(&none()).await.relaunched.len();
    }
    assert_eq!(attempts, 0, "a failed placement is the owner's to handle");
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn leaving_running_clears_the_stall_flag() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    let rs = fx.run_for(TICK, &none()).await;
    assert_eq!(rs.iter().map(|r| r.cleared.len()).sum::<usize>(), 1);
    assert!(fx.row(run.id).await.stalled_at.is_none());
    assert_eq!(*fx.rec.cleared.lock().unwrap(), vec!["stalled".to_string()]);
}

#[tokio::test]
async fn review_and_closing_never_flagged() {
    let fx = Fx::new().await;
    let a = fx.spawn("T-1").await;
    let b = fx.spawn("T-2").await;
    fx.store
        .transition(a.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .transition(b.id, RunState::Closing, Cause::Worker, None)
        .await
        .unwrap();
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 0);
}

#[tokio::test]
async fn dead_lock_holders_are_dropped() {
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let dead = child.id();
    child.wait().unwrap();
    let held = fleet_orchestrator::liveness::live_holder_dirs([
        (std::process::id(), Some("/r/a".to_string())),
        (dead, Some("/r/b".to_string())),
        (std::process::id(), None),
    ]);
    assert_eq!(held, HashSet::from(["/r/a".to_string()]));
}

#[tokio::test]
async fn closing_a_requeued_dead_worker_takes_the_full_close_path() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fs::write(
        fx.run_dir("T-1").join("worker.log"),
        "token ghp_aaaaaaaaaaaaaaaaaaaa\n",
    )
    .unwrap();
    kill(&fx, &run).await;
    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Queued);
    let r = RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: run.kind,
    };
    ops::close(&fx.ctx, &r, Verdict::Stopped, None)
        .await
        .unwrap();
    assert_eq!(fx.row(run.id).await.state, RunState::Closed);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(fake_store::has_outcome(&fx.store, &l, run.id).await);
    let log = fs::read_to_string(fx.run_dir("T-1").join("worker.log")).unwrap();
    assert!(!log.contains("ghp_"), "{log}");
}

#[tokio::test]
async fn placement_closes_the_dead_tab_and_resets_priority() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fx.pass(&none()).await;
    assert!(fx.row(run.id).await.priority > 0);
    place(&fx, &run).await;
    let calls = fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap();
    assert!(
        calls.contains("close_window") && calls.contains("w1"),
        "{calls}"
    );
    assert_eq!(fx.row(run.id).await.priority, 0);
}

#[tokio::test]
async fn rate_limited_death_waits_out_the_limit() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fx.store
        .set_limited_until(run.id, Some(fx.now() + 600))
        .await
        .unwrap();
    let r = fx.pass(&none()).await;
    assert!(r.relaunched.is_empty(), "not at once on the same model");
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    fx.clock.advance(Duration::from_secs(601));
    let r = fx.pass(&none()).await;
    assert_eq!(r.relaunched, vec![run.id]);
    let row = fx.row(run.id).await;
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.limited_until, None);
}

#[tokio::test]
async fn runtime_without_hooks_stalls_on_silence_alone() {
    let mut fx = Fx::new().await;
    let plain = config::RuntimeCfg {
        command: "true".into(),
        args: vec![],
        model_flag: None,
        effort_flag: None,
        hooks: false,
    };
    fx.cfg.runtimes.insert("plain".into(), plain);
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = fx.spawn_on("T-1", Some("plain")).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    fx.pass(&none()).await;
    let rs = fx.run_for(30 * 60, &none()).await;
    assert_eq!(flagged(&rs), 1, "no hooks: only output and signals count");
    assert!(fx.row(run.id).await.stalled_at.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requeued_run_is_never_claimable_with_its_old_params() {
    let fx = Arc::new(Fx::new().await);
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    let seen = Arc::new(Mutex::new(None::<i64>));
    let poller = {
        let (store, seen, id) = (fx.store.clone(), seen.clone(), run.id);
        tokio::spawn(async move {
            loop {
                let r = store.get_run(id).await.unwrap();
                if r.state == RunState::Queued {
                    *seen.lock().unwrap() = Some(r.priority);
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
    };
    fx.pass(&none()).await;
    poller.await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        Some(1000),
        "the first moment the run is queued, its params are already final"
    );
}

#[tokio::test]
async fn a_growing_claude_transcript_is_output() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let proj = fx.dir.path().join("claude/projects/demo");
    fs::create_dir_all(&proj).unwrap();
    let transcript = proj.join(format!("{}.jsonl", launch.id));
    fs::write(&transcript, "{}\n").unwrap();
    fx.pass(&none()).await;
    // a worker thinking for 15 minutes: no beat, no file write, only its transcript grows
    let mut stalled = 0;
    for _ in 0..(15 * 60 / TICK) {
        fx.clock.advance(Duration::from_secs(TICK));
        let f = fs::OpenOptions::new()
            .write(true)
            .open(&transcript)
            .unwrap();
        f.set_modified(st(fx.now())).unwrap();
        stalled += fx.pass(&none()).await.stalled.len();
    }
    assert_eq!(stalled, 0, "liveness reads the signal `fleet health` shows");
    assert!(fx.row(run.id).await.stalled_at.is_none());
}

#[tokio::test]
async fn closed_runs_leave_no_per_run_state() {
    let mut fx = Fx::new().await;
    let plain = config::RuntimeCfg {
        command: "true".into(),
        args: vec![],
        model_flag: None,
        effort_flag: None,
        hooks: false,
    };
    fx.cfg.runtimes.insert("plain".into(), plain);
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = fx.spawn_on("T-1", Some("plain")).await;
    fx.pass(&none()).await;
    fx.run_for(TICK * 2, &none()).await;
    let t = fx.live.tracked();
    assert_eq!(t.0, 1, "a hookless run keeps its screen hash: {t:?}");
    ops::stop(&fx.ctx, &fx.rref("T-1")).await.unwrap();
    fx.run_for(TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Closed);
    assert_eq!(fx.live.tracked(), (0, 0, 0, 0));
}

#[tokio::test]
async fn a_nudge_to_a_busy_worker_is_not_kept() {
    let mut fx = Fx::new().await;
    fx.cfg.liveness.max_nudges = 3;
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = fx.spawn("T-1").await;
    let rex = fx.dir.path().join("rex");
    fs::write(rex.join("screen.b1"), "\u{273b} Working\u{2026}\n").unwrap();
    fx.pass(&none()).await;
    fx.run_for(10 * 60, &none()).await;
    fx.run_for(TICK, &none()).await;
    let inbox = fs::read_to_string(fx.run_dir("T-1").join("inbox.md")).unwrap_or_default();
    assert!(inbox.is_empty(), "{inbox}");
    // a nudge nobody got is an attempt, but no event
    let nudges = async || {
        let all = fake_store::all_events(&fx.store).await;
        all.iter().filter(|e| e.kind == "NUDGE").count()
    };
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!((l.nudges, nudges().await), (1, 0));
    // a worker that hangs while busy still ends as stalled
    fx.run_for(11 * 60, &none()).await;
    assert!(fx.row(run.id).await.stalled_at.is_some());
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["stalled".to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn nudge_signature_does_not_block_the_runtime() {
    let mut fx = Fx::new().await;
    fx.cfg.liveness.max_nudges = 3;
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = fx.spawn("T-1").await;
    // a worktree whose `git status` takes a second (a slow fsmonitor hook)
    let wt = fx.dir.path().join("slow-wt");
    fs::create_dir_all(&wt).unwrap();
    let git = |args: &[&str]| {
        let o = std::process::Command::new("git")
            .args(["-C", &wt.display().to_string()])
            .args(args)
            .env("HOME", fx.dir.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(o.status.success(), "{args:?}");
    };
    git(&["init", "-q"]);
    let hook = fx.dir.path().join("slow-fsmonitor");
    fs::write(&hook, "#!/bin/sh\n/bin/sleep 1\nexit 1\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
    }
    git(&["config", "core.fsmonitor", &hook.display().to_string()]);
    fx.store
        .set_run_cwd(run.id, &wt.display().to_string())
        .await
        .unwrap();
    fx.pass(&none()).await;
    fx.run_for(10 * 60, &none()).await;
    // the next pass nudges: its `git status` must not stop the other tasks of the runtime
    fx.clock.advance(Duration::from_secs(TICK));
    let worst = Arc::new(Mutex::new(Duration::ZERO));
    let w = worst.clone();
    let ticker = tokio::spawn(async move {
        let mut last = std::time::Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let gap = last.elapsed();
            last = std::time::Instant::now();
            let mut g = w.lock().unwrap();
            *g = (*g).max(gap);
        }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    fx.pass(&none()).await;
    ticker.abort();
    let worst = *worst.lock().unwrap();
    assert!(
        worst < Duration::from_millis(500),
        "the runtime stalled for {worst:?} behind git status"
    );
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.nudges, 1, "the nudge itself still went out");
}

const PAST_GRACE: u64 = 6 * 60;

async fn claimed(fx: &Fx, ticket: &str) -> i64 {
    let run = fx.queue(ticket).await;
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    run.id
}

fn launch_row(run: i64) -> NewLaunch {
    NewLaunch {
        id: "launch-1".into(),
        run_id: run,
        account: None,
        runtime: None,
        model: None,
        claude_home: None,
        host: None,
    }
}

#[tokio::test]
async fn claim_without_launch_is_requeued_once_then_needs_owner() {
    let fx = Fx::new().await;
    // fleetd died between the claim and `insert_launch`
    let id = claimed(&fx, "T-1").await;
    fx.run_for(4 * 60, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Spawning, "within grace");
    fx.run_for(2 * 60, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Queued);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    assert_eq!(fx.windows(), 0, "liveness never launches");

    assert!(fx.store.claim_queued(id).await.unwrap());
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_failed"]);
}

#[tokio::test]
async fn claim_in_progress_is_left_alone_and_launched_once() {
    let fx = Fx::new().await;
    let id = claimed(&fx, "T-1").await;
    let lock = fx.ctx.run_locks.lock_for(id);
    let guard = lock.lock().await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Spawning);
    drop(guard);
    let run = fx.row(id).await;
    place(&fx, &run).await;
    assert_eq!(fx.row(id).await.state, RunState::Running);
    assert_eq!(fx.windows(), 1);
}

#[tokio::test]
async fn store_error_after_claim_fails_the_launch() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    fx.store
        .update_run_params(
            run.id,
            RunParams {
                priority: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    fx.store.fail_next_update_run_params();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_failed"]);
}

#[tokio::test]
async fn launch_without_block_is_requeued() {
    let fx = Fx::new().await;
    // Rex was unreachable at fleetd start, so no reconcile looks at this one
    let id = claimed(&fx, "T-1").await;
    fx.store.insert_launch(launch_row(id)).await.unwrap();
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Queued);
}

#[tokio::test]
async fn launch_without_block_but_a_labelled_tab_needs_owner() {
    let fx = Fx::new().await;
    let id = claimed(&fx, "T-1").await;
    fx.store.insert_launch(launch_row(id)).await.unwrap();
    let rex = fx.dir.path().join("rex");
    for d in ["labels", "alive"] {
        fs::create_dir_all(rex.join(d)).unwrap();
    }
    fs::write(rex.join("labels/w9"), "T-1 spawning thing").unwrap();
    fs::write(rex.join("alive/b9"), "").unwrap();
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_interrupted"]);
}

/// A claimed run of `project`/T-1 with a launch row that never got a block.
async fn stuck_beside(fx: &Fx, project: &str, kind: RunKind) -> i64 {
    let run = fx
        .store
        .insert_run(NewRun {
            project: project.into(),
            ticket: "T-1".into(),
            kind,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir: fx.dir.path().join("stuck"),
            rex_session: Some("S-test".into()),
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
            requires: Vec::new(),
        })
        .await
        .unwrap();
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    let mut launch = launch_row(run.id);
    launch.id = "launch-stuck".into();
    fx.store.insert_launch(launch).await.unwrap();
    run.id
}

#[tokio::test]
async fn requeued_dead_worker_stuck_after_claim_is_requeued() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    kill(&fx, &run).await;
    fx.pass(&none()).await;
    // the queue claimed it and the launch returned on a store error: the dead worker's
    // launch row is still open, with its block
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Queued);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    place(&fx, &run).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert_eq!(fx.windows(), 2);
}

#[tokio::test]
async fn stuck_spawning_with_a_live_worker_adopts_it() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert_eq!(fx.windows(), 1, "never a second worker");
}

#[tokio::test]
async fn store_error_reading_the_launch_fails_the_claimed_run() {
    let fx = Fx::new().await;
    let id = claimed(&fx, "T-1").await;
    fx.store.fail_next_list_launches();
    spawn::start(&fx.ctx, id).await.unwrap();
    assert_eq!(fx.row(id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_failed"]);
    let status = fs::read_to_string(fx.run_dir("T-1").join("status")).unwrap();
    assert!(
        status.contains("a previous tab may still be open"),
        "{status}"
    );
}

#[tokio::test]
async fn stuck_review_ignores_the_work_runs_tab() {
    let fx = Fx::new().await;
    let work = fx.spawn("T-1").await;
    let id = stuck_beside(&fx, "demo", RunKind::Review).await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Queued);
    assert_eq!(fx.row(work.id).await.state, RunState::Running);
}

#[tokio::test]
async fn stuck_run_ignores_another_projects_tab() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    let id = stuck_beside(&fx, "other", RunKind::Work).await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Queued);
}

/// A `spawning` run whose launch has a block, with that block's probe exiting `code`.
async fn stuck_on_probe(fx: &Fx, code: u8) -> i64 {
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    let dir = fx.dir.path().join("rex/procfail");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("b1"), code.to_string()).unwrap();
    run.id
}

#[tokio::test]
async fn stuck_run_waits_while_rex_is_unreachable() {
    let fx = Fx::new().await;
    let id = stuck_on_probe(&fx, 4).await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Spawning);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stuck_run_with_a_missing_block_is_requeued_once() {
    let fx = Fx::new().await;
    let id = stuck_on_probe(&fx, 3).await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Queued);
    assert!(fx.rec.raised.lock().unwrap().is_empty());
    assert!(fx.store.claim_queued(id).await.unwrap());
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_failed"]);
}

#[tokio::test]
async fn stuck_run_with_a_rejected_probe_goes_to_the_owner() {
    let fx = Fx::new().await;
    let id = stuck_on_probe(&fx, 1).await;
    fx.run_for(PAST_GRACE, &none()).await;
    assert_eq!(fx.row(id).await.state, RunState::Failed);
    assert_eq!(*fx.rec.raised.lock().unwrap(), vec!["spawn_interrupted"]);
    assert_eq!(fx.windows(), 1);
}

#[tokio::test]
async fn held_launch_clears_the_recovery_key() {
    let mut fx = Fx::new().await;
    let mut cfg = fx.cfg.clone();
    let elsewhere = AccountCfg {
        runtime: "claude".into(),
        projects: vec!["elsewhere".into()],
        ..AccountCfg::default()
    };
    cfg.accounts.insert("a".into(), elsewhere);
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let id = claimed(&fx, "T-1").await;
    let key = format!("spawn_recovery:{id}");
    fx.store.meta_set(&key, "1").await.unwrap();
    spawn::start(&fx.ctx, id).await.unwrap();
    assert_eq!(fx.row(id).await.state, RunState::Queued);
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
}

/// Write a status file the way a `fleet` that never reaches fleetd does.
fn status_file(fx: &Fx, ticket: &str, word: &str) {
    let p = fx.run_dir(ticket).join("status");
    fs::write(&p, format!("{word}\n2026-12-19 10:00:00 all done\n")).unwrap();
    set_mtime(&p, fx.now());
}

fn set_mtime(p: &Path, secs: i64) {
    let f = fs::OpenOptions::new().write(true).open(p).unwrap();
    f.set_modified(st(secs)).unwrap();
}

fn report(fx: &Fx, ticket: &str) {
    let p = fx.run_dir(ticket).join("report.md");
    fs::write(&p, "Result: ok\n- `true` -> ok\n").unwrap();
    set_mtime(&p, fx.now());
}

fn git_init(root: &Path) {
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["commit", "-q", "--allow-empty", "-m", "init"],
    ] {
        let ok = std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.com")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.com")
            .status()
            .unwrap()
            .success();
        assert!(ok);
    }
}

/// NEEDS_OWNER events raised for a refused status file, with their text.
async fn refusals(fx: &Fx) -> Vec<String> {
    let events = fx.store.events_after(0, Default::default(), 1000).await;
    let all = events.unwrap().into_iter().map(|e| format!("{e:?}"));
    all.filter(|e| e.contains("status_refused:")).collect()
}

/// A running run whose last state change lies one tick in the past.
async fn running(fx: &Fx) -> fleet_orchestrator::store::RunRow {
    let run = fx.spawn("T-1").await;
    fx.pass(&none()).await;
    fx.clock.advance(Duration::from_secs(TICK));
    run
}

#[tokio::test]
async fn status_file_without_rpc_is_applied_on_the_second_tick() {
    let fx = Fx::new().await;
    git_init(&fx.project.root);
    let run = running(&fx).await;
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");

    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    fx.run_for(TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Review);
    let runs = fx.store.list_runs(Default::default()).await.unwrap();
    let review: Vec<_> = runs.iter().filter(|r| r.kind == RunKind::Review).collect();
    assert_eq!(review.len(), 1, "{runs:?}");
    assert!(refusals(&fx).await.is_empty());
}

#[tokio::test]
async fn status_file_refused_by_the_report_gate_tells_the_owner_once_per_change() {
    let fx = Fx::new().await;
    let run = running(&fx).await;
    status_file(&fx, "T-1", "review");

    fx.pass(&none()).await;
    fx.run_for(4 * TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    let told = refusals(&fx).await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].contains("says review but the run is running"),
        "{told:?}"
    );

    status_file(&fx, "T-1", "review");
    fx.run_for(4 * TICK, &none()).await;
    assert_eq!(refusals(&fx).await.len(), 2);
}

#[tokio::test]
async fn status_file_waits_for_a_pending_spool_entry() {
    let fx = Fx::new().await;
    let run = running(&fx).await;
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");
    fs::create_dir_all(fx.ctx.paths.spool_path.parent().unwrap()).unwrap();
    fs::write(
        &fx.ctx.paths.spool_path,
        format!("{{\"launch_id\":\"{}\"}}\n", launch.id),
    )
    .unwrap();

    fx.pass(&none()).await;
    fx.run_for(3 * TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert!(refusals(&fx).await.is_empty());
}

#[tokio::test]
async fn an_old_status_file_never_moves_a_run_back() {
    let fx = Fx::new().await;
    let run = running(&fx).await;
    report(&fx, "T-1");
    status_file(&fx, "T-1", "blocked");
    fx.clock.advance(Duration::from_secs(TICK));
    // the run moved on after the file was written
    for (to, cause) in [
        (RunState::Review, Cause::Worker),
        (RunState::Running, Cause::ChangesAsked),
    ] {
        fx.store.transition(run.id, to, cause, None).await.unwrap();
    }

    fx.pass(&none()).await;
    fx.run_for(3 * TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert!(refusals(&fx).await.is_empty());
}

#[tokio::test]
async fn status_file_never_leaves_a_terminal_state() {
    let fx = Fx::new().await;
    let run = running(&fx).await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    fx.clock.advance(Duration::from_secs(TICK));
    status_file(&fx, "T-1", "working");

    fx.pass(&none()).await;
    fx.run_for(3 * TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Failed);
    assert!(refusals(&fx).await.is_empty());
}

#[tokio::test]
async fn answering_a_blocked_run_does_not_trigger_the_status_file() {
    let fx = Fx::new().await;
    let run = running(&fx).await;
    status_file(&fx, "T-1", "blocked");
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
    fx.clock.advance(Duration::from_secs(TICK));
    ops::say(&fx.ctx, &fx.rref("T-1"), "go on").await.unwrap();

    fx.pass(&none()).await;
    fx.run_for(3 * TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert!(refusals(&fx).await.is_empty());
}

#[tokio::test]
async fn status_file_survives_a_store_error() {
    let fx = Fx::new().await;
    git_init(&fx.project.root);
    let run = running(&fx).await;
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");
    fx.pass(&none()).await;

    // the table of applied ops is away for one pass, so the apply fails
    let other = ::turso::Builder::new_local(&fx.ctx.paths.db_path.to_string_lossy())
        .build()
        .await
        .unwrap();
    let other = other.connect().unwrap();
    let rename = |from: &str, to: &str| format!("ALTER TABLE {from} RENAME TO {to}");
    let away = rename("spool_applied", "spool_away");
    other.execute(away.as_str(), ()).await.unwrap();
    fx.clock.advance(Duration::from_secs(TICK));
    fx.pass(&none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    let back = rename("spool_away", "spool_applied");
    other.execute(back.as_str(), ()).await.unwrap();

    fx.run_for(TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Review);
}

#[tokio::test]
async fn status_file_of_a_replaced_launch_is_no_item_for_the_owner() {
    let fx = Fx::new().await;
    git_init(&fx.project.root);
    let run = running(&fx).await;
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");
    fx.pass(&none()).await;

    // the apply waits for the run's lock; a relaunch books a new launch meanwhile
    let held = fx.ctx.run_locks.lock_for(run.id).lock_owned().await;
    let relaunch = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut launch = launch_row(run.id);
        launch.id = "launch-2".into();
        fx.store.insert_launch(launch).await.unwrap();
        drop(held);
    };
    let locks = none();
    tokio::join!(fx.run_for(TICK, &locks), relaunch);
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    assert!(refusals(&fx).await.is_empty(), "{:?}", refusals(&fx).await);
}

/// Run dir files of a run or launch on a worker host are another machine's: the hub never
/// applies them.
#[tokio::test]
async fn status_file_of_a_run_on_a_worker_host_is_ignored() {
    // (run.host set, launch.host set)
    for (run_host, launch_host) in [(Some("vm"), None), (None, Some("vm"))] {
        let fx = Fx::new().await;
        git_init(&fx.project.root);
        let run = fx.queue("T-1").await;
        let st = &fx.store;
        assert!(st.place_run(run.id, run_host).await.unwrap());
        assert!(st.claim_queued(run.id).await.unwrap());
        st.insert_launch(NewLaunch {
            id: "v1".into(),
            run_id: run.id,
            host: launch_host.map(str::to_owned),
            ..Default::default()
        })
        .await
        .unwrap();
        st.set_launch_rex("v1", Some("w9"), "b9").await.unwrap();
        st.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
        fx.clock.advance(Duration::from_secs(TICK));
        report(&fx, "T-1");
        status_file(&fx, "T-1", "review");

        fx.pass(&none()).await;
        fx.run_for(TICK, &none()).await;
        assert_eq!(
            fx.row(run.id).await.state,
            RunState::Running,
            "{run_host:?} {launch_host:?}"
        );
    }
}

/// A running run of a worker host, its launch held for run `hub_run` of the hub.
async fn worker_host_run(hub_run: i64) -> (Fx, fleet_orchestrator::store::RunRow) {
    let mut fx = Fx::new().await;
    git_init(&fx.project.root);
    let mut cfg = fx.cfg.clone();
    cfg.machine.mode = config::MachineMode::Hub;
    cfg.hub.role = Some(config::HubRole::Worker);
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    let run = running(&fx).await;
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fx.store
        .insert_link_launch(&LinkLaunch {
            launch_id: launch.id,
            local_run: run.id,
            hub_run,
            hub_n: 1,
            spawned: None,
            stopped_at: None,
        })
        .await
        .unwrap();
    (fx, run)
}

/// A worker host runs no review flow, for a status file as for a live `set`.
#[tokio::test]
async fn status_file_on_a_worker_host_queues_no_reviewer() {
    let (fx, run) = worker_host_run(7).await;
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");

    fx.pass(&none()).await;
    fx.run_for(TICK, &none()).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Review);
    let runs = fx.store.list_runs(Default::default()).await.unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
}

/// The status file of a worker host's run ends up on the hub's run, once.
#[tokio::test]
async fn status_file_on_a_worker_host_reaches_the_hub() {
    let hub = Fx::new().await;
    let st = &hub.store;
    let placed = hub.queue("T-1").await;
    assert!(st.place_run(placed.id, Some("vm")).await.unwrap());
    assert!(st.claim_queued(placed.id).await.unwrap());

    let (fx, run) = worker_host_run(placed.id).await;
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    st.insert_launch(NewLaunch {
        id: launch.id.clone(),
        run_id: placed.id,
        host: Some("vm".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    st.transition(placed.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    report(&fx, "T-1");
    status_file(&fx, "T-1", "review");
    fx.pass(&none()).await;
    fx.run_for(TICK, &none()).await;

    let out = fx.store.link_outbox_head(10, 1 << 20).await.unwrap();
    let kinds: Vec<&str> = out.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds, ["report", "signal"]);
    let sent: ReportParams = serde_json::from_str(&out[0].body).unwrap();
    apply_report(&hub.ctx, "vm", sent).await.unwrap();
    let signal: SignalEnvelope = serde_json::from_str(&out[1].body).unwrap();
    let reply = apply_batch(&hub.ctx, None, None, "vm", vec![signal])
        .await
        .unwrap();
    assert_eq!(reply.acked, [out[1].uuid.clone()]);
    assert_eq!(hub.row(placed.id).await.state, RunState::Review);

    // the same file version again, also after a restart that forgot what it saw
    fx.run_for(2 * TICK, &none()).await;
    let fresh = Liveness::default();
    fresh.pass(&fx.ctx, &none()).await.unwrap();
    fx.clock.advance(Duration::from_secs(TICK));
    fresh.pass(&fx.ctx, &none()).await.unwrap();
    assert_eq!(fx.store.link_outbox_head(10, 1 << 20).await.unwrap(), out);
}

struct Idle;

impl Sampler for Idle {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(SystemSample {
            free_gb: 64.0,
            load1: 0.0,
            ncpu: 16,
            disk_free_gb: 100.0,
            swap_used_gb: 0.0,
            pressure: Pressure::Normal,
            thermal: Thermal::Nominal,
            ..Default::default()
        })
    }
}

/// The daemon's slot gate over `slots` local slots.
struct Slots<'a>(&'a Fx, u32);

impl Slots<'_> {
    async fn pass_with(&self, spawner: &dyn Spawner) {
        let mut machine = self.0.cfg.capacity.clone();
        machine.hard_max = self.1;
        let cfg = self.0.cfg.clone();
        pass_with(
            &*self.0.store,
            &Idle,
            &move |_| cfg.clone(),
            &*self.0.clock,
            spawner,
            &machine,
            &RecentSpawns::default(),
            &NoHosts,
            &|_| None,
        )
        .await
        .unwrap();
    }
}

#[async_trait::async_trait]
impl SlotGate for Slots<'_> {
    async fn claim(&self, run: i64) -> fleet_orchestrator::Result<bool> {
        let asked = Asked::new(&self.0.ctx, run, ops::ASKED);
        self.pass_with(&asked).await;
        Ok(asked.claimed())
    }
}

/// The owner's own relaunches never count against the dead-worker cap, also when a later queue
/// pass starts them.
#[tokio::test]
async fn gated_owner_relaunches_do_not_count_as_dead_worker_relaunches() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    for slots in [0, 0, 1] {
        fx.store
            .transition(run.id, RunState::Failed, Cause::Daemon, None)
            .await
            .unwrap();
        let gate = Slots(&fx, slots);
        let r = fx.rref("T-1");
        let o = Default::default();
        let done = ops::relaunch_gated(&fx.ctx, &r, false, false, &o, false, None, Some(&gate))
            .await
            .unwrap();
        if let Some(t) = done.trust {
            t.await.unwrap();
        }
        assert_eq!(done.queued.is_some(), slots == 0);
        if slots == 0 {
            Slots(&fx, 1).pass_with(&fx.ctx).await;
        }
        for _ in 0..500 {
            if fx.row(run.id).await.state == RunState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(fx.row(run.id).await.state, RunState::Running);
    }
    let n = fx
        .store
        .count_scheduler_relaunches(run.id, 0)
        .await
        .unwrap();
    assert_eq!(n, 0);
    kill(&fx, &run).await;
    assert_eq!(fx.pass(&none()).await.relaunched, vec![run.id]);
    place(&fx, &run).await;
    assert_eq!(fx.row(run.id).await.state, RunState::Running);
    let n = fx
        .store
        .count_scheduler_relaunches(run.id, 0)
        .await
        .unwrap();
    assert_eq!(n, 1, "the crash is counted");
}
