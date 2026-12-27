//! opencode launches of linked runs on a worker host: the launch waits for the first message.
mod fake_store;
mod link_fx;
mod opencode_db;

use std::collections::HashSet;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, Signal, SignalBody, SpawnSpec,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::opencode;
use fleet_orchestrator::ops::SayOutcome;
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::reconcile;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{Store, Verdict};
use link_fx::*;

async fn host(wait: Duration) -> Fx {
    let mut kit_dir = String::new();
    let fx = Fx::with_opencode("opencode-tui", &["work-app"], |c| {
        c.opencode.default_model = "fake/model-a".into();
        c.opencode.plugin_wait = wait;
        c.liveness.max_nudges = 0;
        kit_dir = c.opencode.kit_dir.clone();
    })
    .await;
    // a ready seed db, so no opencode is run to build one
    let seed = opencode::seed_db_path(&fx.ctx.paths.clone().with_oc_kit(&kit_dir));
    fs::create_dir_all(seed.parent().unwrap()).unwrap();
    let db = opencode_db::create(&seed).await;
    let row = "INSERT INTO account VALUES ('a1','me@example.com','https://example.com','tok','ref',1,1,1)";
    opencode_db::exec(&db, row).await;
    db.finish().await;
    fx
}

const LONG: Duration = Duration::from_secs(40);
const SHORT: Duration = Duration::from_millis(1500);
const NEUTRAL: &str = "the launch failed on this host; see its log";

fn oc(run: i64, n: u32) -> SpawnSpec {
    SpawnSpec {
        runtime: Some("opencode".into()),
        ..spec(run, n)
    }
}

fn relaunch(from: LaunchRef, spec: SpawnSpec) -> HostCall {
    HostCall::Relaunch {
        from,
        spec: Box::new(spec),
    }
}

fn abandon(at: LaunchRef) -> HostCall {
    HostCall::Stop {
        at,
        close: Some(Verdict::Abandoned),
        note: None,
    }
}

/// `fut` driven until `done` says so; one that ends before that is a failure of the test.
async fn drive_until<F: Future + Unpin>(fut: &mut F, done: impl Fn() -> bool) {
    for _ in 0..2000 {
        let step = tokio::time::timeout(Duration::from_millis(10), &mut *fut);
        assert!(step.await.is_err(), "the call ended too early");
        if done() {
            return;
        }
    }
    panic!("condition never met");
}

fn captures(fx: &Fx) -> usize {
    let calls = fx.read("rex/calls.log");
    calls.lines().filter(|l| l.contains("capture ")).count()
}

fn pastes(fx: &Fx) -> String {
    let sent = fx.read("rex/sent.log");
    sent.lines()
        .filter(|l| l.starts_with("block.event "))
        .collect()
}

/// Tabs with a running process.
fn workers(fx: &Fx) -> usize {
    fs::read_dir(fx.t().join("rex/alive")).map_or(0, |d| d.count())
}

fn local_notices(fx: &Fx) -> usize {
    fx.notifier.0.lock().unwrap().len()
}

async fn signals(fx: &Fx) -> Vec<SignalBody> {
    let rows = fx.store.link_outbox_head(100, usize::MAX).await.unwrap();
    rows.iter()
        .map(|e| serde_json::from_str::<Signal>(&e.body).unwrap().body)
        .collect()
}

async fn startup(fx: &Fx) {
    let (hub, notifier) = (&fx.ctx.hub, &*fx.ctx.notifier);
    reconcile::startup(hub, notifier, &*fx.ctx.term, &*fx.ctx.clock)
        .await
        .unwrap();
}

async fn pass(fx: &Fx) {
    Liveness::new()
        .pass(&fx.ctx, &HashSet::new())
        .await
        .unwrap();
}

/// One pass, which must not wait for a launch or for anyone. The limit is for a loaded machine
/// and stays below [`LONG`], so a pass that waits for opencode still fails.
async fn quick_pass(fx: &Fx) {
    tokio::time::timeout(Duration::from_secs(30), pass(fx))
        .await
        .expect("the pass waited");
}

/// The run's lock is free once a relaunch left behind is over.
async fn relaunch_over(fx: &Fx, run: i64) {
    let lock = fx.ctx.run_locks.lock_for(run);
    tokio::time::timeout(Duration::from_secs(30), lock.lock_owned())
        .await
        .expect("the relaunch still holds the run's lock");
}

async fn states(fx: &Fx) -> Vec<RunState> {
    let mut runs = fx.runs().await;
    runs.sort_by_key(|r| r.id);
    runs.iter().map(|r| r.state).collect()
}

fn launched(s: &[SignalBody]) -> usize {
    s.iter()
        .filter(|b| matches!(b, SignalBody::Launched { .. }))
        .count()
}

/// Another hub run, with its own ticket and branch.
fn other(run: i64) -> SpawnSpec {
    SpawnSpec {
        ticket: "T-2".into(),
        worktree: Some(WorktreeReq {
            branch: "feat/t-2".into(),
            base: Some("main".into()),
        }),
        ..oc(run, 1)
    }
}

/// The worker of launch 1 dies, as liveness records it.
async fn die(fx: &Fx) {
    let run = fx.runs().await.remove(0);
    fs::remove_file(fx.t().join("rex/alive/b1")).unwrap();
    let died = Some("died".into());
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, died)
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
}

/// The second tab is open and its launch looks at the composer.
fn waits_for_second(fx: &Fx) -> bool {
    let calls = fx.read("rex/calls.log");
    calls
        .lines()
        .any(|l| l.contains("capture ") && l.contains("b2"))
}

/// fleetd dies while launch 1 waits for the composer.
async fn cut_off(s: SpawnSpec) -> Fx {
    let fx = host(LONG).await;
    fx.rex("oc.notready", true);
    {
        let mut start = Box::pin(fx.spawn(s));
        drive_until(&mut start, || captures(&fx) > 0).await;
    }
    assert_eq!(
        (fx.runs().await[0].state, workers(&fx)),
        (RunState::Spawning, 1)
    );
    fx
}

#[tokio::test]
async fn a_restart_during_the_launch_tells_the_hub_only_and_opens_no_second_worker() {
    let fx = cut_off(oc(7, 1)).await;
    startup(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    assert_eq!(local_notices(&fx), 0);
    let got = signals(&fx).await;
    assert!(
        matches!(&got[..], [SignalBody::NeedsOwner { reason, text }]
            if reason == "spawn_failed" && text == NEUTRAL),
        "{got:?}"
    );
    // the tab with the empty composer is no live worker for the hub
    assert!(fx.exec.held().await.unwrap().iter().all(|h| !h.alive));
    fx.err(oc(7, 1)).await;
    pass(&fx).await;
    assert_eq!(signals(&fx).await.len(), 1);
    // what the hub does with a launch that failed
    fx.call(abandon(at(7, 1))).await.unwrap();
    assert_eq!(workers(&fx), 0);
    fx.rex("oc.notready", false);
    fx.spawn(oc(7, 2)).await.unwrap();
    assert_eq!((fx.tabs(), workers(&fx)), (2, 1));
}

/// The link serves before the startup reconcile has looked at the tabs.
#[tokio::test]
async fn a_resend_does_not_report_a_tab_without_its_first_message_as_started() {
    let fx = cut_off(oc(7, 1)).await;
    fx.err(oc(7, 1)).await;
    fx.call(abandon(at(7, 1))).await.unwrap();
    assert_eq!((fx.tabs(), workers(&fx)), (1, 0));
}

#[tokio::test]
async fn an_own_relaunch_cut_off_before_its_first_message_is_not_announced() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    fx.rex("oc.notready", true);
    // fleetd dies with the relaunch: its runtime takes the task with it
    let (ctx, calls) = (fx.ctx.clone(), fx.t().join("rex/calls.log"));
    let dies = move || {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let live = Liveness::new();
            live.pass(&ctx, &HashSet::new()).await.unwrap();
            let second = |l: &str| l.contains("capture ") && l.contains("b2");
            while !fs::read_to_string(&calls).is_ok_and(|c| c.lines().any(second)) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    };
    tokio::task::spawn_blocking(dies).await.unwrap();
    assert_eq!(
        (fx.runs().await[0].state, fx.tabs()),
        (RunState::Spawning, 2)
    );
    pass(&fx).await;
    let told = |s: &[SignalBody]| s.iter().any(|b| matches!(b, SignalBody::Launched { .. }));
    assert!(
        !told(&signals(&fx).await),
        "announced before the restart settled it"
    );
    startup(&fx).await;
    pass(&fx).await;
    assert!(!told(&signals(&fx).await));
    assert_eq!(local_notices(&fx), 0);
    // the hub starts it again from the launch it knows: the idle tab goes first
    fx.rex("oc.notready", false);
    fx.call(relaunch(at(7, 1), oc(7, 3))).await.unwrap();
    assert_eq!(workers(&fx), 1);
}

#[tokio::test]
async fn the_hub_hears_of_a_failed_launch_only_after_its_tab_is_closed() {
    let fx = host(SHORT).await;
    fx.rex("oc.notready", true);
    fx.rex("hold.session.close_window", true);
    let mut first = Box::pin(fx.spawn(oc(7, 1)));
    let held = fx.t().join("rex/held.session.close_window");
    drive_until(&mut first, || held.exists()).await;
    assert_eq!(
        (fx.runs().await[0].state, workers(&fx)),
        (RunState::Failed, 1)
    );
    assert!(signals(&fx).await.is_empty());
    // the hub asks again (hello, or its 5 minutes are over), or starts the next launch
    let mut again = Box::pin(fx.spawn(oc(7, 1)));
    let mut next = Box::pin(fx.call(relaunch(at(7, 1), oc(7, 2))));
    for _ in 0..20 {
        let step = Duration::from_millis(10);
        assert!(tokio::time::timeout(step, &mut first).await.is_err());
        assert!(tokio::time::timeout(step, &mut again).await.is_err());
        assert!(tokio::time::timeout(step, &mut next).await.is_err());
    }
    assert_eq!(fx.tabs(), 1);
    fx.rex("oc.notready", false);
    fx.rex("hold.session.close_window", false);
    let (first, again, next) = tokio::join!(first, again, next);
    assert!(first.is_err() && again.is_err());
    next.unwrap();
    assert_eq!((fx.tabs(), workers(&fx)), (2, 1));
    assert_eq!(local_notices(&fx), 0);
}

#[tokio::test]
async fn a_resend_during_a_slow_launch_gets_the_same_worker() {
    let fx = host(LONG).await;
    fx.rex("oc.notready", true);
    let mut first = Box::pin(fx.spawn(oc(7, 1)));
    drive_until(&mut first, || captures(&fx) > 3).await;
    let mut again = Box::pin(fx.spawn(oc(7, 1)));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut again).await;
    assert!(early.is_err(), "answered while the launch is under way");
    fx.rex("oc.notready", false);
    let (a, b) = tokio::join!(first, again);
    assert_eq!(a.unwrap(), b.unwrap());
    assert_eq!((fx.tabs(), workers(&fx)), (1, 1));
}

#[tokio::test]
async fn messages_of_a_failed_launch_are_typed_once_by_the_next() {
    let fx = host(SHORT).await;
    fx.rex("oc.notready", true);
    let text = "<!-- 2026-12-23T10:00:00Z -->\nuse the old API\n";
    let with_text = |n| SpawnSpec {
        inbox: text.into(),
        ..oc(7, n)
    };
    fx.err(with_text(1)).await;
    let run = fx.runs().await.remove(0);
    let inbox = fs::read_to_string(Path::new(&run.run_dir).join("inbox.md")).unwrap();
    assert_eq!(inbox.matches("use the old API").count(), 1, "{inbox}");
    assert_eq!(pastes(&fx), "");
    // the hub sends the text again: its launch failed too
    fx.rex("oc.notready", false);
    let reply = fx.call(relaunch(at(7, 1), with_text(2))).await.unwrap();
    assert!(matches!(reply, HostReply::Spawned(_)));
    let typed = pastes(&fx);
    assert_eq!(typed.matches("use the old API").count(), 1, "{typed}");
}

#[tokio::test]
async fn persona_model_and_effort_of_the_hub_reach_opencode() {
    let fx = host(LONG).await;
    let s = SpawnSpec {
        persona: Some("reviewer".into()),
        model: Some("fake/model-b".into()),
        effort: Some("high".into()),
        ..oc(7, 1)
    };
    fx.spawn(s).await.unwrap();
    let win = fx.read("rex/win.w1");
    for want in [
        "\"model\":\"fake/model-b#high\"",
        "\"default_agent\":\"reviewer\"",
        "\"reviewer\":{\"mode\":\"primary\",\"model\":\"fake/model-b#high\"}",
    ] {
        assert!(win.contains(want), "{want} not in {win}");
    }
}

/// A pass of the daemon that comes after the one shutting down.
async fn next_daemon_pass(fx: &Fx) {
    let mut next = (*fx.ctx).clone();
    next.run_locks = Default::default();
    let live = Liveness::new();
    live.pass(&next, &HashSet::new()).await.unwrap();
    // its relaunch is over once the run's lock is free
    let lock = next.run_locks.lock_for(fx.runs().await[0].id);
    tokio::time::timeout(Duration::from_secs(30), lock.lock_owned())
        .await
        .expect("the relaunch still holds the run's lock");
}

/// The run waits as it was: no tab, no retry spent, nobody told.
async fn untouched(fx: &Fx) {
    let run = fx.runs().await.remove(0);
    assert_eq!((run.state, fx.tabs()), (RunState::Queued, 1));
    assert_eq!(run.waiting_reason, None);
    let key = fleet_orchestrator::ops::relaunch_retry_key(run.id);
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
    assert!(signals(fx).await.is_empty());
    assert_eq!(local_notices(fx), 0);
}

#[tokio::test]
async fn no_own_relaunch_starts_once_shutdown_began() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    fx.ctx.run_locks.stop_launches();
    pass(&fx).await;
    untouched(&fx).await;
    next_daemon_pass(&fx).await;
    let state = fx.runs().await[0].state;
    assert_eq!((state, fx.tabs()), (RunState::Running, 2));
}

/// The pass does not even look at the run: it would tell the hub that it waits.
#[tokio::test]
async fn a_daemon_shutting_down_refuses_no_linked_run() {
    let mut fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    fx.revoke();
    fx.ctx.run_locks.stop_launches();
    pass(&fx).await;
    untouched(&fx).await;
}

/// Shutdown that begins while the relaunch asks Rex, after the pass looked for it.
#[tokio::test]
async fn an_own_relaunch_overtaken_by_shutdown_opens_no_tab() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    fx.rex("hold.session.list_blocks", true);
    let held = fx.t().join("rex/held.session.list_blocks");
    {
        let mut own = Box::pin(pass(&fx));
        drive_until(&mut own, || held.exists()).await;
        assert_eq!(fx.runs().await[0].state, RunState::Queued);
        fx.ctx.run_locks.stop_launches();
        fx.rex("hold.session.list_blocks", false);
        own.await;
    }
    untouched(&fx).await;
    next_daemon_pass(&fx).await;
    let state = fx.runs().await[0].state;
    assert_eq!((state, fx.tabs()), (RunState::Running, 2));
}

/// The hub gives a say 15 s, a launch takes up to a minute.
#[tokio::test]
async fn a_say_during_an_own_relaunch_does_not_wait_for_it() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    fx.rex("oc.notready", true);
    quick_pass(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Spawning);
    let say = fx.call(HostCall::Say {
        at: at(7, 1),
        text: "use the old API".into(),
    });
    // below the hub's 15 s `CALL_TIMEOUT` for a say
    let said = tokio::time::timeout(Duration::from_secs(10), say).await;
    let said = said.expect("the say waits for the launch").unwrap();
    assert!(
        matches!(&said, HostReply::Said(s) if s.outcome == SayOutcome::Inboxed),
        "{said:?}"
    );
    fx.rex("oc.notready", false);
    let id = fx.runs().await[0].id;
    relaunch_over(&fx, id).await;
    let run = fx.runs().await.remove(0);
    assert_eq!(run.state, RunState::Running);
    let inbox = fs::read_to_string(Path::new(&run.run_dir).join("inbox.md")).unwrap();
    let all = format!("{inbox}{}", pastes(&fx));
    assert_eq!(all.matches("use the old API").count(), 1, "{all}");
}

/// Rex restarted too: the same tab is back under new ids.
#[tokio::test]
async fn a_restored_tab_of_a_cut_off_launch_is_closed_by_the_hub_stop() {
    let fx = cut_off(oc(7, 1)).await;
    let run = fx.runs().await.remove(0);
    let rex = fx.t().join("rex");
    // the fake lists a tab once per session
    let only = r#"{"sessions":[{"session_id":"S-fleet","label":"fleet"}]}"#;
    fs::write(rex.join("sessions.json"), only).unwrap();
    fs::rename(rex.join("labels/w1"), rex.join("labels/w5")).unwrap();
    fs::rename(rex.join("alive/b1"), rex.join("alive/b5")).unwrap();
    let env = [
        format!("FLEET_RUN={}", run.run_dir),
        format!("FLEET_LAUNCH={}", at(7, 1).launch_id),
    ];
    let record = serde_json::json!({"records": [{
        "owner": {"pid": 2, "name": "opencode"}, "program": "opencode", "chosen": true,
        "trusted": true, "command": ["opencode"], "env": env,
    }]});
    fs::write(rex.join("resume/b5.json"), record.to_string()).unwrap();
    startup(&fx).await;
    assert_eq!(fx.runs().await[0].state, RunState::Failed);
    let launch = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(launch.window_id.as_deref(), Some("w5"));
    fx.call(abandon(at(7, 1))).await.unwrap();
    assert_eq!(workers(&fx), 0);
}

#[tokio::test]
async fn an_own_relaunch_does_not_hold_the_pass() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    let id = fx.runs().await[0].id;
    fx.rex("oc.notready", true);
    quick_pass(&fx).await;
    assert_eq!(states(&fx).await, [RunState::Spawning]);
    // during the launch
    quick_pass(&fx).await;
    assert_eq!(fx.tabs(), 2);
    assert_eq!(launched(&signals(&fx).await), 0);

    fx.rex("oc.notready", false);
    relaunch_over(&fx, id).await;
    assert_eq!(states(&fx).await, [RunState::Running]);
    pass(&fx).await;
    assert_eq!(launched(&signals(&fx).await), 1);
    assert_eq!(fx.tabs(), 2);
}

/// An opencode that is never ready holds neither the pass nor the next queued run.
#[tokio::test]
async fn a_never_ready_relaunch_does_not_hold_the_next_one() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    fx.spawn(other(8)).await.unwrap();
    for (run, block) in fx.runs().await.into_iter().zip(["b1", "b2"]) {
        fs::remove_file(fx.t().join("rex/alive").join(block)).ok();
        fx.store
            .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
            .await
            .unwrap();
        fx.store
            .set_fail_kind(run.id, Some("process_exited"))
            .await
            .unwrap();
    }
    fx.rex("oc.notready", true);
    quick_pass(&fx).await;
    assert_eq!(states(&fx).await, [RunState::Spawning, RunState::Spawning]);
    assert_eq!(fx.tabs(), 4);
    fx.rex("oc.notready", false);
    for run in fx.runs().await {
        relaunch_over(&fx, run.id).await;
    }
    assert_eq!(states(&fx).await, [RunState::Running, RunState::Running]);
}

#[tokio::test]
async fn the_pass_does_not_wait_for_a_hub_spawn_of_the_same_run() {
    let fx = host(LONG).await;
    fx.rex("oc.notready", true);
    let mut spawn = Box::pin(fx.spawn(oc(7, 1)));
    drive_until(&mut spawn, || captures(&fx) > 0).await;
    quick_pass(&fx).await;
    assert_eq!(fx.tabs(), 1);
    fx.rex("oc.notready", false);
    spawn.await.unwrap();
}

#[tokio::test]
async fn the_pass_does_not_wait_for_a_hub_spawn_of_another_run() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    let id = fx.runs().await[0].id;
    fx.rex("oc.notready", true);
    let mut spawn = Box::pin(fx.spawn(other(8)));
    drive_until(&mut spawn, || waits_for_second(&fx)).await;
    quick_pass(&fx).await;
    assert_eq!(states(&fx).await, [RunState::Spawning, RunState::Spawning]);
    assert_eq!(fx.tabs(), 3);
    fx.rex("oc.notready", false);
    spawn.await.unwrap();
    relaunch_over(&fx, id).await;
    assert_eq!(states(&fx).await, [RunState::Running, RunState::Running]);
}

/// The worker died and its run is queued, with no relaunch started yet.
async fn queued(fx: &Fx) -> i64 {
    die(fx).await;
    let mut stopping = (*fx.ctx).clone();
    stopping.run_locks = Default::default();
    stopping.run_locks.stop_launches();
    Liveness::new()
        .pass(&stopping, &HashSet::new())
        .await
        .unwrap();
    assert_eq!(states(fx).await, [RunState::Queued]);
    fx.runs().await[0].id
}

#[tokio::test]
async fn the_pass_skips_a_linked_run_that_is_busy() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    let id = queued(&fx).await;
    let busy = fx.ctx.run_locks.lock_for(id).lock_owned().await;
    quick_pass(&fx).await;
    assert_eq!(fx.tabs(), 1);
    drop(busy);
    pass(&fx).await;
    relaunch_over(&fx, id).await;
    assert_eq!(states(&fx).await, [RunState::Running]);
    assert_eq!(fx.tabs(), 2);
}

/// What was read before the run's lock was taken may be over.
#[tokio::test]
async fn an_own_relaunch_reads_the_retry_again_under_its_lock() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    let id = queued(&fx).await;
    fx.rex("hold.session.list_blocks", true);
    let held = fx.t().join("rex/held.session.list_blocks");
    {
        let mut own = Box::pin(pass(&fx));
        drive_until(&mut own, || held.exists()).await;
        let key = fleet_orchestrator::ops::relaunch_retry_key(id);
        fx.store.meta_set(&key, "1:9999999999").await.unwrap();
        fx.rex("hold.session.list_blocks", false);
        own.await;
    }
    assert_eq!(states(&fx).await, [RunState::Queued]);
    assert_eq!(fx.tabs(), 1);
}

#[tokio::test]
async fn paste_failures_of_an_own_relaunch_back_off_then_fail_it_once() {
    let fx = host(LONG).await;
    fx.spawn(oc(7, 1)).await.unwrap();
    die(&fx).await;
    let id = fx.runs().await[0].id;
    let key = fleet_orchestrator::ops::relaunch_retry_key(id);
    for attempt in 1..=3 {
        fx.rex("oc.notready", true);
        quick_pass(&fx).await;
        assert_eq!(states(&fx).await, [RunState::Spawning], "try {attempt}");
        fx.rex("fail_key", true);
        fx.rex("oc.notready", false);
        relaunch_over(&fx, id).await;
        fx.rex("fail_key", false);
        if attempt < 3 {
            assert_eq!(states(&fx).await, [RunState::Queued]);
            let kept = fx.store.meta_get(&key).await.unwrap().unwrap();
            assert!(kept.starts_with(&format!("{attempt}:")), "{kept}");
            assert!(signals(&fx).await.is_empty());
            // backing off
            quick_pass(&fx).await;
            assert_eq!(fx.tabs(), 1 + attempt);
            fx.clock.advance(Duration::from_secs(3600));
        }
    }
    assert_eq!(states(&fx).await, [RunState::Failed]);
    let got = signals(&fx).await;
    assert!(
        matches!(&got[..], [SignalBody::NeedsOwner { reason, .. }] if reason == "spawn_failed"),
        "{got:?}"
    );
    assert_eq!((fx.tabs(), workers(&fx), local_notices(&fx)), (4, 0, 0));
}

/// A tab whose launch was not recorded waits its turn like any other busy run.
#[tokio::test]
async fn the_pass_does_not_wait_to_record_a_busy_run() {
    let fx = cut_off(oc(7, 1)).await;
    let id = fx.runs().await[0].id;
    let _busy = fx.ctx.run_locks.lock_for(id).lock_owned().await;
    quick_pass(&fx).await;
    assert!(signals(&fx).await.is_empty());
}
