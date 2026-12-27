//! Review, checks and PR feedback of runs placed on a worker host.

mod fake_store;
mod placed_fx;
mod queue_fx;
mod support;

use std::fs;
use std::time::Duration;

use fleet_orchestrator::checks;
use fleet_orchestrator::config::HostRole;
use fleet_orchestrator::forge::{CheckRun, CheckState, PrInfo};
use fleet_orchestrator::link::apply::apply_batch;
use fleet_orchestrator::link::wire::{Beat, OpState};
use fleet_orchestrator::link::wire::{
    HostCall, HostReply, LaunchRef, Signal, SignalBody, SignalEnvelope, SpawnSpec, Spawned,
};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops::{self, SayOutcome, SayResult};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::placement::{HostState as WorkerState, WorkerHost};
use fleet_orchestrator::prloop;
use fleet_orchestrator::protocol::{PrCommentParams, RunRef, SpawnOverrides};
use fleet_orchestrator::queue::{RecentSpawns, pass_placed};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::review;
use fleet_orchestrator::reviewq;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{
    LaunchRow, PrComment, ReviewFilter, RunGate, RunRow, Store, Tokens, Verdict,
};
use fleet_orchestrator::{Error, events};
use placed_fx::{Fx, HEAD, git};
use tokio::sync::oneshot;

const NO_HEAD: &str = "T-1: the head of its branch on vm is not known yet";

async fn owner_events(fx: &Fx) -> Vec<String> {
    fake_store::all_events(&fx.store)
        .await
        .iter()
        .filter(|e| e.kind == "NEEDS_OWNER")
        .map(events::format_line)
        .collect()
}

#[tokio::test]
async fn placed_review_uses_placed_head() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let id = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a review run");
    let rv = fx.run(id).await;
    assert_eq!(rv.review_sha.as_deref(), Some(HEAD));
    assert_eq!(rv.cwd, None);
    assert_eq!(rv.host, None);
    assert_eq!(rv.rex_session, None);
    assert_eq!(fx.rex_calls(), "");
}

/// The review of a placed run has no session of its own; launched here it resolves the
/// project's label, also when no worker host is a candidate any more.
#[tokio::test]
async fn a_review_of_a_placed_run_resolves_the_label_here() {
    let mut fx = Fx::new().await;
    let sessions = r#"{"sessions":[{"session_id":"S-test","label":"test"}]}"#;
    fs::write(fx.dir.path().join("rex/sessions.json"), sessions).unwrap();
    fx.cfg.rex_session = Some("test".into());
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = std::sync::Arc::new(move |_| cfg.clone());
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let id = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a review run");
    fleet_orchestrator::spawn::start(&fx.ctx, id).await.unwrap();
    assert_eq!(fx.run(id).await.rex_session.as_deref(), Some("S-test"));
}

#[tokio::test]
async fn placed_review_without_head_raises_needs_owner() {
    let fx = Fx::new().await;
    let new = fx.insert("T-1", RunKind::Work, None).await;
    let work = fx.launched(new, Some("vm"), "b1").await;
    fx.row(&work, "vm", None).await;
    let work = fx.to_review(&work).await;
    let e = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), NO_HEAD);
    assert!(fx.runs_of(RunKind::Review).await.is_empty());
}

#[tokio::test]
async fn row_of_another_host_is_not_used() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    fx.row(&work, "old", Some(HEAD)).await;
    let work = fx.to_review(&work).await;
    let e = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), NO_HEAD);
}

#[tokio::test]
async fn placed_review_never_carries_over() {
    let fx = Fx::new().await;
    // a hub directory that would carry the verdict over, if it were read
    let root = fx.project.root.clone();
    git(&root, &["init", "-q"]);
    git(&root, &["commit", "-q", "--allow-empty", "-m", "init"]);
    let sha = git(&root, &["rev-parse", "HEAD"]);
    let new = fx.insert("T-1", RunKind::Work, None).await;
    let work = fx.launched(new, Some("vm"), "b1").await;
    fx.store
        .set_run_cwd(work.id, root.to_str().unwrap())
        .await
        .unwrap();
    fx.row(&work, "vm", Some(HEAD)).await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.store.set_review_sha(work.id, Some(&sha)).await.unwrap();
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    fx.to_review(&work).await;
    let work = fx.run(work.id).await;
    assert_eq!(work.review_sha.as_deref(), Some(sha.as_str()));
    assert_eq!(work.verdict.as_deref(), Some("pass"));
    assert!(work.cwd.is_some() && work.host.is_some());
    let c = review::try_carry_over(&fx.ctx, &fx.cfg, &work, Some(true))
        .await
        .unwrap();
    assert!(matches!(c, review::Carry::No), "{c:?}");
}

/// A hub work run on branch `fleet/T-1` with one commit; `pushed` puts it at the origin ref.
async fn hub_work(fx: &Fx, pushed: bool) -> RunRow {
    let root = &fx.project.root;
    git(root, &["init", "-q", "-b", "fleet/T-1"]);
    fs::write(root.join("f.txt"), "x\n").unwrap();
    git(root, &["add", "f.txt"]);
    git(root, &["commit", "-q", "-m", "init"]);
    if pushed {
        git(
            root,
            &["update-ref", "refs/remotes/origin/fleet/T-1", "HEAD"],
        );
    }
    let mut new = fx.insert("T-1", RunKind::Work, None).await;
    new.cwd = Some(root.clone());
    let work = fx.launched(new, None, "b1").await;
    fx.to_review(&work).await
}

async fn review_gates(fx: &Fx, pushed: bool) -> Vec<RunGate> {
    let work = hub_work(fx, pushed).await;
    let id = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a review run");
    fx.run(id).await.requires
}

#[tokio::test]
async fn unpushed_hub_work_is_reviewed_on_the_hub() {
    let fx = Fx::new().await;
    let gates = review_gates(&fx, false).await;
    assert_eq!(gates.len(), 1, "{gates:?}");
    assert_eq!(gates[0].source, "review");
    let want = fleet_orchestrator::placement::narrow_to(&fx.cfg, "local").unwrap();
    assert_eq!(gates[0].requires, want);
}

#[tokio::test]
async fn pushed_hub_work_adds_no_gate() {
    let fx = Fx::new().await;
    assert!(review_gates(&fx, true).await.is_empty());
}

#[tokio::test]
async fn standalone_review_adds_no_gate() {
    let fx = Fx::with(|_| {}).await;
    assert!(review_gates(&fx, false).await.is_empty());
}

#[tokio::test]
async fn reviewer_done_on_host_books_stored_tokens() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let rv = fx.launched(new, Some("vm"), "b2").await;
    let l = fx.store.latest_launch(rv.id).await.unwrap().unwrap();
    let tokens = Tokens {
        input: 7,
        output: 3,
        cache_read: 0,
        cache_write: 0,
    };
    fx.store.add_launch_tokens(&l.id, tokens).await.unwrap();
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    review::on_reviewer_done(&fx.ctx, rv.id, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    for _ in 0..support::polls(5) {
        if !fx.link.calls().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let calls = fx.link.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    let (host, HostCall::Stop { at, close, note }) = &calls[0] else {
        panic!("{calls:?}");
    };
    assert_eq!(host, "vm");
    assert_eq!((at.run, at.launch_id.as_str()), (rv.id, l.id.as_str()));
    assert_eq!(*close, Some(Verdict::Pass));
    assert_eq!(*note, None);
    assert!(!fx.rex_calls().contains("close"), "{}", fx.rex_calls());
    let out = fx.store.list_outcomes(rv.id).await.unwrap();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].tokens, Some(tokens));
}

/// Poll `$cond`, which may await, until it holds.
macro_rules! eventually {
    ($what:expr, $cond:expr) => {{
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while !$cond {
            assert!(tokio::time::Instant::now() < deadline, "never: {}", $what);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }};
}

/// The stops owed to `vm`, as `(run, launch)`.
async fn owed(fx: &Fx) -> Vec<(i64, String)> {
    let owed = ops::owed_stops(&fx.ctx, "vm").await.unwrap();
    owed.into_iter().map(|o| (o.run, o.launch)).collect()
}

/// A placed reviewer says pass and its host answers the stop with `reply`. The stop is not
/// confirmed: it stays owed, the outcome says so and the owner hears of it once.
async fn a_stop_that_fails(reply: Error) {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    let launch = format!("l-{rv}");
    fx.link.answer("stop", Err(reply));
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    owed_and_told(&fx, rv, &launch, "ok; ").await;
}

async fn owed_and_told(fx: &Fx, rv: i64, launch: &str, head: &str) {
    eventually!("the owner is told", !owner_events(fx).await.is_empty());
    assert_eq!(owed(fx).await, [(rv, launch.to_owned())]);
    let out = fx.store.list_outcomes(rv).await.unwrap();
    let note = out[0].note.as_deref().unwrap_or_default();
    assert!(note.starts_with(head), "{note}");
    assert!(note.contains("launch 1 not confirmed stopped"), "{note}");
    let events = owner_events(fx).await;
    assert_eq!(events.len(), 1, "{events:?}");
}

#[tokio::test]
async fn a_reviewer_stop_on_an_away_host_is_owed_and_told() {
    a_stop_that_fails(Error::HostAway("host vm: not sent, x".into())).await;
}

#[tokio::test]
async fn an_unclear_reviewer_stop_is_owed_and_told() {
    a_stop_that_fails(Error::HostUnclear("vm: timed out".into())).await;
}

#[tokio::test]
async fn a_refused_reviewer_stop_is_owed_and_told() {
    a_stop_that_fails(Error::HostRefused("vm: no".into())).await;
}

#[tokio::test]
async fn a_reviewer_stop_without_a_link_is_owed_and_told() {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    let mut ctx = fx.ctx.clone();
    ctx.link = Default::default();
    review::on_reviewer_done(&ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    owed_and_told(&fx, rv, &format!("l-{rv}"), "ok; ").await;
}

#[tokio::test]
async fn a_confirmed_reviewer_stop_leaves_nothing_owed() {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    eventually!(
        "the stop is confirmed",
        !fx.link.calls().is_empty() && owed(&fx).await.is_empty()
    );
    let out = fx.store.list_outcomes(rv).await.unwrap();
    assert_eq!(out[0].note.as_deref(), Some("ok"));
    assert_eq!(owner_events(&fx).await, Vec::<String>::new());
}

/// A placed work run in review and its reviewer, whose `host.spawn` was just sent. The reply is
/// what the test queued or holds.
async fn reviewer_sent(fx: &Fx) -> (RunRow, i64) {
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let rv = fx.store.insert_run(new).await.unwrap();
    assert!(fx.store.place_run(rv.id, Some("vm")).await.unwrap());
    fx.spawnable(&rv);
    fleet_orchestrator::spawn::start(&fx.ctx, rv.id)
        .await
        .unwrap();
    eventually!("the reviewer is sent", fx.link.calls().len() == 1);
    assert_eq!(fx.run(rv.id).await.state, RunState::Spawning);
    (work, rv.id)
}

/// The same, once its host gave no clear answer.
async fn unclear_reviewer(fx: &Fx) -> (RunRow, i64) {
    let lost = Err(Error::HostUnclear("spawn: timed out".into()));
    fx.link.answer("spawn", lost);
    let (work, rv) = reviewer_sent(fx).await;
    let r = RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Review,
    };
    // `stop` is refused either way; its text says whether the call is still open
    eventually!("the call is over", {
        let e = ops::stop(&fx.ctx, &r).await.unwrap_err().to_string();
        e.contains("did not say whether the worker started")
    });
    (work, rv)
}

/// fleetd restarted: the store stays, what was only in memory is gone.
fn restart(fx: &mut Fx) {
    fx.ctx.run_locks = Default::default();
}

async fn launch_id(fx: &Fx, run: i64) -> String {
    fx.store.latest_launch(run).await.unwrap().unwrap().id
}

/// The launches a host was asked to stop, in order.
fn stops(fx: &Fx) -> Vec<String> {
    fx.link
        .calls()
        .into_iter()
        .filter_map(|(_, c)| match c {
            HostCall::Stop { at, .. } => Some(at.launch_id),
            _ => None,
        })
        .collect()
}

/// The reviewer's launch is stopped once, nothing stays owed and nobody is told.
async fn stopped_once(fx: &Fx, rv: i64) {
    let launch = launch_id(fx, rv).await;
    eventually!(
        "the reviewer is stopped",
        stops(fx).contains(&launch) && owed(fx).await.is_empty()
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stops(fx).iter().filter(|l| **l == launch).count(), 1);
    untold(fx, rv).await;
}

async fn untold(fx: &Fx, rv: i64) {
    let out = fx.store.list_outcomes(rv).await.unwrap();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].note.as_deref(), Some("abandoned"));
    assert_eq!(owner_events(fx).await, Vec::<String>::new());
    assert_eq!(fx.run(rv).await.state, RunState::Closed);
}

fn stopped() -> Result<HostReply, Error> {
    Ok(HostReply::Stopped { tokens: None })
}

#[tokio::test]
async fn an_unclear_reviewer_is_stopped_when_changes_are_asked() {
    let fx = Fx::new().await;
    let (work, rv) = unclear_reviewer(&fx).await;
    fx.link.answer("stop", stopped());
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    stopped_once(&fx, rv).await;
}

#[tokio::test]
async fn an_unclear_reviewer_is_stopped_when_its_work_run_closes() {
    let fx = Fx::new().await;
    let (work, rv) = unclear_reviewer(&fx).await;
    // the worker, then its reviewer
    fx.link.answer("stop", stopped());
    fx.link.answer("stop", stopped());
    let r = RunRef {
        project: work.project.clone(),
        ticket: work.ticket.clone(),
        kind: work.kind,
    };
    ops::close(&fx.ctx, &r, Verdict::Pass, None).await.unwrap();
    stopped_once(&fx, rv).await;
}

#[tokio::test]
async fn an_unclear_reviewer_that_is_not_confirmed_stopped_is_owed_and_told() {
    let fx = Fx::new().await;
    let (work, rv) = unclear_reviewer(&fx).await;
    fx.link.away("vm", "host vm down");
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    let launch = launch_id(&fx, rv).await;
    owed_and_told(&fx, rv, &launch, "abandoned; ").await;
}

/// The reply was lost with the fleetd that waited for it.
#[tokio::test]
async fn a_reviewer_whose_reply_a_restart_lost_is_stopped() {
    let mut fx = Fx::new().await;
    let _reply = fx.link.hold("spawn");
    let (work, rv) = reviewer_sent(&fx).await;
    restart(&mut fx);
    fx.link.answer("stop", stopped());
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    stopped_once(&fx, rv).await;
}

/// Abandoned while its call was open, and the fleetd that waited for the reply is gone.
#[tokio::test]
async fn an_abandoned_reviewer_in_its_call_is_stopped_after_a_restart() {
    let mut fx = Fx::new().await;
    let _reply = fx.link.hold("spawn");
    let (work, rv) = reviewer_sent(&fx).await;
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    assert_eq!(owed(&fx).await, [(rv, launch_id(&fx, rv).await)]);
    restart(&mut fx);
    fx.link.answer("stop", stopped());
    ops::send_owed_stops(&fx.ctx, Duration::ZERO).await.unwrap();
    stopped_once(&fx, rv).await;
}

#[tokio::test]
async fn an_abandoned_reviewer_in_its_call_is_stopped_once_by_the_reply() {
    let lost = Err(Error::HostUnclear("spawn: timed out".into()));
    for reply in [opened(), lost] {
        let fx = Fx::new().await;
        let held = fx.link.hold("spawn");
        let (work, rv) = reviewer_sent(&fx).await;
        review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(stops(&fx), Vec::<String>::new());
        fx.link.answer("stop", stopped());
        held.send(reply).ok();
        stopped_once(&fx, rv).await;
    }
}

#[tokio::test]
async fn an_abandoned_reviewer_that_never_started_tells_nobody() {
    let fx = Fx::new().await;
    let held = fx.link.hold("spawn");
    let (work, rv) = reviewer_sent(&fx).await;
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    fx.link.away("vm", "host vm down");
    held.send(Err(Error::HostAway("host vm down".into()))).ok();
    eventually!("nothing is owed", owed(&fx).await.is_empty());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stops(&fx), Vec::<String>::new());
    untold(&fx, rv).await;
}

/// Its launch was not sent, so the reviewer waits in the queue when it is abandoned.
#[tokio::test]
async fn a_requeued_reviewer_owes_no_stop() {
    let fx = Fx::new().await;
    let held = fx.link.hold("spawn");
    let (work, rv) = reviewer_sent(&fx).await;
    held.send(Err(Error::HostAway("host vm down".into()))).ok();
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fx.run(rv).await.state, RunState::Closed);
    assert_eq!(stops(&fx), Vec::<String>::new());
    assert_eq!(owed(&fx).await, []);
    assert_eq!(owner_events(&fx).await, Vec::<String>::new());
}

// --- a reviewer with more than one launch ---

fn counted(input: u64) -> Tokens {
    Tokens {
        input,
        output: 1,
        cache_read: 0,
        cache_write: 0,
    }
}

fn stopped_with(input: u64) -> Result<HostReply, Error> {
    Ok(HostReply::Stopped {
        tokens: Some(counted(input)),
    })
}

/// A placed work run in review, its reviewer's worker open, and a relaunch of the reviewer that
/// its host answered with `reply`: the first launch stays open. Returns the work run, the
/// review run and its launches.
async fn relaunched_reviewer(fx: &Fx, reply: Error, then: RunState) -> (RunRow, i64, [String; 2]) {
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let rv = fx.launched(new, Some("vm"), "b2").await;
    fx.spawnable(&rv);
    let refused = matches!(reply, Error::HostRefused(_));
    fx.link.answer("relaunch", Err(reply));
    if refused {
        fx.link.answer("stop", stopped());
    }
    fleet_orchestrator::spawn::launch(&fx.ctx, rv.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    let relaunched = |c: &(String, HostCall)| matches!(c.1, HostCall::Relaunch { .. });
    eventually!("the relaunch is sent", {
        fx.link.calls().iter().filter(|c| relaunched(c)).count() == 1
    });
    eventually!("the reply is applied", {
        fx.run(rv.id).await.state == then && stops(fx).len() == usize::from(refused)
    });
    eventually!("nothing is owed", owed(fx).await.is_empty());
    // the call counts as open for a moment after the reply
    tokio::time::sleep(Duration::from_millis(100)).await;
    let launches = fx.store.list_launches(rv.id).await.unwrap();
    let [first, second] = &launches[..] else {
        panic!("{launches:?}");
    };
    assert_eq!(
        (first.ended_at, first.block_id.as_deref()),
        (None, Some("b2"))
    );
    assert_eq!(second.block_id, None);
    (work, rv.id, [first.id.clone(), second.id.clone()])
}

fn refused_launch() -> Error {
    Error::HostRefused("host vm: every account is held".into())
}

fn unclear_launch() -> Error {
    Error::HostUnclear("relaunch: timed out".into())
}

/// `launches` have an outcome with this verdict and these tokens, once, and so has the store;
/// the stats count each of them once.
async fn booked(fx: &Fx, rv: i64, verdict: Verdict, launches: &[(&String, u64)]) {
    let out = fx.store.list_outcomes(rv).await.unwrap();
    assert_eq!(out.len(), launches.len(), "{out:?}");
    let rows = fx.store.list_launches(rv).await.unwrap();
    for (launch, input) in launches {
        let o = out.iter().find(|o| o.launch_id == **launch).unwrap();
        assert_eq!(o.verdict, Some(verdict));
        assert_eq!(o.tokens, Some(counted(*input)));
        let l = rows.iter().find(|l| l.id == **launch).unwrap();
        assert_eq!(l.tokens, o.tokens);
        assert!(l.ended_at.is_some());
    }
    let stats = fleet_orchestrator::stats::compute(&out);
    let n: u32 = stats.iter().map(|g| g.n).sum();
    let tokens: u64 = stats.iter().map(|g| g.tokens).sum();
    assert_eq!(n as usize, launches.len());
    assert_eq!(tokens, launches.iter().map(|(_, t)| t + 1).sum::<u64>());
}

/// The worker of the first launch is stopped after what was asked before.
async fn first_is_stopped(fx: &Fx, rv: i64, verdict: Verdict, [first, second]: &[String; 2]) {
    eventually!("the first worker is stopped", {
        stops(fx).contains(first) && owed(fx).await.is_empty()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stops(fx).iter().filter(|l| *l == first).count(), 1);
    assert_eq!(fx.run(rv).await.state, RunState::Closed);
    booked(fx, rv, verdict, &[(first, 40)]).await;
    // a refused relaunch told the owner so itself
    let mut told = owner_events(fx).await;
    told.retain(|e| !e.contains(" spawn_failed: "));
    assert_eq!(told, Vec::<String>::new());
    assert!(stops(fx).iter().filter(|l| *l == second).count() <= 1);
}

#[tokio::test]
async fn a_reviewer_done_after_a_refused_relaunch_is_stopped_and_booked() {
    let fx = Fx::new().await;
    let (_, rv, ids) = relaunched_reviewer(&fx, refused_launch(), RunState::Running).await;
    fx.link.answer("stop", stopped_with(40));
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    first_is_stopped(&fx, rv, Verdict::Pass, &ids).await;
}

#[tokio::test]
async fn a_reviewer_abandoned_after_a_refused_relaunch_is_stopped_and_booked() {
    let fx = Fx::new().await;
    let (work, rv, ids) = relaunched_reviewer(&fx, refused_launch(), RunState::Running).await;
    fx.link.answer("stop", stopped_with(40));
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    first_is_stopped(&fx, rv, Verdict::Abandoned, &ids).await;
}

/// The relaunch never left the hub: the run is queued, its first worker is still there.
#[tokio::test]
async fn a_queued_reviewer_with_an_open_worker_is_stopped_and_booked() {
    let fx = Fx::new().await;
    let away = Error::HostAway("host vm down".into());
    let (work, rv, ids) = relaunched_reviewer(&fx, away, RunState::Queued).await;
    fx.link.answer("stop", stopped_with(40));
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    first_is_stopped(&fx, rv, Verdict::Abandoned, &ids).await;
}

#[tokio::test]
async fn an_unclear_relaunch_and_the_worker_before_it_are_stopped_newest_first() {
    let fx = Fx::new().await;
    let (work, rv, [first, second]) =
        relaunched_reviewer(&fx, unclear_launch(), RunState::Spawning).await;
    fx.link.answer("stop", stopped_with(7));
    fx.link.answer("stop", stopped_with(40));
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    eventually!("both are stopped", {
        stops(&fx).len() == 2 && owed(&fx).await.is_empty()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stops(&fx), [second.clone(), first.clone()]);
    booked(&fx, rv, Verdict::Abandoned, &[(&first, 40), (&second, 7)]).await;
    assert_eq!(owner_events(&fx).await, Vec::<String>::new());
}

/// What `ops::close` does: one event that names every launch, on the outcome of each.
#[tokio::test]
async fn two_launches_not_confirmed_stopped_are_told_in_one_event() {
    let closes = |by_review: bool| async move {
        let fx = Fx::new().await;
        let (work, rv, ids) = relaunched_reviewer(&fx, unclear_launch(), RunState::Spawning).await;
        fx.link.away("vm", "host vm down");
        if by_review {
            review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
        } else {
            let r = RunRef {
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Review,
            };
            let note = Some("abandoned");
            ops::close(&fx.ctx, &r, Verdict::Abandoned, note)
                .await
                .unwrap();
        }
        eventually!("the owner is told", !owner_events(&fx).await.is_empty());
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut left: Vec<String> = owed(&fx).await.into_iter().map(|(_, l)| l).collect();
        left.sort();
        let mut want = ids.to_vec();
        want.sort();
        assert_eq!(left, want);
        let events = owner_events(&fx).await;
        assert_eq!(events.len(), 1, "{events:?}");
        for n in [1, 2] {
            let text = format!("launch {n} not confirmed stopped");
            assert!(events[0].contains(&text), "{events:?}");
        }
        let mut notes: Vec<_> = fx.store.list_outcomes(rv).await.unwrap();
        notes.sort_by_key(|o| o.launches);
        let notes: Vec<_> = notes
            .into_iter()
            .map(|o| (o.launches, o.verdict, o.note))
            .collect();
        assert_eq!(notes.len(), 2);
        // the next start sends them again and tells nobody twice
        ops::send_owed_stops(&fx.ctx, Duration::ZERO).await.unwrap();
        assert_eq!(owner_events(&fx).await.len(), 1);
        notes
    };
    assert_eq!(closes(true).await, closes(false).await);
}

// --- fleetd dies, or the store fails, around the close of a reviewer ---

/// fleetd dies right after the review run is closed.
async fn dies_after_the_close(fx: &mut Fx, rv: i64, work: Option<i64>) {
    fx.store.stall_next_transition();
    let ctx = fx.ctx.clone();
    let task = tokio::spawn(async move {
        match work {
            Some(work) => review::on_changes_asked(&ctx, work).await,
            None => review::on_reviewer_done(&ctx, rv, Verdict::Pass, None).await,
        }
    });
    eventually!("closed", fx.run(rv).await.state == RunState::Closed);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    restart(fx);
}

#[tokio::test]
async fn a_crash_after_the_close_of_a_reviewer_leaves_its_stop_owed() {
    for (failed, by_work) in [(false, false), (false, true), (true, true)] {
        let mut fx = Fx::new().await;
        let (work, rv) = placed_reviewer(&fx).await;
        if failed {
            fx.store
                .transition(rv, RunState::Failed, Cause::Daemon, None)
                .await
                .unwrap();
        }
        dies_after_the_close(&mut fx, rv, by_work.then_some(work)).await;
        let launch = format!("l-{rv}");
        assert_eq!(owed(&fx).await, [(rv, launch.clone())]);
        fx.link.answer("stop", stopped());
        ops::send_owed_stops(&fx.ctx, Duration::ZERO).await.unwrap();
        assert_eq!(stops(&fx), [launch]);
        assert_eq!(owed(&fx).await, []);
    }
}

/// The close fails: the reviewer goes on, no later start stops it, and the next close does.
#[tokio::test]
async fn a_reviewer_whose_close_failed_owes_no_stop() {
    for by_work in [false, true] {
        let fx = Fx::new().await;
        let (work, rv) = placed_reviewer(&fx).await;
        let close = || async {
            match by_work {
                true => review::on_changes_asked(&fx.ctx, work).await,
                false => review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None).await,
            }
        };
        fx.store.fail_next_transition();
        close().await.unwrap_err();
        assert_eq!(fx.run(rv).await.state, RunState::Running);
        assert_eq!(owed(&fx).await, []);
        ops::send_owed_stops(&fx.ctx, Duration::ZERO).await.unwrap();
        assert_eq!(stops(&fx), Vec::<String>::new());
        fx.link.answer("stop", stopped());
        close().await.unwrap();
        eventually!("stopped", stops(&fx) == [format!("l-{rv}")]);
    }
}

/// The same for a queued reviewer and one whose launch is not decided.
#[tokio::test]
async fn a_relaunched_reviewer_whose_close_failed_owes_no_stop() {
    let away = Error::HostAway("host vm down".into());
    for (reply, state) in [
        (away, RunState::Queued),
        (unclear_launch(), RunState::Spawning),
    ] {
        let fx = Fx::new().await;
        let (work, rv, _) = relaunched_reviewer(&fx, reply, state).await;
        fx.store.fail_next_transition();
        review::on_changes_asked(&fx.ctx, work.id)
            .await
            .unwrap_err();
        assert_eq!(fx.run(rv).await.state, state);
        assert_eq!(owed(&fx).await, []);
        assert_eq!(stops(&fx), Vec::<String>::new());
    }
}

/// The host counts the tokens with its stop reply: the launch and its outcome both get the
/// larger number of each kind, and no number the database cannot sum.
#[tokio::test]
async fn tokens_of_a_stop_reply_reach_the_launch_and_its_outcome() {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    let launch = format!("l-{rv}");
    let seen = Tokens {
        input: 7,
        output: 3,
        cache_read: 0,
        cache_write: 9,
    };
    fx.store.add_launch_tokens(&launch, seen).await.unwrap();
    let counted = Tokens {
        input: u64::MAX,
        output: 1,
        cache_read: 5,
        cache_write: 11,
    };
    fx.link.answer(
        "stop",
        Ok(HostReply::Stopped {
            tokens: Some(counted),
        }),
    );
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    eventually!("the stop is confirmed", owed(&fx).await.is_empty());
    eventually!("the reply", !fx.link.calls().is_empty());
    let want = Some(Tokens {
        input: 1_000_000_000_000_000,
        output: 3,
        cache_read: 5,
        cache_write: 11,
    });
    let l = fx.store.latest_launch(rv).await.unwrap().unwrap();
    assert_eq!(l.tokens, want);
    let out = fx.store.list_outcomes(rv).await.unwrap();
    assert_eq!(out[0].tokens, want);
}

/// A launch that has no outcome yet takes its tokens all the same.
#[tokio::test]
async fn tokens_of_a_launch_without_an_outcome_are_kept() {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    let tokens = Tokens {
        input: u64::MAX,
        ..Tokens::default()
    };
    let launch = format!("l-{rv}");
    fx.store.raise_launch_tokens(&launch, tokens).await.unwrap();
    let l = fx.store.latest_launch(rv).await.unwrap().unwrap();
    assert_eq!(l.tokens.map(|t| t.input), Some(1_000_000_000_000_000));
    assert!(fx.store.list_outcomes(rv).await.unwrap().is_empty());
}

fn pr(sha: &str) -> PrInfo {
    PrInfo {
        number: 7,
        head_sha: sha.into(),
        base: "main".into(),
        merged: false,
        open: true,
    }
}

#[tokio::test]
async fn checks_find_pr_of_placed_run() {
    let fx = Fx::new().await;
    // a session of its own, as a run that started on the hub has: only the host guard keeps
    // the label off the hub's window `w1`
    let mut new = fx.insert("T-1", RunKind::Work, None).await;
    new.rex_session = Some("S-test".into());
    let run = fx.launched(new, Some("vm"), "b1").await;
    fx.row(&run, "vm", Some(HEAD)).await;
    fx.forge.set_pr(Some(pr(HEAD)));
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
    assert_eq!(fx.run(run.id).await.pr, Some(7));
    let calls = fx.forge.calls();
    assert!(
        calls
            .iter()
            .any(|c| c == "pr_for_branch demo/side fleet/T-1"),
        "{calls:?}"
    );
    assert_eq!(fx.rex_calls(), "");
}

#[tokio::test]
async fn placed_pr_url_uses_placed_repo() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    fx.store
        .set_checks(work.id, Some(7), None, Some(HEAD))
        .await
        .unwrap();
    let work = fx.run(work.id).await;
    assert_eq!(
        reviewq::run_pr_url(&*fx.store, &work).await.as_deref(),
        Some("https://github.com/demo/side/pull/7")
    );
}

/// A placed run with an open PR whose check failed with a log of `log`.
async fn red_ci(fx: &Fx, log: &str) -> RunRow {
    let run = fx.placed("T-1").await;
    fx.forge.set_pr(Some(pr(HEAD)));
    let c = CheckRun {
        id: 1,
        name: "test".into(),
        state: CheckState::Red,
        conclusion: Some("failure".into()),
        job_id: Some(1),
        workflow_run_id: None,
    };
    fx.forge.set_checks(vec![c]);
    fx.forge.set_log(1, log);
    run
}

fn said_as(outcome: SayOutcome) -> HostReply {
    HostReply::Said(SayResult {
        outcome,
        message: String::new(),
    })
}

fn said(fx: &Fx) -> Vec<String> {
    fx.link
        .calls()
        .into_iter()
        .filter_map(|(_, c)| match c {
            HostCall::Say { text, .. } => Some(text),
            _ => None,
        })
        .collect()
}

async fn ticks(fx: &Fx, n: usize) {
    for _ in 0..n {
        checks::tick(&fx.ctx, &fx.forge).await.unwrap();
        fx.clock.advance(Duration::from_secs(61));
    }
}

#[tokio::test]
async fn red_ci_text_travels_to_the_host() {
    let fx = Fx::new().await;
    let log = format!("a failing line of the log {}\n", "x".repeat(100)).repeat(200);
    let run = red_ci(&fx, &log).await;
    fx.link.answer("say", Ok(said_as(SayOutcome::Typed)));
    ticks(&fx, 1).await;
    let said = said(&fx);
    assert_eq!(said.len(), 1);
    let text = &said[0];
    assert!(text.contains("a failing line of the log"), "{text}");
    assert!(!text.contains(&run.run_dir), "{text}");
    assert!(
        text.ends_with("\n(cut, read the rest on the pull request)"),
        "{}",
        &text[text.len().saturating_sub(120)..]
    );
    assert!(text.len() < 8 * 1024 + 300, "{}", text.len());
}

#[tokio::test]
async fn inboxed_on_host_is_said_once() {
    let fx = Fx::new().await;
    red_ci(&fx, "boom\n").await;
    fx.link.answer("say", Ok(said_as(SayOutcome::Inboxed)));
    ticks(&fx, 3).await;
    assert_eq!(said(&fx).len(), 1);
}

#[tokio::test]
async fn host_away_keeps_the_fix_round() {
    let fx = Fx::new().await;
    let run = red_ci(&fx, "boom\n").await;
    fx.link.answer("say", Err(Error::HostAway("asleep".into())));
    ticks(&fx, 1).await;
    assert_eq!(fx.run(run.id).await.fix_rounds, 0);
    assert!(owner_events(&fx).await.is_empty());
    fx.link.answer("say", Ok(said_as(SayOutcome::Typed)));
    ticks(&fx, 1).await;
    assert_eq!(fx.run(run.id).await.fix_rounds, 1);
}

#[tokio::test]
async fn refused_say_is_never_resent() {
    let fx = Fx::new().await;
    red_ci(&fx, "boom\n").await;
    fx.link
        .answer("say", Err(Error::HostRefused("half done".into())));
    ticks(&fx, 3).await;
    assert_eq!(said(&fx).len(), 1);
    assert_eq!(owner_events(&fx).await.len(), 1);
}

fn comment(run: i64, id: &str) -> PrComment {
    PrComment {
        run_id: run,
        comment_id: id.into(),
        kind: "comment".into(),
        author: "ann".into(),
        author_class: "trusted".into(),
        state: "pending".into(),
        body: "rename the thing".into(),
        url: None,
        sha: Some(HEAD.into()),
        created_at: 1,
        handled_at: None,
    }
}

#[tokio::test]
async fn placed_pr_feedback_travels_and_waits_for_the_host() {
    let fx = Fx::new().await;
    let run = fx.placed("T-1").await;
    fx.store
        .set_checks(run.id, Some(7), None, Some(HEAD))
        .await
        .unwrap();
    let c = comment(run.id, "ic:1");
    fx.store.pr_comment_insert(&c).await.unwrap();
    let state = || async {
        let rows = fx.store.pr_comments(run.id, None).await.unwrap();
        rows[0].state.clone()
    };
    fx.link.answer("say", Err(Error::HostAway("asleep".into())));
    let row = fx.run(run.id).await;
    prloop::fix_round(&fx.ctx, &row, std::slice::from_ref(&c), &fx.cfg)
        .await
        .unwrap();
    assert_eq!(state().await, "pending");
    assert_eq!(fx.run(run.id).await.pr_rounds, 0);
    fx.link.answer("say", Ok(said_as(SayOutcome::Inboxed)));
    let row = fx.run(run.id).await;
    prloop::fix_round(&fx.ctx, &row, std::slice::from_ref(&c), &fx.cfg)
        .await
        .unwrap();
    assert_eq!(state().await, "followed");
    assert_eq!(fx.run(run.id).await.pr_rounds, 1);
    let text = said(&fx).pop().unwrap();
    assert!(text.contains("rename the thing"), "{text}");
    assert!(!text.contains(&run.run_dir), "{text}");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

/// A placed reviewer run of a placed work run, about to report.
async fn placed_reviewer(fx: &Fx) -> (i64, i64) {
    let work = fx.placed("T-1").await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    (work.id, fx.launched(new, Some("vm"), "b2").await.id)
}

/// A placed work run in review and its running reviewer, whose launch has no record of the
/// commit it named, as one an older hub sent.
async fn unrecorded_reviewer(fx: &Fx) -> (RunRow, i64) {
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let new = fx.insert("T-1", RunKind::Review, Some(work.id)).await;
    let rv = fx.launched(new, Some("vm"), "b2").await.id;
    fx.store.set_review_sha(rv, Some(HEAD)).await.unwrap();
    let key = format!("launch_sha:l-{rv}");
    fx.store.meta_delete(&key).await.unwrap();
    fx.spawnable(&work);
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    (work, rv)
}

/// The review run queued after `rv`, if there is one.
async fn next_review_run(fx: &Fx, work: &RunRow, rv: i64) -> Option<RunRow> {
    fx.store
        .find_run(&work.project, &work.ticket, RunKind::Review)
        .await
        .unwrap()
        .filter(|r| r.id != rv)
}

async fn review_done(fx: &Fx) -> Vec<String> {
    fake_store::all_events(&fx.store)
        .await
        .iter()
        .filter(|e| e.kind == "REVIEW_DONE")
        .map(events::format_line)
        .collect()
}

#[tokio::test]
async fn a_pass_of_a_launch_without_a_record_is_asked_again() {
    let fx = Fx::new().await;
    let (work, rv) = unrecorded_reviewer(&fx).await;
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("looks good"))
        .await
        .unwrap();
    let after = fx.run(work.id).await;
    assert_eq!((after.verdict, after.review_sha), (None, None));
    let next = next_review_run(&fx, &work, rv).await.expect("a new review");
    assert_eq!(next.state, RunState::Queued);
    let done = review_done(&fx).await;
    assert!(done[0].contains("not counted"), "{done:?}");
    assert!(done[0].contains("looks good"), "{done:?}");
}

#[tokio::test]
async fn a_fail_of_an_unknown_commit_still_counts() {
    let fx = Fx::new().await;
    let (work, rv) = unrecorded_reviewer(&fx).await;
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Fail, None)
        .await
        .unwrap();
    assert_eq!(fx.run(work.id).await.verdict.as_deref(), Some("fail"));
    assert!(next_review_run(&fx, &work, rv).await.is_none());
}

#[tokio::test]
async fn an_uncounted_pass_that_queues_nothing_is_told() {
    let fx = Fx::new().await;
    let (work, rv) = unrecorded_reviewer(&fx).await;
    fs::remove_file(fx.run_dir(&work).join("guard.json")).unwrap();
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    assert!(next_review_run(&fx, &work, rv).await.is_none());
    let told = owner_events(&fx).await;
    assert!(
        told.iter().any(|t| t.contains("no reviewer queued")),
        "{told:?}"
    );
}

#[tokio::test]
async fn an_uncounted_pass_without_auto_review_asks_for_none_and_says_why() {
    let mut fx = Fx::new().await;
    fx.cfg.review.auto = false;
    let cfg = fx.cfg.clone();
    fx.ctx.cfg_for = std::sync::Arc::new(move |_| cfg.clone());
    let (work, rv) = unrecorded_reviewer(&fx).await;
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    assert!(next_review_run(&fx, &work, rv).await.is_none());
    let done = review_done(&fx).await;
    assert!(!done[0].contains("reviewing again"), "{done:?}");
    let told = owner_events(&fx).await;
    assert!(
        told.iter()
            .any(|t| t.contains("did not count") && t.contains("commit")),
        "{told:?}"
    );
}

/// fleetd dies between the close of the reviewer and the queueing of the next one.
#[tokio::test]
async fn the_review_owed_by_an_uncounted_pass_survives_a_crash() {
    let mut fx = Fx::new().await;
    let (work, rv) = unrecorded_reviewer(&fx).await;
    dies_after_the_close(&mut fx, rv, None).await;
    assert!(next_review_run(&fx, &work, rv).await.is_none());
    // the hook is replayed, then fleetd starts
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    review::on_start(&fx.ctx).await;
    let next = next_review_run(&fx, &work, rv).await.expect("a new review");
    review::on_start(&fx.ctx).await;
    assert_eq!(next_review_run(&fx, &work, rv).await.unwrap().id, next.id);
    assert_eq!(owner_events(&fx).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_closed_reviewer_keeps_no_record_of_its_launches() {
    let fx = Fx::new().await;
    let (_, rv) = placed_reviewer(&fx).await;
    let keys = [format!("launch_sha:l-{rv}"), format!("launch_moved:l-{rv}")];
    fx.store.meta_set(&keys[1], NEW_HEAD).await.unwrap();
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    for key in keys {
        assert_eq!(fx.store.meta_get(&key).await.unwrap(), None, "{key}");
    }
}

#[tokio::test]
async fn a_failed_booking_still_stops_the_reviewer_on_its_host() {
    let fx = Fx::new().await;
    let (work, rv) = placed_reviewer(&fx).await;
    // one launch per verdict: booking the reviewer's `pass` fails
    fx.store
        .raw_connection()
        .unwrap()
        .execute("CREATE UNIQUE INDEX one_verdict ON launches(verdict)", ())
        .await
        .unwrap();
    fx.store
        .end_launch(&format!("l-{work}"), Verdict::Pass, None)
        .await
        .unwrap();
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, Some("ok"))
        .await
        .unwrap();
    for _ in 0..support::polls(5) {
        if !fx.link.calls().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let open = fx.store.latest_launch(rv).await.unwrap().unwrap();
    assert_eq!(open.ended_at, None, "the booking was meant to fail");
    assert_eq!(fx.link.calls().len(), 1);
}

fn inbox(fx: &Fx, run: &RunRow) -> String {
    fs::read_to_string(fx.run_dir(run).join("inbox.md")).unwrap_or_default()
}

async fn pending_relaunch(fx: &Fx, run: &RunRow) {
    fx.store
        .meta_set(&ops::relaunch_retry_key(run.id), "1:9999999999")
        .await
        .unwrap();
}

#[tokio::test]
async fn red_ci_waits_in_the_inbox_while_a_relaunch_is_pending() {
    let fx = Fx::new().await;
    let run = red_ci(&fx, "boom in the log\n").await;
    pending_relaunch(&fx, &run).await;
    ticks(&fx, 3).await;
    assert!(said(&fx).is_empty(), "said to the worker that is replaced");
    assert_eq!(inbox(&fx, &run).matches("boom in the log").count(), 1);
    assert_eq!(fx.run(run.id).await.fix_rounds, 1);
}

/// A placed run with PR 7 and one pending trusted comment.
async fn commented(fx: &Fx) -> (RunRow, PrComment) {
    let run = fx.placed("T-1").await;
    fx.store
        .set_checks(run.id, Some(7), None, Some(HEAD))
        .await
        .unwrap();
    let c = comment(run.id, "ic:1");
    fx.store.pr_comment_insert(&c).await.unwrap();
    (fx.run(run.id).await, c)
}

async fn round(fx: &Fx, run: &RunRow, comments: &[PrComment]) {
    let row = fx.run(run.id).await;
    let _ = prloop::fix_round(&fx.ctx, &row, comments, &fx.cfg).await;
}

async fn comment_state(fx: &Fx, run: &RunRow) -> String {
    let rows = fx.store.pr_comments(run.id, None).await.unwrap();
    rows[0].state.clone()
}

/// A second comment, `add the other thing`.
async fn second_comment(fx: &Fx, run: &RunRow) -> PrComment {
    let mut c = comment(run.id, "ic:2");
    c.body = "add the other thing".into();
    fx.store.pr_comment_insert(&c).await.unwrap();
    c
}

#[tokio::test]
async fn pr_round_waits_in_the_inbox_while_a_relaunch_is_pending() {
    let fx = Fx::new().await;
    let (run, c) = commented(&fx).await;
    pending_relaunch(&fx, &run).await;
    round(&fx, &run, std::slice::from_ref(&c)).await;
    round(&fx, &run, std::slice::from_ref(&c)).await;
    assert!(said(&fx).is_empty(), "said to the worker that is replaced");
    assert_eq!(inbox(&fx, &run).matches("rename the thing").count(), 1);
    assert_eq!(comment_state(&fx, &run).await, "pending");
    // a comment that joins the round travels with it
    let more = second_comment(&fx, &run).await;
    round(&fx, &run, std::slice::from_ref(&more)).await;
    let text = inbox(&fx, &run);
    assert!(said(&fx).is_empty());
    assert_eq!(text.matches("rename the thing").count(), 1, "{text}");
    assert_eq!(text.matches("add the other thing").count(), 1, "{text}");
}

#[tokio::test]
async fn a_joined_comment_does_not_resend_what_the_host_refused() {
    let fx = Fx::new().await;
    let (run, _) = commented(&fx).await;
    let flight = serde_json::json!({
        "file": "pr-feedback-1.md", "ids": ["ic:1"], "launch": format!("l-{}", run.id),
        "uncounted": true, "refused": true,
    });
    fx.store
        .meta_set(&format!("pr_flight:{}", run.id), &flight.to_string())
        .await
        .unwrap();
    let more = second_comment(&fx, &run).await;
    round(&fx, &run, std::slice::from_ref(&more)).await;
    assert!(fx.link.calls().is_empty());
    assert!(inbox(&fx, &run).contains("add the other thing"));
    assert_eq!(comment_state(&fx, &run).await, "pending");
}

#[tokio::test]
async fn red_ci_of_a_review_run_waits_for_its_host() {
    let fx = Fx::new().await;
    let run = red_ci(&fx, "boom\n").await;
    fx.to_review(&run).await;
    fx.link.away("vm", "asleep");
    ticks(&fx, 2).await;
    let now = fx.run(run.id).await;
    assert_eq!((now.state, now.fix_rounds), (RunState::Review, 0));
    assert_eq!(inbox(&fx, &run), "");
    assert!(owner_events(&fx).await.is_empty());
    let items = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert!(items.is_empty(), "{items:?}");
}

#[tokio::test]
async fn pr_round_of_a_review_run_waits_for_its_host() {
    let fx = Fx::new().await;
    let (run, c) = commented(&fx).await;
    fx.to_review(&run).await;
    fx.link.away("vm", "asleep");
    round(&fx, &run, std::slice::from_ref(&c)).await;
    let now = fx.run(run.id).await;
    assert_eq!((now.state, now.pr_rounds), (RunState::Review, 0));
    assert_eq!(comment_state(&fx, &run).await, "pending");
    assert_eq!(inbox(&fx, &run), "");
    let key = format!("pr_flight:{}", run.id);
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
}

/// A round the host was away for, so it is in flight, then the worker set `review`.
async fn flight_in_review(fx: &Fx) -> RunRow {
    let (run, c) = commented(fx).await;
    fx.link.answer("say", Err(Error::HostAway("asleep".into())));
    round(fx, &run, std::slice::from_ref(&c)).await;
    fx.to_review(&run).await
}

#[tokio::test]
async fn a_round_in_flight_in_review_is_said_once() {
    let replies: [Result<HostReply, Error>; 3] = [
        Ok(said_as(SayOutcome::Inboxed)),
        Err(Error::HostRefused("half done".into())),
        Err(Error::HostUnclear("timed out".into())),
    ];
    for reply in replies {
        let fx = Fx::new().await;
        let run = flight_in_review(&fx).await;
        let took = reply.is_ok();
        fx.link.answer("say", reply);
        // more replies than a fixed hub needs
        for _ in 0..3 {
            fx.link.answer("say", Ok(said_as(SayOutcome::Inboxed)));
        }
        for _ in 0..3 {
            round(&fx, &run, &[]).await;
        }
        assert_eq!(said(&fx).len(), 2, "one while away, one after");
        let want = if took { "followed" } else { "pending" };
        assert_eq!(comment_state(&fx, &run).await, want);
        assert_eq!(owner_events(&fx).await.len(), usize::from(!took));
    }
}

async fn follow(fx: &Fx) {
    let p = PrCommentParams {
        project: Some("demo".into()),
        run: "T-1".into(),
        comment_id: "ic:1".into(),
    };
    prloop::follow(&fx.ctx, &p).await.unwrap();
}

#[tokio::test]
async fn owner_follow_sends_a_refused_round_once_more() {
    let fx = Fx::new().await;
    let (run, c) = commented(&fx).await;
    let refuse = || Err(Error::HostRefused("half done".into()));
    fx.link.answer("say", refuse());
    round(&fx, &run, std::slice::from_ref(&c)).await;
    round(&fx, &run, std::slice::from_ref(&c)).await;
    assert_eq!(said(&fx).len(), 1);
    assert_eq!(inbox(&fx, &run).matches("rename the thing").count(), 1);
    fx.link.answer("say", refuse());
    follow(&fx).await;
    round(&fx, &run, std::slice::from_ref(&c)).await;
    assert_eq!(said(&fx).len(), 2);
    assert_eq!(inbox(&fx, &run).matches("rename the thing").count(), 1);
    fx.link.answer("say", Ok(said_as(SayOutcome::Typed)));
    follow(&fx).await;
    assert_eq!(said(&fx).len(), 3);
    assert_eq!(comment_state(&fx, &run).await, "followed");
    assert!(!inbox(&fx, &run).contains("rename the thing"), "twice");
}

#[tokio::test]
async fn an_unclear_round_settles_only_on_a_relaunch() {
    let fx = Fx::new().await;
    let (run, c) = commented(&fx).await;
    fx.link
        .answer("say", Err(Error::HostUnclear("timed out".into())));
    round(&fx, &run, std::slice::from_ref(&c)).await;
    let owner = owner_events(&fx).await.join("\n");
    assert!(
        owner.contains("may have arrived, look at the tab first"),
        "{owner}"
    );
    assert!(!owner.contains("not sent"), "{owner}");
    fx.to_review(&run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(comment_state(&fx, &run).await, "pending");
    // the relaunch takes the inbox
    relaunched(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(comment_state(&fx, &run).await, "followed");
    assert_eq!(said(&fx).len(), 1);
}

#[tokio::test]
async fn each_refused_ci_fix_notifies_the_owner() {
    let fx = Fx::new().await;
    red_ci(&fx, "boom\n").await;
    let refuse = || Err(Error::HostRefused("half done".into()));
    fx.link.answer("say", refuse());
    ticks(&fx, 1).await;
    fx.forge.set_pr(Some(pr(&"f".repeat(40))));
    fx.link.answer("say", refuse());
    ticks(&fx, 1).await;
    let sent = fx.notifier.0.lock().unwrap().clone();
    let n = sent
        .iter()
        .filter(|m| m.contains("CI fix not sent"))
        .count();
    assert_eq!(n, 2, "{sent:?}");
}

#[tokio::test]
async fn a_lasting_say_error_is_not_called_a_refusal() {
    let fx = Fx::new().await;
    let run = red_ci(&fx, "boom\n").await;
    fx.link.answer("say", Err(Error::Busy("locked".into())));
    ticks(&fx, 1).await;
    assert_eq!(fx.run(run.id).await.fix_rounds, 0);
    assert!(owner_events(&fx).await.is_empty());
    fx.link.answer("say", Err(Error::Other("too long".into())));
    ticks(&fx, 2).await;
    let owner = owner_events(&fx).await.join("\n");
    assert!(owner.contains("a retry cannot help: too long"), "{owner}");
    assert_eq!(said(&fx).len(), 2);
}

/// A round said to nobody (a relaunch was pending), so its note waits in the inbox, then
/// marked as one the host refused.
async fn refused_round(fx: &Fx) -> (RunRow, PrComment) {
    let (run, c) = commented(fx).await;
    pending_relaunch(fx, &run).await;
    round(fx, &run, std::slice::from_ref(&c)).await;
    let retry = ops::relaunch_retry_key(run.id);
    fx.store.meta_delete(&retry).await.unwrap();
    let mut f = flight(fx, &run).await.expect("a flight");
    f["refused"] = true.into();
    fx.store
        .meta_set(&format!("pr_flight:{}", run.id), &f.to_string())
        .await
        .unwrap();
    (run, c)
}

async fn flight(fx: &Fx, run: &RunRow) -> Option<serde_json::Value> {
    let key = format!("pr_flight:{}", run.id);
    let v = fx.store.meta_get(&key).await.unwrap();
    v.map(|v| serde_json::from_str(&v).unwrap())
}

async fn block(fx: &Fx, run: &RunRow) {
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, None)
        .await
        .unwrap();
}

/// A relaunch takes the inbox of the run and the host opens it.
async fn relaunched(fx: &Fx, run: &RunRow) {
    fx.spawnable(run);
    fx.link.answer("relaunch", opened());
    relaunch(fx, run).await;
    left_spawning(fx, run).await;
}

fn params(id: &str) -> PrCommentParams {
    PrCommentParams {
        project: Some("demo".into()),
        run: "T-1".into(),
        comment_id: id.into(),
    }
}

#[tokio::test]
async fn a_comment_joining_while_the_run_is_down_is_in_the_note() {
    let fx = Fx::new().await;
    let (run, _) = refused_round(&fx).await;
    block(&fx, &run).await;
    second_comment(&fx, &run).await;
    prloop::follow(&fx.ctx, &params("ic:2")).await.unwrap();
    let text = inbox(&fx, &run);
    assert_eq!(text.matches("rename the thing").count(), 1, "{text}");
    assert_eq!(text.matches("add the other thing").count(), 1, "{text}");
    relaunched(&fx, &run).await;
    round(&fx, &run, &[]).await;
    let rows = fx.store.pr_comments(run.id, None).await.unwrap();
    assert!(rows.iter().all(|c| c.state == "followed"), "{rows:?}");
}

#[tokio::test]
async fn a_dismissed_round_leaves_nothing_for_the_worker() {
    let fx = Fx::new().await;
    let (run, _) = refused_round(&fx).await;
    prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
    let text = inbox(&fx, &run);
    assert!(!text.contains("rename the thing"), "{text}");
    assert_eq!(flight(&fx, &run).await, None);
}

#[tokio::test]
async fn a_dismissed_comment_leaves_the_rest_of_its_round() {
    let fx = Fx::new().await;
    let (run, _) = refused_round(&fx).await;
    let more = second_comment(&fx, &run).await;
    round(&fx, &run, std::slice::from_ref(&more)).await;
    // in every state of the run
    block(&fx, &run).await;
    prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
    let text = inbox(&fx, &run);
    assert!(!text.contains("rename the thing"), "{text}");
    assert_eq!(text.matches("add the other thing").count(), 1, "{text}");
    let f = flight(&fx, &run).await.expect("a flight");
    assert_eq!(f["ids"], serde_json::json!(["ic:2"]));
    let file = fs::read_to_string(fx.run_dir(&run).join("pr-feedback-1.md")).unwrap();
    assert!(!file.contains("rename the thing"), "{file}");
}

#[tokio::test]
async fn a_note_of_another_round_does_not_settle_this_one() {
    let fx = Fx::new().await;
    let (run, _) = commented(&fx).await;
    let new = serde_json::json!({
        "file": "pr-feedback-1.md", "ids": ["ic:1"], "launch": format!("l-{}", run.id),
        "uncounted": true, "refused": true, "note": "this round's note\n",
    });
    fx.store
        .meta_set(&format!("pr_flight:{}", run.id), &new.to_string())
        .await
        .unwrap();
    fs::write(
        fx.run_dir(&run).join("inbox.md"),
        "read pr-feedback-1.md: old\n",
    )
    .unwrap();
    block(&fx, &run).await;
    relaunched(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(comment_state(&fx, &run).await, "pending");
}

#[tokio::test]
async fn dismissing_waits_for_the_run_lock_to_rewrite_the_inbox() {
    let fx = Fx::new().await;
    let (run, _) = refused_round(&fx).await;
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let guard = lock.lock().await;
    let p = params("ic:1");
    let dismiss = prloop::dismiss(&fx.ctx, &p);
    let early = tokio::time::timeout(std::time::Duration::from_millis(200), dismiss).await;
    assert!(early.is_err(), "the inbox was rewritten without the lock");
    assert!(inbox(&fx, &run).contains("rename the thing"));
    drop(guard);
}

/// A run in `review` whose pending comment is from somebody the policy does not trust.
async fn untrusted_in_review(fx: &Fx) -> RunRow {
    let (run, _) = commented(fx).await;
    let mut c = comment(run.id, "ic:9");
    c.author_class = "untrusted".into();
    c.state = "discuss".into();
    c.body = "from outside".into();
    fx.store.pr_comment_insert(&c).await.unwrap();
    fx.to_review(&run).await
}

async fn state_of(fx: &Fx, run: &RunRow, id: &str) -> String {
    let rows = fx.store.pr_comments(run.id, None).await.unwrap();
    rows.into_iter()
        .find(|c| c.comment_id == id)
        .expect("comment")
        .state
}

#[tokio::test]
async fn owner_follow_says_the_host_of_a_review_run_is_away() {
    let fx = Fx::new().await;
    let run = untrusted_in_review(&fx).await;
    fx.link.away("vm", "vm is asleep");
    let e = prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap_err();
    assert!(matches!(e, Error::HostAway(_)), "{e}");
    assert_eq!(state_of(&fx, &run, "ic:9").await, "discuss");
    assert_eq!(flight(&fx, &run).await, None);
    assert_eq!(inbox(&fx, &run), "");
    assert_eq!(fx.run(run.id).await.state, RunState::Review);
}

#[tokio::test]
async fn a_second_follow_sends_once_the_host_is_back() {
    let fx = Fx::new().await;
    let run = untrusted_in_review(&fx).await;
    fx.link.away("vm", "vm is asleep");
    prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap_err();
    fx.link.back("vm");
    fx.spawnable(&run);
    for method in ["relaunch", "spawn"] {
        fx.link
            .answer(method, Err(Error::HostAway("asleep again".into())));
    }
    // the relaunch may fail here: the text is on its way either way
    let _ = prloop::follow(&fx.ctx, &params("ic:9")).await;
    let dir = fx.run_dir(&run);
    let sent = ["inbox.md", "inbox.now.md"]
        .iter()
        .filter_map(|f| fs::read_to_string(dir.join(f)).ok())
        .collect::<String>();
    assert!(sent.contains("from outside"), "{sent}");
}

// --- the inbox of a placed run: waiting, inside a call, gone for good

const ON_ITS_WAY: &str =
    "a message to the worker is on its way, follow the comment again in a moment";

fn opened() -> Result<HostReply, Error> {
    Ok(HostReply::Spawned(Spawned {
        cwd: "/host/wt".into(),
        branch: Some("fleet/T-1".into()),
        session: "S-host".into(),
        window_id: "w7".into(),
        block_id: Some("b7".into()),
        label: "T-1".into(),
        account: None,
        model: None,
    }))
}

async fn relaunch(fx: &Fx, run: &RunRow) {
    let r = RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    };
    ops::relaunch_or_fail(&fx.ctx, &r, &SpawnOverrides::default())
        .await
        .unwrap();
}

/// The reply of a launch is applied by a detached task.
async fn left_spawning(fx: &Fx, run: &RunRow) -> RunState {
    for _ in 0..support::polls(10) {
        let state = fx.run(run.id).await.state;
        if state != RunState::Spawning {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the launch reply was not applied");
}

async fn until(what: &str, done: impl Fn() -> bool) {
    for _ in 0..support::polls(10) {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

/// The `inbox` of every launch sent to the host, in order.
fn launches(fx: &Fx) -> Vec<String> {
    fx.link
        .calls()
        .into_iter()
        .filter_map(|(_, c)| match c {
            HostCall::Spawn(spec) => Some(spec.inbox),
            HostCall::Relaunch { spec, .. } => Some(spec.inbox),
            _ => None,
        })
        .collect()
}

fn file(fx: &Fx, run: &RunRow, name: &str) -> String {
    fs::read_to_string(fx.run_dir(run).join(name)).unwrap_or_default()
}

fn times(text: &str, what: &str) -> usize {
    text.matches(what).count()
}

const A: &str = "rename the thing";
const B: &str = "add the other thing";

/// A run in review whose round (`ic:1`, and `ic:2` when `two`) left with a relaunch the host
/// has not answered.
async fn held_round(fx: &Fx, two: bool) -> (RunRow, oneshot::Sender<Result<HostReply, Error>>) {
    let (run, c) = commented(fx).await;
    let mut comments = vec![c];
    if two {
        comments.push(second_comment(fx, &run).await);
    }
    fx.to_review(&run).await;
    fx.spawnable(&run);
    let answer = fx.link.hold("relaunch");
    round(fx, &run, &comments).await;
    until("the launch", || launches(fx).len() == 1).await;
    assert_eq!(times(&file(fx, &run, "inbox.now.md"), A), 1);
    (run, answer)
}

async fn state_of_all(fx: &Fx, run: &RunRow) -> Vec<String> {
    let rows = fx.store.pr_comments(run.id, None).await.unwrap();
    rows.into_iter().map(|c| c.state).collect()
}

#[tokio::test]
async fn a_round_that_left_with_an_opened_launch_is_not_said_again() {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, false).await;
    for _ in 0..3 {
        round(&fx, &run, &[]).await;
    }
    assert_eq!(comment_state(&fx, &run).await, "pending");
    assert!(answer.send(opened()).is_ok());
    left_spawning(&fx, &run).await;
    for _ in 0..3 {
        round(&fx, &run, &[]).await;
    }
    assert_eq!(comment_state(&fx, &run).await, "followed");
    assert_eq!(fx.run(run.id).await.pr_rounds, 1);
    assert_eq!(fx.link.calls().len(), 1, "{:?}", fx.link.calls());
    assert_eq!(times(&file(&fx, &run, "inbox.carried.md"), A), 1);
    assert_eq!(file(&fx, &run, "inbox.now.md"), "");
    assert_eq!(file(&fx, &run, "inbox.md"), "");
}

/// A dismissal while the launch is held, then `reply`: what the next launch carries.
async fn dismissed_during_launch(
    two: bool,
    reply: Result<HostReply, Error>,
) -> (String, Vec<String>) {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, two).await;
    prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
    fx.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    assert!(answer.send(reply).is_ok());
    let state = left_spawning(&fx, &run).await;
    fx.link.answer("spawn", opened());
    fx.link.answer("relaunch", opened());
    if state == RunState::Queued {
        fleet_orchestrator::spawn::start(&fx.ctx, run.id)
            .await
            .unwrap();
    } else {
        relaunch(&fx, &run).await;
    }
    left_spawning(&fx, &run).await;
    for _ in 0..3 {
        round(&fx, &run, &[]).await;
    }
    assert!(said(&fx).is_empty());
    let next = launches(&fx).pop().unwrap();
    (next, state_of_all(&fx, &run).await)
}

#[tokio::test]
async fn a_comment_dismissed_during_a_launch_does_not_come_back_when_the_host_is_away() {
    let away = || Err(Error::HostAway("asleep".into()));
    let (next, _) = dismissed_during_launch(false, away()).await;
    assert_eq!(times(&next, A), 0, "{next}");
    let (next, states) = dismissed_during_launch(true, away()).await;
    assert_eq!((times(&next, A), times(&next, B)), (0, 1), "{next}");
    assert_eq!(states, ["dismissed", "followed"]);
}

#[tokio::test]
async fn a_comment_dismissed_during_a_launch_does_not_come_back_when_the_host_refuses() {
    let refused = || Err(Error::HostRefused("no".into()));
    let (next, _) = dismissed_during_launch(false, refused()).await;
    assert_eq!(times(&next, A), 0, "{next}");
    let (next, states) = dismissed_during_launch(true, refused()).await;
    assert_eq!((times(&next, A), times(&next, B)), (0, 1), "{next}");
    assert_eq!(states, ["dismissed", "followed"]);
}

#[tokio::test]
async fn a_comment_arriving_during_a_launch_gets_its_own_round() {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, false).await;
    let a = comment(run.id, "ic:1");
    let b = second_comment(&fx, &run).await;
    for _ in 0..2 {
        round(&fx, &run, &[a.clone(), b.clone()]).await;
    }
    assert_eq!(
        flight(&fx, &run).await.unwrap()["ids"],
        serde_json::json!(["ic:1"])
    );
    assert_eq!(times(&file(&fx, &run, "inbox.md"), B), 0);
    assert!(said(&fx).is_empty());
    assert!(answer.send(opened()).is_ok());
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(state_of_all(&fx, &run).await, ["followed", "pending"]);
    fx.to_review(&run).await;
    fx.link.answer("relaunch", opened());
    round(&fx, &run, std::slice::from_ref(&b)).await;
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(state_of_all(&fx, &run).await, ["followed", "followed"]);
    let all = launches(&fx);
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!((times(&all[1], A), times(&all[1], B)), (0, 1), "{}", all[1]);
    assert!(said(&fx).is_empty());
}

#[tokio::test]
async fn a_comment_arriving_during_a_launch_that_finds_the_host_away_is_sent_once() {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, false).await;
    let a = comment(run.id, "ic:1");
    let b = second_comment(&fx, &run).await;
    round(&fx, &run, &[a.clone(), b.clone()]).await;
    assert!(answer.send(Err(Error::HostAway("asleep".into()))).is_ok());
    assert_eq!(left_spawning(&fx, &run).await, RunState::Queued);
    round(&fx, &run, &[a, b]).await;
    fx.link.answer("spawn", opened());
    fx.link.answer("relaunch", opened());
    fleet_orchestrator::spawn::start(&fx.ctx, run.id)
        .await
        .unwrap();
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    let next = launches(&fx).pop().unwrap();
    assert_eq!((times(&next, A), times(&next, B)), (1, 1), "{next}");
    assert_eq!(state_of_all(&fx, &run).await, ["followed", "followed"]);
    assert!(said(&fx).is_empty());
}

#[tokio::test]
async fn owner_follow_during_a_launch_is_refused_and_records_nothing() {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, false).await;
    let mut c = comment(run.id, "ic:9");
    c.author_class = "untrusted".into();
    c.state = "discuss".into();
    c.body = "from outside".into();
    fx.store.pr_comment_insert(&c).await.unwrap();
    let before = flight(&fx, &run).await;
    let e = prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap_err();
    assert_eq!(e.to_string(), ON_ITS_WAY);
    assert_eq!(state_of(&fx, &run, "ic:9").await, "discuss");
    assert_eq!(flight(&fx, &run).await, before);
    assert_eq!(times(&file(&fx, &run, "inbox.md"), "from outside"), 0);
    assert!(answer.send(opened()).is_ok());
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    fx.to_review(&run).await;
    fx.link.answer("relaunch", opened());
    prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap();
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(state_of(&fx, &run, "ic:9").await, "followed");
    let all = launches(&fx);
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(times(&all[1], "from outside"), 1, "{}", all[1]);
}

/// A round of two comments whose note goes to the host in a late say that has no answer yet.
async fn held_say(fx: &Fx) -> (RunRow, oneshot::Sender<Result<HostReply, Error>>) {
    let (run, c) = commented(fx).await;
    let d = second_comment(fx, &run).await;
    pending_relaunch(fx, &run).await;
    round(fx, &run, &[c, d]).await;
    let note = file(fx, &run, "inbox.md");
    fs::write(fx.run_dir(&run).join("inbox.md"), "").unwrap();
    fx.spawnable(&run);
    let launch = fx.link.hold("relaunch");
    relaunch(fx, &run).await;
    until("the launch", || launches(fx).len() == 1).await;
    // the note reaches the hub's inbox while the launch is open
    fs::write(fx.run_dir(&run).join("inbox.md"), &note).unwrap();
    let say = fx.link.hold("say");
    assert!(launch.send(opened()).is_ok());
    until("the late say", || said(fx).len() == 1).await;
    assert_eq!(file(fx, &run, "inbox.now.md"), note);
    assert_eq!(file(fx, &run, "inbox.md"), "");
    (run, say)
}

/// The late say's reply is applied once `inbox.now.md` is gone.
async fn say_applied(fx: &Fx, run: &RunRow) {
    let path = fx.run_dir(run).join("inbox.now.md");
    until("the say reply", || !path.exists()).await;
}

#[tokio::test]
async fn a_dismissal_during_a_late_say_that_is_taken_leaves_nothing_behind() {
    for all in [false, true] {
        let fx = Fx::new().await;
        let (run, say) = held_say(&fx).await;
        prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
        if all {
            prloop::dismiss(&fx.ctx, &params("ic:2")).await.unwrap();
        }
        assert!(say.send(Ok(said_as(SayOutcome::Typed))).is_ok());
        say_applied(&fx, &run).await;
        round(&fx, &run, &[]).await;
        assert_eq!(file(&fx, &run, "inbox.md"), "");
        let gone = file(&fx, &run, "inbox.carried.md");
        assert_eq!(
            (times(&gone, A), times(&gone, B)),
            (0, usize::from(!all)),
            "{gone}"
        );
        let second = if all { "dismissed" } else { "followed" };
        assert_eq!(state_of_all(&fx, &run).await, ["dismissed", second]);
        assert_eq!(said(&fx).len(), 1);
    }
}

#[tokio::test]
async fn a_dismissal_during_a_late_say_that_is_refused_keeps_the_rest() {
    for all in [false, true] {
        let fx = Fx::new().await;
        let (run, say) = held_say(&fx).await;
        prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
        if all {
            prloop::dismiss(&fx.ctx, &params("ic:2")).await.unwrap();
        }
        assert!(say.send(Err(Error::HostRefused("no".into()))).is_ok());
        say_applied(&fx, &run).await;
        let kept = file(&fx, &run, "inbox.md");
        assert_eq!(
            (times(&kept, A), times(&kept, B)),
            (0, usize::from(!all)),
            "{kept}"
        );
        assert_eq!(times(&file(&fx, &run, "inbox.carried.md"), B), 0);
    }
}

/// The host relaunched the worker of `l` on its own.
async fn adopted(fx: &Fx, run: &RunRow, l: &LaunchRow, block: Option<&str>) {
    let own = SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: LaunchRef {
            run: run.id,
            launch_id: "44444444-4444-4444-8444-444444444444".into(),
            launch_n: l.n + 1,
        },
        ts_ms: 1_766_138_400_000,
        body: SignalBody::Launched {
            replaces: l.id.clone(),
            spawned: Spawned {
                cwd: "/host/wt".into(),
                branch: None,
                session: "S-host".into(),
                window_id: "w8".into(),
                block_id: block.map(str::to_owned),
                label: "T-1".into(),
                account: None,
                model: None,
            },
        },
    })
    .unwrap();
    apply_batch(&fx.ctx, None, Some(&fx.ctx), "vm", vec![own])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_late_say_is_settled_after_a_dismissal_and_an_adoption() {
    for block in [Some("b8"), None] {
        for taken in [true, false] {
            let fx = Fx::new().await;
            let (run, say) = held_say(&fx).await;
            prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
            let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
            adopted(&fx, &run, &l, block).await;
            let reply = match taken {
                true => Ok(said_as(SayOutcome::Typed)),
                false => Err(Error::HostRefused("no".into())),
            };
            assert!(say.send(reply).is_ok());
            say_applied(&fx, &run).await;
            let (kept, gone) = (
                file(&fx, &run, "inbox.md"),
                file(&fx, &run, "inbox.carried.md"),
            );
            assert_eq!((times(&kept, A), times(&gone, A)), (0, 0));
            let want = if taken { (0, 1) } else { (1, 0) };
            assert_eq!((times(&kept, B), times(&gone, B)), want, "{block:?}");
        }
    }
}

#[tokio::test]
async fn a_restart_during_a_late_say_does_not_stop_the_round() {
    let fx = Fx::new().await;
    let (run, _say) = held_say(&fx).await;
    let mut c = comment(run.id, "ic:9");
    c.author_class = "untrusted".into();
    c.state = "discuss".into();
    c.body = "from outside".into();
    fx.store.pr_comment_insert(&c).await.unwrap();
    let e = prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap_err();
    assert_eq!(e.to_string(), ON_ITS_WAY);
    fleet_orchestrator::spawn::settle_inboxes(&fx.ctx)
        .await
        .unwrap();
    // no longer on its way: what the owner follows now joins the round
    pending_relaunch(&fx, &run).await;
    prloop::follow(&fx.ctx, &params("ic:9")).await.unwrap();
    fx.link.answer("relaunch", opened());
    relaunch(&fx, &run).await;
    left_spawning(&fx, &run).await;
    round(&fx, &run, &[]).await;
    assert_eq!(state_of_all(&fx, &run).await, ["followed"; 3]);
    let last = launches(&fx).pop().unwrap();
    for text in [A, B, "from outside"] {
        assert_eq!(times(&last, text), 1, "{last}");
    }
}

#[tokio::test]
async fn a_round_is_settled_when_the_host_relaunched_with_it() {
    let fx = Fx::new().await;
    let (run, answer) = held_round(&fx, false).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(
        answer
            .send(Err(Error::HostUnclear("timed out".into())))
            .is_ok()
    );
    adopted(&fx, &run, &l, Some("b8")).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert_eq!(file(&fx, &run, "inbox.now.md"), "");
    assert_eq!(times(&file(&fx, &run, "inbox.carried.md"), A), 1);
    round(&fx, &run, &[]).await;
    assert_eq!(comment_state(&fx, &run).await, "followed");
    assert!(said(&fx).is_empty());
}

#[tokio::test]
async fn a_note_of_a_run_that_moved_to_the_hub_is_still_kept_in_step() {
    let fx = Fx::new().await;
    let (run, c) = commented(&fx).await;
    pending_relaunch(&fx, &run).await;
    round(&fx, &run, std::slice::from_ref(&c)).await;
    fx.store
        .raw_connection()
        .unwrap()
        .execute("UPDATE runs SET host = NULL", ())
        .await
        .unwrap();
    block(&fx, &run).await;
    let d = second_comment(&fx, &run).await;
    round(&fx, &run, &[c, d]).await;
    // a hub run's note points at the file, which holds the comments
    let pointer = "read pr-feedback-1.md";
    let text = inbox(&fx, &run);
    assert_eq!((times(&text, A), times(&text, pointer)), (0, 1), "{text}");
    let doc = file(&fx, &run, "pr-feedback-1.md");
    assert_eq!((times(&doc, A), times(&doc, B)), (1, 1), "{doc}");
    prloop::dismiss(&fx.ctx, &params("ic:1")).await.unwrap();
    let text = inbox(&fx, &run);
    assert_eq!((times(&text, A), times(&text, pointer)), (0, 1), "{text}");
    let doc = file(&fx, &run, "pr-feedback-1.md");
    assert_eq!((times(&doc, A), times(&doc, B)), (0, 1), "{doc}");
    prloop::dismiss(&fx.ctx, &params("ic:2")).await.unwrap();
    assert_eq!(times(&inbox(&fx, &run), pointer), 0);
}

const REBASING: &str = "the worktree is stopped in a rebase of its branch";
const NEW_HEAD: &str = "89abcdef0123456789abcdef0123456789abcdef";

fn refuse(why: &str) -> Result<HostReply, Error> {
    Err(Error::HostRefused(format!("host vm: {why}")))
}

/// A queue pass with `vm` in `state`; the hub is allowed too and has room.
async fn pass(fx: &Fx, state: WorkerState) {
    let mut vm = queue_fx::vm_cfg(Some(4));
    vm.role = HostRole::Worker;
    vm.accept = vec!["demo".into()];
    let mut load = queue_fx::sample(64.0, 0.0);
    load.ncpu = 16;
    let workers = [WorkerHost {
        cfg: vm,
        state,
        draining: false,
        beat: Some(Beat {
            sample: load.clone(),
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }];
    let cfg = fx.cfg.clone();
    let cfg_for = move |_: &str| {
        let mut c = cfg.clone();
        c.requires.hosts = Some(vec!["vm".into(), "mac".into()]);
        c.machine.name = Some("mac".into());
        c
    };
    pass_placed(
        &*fx.store,
        &queue_fx::FakeSampler(queue_fx::sample(64.0, 0.0)),
        &cfg_for,
        &*fx.clock,
        &fx.ctx,
        &fx.cfg.capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        &workers,
    )
    .await
    .unwrap();
}

fn specs(fx: &Fx) -> Vec<SpawnSpec> {
    fx.link
        .calls()
        .into_iter()
        .filter_map(|(_, c)| match c {
            HostCall::Spawn(s) => Some(*s),
            _ => None,
        })
        .collect()
}

/// A placed work run in review whose reviewer was just refused for a stopped rebase.
async fn refused_reviewer(fx: &Fx) -> (RunRow, i64) {
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let rv = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a review run");
    fx.spawnable(&work);
    fx.link.answer("spawn", refuse(REBASING));
    pass(fx, WorkerState::Up).await;
    eventually!(
        "the reviewer waits",
        fx.run(rv).await.state == RunState::Queued && !owner_events(fx).await.is_empty()
    );
    (work, rv)
}

fn wait(fx: &Fx) {
    fx.clock.advance(Duration::from_secs(301));
}

/// The hub's record of a reviewer that waits: `<asks>:<not before>`.
async fn retry_key(fx: &Fx, rv: i64) -> Option<String> {
    fx.store
        .meta_get(&format!("rebase_retry:{rv}"))
        .await
        .unwrap()
}

async fn told_of_rebase(fx: &Fx, work: i64) -> bool {
    fx.store
        .was_notified(work, "worktree_elsewhere")
        .await
        .unwrap()
}

fn relaunches(fx: &Fx) -> usize {
    let calls = fx.link.calls();
    let relaunch = |c: &&(String, HostCall)| matches!(c.1, HostCall::Relaunch { .. });
    calls.iter().filter(relaunch).count()
}

#[tokio::test]
async fn a_reviewer_refused_for_a_rebase_waits_and_starts_by_itself() {
    let mut fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    let row = fx.run(rv).await;
    assert_eq!(
        row.waiting_reason.as_deref(),
        Some("waiting: the worktree on vm is stopped in a rebase")
    );
    assert!(fx.store.list_outcomes(rv).await.unwrap().is_empty());
    let told = owner_events(&fx).await;
    assert!(told[0].contains("stopped rebase"), "{told:?}");

    // not again at once
    pass(&fx, WorkerState::Up).await;
    assert_eq!(specs(&fx).len(), 1);

    // the hub restarts, the host is away: the reviewer goes nowhere else
    restart(&mut fx);
    wait(&fx);
    pass(&fx, WorkerState::Down).await;
    assert_eq!(specs(&fx).len(), 1);
    assert_eq!(fx.run(rv).await.state, RunState::Queued);

    fx.link.answer("spawn", refuse(REBASING));
    pass(&fx, WorkerState::Up).await;
    eventually!(
        "asked again",
        specs(&fx).len() == 2 && fx.run(rv).await.state == RunState::Queued
    );
    assert_eq!(owner_events(&fx).await.len(), 1);

    wait(&fx);
    fx.link.answer("spawn", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(specs(&fx)[2].reuse_run, Some(work.id));
    assert_eq!(retry_key(&fx, rv).await, None);
    let slot = fx.store.was_notified(work.id, "worktree_elsewhere").await;
    assert!(!slot.unwrap());
    assert_eq!(owner_events(&fx).await.len(), 1);
}

#[tokio::test]
async fn the_waiting_reviewer_takes_the_head_the_rebase_left() {
    let fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    let moved = format!("the worktree is now at {NEW_HEAD}");
    fx.link.answer("spawn", refuse(&moved));
    pass(&fx, WorkerState::Up).await;
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    // named once the launch that reads it opened
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(HEAD));
    let placed = fx.store.placed(work.id).await.unwrap().unwrap();
    assert_eq!(placed.head_sha.as_deref(), Some(NEW_HEAD));
    fx.link.answer("spawn", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(NEW_HEAD));
    let sent = &specs(&fx)[2];
    assert_eq!(sent.review_sha.as_deref(), Some(NEW_HEAD));
    assert!(sent.brief.contains(NEW_HEAD), "{}", sent.brief);
    assert!(!sent.brief.contains(HEAD), "{}", sent.brief);
}

#[tokio::test]
async fn a_close_while_the_reviewer_waits_leaves_nothing_to_start() {
    let fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    // the worker only: the reviewer was never opened
    fx.link.answer("stop", stopped());
    let r = RunRef {
        project: work.project.clone(),
        ticket: work.ticket.clone(),
        kind: work.kind,
    };
    ops::close(&fx.ctx, &r, Verdict::Pass, None).await.unwrap();
    assert_eq!(fx.run(rv).await.state, RunState::Closed);
    wait(&fx);
    pass(&fx, WorkerState::Up).await;
    assert_eq!(specs(&fx).len(), 1);
}

#[tokio::test]
async fn the_rebase_wait_backs_off_to_five_minutes() {
    let fx = Fx::new().await;
    let (_, rv) = refused_reviewer(&fx).await;
    let after = |asked: u32, secs: i64| {
        format!(
            "{asked}:{}",
            fleet_orchestrator::clock::Clock::now(&*fx.clock).as_second() + secs
        )
    };
    assert_eq!(retry_key(&fx, rv).await, Some(after(1, 60)));
    for (asked, secs) in [(2, 120), (3, 240), (4, 300), (5, 300)] {
        wait(&fx);
        fx.link.answer("spawn", refuse(REBASING));
        pass(&fx, WorkerState::Up).await;
        let want = Some(after(asked, secs));
        eventually!("asked again", retry_key(&fx, rv).await == want);
        eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    }
}

/// The reviewer opened, then its worker died and the hub's next launch meets a stopped rebase.
#[tokio::test]
async fn a_refused_relaunch_of_a_dead_reviewer_waits() {
    let fx = Fx::new().await;
    let (_, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    fx.link.answer("spawn", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    fx.store
        .transition(rv, RunState::Failed, Cause::Worker, Some("died".into()))
        .await
        .unwrap();
    fx.link.answer("relaunch", refuse(REBASING));
    relaunch(&fx, &fx.run(rv).await).await;
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    assert!(retry_key(&fx, rv).await.is_some());

    wait(&fx);
    fx.link.answer("relaunch", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(relaunches(&fx), 2);
}

/// A refusal that says the worker still runs leaves it its run.
#[tokio::test]
async fn a_refused_relaunch_of_a_live_reviewer_keeps_it() {
    let fx = Fx::new().await;
    let (_, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    fx.link.answer("spawn", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    let alive = format!("{REBASING}; its worker still runs");
    fx.link.answer("relaunch", refuse(&alive));
    relaunch(&fx, &fx.run(rv).await).await;
    eventually!(
        "the run stays",
        relaunches(&fx) == 1 && fx.run(rv).await.state == RunState::Running
    );
    assert_eq!(retry_key(&fx, rv).await, None);
}

/// The first reviewer is running, on `HEAD`.
async fn running_reviewer(fx: &Fx) -> (RunRow, i64) {
    let (work, rv) = refused_reviewer(fx).await;
    wait(fx);
    fx.link.answer("spawn", opened());
    pass(fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    (work, rv)
}

/// The host judged the reviewer dead and named the new head, then refused the relaunch for
/// another reason: the old launch stays, and its verdict is of the commit it read.
#[tokio::test]
async fn a_verdict_of_the_old_launch_names_the_commit_it_read() {
    let fx = Fx::new().await;
    let (work, rv) = running_reviewer(&fx).await;
    let moved = format!("the worktree is now at {NEW_HEAD}");
    fx.link.answer("relaunch", refuse(&moved));
    relaunch(&fx, &fx.run(rv).await).await;
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    fx.link
        .answer("relaunch", refuse("not relaunched: no account"));
    pass(&fx, WorkerState::Up).await;
    eventually!("the old launch stays", {
        relaunches(&fx) == 2 && fx.run(rv).await.state == RunState::Running
    });
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(fx.run(work.id).await.review_sha.as_deref(), Some(HEAD));
}

fn from_host(at: LaunchRef, body: SignalBody) -> SignalEnvelope {
    SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at,
        ts_ms: 1_766_138_400_000,
        body,
    })
    .unwrap()
}

async fn latest(fx: &Fx, run: i64) -> LaunchRef {
    let l = fx.store.latest_launch(run).await.unwrap().unwrap();
    LaunchRef {
        run,
        launch_id: l.id,
        launch_n: l.n,
    }
}

/// The host replaces `old` with a launch of its own, and the hub hears of it.
async fn host_relaunches(fx: &Fx, old: &LaunchRef) {
    let Ok(HostReply::Spawned(spawned)) = opened() else {
        panic!("a spawn reply");
    };
    let at = LaunchRef {
        run: old.run,
        launch_id: uuid::Uuid::new_v4().to_string(),
        launch_n: old.launch_n + 1,
    };
    let body = SignalBody::Launched {
        replaces: old.launch_id.clone(),
        spawned,
    };
    let news = vec![from_host(at.clone(), body)];
    let stop = apply_batch(&fx.ctx, None, Some(&fx.ctx), "vm", news)
        .await
        .unwrap();
    assert!(stop.stop.is_empty(), "{stop:?}");
    let launches = fx.store.list_launches(old.run).await.unwrap();
    assert!(
        launches.iter().any(|l| l.id == at.launch_id),
        "{launches:?}"
    );
    assert_eq!(fx.run(old.run).await.state, RunState::Running);
}

/// The reviewer passes: the commit its work run records.
async fn passes(fx: &Fx, work: &RunRow, rv: i64) -> (Option<String>, Option<String>) {
    review::on_reviewer_done(&fx.ctx, rv, Verdict::Pass, None)
        .await
        .unwrap();
    let work = fx.run(work.id).await;
    let verdict = work.verdict;
    (verdict, work.review_sha)
}

/// The head moved under the running reviewer: the hub's relaunch is refused for it.
async fn refused_for_the_new_head(fx: &Fx, rv: i64) {
    let moved = format!("the worktree is now at {NEW_HEAD}");
    fx.link.answer("relaunch", refuse(&moved));
    relaunch(fx, &fx.run(rv).await).await;
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
}

#[tokio::test]
async fn a_reviewer_the_host_relaunched_read_the_commit_the_hub_sent_it() {
    let fx = Fx::new().await;
    let (work, rv) = running_reviewer(&fx).await;
    let old = latest(&fx, rv).await;
    host_relaunches(&fx, &old).await;
    let got = passes(&fx, &work, rv).await;
    assert_eq!(got, (Some("pass".into()), Some(HEAD.into())));
}

/// The launch with the new head opened and its reply was lost: the host's next launch of the
/// reviewer read that head.
#[tokio::test]
async fn an_adopted_reviewer_after_a_lost_reply_names_the_new_head() {
    let fx = Fx::new().await;
    let (work, rv) = running_reviewer(&fx).await;
    refused_for_the_new_head(&fx, rv).await;
    let lost = Err(Error::HostUnclear("vm: no answer".into()));
    fx.link.answer("relaunch", lost);
    pass(&fx, WorkerState::Up).await;
    eventually!("sent", relaunches(&fx) == 2);
    let sent = latest(&fx, rv).await;
    host_relaunches(&fx, &sent).await;
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(NEW_HEAD));
    assert_eq!(fx.store.meta_get(&head_key(rv)).await.unwrap(), None);
    let got = passes(&fx, &work, rv).await;
    assert_eq!(got, (Some("pass".into()), Some(NEW_HEAD.into())));
}

/// The launch with the new head was refused: before or after the host stored that head, the hub
/// cannot tell. What the host then launches by itself counts for no commit.
#[tokio::test]
async fn a_reviewer_that_may_have_read_either_head_is_asked_again() {
    for why in [
        "not relaunched: no account",
        "the launch opened no tab: rex failed",
    ] {
        let fx = Fx::new().await;
        let (work, rv) = running_reviewer(&fx).await;
        let old = latest(&fx, rv).await;
        refused_for_the_new_head(&fx, rv).await;
        fx.link.answer("relaunch", refuse(why));
        pass(&fx, WorkerState::Up).await;
        eventually!("the old launch stays", {
            relaunches(&fx) == 2 && fx.run(rv).await.state == RunState::Running
        });
        host_relaunches(&fx, &old).await;
        let pending = fx.store.meta_get(&head_key(rv)).await.unwrap();
        assert_eq!(pending.as_deref(), Some(NEW_HEAD), "{why}");
        assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(HEAD), "{why}");
        assert_eq!(passes(&fx, &work, rv).await, (None, None), "{why}");
        let next = fx
            .store
            .find_run(&work.project, &work.ticket, RunKind::Review)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.id, rv, "{why}");
        assert_eq!(next.state, RunState::Queued);
        assert_eq!(next.review_sha.as_deref(), Some(NEW_HEAD));
    }
}

/// The host says it once per launch: news that arrives while a launch is in its call is kept.
#[tokio::test]
async fn a_moved_head_heard_while_the_launch_is_in_its_call_is_not_lost() {
    let fx = Fx::new().await;
    let (_, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    let held = fx.link.hold("spawn");
    pass(&fx, WorkerState::Up).await;
    eventually!("sent", specs(&fx).len() == 2);
    assert_eq!(fx.run(rv).await.state, RunState::Spawning);
    let body = SignalBody::NeedsOwner {
        reason: "launch_waits".into(),
        text: format!("waiting: the worktree is now at {NEW_HEAD}"),
    };
    let news = vec![from_host(specs(&fx)[1].at.clone(), body)];
    apply_batch(&fx.ctx, None, Some(&fx.ctx), "vm", news)
        .await
        .unwrap();
    held.send(opened()).unwrap();
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    let work = fx.run(rv).await.parent_run.unwrap();
    eventually!("the row has the head", {
        let row = fx.store.placed(work).await.unwrap().unwrap();
        row.head_sha.as_deref() == Some(NEW_HEAD)
    });
    fx.link.answer("relaunch", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(NEW_HEAD));
}

fn moved_news(at: LaunchRef) -> SignalEnvelope {
    let body = SignalBody::NeedsOwner {
        reason: "launch_waits".into(),
        text: format!("waiting: the worktree is now at {NEW_HEAD}"),
    };
    from_host(at, body)
}

/// The news names the launch the run keeps, and arrives while a later one is in its call.
#[tokio::test]
async fn a_moved_head_is_not_lost_when_the_next_launch_is_refused() {
    let fx = Fx::new().await;
    let (_, rv) = running_reviewer(&fx).await;
    let old = latest(&fx, rv).await;
    let held = fx.link.hold("relaunch");
    relaunch(&fx, &fx.run(rv).await).await;
    eventually!("sent", relaunches(&fx) == 1);
    let news = vec![moved_news(old)];
    apply_batch(&fx.ctx, None, Some(&fx.ctx), "vm", news)
        .await
        .unwrap();
    held.send(refuse("not relaunched: no account")).unwrap();
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
}

/// fleetd died between the reply that opened the launch and the news kept for it.
#[tokio::test]
async fn a_kept_moved_head_is_taken_when_fleetd_starts() {
    let fx = Fx::new().await;
    let (_, rv) = running_reviewer(&fx).await;
    let old = latest(&fx, rv).await;
    let key = format!("launch_moved:{}", old.launch_id);
    fx.store.meta_set(&key, NEW_HEAD).await.unwrap();
    review::on_start(&fx.ctx).await;
    assert_eq!(fx.run(rv).await.state, RunState::Queued);
}

/// The head of the row changed between the launch and its resend: the host may have stored
/// either brief.
#[tokio::test]
async fn a_launch_sent_with_two_commits_counts_for_none() {
    let fx = Fx::new().await;
    let (work, rv) = unclear_reviewer(&fx).await;
    // the first brief named no commit
    assert_eq!(fx.run(rv).await.review_sha, None);
    fx.store.set_review_sha(rv, Some(NEW_HEAD)).await.unwrap();
    fx.clock.advance(Duration::from_secs(3600));
    fx.link.answer("spawn", opened());
    Liveness::new()
        .pass(&fx.ctx, &Default::default())
        .await
        .unwrap();
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(passes(&fx, &work, rv).await, (None, None));
}

fn head_key(review: i64) -> String {
    format!("rebase_head:{review}")
}

/// What the host sends when its own relaunch of the reviewer finds another head.
#[tokio::test]
async fn a_head_the_host_reports_is_taken_and_relaunched() {
    let fx = Fx::new().await;
    let (_, rv) = running_reviewer(&fx).await;
    let l = fx.store.latest_launch(rv).await.unwrap().unwrap();
    let news = SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: LaunchRef {
            run: rv,
            launch_id: l.id.clone(),
            launch_n: l.n,
        },
        ts_ms: 1_766_138_400_000,
        body: SignalBody::NeedsOwner {
            reason: "launch_waits".into(),
            text: format!("waiting: the worktree is now at {NEW_HEAD}"),
        },
    })
    .unwrap();
    let before = owner_events(&fx).await.len();
    apply_batch(&fx.ctx, None, Some(&fx.ctx), "vm", vec![news])
        .await
        .unwrap();
    assert_eq!(fx.run(rv).await.state, RunState::Queued);
    assert_eq!(owner_events(&fx).await.len(), before);
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(HEAD));
    fx.link.answer("relaunch", opened());
    pass(&fx, WorkerState::Up).await;
    eventually!("running", fx.run(rv).await.state == RunState::Running);
    assert_eq!(fx.run(rv).await.review_sha.as_deref(), Some(NEW_HEAD));
}

/// A work run that left the host just before the row is written keeps its own row.
#[tokio::test]
async fn the_moved_head_leaves_a_moved_work_run_alone() {
    let fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    let moved = format!("the worktree is now at {NEW_HEAD}");
    fx.link.answer("spawn", refuse(&moved));
    let lock = fx.ctx.run_locks.lock_for(work.id);
    let guard = lock.lock().await;
    pass(&fx, WorkerState::Up).await;
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    for l in fx.store.list_launches(work.id).await.unwrap() {
        fx.store
            .end_launch(&l.id, Verdict::Relaunched, None)
            .await
            .unwrap();
    }
    assert!(fx.store.place_run(work.id, Some("vm2")).await.unwrap());
    fx.row(&work, "vm2", Some(HEAD)).await;
    drop(guard);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let row = fx.store.placed(work.id).await.unwrap().unwrap();
    assert_eq!(
        (row.host.as_str(), row.head_sha.as_deref()),
        ("vm2", Some(HEAD))
    );
}

#[tokio::test]
async fn a_closed_reviewer_no_longer_waits_for_the_rebase() {
    let fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    assert!(told_of_rebase(&fx, work.id).await);
    fx.store.meta_set(&head_key(rv), NEW_HEAD).await.unwrap();
    review::on_changes_asked(&fx.ctx, work.id).await.unwrap();
    assert_eq!(fx.run(rv).await.state, RunState::Closed);
    assert_eq!(retry_key(&fx, rv).await, None);
    assert_eq!(fx.store.meta_get(&head_key(rv)).await.unwrap(), None);
    assert!(!told_of_rebase(&fx, work.id).await);
}

#[tokio::test]
async fn a_move_ends_the_rebase_wait() {
    for of_work in [false, true] {
        let fx = Fx::new().await;
        let (work, rv) = refused_reviewer(&fx).await;
        let id = if of_work {
            for l in fx.store.list_launches(work.id).await.unwrap() {
                fx.store
                    .end_launch(&l.id, Verdict::Relaunched, None)
                    .await
                    .unwrap();
            }
            work.id
        } else {
            rv
        };
        fx.store.meta_set(&head_key(rv), NEW_HEAD).await.unwrap();
        // the same host again is no move
        assert!(fx.store.place_run(id, Some("vm")).await.unwrap());
        assert!(fx.store.meta_get(&head_key(rv)).await.unwrap().is_some());
        assert!(retry_key(&fx, rv).await.is_some());
        assert!(told_of_rebase(&fx, work.id).await);
        assert!(fx.store.place_run(id, Some("vm2")).await.unwrap());
        assert_eq!(retry_key(&fx, rv).await, None, "work run: {of_work}");
        assert_eq!(fx.store.meta_get(&head_key(rv)).await.unwrap(), None);
        assert!(!told_of_rebase(&fx, work.id).await);
    }
}

#[tokio::test]
async fn a_refused_try_puts_its_messages_back_and_owes_no_stop() {
    let fx = Fx::new().await;
    let work = fx.placed("T-1").await;
    let work = fx.to_review(&work).await;
    let rv = review::on_worker_review(&fx.ctx, &fx.cfg, work.id)
        .await
        .unwrap()
        .expect("a review run");
    fx.spawnable(&work);
    let inbox = std::path::Path::new(&fx.run(rv).await.run_dir).join("inbox.md");
    std::fs::write(&inbox, "hello\n").unwrap();
    let held = fx.link.hold("spawn");
    pass(&fx, WorkerState::Up).await;
    eventually!("sent", specs(&fx).len() == 1);
    let launch = specs(&fx)[0].at.launch_id.clone();
    // a stop owed while the call was open: the host opened nothing to stop
    let stop = serde_json::json!({
        "run": rv, "host": "vm", "launch": launch, "n": 1, "close": "stopped",
    });
    fx.store
        .meta_set(&format!("stop_owed:{launch}"), &stop.to_string())
        .await
        .unwrap();
    assert_eq!(owed(&fx).await, [(rv, launch)]);
    held.send(refuse(REBASING)).unwrap();
    eventually!("queued", fx.run(rv).await.state == RunState::Queued);
    eventually!("no stop owed", owed(&fx).await.is_empty());
    let text = std::fs::read_to_string(&inbox).unwrap();
    assert!(text.contains("hello"), "{text}");
}

/// The work run's placed row is its own: it is written under its lock.
#[tokio::test]
async fn the_moved_head_is_taken_under_the_work_runs_lock() {
    let fx = Fx::new().await;
    let (work, rv) = refused_reviewer(&fx).await;
    wait(&fx);
    let moved = format!("the worktree is now at {NEW_HEAD}");
    fx.link.answer("spawn", refuse(&moved));
    let lock = fx.ctx.run_locks.lock_for(work.id);
    let guard = lock.lock().await;
    pass(&fx, WorkerState::Up).await;
    let key = format!("rebase_head:{rv}");
    eventually!(
        "the new head is kept",
        fx.store.meta_get(&key).await.unwrap().as_deref() == Some(NEW_HEAD)
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let head = || async { fx.store.placed(work.id).await.unwrap().unwrap().head_sha };
    assert_eq!(head().await.as_deref(), Some(HEAD));
    drop(guard);
    eventually!("the row follows", head().await.as_deref() == Some(NEW_HEAD));
}
