//! Parking an idle worker in review while memory holds queued work, and waking it.
mod accounts_fx;
mod fake_store;
mod opencode_db;
mod opencode_fx;
mod queue_fx;
mod support;

use std::fmt::Debug;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use accounts_fx::{AccFx, NOW};
use fleet_orchestrator::config::HostRole;
use fleet_orchestrator::link::wire::{AccountSeen, Beat, OpState};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::ops::{self, SayOutcome};
use fleet_orchestrator::park;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::placement::{HostState, WorkerHost};
use fleet_orchestrator::protocol::{HookStatusParams, ListParams, RunRef, SpawnOverrides};
use fleet_orchestrator::queue::{self, Spawner};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, RunFilter, RunRow, Store, Verdict};

const PS_IDLE: &str = "1 0 0.0 01:00 claude --session-id x\n2 1 0.0 01:00 npm exec some-mcp\n";

fn work() -> RunRef {
    RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    }
}

/// A `ps` that prints `out`.
fn fake_ps(dir: &Path, out: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("fake-ps");
    fs::write(dir.join("ps.txt"), out).unwrap();
    let list = dir.join("ps.txt");
    fs::write(&p, format!("#!/bin/sh\ncat '{}'\n", list.display())).unwrap();
    fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
    p
}

/// A capture of the real program: at 80x24, or at the width its name ends with.
fn real_screen(name: &str) -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/screens");
    fs::read_to_string(dir.join(format!("{name}.txt"))).unwrap()
}

async fn open(ctx: &SpawnCtx) -> Vec<RunRow> {
    let f = RunFilter {
        open_only: true,
        ..Default::default()
    };
    ctx.store.list_runs(f).await.unwrap()
}

/// Drives `run` until `seen` holds. Fails when `run` ends first, or after [`support::WAIT`].
async fn until_seen<F>(run: &mut F, what: &str, seen: impl Fn() -> bool)
where
    F: Future + Unpin,
    F::Output: Debug,
{
    let wait = async {
        for _ in 0..support::polls(5) {
            if seen() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("no {what} in {:?}", support::WAIT);
    };
    tokio::select! {
        out = run => panic!("ended with {out:?} before {what}"),
        () = wait => {}
    }
}

async fn try_park(ctx: &SpawnCtx, dir: &Path, ps: &str) -> bool {
    let ps = fake_ps(dir, ps);
    park::park_one(ctx, &open(ctx).await, &ps)
        .await
        .unwrap()
        .is_some()
}

/// A Claude worker on account `a`, idle in review, its transcript in the account's home.
async fn idle_in_review() -> (AccFx, RunRow) {
    let fx = AccFx::two().await;
    let run = fx.spawn(Some("a")).await;
    let run = back_in_review(&fx, run.id).await;
    let l = fx.launches(run.id).await.pop().unwrap();
    fx.transcript("acc-a", &l.id, 10, 5);
    (fx, run)
}

async fn back_in_review(fx: &AccFx, id: i64) -> RunRow {
    fx.store
        .transition(id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.status(id, "idle", Some("review"), None).await;
    let run = fx.run(id).await;
    // what the worker's own `set review` leaves on disk
    fs::write(Path::new(&run.run_dir).join("status"), "review\nready\n").unwrap();
    run
}

async fn park_it(fx: &AccFx) {
    assert!(try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await);
    assert!(!alive(fx, 1));
}

fn alive(fx: &AccFx, n: u32) -> bool {
    fx.path(&format!("rex/alive/b{n}")).exists()
}

fn read(run: &RunRow, file: &str) -> String {
    fs::read_to_string(Path::new(&run.run_dir).join(file)).unwrap_or_default()
}

async fn report(fx: &AccFx, run: &RunRow, state: &str, kind: &str) {
    let launch = fx.launches(run.id).await.pop().unwrap();
    let p = HookStatusParams {
        run_dir: run.run_dir.clone(),
        launch_id: launch.id,
        state: state.into(),
        kind: Some(kind.into()),
        msg: None,
        entry: "e".into(),
    };
    park::after_status(&fx.ctx, &p).await;
}

async fn parked_view(fx: &AccFx) -> bool {
    ops::get(&fx.ctx, &work()).await.unwrap().parked
}

#[tokio::test]
async fn parked_claude_worker_resumes_its_session_with_the_message_once() {
    let (fx, run) = idle_in_review().await;
    let old = fx.launches(run.id).await.pop().unwrap();
    park_it(&fx).await;
    assert_eq!(fx.run(run.id).await.state, RunState::Review);
    assert_eq!(fx.events("PARKED").await.len(), 1);

    let out = ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::InboxedRelaunched);
    assert!(out.message.contains("parked"), "{}", out.message);
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].account.as_deref(), Some("a"));
    let win = fx.windows().pop().unwrap();
    assert!(
        win.contains(&format!(
            "--resume {} --fork-session --session-id {}",
            old.id, launches[1].id
        )),
        "{win}"
    );
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
    assert_eq!(read(&run, "inbox.md"), "");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    assert!(!parked_view(&fx).await);

    // it runs again: the next relaunch is an ordinary one
    report(&fx, &run, "working", "session_start").await;
    fx.relaunch(SpawnOverrides::default()).await;
    let win = fx.windows().pop().unwrap();
    assert!(!win.contains("--resume"), "{win}");
    assert!(!read(&run, "inbox.now.md").contains("rename the flag"));
    assert!(fx.events("FAILOVER").await.is_empty());
}

#[tokio::test]
async fn a_parked_run_shows_everywhere_and_holds_no_account_slot() {
    let (fx, run) = idle_in_review().await;
    assert_eq!(fx.ctx.idle_reviews(&open(&fx.ctx).await).await.unwrap(), 1);
    assert!(!parked_view(&fx).await);
    park_it(&fx).await;
    assert_eq!(fx.ctx.idle_reviews(&open(&fx.ctx).await).await.unwrap(), 0);
    let p = ListParams {
        project: None,
        all: false,
    };
    let text = ops::format_ls(&ops::ls(&fx.ctx, &p).await.unwrap(), NOW);
    let row = text.lines().find(|l| l.contains("T-1")).unwrap();
    assert!(row.contains("review") && row.ends_with("parked"), "{text}");
    let peek = ops::peek(&fx.ctx, &work(), 40).await.unwrap();
    assert!(peek.contains("parked"), "{peek}");
    let view =
        fleet_orchestrator::accounts::view(&*fx.store, &fx.cfg, &fx.ctx.paths, None, None, NOW)
            .await
            .unwrap();
    let text = format!("{view:?}");
    assert!(!text.contains("live: 1"), "{text}");
    // the launch is still open: its tokens are booked once, when it wakes or closes
    assert!(fx.launches(run.id).await[0].ended_at.is_none());
    assert!(fx.store.list_outcomes(run.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_parked_run_is_left_alone_by_liveness_and_a_restart() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    let ps = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/ps");
    for _ in 0..2 {
        // a new Liveness and a startup reconcile are what a restarted fleetd does
        fleet_orchestrator::reconcile::startup(
            &fx.ctx.hub,
            &*fx.ctx.notifier,
            &*fx.ctx.term,
            &*fx.ctx.clock,
        )
        .await
        .unwrap();
        let live = Liveness::with_ps_bin(ps.into());
        for _ in 0..3 {
            fx.clock.advance(Duration::from_secs(3600));
            live.pass(&fx.ctx, &Default::default()).await.unwrap();
        }
    }
    let now = fx.run(run.id).await;
    assert_eq!(now.state, RunState::Review);
    assert!(now.stalled_at.is_none() && now.fail_kind.is_none());
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.windows().len(), 1);
    assert!(fx.events("NEEDS_OWNER").await.is_empty());
    assert!(parked_view(&fx).await);
}

#[tokio::test]
async fn a_worker_that_is_not_surely_idle_is_never_parked() {
    let (fx, run) = idle_in_review().await;
    let dir = fx.dir.path().to_path_buf();
    let no = async |why: &str, ps: &str| {
        assert!(!try_park(&fx.ctx, &dir, ps).await, "{why}");
        assert!(alive(&fx, 1), "{why}");
        assert!(!parked_view(&fx).await, "{why}");
    };
    let screen = fx.path("rex/screen.b1");
    fs::write(&screen, "out\n\u{276f} half a dra\n").unwrap();
    no("a draft in the input box", PS_IDLE).await;
    for s in [
        "claude-draft-stashed",
        "claude-draft-stashed-narrow",
        // other notices share the line and push the one of the draft out on the left
        "claude-goal-active-stashed-80",
        "claude-goal-paused-stashed-74",
        "claude-goal-paused-stashed-41",
        // a narrow tab cuts the line in other ways: it is not trusted, whatever it shows
        "claude-goal-paused-stashed-20",
        "claude-prompt-30",
    ] {
        fs::write(&screen, real_screen(s)).unwrap();
        no(s, PS_IDLE).await;
    }
    fs::write(&screen, real_screen("claude-prompt")).unwrap();

    let split = fx.path("rex/split.w1");
    fs::write(&split, "").unwrap();
    no("the owner split its tab", PS_IDLE).await;
    fs::remove_file(&split).unwrap();

    fs::create_dir_all(fx.path("rex/status")).unwrap();
    let status = fx.path("rex/status/b1.json");
    fs::write(
        &status,
        r#"{"records":[{"id":"claude","app":"claude","state":"working"}]}"#,
    )
    .unwrap();
    no("rex says busy", PS_IDLE).await;
    fs::remove_file(&status).unwrap();

    fx.status(run.id, "working", None, None).await;
    no("its hooks say busy", PS_IDLE).await;
    fx.status(run.id, "idle", Some("review"), None).await;

    let bg = "1 0 0.0 01:00 claude\n2 1 0.0 01:00 /bin/zsh -c gh run watch\n";
    no("a background command", bg).await;
    no("no process list", "").await;

    let inbox = Path::new(&run.run_dir).join("inbox.md");
    fs::write(&inbox, "wait\n").unwrap();
    no("an unread message", PS_IDLE).await;
    fs::write(&inbox, "").unwrap();

    let tool = Path::new(&run.run_dir).join("tool");
    fs::write(&tool, format!("{NOW} cargo test\n")).unwrap();
    no("a running tool", PS_IDLE).await;
    fs::remove_file(&tool).unwrap();

    let projects = fx.path("acc-a/projects");
    fs::rename(&projects, fx.path("acc-a/moved")).unwrap();
    no("no session to resume", PS_IDLE).await;
    fs::rename(fx.path("acc-a/moved"), &projects).unwrap();

    fx.store.set_switch_to(run.id, Some("b")).await.unwrap();
    no("an account switch waits", PS_IDLE).await;
    fx.store.set_switch_to(run.id, None).await.unwrap();

    let lock = fx.ctx.run_locks.lock_for(run.id);
    let held = lock.lock().await;
    no("a launch or message in progress", PS_IDLE).await;
    drop(held);

    fx.store
        .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
        .await
        .unwrap();
    no("not in review", PS_IDLE).await;
    back_in_review(&fx, run.id).await;
    // nothing else held it back
    park_it(&fx).await;
}

#[tokio::test]
async fn notices_above_an_empty_input_box_do_not_hold_the_parking_back() {
    for s in [
        "claude-prompt",
        "claude-goal-paused-80",
        "claude-goal-paused-120",
        "claude-goal-met-80",
    ] {
        let (fx, _run) = idle_in_review().await;
        fs::write(fx.path("rex/screen.b1"), real_screen(s)).unwrap();
        assert!(try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await, "{s}");
    }
}

#[tokio::test]
async fn an_input_box_that_cannot_be_read_is_not_empty() {
    let (fx, _run) = idle_in_review().await;
    let whole = real_screen("claude-goal-paused-80");
    let lines: Vec<&str> = whole.lines().collect();
    let top = lines
        .iter()
        .position(|l| l.starts_with('\u{2500}'))
        .unwrap();
    let screen = fx.path("rex/screen.b1");
    // the notice line is out of the capture, then the top border is not where it belongs
    let cut = lines[top..].join("\n");
    let moved = whole.replacen(lines[top], "", 1);
    for s in [cut, moved] {
        fs::write(&screen, &s).unwrap();
        assert!(!try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await, "{s}");
    }
}

#[tokio::test]
async fn a_worker_that_leaves_review_at_the_last_moment_is_not_parked() {
    let (fx, run) = idle_in_review().await;
    let hold = fx.path("rex/hold.capture");
    fs::write(&hold, "").unwrap();
    let park = try_park(&fx.ctx, fx.dir.path(), PS_IDLE);
    tokio::pin!(park);
    let held = fx.path("rex/held.capture");
    until_seen(&mut park, "held capture", || held.exists()).await;
    fx.store
        .transition(run.id, RunState::Running, Cause::ChangesAsked, None)
        .await
        .unwrap();
    fs::remove_file(&hold).unwrap();
    assert!(!park.await);
    assert!(alive(&fx, 1));
}

#[tokio::test]
async fn a_close_without_an_answer_keeps_the_session_for_the_wake() {
    let (fx, run) = idle_in_review().await;
    fs::write(fx.path("rex/close.lost"), "").unwrap();
    assert!(!try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await);
    assert!(alive(&fx, 1));
    // Rex closes the tab after all
    fs::remove_file(fx.path("rex/close.lost")).unwrap();
    fs::remove_file(fx.path("rex/alive/b1")).unwrap();
    let old = fx.launches(run.id).await.pop().unwrap();
    ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    let win = fx.windows().pop().unwrap();
    assert!(win.contains(&format!("--resume {}", old.id)), "{win}");
}

#[tokio::test]
async fn a_worker_whose_tab_rex_refuses_to_close_is_not_parked() {
    let (fx, _run) = idle_in_review().await;
    fs::write(fx.path("rex/close.refused"), "").unwrap();
    assert!(!try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await);
    assert!(alive(&fx, 1) && !parked_view(&fx).await);
}

#[tokio::test]
async fn a_message_that_meets_the_parking_arrives_once() {
    let (fx, run) = idle_in_review().await;
    // the worker is parked after `say` found it idle and before the text is in its tab
    let hold = fx.path("rex/hold.block.event");
    fs::write(&hold, "").unwrap();
    let r = work();
    let say = ops::say(&fx.ctx, &r, "rename the flag");
    tokio::pin!(say);
    let held = fx.path("rex/held.block.event");
    until_seen(&mut say, "held block event", || held.exists()).await;
    let parks = async {
        park_it(&fx).await;
        fs::remove_file(&hold).unwrap();
    };
    let (said, ()) = tokio::join!(say, parks);
    assert_eq!(said.unwrap().outcome, SayOutcome::InboxedRelaunched);
    let log = read(&run, "inbox.delivered.md");
    assert_eq!(log.matches("rename the flag").count(), 1, "{log}");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

#[tokio::test]
async fn relaunch_wakes_a_parked_worker_and_close_works_on_it() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    fx.relaunch(SpawnOverrides::default()).await;
    let win = fx.windows().pop().unwrap();
    assert!(win.contains("--resume"), "{win}");

    let (fx, run2) = idle_in_review().await;
    park_it(&fx).await;
    let open = ops::close(&fx.ctx, &work(), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(open, None);
    assert_eq!(fx.run(run2.id).await.state, RunState::Closed);
    let booked = fx.store.list_outcomes(run2.id).await.unwrap();
    assert_eq!(booked.len(), 1);
    assert_eq!(booked[0].tokens.unwrap().input, 10);
    let mark = format!("parked:{}", run2.id);
    assert_eq!(fx.store.meta_get(&mark).await.unwrap(), None);
    drop(run);
}

#[tokio::test]
async fn a_session_that_cannot_be_copied_starts_fresh_with_the_message() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    fs::remove_dir_all(fx.path("acc-a/projects")).unwrap();
    ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    let win = fx.windows().pop().unwrap();
    assert!(!win.contains("--resume"), "{win}");
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
    assert!(now.contains("## "), "{now}");
    assert_eq!(fx.events("FAILOVER").await.len(), 1);
}

#[tokio::test]
async fn a_resumed_worker_that_never_reports_is_replaced_fresh_with_the_message() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    // Claude refused the session and ended; that is no sign of life
    report(&fx, &run, "idle", "session_end").await;
    fs::remove_file(fx.path("rex/alive/b2")).unwrap();
    fx.relaunch(SpawnOverrides::default()).await;
    let win = fx.windows().pop().unwrap();
    assert!(!win.contains("--resume"), "{win}");
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
    assert_eq!(fx.events("FAILOVER").await.len(), 1);
}

#[tokio::test]
async fn a_wake_whose_tab_does_not_open_still_resumes_later() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    fx.lose_rex_at_next_window();
    let out = ops::relaunch_or_fail(&fx.ctx, &work(), &SpawnOverrides::default()).await;
    assert!(out.unwrap().is_none());
    fx.restore_rex();
    fx.retry_pass().await;
    let win = fx.windows().pop().unwrap();
    assert!(win.contains("--resume"), "{win}");
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
}

#[tokio::test]
async fn a_wake_waits_for_the_account_of_its_session() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    fx.limit("a", NOW + 3600).await;
    let out = ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::QueuedInbox, "{}", out.message);
    let held = fx.run(run.id).await;
    assert_eq!(held.state, RunState::Queued);
    assert!(held.waiting_reason.is_some());
    assert!(read(&run, "inbox.md").contains("rename the flag"));
    let holds = fx
        .ctx
        .account_holds(std::slice::from_ref(&held))
        .await
        .unwrap();
    assert!(holds.contains_key(&run.id), "{holds:?}");

    fx.clock.advance(Duration::from_secs(3700));
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let win = fx.windows().pop().unwrap();
    assert!(win.contains("--resume"), "{win}");
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
}

#[tokio::test]
async fn the_longest_idle_worker_goes_first_and_reviewers_never() {
    let (fx, first) = idle_in_review().await;
    let ticket = "---\nid: T-2\ntitle: Second\nstate: ready\n---\n\nDo it.\n";
    fs::write(fx.path("demo/.fleet/tickets/T-2.md"), ticket).unwrap();
    fx.clock.advance(Duration::from_secs(60));
    let mut p = fx.params(Some("a"));
    p.ticket = "T-2".into();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let second = back_in_review(&fx, run.id).await;
    let l = fx.launches(second.id).await.pop().unwrap();
    fx.transcript("acc-a", &l.id, 1, 1);
    let ps = fake_ps(fx.dir.path(), PS_IDLE);
    let mut runs = open(&fx.ctx).await;
    runs.reverse();
    let got = park::park_one(&fx.ctx, &runs, &ps).await.unwrap();
    assert_eq!(got, Some(first.id));
    let as_reviewer: Vec<RunRow> = runs
        .into_iter()
        .map(|r| RunRow {
            persona: Some("reviewer".into()),
            ..r
        })
        .collect();
    let got = park::park_one(&fx.ctx, &as_reviewer, &ps).await.unwrap();
    assert_eq!(got, None);
    let got = park::park_one(&fx.ctx, &open(&fx.ctx).await, &ps).await;
    assert_eq!(got.unwrap(), Some(second.id), "the parked one is skipped");
}

#[tokio::test]
async fn parked_opencode_worker_resumes_its_session_with_the_message_once() {
    let fx = opencode_fx::Fx::new().await;
    let run = fx.spawn(None).await;
    let session = opencode_fx::run_session(&fx, &run).await;
    let ps = "1 0 0.0 01:00 opencode\n";
    let to = async |s, c| fx.store.transition(run.id, s, c, None).await.unwrap();
    to(RunState::Review, Cause::Worker).await;
    assert!(
        !try_park(&fx.ctx, fx.dir.path(), ps).await,
        "no idle report"
    );
    let idle = Some("idle");
    fx.store
        .set_program_status(run.id, idle, None, None)
        .await
        .unwrap();
    let screen = fx.rex().join("screen.b1");
    let foot = "  ┃  Coder auto · Name Fake\n  ╹\n";
    fs::write(&screen, format!("  ┃\n  ┃  a draft\n  ┃\n{foot}")).unwrap();
    assert!(!try_park(&fx.ctx, fx.dir.path(), ps).await, "a draft");
    // a dialog leaves the empty composer on the screen and takes the cursor
    let cursor = fx.rex().join("cursor.b1");
    for (name, at) in [
        ("opencode-rename-dialog", "10;43"),
        ("opencode-help-dialog", "hidden 15;71"),
        ("opencode-composer", "hidden 19;6"),
    ] {
        fs::write(&screen, real_screen(name)).unwrap();
        fs::write(&cursor, at).unwrap();
        assert!(!try_park(&fx.ctx, fx.dir.path(), ps).await, "{name}");
    }
    fs::write(&cursor, "19;6").unwrap();
    assert!(try_park(&fx.ctx, fx.dir.path(), ps).await);
    assert!(!fx.rex().join("alive/b1").exists());

    let out = ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::InboxedRelaunched);
    let win = fs::read_to_string(fx.rex().join("win.w2")).unwrap();
    assert!(win.contains(&format!("--session {session}")), "{win}");
    let now = fs::read_to_string(fx.run_dir().join("inbox.now.md")).unwrap();
    assert_eq!(now.matches("use the old API").count(), 1, "{now}");
    assert_eq!(opencode_fx::run_session(&fx, &run).await, session);
    assert_eq!(fx.state(&run).await, RunState::Running);
}

/// Issue #167: an errored turn has no `idle` after it, and such a run parks too.
#[tokio::test]
async fn an_errored_opencode_worker_in_review_is_parked() {
    let fx = opencode_fx::Fx::new().await;
    let run = fx.spawn(None).await;
    opencode_fx::run_session(&fx, &run).await;
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .set_program_status(run.id, Some("error"), Some("unknown"), None)
        .await
        .unwrap();
    fs::write(fx.rex().join("screen.b1"), real_screen("opencode-composer")).unwrap();
    fs::write(fx.rex().join("cursor.b1"), "19;6").unwrap();
    let ps = "1 0 0.0 01:00 opencode\n";
    assert!(try_park(&fx.ctx, fx.dir.path(), ps).await);
}

/// A second run in review, on worker host `vm`, idle for longer than any other.
async fn placed_in_review(fx: &AccFx) -> RunRow {
    let ticket = "---\nid: T-2\ntitle: Second\nstate: ready\n---\n\nDo it.\n";
    fs::write(fx.path("demo/.fleet/tickets/T-2.md"), ticket).unwrap();
    let mut p = fx.params(Some("a"));
    p.ticket = "T-2".into();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    let launch = NewLaunch {
        id: "00000000-0000-4000-8000-000000000002".into(),
        run_id: run.id,
        account: Some("a".into()),
        claude_home: None,
        runtime: Some("claude".into()),
        model: None,
        host: Some("vm".into()),
    };
    let l = fx.store.insert_launch(launch).await.unwrap();
    // the ids of a tab on the host may exist here too
    fx.store
        .set_launch_rex(&l.id, Some("w1"), "b1")
        .await
        .unwrap();
    fx.transcript("acc-a", &l.id, 1, 1);
    let to = async |s, c| fx.store.transition(run.id, s, c, None).await.unwrap();
    to(RunState::Running, Cause::SpawnOk).await;
    back_in_review(fx, run.id).await
}

#[tokio::test]
async fn a_hub_does_not_park_a_run_placed_on_a_host() {
    let fx = AccFx::two().await;
    let here = fx.spawn(Some("a")).await;
    let placed = placed_in_review(&fx).await;
    fx.clock.advance(Duration::from_secs(600));
    let here = back_in_review(&fx, here.id).await;
    let l = fx.launches(here.id).await.pop().unwrap();
    fx.transcript("acc-a", &l.id, 10, 5);

    let ps = fake_ps(fx.dir.path(), PS_IDLE);
    let got = park::park_one(&fx.ctx, std::slice::from_ref(&placed), &ps).await;
    assert_eq!(got.unwrap(), None);
    assert!(alive(&fx, 1));
    // the local one goes, though the placed one is idle for longer
    let got = park::park_one(&fx.ctx, &open(&fx.ctx).await, &ps).await;
    assert_eq!(got.unwrap(), Some(here.id));
    let views = ops::ls(
        &fx.ctx,
        &ListParams {
            project: None,
            all: false,
        },
    )
    .await
    .unwrap();
    for v in views {
        assert_eq!(v.parked, v.id == here.id, "{}", v.ticket);
    }
}

#[tokio::test]
async fn a_worker_host_does_not_park_a_run_of_the_hub() {
    let (fx, run) = idle_in_review().await;
    let l = fx.launches(run.id).await.pop().unwrap();
    let link = LinkLaunch {
        launch_id: l.id,
        local_run: run.id,
        hub_run: 7,
        hub_n: 1,
        spawned: Some("{}".into()),
        stopped_at: None,
    };
    fx.store.insert_link_launch(&link).await.unwrap();
    assert!(!try_park(&fx.ctx, fx.dir.path(), PS_IDLE).await);
    assert!(alive(&fx, 1) && !parked_view(&fx).await);
    assert!(fx.events("PARKED").await.is_empty());
}

#[tokio::test]
async fn a_message_for_a_busy_worker_that_was_parked_meanwhile_wakes_it() {
    let (fx, run) = idle_in_review().await;
    fs::write(fx.path("rex/screen.b1"), "out\n\u{276f} half a dra\n").unwrap();
    let launch = fx.launches(run.id).await.pop().unwrap();
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let parking = lock.lock().await;
    let r = work();
    let say = ops::say(&fx.ctx, &r, "rename the flag");
    tokio::pin!(say);
    // `say` saw the draft and waits for the lock
    until_seen(&mut say, "screen capture", || {
        fx.calls().contains("capture")
    })
    .await;
    let parks = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mark = format!(r#"{{"launch":"{}"}}"#, launch.id);
        let key = format!("parked:{}", run.id);
        fx.store.meta_set(&key, &mark).await.unwrap();
        fs::remove_file(fx.path("rex/alive/b1")).unwrap();
        drop(parking);
    };
    let (said, ()) = tokio::join!(say, parks);
    assert_eq!(said.unwrap().outcome, SayOutcome::InboxedRelaunched);
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
    assert_eq!(read(&run, "inbox.md"), "");
}

/// One queue pass of a hub with room; `vm` is up, has room and account `a`.
async fn hub_pass(fx: &AccFx) {
    let mut cfg = queue_fx::vm_cfg(Some(4));
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["demo".into()];
    let mut s = queue_fx::sample(64.0, 0.0);
    s.ncpu = 16;
    let vm = WorkerHost {
        cfg,
        state: HostState::Up,
        draining: false,
        beat: Some(Beat {
            sample: s,
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![AccountSeen {
                name: "a".into(),
                runtime: "claude".into(),
            }],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    };
    let mut hub = fx.cfg.clone();
    hub.machine.name = Some("mac".into());
    hub.requires.hosts = Some(vec!["local".into(), "vm".into()]);
    queue::pass_placed(
        &*fx.store,
        &queue_fx::FakeSampler(queue_fx::sample(64.0, 0.0)),
        &|_| hub.clone(),
        &*fx.clock,
        &fx.ctx,
        &fx.cfg.capacity,
        &queue::RecentSpawns::default(),
        &NoHosts,
        &|_| None,
        &[vm],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_held_wake_of_a_parked_run_stays_on_the_hub() {
    let (fx, run) = idle_in_review().await;
    park_it(&fx).await;
    fx.limit("a", NOW + 3600).await;
    let out = ops::say(&fx.ctx, &work(), "rename the flag").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::QueuedInbox, "{}", out.message);
    let holds = fx.ctx.account_holds(&[fx.run(run.id).await]).await.unwrap();

    hub_pass(&fx).await;
    let held = fx.run(run.id).await;
    assert_eq!((held.state, held.host), (RunState::Queued, None));
    // it says what holds it here
    assert_eq!(held.waiting_reason.as_ref(), holds.get(&run.id));
    assert!(held.waiting_reason.is_some());
    assert_eq!(read(&run, "inbox.md").matches("rename the flag").count(), 1);
    assert_eq!(fx.windows().len(), 1);

    fx.clock.advance(Duration::from_secs(3700));
    hub_pass(&fx).await;
    for _ in 0..support::polls(10) {
        if fx.run(run.id).await.state == RunState::Running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let awake = fx.run(run.id).await;
    assert_eq!((awake.state, awake.host), (RunState::Running, None));
    let win = fx.windows().pop().unwrap();
    assert!(win.contains("--resume"), "{win}");
    let now = read(&run, "inbox.now.md");
    assert_eq!(now.matches("rename the flag").count(), 1, "{now}");
}
