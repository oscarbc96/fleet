//! `fleet switch`: validation, the idle wait and the two Claude modes.
mod accounts_fx;
mod fake_store;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use accounts_fx::{AccFx, NOW, claude_account};
use fleet_orchestrator::config::{AccountCfg, ClaudeSwitch};
use fleet_orchestrator::ops::{self, SayOutcome};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{RunRef, SwitchParams, SwitchView};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{RunRow, Store, Verdict};
use fleet_orchestrator::switch;
use futures_util::poll;

async fn three(resume: bool) -> AccFx {
    AccFx::with(|t, cfg| {
        for (name, prio) in [("a", 1), ("b", 2), ("c", 3)] {
            cfg.accounts.insert(
                name.into(),
                claude_account(Some(t.join(format!("acc-{name}"))), prio),
            );
        }
        cfg.accounts.insert(
            "o".into(),
            AccountCfg {
                runtime: "opencode".into(),
                integration: Some("x".into()),
                credential: Some("y".into()),
                ..Default::default()
            },
        );
        if resume {
            cfg.switch.claude = ClaudeSwitch::Resume;
        }
    })
    .await
}

fn params(account: &str, now: bool) -> SwitchParams {
    SwitchParams {
        run: "T-1".into(),
        account: account.into(),
        now,
        project: None,
    }
}

fn delivered(run: &RunRow) -> String {
    fs::read_to_string(Path::new(&run.run_dir).join("inbox.delivered.md")).unwrap_or_default()
}

#[tokio::test]
async fn switch_waits_for_idle() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.status(run.id, "working", None, None).await;
    let view = switch::request(&fx.ctx, params("b", false)).await.unwrap();
    assert_eq!(
        view,
        SwitchView {
            run: "T-1".into(),
            from: Some("a".into()),
            to: "b".into(),
            mode: "handoff".into(),
            pending: true,
        }
    );
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.run(run.id).await.switch_to.as_deref(), Some("b"));
    fx.status(run.id, "idle", None, None).await;
    switch::tick(&fx.ctx).await.unwrap();
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert_eq!(launches[1].account.as_deref(), Some("b"));
    let row = fx.run(run.id).await;
    assert_eq!(row.account.as_deref(), Some("b"));
    assert_eq!(row.switch_to, None);
    assert_eq!(fx.events("SWITCHED").await.len(), 1);
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 2);
}

#[tokio::test]
async fn switch_now_relaunches() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.status(run.id, "working", None, None).await;
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert!(!view.pending);
    assert_eq!(fx.launches(run.id).await[1].account.as_deref(), Some("b"));
    assert_eq!(fx.run(run.id).await.switch_to, None);
    assert_eq!(fx.events("SWITCHED").await.len(), 1);
}

/// The same ticket open in two projects: the given project's run moves, the other stays.
#[tokio::test]
async fn switch_picks_the_run_of_the_project() {
    let mut fx = three(false).await;
    let demo = fx.spawn(None).await;
    let root = fx.path("other");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    fs::copy(
        fx.path("demo/.fleet/tickets/T-1.md"),
        root.join(".fleet/tickets/T-1.md"),
    )
    .unwrap();
    fx.project = Project {
        name: "other".into(),
        root,
    };
    let other = fx.spawn(None).await;
    let e = switch::request(&fx.ctx, params("b", false))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("several projects"), "{e}");
    let p = SwitchParams {
        project: Some("other".into()),
        ..params("b", false)
    };
    switch::request(&fx.ctx, p).await.unwrap();
    assert_eq!(fx.run(other.id).await.switch_to.as_deref(), Some("b"));
    assert_eq!(fx.run(demo.id).await.switch_to, None);
}

#[tokio::test]
async fn switch_refuses_wrong_runtime() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    let e = switch::request(&fx.ctx, params("o", true))
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "account o is opencode, run T-1 is claude");
    let e = switch::request(&fx.ctx, params("zz", true))
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "no account zz");
    assert_eq!(fx.launches(run.id).await.len(), 1);
}

#[tokio::test]
async fn switch_refuses_limited_account() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.limit("b", NOW + 3600).await;
    let e = switch::request(&fx.ctx, params("b", true))
        .await
        .unwrap_err();
    assert!(
        e.to_string().starts_with("account b is limited until "),
        "{e}"
    );
    fx.store
        .set_account_limited("b", None, None, NOW)
        .await
        .unwrap();
    fx.store.set_account_paused("b", true, NOW).await.unwrap();
    let e = switch::request(&fx.ctx, params("b", true))
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "account b is paused");
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.run(run.id).await.switch_to, None);
}

/// The target became limited while the switch waited: the worker is not touched.
#[tokio::test]
async fn pending_switch_to_a_limited_account_keeps_waiting() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    switch::request(&fx.ctx, params("b", false)).await.unwrap();
    fx.limit("b", NOW + 3600).await;
    fx.status(run.id, "idle", None, None).await;
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.run(run.id).await.switch_to.as_deref(), Some("b"));
}

#[tokio::test]
async fn switch_handoff_writes_inbox() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    switch::request(&fx.ctx, params("b", true)).await.unwrap();
    let inbox = delivered(&run);
    for want in ["T-1", "from account a to account b", "report.md", "/status"] {
        assert!(inbox.contains(want), "missing {want:?} in {inbox}");
    }
    let win = fx.windows()[1].clone();
    assert!(win.contains("inbox.now.md"), "{win}");
    assert!(!win.contains("--resume"), "{win}");
}

#[tokio::test]
async fn switch_resume_sets_resume_session() {
    let fx = three(true).await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("acc-a", &first, 1, 1);
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert_eq!(view.mode, "resume");
    let win = fx.windows()[1].clone();
    let want = format!("--resume {first} --fork-session");
    assert!(win.contains(&want), "missing {want:?} in {win}");
    assert_eq!(delivered(&run), "");
}

fn now_note(run: &RunRow) -> String {
    fs::read_to_string(Path::new(&run.run_dir).join("inbox.now.md")).unwrap_or_default()
}

/// A switch whose new tab failed to open: the launch that really starts still gets the note.
#[tokio::test]
async fn deferred_switch_keeps_the_handoff_note() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.lose_rex_at_next_window();
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert!(view.pending);
    fx.restore_rex();
    fx.retry_pass().await;
    switch::tick(&fx.ctx).await.unwrap();
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[2].account.as_deref(), Some("b"));
    let note = now_note(&run);
    assert_eq!(
        note.matches("from account a to account b").count(),
        1,
        "{note}"
    );
    let events = fx.events("SWITCHED").await;
    assert_eq!(events.len(), 1);
    assert!(
        format!("{:?}", events[0]).contains("a -> b (handoff)"),
        "{events:?}"
    );
    assert_eq!(fx.run(run.id).await.switch_to, None);
}

#[tokio::test]
async fn deferred_switch_keeps_the_resumed_session() {
    let fx = three(true).await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("acc-a", &first, 1, 1);
    fx.lose_rex_at_next_window();
    switch::request(&fx.ctx, params("b", true)).await.unwrap();
    fx.restore_rex();
    fx.retry_pass().await;
    let want = format!("--resume {first} --fork-session");
    let win = fx.windows().last().unwrap().clone();
    assert!(win.contains(&want), "missing {want:?} in {win}");
}

/// A second `switch --now` after the deferral resumes the session that ran, not the launch that
/// never started.
#[tokio::test]
async fn switch_again_after_a_deferral_resumes_the_real_session() {
    let fx = three(true).await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("acc-a", &first, 1, 1);
    fx.lose_rex_at_next_window();
    switch::request(&fx.ctx, params("b", true)).await.unwrap();
    fx.restore_rex();
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert_eq!(view.from.as_deref(), Some("a"));
    assert!(!view.pending);
    let want = format!("--resume {first} --fork-session");
    let win = fx.windows().last().unwrap().clone();
    assert!(win.contains(&want), "missing {want:?} in {win}");
}

/// A blocked worker waits on the owner: a switch leaves it and its question alone.
#[tokio::test]
async fn switch_leaves_a_blocked_run_alone() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.store
        .transition(
            run.id,
            RunState::Blocked,
            Cause::Worker,
            Some("A or B?".into()),
        )
        .await
        .unwrap();
    fx.status(run.id, "idle", None, None).await;
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert!(view.pending);
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert_eq!(fx.run(run.id).await.state, RunState::Blocked);
    assert_eq!(fx.run(run.id).await.switch_to.as_deref(), Some("b"));
    // the answer is typed into the tab: the worker reads it before any switch
    let r = RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    };
    let out = ops::say(&fx.ctx, &r, "use schema B").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 1);
    assert!(fx.calls().contains("use schema B"));
    assert!(delivered(&run).contains("use schema B"));
    // the turn that read it ends
    fx.status(run.id, "idle", None, None).await;
    switch::tick(&fx.ctx).await.unwrap();
    assert_eq!(fx.launches(run.id).await.len(), 2);
}

/// Giving the inbox back can fail too: the deferral still ends in a state that is retried.
#[tokio::test]
async fn failed_inbox_redelivery_still_leaves_the_run_retried() {
    use std::os::unix::fs::PermissionsExt;
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    let inbox = Path::new(&run.run_dir).join("inbox.md");
    fx.lose_rex_at_next_window();
    fs::write(
        fx.path("rex/on_window"),
        format!(
            "#!/bin/sh\ntouch \"$FAKE_REX_DIR/down\"\nrm -f '{0}'\nmkdir '{0}'\n",
            inbox.display()
        ),
    )
    .unwrap();
    fs::set_permissions(fx.path("rex/on_window"), fs::Permissions::from_mode(0o755)).unwrap();
    switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    fx.restore_rex();
    fs::remove_dir(&inbox).unwrap();
    fx.retry_pass().await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[2].account.as_deref(), Some("b"));
}

fn demo_run() -> RunRef {
    RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    }
}

async fn accounts_launched(fx: &AccFx, run: &RunRow) -> Vec<String> {
    let launches = fx.launches(run.id).await;
    launches.into_iter().filter_map(|l| l.account).collect()
}

#[tokio::test]
async fn switch_now_replaces_an_older_pending_switch() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.status(run.id, "working", None, None).await;
    switch::request(&fx.ctx, params("c", false)).await.unwrap();
    let view = switch::request(&fx.ctx, params("b", true)).await.unwrap();
    assert!(!view.pending);
    for _ in 0..3 {
        fx.status(run.id, "idle", None, None).await;
        switch::tick(&fx.ctx).await.unwrap();
    }
    assert_eq!(accounts_launched(&fx, &run).await, ["a", "b"]);
    assert_eq!(fx.run(run.id).await.switch_to, None);
    assert_eq!(fx.events("SWITCHED").await.len(), 1);
}

/// A `--now` that fails leaves no switch behind, neither its own nor the one it replaced.
#[tokio::test]
async fn a_failed_switch_now_leaves_nothing_pending() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    fx.status(run.id, "working", None, None).await;
    switch::request(&fx.ctx, params("c", false)).await.unwrap();
    // the handoff note cannot be written
    let inbox = Path::new(&run.run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fs::create_dir(&inbox).unwrap();
    switch::request(&fx.ctx, params("b", true))
        .await
        .unwrap_err();
    assert_eq!(fx.run(run.id).await.switch_to, None);
    assert_eq!(accounts_launched(&fx, &run).await, ["a"]);
}

/// `switch b --now` while the run's lock is taken: `during` happens before the lock is free.
async fn switch_now_after<F: Future<Output = ()>>(
    fx: &AccFx,
    run: &RunRow,
    during: F,
) -> fleet_orchestrator::Result<SwitchView> {
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let held = lock.clone().lock_owned().await;
    let mut request = Box::pin(switch::request(&fx.ctx, params("b", true)));
    // the waiter holds a handle on the lock: from then on the first read is behind it
    let before = Arc::strong_count(&lock);
    tokio::time::timeout(Duration::from_secs(30), async {
        while Arc::strong_count(&lock) == before {
            assert!(poll!(&mut request).is_pending());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the request never waited for the run");
    during.await;
    drop(held);
    request.await
}

#[tokio::test]
async fn switch_now_reads_a_run_that_blocked_while_it_waited() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    let view = switch_now_after(&fx, &run, async {
        fx.store
            .transition(run.id, RunState::Blocked, Cause::Worker, None)
            .await
            .unwrap();
    })
    .await
    .unwrap();
    assert!(view.pending);
    assert_eq!(accounts_launched(&fx, &run).await, ["a"]);
    assert_eq!(fx.run(run.id).await.switch_to.as_deref(), Some("b"));
}

#[tokio::test]
async fn switch_now_refuses_a_run_closed_while_it_waited() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    let e = switch_now_after(&fx, &run, async {
        ops::close(&fx.ctx, &demo_run(), Verdict::Abandoned, None)
            .await
            .unwrap();
    })
    .await
    .unwrap_err();
    assert!(e.to_string().contains("only a live run can switch"), "{e}");
    assert_eq!(accounts_launched(&fx, &run).await, ["a"]);
    assert_eq!(fx.run(run.id).await.switch_to, None);
}

#[tokio::test]
async fn switch_now_refuses_a_run_moved_to_a_worker_host_while_it_waited() {
    let fx = three(false).await;
    let run = fx.spawn(None).await;
    let e = switch_now_after(&fx, &run, async {
        let launch = fx.launches(run.id).await[0].id.clone();
        fx.store
            .end_launch(&launch, Verdict::Relaunched, None)
            .await
            .unwrap();
        assert!(fx.store.place_run(run.id, Some("vm")).await.unwrap());
    })
    .await
    .unwrap_err();
    assert!(e.to_string().contains("switch is not available"), "{e}");
    assert_eq!(accounts_launched(&fx, &run).await, ["a"]);
    assert_eq!(fx.run(run.id).await.switch_to, None);
}
