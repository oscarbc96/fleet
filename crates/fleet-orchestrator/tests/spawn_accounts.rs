mod accounts_fx;
mod fake_store;

use std::fs;

use accounts_fx::{AccFx, NOW, claude_account};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::{RunRef, SpawnOverrides};
use fleet_orchestrator::queue::Spawner;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{EventFilter, Store};
use fleet_orchestrator::{config, ops, persona, spawn};

fn account(name: &str) -> SpawnOverrides {
    SpawnOverrides {
        account: Some(name.into()),
        ..Default::default()
    }
}

fn resume(account: &str, session: &str) -> SpawnOverrides {
    SpawnOverrides {
        account: Some(account.into()),
        resume_session: Some(session.into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn default_home_sets_no_config_dir() {
    let fx = AccFx::with(|_, cfg| {
        cfg.accounts.insert("main".into(), claude_account(None, 1));
    })
    .await;
    let run = fx.spawn(None).await;
    assert_eq!(run.state, RunState::Running);
    let l = &fx.launches(run.id).await[0];
    assert_eq!(l.account.as_deref(), Some("main"));
    assert_eq!(run.account, None, "nothing was requested");
    assert!(!fx.calls().contains("CLAUDE_CONFIG_DIR"), "{}", fx.calls());
    assert!(fx.path("claude/agents/coder.md").is_file());
}

#[tokio::test]
async fn account_dir_sets_config_dir() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    let l = &fx.launches(run.id).await[0];
    assert_eq!(l.account.as_deref(), Some("a"));
    let want = format!("--env CLAUDE_CONFIG_DIR={}", fx.path("acc-a").display());
    assert!(fx.calls().contains(&want), "{}", fx.calls());
}

#[tokio::test]
async fn persona_ensured_in_account_home() {
    let fx = AccFx::two().await;
    fx.spawn(None).await;
    assert!(fx.path("acc-a/agents/coder.md").is_file());
    assert!(!fx.path("claude/agents/coder.md").exists());
}

#[tokio::test]
async fn persona_updated_in_default_home_without_accounts() {
    let fx = AccFx::with(|_, cfg| {
        cfg.persona.get_mut("coder").unwrap().description = "edited description".into();
    })
    .await;
    // the render of the config before the edit
    persona::ensure(
        &config::embedded_default().unwrap(),
        &fx.ctx.paths,
        "coder",
        persona::Runtime::Claude,
        &fx.path("claude/agents"),
    )
    .unwrap();
    let run = fx.spawn(None).await;
    assert_eq!(run.state, RunState::Running);
    let text = fs::read_to_string(fx.path("claude/agents/coder.md")).unwrap();
    assert!(text.contains("edited description"), "{text}");
}

#[tokio::test]
async fn spawn_takes_second_account_when_first_limited() {
    let fx = AccFx::two().await;
    fx.limit("a", NOW + 3600).await;
    let run = fx.spawn(None).await;
    assert_eq!(fx.launches(run.id).await[0].account.as_deref(), Some("b"));
}

#[tokio::test]
async fn spawn_account_flag_is_sticky() {
    let fx = AccFx::two().await;
    let run = fx.spawn(Some("b")).await;
    assert_eq!(run.account.as_deref(), Some("b"));
    fx.relaunch(SpawnOverrides::default()).await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert!(launches.iter().all(|l| l.account.as_deref() == Some("b")));
    // an override moves the run and sticks too
    fx.relaunch(account("a")).await;
    assert_eq!(fx.run(run.id).await.account.as_deref(), Some("a"));
}

#[tokio::test]
async fn held_launch_stays_queued() {
    let fx = AccFx::two().await;
    fx.limit("b", NOW + 3600).await;
    let run = fx.spawn(Some("b")).await;
    assert_eq!(run.state, RunState::Queued);
    let why = run.waiting_reason.unwrap();
    assert!(
        why.starts_with("waiting: account b limited until "),
        "{why}"
    );
    assert_eq!(run.account.as_deref(), Some("b"));
    assert!(fx.windows().is_empty());
    assert!(fx.launches(run.id).await.is_empty());
}

#[tokio::test]
async fn outcome_books_account() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    fx.relaunch(account("b")).await;
    let outcomes = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].account.as_deref(), Some("a"));
}

#[tokio::test]
async fn tokens_from_account_transcript() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    // a resumed launch reads its session, not its launch id
    fx.store.set_launch_session(&first, "sess-1").await.unwrap();
    fx.transcript("acc-a", "sess-1", 10, 5);
    fx.transcript("claude", "sess-1", 900, 900);
    fx.relaunch(SpawnOverrides::default()).await;
    let outcomes = fx.store.list_outcomes(run.id).await.unwrap();
    let t = outcomes[0].tokens.expect("tokens");
    assert_eq!((t.input, t.output), (10, 5));
}

#[test]
fn resume_argv_with_fork() {
    let argv = ["claude", "--session-id", "new", "goal"].map(String::from);
    let got = spawn::resume_argv(argv.to_vec(), "old", true);
    assert_eq!(
        got,
        [
            "claude",
            "--resume",
            "old",
            "--fork-session",
            "--session-id",
            "new",
            "goal"
        ]
    );
}

#[test]
fn resume_argv_without_fork_sets_session() {
    let argv = ["claude", "--session-id", "new", "goal"].map(String::from);
    let got = spawn::resume_argv(argv.to_vec(), "old", false);
    assert_eq!(got, ["claude", "--resume", "old", "goal"]);
}

#[tokio::test]
async fn resume_copies_transcript_to_the_new_account() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("acc-a", &first, 1, 1);
    fx.relaunch(resume("b", &first)).await;
    let second = fx.launches(run.id).await[1].id.clone();
    assert!(
        fx.path(&format!("acc-b/projects/-p/{first}.jsonl"))
            .is_file()
    );
    let want = format!("--resume {first} --fork-session --session-id {second}");
    let win = fx.windows()[1].clone();
    assert!(win.contains(&want), "missing {want:?} in {win}");
}

#[tokio::test]
async fn resume_copy_missing_falls_back_to_handoff() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    fx.relaunch(resume("b", "gone")).await;
    let launches = fx.launches(run.id).await;
    assert_eq!(launches[1].account.as_deref(), Some("b"));
    assert_eq!(fx.run(run.id).await.state, RunState::Running);
    let win = fx.windows()[1].clone();
    assert!(!win.contains("--resume"), "{win}");
    assert!(win.contains("This is a relaunch"), "{win}");
    let inbox =
        fs::read_to_string(std::path::Path::new(&run.run_dir).join("inbox.delivered.md")).unwrap();
    assert!(inbox.contains("from account a to account b"), "{inbox}");
    let events = fx
        .store
        .events_after(0, EventFilter::default(), 1000)
        .await
        .unwrap();
    let text = events
        .iter()
        .filter_map(|e| e.payload.as_ref())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("resume failed: ") && text.contains("; started fresh with handoff"),
        "{text}"
    );
    assert!(
        !fs::read_dir(fx.path("acc-b"))
            .unwrap()
            .any(|e| { e.unwrap().file_name() == "projects" })
    );
}

fn demo_run() -> RunRef {
    RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
    }
}

#[tokio::test]
async fn forked_resume_books_only_its_own_tokens() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("acc-a", &first, 1000, 100);
    fx.relaunch(resume("b", &first)).await;
    let second = fx.launches(run.id).await[1].id.clone();
    // a fork repeats its parent's messages, ids and usage, before its own
    let parent = fs::read_to_string(fx.path(&format!("acc-b/projects/-p/{first}.jsonl"))).unwrap();
    let own = r#"{"message":{"id":"m2","usage":{"input_tokens":7,"output_tokens":3}}}"#;
    fs::write(
        fx.path(&format!("acc-b/projects/-p/{second}.jsonl")),
        format!("{parent}{own}\n"),
    )
    .unwrap();
    fx.relaunch(SpawnOverrides::default()).await;
    let outcomes = fx.store.list_outcomes(run.id).await.unwrap();
    let booked = outcomes.iter().find(|o| o.launch_id == second).unwrap();
    let t = booked.tokens.expect("tokens");
    assert_eq!((t.input, t.output), (7, 3));
}

#[tokio::test]
async fn sticky_account_of_another_runtime_is_dropped() {
    let fx = AccFx::with(|tmp, cfg| {
        cfg.accounts
            .insert("a".into(), claude_account(Some(tmp.join("acc-a")), 1));
        let mut oc = claude_account(None, 1);
        oc.runtime = "opencode".into();
        cfg.accounts.insert("oc".into(), oc);
    })
    .await;
    let run = fx.prepare(Some("oc")).await;
    let holds = fx.ctx.account_holds(std::slice::from_ref(&run)).await;
    assert!(holds.unwrap().is_empty());
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = fx.run(run.id).await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.account, None);
    assert_eq!(fx.launches(run.id).await[0].account.as_deref(), Some("a"));
}

#[tokio::test]
async fn replace_that_would_hold_leaves_the_worker_alone() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    fx.limit("a", NOW + 3600).await;
    fx.limit("b", NOW + 3600).await;
    let before = fx.calls();
    for o in [
        SpawnOverrides {
            model: Some("other".into()),
            ..Default::default()
        },
        account("nope"),
    ] {
        let e = ops::relaunch(&fx.ctx, &demo_run(), true, false, &o)
            .await
            .expect_err("held");
        assert!(e.to_string().starts_with("waiting: "), "{e}");
    }
    let after = fx.run(run.id).await;
    assert_eq!(after.state, RunState::Running);
    assert_eq!((after.model, after.account), (run.model, run.account));
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 1);
    assert_eq!(launches[0].ended_at, None);
    let new_calls = fx.calls()[before.len()..].to_owned();
    assert!(!new_calls.contains("window close"), "{new_calls}");
}

#[tokio::test]
async fn daemon_relaunch_on_hold_queues_the_run_with_its_new_runtime() {
    let fx = AccFx::with(|tmp, cfg| {
        cfg.accounts
            .insert("a".into(), claude_account(Some(tmp.join("acc-a")), 1));
        let mut oc = claude_account(None, 1);
        oc.runtime = "opencode".into();
        cfg.accounts.insert("oc".into(), oc);
    })
    .await;
    let run = fx.spawn(None).await;
    fx.limit("oc", NOW + 3600).await;
    // what failover asks for
    let o = SpawnOverrides {
        runtime: Some("opencode".into()),
        model: Some("anthropic/next".into()),
        ..Default::default()
    };
    ops::relaunch_or_fail(&fx.ctx, &demo_run(), &o)
        .await
        .unwrap();
    let after = fx.run(run.id).await;
    assert_eq!(after.state, RunState::Queued);
    assert_eq!(after.runtime.as_deref(), Some("opencode"));
    assert_eq!(after.model.as_deref(), Some("anthropic/next"));
    let reason = after.waiting_reason.expect("reason");
    assert!(reason.starts_with("waiting: "), "{reason}");
    assert!(fx.launches(run.id).await[0].ended_at.is_some());
}

#[tokio::test]
async fn account_override_is_not_swallowed_by_a_racing_relaunch() {
    let fx = AccFx::two().await;
    let run = fx.spawn(None).await;
    let lock = fx.ctx.run_locks.lock_for(run.id);
    let guard = lock.lock().await;
    let r = demo_run();
    let o = account("b");
    let waiting = ops::relaunch(&fx.ctx, &r, true, false, &o);
    // another relaunch starts a launch while this one waits for the lock
    let other = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        fx.store
            .insert_launch(fleet_orchestrator::store::NewLaunch {
                id: "11111111-2222-4333-8444-555555555555".into(),
                run_id: run.id,
                account: Some("a".into()),
                claude_home: None,
                runtime: Some("claude".into()),
                model: None,
                host: None,
            })
            .await
            .unwrap();
        drop(guard);
    };
    let (task, ()) = tokio::join!(waiting, other);
    if let Some(t) = task.unwrap() {
        t.await.unwrap();
    }
    let launches = fx.launches(run.id).await;
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[2].account.as_deref(), Some("b"));
}
