//! Review, checks and PR feedback of runs placed on a worker host.

mod fake_store;
mod placed_fx;
mod support;

use std::fs;
use std::time::Duration;

use fleet_orchestrator::checks;
use fleet_orchestrator::forge::{CheckRun, CheckState, PrInfo};
use fleet_orchestrator::link::wire::{HostCall, HostReply};
use fleet_orchestrator::ops::{SayOutcome, SayResult};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::prloop;
use fleet_orchestrator::review;
use fleet_orchestrator::reviewq;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{PrComment, RunGate, Store, Tokens, Verdict};
use fleet_orchestrator::{Error, events};
use placed_fx::{Fx, HEAD, git};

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
    let work = fx.placed("T-1").await;
    fx.store
        .set_run_verdict(work.id, Some(Verdict::Pass))
        .await
        .unwrap();
    fx.store.set_review_sha(work.id, Some("abc")).await.unwrap();
    review::mark_ci_fix(&fx.ctx, work.id).await.unwrap();
    let work = fx.to_review(&work).await;
    let c = review::try_carry_over(&fx.ctx, &fx.cfg, &work, Some(true))
        .await
        .unwrap();
    assert!(matches!(c, review::Carry::No), "{c:?}");
}

/// A hub work run on branch `fleet/T-1` with one commit; `pushed` puts it at the origin ref.
async fn hub_work(fx: &Fx, pushed: bool) -> fleet_orchestrator::store::RunRow {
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
    for _ in 0..200 {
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
    fx.placed("T-1").await;
    checks::tick(&fx.ctx, &fx.forge).await.unwrap();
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
async fn red_ci(fx: &Fx, log: &str) -> fleet_orchestrator::store::RunRow {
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
#[ignore = "needs 10b"]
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
#[ignore = "needs 10b"]
async fn inboxed_on_host_is_said_once() {
    let fx = Fx::new().await;
    red_ci(&fx, "boom\n").await;
    fx.link.answer("say", Ok(said_as(SayOutcome::Inboxed)));
    ticks(&fx, 3).await;
    assert_eq!(said(&fx).len(), 1);
}

#[tokio::test]
#[ignore = "needs 10b"]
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
#[ignore = "needs 10b"]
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
#[ignore = "needs 10b"]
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
