//! The rest of the hub's care for placed runs: text said while a relaunch waits, room on a named
//! host, what a role leaves behind and which launch `focus` asks for.
mod fake_store;
mod link_fx;
mod move_fx;
mod queue_fx;
mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use fleet_orchestrator::Error;
use fleet_orchestrator::config::MaxWorkers;
use fleet_orchestrator::daemon::focus_target;
use fleet_orchestrator::link::leftover;
use fleet_orchestrator::link::wire::{HostCall, HostReply};
use fleet_orchestrator::ops::{self, SayOutcome};
use fleet_orchestrator::park;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::HookStatusParams;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{LinkLaunch, NewRun, RunRow, Store, Verdict};
use move_fx::{Moves, opened, run_ref, sent};

fn said(outcome: SayOutcome) -> fleet_orchestrator::Result<HostReply> {
    Ok(HostReply::Said(ops::SayResult {
        outcome,
        message: "from the host".into(),
    }))
}

async fn retry_waits(m: &Moves, run: &RunRow) {
    let key = ops::relaunch_retry_key(run.id);
    m.store.meta_set(&key, "1:1").await.unwrap();
}

async fn retry(m: &Moves, run: &RunRow) {
    let o = Default::default();
    // the detached trust watcher needs nothing here
    let _ = ops::relaunch_or_fail(&m.ctx, &run_ref(run), &o)
        .await
        .unwrap();
}

/// The text of every launch and message the hosts got after the first launch.
fn heard(m: &Moves) -> Vec<String> {
    let texts = m.link.calls().into_iter().skip(1);
    texts
        .filter_map(|(_, c)| match &c {
            HostCall::Say { text, .. } => Some(text.clone()),
            HostCall::Relaunch { spec, .. } => Some(spec.inbox.clone()),
            HostCall::Spawn(_) => Some(sent(&c).inbox.clone()),
            _ => None,
        })
        .collect()
}

async fn calls(m: &Moves, n: usize) {
    for _ in 0..support::polls(10) {
        if m.link.calls().len() >= n {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{} calls, not {n}", m.link.calls().len());
}

#[tokio::test]
async fn text_typed_while_a_relaunch_waits_reaches_the_new_worker() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    retry_waits(&m, &run).await;
    m.link.answer("say", said(SayOutcome::Typed));
    ops::say(&m.ctx, &run_ref(&run), "use the new name")
        .await
        .unwrap();
    m.link.answer("relaunch", opened("/home/w/side-app"));
    retry(&m, &run).await;
    calls(&m, 3).await;
    m.state(run.id, RunState::Running).await;
    let heard = heard(&m);
    assert_eq!(heard.len(), 2, "{heard:?}");
    assert!(heard[1].contains("use the new name"), "{heard:?}");
    assert_eq!(m.file(&run, "inbox.md"), "");
}

#[tokio::test]
async fn text_typed_without_a_waiting_relaunch_is_not_kept() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    m.link.answer("say", said(SayOutcome::Typed));
    ops::say(&m.ctx, &run_ref(&run), "go on").await.unwrap();
    assert_eq!(m.file(&run, "inbox.md"), "");
    // the host keeps this one itself and gives it to its next launch
    retry_waits(&m, &run).await;
    m.link.answer("say", said(SayOutcome::Inboxed));
    ops::say(&m.ctx, &run_ref(&run), "later").await.unwrap();
    assert_eq!(m.file(&run, "inbox.md"), "");
}

#[tokio::test]
async fn text_typed_to_a_worker_the_retry_replaced_meanwhile_is_said_again() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    retry_waits(&m, &run).await;
    let reply = m.link.hold("say");
    let (ctx, r) = (m.ctx.clone(), run_ref(&run));
    let say = tokio::spawn(async move { ops::say(&ctx, &r, "use the new name").await });
    calls(&m, 2).await;
    m.link.answer("relaunch", opened("/home/w/side-app"));
    retry(&m, &run).await;
    calls(&m, 3).await;
    m.state(run.id, RunState::Running).await;
    m.link.answer("say", said(SayOutcome::Typed));
    assert!(reply.send(said(SayOutcome::Typed)).is_ok());
    say.await.unwrap().unwrap();
    let calls = m.link.calls();
    let last = m.launches(run.id).await.pop().unwrap();
    let Some((_, HostCall::Say { at, text })) = calls.last() else {
        panic!("not said again: {calls:?}");
    };
    assert_eq!((at.launch_n, text.as_str()), (last.n, "use the new name"));
    assert_eq!(last.n, 2);
}

fn new_run(ticket: &str) -> NewRun {
    NewRun {
        requires: Vec::new(),
        project: "side-app".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: fleet_orchestrator::config::ExecLevel::Local,
        exec_host: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: PathBuf::from("/tmp/run"),
        rex_session: None,
        priority: 0,
        review_sha: None,
        rounds: None,
        oc_session: None,
    }
}

async fn other(m: &Moves, ticket: &str) -> RunRow {
    m.store.insert_run(new_run(ticket)).await.unwrap()
}

/// A run this host has from its hub.
async fn from_hub(m: &Moves, ticket: &str) -> RunRow {
    let link = LinkLaunch {
        launch_id: link_fx::uuid(1),
        local_run: 0,
        hub_run: 7,
        hub_n: 1,
        spawned: None,
        stopped_at: None,
    };
    let new = new_run(ticket);
    m.store.insert_linked_run(new, &link).await.unwrap()
}

#[tokio::test]
async fn a_run_in_review_takes_no_room_from_a_move() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    let waits = other(&m, "SIDE-2").await;
    for s in [RunState::Spawning, RunState::Running, RunState::Review] {
        let cause = match s {
            RunState::Spawning => Cause::Scheduler,
            RunState::Running => Cause::SpawnOk,
            _ => Cause::Worker,
        };
        m.store.transition(waits.id, s, cause, None).await.unwrap();
    }
    m.edit(|c| c.requires.max_workers = Some(MaxWorkers::Count(1)));
    m.push("feature-x", "a.txt");
    m.link.answer("spawn", opened("/home/w/side-app"));
    m.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    m.relaunch_to(&run, "vm2").await.unwrap();
    assert_eq!(m.run(run.id).await.host.as_deref(), Some("vm2"));
}

#[tokio::test]
async fn a_worker_host_names_its_own_open_runs_once() {
    let m = Moves::new().await;
    // nothing of its own: silent
    leftover::own_runs(&m.ctx).await.unwrap();
    assert!(m.needs_owner().await.is_empty());

    from_hub(&m, "SIDE-9").await;
    let first = other(&m, "SIDE-1").await;
    for n in 2..=7 {
        other(&m, &format!("SIDE-{n}")).await;
    }
    leftover::own_runs(&m.ctx).await.unwrap();
    leftover::own_runs(&m.ctx).await.unwrap();
    let told = m.needs_owner().await;
    assert_eq!(told.len(), 1, "{told:?}");
    for part in ["SIDE-1", "SIDE-5", "and 2 more", "fleet close", "role"] {
        assert!(told[0].contains(part), "{part}: {told:?}");
    }
    for part in ["SIDE-6", "SIDE-9"] {
        assert!(!told[0].contains(part), "{part}: {told:?}");
    }
    let cancel = |id| {
        m.store
            .transition(id, RunState::Closed, Cause::Cancel, None)
    };
    cancel(first.id).await.unwrap();
    leftover::own_runs(&m.ctx).await.unwrap();
    assert_eq!(m.needs_owner().await.len(), 1);
    // one it has not named yet
    other(&m, "SIDE-8").await;
    leftover::own_runs(&m.ctx).await.unwrap();
    assert_eq!(m.needs_owner().await.len(), 2);
}

#[tokio::test]
async fn own_queued_runs_of_a_worker_host_say_why_they_wait() {
    let m = Moves::new().await;
    let run = other(&m, "SIDE-1").await;
    let linked = from_hub(&m, "SIDE-9").await;
    leftover::explain_queued(&*m.store).await.unwrap();
    assert_eq!(
        m.run(run.id).await.waiting_reason.as_deref(),
        Some("this machine is a worker host: it only starts runs of its hub")
    );
    assert_eq!(m.run(linked.id).await.waiting_reason, None);
    assert_eq!(m.run(run.id).await.state, RunState::Queued);
}

#[tokio::test]
async fn a_host_gone_from_the_config_is_told_once() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    let both = ["vm".to_owned(), "vm2".to_owned()];
    leftover::unlisted_hosts(&m.ctx, &both).await.unwrap();
    assert!(m.needs_owner().await.is_empty());

    let owed = ops::OwedStop {
        run: run.id,
        host: "vm3".into(),
        launch: link_fx::uuid(3),
        n: 1,
        close: Verdict::Stopped,
    };
    let owed = serde_json::to_string(&owed).unwrap();
    m.store.meta_set("stop_owed:x", &owed).await.unwrap();
    let left = ["vm2".to_owned()];
    leftover::unlisted_hosts(&m.ctx, &left).await.unwrap();
    leftover::unlisted_hosts(&m.ctx, &left).await.unwrap();
    let told = m.needs_owner().await;
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].contains("host vm ") && told[0].contains("SIDE-1"));
    assert!(told[1].contains("host vm3 ") && told[1].contains("1 stop"));
    assert!(told.iter().all(|t| t.contains("[[hosts]]")), "{told:?}");

    // back, then gone again: a new case
    leftover::unlisted_hosts(&m.ctx, &both).await.unwrap();
    leftover::unlisted_hosts(&m.ctx, &left).await.unwrap();
    assert_eq!(m.needs_owner().await.len(), 3);
}

#[tokio::test]
async fn focus_asks_for_the_launch_that_is_open() {
    let m = Moves::new().await;
    let run = m.on_vm().await;
    m.link
        .answer("stop", Ok(HostReply::Stopped { tokens: None }));
    m.link
        .answer("relaunch", Err(Error::HostRefused("host vm: no".into())));
    let o = Default::default();
    let _ = ops::relaunch(&m.ctx, &run_ref(&run), true, false, &o).await;
    calls(&m, 2).await;
    let run = m.state(run.id, RunState::Running).await;
    let launches = m.launches(run.id).await;
    assert_eq!(launches.len(), 2);
    assert_eq!(focus_target(&run, &launches).map(|l| l.n), Some(1));
    // back on the hub: the tab of a host is not one of this Rex
    let here = RunRow { host: None, ..run };
    assert!(focus_target(&here, &launches).is_none());
}

/// A run parked in review on the hub.
async fn parked() -> (Moves, RunRow) {
    let m = Moves::new().await;
    let run = m.queued().await;
    spawn::start(&m.ctx, run.id).await.unwrap();
    let run = m.state(run.id, RunState::Running).await;
    let l = m.launches(run.id).await.pop().unwrap();
    let dir = m.t().join("claude/projects/-p");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(format!("{}.jsonl", l.id)), "{}\n").unwrap();
    let to = async |s, c| m.store.transition(run.id, s, c, None).await.unwrap();
    to(RunState::Review, Cause::Worker).await;
    let idle = m
        .store
        .set_program_status(run.id, Some("idle"), Some("review"), None);
    idle.await.unwrap();
    let ps = m.t().join("fake-ps");
    fs::write(&ps, "#!/bin/sh\necho '1 0 0.0 01:00 claude'\n").unwrap();
    fs::set_permissions(&ps, fs::Permissions::from_mode(0o755)).unwrap();
    let parked = park::park_one(&m.ctx, &[m.run(run.id).await], &ps).await;
    assert_eq!(parked.unwrap(), Some(run.id));
    (m, run)
}

/// Also when its wake waits in the queue, where a parked run stays on the hub by itself.
#[tokio::test]
async fn relaunch_to_a_host_moves_a_parked_run() {
    for held in [false, true] {
        let (m, run) = parked().await;
        let to = async |s, c| m.store.transition(run.id, s, c, None).await.unwrap();
        if held {
            to(RunState::Failed, Cause::Daemon).await;
            assert!(m.store.requeue_with_params(run.id, "{}", 0).await.unwrap());
        }
        m.say_later(&run, "rename the flag\n");
        m.link.answer("spawn", opened("/home/w/side-app"));

        m.relaunch_to(&run, "vm").await.unwrap();
        let run = m.state(run.id, RunState::Running).await;
        assert_eq!(run.host.as_deref(), Some("vm"), "held: {held}");
        let calls = m.link.calls();
        let (host, call) = calls.last().unwrap();
        assert_eq!(host, "vm");
        assert_eq!(sent(call).inbox, "rename the flag\n");
    }
}

/// The wake's text is in `inbox.now.md` and only a report of its worker says it was read.
#[tokio::test]
async fn a_failed_wake_that_moves_to_a_host_takes_its_message() {
    for read in [false, true] {
        let (m, run) = parked().await;
        ops::say(&m.ctx, &run_ref(&run), "rename the flag")
            .await
            .unwrap();
        let run = m.state(run.id, RunState::Running).await;
        let woke = m.launches(run.id).await.pop().unwrap();
        assert!(m.file(&run, "inbox.now.md").contains("rename the flag"));
        let kind = if read {
            "user_prompt_submit"
        } else {
            "session_end"
        };
        let status = HookStatusParams {
            run_dir: run.run_dir.clone(),
            launch_id: woke.id,
            state: "idle".into(),
            kind: Some(kind.into()),
            msg: None,
            entry: link_fx::uuid(9).parse().unwrap(),
        };
        park::after_status(&m.ctx, &status).await;
        fs::remove_dir_all(m.t().join("rex/alive")).unwrap();
        fs::create_dir(m.t().join("rex/alive")).unwrap();
        m.link.answer("spawn", opened("/home/w/side-app"));

        m.relaunch_to(&run, "vm").await.unwrap();
        m.state(run.id, RunState::Running).await;
        let calls = m.link.calls();
        let inbox = &sent(&calls.last().unwrap().1).inbox;
        let times = inbox.matches("rename the flag").count();
        assert_eq!(times, usize::from(!read), "read: {read}, {inbox:?}");
    }
}
