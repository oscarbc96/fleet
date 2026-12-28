//! The hub applies worker host signals and reports to its store.

mod fake_store;

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, ExecLevel};
use fleet_orchestrator::link::apply::{
    Fence, REPORT_MAX, apply_batch, apply_report, fence, sweep_kept,
};
use fleet_orchestrator::link::wire::{
    GitFacts, LaunchRef, ReportParams, Signal, SignalBody, SignalEnvelope, SignalReply, Spawned,
};
use fleet_orchestrator::opencode::events::OcAction;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::protocol::{
    self, AskParams, HookStatusParams, OpencodeEventParams, SetParams,
};
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::spool::{ApplyGate, SetHook, SpoolOp};
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, ReviewFilter, RunRow, Store, Tokens};
use fleet_orchestrator::supervise::unseen::Unseen;
use tempfile::TempDir;

const REPORT: &str = "Result: ok\n- `cargo test` -> pass\n";
const L1: &str = "11111111-1111-4111-8111-111111111111";
const L2: &str = "22222222-2222-4222-8222-222222222222";
const L3: &str = "33333333-3333-4333-8333-333333333333";

/// Counts the sets handed on by the apply.
#[derive(Default)]
struct Hook(AtomicUsize, AtomicBool);

#[async_trait]
impl SetHook for Hook {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        self.0.fetch_add(1, Ordering::SeqCst);
        // slow like the review flow: a second copy of the batch arrives meanwhile
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // false once when told to: its own store lookup failed
        !self.1.swap(false, Ordering::SeqCst)
    }
}

/// A gate whose lookup fails.
struct BrokenGate;

#[async_trait]
impl ApplyGate for BrokenGate {
    async fn enter(&self, _run_dir: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        None
    }

    async fn try_enter(
        &self,
        _run_dir: &str,
    ) -> fleet_orchestrator::Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        Err(fleet_orchestrator::Error::Db("gate".into()))
    }
}

struct Fx {
    dir: TempDir,
    clock: Arc<FakeClock>,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    run: RunRow,
    hook: Hook,
}

async fn hub(dir: &TempDir, clock: Arc<FakeClock>) -> (SpawnCtx, Arc<TursoStore>) {
    let t = dir.path().to_path_buf();
    let paths = Paths::from_lookup(|k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some(t.join("no-opencode").display().to_string()),
        _ => None,
    });
    let cfg = config::embedded_default().unwrap();
    let store = fake_store::open(&t.join("state"), clock.clone()).await;
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(fleet_orchestrator::rex::RexCli::new(t.join("no-rex"))),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(move |_| cfg.clone()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
        trust_poll: std::time::Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    (ctx, store)
}

/// A run placed on `host`, `running` with launch [`L1`].
async fn placed_run(
    dir: &TempDir,
    store: &TursoStore,
    ticket: &str,
    host: Option<&str>,
    launch: &str,
) -> RunRow {
    placed_run_in(dir, store, ticket, host, launch, true).await
}

async fn placed_run_in(
    dir: &TempDir,
    store: &TursoStore,
    ticket: &str,
    host: Option<&str>,
    launch: &str,
    started: bool,
) -> RunRow {
    let run_dir = dir.path().join("runs").join(ticket);
    fs::create_dir_all(&run_dir).unwrap();
    let run = store
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "demo".into(),
            ticket: ticket.into(),
            kind: RunKind::Work,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: Some("claude".into()),
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir,
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    assert!(store.place_run(run.id, host).await.unwrap());
    assert!(store.claim_queued(run.id).await.unwrap());
    store
        .insert_launch(NewLaunch {
            id: launch.into(),
            run_id: run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    if !started {
        return store.get_run(run.id).await.unwrap();
    }
    store
        .transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap()
}

impl Fx {
    async fn new() -> Fx {
        let dir = TempDir::new().unwrap();
        fs::create_dir_all(dir.path().join("state")).unwrap();
        let clock = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
        let (ctx, store) = hub(&dir, clock.clone()).await;
        store
            .upsert_project(&fleet_orchestrator::project::Project {
                name: "demo".into(),
                root: dir.path().join("demo"),
            })
            .await
            .unwrap();
        let run = placed_run(&dir, &store, "T-1", Some("vm"), L1).await;
        Fx {
            dir,
            clock,
            ctx,
            store,
            run,
            hook: Hook::default(),
        }
    }

    /// The same hub after a restart: same database, new process state.
    async fn restart(self) -> Fx {
        let Fx {
            dir,
            clock,
            ctx,
            store,
            run,
            hook,
        } = self;
        drop(ctx);
        drop(store);
        let (ctx, store) = hub(&dir, clock.clone()).await;
        Fx {
            dir,
            clock,
            ctx,
            store,
            run,
            hook,
        }
    }

    fn at(&self, launch: &str, n: u32) -> LaunchRef {
        LaunchRef {
            run: self.run.id,
            launch_id: launch.into(),
            launch_n: n,
        }
    }

    fn run_dir(&self) -> PathBuf {
        PathBuf::from(&self.run.run_dir)
    }

    async fn send(&self, signals: Vec<SignalEnvelope>) -> SignalReply {
        self.send_from("vm", signals).await
    }

    async fn send_from(&self, host: &str, signals: Vec<SignalEnvelope>) -> SignalReply {
        apply_batch(&self.ctx, Some(&self.hook), Some(&self.ctx), host, signals)
            .await
            .unwrap()
    }

    async fn report(&self, host: &str, at: LaunchRef, text: &str) {
        apply_report(
            &self.ctx,
            host,
            ReportParams {
                uuid: uuid::Uuid::new_v4().to_string(),
                at,
                text: text.into(),
            },
        )
        .await
        .unwrap();
    }

    async fn state(&self) -> RunState {
        self.store.get_run(self.run.id).await.unwrap().state
    }

    async fn launches(&self) -> Vec<fleet_orchestrator::store::LaunchRow> {
        self.store.list_launches(self.run.id).await.unwrap()
    }

    fn hooked(&self) -> usize {
        self.hook.0.load(Ordering::SeqCst)
    }
}

fn signal(at: LaunchRef, body: SignalBody) -> SignalEnvelope {
    SignalEnvelope::try_from(Signal {
        uuid: uuid::Uuid::new_v4().to_string(),
        at,
        ts_ms: 1_577_836_800_000,
        body,
    })
    .unwrap()
}

/// A `set` as a host sends it: its own run dir and launch id.
fn set(at: LaunchRef, state: WorkerState, note: &str) -> SignalEnvelope {
    let op = SpoolOp::Set(SetParams {
        run_dir: "/host/run".into(),
        launch_id: "host-launch".into(),
        state,
        note: Some(note.into()),
        verdict: None,
        entry: uuid::Uuid::new_v4().to_string(),
    });
    signal(at, SignalBody::Spool { op, git: None })
}

fn tokens(n: u64) -> Tokens {
    Tokens {
        input: n,
        output: n,
        cache_read: 0,
        cache_write: 0,
    }
}

fn spawned() -> Spawned {
    Spawned {
        cwd: "/host/wt".into(),
        branch: Some("fix/t-1".into()),
        session: "S-host".into(),
        window_id: "W2".into(),
        block_id: Some("B2".into()),
        label: "T-1".into(),
        account: Some("main".into()),
        model: Some("m1".into()),
    }
}

#[tokio::test]
async fn fence_table() {
    let fx = Fx::new().await;
    let run = fx.store.get_run(fx.run.id).await.unwrap();
    let first = fx.store.latest_launch(run.id).await.unwrap();
    let f = |run: &RunRow, latest: &Option<_>, host: &str, at: LaunchRef| {
        fence(run, latest.as_ref(), host, &at)
    };
    assert_eq!(f(&run, &first, "vm", fx.at(L1, 1)), Fence::Current);
    assert_eq!(f(&run, &first, "vm", fx.at(L2, 1)), Fence::Stale);
    assert_eq!(f(&run, &None, "vm", fx.at(L1, 1)), Fence::Stale);
    assert_eq!(f(&run, &first, "other", fx.at(L1, 1)), Fence::Foreign);
    let unplaced = placed_run(&fx.dir, &fx.store, "T-2", None, L3).await;
    let at = LaunchRef {
        run: unplaced.id,
        launch_id: L3.into(),
        launch_n: 1,
    };
    let l = fx.store.latest_launch(unplaced.id).await.unwrap();
    assert_eq!(f(&unplaced, &l, "vm", at), Fence::Foreign);
    fx.store
        .insert_launch(NewLaunch {
            id: L2.into(),
            run_id: run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    let second = fx.store.latest_launch(run.id).await.unwrap();
    assert_eq!(f(&run, &second, "vm", fx.at(L1, 1)), Fence::Stale);
    let closed = RunRow {
        state: RunState::Closed,
        ..run
    };
    assert_eq!(f(&closed, &second, "vm", fx.at(L2, 2)), Fence::Stale);
}

#[tokio::test]
async fn review_applies_after_report() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    let s = set(fx.at(L1, 1), WorkerState::Review, "ready");
    let reply = fx.send(vec![s.clone()]).await;
    assert_eq!(reply.acked, [s.uuid]);
    assert!(reply.stop.is_empty());
    assert_eq!(fx.state().await, RunState::Review);
    assert_eq!(fx.hooked(), 1);
    // nobody manages the project: the review state reaches the owner's queue
    let unseen = Unseen::new();
    for _ in 0..3 {
        unseen.pass(&fx.ctx).await.unwrap();
    }
    let items = fx
        .store
        .list_review_items(ReviewFilter::default())
        .await
        .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].run_id, Some(fx.run.id));
}

#[tokio::test]
async fn duplicate_uuid_applies_once() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    let batch = vec![
        set(fx.at(L1, 1), WorkerState::Review, "ready"),
        signal(
            fx.at(L1, 1),
            SignalBody::Exited {
                tokens: Some(tokens(5)),
            },
        ),
    ];
    let uuids: Vec<_> = batch.iter().map(|s| s.uuid.clone()).collect();
    assert_eq!(fx.send(batch.clone()).await.acked, uuids);
    assert_eq!(fx.send(batch.clone()).await.acked, uuids);
    let fx = fx.restart().await;
    assert_eq!(fx.send(batch).await.acked, uuids);
    assert_eq!(fx.hooked(), 1);
    assert_eq!(fx.launches().await[0].tokens, Some(tokens(5)));
}

#[tokio::test]
async fn stale_launch_changes_nothing_and_is_stopped() {
    let fx = Fx::new().await;
    fx.store
        .insert_launch(NewLaunch {
            id: L2.into(),
            run_id: fx.run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    let batch = vec![
        set(fx.at(L1, 1), WorkerState::Blocked, "why?"),
        signal(
            fx.at(L1, 1),
            SignalBody::Exited {
                tokens: Some(tokens(5)),
            },
        ),
    ];
    let reply = fx.send(batch).await;
    assert_eq!(reply.acked.len(), 2);
    assert_eq!(reply.stop, [L1]);
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    assert_eq!(fx.state().await, RunState::Running);
    assert!(fx.launches().await.iter().all(|l| l.tokens.is_none()));
    assert!(!fx.run_dir().join("report.md").exists());
}

#[tokio::test]
async fn foreign_run_changes_nothing() {
    let fx = Fx::new().await;
    let gone = LaunchRef {
        run: 999,
        ..fx.at(L1, 1)
    };
    let reply = fx
        .send_from(
            "other",
            vec![
                set(fx.at(L1, 1), WorkerState::Blocked, "why?"),
                signal(
                    fx.at(L2, 2),
                    SignalBody::Launched {
                        replaces: L1.into(),
                        spawned: spawned(),
                    },
                ),
            ],
        )
        .await;
    assert_eq!(reply.acked.len(), 2);
    assert!(reply.stop.is_empty());
    let reply = fx.send(vec![set(gone, WorkerState::Blocked, "why?")]).await;
    assert_eq!(reply.acked.len(), 1);
    fx.report("other", fx.at(L1, 1), REPORT).await;
    assert_eq!(fx.state().await, RunState::Running);
    assert_eq!(fx.launches().await.len(), 1);
    assert!(!fx.run_dir().join("report.md").exists());
}

#[tokio::test]
async fn run_dir_from_host_is_ignored() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    let op = SpoolOp::Set(SetParams {
        run_dir: "/etc".into(),
        launch_id: "../../x".into(),
        state: WorkerState::Review,
        note: None,
        verdict: None,
        entry: uuid::Uuid::new_v4().to_string(),
    });
    let report = SpoolOp::Report(protocol::ReportParams {
        run_dir: "/etc".into(),
        launch_id: L1.into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    let at = fx.at(L1, 1);
    fx.send(vec![
        signal(
            at.clone(),
            SignalBody::Spool {
                op: report,
                git: None,
            },
        ),
        signal(at, SignalBody::Spool { op, git: None }),
    ])
    .await;
    assert_eq!(fx.state().await, RunState::Review);
    assert_eq!(
        fs::read_to_string(fx.run_dir().join("report.md")).unwrap(),
        REPORT
    );
}

#[tokio::test]
async fn git_facts_and_program_status_are_stored() {
    let fx = Fx::new().await;
    let op = SpoolOp::Report(protocol::ReportParams {
        run_dir: "/host/run".into(),
        launch_id: L1.into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    let git = GitFacts {
        repo: Some("acme/side-app".into()),
        branch: Some("fix/t-1".into()),
        head: Some("a".repeat(40)),
    };
    let bad = GitFacts {
        repo: Some("../../etc".into()),
        branch: Some("--upload-pack=x".into()),
        head: Some("HEAD".into()),
    };
    let at = fx.at(L1, 1);
    for git in [git, bad] {
        let body = SignalBody::Spool {
            op: op.clone(),
            git: Some(git),
        };
        fx.send(vec![signal(at.clone(), body)]).await;
    }
    fx.send(vec![signal(
        at,
        SignalBody::Program {
            status: "working".into(),
        },
    )])
    .await;
    let p = fx.store.placed(fx.run.id).await.unwrap().unwrap();
    assert_eq!(p.host, "vm");
    assert_eq!(p.repo.as_deref(), Some("acme/side-app"));
    assert_eq!(p.branch.as_deref(), Some("fix/t-1"));
    assert_eq!(p.head_sha, Some("a".repeat(40)));
    assert_eq!(p.program_status.as_deref(), Some("working"));
    assert_eq!(p.updated_at, 1_577_836_800);
}

#[tokio::test]
async fn needs_owner_is_raised_once() {
    let fx = Fx::new().await;
    let s = signal(
        fx.at(L1, 1),
        SignalBody::NeedsOwner {
            reason: "relaunch_cap".into(),
            text: "three relaunches".into(),
        },
    );
    fx.send(vec![s.clone()]).await;
    fx.send(vec![s]).await;
    let raised = fake_store::events(&fx.store).await;
    assert_eq!(raised.len(), 1);
}

/// A host may start a launch without naming its tab.
#[tokio::test]
async fn a_given_up_launch_without_a_tab_on_record_is_ended() {
    let fx = Fx::new().await;
    let body = SignalBody::NeedsOwner {
        reason: "relaunch_cap".into(),
        text: "three relaunches".into(),
    };
    fx.send(vec![signal(fx.at(L1, 1), body)]).await;
    assert_eq!(fx.state().await, RunState::Failed);
    assert!(fx.launches().await[0].ended_at.is_some());
}

async fn host_gives_up(reason: &str) -> Fx {
    let fx = Fx::new().await;
    let tab = fx.store.set_launch_rex(L1, Some("W1"), "B1");
    tab.await.unwrap();
    let s = signal(
        fx.at(L1, 1),
        SignalBody::NeedsOwner {
            reason: reason.into(),
            text: "gone from the host".into(),
        },
    );
    fx.send(vec![s.clone()]).await;
    fx.send(vec![s]).await;
    let raised = fake_store::events(&fx.store).await;
    let told = raised.iter().filter(|e| e.kind == "NEEDS_OWNER").count();
    assert_eq!(told, 1, "{reason}: {raised:?}");
    fx
}

#[tokio::test]
async fn a_run_closed_on_its_host_is_gone() {
    let fx = host_gives_up("closed_on_host").await;
    assert_eq!(fx.state().await, RunState::Failed);
    assert!(fx.launches().await[0].ended_at.is_some());
}

#[tokio::test]
async fn a_run_its_host_failed_for_good_is_failed_with_its_launch_open() {
    for reason in ["spawn_interrupted", "process_exited", "tab_missing"] {
        let fx = host_gives_up(reason).await;
        assert_eq!(fx.state().await, RunState::Failed, "{reason}");
        assert!(fx.launches().await[0].ended_at.is_none(), "{reason}");
    }
    let fx = host_gives_up("account_hold").await;
    assert_eq!(fx.state().await, RunState::Running);
}

#[tokio::test]
async fn launched_adopted_when_replaces_current() {
    let fx = Fx::new().await;
    fx.store.add_launch_tokens(L1, tokens(3)).await.unwrap();
    let s = signal(
        fx.at(L2, 2),
        SignalBody::Launched {
            replaces: L1.into(),
            spawned: spawned(),
        },
    );
    for _ in 0..2 {
        let reply = fx.send(vec![s.clone()]).await;
        assert_eq!(reply.acked.len(), 1);
        assert!(reply.stop.is_empty());
    }
    let launches = fx.launches().await;
    assert_eq!(launches.len(), 2);
    assert_eq!((launches[1].id.as_str(), launches[1].n), (L2, 2));
    assert_eq!(launches[1].window_id.as_deref(), Some("W2"));
    assert_eq!(launches[1].account.as_deref(), Some("main"));
    assert!(launches[0].ended_at.is_some());
    assert_eq!(launches[0].tokens, Some(tokens(3)));
    let since = fx.clock.now().as_second() - 60;
    let counted = fx.store.count_scheduler_relaunches(fx.run.id, since).await;
    assert_eq!(counted.unwrap(), 1);
    let p = fx.store.placed(fx.run.id).await.unwrap().unwrap();
    assert_eq!(p.host_cwd.as_deref(), Some("/host/wt"));
    // the adopted launch is the current one now
    let reply = fx
        .send(vec![set(fx.at(L2, 2), WorkerState::Blocked, "why?")])
        .await;
    assert!(reply.stop.is_empty());
    assert_eq!(fx.state().await, RunState::Blocked);
}

#[tokio::test]
async fn adopted_launch_carries_its_host() {
    let fx = Fx::new().await;
    let body = SignalBody::Launched {
        replaces: L1.into(),
        spawned: spawned(),
    };
    fx.send(vec![signal(fx.at(L2, 2), body)]).await;
    let launches = fx.launches().await;
    assert_eq!(launches[1].id, L2);
    assert_eq!(launches[1].host.as_deref(), Some("vm"));
}

#[tokio::test]
async fn an_empty_program_status_is_no_status() {
    let fx = Fx::new().await;
    for (sent, stored) in [("working", Some("working")), ("", None)] {
        let body = SignalBody::Program {
            status: sent.into(),
        };
        fx.send(vec![signal(fx.at(L1, 1), body)]).await;
        let p = fx.store.placed(fx.run.id).await.unwrap().unwrap();
        assert_eq!(p.program_status.as_deref(), stored, "{sent:?}");
    }
}

#[tokio::test]
async fn launched_refused_after_move() {
    let fx = Fx::new().await;
    fx.store
        .insert_launch(NewLaunch {
            id: L2.into(),
            run_id: fx.run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    let reply = fx
        .send(vec![signal(
            fx.at(L3, 2),
            SignalBody::Launched {
                replaces: L1.into(),
                spawned: spawned(),
            },
        )])
        .await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(reply.stop, [L3]);
    assert_eq!(fx.launches().await.len(), 2);
}

#[tokio::test]
async fn store_error_stops_batch_unacked() {
    let fx = Fx::new().await;
    let batch = vec![
        set(fx.at(L1, 1), WorkerState::Blocked, "why?"),
        set(fx.at(L1, 1), WorkerState::Working, "on it"),
    ];
    fx.store.fail_next_list_launches();
    assert!(fx.send(batch.clone()).await.acked.is_empty());
    assert_eq!(fx.state().await, RunState::Running);
    assert_eq!(fx.hooked(), 0);
    assert_eq!(fx.send(batch).await.acked.len(), 2);
    assert_eq!(fx.hooked(), 2);
}

#[tokio::test]
async fn undecodable_signal_does_not_lose_the_batch() {
    let fx = Fx::new().await;
    let mut odd = set(fx.at(L1, 1), WorkerState::Blocked, "why?");
    odd.body = serde_json::json!({"kind": "from_the_future"});
    let mut old = odd.clone();
    old.uuid = uuid::Uuid::new_v4().to_string();
    old.at = fx.at(L3, 9);
    let good = set(fx.at(L1, 1), WorkerState::Blocked, "why?");
    let reply = fx.send(vec![odd, old, good]).await;
    assert_eq!(reply.acked.len(), 3);
    assert_eq!(reply.stop, [L3]);
    assert_eq!(fx.state().await, RunState::Blocked);
}

/// The host typed the kept inbox into a blocked or review worker.
fn resumed(at: LaunchRef) -> SignalEnvelope {
    signal(
        at,
        SignalBody::Resumed {
            text: "## t manager\nkept words\n".into(),
        },
    )
}

#[tokio::test]
async fn a_resumed_signal_books_the_delivery_once() {
    for state in [RunState::Blocked, RunState::Review] {
        let fx = Fx::new().await;
        let id = fx.run.id;
        let leave = async || {
            fx.store
                .transition(id, state, Cause::Worker, None)
                .await
                .unwrap()
        };
        leave().await;
        let s = resumed(fx.at(L1, 1));
        assert_eq!(fx.send(vec![s.clone()]).await.acked.len(), 1);
        let delivered = || fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
        assert_eq!(fx.state().await, RunState::Running, "{state:?}");
        assert_eq!(delivered(), "## t manager\nkept words\n");
        assert_eq!(fx.launches().await[0].messages, 1);
        let run = fx.store.get_run(id).await.unwrap();
        assert_eq!(run.prog_state.as_deref(), Some("working"));
        // the ack was lost: the replay comes after the worker left again
        leave().await;
        assert_eq!(fx.send(vec![s]).await.acked.len(), 1);
        assert_eq!(fx.state().await, state, "{state:?}");
        assert_eq!(fx.launches().await[0].messages, 1);
    }
}

#[tokio::test]
async fn a_long_resumed_text_is_recorded_whole() {
    let fx = Fx::new().await;
    let text = "x".repeat(10_000);
    let body = SignalBody::Resumed { text: text.clone() };
    fx.send(vec![signal(fx.at(L1, 1), body)]).await;
    let delivered = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
    assert_eq!(delivered, text);
}

#[tokio::test]
async fn a_late_resumed_signal_reopens_nothing() {
    let fx = Fx::new().await;
    fx.store
        .transition(fx.run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .insert_launch(NewLaunch {
            id: L2.into(),
            run_id: fx.run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    let reply = fx.send(vec![resumed(fx.at(L1, 1))]).await;
    assert_eq!((reply.acked.len(), reply.stop), (1, vec![L1.to_owned()]));
    assert_eq!(fx.state().await, RunState::Review);
    fx.store
        .transition(fx.run.id, RunState::Closed, Cause::Stop, None)
        .await
        .unwrap();
    fx.send(vec![resumed(fx.at(L2, 2))]).await;
    assert_eq!(fx.state().await, RunState::Closed);
}

#[tokio::test]
async fn host_clock_skew_is_harmless() {
    let fx = Fx::new().await;
    let mut s = set(fx.at(L1, 1), WorkerState::Blocked, "why?");
    s.ts_ms = fx.clock.now().as_millisecond() - 3_600_000;
    fx.send(vec![s]).await;
    assert_eq!(fx.state().await, RunState::Blocked);
}

#[tokio::test]
async fn oversized_report_is_refused() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), &"x".repeat(REPORT_MAX + 1))
        .await;
    assert!(!fx.run_dir().join("report.md").exists());
    let token = format!("ghp_{}", "a".repeat(30));
    fx.report("vm", fx.at(L1, 1), &format!("{REPORT}{token}\n"))
        .await;
    let stored = fs::read_to_string(fx.run_dir().join("report.md")).unwrap();
    assert!(!stored.contains(&token));
    assert_eq!(fs::read_dir(fx.run_dir()).unwrap().count(), 1);
}

#[tokio::test]
async fn concurrent_copies_of_a_batch_apply_once() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    let batch = vec![
        signal(
            fx.at(L1, 1),
            SignalBody::Exited {
                tokens: Some(tokens(5)),
            },
        ),
        signal(
            fx.at(L1, 1),
            SignalBody::NeedsOwner {
                reason: "stuck".into(),
                text: "look".into(),
            },
        ),
        set(fx.at(L1, 1), WorkerState::Review, "ready"),
    ];
    let uuids: Vec<_> = batch.iter().map(|s| s.uuid.clone()).collect();
    let (a, b) = tokio::join!(fx.send(batch.clone()), fx.send(batch));
    assert_eq!(a.acked, uuids);
    assert_eq!(b.acked, uuids);
    assert_eq!(fx.hooked(), 1);
    assert_eq!(fx.launches().await[0].tokens, Some(tokens(5)));
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
}

#[tokio::test]
async fn replayed_signal_does_not_roll_git_facts_back() {
    let fx = Fx::new().await;
    let with_head = |head: &str| {
        let mut s = set(fx.at(L1, 1), WorkerState::Working, "on it");
        let mut body: SignalBody = serde_json::from_value(s.body.clone()).unwrap();
        if let SignalBody::Spool { git, .. } = &mut body {
            *git = Some(GitFacts {
                repo: None,
                branch: None,
                head: Some(head.into()),
            });
        }
        s.body = serde_json::to_value(body).unwrap();
        s
    };
    let (old, new) = (with_head(&"a".repeat(40)), with_head(&"b".repeat(40)));
    fx.send(vec![old.clone(), new]).await;
    fx.send(vec![old]).await;
    let placed = fx.store.placed(fx.run.id).await.unwrap().unwrap();
    assert_eq!(placed.head_sha, Some("b".repeat(40)));
}

#[tokio::test]
async fn report_errors_carry_no_local_detail() {
    let fx = Fx::new().await;
    let p = |fx: &Fx| ReportParams {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: fx.at(L1, 1),
        text: REPORT.into(),
    };
    // a directory in the way makes the rename fail
    fs::create_dir_all(fx.run_dir().join("report.md/x")).unwrap();
    let e = apply_report(&fx.ctx, "vm", p(&fx)).await.unwrap_err();
    assert_eq!(e.to_string(), "report not stored");
    assert_eq!(fs::read_dir(fx.run_dir()).unwrap().count(), 1);
    fx.store.fail_next_list_launches();
    let e = apply_report(&fx.ctx, "vm", p(&fx)).await.unwrap_err();
    assert_eq!(e.to_string(), "report not stored");
}

/// A run placed on the host whose spawn reply has not landed yet.
async fn spawning_run(fx: &Fx) -> LaunchRef {
    let run = placed_run_in(&fx.dir, &fx.store, "T-9", Some("vm"), L3, false).await;
    LaunchRef {
        run: run.id,
        launch_id: L3.into(),
        launch_n: 1,
    }
}

async fn spawn_reply(fx: &Fx, run: i64) {
    fx.store
        .transition(run, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn signal_during_spawning_waits_for_the_spawn() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    let (reply, ()) = tokio::join!(
        fx.send(vec![set(at, WorkerState::Blocked, "why?")]),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            // the reply takes the run lock: the wait must not hold it
            let _held = fx.ctx.run_locks.lock_for(id).lock_owned().await;
            spawn_reply(&fx, id).await;
        }
    );
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(fx.store.get_run(id).await.unwrap().state, RunState::Blocked);
}

#[tokio::test(start_paused = true)]
async fn signal_of_a_run_still_spawning_is_acked_and_applied_later() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    let batch = vec![set(at, WorkerState::Blocked, "why?")];
    assert_eq!(fx.send(batch.clone()).await.acked.len(), 1);
    assert_eq!(
        fx.store.get_run(id).await.unwrap().state,
        RunState::Spawning
    );
    spawn_reply(&fx, id).await;
    // the host need not send it again: any later batch of the run applies it first
    assert_eq!(fx.send(batch).await.acked.len(), 1);
    assert_eq!(fx.store.get_run(id).await.unwrap().state, RunState::Blocked);
}

fn launched(at: LaunchRef) -> SignalEnvelope {
    signal(
        at,
        SignalBody::Launched {
            replaces: L1.into(),
            spawned: spawned(),
        },
    )
}

#[tokio::test]
async fn replayed_launched_keeps_later_host_facts() {
    let fx = Fx::new().await;
    let op = SpoolOp::Set(SetParams {
        run_dir: "/host/run".into(),
        launch_id: "host-launch".into(),
        state: WorkerState::Working,
        note: None,
        verdict: None,
        entry: uuid::Uuid::new_v4().to_string(),
    });
    let git = Some(GitFacts {
        repo: None,
        branch: Some("fix/two".into()),
        head: None,
    });
    let batch = vec![
        launched(fx.at(L2, 2)),
        signal(fx.at(L2, 2), SignalBody::Spool { op, git }),
        signal(
            fx.at(L2, 2),
            SignalBody::Program {
                status: "working".into(),
            },
        ),
    ];
    fx.send(batch.clone()).await;
    assert_eq!(fx.send(batch).await.acked.len(), 3);
    let p = fx.store.placed(fx.run.id).await.unwrap().unwrap();
    assert_eq!(p.branch.as_deref(), Some("fix/two"));
    assert_eq!(p.program_status.as_deref(), Some("working"));
}

#[tokio::test]
async fn half_adopted_launch_is_finished_by_replay() {
    let fx = Fx::new().await;
    fx.store
        .insert_launch(NewLaunch {
            id: L2.into(),
            run_id: fx.run.id,
            ..Default::default()
        })
        .await
        .unwrap();
    let reply = fx.send(vec![launched(fx.at(L2, 2))]).await;
    assert!(reply.stop.is_empty());
    assert!(fx.launches().await[0].ended_at.is_some());
    let p = fx.store.placed(fx.run.id).await.unwrap().unwrap();
    assert_eq!(p.host_cwd.as_deref(), Some("/host/wt"));
}

#[tokio::test]
async fn launched_with_a_wrong_number_is_refused() {
    let fx = Fx::new().await;
    let reply = fx.send(vec![launched(fx.at(L2, 5))]).await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(reply.stop, [L2]);
    assert_eq!(fx.launches().await.len(), 1);
}

#[tokio::test]
async fn launch_id_of_another_run_is_refused() {
    let fx = Fx::new().await;
    placed_run(&fx.dir, &fx.store, "T-2", Some("vm"), L3).await;
    let reply = fx
        .send(vec![
            launched(fx.at(L3, 2)),
            set(fx.at(L1, 1), WorkerState::Blocked, "why?"),
        ])
        .await;
    assert_eq!(reply.acked.len(), 2);
    // it is another worker's launch: not to be stopped
    assert!(reply.stop.is_empty());
    assert_eq!(fx.state().await, RunState::Blocked);
}

fn op_signal(at: LaunchRef, op: SpoolOp) -> SignalEnvelope {
    signal(at, SignalBody::Spool { op, git: None })
}

#[tokio::test]
async fn host_text_is_cleaned() {
    let fx = Fx::new().await;
    let token = format!("ghp_{}", "a".repeat(30));
    let dirty = format!("a\u{1b}[31m\u{7}\u{9b}b\n\tc {token}");
    let long = "x".repeat(100_000);
    let clean = |s: &str| {
        assert!(!s.contains(&token), "{s}");
        assert!(
            s.chars().all(|c| !c.is_control() || c == '\n' || c == '\t'),
            "{s:?}"
        );
        assert!(s.len() < 3000, "{}", s.len());
    };
    let waiting = async || {
        let run = fx.store.get_run(fx.run.id).await.unwrap();
        run.waiting_reason.unwrap()
    };
    fx.send(vec![set(fx.at(L1, 1), WorkerState::Blocked, &dirty)])
        .await;
    let ask = |q: &str| {
        SpoolOp::Ask(AskParams {
            run_dir: String::new(),
            launch_id: String::new(),
            question: q.into(),
            entry: uuid::Uuid::new_v4().to_string(),
        })
    };
    fx.send(vec![op_signal(fx.at(L1, 1), ask(&dirty))]).await;
    let q = waiting().await;
    clean(&q);
    assert!(q.contains("\n\tc"), "{q:?}");
    fx.send(vec![op_signal(fx.at(L1, 1), ask(&long))]).await;
    clean(&waiting().await);
    let status = SpoolOp::Status(HookStatusParams {
        run_dir: String::new(),
        launch_id: String::new(),
        state: dirty.clone(),
        kind: Some(long.clone()),
        msg: Some(dirty.clone()),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    fx.send(vec![
        op_signal(fx.at(L1, 1), status),
        signal(
            fx.at(L1, 1),
            SignalBody::NeedsOwner {
                reason: "stuck".into(),
                text: dirty.clone(),
            },
        ),
    ])
    .await;
    let run = fx.store.get_run(fx.run.id).await.unwrap();
    for s in [run.prog_state, run.prog_kind, run.prog_msg] {
        clean(&s.unwrap());
    }
    for e in fake_store::events(&fx.store).await {
        let payload = e.payload.unwrap();
        for v in payload.as_object().unwrap().values() {
            if let Some(s) = v.as_str() {
                clean(s);
            }
        }
    }
    fx.report("vm", fx.at(L1, 1), &dirty).await;
    clean(&fs::read_to_string(fx.run_dir().join("report.md")).unwrap());
}

fn usage(at: LaunchRef, n: u64) -> SignalEnvelope {
    let op = SpoolOp::OpencodeEvent(OpencodeEventParams {
        run_dir: String::new(),
        launch_id: String::new(),
        action: OcAction::Usage(tokens(n)),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    op_signal(at, op)
}

fn exited(at: LaunchRef, n: u64) -> SignalEnvelope {
    signal(
        at,
        SignalBody::Exited {
            tokens: Some(tokens(n)),
        },
    )
}

#[tokio::test]
async fn exited_tokens_are_the_total_not_a_delta() {
    let fx = Fx::new().await;
    fx.send(vec![usage(fx.at(L1, 1), 5), exited(fx.at(L1, 1), 5)])
        .await;
    assert_eq!(fx.launches().await[0].tokens, Some(tokens(5)));
    fx.send(vec![exited(fx.at(L1, 1), 3)]).await;
    assert_eq!(fx.launches().await[0].tokens, Some(tokens(5)));
}

#[tokio::test]
async fn huge_tokens_keep_the_launch_readable() {
    let fx = Fx::new().await;
    let huge = [
        usage(fx.at(L1, 1), u64::MAX),
        usage(fx.at(L1, 1), u64::MAX),
        exited(fx.at(L1, 1), u64::MAX),
    ];
    assert_eq!(fx.send(huge.to_vec()).await.acked.len(), 3);
    assert!(fx.launches().await[0].tokens.is_some());
    // the store saturates a sum, whoever adds to it
    for _ in 0..2 {
        let t = tokens(u64::MAX);
        fx.store.add_launch_tokens(L1, t).await.unwrap();
    }
    assert!(fx.launches().await[0].tokens.is_some());
}

#[tokio::test]
async fn review_hook_lookup_failure_is_replayed() {
    let fx = Fx::new().await;
    fx.report("vm", fx.at(L1, 1), REPORT).await;
    let batch = vec![set(fx.at(L1, 1), WorkerState::Review, "ready")];
    fx.hook.1.store(true, Ordering::SeqCst);
    assert!(fx.send(batch.clone()).await.acked.is_empty());
    assert_eq!(fx.send(batch.clone()).await.acked.len(), 1);
    fx.send(batch).await;
    assert_eq!(fx.hooked(), 2);
}

#[tokio::test]
async fn replayed_report_does_not_overwrite_a_newer_one() {
    let fx = Fx::new().await;
    let report = |text: &str| ReportParams {
        uuid: uuid::Uuid::new_v4().to_string(),
        at: fx.at(L1, 1),
        text: text.into(),
    };
    let (old, new) = (report("old\n"), report("new\n"));
    for p in [old.clone(), new, old] {
        apply_report(&fx.ctx, "vm", p).await.unwrap();
    }
    let stored = fs::read_to_string(fx.run_dir().join("report.md")).unwrap();
    assert_eq!(stored, "new\n");
}

#[tokio::test]
async fn gate_lookup_failure_stops_the_batch() {
    let fx = Fx::new().await;
    for s in [
        set(fx.at(L1, 1), WorkerState::Blocked, "why?"),
        exited(fx.at(L1, 1), 1),
    ] {
        let reply = apply_batch(&fx.ctx, None, Some(&BrokenGate), "vm", vec![s])
            .await
            .unwrap();
        assert!(reply.acked.is_empty());
    }
    assert_eq!(fx.state().await, RunState::Running);
}

#[tokio::test]
async fn malformed_uuid_is_acked_and_applied_nowhere() {
    let fx = Fx::new().await;
    let mut long = set(fx.at(L1, 1), WorkerState::Blocked, "why?");
    long.uuid = "x".repeat(10_000);
    let reply = fx.send(vec![long]).await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(fx.state().await, RunState::Running);
}

/// The worker gives up on a reply after 15 s, so the whole batch waits at most 5 s.
#[tokio::test(start_paused = true)]
async fn waiting_for_spawns_is_bounded_per_batch() {
    let fx = Fx::new().await;
    let slow = spawning_run(&fx).await;
    let stuck = placed_run_in(&fx.dir, &fx.store, "T-10", Some("vm"), L2, false).await;
    let stuck = LaunchRef {
        run: stuck.id,
        launch_id: L2.into(),
        launch_n: 1,
    };
    let id = slow.run;
    let start = tokio::time::Instant::now();
    let (reply, ()) = tokio::join!(
        fx.send(vec![
            set(slow, WorkerState::Blocked, "why?"),
            set(stuck, WorkerState::Blocked, "why?"),
        ]),
        async {
            tokio::time::sleep(Duration::from_secs(4)).await;
            spawn_reply(&fx, id).await;
        }
    );
    assert_eq!(reply.acked.len(), 2);
    let waited = start.elapsed();
    assert!(waited < Duration::from_secs(6), "{waited:?}");
}

#[tokio::test]
async fn needs_owner_keeps_a_reason_with_a_launch_id() {
    let fx = Fx::new().await;
    let owner = |reason: String| {
        signal(
            fx.at(L1, 1),
            SignalBody::NeedsOwner {
                reason,
                text: "boom".into(),
            },
        )
    };
    let reasons = [format!("program_error/{L1}"), format!("program_error/{L2}")];
    fx.send(reasons.iter().cloned().map(owner).collect()).await;
    let events = fake_store::events(&fx.store).await;
    for reason in &reasons {
        let found = events.iter().any(|e| {
            e.payload
                .as_ref()
                .is_some_and(|p| p.to_string().contains(&format!("{reason}: boom")))
        });
        assert!(found, "{reason}");
        assert!(fx.store.was_notified(fx.run.id, reason).await.unwrap());
    }
}

#[tokio::test]
async fn adoption_books_old_launch_once() {
    let fx = Fx::new().await;
    fx.store.add_launch_tokens(L1, tokens(7)).await.unwrap();
    let key = fleet_orchestrator::ops::relaunch_retry_key(fx.run.id);
    fx.store.meta_set(&key, "1:x").await.unwrap();
    let batch = vec![launched(fx.at(L2, 2))];
    fx.send(batch.clone()).await;
    fx.send(batch).await;
    fx.send(vec![launched(fx.at(L2, 2))]).await;
    let outcomes = fx.store.list_outcomes(fx.run.id).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].launch_id, L1);
    assert_eq!(outcomes[0].tokens, Some(tokens(7)));
    assert_eq!(fx.store.meta_get(&key).await.unwrap(), None);
}

// --- stored signals (hub-side `kept_signal`)

/// A second run of the same host, running with launch [`L2`].
async fn second_run(fx: &Fx) -> LaunchRef {
    let run = placed_run(&fx.dir, &fx.store, "T-2", Some("vm"), L2).await;
    LaunchRef {
        run: run.id,
        launch_id: L2.into(),
        launch_n: 1,
    }
}

fn ask(at: LaunchRef, question: &str) -> SignalEnvelope {
    let op = SpoolOp::Ask(AskParams {
        run_dir: "/host/run".into(),
        launch_id: "host-launch".into(),
        question: question.into(),
        entry: uuid::Uuid::new_v4().to_string(),
    });
    signal(at, SignalBody::Spool { op, git: None })
}

impl Fx {
    async fn state_of(&self, run: i64) -> RunState {
        self.store.get_run(run).await.unwrap().state
    }

    async fn stored(&self, launch: &str) -> bool {
        let key = format!("kept_signal:{launch}");
        self.store.meta_get(&key).await.unwrap().is_some()
    }

    async fn to(&self, run: i64, state: RunState, why: Cause) {
        self.store.transition(run, state, why, None).await.unwrap();
    }

    async fn sweep(&self) {
        sweep_kept(&self.ctx, Some(&self.hook), Some(&self.ctx))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_signal_waiting_for_the_run_lock_is_stored_not_lost() {
    let fx = Fx::new().await;
    let one = fx.at(L1, 1);
    let two = second_run(&fx).await;
    let ids = [one.run, two.run];
    let mut held = Vec::new();
    for id in ids {
        held.push(fx.ctx.run_locks.lock_for(id).lock_owned().await);
    }
    let (reply, ()) = tokio::join!(
        fx.send(vec![
            ask(one, "which way?"),
            set(two, WorkerState::Blocked, "why?"),
        ]),
        async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            // the relaunch that holds the locks claims both runs
            for id in ids {
                fx.to(id, RunState::Spawning, Cause::RelaunchReplace).await;
            }
            held.clear();
        }
    );
    assert_eq!(reply.acked.len(), 2);
    assert!(fx.stored(L1).await && fx.stored(L2).await);
    for id in ids {
        assert_eq!(fx.state_of(id).await, RunState::Spawning);
    }
    let alerts = fake_store::events(&fx.store).await;
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    // the launch is refused: the workers that stayed get what they said
    for id in ids {
        fx.to(id, RunState::Running, Cause::SpawnOk).await;
    }
    fx.sweep().await;
    for id in ids {
        assert_eq!(fx.state_of(id).await, RunState::Blocked);
    }
    assert!(!fx.stored(L1).await && !fx.stored(L2).await);
}

#[tokio::test]
async fn a_stored_review_is_applied_by_the_sweep_after_a_restart() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    fx.report("vm", at.clone(), REPORT).await;
    fx.send(vec![set(at, WorkerState::Review, "done")]).await;
    assert!(fx.stored(L3).await);
    spawn_reply(&fx, id).await;
    let fx = fx.restart().await;
    fx.sweep().await;
    assert_eq!(fx.state_of(id).await, RunState::Review);
    assert_eq!(fx.hooked(), 1);
    assert!(!fx.stored(L3).await);
}

#[tokio::test]
async fn a_stored_signal_that_failed_to_apply_is_healed_by_the_next_pass() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    fx.report("vm", at.clone(), REPORT).await;
    fx.send(vec![set(at, WorkerState::Review, "done")]).await;
    spawn_reply(&fx, id).await;
    fx.hook.1.store(true, Ordering::SeqCst);
    fx.sweep().await;
    assert!(fx.stored(L3).await, "a hook that did not finish is retried");
    fx.sweep().await;
    assert_eq!(fx.hooked(), 2);
    assert_eq!(fx.state_of(id).await, RunState::Review);
    assert!(!fx.stored(L3).await);
}

#[tokio::test]
async fn the_sweep_drops_values_of_closed_runs_and_of_launches_taken_over() {
    let fx = Fx::new().await;
    let closed = spawning_run(&fx).await;
    let taken = second_run(&fx).await;
    let (cid, tid) = (closed.run, taken.run);
    fx.to(tid, RunState::Spawning, Cause::RelaunchReplace).await;
    fx.send(vec![
        set(closed, WorkerState::Blocked, "old"),
        set(taken, WorkerState::Blocked, "old"),
    ])
    .await;
    assert!(fx.stored(L3).await && fx.stored(L2).await);
    fx.to(cid, RunState::Closed, Cause::Stop).await;
    fx.store
        .insert_launch(NewLaunch {
            id: "44444444-4444-4444-8444-444444444444".into(),
            run_id: tid,
            ..Default::default()
        })
        .await
        .unwrap();
    fx.to(tid, RunState::Running, Cause::SpawnOk).await;
    fx.sweep().await;
    assert!(!fx.stored(L3).await && !fx.stored(L2).await);
    assert_eq!(fx.state_of(tid).await, RunState::Running);
}

// --- one launch, every order of its signals: the last one said is the one that counts

const KEPT_L3: &str = "kept_signal:33333333-3333-4333-8333-333333333333";

impl Fx {
    /// Send `newer`, which finds the run still `spawning` when it looks for a stored signal and
    /// already back in `state` when it is applied: the spawn reply takes the lock in between.
    async fn send_across_the_reply(
        &self,
        run: i64,
        newer: SignalEnvelope,
        state: RunState,
    ) -> SignalReply {
        let first = self.ctx.run_locks.lock_for(run).lock_owned().await;
        let (reply, (), ()) = tokio::join!(
            self.send(vec![newer]),
            async {
                // after the 5 s wait for the reply: the send already queues for the lock
                tokio::time::sleep(Duration::from_secs(9)).await;
                let _held = self.ctx.run_locks.lock_for(run).lock_owned().await;
                self.back_to(run, state).await;
            },
            async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                drop(first);
            }
        );
        reply
    }

    /// The spawn reply: the run is live again, in review when it was before.
    async fn back_to(&self, run: i64, state: RunState) {
        spawn_reply(self, run).await;
        if state == RunState::Review {
            self.to(run, RunState::Review, Cause::Worker).await;
        }
    }
}

/// A spawning run with a report and one stored signal.
async fn with_stored(fx: &Fx, state: WorkerState) -> LaunchRef {
    let at = spawning_run(fx).await;
    fx.report("vm", at.clone(), REPORT).await;
    fx.send(vec![set(at.clone(), state, "old")]).await;
    assert!(fx.stored(L3).await);
    at
}

#[tokio::test(start_paused = true)]
async fn a_newer_signal_applied_live_replaces_the_stored_one() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Review).await;
    let id = at.run;
    let newer = set(at, WorkerState::Working, "newer");
    let reply = fx.send_across_the_reply(id, newer, RunState::Running).await;
    assert_eq!(reply.acked.len(), 1);
    assert!(!fx.stored(L3).await);
    fx.sweep().await;
    assert_eq!(fx.state_of(id).await, RunState::Running);
}

#[tokio::test(start_paused = true)]
async fn a_newer_signal_whose_hook_failed_leaves_no_older_one() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Blocked).await;
    let id = at.run;
    let newer = set(at, WorkerState::Review, "newer");
    fx.hook.1.store(true, Ordering::SeqCst);
    let reply = fx
        .send_across_the_reply(id, newer.clone(), RunState::Running)
        .await;
    assert!(reply.acked.is_empty(), "the host sends it again");
    assert!(!fx.stored(L3).await);
    assert_eq!(fx.send(vec![newer]).await.acked.len(), 1);
    assert_eq!(fx.hooked(), 2);
    assert_eq!(fx.state_of(id).await, RunState::Review);
}

#[tokio::test(start_paused = true)]
async fn a_refused_newer_signal_does_not_bring_the_older_one_back() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Blocked).await;
    let id = at.run;
    let dir = fx.store.get_run(id).await.unwrap().run_dir;
    // the report gate refuses the newer one
    fs::remove_file(PathBuf::from(dir).join("report.md")).unwrap();
    let newer = set(at, WorkerState::Review, "newer");
    let reply = fx.send_across_the_reply(id, newer, RunState::Running).await;
    assert_eq!(reply.acked.len(), 1);
    fx.sweep().await;
    assert_eq!(fx.state_of(id).await, RunState::Running);
    assert!(!fx.stored(L3).await);
}

/// Review -> blocked is legal only through the `working` the worker said in between.
#[tokio::test(start_paused = true)]
async fn a_live_signal_after_a_stored_working_is_not_refused() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Working).await;
    let id = at.run;
    let newer = set(at, WorkerState::Blocked, "newer");
    let reply = fx.send_across_the_reply(id, newer, RunState::Review).await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(fx.state_of(id).await, RunState::Blocked);
    assert!(!fx.stored(L3).await);
}

#[tokio::test(start_paused = true)]
async fn a_live_ask_after_a_stored_working_is_told_once() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Working).await;
    let id = at.run;
    let newer = ask(at, "which way?");
    let reply = fx.send_across_the_reply(id, newer, RunState::Review).await;
    assert_eq!(reply.acked.len(), 1);
    assert_eq!(fx.state_of(id).await, RunState::Blocked);
    let mut told = fake_store::all_events(&fx.store).await;
    told.retain(|e| matches!(e.kind.as_str(), "BLOCKED" | "NEEDS_OWNER"));
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0].kind, "BLOCKED");
}

#[tokio::test]
async fn an_ask_of_a_run_that_waits_for_no_launch_is_not_told() {
    for (state, why) in [
        (RunState::Failed, Cause::SpawnFailed),
        (RunState::Closing, Cause::Close),
    ] {
        let fx = Fx::new().await;
        let at = with_stored(&fx, WorkerState::Working).await;
        fx.to(at.run, RunState::Failed, Cause::SpawnFailed).await;
        if state != RunState::Failed {
            fx.to(at.run, state, why).await;
        }
        let reply = fx.send(vec![ask(at, "which way?")]).await;
        assert_eq!(reply.acked.len(), 1);
        let alerts = fake_store::events(&fx.store).await;
        assert!(alerts.is_empty(), "{state:?}: {alerts:?}");
    }
}

#[tokio::test]
async fn a_stored_signal_keeps_the_working_said_before_it() {
    for (last, want) in [
        (WorkerState::Blocked, RunState::Blocked),
        (WorkerState::Review, RunState::Review),
    ] {
        let fx = Fx::new().await;
        let at = with_stored(&fx, WorkerState::Working).await;
        let id = at.run;
        fx.send(vec![set(at, last, "last")]).await;
        fx.back_to(id, RunState::Review).await;
        fx.sweep().await;
        assert_eq!(fx.state_of(id).await, want);
        // both sets reached the flow: a second review is a new one
        assert_eq!(fx.hooked(), 2);
        assert!(!fx.stored(L3).await);
    }
}

#[tokio::test]
async fn a_replayed_batch_does_not_apply_a_superseded_signal() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    fx.report("vm", at.clone(), REPORT).await;
    let batch = vec![
        set(at.clone(), WorkerState::Review, "old"),
        set(at, WorkerState::Working, "newer"),
    ];
    fx.send(batch.clone()).await;
    spawn_reply(&fx, id).await;
    fx.sweep().await;
    assert_eq!(fx.send(batch).await.acked.len(), 2);
    assert_eq!(fx.state_of(id).await, RunState::Running);
    let events = fake_store::all_events(&fx.store).await;
    let reviewed = |e: &fleet_orchestrator::store::EventRow| {
        e.run_id == Some(id)
            && e.payload
                .as_ref()
                .is_some_and(|p| p["to"].as_str() == Some("review"))
    };
    assert!(!events.iter().any(reviewed), "{events:?}");
}

#[tokio::test]
async fn an_unreadable_stored_signal_is_dropped() {
    let fx = Fx::new().await;
    let at = spawning_run(&fx).await;
    let id = at.run;
    fx.store.meta_set(KEPT_L3, "{not json").await.unwrap();
    spawn_reply(&fx, id).await;
    let reply = fx.send(vec![set(at, WorkerState::Blocked, "why?")]).await;
    assert_eq!(reply.acked.len(), 1);
    assert!(!fx.stored(L3).await);
    assert_eq!(fx.state_of(id).await, RunState::Blocked);
}

#[tokio::test]
async fn one_broken_launch_does_not_end_the_sweep() {
    let fx = Fx::new().await;
    let at = with_stored(&fx, WorkerState::Blocked).await;
    let id = at.run;
    spawn_reply(&fx, id).await;
    // sorts before the good one, and its run cannot be read
    let key = format!("kept_signal:{L1}");
    fx.store.meta_set(&key, "{}").await.unwrap();
    let raw = fx.store.raw_connection().unwrap();
    let sql = format!("UPDATE launches SET run_id='x' WHERE id='{L1}'");
    raw.execute(&sql, ()).await.unwrap();
    assert!(fx.store.launch_run(L1).await.is_err());
    fx.sweep().await;
    assert_eq!(fx.state_of(id).await, RunState::Blocked);
}
