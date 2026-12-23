//! The hub applies worker host signals and reports to its store.

mod fake_store;

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, ExecLevel};
use fleet_orchestrator::link::apply::{Fence, REPORT_MAX, apply_batch, apply_report, fence};
use fleet_orchestrator::link::wire::{
    GitFacts, LaunchRef, ReportParams, Signal, SignalBody, SignalEnvelope, SignalReply, Spawned,
};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::protocol::{self, SetParams};
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::spool::{SetHook, SpoolOp};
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
struct Hook(AtomicUsize);

#[async_trait]
impl SetHook for Hook {
    async fn after_set(&self, _p: &SetParams, _was: RunState) -> bool {
        self.0.fetch_add(1, Ordering::SeqCst);
        // slow like the review flow: a second copy of the batch arrives meanwhile
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        true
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
    fx.store.fail_next_latest_launch();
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
    fx.store.fail_next_latest_launch();
    let e = apply_report(&fx.ctx, "vm", p(&fx)).await.unwrap_err();
    assert_eq!(e.to_string(), "report not stored");
}
