mod fake_store;
mod opencode_db;
mod opencode_fx;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use fleet_orchestrator::rex::{
    BlockInfo, OpenWindow, ProcState, ProgramStatus, Result as RexResult, ResumeRecord, RexError,
    RexEvent, SessionInfo, Terminal, WindowRef,
};
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::Clock;
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::opencode;
use fleet_orchestrator::ops::{self};
use fleet_orchestrator::protocol::{SetParams, SpawnOverrides};
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::{ReviewFilter, SpoolOp, Store};
use uuid::Uuid;

use opencode_fx::{Fx, host_fake, split_window};

/// opencode 2.3+ has no `--agent` or `--model` on the TUI: both travel in the config content.
#[tokio::test]
async fn launch_carries_persona_and_model_with_effort_in_config_content() {
    let fx = Fx::new().await;
    let mut params = fx.params(None);
    params.persona = Some("reviewer".into());
    params.effort = Some("high".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }

    let win = fs::read_to_string(fx.rex().join("win.w1")).unwrap();
    let (env, rest) = split_window(&win);
    assert!(
        !rest.contains("--agent ") && !rest.contains("--model "),
        "{rest}"
    );
    let content = env
        .iter()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| serde_json::from_str::<serde_json::Value>(v).unwrap())
        .unwrap();
    assert_eq!(
        content,
        serde_json::json!({
            "lsp": false,
            "formatter": false,
            "model": "fake/model-a#high",
            "default_agent": "reviewer",
            // the persona file may name its own model; the run's model must win
            "agents": {"reviewer": {"model": "fake/model-a#high"}},
        })
    );
}

/// A resumed opencode session keeps its stored model and persona, so an override needs a new one.
#[tokio::test]
async fn relaunch_with_an_override_starts_a_new_session() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let mut session = run.oc_session.clone().unwrap();
    // each step: the override, the values the launch must then carry, a new session or not
    let steps = [
        (None, None, None, ("coder", "fake/model-a"), false),
        (
            Some("fake/model-b"),
            None,
            None,
            ("coder", "fake/model-b"),
            true,
        ),
        (None, Some("low"), None, ("coder", "fake/model-b#low"), true),
        (
            None,
            None,
            Some("reviewer"),
            ("reviewer", "fake/model-b#low"),
            true,
        ),
        (None, None, None, ("reviewer", "fake/model-b#low"), false),
    ];
    for (i, (model, effort, persona, want, new)) in steps.into_iter().enumerate() {
        let o = SpawnOverrides {
            model: model.map(str::to_owned),
            effort: effort.map(str::to_owned),
            persona: persona.map(str::to_owned),
            ..Default::default()
        };
        ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
            .await
            .unwrap();
        let r = fx.store.get_run(run.id).await.unwrap();
        let now = r.oc_session.clone().unwrap();
        assert_eq!(now != session, new, "step {i}: {session} -> {now}");

        let win = fs::read_to_string(fx.rex().join(format!("win.w{}", i + 2))).unwrap();
        let (env, rest) = split_window(&win);
        assert!(rest.contains(&format!("--session {now} ")), "{rest}");
        let content = env
            .iter()
            .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
            .map(|(_, v)| serde_json::from_str::<serde_json::Value>(v).unwrap())
            .unwrap();
        assert_eq!(content["default_agent"], want.0, "step {i}");
        assert_eq!(content["model"], want.1, "step {i}");
        assert!(rest.contains("Continue ticket T-1"), "{rest}");
        let brief = fx.run_dir().join("brief.md").display().to_string();
        let report = fx.run_dir().join("report.md").display().to_string();
        assert_eq!(
            rest.contains("new conversation") && rest.contains(&brief),
            new,
            "step {i}: {rest}"
        );
        assert!(!new || rest.contains(&report), "{rest}");
        // the store records what the launch really used
        assert_eq!(r.persona.as_deref().unwrap_or("coder"), want.0);
        let effort = r.effort.as_deref().map(|e| format!("#{e}"));
        assert_eq!(
            format!(
                "{}{}",
                r.model.unwrap_or("fake/model-a".into()),
                effort.unwrap_or_default()
            ),
            want.1
        );
        session = now;
    }
}

#[tokio::test]
async fn interrupted_execution_gets_no_continue() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    let mut p = fx.idle(&run, &l.id);
    p.kind = Some("interrupted".into());
    opencode::driver::on_idle(&fx.ctx, &p).await;
    assert!(!fx.sent().contains("Continue ticket"), "{}", fx.sent());
    let l2 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l2.round, l.round, "an interrupt does not use a round");
}

/// True when `fut` is still pending after a grace period. The futures do real async work
/// (store, fake rex) before they reach the lock, so a single poll proves nothing; a slow machine
/// only makes this check weaker, never flaky.
async fn pending_after_grace<F: std::future::Future + Unpin>(fut: &mut F) -> bool {
    tokio::time::timeout(Duration::from_millis(400), fut)
        .await
        .is_err()
}

#[tokio::test]
async fn idle_waits_for_the_run_lock() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    let held = fx.ctx.run_locks.lock_for(run.id);
    let guard = held.lock().await;
    let p = fx.idle(&run, &l.id);
    let mut idle = Box::pin(opencode::driver::on_idle(&fx.ctx, &p));
    assert!(
        pending_after_grace(&mut idle).await,
        "on_idle ran while the run lock was held"
    );
    assert!(!fx.sent().contains("Continue ticket"));
    drop(guard);
    idle.await;
    assert!(fx.sent().contains("Continue ticket T-1"), "{}", fx.sent());
}

#[tokio::test]
async fn say_and_idle_are_serialized() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    let held = fx.ctx.run_locks.lock_for(run.id);
    let guard = held.lock().await;
    let p = fx.idle(&run, &l.id);
    let mut idle = Box::pin(opencode::driver::on_idle(&fx.ctx, &p));
    let say_run = fx.r();
    let mut say = Box::pin(ops::say(&fx.ctx, &say_run, "rebase now"));
    assert!(pending_after_grace(&mut idle).await);
    assert!(
        pending_after_grace(&mut say).await,
        "say pasted while the run lock was held"
    );
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    drop(guard);
    let (_, out) = tokio::join!(idle, say);
    out.unwrap();
    // each paste is followed by its own enter: the two never interleave
    let sent = fx.sent();
    assert!(
        sent.contains("rebase now") && sent.contains("Continue ticket T-1"),
        "{sent}"
    );
}

#[tokio::test]
async fn idle_after_terminal_status_types_nothing() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "review\nready\n").unwrap();
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert!(!fx.sent().contains("Continue ticket"), "{}", fx.sent());
}

#[tokio::test]
async fn say_races_set_review_never_reverts() {
    // one fixture, one run per interleaving; 35 covers every pair of the two yield counts
    let fx = Arc::new(Fx::new().await);
    for i in 0..35 {
        let ticket = format!("T-{}", 100 + i);
        fs::write(
            fx.project.root.join(format!(".fleet/tickets/{ticket}.md")),
            format!("---\nid: {ticket}\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n"),
        )
        .unwrap();
        let mut params = fx.params(None);
        params.ticket = ticket.clone();
        let run = fleet_orchestrator::spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
            .await
            .unwrap();
        if let Some(t) = fleet_orchestrator::spawn::start(&fx.ctx, run.id)
            .await
            .unwrap()
        {
            t.await.unwrap();
        }
        let run_dir = std::path::PathBuf::from(&run.run_dir);
        let r = fleet_orchestrator::protocol::RunRef { ticket, ..fx.r() };
        fx.store
            .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
            .await
            .unwrap();
        fx.store
            .set_program_status(run.id, Some("idle"), None, None)
            .await
            .unwrap();
        fs::write(run_dir.join("status"), "blocked\nq\n").unwrap();
        fs::write(
            run_dir.join("report.md"),
            "# Report\n\nChecked with `cargo test`.\n",
        )
        .unwrap();
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        let set = SpoolOp::Set(SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: l.id.clone(),
            state: WorkerState::Review,
            note: Some("ready".into()),
            verdict: None,
            entry: Uuid::new_v4().to_string(),
        });
        let f1 = fx.clone();
        let say = tokio::spawn(async move {
            for _ in 0..(i % 5) {
                tokio::task::yield_now().await;
            }
            ops::say(&f1.ctx, &r, "use b").await.unwrap()
        });
        let f2 = fx.clone();
        let status = run_dir.join("status");
        let setter = tokio::spawn(async move {
            // the worker answers as soon as it sees the status word flip, like the real one
            for _ in 0..100_000 {
                if fs::read_to_string(&status).is_ok_and(|t| t.starts_with("working")) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            for _ in 0..(i % 7) {
                tokio::task::yield_now().await;
            }
            let gate: &dyn fleet_orchestrator::spool::ApplyGate = &f2.ctx;
            let res = fleet_orchestrator::spool::apply_op_gated(
                &*f2.store,
                &Uuid::new_v4().to_string(),
                set,
                None,
                None,
                Some(gate),
            )
            .await
            .unwrap();
            assert!(
                matches!(res, fleet_orchestrator::store::ApplyResult::Applied),
                "set review not applied: {res:?}"
            );
        });
        say.await.unwrap();
        setter.await.unwrap();
        assert_eq!(fx.state(&run).await, RunState::Review, "interleaving {i}");
    }
}

#[tokio::test]
async fn plugin_absent_falls_back_and_files_item() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let live = Liveness::with_ps_bin(host_fake("ps"));
    let locks = HashSet::new();
    let items = |fx: &Fx| {
        let s = fx.store.clone();
        let id = run.id;
        async move {
            s.list_review_items(ReviewFilter {
                run_id: Some(id),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|i| {
                i.title.contains("plugin sent no event") || i.note.contains("plugin sent no event")
            })
            .count()
        }
    };
    for _ in 0..5 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    assert_eq!(items(&fx).await, 0, "before plugin_wait");
    fx.clock.advance(Duration::from_secs(61));
    live.pass(&fx.ctx, &locks).await.unwrap();
    for _ in 0..3 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    assert_eq!(items(&fx).await, 1, "exactly one item");
    // the owner resolves it: later passes must not file it again
    let all = fx
        .store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            ..Default::default()
        })
        .await
        .unwrap();
    let item = all.iter().find(|i| i.reason == "opencode_plugin").unwrap();
    fx.store
        .update_review_item(
            item.id,
            fleet_orchestrator::store::ReviewUpdate {
                state: Some(fleet_orchestrator::store::ReviewState::Reviewed),
                note: None,
                review_note: None,
            },
        )
        .await
        .unwrap();
    for _ in 0..3 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    let pending = fx
        .store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            states: vec![fleet_orchestrator::store::ReviewState::Pending],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        pending.iter().all(|i| i.reason != "opencode_plugin"),
        "re-filed after resolve: {pending:?}"
    );
    let _ = fx.clock.now();
}

/// The fake Rex with `paste` made to fail on demand.
struct FailPaste {
    inner: Arc<dyn Terminal>,
    fail: Arc<AtomicBool>,
    /// A file that gets a note appended while the paste is in flight.
    append: Option<std::path::PathBuf>,
}

#[async_trait]
impl Terminal for FailPaste {
    async fn sessions(&self) -> RexResult<Vec<SessionInfo>> {
        self.inner.sessions().await
    }
    async fn whoami(&self) -> RexResult<String> {
        self.inner.whoami().await
    }
    async fn open_window(&self, w: OpenWindow) -> RexResult<WindowRef> {
        self.inner.open_window(w).await
    }
    async fn set_label(&self, s: &str, w: &str, l: &str) -> RexResult<()> {
        self.inner.set_label(s, w, l).await
    }
    async fn close_window(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.close_window(s, w).await
    }
    async fn focus(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.focus(s, w).await
    }
    async fn list_blocks(&self, s: Option<&str>) -> RexResult<Vec<BlockInfo>> {
        self.inner.list_blocks(s).await
    }
    async fn process(&self, s: &str, b: &str) -> RexResult<ProcState> {
        self.inner.process(s, b).await
    }
    async fn resume_records(&self, s: &str, b: &str) -> RexResult<Vec<ResumeRecord>> {
        self.inner.resume_records(s, b).await
    }
    async fn program_status(&self, s: &str, b: &str) -> RexResult<Vec<ProgramStatus>> {
        self.inner.program_status(s, b).await
    }
    async fn capture(&self, s: &str, b: &str, n: u32) -> RexResult<String> {
        self.inner.capture(s, b, n).await
    }
    async fn paste(&self, s: &str, b: &str, t: &str) -> RexResult<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(RexError::Call {
                method: "block.paste".into(),
                msg: "injected".into(),
            });
        }
        if let Some(f) = &self.append {
            use std::io::Write;
            let mut h = fs::OpenOptions::new().append(true).open(f).unwrap();
            h.write_all(b"late note\n").unwrap();
        }
        self.inner.paste(s, b, t).await
    }
    async fn key(&self, s: &str, b: &str, k: &str) -> RexResult<()> {
        self.inner.key(s, b, k).await
    }
    async fn events(&self) -> RexResult<tokio::sync::mpsc::Receiver<RexEvent>> {
        self.inner.events().await
    }
}

#[tokio::test]
async fn failed_paste_keeps_inbox_and_round_then_retries() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let dir = fx.run_dir();
    fs::write(dir.join("status"), "working\n").unwrap();
    fs::write(dir.join("inbox.md"), "rebase on main\n").unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    fx.ctx.term = Arc::new(FailPaste {
        inner: fx.ctx.term.clone(),
        fail: fail.clone(),
        append: None,
    });
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert_eq!(
        fs::read_to_string(dir.join("inbox.md")).unwrap(),
        "rebase on main\n"
    );
    assert!(!dir.join("inbox.delivered.md").exists());
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l1.round, l.round, "a failed paste spends no round");
    fail.store(false, Ordering::SeqCst);
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert!(fx.sent().contains("rebase on main"), "{}", fx.sent());
    assert_eq!(fs::read_to_string(dir.join("inbox.md")).unwrap(), "");
    assert_eq!(
        fs::read_to_string(dir.join("inbox.delivered.md")).unwrap(),
        "rebase on main\n"
    );
    let l2 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l2.round, l.round + 1);
}

#[tokio::test]
async fn note_appended_during_paste_survives_for_next_idle() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let dir = fx.run_dir();
    fs::write(dir.join("status"), "working\n").unwrap();
    fs::write(dir.join("inbox.md"), "first note\n").unwrap();
    fx.ctx.term = Arc::new(FailPaste {
        inner: fx.ctx.term.clone(),
        fail: Arc::new(AtomicBool::new(false)),
        append: Some(dir.join("inbox.md")),
    });
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert_eq!(
        fs::read_to_string(dir.join("inbox.md")).unwrap(),
        "late note\n"
    );
    assert_eq!(
        fs::read_to_string(dir.join("inbox.delivered.md")).unwrap(),
        "first note\n"
    );
}

#[tokio::test]
async fn persona_rendered_into_run_config() {
    let fx = Fx::new().await;
    fx.spawn(Some(1)).await;
    let text = fs::read_to_string(fx.run_dir().join("config/opencode/agent/coder.md")).unwrap();
    assert!(text.contains("mode: primary"), "{text}");
    assert_eq!(fleet_orchestrator::persona::hash_ok(&text), Some(true));
}

async fn auth_fx() -> Fx {
    Fx::with("opencode", |cfg| {
        cfg.accounts.insert(
            "oc".into(),
            fleet_orchestrator::config::AccountCfg {
                runtime: "opencode".into(),
                integration: Some("anthropic".into()),
                credential: Some("work".into()),
                ..Default::default()
            },
        );
    })
    .await
}

#[tokio::test]
async fn auth_switch_runs_in_isolated_env() {
    let fx = auth_fx().await;
    let run = fx.spawn(None).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    // the fake logs two dirs above XDG_DATA_HOME (`<run_dir>/data`)
    let ticket_dir = fx.run_dir().parent().unwrap().to_path_buf();
    let log = fs::read_to_string(ticket_dir.join("host.log")).unwrap();
    assert!(
        log.contains("opencode auth switch --standalone anthropic work "),
        "{log}"
    );
    let data = format!("XDG_DATA_HOME={}", fx.run_dir().join("data").display());
    assert!(log.contains(&data), "{log}");
    let env = fs::read_to_string(ticket_dir.join("auth-env.log")).unwrap();
    for line in env.lines().filter(|l| l.starts_with("HOME=")) {
        assert!(line.contains(&*fx.dir.path().to_string_lossy()), "{line}");
    }
}

#[tokio::test]
async fn auth_switch_failure_fails_launch() {
    let fx = auth_fx().await;
    let params = fx.params(None);
    let run = fleet_orchestrator::spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    // the cleared env has no room for FAKE_OC_AUTH_EXIT: the fake also reads it from a file
    fs::write(fx.run_dir().join("fake-auth-exit"), "3").unwrap();
    fleet_orchestrator::spawn::start(&fx.ctx, run.id)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(
        status.contains("opencode auth switch anthropic work failed: fake auth switch failed"),
        "{status}"
    );
    assert_eq!(fx.windows(), 0);
}
