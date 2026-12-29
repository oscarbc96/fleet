mod fake_store;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, ExecLevel, Templates};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::rpc::client::{Client, ClientError};
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::NewLaunch;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunRow, Store};
use tempfile::TempDir;

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    notifier: Arc<RecordingNotifier>,
    project: Project,
    cfg: Config,
    /// What `cfg_for` answers; tests edit it to model a config change after spawn.
    live_cfg: Arc<std::sync::Mutex<Config>>,
}

impl Fx {
    async fn new() -> Fx {
        Fx::with(|_| {}).await
    }

    async fn with(edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let state = t.join("state");
        let root = t.join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        // an inherited FLEET_BIN is only kept when it exists
        fs::create_dir_all(t.join("bin")).unwrap();
        fs::write(t.join("bin/fleet"), "").unwrap();
        let state_s = state.display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let notifier = Arc::new(RecordingNotifier::default());
        let live_cfg = Arc::new(std::sync::Mutex::new(cfg.clone()));
        let cfg2 = live_cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: notifier.clone(),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.lock().unwrap().clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
            trust_poll: std::time::Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        Fx {
            dir,
            ctx,
            store,
            notifier,
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
            live_cfg,
        }
    }

    fn rex(&self) -> PathBuf {
        self.dir.path().join("rex")
    }

    fn params(&self, ticket: &str) -> SpawnParams {
        SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
            project_root: self.project.root.display().to_string(),
            ticket: ticket.into(),
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            exec: None,
            brief_path: None,
            goal: None,
            worktree: None,
            cwd: None,
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        }
    }

    async fn prepare(&self, p: &SpawnParams) -> fleet_orchestrator::Result<RunRow> {
        spawn::prepare_run(&self.ctx, &self.project, &self.cfg, p).await
    }

    async fn spawn(&self, ticket: &str) -> RunRow {
        let run = self.prepare(&self.params(ticket)).await.unwrap();
        self.start(run).await
    }

    /// Queued while Rex answers, started once it has gone.
    async fn spawn_with_rex_down(&self, ticket: &str) -> RunRow {
        let run = self.prepare(&self.params(ticket)).await.unwrap();
        fs::write(self.rex().join("down"), "").unwrap();
        self.start(run).await
    }

    async fn start(&self, run: RunRow) -> RunRow {
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        self.ctx.store.get_run(run.id).await.unwrap()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.rex().join("calls.log")).unwrap_or_default()
    }

    fn windows(&self) -> usize {
        self.calls()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }
}

fn run_dir(fx: &Fx) -> PathBuf {
    fx.dir.path().join("state/runs/demo/T-1/work-1")
}

#[tokio::test]
async fn spawn_opens_one_tab() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(fx.windows(), 1);
    let calls = fx.calls();
    let rd = run_dir(&fx);
    let meta: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("meta.json")).unwrap()).unwrap();
    let launch = meta["launch_id"].as_str().unwrap();
    for want in [
        "--focus=false".to_string(),
        format!("--env FLEET_RUN={}", rd.display()),
        "--env FLEET_TICKET=T-1".to_string(),
        format!("--env FLEET_LAUNCH={launch}"),
        "--env FLEET_EXEC=local".to_string(),
        format!(
            "--env FLEET_BIN={}",
            fx.dir.path().join("bin/fleet").display()
        ),
        format!("--settings {}/settings.json", rd.display()),
        format!("--session-id {launch}"),
        "--agent coder".to_string(),
        "-n demo-T-1".to_string(),
        format!(
            "/goal Ticket T-1 is finished as the brief {}/brief.md defines",
            rd.display()
        ),
    ] {
        assert!(calls.contains(&want), "missing {want:?} in {calls}");
    }
    assert!(!calls.contains("Manager messages"));
    assert_eq!(
        fs::read_to_string(fx.rex().join("labels/w1")).unwrap(),
        "T-1 running Fix the thing"
    );
    assert_eq!(
        fake_store::launches(&fx.store).await[0].block_id.as_deref(),
        Some("b1")
    );
    assert!(
        fs::read_to_string(rd.join("status"))
            .unwrap()
            .starts_with("working\nspawned ")
    );
    assert_eq!(
        fs::read_to_string(rd.join("brief.md")).unwrap(),
        "# Fix the thing\n\nDo it.\n"
    );
    assert!(rd.join("guard.json").exists() && rd.join("settings.json").exists());
    let s: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("settings.json")).unwrap()).unwrap();
    // a grey suggestion in the input box reads as typed text to `say`
    assert_eq!(s["env"]["CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION"], "false");
    assert_eq!(fs::read_to_string(rd.join("inbox.md")).unwrap(), "");
}

#[tokio::test]
async fn brief_from_file() {
    let fx = Fx::new().await;
    let b = fx.dir.path().join("b.md");
    fs::write(&b, "# custom\nbrief\n").unwrap();
    let mut p = fx.params("T-1");
    p.brief_path = Some(b.display().to_string());
    fx.prepare(&p).await.unwrap();
    assert_eq!(
        fs::read_to_string(run_dir(&fx).join("brief.md")).unwrap(),
        "# custom\nbrief\n"
    );
}

#[tokio::test]
async fn no_brief_errors() {
    let fx = Fx::new().await;
    let e = fx.prepare(&fx.params("T-9")).await.unwrap_err().to_string();
    assert_eq!(
        e,
        "no brief: pass --brief FILE or add .fleet/tickets/<ID>.md"
    );
    assert_eq!(fx.windows(), 0);
}

#[tokio::test]
async fn spawn_twice_refused() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    let e = fx.prepare(&fx.params("T-1")).await.unwrap_err().to_string();
    assert_eq!(e, "T-1 already has an open run");
    assert_eq!(fx.windows(), 1);
}

#[tokio::test]
async fn spawn_stores_the_manager() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.manager = Some("alpha".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.manager.as_deref(), Some("alpha"));
    let stored = fx.ctx.store.get_run(run.id).await.unwrap();
    assert_eq!(stored.manager.as_deref(), Some("alpha"));
    assert_eq!(fx.windows(), 0);
    let run = fx.start(run).await;
    if let Some(t) = spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let run = fx.ctx.store.get_run(run.id).await.unwrap();
    assert_eq!(run.manager.as_deref(), Some("alpha"));
}

#[tokio::test]
async fn run_created_belongs_to_the_named_manager() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.manager = Some("alpha".into());
    let run = fx.prepare(&p).await.unwrap();
    let created: Vec<_> = fake_store::all_events(&fx.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "run_created")
        .map(|e| (e.run_id, e.manager))
        .collect();
    assert_eq!(created, [(Some(run.id), Some("alpha".into()))]);
    let lanes = fx.ctx.store.list_consumers().await.unwrap();
    assert!(
        lanes.contains(&"manager:demo/alpha".to_string()),
        "{lanes:?}"
    );
}

#[tokio::test]
async fn failing_manager_write_leaves_no_queued_run() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.manager = Some("alpha".into());
    fx.store.fail_next_manager_write();
    let e = fx.prepare(&p).await.unwrap_err().to_string();
    assert!(e.contains("injected fault"), "{e}");
    let runs = fx.ctx.store.list_runs(Default::default()).await.unwrap();
    assert!(runs.is_empty(), "{runs:?}");
}

#[tokio::test]
async fn second_manager_is_refused_naming_the_first() {
    for (first, second, want) in [
        (
            Some("alpha"),
            Some("beta"),
            "T-1 already has an open run (manager alpha)",
        ),
        (
            None,
            Some("beta"),
            "T-1 already has an open run (the default manager)",
        ),
        (
            Some("alpha"),
            None,
            "T-1 already has an open run (manager alpha)",
        ),
        (
            Some("alpha"),
            Some("alpha"),
            "T-1 already has an open run (manager alpha)",
        ),
        (None, Some("default"), "T-1 already has an open run"),
        (None, None, "T-1 already has an open run"),
    ] {
        let fx = Fx::new().await;
        let mut p = fx.params("T-1");
        p.manager = first.map(Into::into);
        fx.prepare(&p).await.unwrap();
        p.manager = second.map(Into::into);
        let e = fx.prepare(&p).await.unwrap_err().to_string();
        assert_eq!(e, want, "{first:?} then {second:?}");
    }
}

#[tokio::test]
async fn racing_spawns_name_the_winner() {
    let fx = Fx::new().await;
    let mut alpha = fx.params("T-1");
    alpha.manager = Some("alpha".into());
    let mut beta = fx.params("T-1");
    beta.manager = Some("beta".into());
    let (a, b) = tokio::join!(fx.prepare(&alpha), fx.prepare(&beta));
    let (winner, lost) = match (a, b) {
        (Ok(run), Err(e)) | (Err(e), Ok(run)) => (run, e.to_string()),
        other => panic!("one of the two must win: {other:?}"),
    };
    let name = winner.manager.unwrap();
    assert_eq!(
        lost,
        format!("T-1 already has an open run (manager {name})")
    );
}

#[test]
fn daemon_refuses_a_bad_name() {
    let env = support::TestEnv::new();
    let fx_root = env.temp.path().join("demo");
    fs::create_dir_all(fx_root.join(".fleet/tickets")).unwrap();
    let git = std::process::Command::new("git")
        .args(["init", "-q", "-b", "main"])
        .current_dir(&fx_root)
        .status()
        .unwrap();
    assert!(git.success());
    let brief = env.temp.path().join("brief.md");
    fs::write(&brief, "do it\n").unwrap();
    let _d = env.start_fleetd();
    let mut c = Client::connect(&env.paths()).unwrap();
    let p = serde_json::json!({
        "project_root": fx_root,
        "ticket": "T-1",
        "brief_path": brief,
        "manager": "A/b",
    });
    let e = c.call::<_, serde_json::Value>("spawn", &p).unwrap_err();
    assert!(
        matches!(e, ClientError::Rpc(ref r) if r.message.starts_with("invalid manager name \"A/b\"")),
        "{e:?}"
    );
    let runs: Vec<serde_json::Value> = c.call("ls", &serde_json::json!({})).unwrap();
    assert!(runs.is_empty(), "{runs:?}");
}

#[tokio::test]
async fn force_is_not_double_start() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    let mut p = fx.params("T-1");
    p.force = true;
    let e = fx.prepare(&p).await.unwrap_err().to_string();
    assert_eq!(e, "T-1 already has an open run");
    assert_eq!(fx.windows(), 1);
}

#[tokio::test]
async fn window_error_fails_run() {
    let fx = Fx::new().await;
    let run = fx.spawn_with_rex_down("T-1").await;
    assert_eq!(run.state, RunState::Failed);
    let ev = fake_store::events(&fx.store).await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].kind, "NEEDS_OWNER");
    assert!(
        ev[0].payload.as_ref().unwrap()["detail"]
            .as_str()
            .unwrap()
            .starts_with("spawn_failed:")
    );
    let n = fx.notifier.0.lock().unwrap().clone();
    assert_eq!(n.len(), 1);
    assert!(n[0].contains("T-1"), "{n:?}");
    assert!(
        fake_store::note(&fx.store, run.id)
            .await
            .unwrap()
            .contains("spawn failed")
    );
}

#[tokio::test]
async fn queued_when_no_slot() {
    // The slot decision belongs to the queue pass (Task 10); prepare_run alone never opens a tab.
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(fx.windows(), 0);
}

#[tokio::test]
async fn closed_while_queued_never_opens() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    fx.ctx
        .store
        .transition(run.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Closed
    );
    assert_eq!(fx.windows(), 0);
    assert!(fake_store::launches(&fx.store).await.is_empty());
}

#[tokio::test]
async fn closed_while_claimed_never_opens() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert!(fx.ctx.store.claim_queued(run.id).await.unwrap());
    fx.ctx
        .store
        .transition(run.id, RunState::Closed, Cause::Stop, None)
        .await
        .unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.windows(), 0);
}

#[tokio::test]
async fn inbox_moved_on_spawn() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    let rd = PathBuf::from(&run.run_dir);
    fs::write(rd.join("inbox.md"), "\n## manager\nuse sqlite\n").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fs::read_to_string(rd.join("inbox.now.md")).unwrap(),
        "\n## manager\nuse sqlite\n"
    );
    assert_eq!(
        fs::read_to_string(rd.join("inbox.delivered.md")).unwrap(),
        "\n## manager\nuse sqlite\n"
    );
    assert_eq!(fs::read_to_string(rd.join("inbox.md")).unwrap(), "");
    assert!(fx.calls().contains(&format!(
        "Manager messages are waiting in {}/inbox.now.md: read it after the brief.",
        rd.display()
    )));
}

#[tokio::test]
async fn exec_light_sets_guard() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.exec = Some("light".into());
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(run.exec, ExecLevel::Light);
    let g: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_dir(&fx).join("guard.json")).unwrap())
            .unwrap();
    assert_eq!(g["exec"], "light");
    assert!(
        g["block"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b == "cargo test")
    );
    assert!(fx.calls().contains("--env FLEET_EXEC=light"));
}

#[tokio::test]
async fn exec_cannot_loosen() {
    let fx = Fx::with(|c| c.exec = "ci".parse().unwrap()).await;
    let mut p = fx.params("T-1");
    p.exec = Some("local".into());
    assert!(fx.prepare(&p).await.is_err());
    assert_eq!(fx.windows(), 0);
}

#[tokio::test]
async fn trust_prompt_accepted() {
    let fx = Fx::new().await;
    fs::write(
        fx.rex().join("screen.b1"),
        "Do you trust this folder?\n\u{276f} 1. Yes, I trust this folder\n  2. No\n",
    )
    .unwrap();
    fx.spawn("T-1").await;
    let sent = fs::read_to_string(fx.rex().join("sent.log")).unwrap();
    assert!(
        sent.lines()
            .any(|l| l.contains("send-key") && l.contains("enter")),
        "{sent}"
    );
}

#[tokio::test]
async fn no_trust_prompt_sends_nothing() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    assert!(!fx.rex().join("sent.log").exists());
}

#[tokio::test]
async fn relaunch_goal_and_template_override() {
    let dir = TempDir::new().unwrap();
    let rd = dir.path();
    let tpl = Templates::default();
    let g = spawn::goal_text(&tpl, "T-1", rd, false, None);
    assert!(g.ends_with("then read the brief."), "{g}");
    fs::write(rd.join("inbox.now.md"), "hi\n").unwrap();
    let r = spawn::goal_text(&tpl, "T-1", rd, true, None);
    assert!(r.ends_with(&format!(
        " This is a relaunch: read {0}/report.md (if any), {0}/inbox.now.md (new manager messages) and git status first, then continue.",
        rd.display()
    )));
    let mut m = std::collections::BTreeMap::new();
    m.insert(
        "goal".to_string(),
        "do {ticket} in {run_dir}{extra}".to_string(),
    );
    assert_eq!(
        spawn::goal_text(&Templates(m), "T-2", rd, false, None),
        format!(
            "do T-2 in {0} Manager messages are waiting in {0}/inbox.now.md: read it after the brief.",
            rd.display()
        )
    );
}

#[tokio::test]
async fn trust_cursor_not_on_yes_presses_down_never_enter() {
    let fx = Fx::new().await;
    fs::write(
        fx.rex().join("screen.b1"),
        "Do you trust this folder?\n  1. Yes, I trust this folder\n\u{276f} 2. No, exit\n",
    )
    .unwrap();
    fx.spawn("T-1").await;
    let sent = fs::read_to_string(fx.rex().join("sent.log")).unwrap();
    assert!(!sent.contains("enter"), "{sent}");
    assert!(sent.contains("down"), "{sent}");
}

#[tokio::test]
async fn trust_repository_prompt_moves_down_then_accepts() {
    let fx = Fx::new().await;
    let on_no = include_str!("fixtures/screens/claude-trust-repository.txt");
    let on_yes = on_no
        .replace("\u{276f} No, exit", "  No, exit")
        .replace("  Yes, I trust", "\u{276f} Yes, I trust");
    assert_ne!(on_no, on_yes);
    fs::write(fx.rex().join("screen.b1"), on_no).unwrap();
    fs::write(fx.rex().join("down.b1"), on_yes).unwrap();
    fx.spawn("T-1").await;
    let sent = fs::read_to_string(fx.rex().join("sent.log")).unwrap();
    let keys: Vec<&str> = sent.lines().filter_map(|l| l.rsplit(' ').next()).collect();
    assert_eq!(keys.get(..2), Some(&["down", "enter"][..]), "{sent}");
    assert!(keys[1..].iter().all(|k| *k == "enter"), "{sent}");
}

#[tokio::test]
async fn goal_override_keeps_prefix_and_sentences() {
    let dir = TempDir::new().unwrap();
    let rd = dir.path();
    let g = spawn::goal_text(
        &Templates::default(),
        "T-1",
        rd,
        false,
        Some("the tests pass."),
    );
    assert_eq!(
        g,
        "/goal the tests pass. Start by loading the fleet-worker skill, then read the brief."
    );
}

#[tokio::test]
async fn goal_override_reaches_the_worker() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.goal = Some("X is done".into());
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert!(
        fx.calls().contains(
            "/goal X is done. Start by loading the fleet-worker skill, then read the brief."
        ),
        "{}",
        fx.calls()
    );
}

#[tokio::test]
async fn failure_after_claim_fails_run_and_raises_needs_owner() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    // a worktree that cannot be built: the project root is not a git repo
    p.worktree = Some(fleet_orchestrator::protocol::WorktreeReq {
        branch: "feat/x".into(),
        base: None,
    });
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let got = fx.ctx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.state, RunState::Failed);
    assert_eq!(fx.windows(), 0);
    let ev = fake_store::events(&fx.store).await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].kind, "NEEDS_OWNER");
    assert!(
        ev[0].payload.as_ref().unwrap()["detail"]
            .as_str()
            .unwrap()
            .starts_with("spawn_failed:")
    );
    assert_eq!(fx.notifier.0.lock().unwrap().len(), 1);
    assert!(
        fs::read_to_string(run_dir(&fx).join("status"))
            .unwrap()
            .starts_with("failed\n")
    );
}

#[tokio::test]
async fn window_failure_ends_the_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn_with_rex_down("T-1").await;
    assert_eq!(run.state, RunState::Failed);
    let l = fake_store::launches(&fx.store).await;
    assert_eq!(l.len(), 1);
    assert!(l[0].ended_at.is_some());
}

#[tokio::test]
async fn missing_session_fails_the_run() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Failed
    );
}

#[tokio::test]
async fn insert_failure_leaves_no_orphan_dir() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    let before = run_dir(&fx);
    assert!(before.exists());
    // the second prepare is refused by validation or insert; the first dir stays, no work-2 dir
    assert!(fx.prepare(&fx.params("T-1")).await.is_err());
    assert!(!fx.dir.path().join("state/runs/demo/T-1/work-2").exists());
    let _ = run;
}

#[tokio::test]
async fn meta_json_light_and_kind() {
    for (exec, light) in [("local", false), ("light", true), ("ci", true)] {
        let fx = Fx::new().await;
        let mut p = fx.params("T-1");
        p.exec = Some(exec.into());
        let run = fx.prepare(&p).await.unwrap();
        spawn::start(&fx.ctx, run.id).await.unwrap();
        let meta: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(run_dir(&fx).join("meta.json")).unwrap())
                .unwrap();
        assert_eq!(meta["light"], light, "{exec}");
        assert_eq!(meta["kind"], "work");
    }
}

#[tokio::test]
async fn relaunch_books_the_previous_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let first = fake_store::launches(&fx.store).await[0].clone();
    let meta1: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_dir(&fx).join("meta.json")).unwrap()).unwrap();
    spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap();
    let l = fake_store::launches(&fx.store).await;
    assert_eq!(l.len(), 2);
    assert_eq!(l[1].n, 2);
    assert_eq!(
        l[0].verdict,
        Some(fleet_orchestrator::store::Verdict::Relaunched)
    );
    assert!(l[0].ended_at.is_some());
    assert!(fake_store::has_outcome(&fx.store, &first, run.id).await);
    let meta2: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_dir(&fx).join("meta.json")).unwrap()).unwrap();
    assert_ne!(meta1["launch_id"], meta2["launch_id"]);
    assert_eq!(meta2["launch_id"], l[1].id);
    assert!(fx.calls().contains("This is a relaunch"));
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Running
    );
}

#[tokio::test]
async fn live_launch_on_a_queued_run_is_claimed_and_adopted() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let first = fake_store::launches(&fx.store).await[0].clone();
    // legal path back to queued with the first window still alive
    let st = &fx.ctx.store;
    st.transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    st.transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await
        .unwrap();
    let trust = spawn::start(&fx.ctx, run.id).await.unwrap();
    // adopted: no second tab, no second launch, the run is running again
    assert!(trust.is_some());
    if let Some(t) = trust {
        let _ = t.await;
    }
    assert_eq!(fx.windows(), 1);
    assert_eq!(st.get_run(run.id).await.unwrap().state, RunState::Running);
    assert_eq!(fake_store::launches(&fx.store).await.len(), 1);
    let meta: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(run_dir(&fx).join("meta.json")).unwrap()).unwrap();
    assert_eq!(meta["launch_id"], first.id.as_str());
    assert_eq!(meta["window_id"].as_str(), first.window_id.as_deref());
    assert_eq!(meta["block_id"].as_str(), first.block_id.as_deref());
}

#[tokio::test]
async fn live_launch_on_a_spawning_run_is_adopted() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let st = &fx.ctx.store;
    let login_retry = format!("login_retry:{}", run.id);
    st.meta_set(&login_retry, "1:60").await.unwrap();
    st.transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        let _ = t.await;
    }
    assert_eq!(fx.windows(), 1);
    assert_eq!(st.get_run(run.id).await.unwrap().state, RunState::Running);
    assert_eq!(fake_store::launches(&fx.store).await.len(), 1);
    assert!(st.meta_get(&login_retry).await.unwrap().is_none());
}

#[tokio::test]
async fn relaunch_from_failed_uses_relaunch_cause() {
    let fx = Fx::new().await;
    let run = fx.spawn_with_rex_down("T-1").await;
    assert_eq!(run.state, RunState::Failed);
    fs::remove_file(fx.rex().join("down")).unwrap();
    let t = spawn::launch(&fx.ctx, run.id, Cause::Relaunch)
        .await
        .unwrap();
    if let Some(t) = t {
        t.await.unwrap();
    }
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Running
    );
    // the failed attempt opened none that stayed; the retry opened one more call
    assert_eq!(fx.windows(), 2);
}

#[tokio::test]
async fn error_after_running_fails_the_run() {
    let fx = Fx::new().await;
    let hook = fx.rex().join("on_window");
    let rd = run_dir(&fx);
    fs::write(
        &hook,
        format!("#!/bin/sh\nchmod 444 {}/meta.json\n", rd.display()),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let run = fx.spawn("T-1").await;
    assert_eq!(run.state, RunState::Failed);
    let ev = fake_store::events(&fx.store).await;
    assert_eq!(ev.len(), 1);
    assert!(
        ev[0].payload.as_ref().unwrap()["detail"]
            .as_str()
            .unwrap()
            .starts_with("spawn_failed:")
    );
    assert!(fake_store::launches(&fx.store).await[0].ended_at.is_some());
}

#[tokio::test]
async fn missing_spawn_json_fails_the_run() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    fs::remove_file(PathBuf::from(&run.run_dir).join("spawn.json")).unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Failed
    );
    assert_eq!(fx.windows(), 0);
    assert_eq!(fake_store::events(&fx.store).await.len(), 1);
}

#[tokio::test]
async fn start_returns_a_detached_trust_task() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    let t = spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Running
    );
    assert!(t.is_some());
    t.unwrap().await.unwrap();
}

#[test]
fn goal_override_is_kept_without_the_marker() {
    let dir = TempDir::new().unwrap();
    let mut m = std::collections::BTreeMap::new();
    m.insert("goal".to_string(), "do {ticket}{extra}".to_string());
    let g = spawn::goal_text(&Templates(m), "T-2", dir.path(), false, Some("it works."));
    assert_eq!(g, "do T-2 Goal condition: it works.");
}

/// Delegates to the real client, and reports the window it closes to reconcile the way Rex
/// does (an event right after the close).
struct Echo {
    /// The run's state each time a window is closed.
    states: Arc<std::sync::Mutex<Vec<RunState>>>,
    store: Arc<dyn Store>,
    inner: RexCli,
    hub: Arc<fleet_orchestrator::events::Hub>,
    notifier: Arc<RecordingNotifier>,
}

#[async_trait::async_trait]
impl fleet_orchestrator::rex::Terminal for Echo {
    async fn sessions(
        &self,
    ) -> fleet_orchestrator::rex::Result<Vec<fleet_orchestrator::rex::SessionInfo>> {
        self.inner.sessions().await
    }
    async fn whoami(&self) -> fleet_orchestrator::rex::Result<String> {
        self.inner.whoami().await
    }
    async fn open_window(
        &self,
        w: fleet_orchestrator::rex::OpenWindow,
    ) -> fleet_orchestrator::rex::Result<fleet_orchestrator::rex::WindowRef> {
        self.inner.open_window(w).await
    }
    async fn set_label(&self, s: &str, w: &str, l: &str) -> fleet_orchestrator::rex::Result<()> {
        self.inner.set_label(s, w, l).await
    }
    async fn close_window(&self, s: &str, w: &str) -> fleet_orchestrator::rex::Result<()> {
        for r in self.store.list_runs(Default::default()).await.unwrap() {
            self.states.lock().unwrap().push(r.state);
        }
        self.inner.close_window(s, w).await?;
        fleet_orchestrator::reconcile::on_event(
            &self.hub,
            &*self.notifier,
            &self.inner,
            fleet_orchestrator::rex::RexEvent::WindowClosed {
                session: Some(s.into()),
                window_id: w.into(),
            },
        )
        .await
        .unwrap();
        Ok(())
    }
    async fn focus(&self, s: &str, w: &str) -> fleet_orchestrator::rex::Result<()> {
        self.inner.focus(s, w).await
    }
    async fn list_blocks(
        &self,
        s: Option<&str>,
    ) -> fleet_orchestrator::rex::Result<Vec<fleet_orchestrator::rex::BlockInfo>> {
        self.inner.list_blocks(s).await
    }
    async fn process(
        &self,
        s: &str,
        b: &str,
    ) -> fleet_orchestrator::rex::Result<fleet_orchestrator::rex::ProcState> {
        self.inner.process(s, b).await
    }
    async fn resume_records(
        &self,
        s: &str,
        b: &str,
    ) -> fleet_orchestrator::rex::Result<Vec<fleet_orchestrator::rex::ResumeRecord>> {
        self.inner.resume_records(s, b).await
    }
    async fn program_status(
        &self,
        s: &str,
        b: &str,
    ) -> fleet_orchestrator::rex::Result<Vec<fleet_orchestrator::rex::ProgramStatus>> {
        self.inner.program_status(s, b).await
    }
    async fn capture(&self, s: &str, b: &str, n: u32) -> fleet_orchestrator::rex::Result<String> {
        self.inner.capture(s, b, n).await
    }
    async fn cursor(
        &self,
        s: &str,
        b: &str,
    ) -> fleet_orchestrator::rex::Result<Option<(usize, usize)>> {
        self.inner.cursor(s, b).await
    }
    async fn paste(&self, s: &str, b: &str, t: &str) -> fleet_orchestrator::rex::Result<()> {
        self.inner.paste(s, b, t).await
    }
    async fn key(&self, s: &str, b: &str, k: &str) -> fleet_orchestrator::rex::Result<()> {
        self.inner.key(s, b, k).await
    }
    async fn events(
        &self,
    ) -> fleet_orchestrator::rex::Result<
        tokio::sync::mpsc::Receiver<fleet_orchestrator::rex::RexEvent>,
    > {
        self.inner.events().await
    }
}

fn echo_ctx(fx: &Fx) -> SpawnCtx {
    echo_ctx_probe(fx).0
}

fn echo_ctx_probe(fx: &Fx) -> (SpawnCtx, Arc<std::sync::Mutex<Vec<RunState>>>) {
    let rexdir = fx.rex();
    let states = Arc::new(std::sync::Mutex::new(Vec::new()));
    let ctx = SpawnCtx {
        store: fx.ctx.store.clone(),
        term: Arc::new(Echo {
            states: states.clone(),
            store: fx.ctx.store.clone(),
            inner: RexCli::new(
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            )
            .with_env("FAKE_REX_DIR", &rexdir),
            hub: fx.ctx.hub.clone(),
            notifier: fx.notifier.clone(),
        }),
        notifier: fx.ctx.notifier.clone(),
        clock: fx.ctx.clock.clone(),
        paths: fx.ctx.paths.clone(),
        cfg_for: fx.ctx.cfg_for.clone(),
        hub: fx.ctx.hub.clone(),
        trust_poll: fx.ctx.trust_poll,
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    (ctx, states)
}

#[tokio::test]
async fn relaunch_replace_ends_the_old_launch_before_the_run_is_spawning() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let (ctx, states) = echo_ctx_probe(&fx);
    if let Some(t) = spawn::launch(&ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    // A tab exit for the old block during the window would fail a `spawning` run.
    assert_eq!(
        *states.lock().unwrap(),
        vec![RunState::Running],
        "the old tab closes while the run is still running"
    );
}

#[tokio::test]
async fn relaunch_replace_is_not_failed_by_the_close_of_its_own_old_tab() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let ctx = echo_ctx(&fx);
    if let Some(t) = spawn::launch(&ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let now = fx.ctx.store.get_run(run.id).await.unwrap();
    assert_eq!(
        now.state,
        RunState::Running,
        "old tab's close event failed the run"
    );
    assert!(
        fake_store::events(&fx.store).await.is_empty(),
        "false NEEDS_OWNER"
    );
    assert_eq!(fx.windows(), 2);
}

#[tokio::test]
async fn a_new_launch_starts_without_the_old_launchs_program_status() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.ctx
        .store
        .set_program_status(
            run.id,
            Some("error"),
            Some("billing_error"),
            Some("out of credit"),
        )
        .await
        .unwrap();
    if let Some(t) = spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let now = fx.ctx.store.get_run(run.id).await.unwrap();
    assert_eq!(
        (now.prog_state, now.prog_kind, now.prog_msg, now.prog_at),
        (None, None, None, None),
        "a failover target that dies before its first hook must not inherit billing_error"
    );
}

#[tokio::test]
async fn relaunch_that_cannot_open_its_tab_says_so() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    // the old tab is already gone and its launch over: only the open fails
    let l = fx.ctx.store.latest_launch(run.id).await.unwrap().unwrap();
    fx.ctx
        .store
        .end_launch(&l.id, fleet_orchestrator::store::Verdict::Abandoned, None)
        .await
        .unwrap();
    fs::write(fx.rex().join("down"), "").unwrap();
    let e = spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.starts_with("spawn failed:"), "{e}");
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Failed
    );
}

#[tokio::test]
async fn relaunch_whose_old_tab_cannot_be_closed_changes_nothing() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fs::write(fx.rex().join("down"), "").unwrap();
    let e = spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap_err();
    assert!(e.is_transient(), "{e}");
    assert_eq!(
        fx.ctx.store.get_run(run.id).await.unwrap().state,
        RunState::Running
    );
    assert!(fx.ctx.store.list_outcomes(run.id).await.unwrap().is_empty());
}

/// The window id of a worker host's launch names another machine's window.
#[tokio::test]
async fn relaunch_leaves_the_window_of_a_host_launch_alone() {
    let fx = Fx::new().await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    let st = &fx.ctx.store;
    assert!(st.claim_queued(run.id).await.unwrap());
    st.insert_launch(NewLaunch {
        id: "v1".into(),
        run_id: run.id,
        host: Some("vm".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    st.set_launch_rex("v1", Some("w1"), "b1").await.unwrap();
    st.transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    if let Some(t) = spawn::launch(&fx.ctx, run.id, Cause::RelaunchReplace)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let calls = fx.calls();
    assert_eq!(fx.windows(), 1, "{calls}");
    assert!(
        !calls
            .lines()
            .any(|l| l.contains("close_window") && l.contains("\"w1\"")),
        "{calls}"
    );
}

fn vm_host() -> config::HostCfg {
    config::HostCfg {
        name: "vm".into(),
        rex: "vm.example.com".into(),
        root: "~/work".into(),
        slots: 2,
        max_runs: None,
        tags: vec![],
        session: "fleet".into(),
        tmp: "/tmp".into(),
        run_gb: 4.0,
        role: Default::default(),
        key_ref: None,
        key_ref_next: None,
        tailnet: None,
        accept: Vec::new(),
    }
}

async fn remote_fx() -> Fx {
    Fx::with(|c| c.hosts.push(vm_host())).await
}

#[tokio::test]
async fn remote_spawn_sets_host_env() {
    let fx = remote_fx().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.exec, ExecLevel::Remote);
    assert_eq!(run.exec_host.as_deref(), Some("vm"));
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let calls = fx.calls();
    assert!(calls.contains("--env FLEET_HOST=vm"), "{calls}");
    assert!(calls.contains("--env FLEET_EXEC=remote"), "{calls}");
    let rd = run_dir(&fx);
    let s: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("settings.json")).unwrap()).unwrap();
    assert_eq!(s["env"]["FLEET_EXEC"], "remote");
    assert_eq!(s["env"]["FLEET_HOST"], "vm");
    let g: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("guard.json")).unwrap()).unwrap();
    assert_eq!(g["host"], "vm");
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.exec_host.as_deref(), Some("vm"));
}

#[tokio::test]
async fn remote_spawn_from_config_uses_config_host() {
    let fx = Fx::with(|c| {
        c.hosts.push(vm_host());
        c.exec = "remote:vm".parse().unwrap();
    })
    .await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.exec_host.as_deref(), Some("vm"));
}

#[tokio::test]
async fn local_spawn_has_no_host() {
    let fx = remote_fx().await;
    let run = fx.spawn("T-1").await;
    assert_eq!(run.exec_host, None);
    assert!(!fx.calls().contains("FLEET_HOST"));
}

#[tokio::test]
async fn remote_spawn_refused_by_not_hosts() {
    let fx = Fx::with(|c| {
        c.hosts.push(vm_host());
        c.requires.not_hosts = vec!["vm".into()];
    })
    .await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let e = fx.prepare(&p).await.unwrap_err().to_string();
    assert!(e.contains("may not run on host vm"), "{e}");
    assert!(
        fx.store
            .list_runs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn remote_spawn_unknown_host_refused() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let e = fx.prepare(&p).await.unwrap_err().to_string();
    assert!(e.contains("no [[hosts]] entry named vm"), "{e}");
    assert!(
        fx.store
            .list_runs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn goal_states_remote_level() {
    let fx = remote_fx().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let calls = fx.calls();
    assert!(
        calls.contains(
            "Builds and tests run on host vm: $FLEET_BIN vm sync, then $FLEET_BIN vm run -- <cmd>. Nothing heavy runs on this machine."
        ),
        "{calls}"
    );
}

#[tokio::test]
async fn worktree_spawn_records_the_worktree_as_cwd() {
    let fx = Fx::new().await;
    let root = &fx.project.root;
    for args in [
        vec!["init", "-q", "-b", "main"],
        vec!["add", "-A"],
        vec![
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "-m",
            "init",
        ],
    ] {
        let st = std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(&args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    }
    let mut p = fx.params("T-1");
    p.worktree = Some(fleet_orchestrator::protocol::WorktreeReq {
        branch: "t1".into(),
        base: Some("main".into()),
    });
    let run = fx.prepare(&p).await.unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    let run = fx.ctx.store.get_run(run.id).await.unwrap();
    let wt = fleet_orchestrator::worktree::sibling(&root.canonicalize().unwrap(), "t1");
    assert!(wt.is_dir());
    assert_eq!(
        run.cwd
            .as_deref()
            .map(|c| Path::new(c).canonicalize().unwrap()),
        Some(wt.canonicalize().unwrap())
    );
}

#[tokio::test]
async fn relaunch_without_exec_rechecks_not_hosts() {
    let fx = remote_fx().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    // the project now excludes the host the run sits on
    fx.live_cfg.lock().unwrap().requires.not_hosts = vec!["vm".into()];
    let r = fleet_orchestrator::protocol::RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: fleet_orchestrator::paths::RunKind::Work,
    };
    let e = fleet_orchestrator::ops::relaunch(&fx.ctx, &r, false, false, &Default::default())
        .await
        .expect_err("relaunch must be refused")
        .to_string();
    assert!(e.contains("may not run on host vm"), "{e}");
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().state,
        RunState::Failed
    );
}

#[tokio::test]
async fn spawn_without_model_books_the_chain_start() {
    let fx = Fx::with(|c| {
        c.failover_chain.insert(
            "coder".into(),
            vec![
                "codex:gpt".into(),
                "claude:sonnet".into(),
                "claude:opus".into(),
            ],
        );
    })
    .await;
    let run = fx.spawn("T-1").await;
    assert_eq!(run.model.as_deref(), Some("sonnet"));
    assert!(fx.calls().contains("--model sonnet"), "{}", fx.calls());
    // an explicit model wins
    let fx = Fx::with(|c| {
        c.failover_chain
            .insert("coder".into(), vec!["claude:sonnet".into()]);
    })
    .await;
    let mut p = fx.params("T-1");
    p.model = Some("haiku".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("haiku"));
}

#[tokio::test]
async fn queued_launch_on_a_now_excluded_host_fails_and_raises_needs_owner() {
    let fx = remote_fx().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let run = fx.prepare(&p).await.unwrap();
    fx.live_cfg.lock().unwrap().requires.not_hosts = vec!["vm".into()];
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.state, RunState::Failed);
    assert!(fx.store.latest_launch(run.id).await.unwrap().is_none());
    let n = fx.notifier.0.lock().unwrap().clone();
    assert_eq!(n.len(), 1, "{n:?}");
}

#[tokio::test]
async fn refused_automatic_relaunch_ends_failed_with_needs_owner() {
    let fx = remote_fx().await;
    let mut p = fx.params("T-1");
    p.exec = Some("remote:vm".into());
    let run = fx.prepare(&p).await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fx.live_cfg.lock().unwrap().requires.not_hosts = vec!["vm".into()];
    let r = fleet_orchestrator::protocol::RunRef {
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: fleet_orchestrator::paths::RunKind::Work,
    };
    let e = fleet_orchestrator::ops::relaunch_or_fail(&fx.ctx, &r, &Default::default())
        .await
        .expect_err("refused");
    assert!(e.to_string().contains("may not run on host vm"), "{e}");
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.state, RunState::Failed);
    assert_eq!(fx.notifier.0.lock().unwrap().len(), 1);
}

fn lookup_with(vars: &'static [(&'static str, &'static str)]) -> Paths {
    Paths::from_lookup(|k| {
        vars.iter()
            .find(|(n, _)| *n == k)
            .map(|(_, v)| (*v).to_string())
    })
}

#[tokio::test]
async fn worker_env_carries_the_daemons_path_overrides() {
    let mut fx = Fx::new().await;
    let base = fx.ctx.paths.clone();
    let mut p = lookup_with(&[
        ("FLEET_CONFIG_DIR", "/cfg/side"),
        ("FLEET_LOG_DIR", "/logs/side"),
    ]);
    // keep the fixture's real state dir and bin so the spawn itself works
    p.overrides.push((
        "FLEET_STATE_DIR".into(),
        base.state_dir.display().to_string(),
    ));
    p.state_dir = base.state_dir.clone();
    p.runs_dir = base.runs_dir.clone();
    p.fleet_bin = base.fleet_bin.clone();
    p.claude_home = base.claude_home.clone();
    fx.ctx.paths = p;
    fx.spawn("T-1").await;
    let calls = fx.calls();
    assert!(
        calls.contains("--env FLEET_CONFIG_DIR=/cfg/side"),
        "{calls}"
    );
    assert!(calls.contains("--env FLEET_LOG_DIR=/logs/side"), "{calls}");
    assert!(
        calls.contains(&format!(
            "--env FLEET_STATE_DIR={}",
            base.state_dir.display()
        )),
        "{calls}"
    );
}

#[tokio::test]
async fn worker_env_has_no_path_overrides_when_the_daemon_has_none() {
    let mut fx = Fx::new().await;
    let base = fx.ctx.paths.clone();
    let mut p = lookup_with(&[("HOME", "/home/demo")]);
    p.state_dir = base.state_dir.clone();
    p.runs_dir = base.runs_dir.clone();
    p.fleet_bin = base.fleet_bin.clone();
    p.claude_home = base.claude_home.clone();
    assert!(p.overrides.is_empty());
    fx.ctx.paths = p;
    fx.spawn("T-1").await;
    let calls = fx.calls();
    for k in ["FLEET_STATE_DIR", "FLEET_CONFIG_DIR", "FLEET_LOG_DIR"] {
        assert!(!calls.contains(k), "{k} leaked: {calls}");
    }
}

#[tokio::test]
async fn buildlock_dir_override_reaches_a_claude_worker() {
    let mut fx = Fx::new().await;
    let base = fx.ctx.paths.clone();
    let mut p = lookup_with(&[("FLEET_BUILDLOCK_DIR", "/locks/side")]);
    p.state_dir = base.state_dir.clone();
    p.runs_dir = base.runs_dir.clone();
    p.fleet_bin = base.fleet_bin.clone();
    p.claude_home = base.claude_home.clone();
    fx.ctx.paths = p;
    fx.spawn("T-1").await;
    let calls = fx.calls();
    assert!(
        calls.contains("--env FLEET_BUILDLOCK_DIR=/locks/side"),
        "{calls}"
    );
}

fn ticket_file(fx: &Fx, id: &str, extra: &str) {
    fs::write(
        fx.project.root.join(format!(".fleet/tickets/{id}.md")),
        format!("---\nid: {id}\ntitle: Labelled\nstate: ready\n{extra}---\n\nDo it.\n"),
    )
    .unwrap();
}

fn guard(fx: &Fx, ticket: &str) -> serde_json::Value {
    let d = fx
        .dir
        .path()
        .join(format!("state/runs/demo/{ticket}/work-1/guard.json"));
    serde_json::from_str(&fs::read_to_string(d).unwrap()).unwrap()
}

#[tokio::test]
async fn ticket_label_spawns_light() {
    let fx = Fx::new().await;
    ticket_file(&fx, "T-2", "fleet.exec: light\n");
    let run = fx.prepare(&fx.params("T-2")).await.unwrap();
    assert_eq!(run.exec, ExecLevel::Light);
    assert_eq!(guard(&fx, "T-2")["exec"], "light");
}

#[tokio::test]
async fn spawn_refuses_widening_label() {
    let fx = Fx::with(|c| {
        c.exec = "light".parse().unwrap();
        c.guards.secrets_allow = vec!["op://Dev/demo".into()];
    })
    .await;
    ticket_file(&fx, "T-2", "fleet.exec: local\n");
    let e = fx.prepare(&fx.params("T-2")).await.unwrap_err().to_string();
    assert!(e.contains("fleet:exec=local"), "{e}");
    ticket_file(&fx, "T-3", "fleet.guards.secrets_allow: op://\n");
    let e = fx.prepare(&fx.params("T-3")).await.unwrap_err().to_string();
    assert!(e.contains("fleet:guards.secrets_allow"), "{e}");
    assert!(
        fx.store
            .list_runs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn ticket_model_used_when_cli_silent() {
    let fx = Fx::new().await;
    ticket_file(&fx, "T-2", "fleet.model: fake/model-a\n");
    let run = fx.prepare(&fx.params("T-2")).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("fake/model-a"));
}

#[tokio::test]
async fn cli_model_beats_ticket() {
    let fx = Fx::new().await;
    ticket_file(&fx, "T-2", "fleet.model: fake/model-a\n");
    let mut p = fx.params("T-2");
    p.model = Some("fake/model-b".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("fake/model-b"));
}

#[tokio::test]
async fn cli_exec_cannot_undo_ticket_tightening() {
    let fx = Fx::new().await;
    ticket_file(&fx, "T-2", "fleet.exec: ci\n");
    let mut p = fx.params("T-2");
    p.exec = Some("light".into());
    assert!(fx.prepare(&p).await.is_err());
    p.exec = Some("ci".into());
    assert_eq!(fx.prepare(&p).await.unwrap().exec, ExecLevel::Ci);
}

#[tokio::test]
async fn requires_param_stored() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.requires = Some("cpu<60".into());
    let run = fx.prepare(&p).await.unwrap();
    let row = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(row.requires.len(), 1);
    assert_eq!(row.requires[0].source, "cli");
    assert_eq!(row.requires[0].requires.cpu_max_pct, Some(60.0));
}

struct Failing;

#[async_trait::async_trait]
impl fleet_orchestrator::tracker::TrackerOpener for Failing {
    async fn open(
        &self,
        _: &fleet_orchestrator::config::TrackerCfg,
        _: &Path,
    ) -> Result<
        Arc<dyn fleet_orchestrator::tracker::Tracker>,
        fleet_orchestrator::tracker::TrackerError,
    > {
        let t = fleet_orchestrator::tracker::fake::FakeTracker::with(vec![]);
        t.fail_next(fleet_orchestrator::tracker::TrackerError::Auth(
            "expired".into(),
        ));
        Ok(Arc::new(t))
    }
}

#[tokio::test]
async fn tracker_error_refuses_spawn() {
    let fx = Fx::with(|c| c.tracker.backend = config::TrackerBackend::Github).await;
    fx.ctx.tracker_opener.set(Arc::new(Failing)).ok().unwrap();
    let e = fx.prepare(&fx.params("T-1")).await.unwrap_err().to_string();
    assert!(
        e.contains("ticket labels unreadable (") && e.contains("retry when the tracker answers"),
        "{e}"
    );
    assert!(
        fx.store
            .list_runs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn persona_model_used_when_no_flag() {
    let fx = Fx::with(|c| {
        c.defaults.model = Some("default-model".into());
        c.persona.get_mut("coder").unwrap().model = Some("persona-model".into());
        c.persona.get_mut("reviewer").unwrap().model = Some("persona-model".into());
        c.persona.get_mut("reviewer").unwrap().claude.model = Some("claude-model".into());
    })
    .await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("persona-model"));
    fx.store
        .transition(run.id, RunState::Closed, Cause::Cancel, None)
        .await
        .unwrap();
    let mut p = fx.params("T-1");
    p.persona = Some("reviewer".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("claude-model"));
}

#[tokio::test]
async fn default_model_beats_failover_chain() {
    let chain = |c: &mut Config| {
        c.failover_chain
            .insert("coder".into(), vec!["claude:chain-model".into()]);
    };
    let fx = Fx::with(|c| {
        chain(c);
        c.defaults.model = Some("default-model".into());
    })
    .await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("default-model"));
    let fx = Fx::with(chain).await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("chain-model"));
}

#[tokio::test]
async fn cli_model_beats_persona() {
    let fx = Fx::with(|c| {
        c.persona.get_mut("coder").unwrap().claude.model = Some("persona-model".into());
        c.persona.get_mut("coder").unwrap().effort = Some("low".into());
    })
    .await;
    let mut p = fx.params("T-1");
    p.model = Some("cli-model".into());
    p.effort = Some("high".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("cli-model"));
    assert_eq!(run.effort.as_deref(), Some("high"));
}

#[tokio::test]
async fn persona_effort_fills_run() {
    let fx = Fx::with(|c| {
        c.defaults.effort = Some("low".into());
        c.persona.get_mut("coder").unwrap().effort = Some("medium".into());
    })
    .await;
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.effort.as_deref(), Some("medium"));
}

#[tokio::test]
async fn ticket_model_beats_persona() {
    let fx = Fx::with(|c| {
        c.persona.get_mut("coder").unwrap().claude.model = Some("persona-model".into());
        c.persona.get_mut("coder").unwrap().effort = Some("low".into());
    })
    .await;
    fs::write(
        fx.project.root.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\nlabels: [\"fleet:model=ticket-model\", \"fleet:effort=high\"]\n---\n\nDo it.\n",
    )
    .unwrap();
    let run = fx.prepare(&fx.params("T-1")).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("ticket-model"));
    assert_eq!(run.effort.as_deref(), Some("high"));
}

#[tokio::test]
async fn opencode_persona_model_used_for_opencode_runs() {
    let fx = Fx::with(|c| {
        let p = c.persona.get_mut("coder").unwrap();
        p.model = Some("base/model".into());
        p.claude.model = Some("claude-model".into());
        p.opencode.model = Some("prov/opencode-model".into());
    })
    .await;
    let mut p = fx.params("T-1");
    p.runtime = Some("opencode".into());
    let run = fx.prepare(&p).await.unwrap();
    assert_eq!(run.model.as_deref(), Some("prov/opencode-model"));
}
