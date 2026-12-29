mod fake_store;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::{FakeClock, SystemClock};
use fleet_orchestrator::config::{self, Config, ExecLevel};
use fleet_orchestrator::dash::Model;
use fleet_orchestrator::inbox;
use fleet_orchestrator::ops::{self, SayOutcome};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{ListParams, RunRef, RunView, SpawnOverrides, SpawnParams};
use fleet_orchestrator::queue::{Asked, RecentSpawns, SlotGate, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::rpc::client::Client;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, NewLaunch, NewRun, RunRow, Store, Verdict};
use tempfile::TempDir;

const LAUNCH_SID_TOKENS: (u64, u64) = (7, 11);

struct Fx {
    dir: TempDir,
    ctx: SpawnCtx,
    store: Arc<TursoStore>,
    project: Project,
    cfg: Config,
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
        let state_s = state.display().to_string();
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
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
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock: Arc<FakeClock> =
            Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(fake_store::RecordingNotifier::default()),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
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
            project: Project {
                name: "demo".into(),
                root,
            },
            cfg,
        }
    }

    fn rex(&self) -> PathBuf {
        self.dir.path().join("rex")
    }

    fn r(&self, ticket: &str) -> RunRef {
        RunRef {
            project: "demo".into(),
            ticket: ticket.into(),
            kind: RunKind::Work,
        }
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

    /// Enqueue only: the run stays `queued`.
    async fn queue(&self, ticket: &str) -> RunRow {
        spawn::prepare_run(&self.ctx, &self.project, &self.cfg, &self.params(ticket))
            .await
            .unwrap()
    }

    async fn spawn(&self, ticket: &str) -> RunRow {
        let run = self.queue(ticket).await;
        if let Some(t) = spawn::start(&self.ctx, run.id).await.unwrap() {
            t.await.unwrap();
        }
        self.store.get_run(run.id).await.unwrap()
    }

    async fn state(&self, run: &RunRow) -> RunState {
        self.store.get_run(run.id).await.unwrap().state
    }

    fn sent(&self) -> String {
        fs::read_to_string(self.rex().join("sent.log")).unwrap_or_default()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.rex().join("calls.log")).unwrap_or_default()
    }

    fn screen(&self, block: &str, text: &str) {
        fs::write(self.rex().join(format!("screen.{block}")), text).unwrap();
    }

    fn run_dir(&self) -> PathBuf {
        self.dir.path().join("state/runs/demo/T-1/work-1")
    }
}

#[tokio::test]
async fn ls_shows_waiting_reason() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    fx.store
        .set_waiting_reason(run.id, Some("waiting for a free slot".into()))
        .await
        .unwrap();
    let views = ops::ls(
        &fx.ctx,
        &ListParams {
            project: None,
            all: false,
        },
    )
    .await
    .unwrap();
    let text = ops::format_ls(&views, 0);
    let row = text.lines().find(|l| l.contains("T-1")).unwrap();
    assert!(
        row.contains("queued") && row.contains("waiting for a free slot"),
        "{text}"
    );
    assert!(row.contains("claude/") && row.contains("local"), "{text}");
    assert!(row.contains(" work-1 "), "kind and attempt column: {text}");
    assert!(text.starts_with("demo\n"), "{text}");
}

#[tokio::test]
async fn capacity_note_shows_only_on_queued_runs() {
    let fx = Fx::new().await;
    let running = fx.spawn("T-1").await;
    fs::write(
        fx.project.root.join(".fleet/tickets/T-2.md"),
        "---\nid: T-2\ntitle: Second\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    let queued = fx.queue("T-2").await;
    let note = "waiting: memory 1.0 GB free after reserve, 2.0 GB per worker";
    for id in [running.id, queued.id] {
        fx.store
            .set_waiting_reason(id, Some(note.into()))
            .await
            .unwrap();
    }
    let params = ListParams {
        project: None,
        all: false,
    };
    let views = ops::ls(&fx.ctx, &params).await.unwrap();
    let text = ops::format_ls(&views, 0);
    let line = |t: &str| text.lines().find(|l| l.contains(t)).unwrap().to_owned();
    assert!(!line("T-1").contains("waiting:"), "{text}");
    assert!(line("T-2").contains(note), "{text}");

    let m = Model::from_runs(&views, &Model::default());
    assert!(m.needs_you.is_empty(), "{:?}", m.needs_you);
    assert_eq!(m.running[0].ticket, "T-1");
    assert_eq!(m.running[0].text, "");
    assert_eq!(m.queue[0].text, note);
}

#[tokio::test]
async fn relaunching_a_queued_run_clears_its_gate_note() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    // a gate note without the `waiting: ` prefix, which the view filter cannot see
    fx.store
        .set_waiting_reason(
            run.id,
            Some("battery 19% (no spawn until AC or 25%)".into()),
        )
        .await
        .unwrap();
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.store.get_run(run.id).await.unwrap().waiting_reason, None);
    let params = ListParams {
        project: None,
        all: false,
    };
    let views = ops::ls(&fx.ctx, &params).await.unwrap();
    let m = Model::from_runs(&views, &Model::default());
    assert!(m.needs_you.is_empty(), "{:?}", m.needs_you);
    assert_eq!(m.running[0].ticket, "T-1");
}

#[tokio::test]
async fn ls_shows_stalled() {
    let fx = Fx::with(|c| c.review.auto = false).await;
    let run = fx.queue("T-1").await;
    fx.store.set_stalled(run.id, Some(5)).await.unwrap();
    let mut views = ops::ls(
        &fx.ctx,
        &ListParams {
            project: None,
            all: false,
        },
    )
    .await
    .unwrap();
    assert!(views[0].stalled);
    assert!(!views[0].review_auto, "per-project review.auto on the view");
    views[0].exec = "remote".into();
    views[0].host = Some("vm".into());
    let text = ops::format_ls(&views, 0);
    let row = text.lines().find(|l| l.contains("T-1")).unwrap();
    assert!(
        row.contains("remote:vm") && row.contains("stalled"),
        "{text}"
    );
}

#[tokio::test]
async fn ls_marks_light_and_hides_closed() {
    let fx = Fx::new().await;
    let mut p = fx.params("T-1");
    p.exec = Some("light".into());
    spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    let all = |all| ListParams { project: None, all };
    let views = ops::ls(&fx.ctx, &all(false)).await.unwrap();
    assert!(
        ops::format_ls(&views, 0).contains("*/"),
        "star after the persona"
    );
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    assert!(ops::ls(&fx.ctx, &all(false)).await.unwrap().is_empty());
    assert_eq!(ops::ls(&fx.ctx, &all(true)).await.unwrap().len(), 1);
}

#[tokio::test]
async fn say_typed_when_idle_prompt() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.screen("b1", "some output\n\u{276f} \n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "please rebase")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    let sent = fx.sent();
    let paste = sent.find("please rebase").expect("paste sent");
    let enter = sent.rfind("send-key").expect("enter sent");
    assert!(paste < enter && sent.contains("enter"), "{sent}");
    let delivered = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
    assert!(delivered.contains("please rebase"));
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.is_empty());
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.messages, 1);
}

#[tokio::test]
async fn say_typed_when_program_status_done() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fs::create_dir_all(fx.rex().join("status")).unwrap();
    fs::write(
        fx.rex().join("status/b1.json"),
        r#"{"records":[{"state":"done"}]}"#,
    )
    .unwrap();
    fx.screen("b1", "some output\n\u{276f} \n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "please rebase")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    assert!(fx.sent().contains("please rebase"), "{}", fx.sent());
}

#[tokio::test]
async fn say_typed_when_claude_done_and_fleet_badge_blocked() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fs::create_dir_all(fx.rex().join("status")).unwrap();
    fs::write(
        fx.rex().join("status/b1.json"),
        r#"{"records":[{"state":"done","app":"claude-code"},{"id":"fleet/4.T-1","state":"blocked","kind":"question","app":"fleet"}]}"#,
    )
    .unwrap();
    fx.screen("b1", "some output\n\u{276f} \n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "please rebase")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
}

#[tokio::test]
async fn say_to_blocked_answers_and_resumes() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
        .await
        .unwrap();
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "use option b")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    assert_eq!(fx.state(&run).await, RunState::Running);
}

#[tokio::test]
async fn say_to_blocked_rewrites_status_word_keeping_later_lines() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
        .await
        .unwrap();
    let status = fx.run_dir().join("status");
    fs::write(&status, "blocked\nwhich option?\n").unwrap();
    ops::say(&fx.ctx, &fx.r("T-1"), "use option b")
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(&status).unwrap(),
        "working\nwhich option?\n"
    );
    assert!(!status.with_extension("tmp").exists());
}

#[tokio::test]
async fn say_busy_goes_to_inbox() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.screen("b1", "\u{273b} Working\u{2026}\n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "later please")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Inboxed);
    assert_eq!(
        out.message,
        "busy: saved, delivered when the worker is idle"
    );
    assert!(fx.sent().is_empty(), "nothing typed: {}", fx.sent());
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.contains("later please"));
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.messages, 0);
}

const BUSY_SCREEN: &str = "\u{273b} Working\u{2026}\n";
const EMPTY_SCREEN: &str = "some output\n\n\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\
\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\
\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\n\u{276f} \n\
\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\
\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\u{2500}\n";

/// [`EMPTY_SCREEN`] with `from` replaced by `to`.
fn screen_with(from: &str, to: &str) -> String {
    let screen = EMPTY_SCREEN.replacen(from, to, 1);
    assert_ne!(screen, EMPTY_SCREEN);
    screen
}

impl Fx {
    /// What Rex reports for the program in block b1.
    fn program(&self, state: &str) {
        fs::create_dir_all(self.rex().join("status")).unwrap();
        fs::write(
            self.rex().join("status/b1.json"),
            format!(r#"{{"records":[{{"state":"{state}"}}]}}"#),
        )
        .unwrap();
    }

    fn inbox(&self) -> String {
        fs::read_to_string(self.run_dir().join("inbox.md")).unwrap_or_default()
    }

    async fn pass(&self) {
        inbox::pass(&self.ctx).await.unwrap();
    }

    /// A running worker that is idle at an empty prompt, with `kept words` in its inbox.
    async fn idle_with_mail() -> (Fx, RunRow) {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fs::write(
            fx.run_dir().join("inbox.md"),
            "\n## t manager\nkept words\n",
        )
        .unwrap();
        fx.screen("b1", EMPTY_SCREEN);
        fx.program("idle");
        (fx, run)
    }

    async fn launches(&self, run: &RunRow) -> usize {
        self.store.list_launches(run.id).await.unwrap().len()
    }

    async fn to(&self, run: &RunRow, state: RunState) {
        self.store
            .transition(run.id, state, Cause::Worker, None)
            .await
            .unwrap();
    }
}

/// Issue #147: what was kept while the worker was busy reaches it once it is idle.
#[tokio::test]
async fn a_kept_message_reaches_the_idle_worker_once() {
    for state in [RunState::Running, RunState::Blocked, RunState::Review] {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        if state != RunState::Running {
            fx.to(&run, state).await;
        }
        fx.screen("b1", BUSY_SCREEN);
        fx.program("working");
        let out = ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
        assert_eq!(out.outcome, SayOutcome::Inboxed, "{state:?}");
        fx.pass().await;
        assert!(fx.sent().is_empty(), "{state:?}: {}", fx.sent());
        fx.screen("b1", EMPTY_SCREEN);
        fx.program("done");
        fx.pass().await;
        fx.pass().await;
        let sent = fx.sent();
        assert_eq!(sent.matches("kept words").count(), 1, "{state:?}: {sent}");
        assert!(fx.inbox().is_empty(), "{state:?}");
        let done = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
        assert_eq!(done.matches("kept words").count(), 1, "{state:?}: {done}");
        assert_eq!(fx.state(&run).await, RunState::Running, "{state:?}");
        let goal = sent.contains("/goal");
        assert_eq!(goal, state != RunState::Running, "{state:?}: {sent}");
    }
}

/// A capture with a background monitor: the turn is over and the prompt is empty.
fn monitor_screen(name: &str) -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/screens");
    fs::read_to_string(dir.join(format!("claude-monitor-{name}-80.txt"))).unwrap()
}

impl Fx {
    /// A worker in `state` whose Claude reports `working` for its background monitor.
    async fn behind_monitor(state: RunState, screen: &str) -> (Fx, RunRow) {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        if state != RunState::Running {
            fx.to(&run, state).await;
        }
        fx.screen("b1", screen);
        fx.program("working");
        (fx, run)
    }

    async fn mail(&self) {
        fs::write(
            self.run_dir().join("inbox.md"),
            "\n## t manager\nkept words\n",
        )
        .unwrap();
    }
}

/// Issue #172: a blocked or review worker whose turn ended with a monitor left running.
#[tokio::test]
async fn say_reaches_a_worker_at_rest_behind_a_monitor() {
    for state in [RunState::Blocked, RunState::Review] {
        for name in ["done", "footer", "recap"] {
            let (fx, run) = Fx::behind_monitor(state, &monitor_screen(name)).await;
            let out = ops::say(&fx.ctx, &fx.r("T-1"), "new words").await.unwrap();
            assert_eq!(out.outcome, SayOutcome::Typed, "{state:?} {name}");
            fx.pass().await;
            let sent = fx.sent();
            assert_eq!(sent.matches("new words").count(), 1, "{name}: {sent}");
            assert!(fx.inbox().is_empty(), "{state:?} {name}");
            assert_eq!(fx.state(&run).await, RunState::Running);
        }
    }
}

#[tokio::test]
async fn the_pass_reaches_a_worker_at_rest_behind_a_monitor_once() {
    for state in [RunState::Blocked, RunState::Review] {
        for name in ["done", "footer", "recap"] {
            let (fx, run) = Fx::behind_monitor(state, &monitor_screen(name)).await;
            fx.mail().await;
            fx.pass().await;
            fx.pass().await;
            let sent = fx.sent();
            assert_eq!(sent.matches("kept words").count(), 1, "{name}: {sent}");
            assert!(fx.inbox().is_empty(), "{state:?} {name}");
            assert_eq!(fx.state(&run).await, RunState::Running);
        }
    }
}

/// Anything but a finished turn at an empty prompt is busy.
#[tokio::test]
async fn a_monitor_does_not_open_a_draft_a_turn_or_a_dialog() {
    let done = monitor_screen("done");
    let footer = monitor_screen("footer");
    let with = |s: &str, from: &str, to: &str| {
        let new = s.replacen(from, to, 1);
        assert_ne!(new, s, "{from}");
        new
    };
    let rule = "\u{2500}".repeat(80);
    let ended = "\u{273b} Cooked for 1m 31s \u{b7} done 20:49 \u{b7} 1 shell still running";
    let recap = monitor_screen("recap");
    let cases = [
        (
            "draft",
            with(&done, "\u{276f} \n", "\u{276f} half a draft\n"),
        ),
        (
            "footer draft",
            with(&footer, "\u{276f} \n", "\u{276f} half a draft\n"),
        ),
        (
            "stashed",
            with(&done, "running\n\n", "running\n   draft stashed\n"),
        ),
        (
            "spinner",
            with(
                &done,
                "running\n",
                "running\n\u{276f} go on\n\u{25cf} Perusing\u{2026} (21s)\n",
            ),
        ),
        (
            "interrupt",
            with(&footer, "to manage", "to manage \u{b7} esc to interrupt"),
        ),
        (
            "dialog",
            format!("{ended}\n{rule}\n Do you want to proceed?\n \u{276f} 1. Yes\n   2. No\n"),
        ),
        ("no turn end", with(&done, ended, "some words")),
        (
            "no monitor",
            with(
                &with(&done, " \u{b7} 1 shell still running", ""),
                " \u{b7} 1 monitor",
                "",
            ),
        ),
        (
            "agent",
            with(
                &with(&done, "1 shell still", "1 shell, 1 agent still"),
                " \u{b7} 1 monitor",
                "",
            ),
        ),
        (
            "recap draft",
            with(&recap, "\u{276f} \n", "\u{276f} half a draft\n"),
        ),
        (
            "words after the recap",
            with(&recap, "next step.\n", "next step.\nsome words\n"),
        ),
        (
            "other notice",
            with(
                &done,
                "running\n",
                "running\n\u{2237} Running scheduled task\n",
            ),
        ),
    ];
    for (what, screen) in cases {
        let (fx, run) = Fx::behind_monitor(RunState::Blocked, &screen).await;
        let out = ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
        assert_eq!(out.outcome, SayOutcome::Inboxed, "{what}");
        fx.pass().await;
        assert!(fx.sent().is_empty(), "{what}: {}", fx.sent());
        assert!(fx.inbox().contains("kept words"), "{what}");
        assert_eq!(fx.state(&run).await, RunState::Blocked, "{what}");
    }
}

/// The program waits on a dialog, or the run is not blocked or review: busy as before.
#[tokio::test]
async fn a_monitor_changes_nothing_for_a_running_run_or_a_blocked_program() {
    for (state, program) in [
        (RunState::Running, "working"),
        (RunState::Blocked, "blocked"),
    ] {
        let (fx, _) = Fx::behind_monitor(state, &monitor_screen("done")).await;
        fx.program(program);
        let out = ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
        assert_eq!(out.outcome, SayOutcome::Inboxed, "{state:?}");
        fx.pass().await;
        assert!(fx.sent().is_empty(), "{state:?}: {}", fx.sent());
    }
}

/// Claude's question keeps an empty input box under it: the second look sees it by the program's
/// record, or by the words above the box while the record still says `working`.
#[tokio::test]
async fn a_question_asked_after_the_first_look_behind_a_monitor_keeps_the_message() {
    let done = monitor_screen("done");
    let ask = done.replacen(
        "running\n\n",
        "running\n\n  Ask \u{b7} Folder\n\n  Send or clear your message to answer \u{b7} ctrl+s to stash\n\n",
        1,
    );
    assert_ne!(ask, done);
    for say in [true, false] {
        for by_record in [true, false] {
            let what = format!("say {say}, record {by_record}");
            let (fx, _) = Fx::behind_monitor(RunState::Blocked, &done).await;
            if by_record {
                fs::write(
                    fx.rex().join("status/b1.json.next"),
                    r#"{"records":[{"state":"blocked"}]}"#,
                )
                .unwrap();
            } else {
                fs::write(fx.rex().join("screen.b1.next"), &ask).unwrap();
            }
            if say {
                let out = ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
                assert_eq!(out.outcome, SayOutcome::Inboxed, "{what}");
            } else {
                fx.mail().await;
                fx.pass().await;
            }
            assert!(!fx.sent().contains("kept words"), "{what}: {}", fx.sent());
            assert!(fx.inbox().contains("kept words"), "{what}");
        }
    }
}

/// The owner starts to type between the first look and the paste.
#[tokio::test]
async fn a_draft_typed_after_the_first_look_behind_a_monitor_is_kept() {
    let done = monitor_screen("done");
    let draft = done.replacen("\u{276f} \n", "\u{276f} half a draft\n", 1);
    for say in [true, false] {
        let (fx, _) = Fx::behind_monitor(RunState::Blocked, &done).await;
        fs::write(fx.rex().join("screen.b1.next"), &draft).unwrap();
        if say {
            let out = ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
            assert_eq!(out.outcome, SayOutcome::Inboxed);
        } else {
            fx.mail().await;
            fx.pass().await;
        }
        assert!(!fx.sent().contains("kept words"), "{say}: {}", fx.sent());
        assert!(fx.inbox().contains("kept words"), "{say}");
    }
}

#[tokio::test]
async fn no_status_record_or_a_dialog_is_not_idle() {
    let (fx, _) = Fx::idle_with_mail().await;
    fs::remove_file(fx.rex().join("status/b1.json")).unwrap();
    fx.pass().await;
    // a permission dialog
    fx.program("blocked");
    fx.pass().await;
    fx.program("idle");
    fx.screen("b1", "Do you want to proceed?\n\u{276f} 1. Yes\n  2. No\n");
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert!(fx.inbox().contains("kept words"));
}

#[tokio::test]
async fn an_owner_draft_holds_the_message_until_the_box_is_empty() {
    let (fx, _) = Fx::idle_with_mail().await;
    fx.screen("b1", &screen_with("\u{276f} ", "\u{276f} half a draft"));
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert!(fx.inbox().contains("kept words"));
    fx.screen("b1", EMPTY_SCREEN);
    fx.pass().await;
    assert!(fx.sent().contains("kept words"), "{}", fx.sent());
    assert!(fx.inbox().is_empty());
}

/// ctrl+s sets a draft aside: the prompt row is empty, the draft is still there.
#[tokio::test]
async fn a_stashed_draft_holds_the_message() {
    let (fx, _) = Fx::idle_with_mail().await;
    let notice = "some output\n  draft stashed (ctrl+s to restore)\n";
    fx.screen("b1", &screen_with("some output\n\n", notice));
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert!(fx.inbox().contains("kept words"));
}

/// The owner starts to type between the first look and the paste.
#[tokio::test]
async fn the_pass_looks_at_the_input_box_again_before_the_paste() {
    let (fx, _) = Fx::idle_with_mail().await;
    let draft = screen_with("\u{276f} ", "\u{276f} half a draft");
    fs::write(fx.rex().join("screen.b1.next"), draft).unwrap();
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert!(fx.inbox().contains("kept words"));
}

/// The goal wait of `say` stops at the first screen Rex does not give.
#[tokio::test]
async fn a_hung_rex_is_not_polled_for_the_goal() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.to(&run, RunState::Blocked).await;
    fs::write(fx.rex().join("fail_capture_after_goal"), "").unwrap();
    ops::say(&fx.ctx, &fx.r("T-1"), "use option b")
        .await
        .unwrap();
    let failed = fs::read_to_string(fx.rex().join("failed.captures")).unwrap();
    assert_eq!(failed.lines().count(), 1, "{failed}");
}

/// The goal is set outside the run's lock: a relaunch meanwhile gets the message instead.
#[tokio::test]
async fn a_relaunch_during_the_goal_wait_of_a_say_gets_the_message_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.to(&run, RunState::Blocked).await;
    fs::write(fx.rex().join("hold_after_goal"), "").unwrap();
    let r = fx.r("T-1");
    let relaunch = async {
        let held = fx.rex().join("held.capture");
        while !held.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let o = Default::default();
        let launch = ops::relaunch(&fx.ctx, &r, true, false, &o);
        let release = async {
            while fx.launches(&run).await < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            fs::remove_file(fx.rex().join("hold_after_goal")).unwrap();
            fs::remove_file(fx.rex().join("hold.capture")).unwrap();
        };
        let (launched, ()) = tokio::join!(launch, release);
        if let Some(t) = launched.unwrap() {
            t.await.unwrap();
        }
    };
    let (said, ()) = tokio::join!(ops::say(&fx.ctx, &r, "use option b"), relaunch);
    said.unwrap();
    let told = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap_or_default();
    assert_eq!(told.matches("use option b").count(), 1, "{told}");
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.messages, 1, "the new worker got it");
}

#[tokio::test]
async fn a_dead_worker_is_not_relaunched_for_its_inbox() {
    let (fx, run) = Fx::idle_with_mail().await;
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert_eq!(fx.launches(&run).await, 1);
    assert!(fx.inbox().contains("kept words"));
}

#[tokio::test]
async fn a_failed_paste_keeps_the_inbox() {
    let (fx, _) = Fx::idle_with_mail().await;
    fs::write(fx.rex().join("fail_paste"), "").unwrap();
    fx.pass().await;
    assert!(fx.inbox().contains("kept words"));
    assert!(!fx.run_dir().join("inbox.delivered.md").exists());
    fs::remove_file(fx.rex().join("fail_paste")).unwrap();
    fx.pass().await;
    assert!(fx.sent().contains("kept words"), "{}", fx.sent());
}

#[tokio::test]
async fn a_pending_switch_or_relaunch_keeps_the_inbox_for_the_next_launch() {
    for pending in ["switch", "relaunch"] {
        let (fx, run) = Fx::idle_with_mail().await;
        match pending {
            "switch" => fx.store.set_switch_to(run.id, Some("b")).await.unwrap(),
            _ => fx
                .store
                .meta_set(&ops::relaunch_retry_key(run.id), "1 0")
                .await
                .unwrap(),
        }
        fx.pass().await;
        let out = ops::say(&fx.ctx, &fx.r("T-1"), "typed words")
            .await
            .unwrap();
        assert_eq!(out.outcome, SayOutcome::Inboxed, "{pending}");
        assert!(fx.sent().is_empty(), "{pending}: {}", fx.sent());
        let inbox = fx.inbox();
        assert!(
            inbox.contains("kept words") && inbox.contains("typed words"),
            "{pending}: {inbox}"
        );
    }
}

/// The switch of a blocked run waits for its answer: holding the answer would hold both.
#[tokio::test]
async fn a_blocked_run_with_a_pending_switch_still_gets_its_answer() {
    let (fx, run) = Fx::idle_with_mail().await;
    fx.to(&run, RunState::Blocked).await;
    fx.store.set_switch_to(run.id, Some("b")).await.unwrap();
    fx.pass().await;
    assert!(fx.sent().contains("kept words"), "{}", fx.sent());
}

#[tokio::test]
async fn a_usage_limited_run_is_skipped() {
    let (fx, run) = Fx::idle_with_mail().await;
    let later = fx.ctx.clock.now().as_second() + 600;
    fx.store
        .set_limited_until(run.id, Some(later))
        .await
        .unwrap();
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
}

/// A CI note that the move to review did not take out does not reopen the review.
#[tokio::test]
async fn a_left_over_ci_note_never_reopens_a_review() {
    let (fx, run) = Fx::idle_with_mail().await;
    let note = "\n## t manager\nCI is red\n";
    fs::write(fx.run_dir().join("inbox.md"), note).unwrap();
    let value = serde_json::json!({ "sha": "abc", "entries": [note] }).to_string();
    fx.store
        .meta_set(&format!("ci_note:{}", run.id), &value)
        .await
        .unwrap();
    fx.to(&run, RunState::Review).await;
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert_eq!(fx.state(&run).await, RunState::Review);
    assert!(fx.inbox().is_empty(), "{}", fx.inbox());
}

#[tokio::test]
async fn say_delivers_the_kept_text_then_the_new_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.screen("b1", "\u{273b} Working\u{2026}\n");
    ops::say(&fx.ctx, &fx.r("T-1"), "first words")
        .await
        .unwrap();
    fx.screen("b1", "some output\n\u{276f} \n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "second words")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    let sent = fx.sent();
    assert_eq!(sent.matches("first words").count(), 1, "{sent}");
    assert_eq!(sent.matches("second words").count(), 1, "{sent}");
    assert!(
        sent.find("first words") < sent.find("second words"),
        "{sent}"
    );
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.messages, 1, "one paste");
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.is_empty(), "{inbox}");
    let done = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
    assert_eq!(done.matches("first words").count(), 1, "{done}");
    assert_eq!(done.matches("second words").count(), 1, "{done}");
    ops::say(&fx.ctx, &fx.r("T-1"), "third words")
        .await
        .unwrap();
    assert_eq!(fx.sent().matches("first words").count(), 1, "{}", fx.sent());
}

#[tokio::test]
async fn text_appended_during_the_paste_stays_in_the_inbox() {
    let mut fx = Fx::new().await;
    fx.spawn("T-1").await;
    let inbox = fx.run_dir().join("inbox.md");
    fs::write(&inbox, "\n## then manager\nkept words\n").unwrap();
    fx.ctx.term = Arc::new(CaptureLog {
        inner: RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
            .with_env("FAKE_REX_DIR", fx.rex()),
        lines: Default::default(),
        grow: Some(inbox.clone()),
        remove: None,
    });
    ops::say(&fx.ctx, &fx.r("T-1"), "new words").await.unwrap();
    let left = fs::read_to_string(&inbox).unwrap();
    assert_eq!(left, "\n## now manager\nlate words\n");
    assert!(fx.sent().contains("kept words"), "{}", fx.sent());
}

/// A typed say always appends its text, also when the inbox holds it already or starts with it.
#[tokio::test]
async fn a_typed_say_is_never_taken_for_a_kept_one() {
    for (kept, new) in [
        (&["alpha", "bravo"][..], "alpha"),
        (&["stop\nafter the tests"][..], "stop"),
    ] {
        let fx = Fx::new().await;
        fx.spawn("T-1").await;
        fx.screen("b1", BUSY_SCREEN);
        for t in kept {
            ops::say(&fx.ctx, &fx.r("T-1"), t).await.unwrap();
        }
        fx.screen("b1", EMPTY_SCREEN);
        ops::say(&fx.ctx, &fx.r("T-1"), new).await.unwrap();
        let done = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
        assert!(done.ends_with(&format!("manager\n{new}\n")), "{done}");
        assert!(done.contains(kept[kept.len() - 1]), "{done}");
    }
}

#[tokio::test]
async fn a_slash_command_is_typed_alone_and_first() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.screen("b1", BUSY_SCREEN);
    ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
    fx.screen("b1", EMPTY_SCREEN);
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "/compact").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    assert!(fx.sent().contains("/compact"), "{}", fx.sent());
    assert!(!fx.sent().contains("kept words"), "{}", fx.sent());
    assert!(fx.inbox().contains("kept words"));
    assert!(!fx.inbox().contains("/compact"));
    fx.program("idle");
    fx.pass().await;
    assert!(fx.sent().contains("kept words"), "{}", fx.sent());
    assert!(fx.inbox().is_empty(), "{}", fx.inbox());
}

#[tokio::test]
async fn a_failed_paste_of_a_say_keeps_the_inbox() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.screen("b1", BUSY_SCREEN);
    ops::say(&fx.ctx, &fx.r("T-1"), "kept words").await.unwrap();
    fx.screen("b1", EMPTY_SCREEN);
    fs::write(fx.rex().join("fail_paste"), "").unwrap();
    ops::say(&fx.ctx, &fx.r("T-1"), "new words")
        .await
        .unwrap_err();
    assert!(fx.inbox().contains("kept words"), "{}", fx.inbox());
    assert!(!fx.run_dir().join("inbox.delivered.md").exists());
}

#[tokio::test]
async fn an_inbox_gone_during_the_paste_still_resumes_the_run() {
    let mut fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.to(&run, RunState::Blocked).await;
    let inbox = fx.run_dir().join("inbox.md");
    fs::write(&inbox, "\n## then manager\nkept words\n").unwrap();
    fx.ctx.term = Arc::new(CaptureLog {
        inner: RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
            .with_env("FAKE_REX_DIR", fx.rex()),
        lines: Default::default(),
        grow: None,
        remove: Some(inbox.clone()),
    });
    ops::say(&fx.ctx, &fx.r("T-1"), "new words").await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
}

/// Automatic text alone never unblocks a run.
#[tokio::test]
async fn a_blocked_run_is_not_unblocked_by_a_ci_note_alone() {
    let (fx, run) = Fx::idle_with_mail().await;
    let note = "\n## t manager\nCI is red\n";
    fs::write(fx.run_dir().join("inbox.md"), note).unwrap();
    let value = serde_json::json!({ "sha": "abc", "entries": [note] }).to_string();
    fx.store
        .meta_set(&format!("ci_note:{}", run.id), &value)
        .await
        .unwrap();
    fx.to(&run, RunState::Blocked).await;
    fx.pass().await;
    assert!(fx.sent().is_empty(), "{}", fx.sent());
    assert_eq!(fx.state(&run).await, RunState::Blocked);
    assert!(fx.inbox().contains("CI is red"));
    let beside = format!("{note}\n## t manager\nowner words\n");
    fs::write(fx.run_dir().join("inbox.md"), beside).unwrap();
    fx.pass().await;
    let sent = fx.sent();
    assert!(
        sent.contains("CI is red") && sent.contains("owner words"),
        "{sent}"
    );
    assert_eq!(fx.state(&run).await, RunState::Running);
}

#[tokio::test]
async fn say_idle_with_text_in_box_goes_to_inbox() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.screen("b1", "some output\n\u{276f} run the tests\n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "later please")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::Inboxed);
    assert_eq!(
        out.message,
        "the input box holds text (see `fleet peek T-1`): message saved to inbox"
    );
    assert!(fx.sent().is_empty(), "nothing typed: {}", fx.sent());
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.contains("later please"));
}

#[tokio::test]
async fn say_in_a_turn_says_busy_even_with_text_in_box() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fs::create_dir_all(fx.rex().join("status")).unwrap();
    fs::write(
        fx.rex().join("status/b1.json"),
        r#"{"records":[{"state":"working"}]}"#,
    )
    .unwrap();
    fx.screen("b1", "some output\n\u{276f} run the tests\n");
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "later please")
        .await
        .unwrap();
    assert_eq!(
        out.message,
        "busy: saved, delivered when the worker is idle"
    );
    assert!(fx.sent().is_empty(), "nothing typed: {}", fx.sent());
}

#[tokio::test]
async fn say_queued_saved() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    // queueing looked the session up
    fs::remove_file(fx.rex().join("calls.log")).unwrap();
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "read the spec")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::QueuedInbox);
    assert_eq!(out.message, "queued: message saved to inbox");
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.contains("read the spec"));
    assert!(fx.store.latest_launch(run.id).await.unwrap().is_none());
    assert!(fx.calls().is_empty(), "no rex call: {}", fx.calls());
}

/// A launch takes the inbox along under the run's lock, so a message waits for it.
#[tokio::test]
async fn say_writes_the_inbox_only_under_the_run_lock() {
    for state in ["queued", "busy", "dead"] {
        let fx = Fx::new().await;
        let run = match state {
            "queued" => fx.queue("T-1").await,
            _ => fx.spawn("T-1").await,
        };
        match state {
            "busy" => fx.screen("b1", "\u{273b} Working\u{2026}\n"),
            "dead" => fs::remove_file(fx.rex().join("alive/b1")).unwrap(),
            _ => {}
        }
        let inbox = || fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap_or_default();
        let lock = fx.ctx.run_locks.lock_for(run.id);
        let held = lock.lock().await;
        let r = fx.r("T-1");
        let mut say = std::pin::pin!(ops::say(&fx.ctx, &r, "later please"));
        let early = tokio::time::timeout(Duration::from_millis(500), &mut say).await;
        assert!(early.is_err(), "{state}");
        assert!(!inbox().contains("later please"), "{state}");
        drop(held);
        let said = tokio::time::timeout(Duration::from_secs(60), say).await;
        let out = said.expect("no deadlock").unwrap();
        let read = |f| fs::read_to_string(fx.run_dir().join(f)).unwrap_or_default();
        // a relaunch has moved it on to the new worker
        let kept = inbox() + &read("inbox.now.md") + &read("inbox.delivered.md");
        assert!(kept.contains("later please"), "{state}: {}", out.message);
    }
}

#[tokio::test]
async fn say_behind_a_relaunch_reaches_the_new_worker_once() {
    for state in ["queued", "busy", "dead"] {
        let fx = Fx::new().await;
        let (run, block) = match state {
            "queued" => (fx.queue("T-1").await, "b1"),
            _ => (fx.spawn("T-1").await, "b2"),
        };
        match state {
            "busy" => fx.screen("b1", "\u{273b} Working\u{2026}\n"),
            "dead" => fs::remove_file(fx.rex().join("alive/b1")).unwrap(),
            _ => {}
        }
        let lock = fx.ctx.run_locks.lock_for(run.id);
        let held = lock.lock().await;
        let r = fx.r("T-1");
        let o = SpawnOverrides::default();
        // both wait for the lock, the relaunch first
        let (relaunched, said, ()) = tokio::join!(
            ops::relaunch(&fx.ctx, &r, true, false, &o),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let say = ops::say(&fx.ctx, &r, "later please");
                tokio::time::timeout(Duration::from_secs(60), say).await
            },
            async {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                drop(held);
            }
        );
        relaunched.unwrap();
        let out = said.expect("no deadlock").unwrap();
        assert_eq!(out.outcome, SayOutcome::Typed, "{state}: {}", out.message);
        let sent = fx.sent();
        let typed: Vec<_> = sent
            .lines()
            .filter(|l| l.contains("later please"))
            .collect();
        assert_eq!(typed.len(), 1, "{state}: {sent}");
        assert!(
            typed[0].contains(&format!("\"{block}\"")),
            "{state}: {sent}"
        );
        let read = |f| fs::read_to_string(fx.run_dir().join(f)).unwrap_or_default();
        assert!(!read("inbox.md").contains("later please"), "{state}");
        let delivered = read("inbox.delivered.md");
        assert_eq!(delivered.matches("later please").count(), 1, "{state}");
    }
}

#[tokio::test]
async fn say_closed_refused() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let e = ops::say(&fx.ctx, &fx.r("T-1"), "hello").await.unwrap_err();
    assert_eq!(e.to_string(), "T-1 is closed");
}

#[tokio::test]
async fn say_dead_worker_inboxes_and_relaunches() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "are you there")
        .await
        .unwrap();
    assert_eq!(out.outcome, SayOutcome::InboxedRelaunched);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.n, 2);
    // the new launch read the inbox: it moved to the delivered log
    let delivered = fs::read_to_string(fx.run_dir().join("inbox.delivered.md")).unwrap();
    assert!(delivered.contains("are you there"));
}

#[tokio::test]
async fn peek_redacts() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    let secret = format!("ghp_{}", "a".repeat(20));
    fx.screen("b1", &format!("line one\ntoken {secret}\nline three\n"));
    let text = ops::peek(&fx.ctx, &fx.r("T-1"), 40).await.unwrap();
    assert!(
        text.contains("[redacted]") && !text.contains("ghp_"),
        "{text}"
    );
    let last = ops::peek(&fx.ctx, &fx.r("T-1"), 1).await.unwrap();
    assert_eq!(last, "line three");
}

#[tokio::test]
async fn stop_closes_with_stopped() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    ops::stop(&fx.ctx, &fx.r("T-1")).await.unwrap();
    let sent = fx.sent();
    assert_eq!(sent.matches("ctrl+c").count(), 1, "{sent}");
    assert_eq!(fx.state(&run).await, RunState::Closed);
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].verdict, Some(Verdict::Stopped));
    assert_eq!(outs[0].final_state, "running", "state before the stop");
    // the tab stays open, and its label says stopped
    assert!(fx.rex().join("alive/b1").exists());
    assert_eq!(
        fs::read_to_string(fx.rex().join("labels/w1")).unwrap(),
        "T-1 stopped"
    );
    assert!(!fx.calls().contains("close_window"));
}

async fn fail_run(fx: &Fx, run: &RunRow) {
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
}

#[tokio::test]
async fn relaunch_failed_adds_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    let t = ops::relaunch(
        &fx.ctx,
        &fx.r("T-1"),
        false,
        false,
        &SpawnOverrides {
            model: Some("opus".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    if let Some(t) = t {
        t.await.unwrap();
    }
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.n, 2);
    assert_eq!(l.window_id.as_deref(), Some("w2"));
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert!(fx.calls().contains(&format!("--env FLEET_LAUNCH={}", l.id)));
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().model.as_deref(),
        Some("opus")
    );
}

#[tokio::test]
async fn relaunch_exec_only_tightens() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    let o = SpawnOverrides {
        exec: Some("light".into()),
        ..Default::default()
    };
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &o)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().exec.as_str(),
        "light"
    );
    fail_run(&fx, &run).await;
    let o = SpawnOverrides {
        exec: Some("local".into()),
        ..Default::default()
    };
    let e = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &o)
        .await
        .expect_err("loosening is refused");
    assert!(e.to_string().contains("tighten"), "{e}");
}

#[tokio::test]
async fn relaunch_replace_books_relaunched() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let first = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    // running without --replace is refused
    assert!(
        ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &Default::default())
            .await
            .is_err()
    );
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert!(!fx.rex().join("alive/b1").exists(), "old window closed");
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].launch_id, first.id);
    assert_eq!(outs[0].verdict, Some(Verdict::Relaunched));
    assert_eq!(fx.store.latest_launch(run.id).await.unwrap().unwrap().n, 2);
}

#[tokio::test]
async fn relaunch_queued_is_started_from_its_row_never_booked() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    let o = SpawnOverrides {
        model: Some("haiku".into()),
        ..Default::default()
    };
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &o)
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert!(fx.store.list_outcomes(run.id).await.unwrap().is_empty());
    assert!(fx.calls().contains("haiku"));
}

#[tokio::test]
async fn relaunch_if_open_on_closed_is_silent() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let windows = fx.calls().matches("window new").count();
    assert!(
        ops::relaunch(&fx.ctx, &fx.r("T-1"), false, true, &Default::default())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(fx.calls().matches("window new").count(), windows);
    // without --if-open a closed run is an error
    assert!(
        ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &Default::default())
            .await
            .is_err()
    );
}

fn write_transcript(fx: &Fx, sid: &str) {
    let proj = fx.dir.path().join("claude/projects/-demo");
    fs::create_dir_all(&proj).unwrap();
    let (i, o) = LAUNCH_SID_TOKENS;
    fs::write(
        proj.join(format!("{sid}.jsonl")),
        format!(
            r#"{{"message":{{"id":"m1","usage":{{"input_tokens":{i},"output_tokens":{o},"cache_read_input_tokens":1,"cache_creation_input_tokens":2}}}}}}"#
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn close_books_tokens_once() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    write_transcript(&fx, &l.id);
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, Some("shipped"))
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 1);
    let o = &outs[0];
    assert_eq!(o.verdict, Some(Verdict::Pass));
    assert_eq!(o.note.as_deref(), Some("shipped"));
    assert_eq!(o.final_state, "running", "state before the close");
    let t = o.tokens.expect("tokens");
    assert_eq!(
        (t.input, t.output, t.cache_read, t.cache_write),
        (7, 11, 1, 2)
    );
    assert!(!fx.rex().join("alive/b1").exists(), "tab closed");
    // brief.md stays
    assert!(fx.run_dir().join("brief.md").exists());
    let again = ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap_err();
    assert_eq!(again.to_string(), "T-1 is closed");
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 1);
    let ended = fake_store::all_events(&fx.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "launch_ended")
        .count();
    assert_eq!(ended, 1);
}

#[tokio::test]
async fn close_default_verdict_is_unverified_and_closing_run_closes() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    // the worker's `done` leaves the run closing
    fx.store
        .transition(run.id, RunState::Closing, Cause::Worker, None)
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Unverified, None)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs[0].verdict, Some(Verdict::Unverified));
}

#[tokio::test]
async fn close_queued_cancels_and_books_nothing() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert!(fx.store.list_outcomes(run.id).await.unwrap().is_empty());
    // a queue pass starting it later opens nothing
    assert!(spawn::start(&fx.ctx, run.id).await.unwrap().is_none());
    assert!(!fx.calls().contains("window new"));
}

/// A spawn failure ends the launch as abandoned without an outcome row, then fails the run.
async fn abandon_launch_and_fail(fx: &Fx, run: &RunRow) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fx.store
        .end_launch(&l.id, Verdict::Abandoned, None)
        .await
        .unwrap();
    fail_run(fx, run).await;
}

#[tokio::test]
async fn close_failed_run_books_its_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    abandon_launch_and_fail(&fx, &run).await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Fail, None)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 1);
    assert_eq!(outs[0].verdict, Some(Verdict::Fail));
    assert_eq!(outs[0].final_state, "failed");
}

#[tokio::test]
async fn relaunch_books_an_abandoned_launch() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    abandon_launch_and_fail(&fx, &run).await;
    let first = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let t = ops::relaunch(
        &fx.ctx,
        &fx.r("T-1"),
        false,
        false,
        &SpawnOverrides::default(),
    )
    .await
    .unwrap();
    if let Some(t) = t {
        t.await.unwrap();
    }
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 1, "{outs:?}");
    assert_eq!(outs[0].launch_id, first.id);
    // the launch row says abandoned, so does its outcome
    assert_eq!(outs[0].verdict, Some(Verdict::Abandoned));
    assert_eq!(outs[0].final_state, "abandoned");
    let first_row = &fx.store.list_launches(run.id).await.unwrap()[0];
    assert_eq!(first_row.verdict, Some(Verdict::Abandoned));
}

#[tokio::test]
async fn stop_without_a_block_or_with_a_dead_one_still_closes() {
    let fx = Fx::new().await;
    // spawning, no launch yet
    let run = fx.queue("T-1").await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::Scheduler, None)
        .await
        .unwrap();
    ops::stop(&fx.ctx, &fx.r("T-1")).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert!(!fx.sent().contains("ctrl+c"));
    // dead block
    let fx = Fx::new().await;
    let run2 = fx.spawn("T-1").await;
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    ops::stop(&fx.ctx, &fx.r("T-1")).await.unwrap();
    assert_eq!(fx.state(&run2).await, RunState::Closed);
    assert!(!fx.sent().contains("ctrl+c"));
    assert_eq!(fx.store.list_outcomes(run2.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn close_books_every_launch_without_an_outcome() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    ops::relaunch(
        &fx.ctx,
        &fx.r("T-1"),
        true,
        false,
        &SpawnOverrides::default(),
    )
    .await
    .unwrap()
    .unwrap()
    .await
    .unwrap();
    // launch 1 is booked `relaunched` by the relaunch; add a third open one by hand
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let outs = fx.store.list_outcomes(run.id).await.unwrap();
    assert_eq!(outs.len(), 2, "{outs:?}");
}

#[tokio::test]
async fn say_footer_under_the_prompt_still_types() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.screen(
        "b1",
        "\u{2500}\u{2500}\u{2500}\u{2500}\n\u{276f}\u{a0}\n\u{2500}\u{2500}\u{2500}\u{2500}\n  \u{23f5}\u{23f5} bypass permissions on (shift+tab to cycle)\n",
    );
    let out = ops::say(&fx.ctx, &fx.r("T-1"), "go on").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed, "{}", out.message);
}

#[tokio::test]
async fn say_to_blocked_resets_the_goal_first() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r("T-1"), "use option b")
        .await
        .unwrap();
    let sent = fx.sent();
    let goal = sent.find("/goal ").expect(&sent);
    let msg = sent.find("use option b").expect(&sent);
    assert!(goal < msg, "{sent}");
}

#[tokio::test]
async fn peek_drops_blank_lines_before_the_tail() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    fx.screen("b1", "one\n\n\ntwo\n\n  \n");
    assert_eq!(
        ops::peek(&fx.ctx, &fx.r("T-1"), 2).await.unwrap(),
        "one\ntwo"
    );
}

#[tokio::test]
async fn close_redacts_logs() {
    let fx = Fx::new().await;
    fx.spawn("T-1").await;
    let secret = format!("ghp_{}", "b".repeat(24));
    let log = fx.run_dir().join("round.log");
    fs::write(&log, format!("start\nauth {secret}\nend\n")).unwrap();
    fs::write(fx.run_dir().join("notes.txt"), format!("keep {secret}")).unwrap();
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    let text = fs::read_to_string(&log).unwrap();
    assert!(
        text.contains("[redacted]") && !text.contains("ghp_"),
        "{text}"
    );
    assert!(text.contains("start") && text.contains("end"));
    // only *.log files are touched
    assert!(
        fs::read_to_string(fx.run_dir().join("notes.txt"))
            .unwrap()
            .contains("ghp_")
    );
}

#[tokio::test]
async fn unknown_run_is_not_found() {
    let fx = Fx::new().await;
    let e = ops::say(&fx.ctx, &fx.r("T-9"), "x").await.unwrap_err();
    assert!(matches!(e, fleet_orchestrator::Error::NotFound(_)));
}

// ---- through the CLI and a real fleetd, with the fake rex ----

use std::process::Stdio;
use std::time::{Duration, Instant};
use support::{Fleetd, TestEnv};

fn start_fleetd(env: &TestEnv, rexdir: &Path) -> Fleetd {
    let mut cmd = env.fleetd_command();
    cmd.env("PATH", std::env::var("PATH").unwrap())
        .env(
            "FLEET_REX_BIN",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", rexdir)
        .stderr(Stdio::null());
    support::start_daemon(cmd, env.socket_path(), support::WAIT)
}

fn git_project(env: &TestEnv) -> PathBuf {
    let root = env.temp.path().join("demo");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    fs::write(
        root.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix it\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    let ok = std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
    root
}

const DUP_SESSIONS: &str = r#"{"sessions":[{"session_id":"S-test","label":"test"},{"session_id":"S-a","label":"dup"},{"session_id":"S-b","label":"dup"}]}"#;

async fn prepare_with_session(
    fx: &Fx,
    ticket: &str,
    session: &str,
) -> fleet_orchestrator::Result<RunRow> {
    fs::write(fx.rex().join("sessions.json"), DUP_SESSIONS).unwrap();
    let mut p = fx.params("T-1");
    p.ticket = ticket.into();
    p.rex_session = Some(session.into());
    p.brief_path = Some(
        fx.project
            .root
            .join(".fleet/tickets/T-1.md")
            .display()
            .to_string(),
    );
    spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p).await
}

#[tokio::test]
async fn spawn_with_label_stores_the_session_id() {
    let fx = Fx::new().await;
    let run = prepare_with_session(&fx, "T-1", "test").await.unwrap();
    assert_eq!(run.rex_session.as_deref(), Some("S-test"));
    let stored = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(stored.rex_session.as_deref(), Some("S-test"));
}

#[tokio::test]
async fn spawn_refuses_an_ambiguous_or_unknown_label() {
    let fx = Fx::new().await;
    let e = prepare_with_session(&fx, "T-1", "dup")
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("\"dup\"") && e.contains("S-a") && e.contains("S-b"),
        "{e}"
    );
    let e = prepare_with_session(&fx, "T-1", "nope")
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("\"nope\"") && e.contains("test (S-test)"), "{e}");
    let runs = fx.store.list_runs(Default::default()).await.unwrap();
    assert!(runs.is_empty(), "{runs:?}");
}

#[tokio::test]
async fn spawn_resolves_a_configured_label_before_storing() {
    let fx = Fx::with(|c| c.rex_session = Some("test".into())).await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    assert_eq!(run.rex_session.as_deref(), Some("S-test"));
}

#[tokio::test]
async fn startup_resolves_stored_labels_and_leaves_the_unknown_ones() {
    let fx = Fx::new().await;
    let known = fx.queue("T-1").await;
    let unknown = prepare_with_session(&fx, "T-2", "S-test").await.unwrap();
    fx.store
        .set_run_rex_session(known.id, "test")
        .await
        .unwrap();
    fx.store
        .set_run_rex_session(unknown.id, "gone")
        .await
        .unwrap();
    fleet_orchestrator::reconcile::resolve_sessions(&fx.ctx)
        .await
        .unwrap();
    let get = async |id| fx.store.get_run(id).await.unwrap().rex_session;
    assert_eq!(get(known.id).await.as_deref(), Some("S-test"));
    assert_eq!(get(unknown.id).await.as_deref(), Some("gone"));
}

/// An open run stored without a session, as 0.5.2 stored auto-started and review runs.
async fn without_session(fx: &Fx, ticket: &str) -> i64 {
    let mut p = fx.params("T-1");
    p.ticket = ticket.into();
    p.rex_session = None;
    p.brief_path = Some(
        fx.project
            .root
            .join(".fleet/tickets/T-1.md")
            .display()
            .to_string(),
    );
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    assert_eq!(run.rex_session, None);
    run.id
}

#[tokio::test]
async fn startup_resolves_the_configured_label_for_runs_without_a_session() {
    let mut fx = Fx::new().await;
    fs::write(fx.rex().join("sessions.json"), DUP_SESSIONS).unwrap();
    let id = without_session(&fx, "T-1").await;
    for (label, want) in [
        (None, None),
        (Some("nope"), None),
        (Some("dup"), None),
        (Some("test"), Some("S-test")),
    ] {
        let mut cfg = fx.cfg.clone();
        cfg.rex_session = label.map(str::to_string);
        fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
        fleet_orchestrator::reconcile::resolve_sessions(&fx.ctx)
            .await
            .unwrap();
        let got = fx.store.get_run(id).await.unwrap().rex_session;
        assert_eq!(got.as_deref(), want, "label {label:?}");
    }
}

/// An open run of the project `demo` with no session, written before fleetd starts.
fn seed_run_without_session(env: &TestEnv, root: &Path) {
    let db = env.paths().db_path;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = TursoStore::open(&db, Arc::new(SystemClock)).await.unwrap();
        store
            .upsert_project(&Project {
                name: "demo".into(),
                root: root.to_owned(),
            })
            .await
            .unwrap();
        store
            .insert_run(NewRun {
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: env.temp.path().join("seeded"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
                requires: Vec::new(),
            })
            .await
            .unwrap();
    });
}

fn listed_session(env: &TestEnv) -> Option<String> {
    let mut c = Client::connect(&env.paths()).unwrap();
    let all = ListParams {
        project: None,
        all: false,
    };
    let runs: Vec<RunView> = c.call("ls", &all).unwrap();
    runs.into_iter().next().unwrap().rex_session
}

fn wait_for_session(env: &TestEnv, want: &str) {
    let end = Instant::now() + support::WAIT;
    while listed_session(env).as_deref() != Some(want) {
        assert!(Instant::now() < end, "session: {:?}", listed_session(env));
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn fleetd_start_reads_the_project_config_for_runs_without_a_session() {
    let env = TestEnv::new();
    let root = git_project(&env);
    fs::write(root.join(".fleet.toml"), "rex_session = \"test\"\n").unwrap();
    let rexdir = env.temp.path().join("fakerex");
    fs::create_dir_all(&rexdir).unwrap();
    seed_run_without_session(&env, &root);
    let _d = start_fleetd(&env, &rexdir);
    wait_for_session(&env, "S-test");
}

#[test]
fn fleetd_resolves_session_labels_once_rex_answers() {
    let env = TestEnv::new();
    let root = git_project(&env);
    fs::write(root.join(".fleet.toml"), "rex_session = \"test\"\n").unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[timers]\ntick = \"100ms\"\n",
    )
    .unwrap();
    let rexdir = env.temp.path().join("fakerex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::write(rexdir.join("down"), "").unwrap();
    seed_run_without_session(&env, &root);
    let _d = start_fleetd(&env, &rexdir);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(listed_session(&env), None);
    fs::remove_file(rexdir.join("down")).unwrap();
    wait_for_session(&env, "S-test");
}

#[tokio::test]
async fn close_reports_a_tab_it_could_not_close() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fs::write(fx.rex().join("fail"), "1").unwrap();
    let left = ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(
        left.as_deref().map(|t| t.starts_with("w1")),
        Some(true),
        "{left:?}"
    );
    assert_eq!(fx.state(&run).await, RunState::Closed);
}

#[test]
fn cli_close_says_when_the_tab_stays_open() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    // the host's real disk, memory and load must not hold the run
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nmin_disk_gb = 0\nreserve_gb = 0\nper_worker_gb = 0\nmax_load_ratio = 1000\n",
    )
    .unwrap();
    let root = git_project(&env);
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    fleet(&["spawn", "T-1", "--session", "test"])
        .assert()
        .success();
    let wait = Instant::now() + support::WAIT;
    while fleet(&["state", "T-1"]).output().unwrap().stdout != b"running\n" {
        assert!(Instant::now() < wait, "not running");
        std::thread::sleep(Duration::from_millis(50));
    }
    fs::write(rexdir.join("fail"), "1").unwrap();
    fleet(&["close", "T-1", "--verdict", "pass"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("closed T-1").and(predicates::str::contains("w1")));
    fleet(&["state", "T-1"])
        .assert()
        .success()
        .stdout("closed\n");
}

#[test]
fn cli_close_say_state_round_trip() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    let root = git_project(&env);
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    fleet(&["spawn", "T-1", "--session", "S-test"])
        .assert()
        .success();
    // queued, spawning or running: all close
    let wait = Instant::now() + Duration::from_secs(5);
    while Instant::now() < wait {
        let out = fleet(&["state", "T-1"]).output().unwrap();
        if String::from_utf8_lossy(&out.stdout).trim() == "running" {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    fleet(&["close", "T-1", "--verdict", "pass"])
        .assert()
        .success()
        .stdout(predicates::str::contains("closed T-1"));
    fleet(&["state", "T-1"])
        .assert()
        .success()
        .stdout("closed\n");
    fleet(&["close", "T-1"])
        .assert()
        .success()
        .stdout(predicates::str::contains("already closed"));
    fleet(&["say", "T-1", "hello", "there"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("T-1 is closed"));
    fleet(&["say", "T-9", "hello"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("no run T-9"));
    fleet(&["dir", "T-1"])
        .assert()
        .success()
        .stdout(predicates::str::contains("work-1"));
    fleet(&["ls"]).assert().success().stdout("");
    fleet(&["ls", "--all"])
        .assert()
        .success()
        .stdout(predicates::str::contains("T-1").and(predicates::str::contains("closed")));
    let out = fleet(&["ls", "--all", "--json"]).output().unwrap();
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v[0]["state"], "closed");
}

use predicates::prelude::PredicateBooleanExt;

#[test]
fn cli_say_queued_is_saved() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nhard_max = 0\n",
    )
    .unwrap();
    let root = git_project(&env);
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    fleet(&["spawn", "T-1", "--session", "S-test"])
        .assert()
        .success();
    fleet(&["say", "T-1", "read", "the", "spec"])
        .assert()
        .code(0)
        .stdout("queued: message saved to inbox\n");
    fleet(&["state", "T-1"])
        .assert()
        .success()
        .stdout("queued\n");
}

/// The daemon's slot gate over a test fixture: one real queue pass on a machine with `slots`.
struct Gate<'a> {
    fx: &'a Fx,
    slots: u32,
    recent: RecentSpawns,
}

impl<'a> Gate<'a> {
    fn new(fx: &'a Fx, slots: u32) -> Gate<'a> {
        let recent = RecentSpawns::default();
        Gate { fx, slots, recent }
    }

    async fn pass(&self, spawner: &dyn Spawner) -> fleet_orchestrator::Result<Vec<i64>> {
        let mut machine = self.fx.cfg.capacity.clone();
        machine.hard_max = self.slots;
        let cfg = self.fx.cfg.clone();
        let report = pass_with(
            &*self.fx.store,
            &Idle,
            &move |_| cfg.clone(),
            &SystemClock,
            spawner,
            &machine,
            &self.recent,
            &NoHosts,
            &|_| None,
        )
        .await?;
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        Ok(report.started)
    }

    /// `fleet relaunch` with no `--force`; `Some` is why the run waits.
    async fn relaunch(&self, ticket: &str, replace: bool, o: &SpawnOverrides) -> Option<String> {
        let fx = self.fx;
        let r = fx.r(ticket);
        let done = ops::relaunch_gated(&fx.ctx, &r, replace, false, o, false, None, Some(self))
            .await
            .unwrap();
        if let Some(t) = done.trust {
            t.await.unwrap();
        }
        done.queued
    }
}

#[async_trait::async_trait]
impl SlotGate for Gate<'_> {
    async fn claim(&self, run: i64) -> fleet_orchestrator::Result<bool> {
        let asked = Asked::new(&self.fx.ctx, run, ops::ASKED);
        let pass = self.pass(&asked).await;
        if asked.claimed() {
            return Ok(true);
        }
        pass.map(|_| false)
    }
}

struct Idle;

impl Sampler for Idle {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(SystemSample {
            free_gb: 100.0,
            ncpu: 8,
            disk_free_gb: 100.0,
            pressure: Pressure::Normal,
            thermal: Thermal::Nominal,
            ..Default::default()
        })
    }
}

fn second_ticket(fx: &Fx) {
    fs::write(
        fx.project.root.join(".fleet/tickets/T-2.md"),
        "---\nid: T-2\ntitle: Second\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
}

async fn launches(fx: &Fx, run: &RunRow) -> usize {
    fx.store.list_launches(run.id).await.unwrap().len()
}

/// The notes of the state changes of a run that carry one.
async fn state_notes(fx: &Fx, run: &RunRow) -> Vec<String> {
    let filter = EventFilter {
        run_id: Some(run.id),
        kind: Some("state_changed".into()),
        ..Default::default()
    };
    let events = fx.store.events_after(0, filter, 100).await.unwrap();
    events
        .iter()
        .filter_map(|e| e.payload.as_ref()?["note"].as_str().map(str::to_owned))
        .collect()
}

#[tokio::test]
async fn relaunch_with_no_free_slot_waits_and_starts_when_one_frees() {
    let fx = Fx::new().await;
    second_ticket(&fx);
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    let other = fx.spawn("T-2").await;
    let gate = Gate::new(&fx, 1);
    let o = SpawnOverrides {
        model: Some("opus".into()),
        ..Default::default()
    };
    let why = gate.relaunch("T-1", false, &o).await.expect("queued");
    assert!(!why.is_empty());
    let queued = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(queued.state, RunState::Queued);
    assert_eq!(queued.model.as_deref(), Some("opus"), "flags are kept");
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert_eq!(status, "queued\n");
    assert_eq!(launches(&fx, &run).await, 1);
    assert_eq!(gate.pass(&fx.ctx).await.unwrap(), Vec::<i64>::new());

    fail_run(&fx, &other).await;
    assert_eq!(gate.pass(&fx.ctx).await.unwrap(), vec![run.id]);
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(launches(&fx, &run).await, 2);
}

/// A queued run that is relaunched with no slot stays queued, with its new flags.
#[tokio::test]
async fn relaunch_of_a_queued_run_keeps_the_new_flags() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    let gate = Gate::new(&fx, 0);
    let o = SpawnOverrides {
        effort: Some("high".into()),
        ..Default::default()
    };
    assert!(gate.relaunch("T-1", false, &o).await.is_some());
    let queued = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(queued.state, RunState::Queued);
    assert_eq!(queued.effort.as_deref(), Some("high"));
    assert_eq!(launches(&fx, &run).await, 0);
}

#[tokio::test]
async fn relaunch_of_a_live_run_at_the_limit_keeps_its_slot() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let gate = Gate::new(&fx, 1);
    let why = gate.relaunch("T-1", true, &Default::default()).await;
    assert_eq!(why, None);
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(launches(&fx, &run).await, 2);
}

/// A run in review holds no slot: replacing its worker waits like a new start, old tab closed.
#[tokio::test]
async fn relaunch_of_a_run_in_review_waits_for_a_slot() {
    let fx = Fx::new().await;
    second_ticket(&fx);
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.spawn("T-2").await;
    let gate = Gate::new(&fx, 1);
    assert!(
        gate.relaunch("T-1", true, &Default::default())
            .await
            .is_some()
    );
    assert_eq!(fx.state(&run).await, RunState::Queued);
    let last = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(last.ended_at.is_some(), "the old tab is closed");
}

#[tokio::test]
async fn two_relaunches_with_one_free_slot_start_one() {
    let fx = Fx::new().await;
    second_ticket(&fx);
    let one = fx.spawn("T-1").await;
    fail_run(&fx, &one).await;
    let two = fx.spawn("T-2").await;
    fail_run(&fx, &two).await;
    let gate = Gate::new(&fx, 1);
    assert_eq!(gate.relaunch("T-1", false, &Default::default()).await, None);
    let why = gate.relaunch("T-2", false, &Default::default()).await;
    assert!(why.is_some());
    assert_eq!(fx.state(&one).await, RunState::Running);
    assert_eq!(fx.state(&two).await, RunState::Queued);
    let notes = state_notes(&fx, &one).await;
    assert!(notes.iter().any(|n| n == ops::ASKED), "{notes:?}");
}

#[tokio::test]
async fn forced_relaunch_starts_over_the_limit_and_says_who_asked() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    let (r, o) = (fx.r("T-1"), SpawnOverrides::default());
    let done = ops::relaunch_gated(&fx.ctx, &r, false, false, &o, true, None, None)
        .await
        .unwrap();
    assert_eq!(done.queued, None);
    assert_eq!(fx.state(&run).await, RunState::Running);
    let notes = state_notes(&fx, &run).await;
    assert!(notes.iter().any(|n| n == ops::ASKED), "{notes:?}");
}

/// No worker slot at all: `relaunch` waits in the queue, `spawn --force` and
/// `relaunch --force` start.
#[test]
fn cli_relaunch_waits_for_a_slot_and_force_starts() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nhard_max = 0\nlight_max = 0\n",
    )
    .unwrap();
    let root = git_project(&env);
    fs::write(
        root.join(".fleet/tickets/T-2.md"),
        "---\nid: T-2\ntitle: Fix it too\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    let running = |ticket: &str| {
        for _ in 0..600 {
            let out = fleet(&["state", ticket]).output().unwrap().stdout;
            if out.starts_with(b"running") || out.starts_with(b"working") {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        false
    };
    fleet(&["spawn", "T-1", "--session", "S-test"])
        .assert()
        .success();
    let out = fleet(&["relaunch", "T-1"]).assert().success();
    let said = String::from_utf8_lossy(&out.get_output().stdout).into_owned();
    assert!(said.starts_with("queued T-1: waiting: "), "{said}");
    assert!(!said.contains("waiting: waiting:"), "{said}");
    fleet(&["state", "T-1"])
        .assert()
        .success()
        .stdout("queued\n");
    fleet(&["relaunch", "T-1", "--force"])
        .assert()
        .success()
        .stdout("relaunched T-1\n");
    assert!(running("T-1"));
    fleet(&["spawn", "T-2", "--session", "S-test", "--force"])
        .assert()
        .success();
    assert!(running("T-2"), "spawn --force starts over the limit");
}

/// The reply to `spawn --force` does not wait for the tab: a launch slower than the CLI's read
/// timeout still ends in exit 0, and one that fails later shows in the run's state.
#[test]
fn cli_forced_spawn_replies_before_a_slow_launch_ends() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nhard_max = 0\nlight_max = 0\n",
    )
    .unwrap();
    let root = git_project(&env);
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    let hold = rexdir.join("hold.window.new");
    fs::write(&hold, "").unwrap();
    let out = fleet(&["spawn", "T-1", "--session", "S-test", "--force"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let view: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(view["ticket"], "T-1");
    fs::write(rexdir.join("window.refused"), "").unwrap();
    fs::remove_file(&hold).unwrap();
    let mut state = Vec::new();
    for _ in 0..600 {
        state = fleet(&["state", "T-1"]).output().unwrap().stdout;
        if state.starts_with(b"failed") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(
        state.starts_with(b"failed"),
        "{}",
        String::from_utf8_lossy(&state)
    );
}

/// fleetd with no worker slot and a queued T-1; `relaunch --force` of it starts at once. Its
/// tab is held in `window new`, and fleetd answers after 200 ms of that.
struct SlowRelaunch {
    env: TestEnv,
    rexdir: PathBuf,
    root: PathBuf,
    _d: Fleetd,
}

impl SlowRelaunch {
    fn new() -> SlowRelaunch {
        let env = TestEnv::new();
        let rexdir = env.temp.path().join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        fs::create_dir_all(env.temp.path().join("config")).unwrap();
        fs::write(
            env.temp.path().join("config/config.toml"),
            "[capacity]\nhard_max = 0\nlight_max = 0\n",
        )
        .unwrap();
        let root = git_project(&env);
        let mut cmd = env.fleetd_command();
        cmd.env("PATH", std::env::var("PATH").unwrap())
            .env(
                "FLEET_REX_BIN",
                Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            )
            .env("FAKE_REX_DIR", &rexdir)
            .env("FLEET_TEST_LAUNCH_WAIT_MS", "200")
            .stderr(Stdio::null());
        let d = support::start_daemon(cmd, env.socket_path(), support::WAIT);
        let me = SlowRelaunch {
            env,
            rexdir,
            root,
            _d: d,
        };
        me.fleet(&["spawn", "T-1", "--session", "S-test"])
            .assert()
            .success();
        fs::write(me.rexdir.join("hold.window.new"), "").unwrap();
        me
    }

    fn fleet(&self, args: &[&str]) -> assert_cmd::Command {
        let mut c = self.env.fleet(args);
        c.current_dir(&self.root)
            .env("PATH", std::env::var("PATH").unwrap())
            // far below the hold: an answer that waits for the launch never makes it
            .timeout(std::time::Duration::from_secs(20));
        c
    }

    fn release(&self) {
        fs::remove_file(self.rexdir.join("hold.window.new")).unwrap();
    }

    fn state_becomes(&self, want: &str) -> String {
        let mut state = String::new();
        for _ in 0..600 {
            let out = self.fleet(&["state", "T-1"]).output().unwrap().stdout;
            state = String::from_utf8_lossy(&out).into_owned();
            if state.starts_with(want) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        state
    }

    fn windows(&self) -> usize {
        fs::read_to_string(self.rexdir.join("calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }
}

const LAUNCHING: &str = "launching T-1, see fleet peek/ls\n";

#[test]
fn cli_relaunch_answers_launching_and_starts_one_launch() {
    let t = SlowRelaunch::new();
    t.fleet(&["relaunch", "T-1", "--force"])
        .assert()
        .success()
        .stdout(LAUNCHING);
    t.fleet(&["relaunch", "T-1"])
        .assert()
        .success()
        .stdout(LAUNCHING);
    // a flag cannot join a launch under way, and is not swallowed
    for flag in ["--force", "--replace"] {
        let out = t.fleet(&["relaunch", "T-1", flag]).assert().failure();
        let err = String::from_utf8_lossy(&out.get_output().stderr).into_owned();
        assert!(err.contains("try again in a moment"), "{err}");
    }
    // overrides cannot join a launch under way
    let out = t
        .fleet(&["relaunch", "T-1", "--force", "--model", "other"])
        .assert()
        .failure();
    let err = String::from_utf8_lossy(&out.get_output().stderr).into_owned();
    assert!(err.contains("try again in a moment"), "{err}");
    // refused at once, launch or no launch
    t.fleet(&["relaunch", "T-9"]).assert().failure();
    t.release();
    let state = t.state_becomes("running");
    assert!(state.starts_with("running"), "{state}");
    assert_eq!(t.windows(), 1);
}

#[test]
fn cli_relaunch_that_fails_after_the_answer_fails_the_run() {
    let t = SlowRelaunch::new();
    t.fleet(&["relaunch", "T-1", "--force"])
        .assert()
        .success()
        .stdout(LAUNCHING);
    fs::write(t.rexdir.join("window.refused"), "").unwrap();
    t.release();
    let state = t.state_becomes("failed");
    assert!(state.starts_with("failed"), "{state}");
    // the event and the manager's notice, as for any failed launch
    let out = t.fleet(&["events", "--project", "demo"]).assert().success();
    let events = String::from_utf8_lossy(&out.get_output().stdout).into_owned();
    assert!(events.contains("spawn failed"), "{events}");
    assert!(events.contains("NEEDS_OWNER T-1"), "{events}");
}

/// One slot, held by a launch that the queue pass is still busy with.
#[test]
fn cli_relaunch_behind_a_held_pass_answers_queued() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nhard_max = 1\nlight_max = 0\nreserve_gb = 0.0\nper_worker_gb = 0.01\n\
         max_load_ratio = 1000.0\nmin_disk_gb = 0.0\n",
    )
    .unwrap();
    let root = git_project(&env);
    fs::write(
        root.join(".fleet/tickets/T-2.md"),
        "---\nid: T-2\ntitle: Fix it too\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    let mut cmd = env.fleetd_command();
    cmd.env("PATH", std::env::var("PATH").unwrap())
        .env(
            "FLEET_REX_BIN",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", &rexdir)
        .env("FLEET_TEST_LAUNCH_WAIT_MS", "200")
        .stderr(Stdio::null());
    let d = support::start_daemon(cmd, env.socket_path(), support::WAIT);
    let t = SlowRelaunch {
        env,
        rexdir,
        root,
        _d: d,
    };
    let state = |ticket: &str, want: &str| {
        let mut state = String::new();
        for _ in 0..600 {
            let out = t.fleet(&["state", ticket]).output().unwrap().stdout;
            state = String::from_utf8_lossy(&out).into_owned();
            if state.starts_with(want) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(state.starts_with(want), "{ticket}: {state}, not {want}");
    };
    // T-2 has failed and holds no slot
    fs::write(t.rexdir.join("window.refused"), "").unwrap();
    t.fleet(&["spawn", "T-2", "--session", "S-test"])
        .assert()
        .success();
    state("T-2", "failed");
    fs::remove_file(t.rexdir.join("window.refused")).unwrap();
    fs::write(t.rexdir.join("hold.window.new"), "").unwrap();
    let before = t.windows();
    t.fleet(&["spawn", "T-1", "--session", "S-test"])
        .assert()
        .success();
    for _ in 0..600 {
        if t.windows() > before {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert_eq!(t.windows(), before + 1);
    let queued = || {
        let out = t.fleet(&["relaunch", "T-2"]).assert().success();
        let said = String::from_utf8_lossy(&out.get_output().stdout).into_owned();
        assert!(said.starts_with("queued T-2: waiting"), "{said}");
    };
    queued();
    for flag in ["--force", "--replace"] {
        let out = t.fleet(&["relaunch", "T-2", flag]).assert().failure();
        let err = String::from_utf8_lossy(&out.get_output().stderr).into_owned();
        assert!(err.contains("try again in a moment"), "{err}");
    }
    queued();
    t.release();
    state("T-1", "running");
    state("T-2", "queued");
    assert_eq!(t.windows(), before + 1);
    // the pass is over: a forced one starts
    for _ in 0..100 {
        let ok = t.fleet(&["relaunch", "T-2", "--force"]).output().unwrap();
        if ok.status.success() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    state("T-2", "running");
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

async fn relaunch_with(fx: &Fx, exec: &str) -> fleet_orchestrator::Result<()> {
    let o = SpawnOverrides {
        exec: Some(exec.into()),
        ..Default::default()
    };
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &o).await? {
        t.await.unwrap();
    }
    Ok(())
}

#[tokio::test]
async fn relaunch_remote_validates_and_clears_host() {
    let fx = Fx::with(|c| c.hosts.push(vm_host())).await;
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    let e = relaunch_with(&fx, "remote:nope").await.unwrap_err();
    assert!(
        e.to_string().contains("no [[hosts]] entry named nope"),
        "{e}"
    );
    assert_eq!(fx.store.get_run(run.id).await.unwrap().exec_host, None);
    relaunch_with(&fx, "remote:vm").await.unwrap();
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.exec.as_str(), "remote");
    assert_eq!(got.exec_host.as_deref(), Some("vm"));
    let rd = std::path::Path::new(&got.run_dir);
    let g: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(rd.join("guard.json")).unwrap()).unwrap();
    assert_eq!(g["host"], "vm");
    assert!(fx.calls().contains("--env FLEET_HOST=vm"));
    fail_run(&fx, &run).await;
    relaunch_with(&fx, "light").await.unwrap();
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.exec.as_str(), "light");
    assert_eq!(got.exec_host, None);
}

/// A review run for T-1 whose stored state no longer parses, so cancelling it fails.
async fn corrupt_review_run(fx: &Fx) {
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::store::NewRun;
    fx.store
        .insert_run(NewRun {
            requires: Vec::new(),
            project: "demo".into(),
            ticket: "T-1".into(),
            kind: RunKind::Review,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir: "/r/T-1/review-1".into(),
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
        })
        .await
        .unwrap();
    let raw = fx.store.raw_connection().unwrap();
    raw.execute("UPDATE runs SET state='bogus' WHERE kind='review'", ())
        .await
        .unwrap();
}

#[tokio::test]
async fn stop_finishes_when_the_review_run_cannot_be_cancelled() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    corrupt_review_run(&fx).await;
    ops::stop(&fx.ctx, &fx.r("T-1")).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert_eq!(
        fs::read_to_string(fx.rex().join("labels/w1")).unwrap(),
        "T-1 stopped"
    );
}

#[tokio::test]
async fn close_finishes_when_the_review_run_cannot_be_cancelled() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    corrupt_review_run(&fx).await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert!(fx.calls().contains("close_window"), "the tab closes");
}

/// Delegates to the fake-rex terminal and records the line count of every capture.
struct CaptureLog {
    inner: RexCli,
    lines: std::sync::Mutex<Vec<u32>>,
    /// Gets a late note while a paste is on its way.
    grow: Option<PathBuf>,
    /// Is deleted while a paste is on its way.
    remove: Option<PathBuf>,
}

#[async_trait::async_trait]
impl fleet_orchestrator::rex::Terminal for CaptureLog {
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
        self.inner.close_window(s, w).await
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
        self.lines.lock().unwrap().push(n);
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
        self.inner.paste(s, b, t).await?;
        if let Some(p) = &self.grow {
            let mut all = fs::read_to_string(p).unwrap_or_default();
            all.push_str("\n## now manager\nlate words\n");
            fs::write(p, all).unwrap();
        }
        // not with the /goal, which is pasted before the inbox is read
        if let Some(p) = &self.remove
            && !t.starts_with("/goal")
        {
            fs::remove_file(p).unwrap();
        }
        Ok(())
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

#[tokio::test]
async fn say_captures_sixty_lines_for_the_goal_baseline() {
    let mut fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
        .await
        .unwrap();
    let log = Arc::new(CaptureLog {
        inner: RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
            .with_env("FAKE_REX_DIR", fx.rex()),
        lines: Default::default(),
        grow: None,
        remove: None,
    });
    fx.ctx.term = log.clone();
    ops::say(&fx.ctx, &fx.r("T-1"), "use option b")
        .await
        .unwrap();
    let lines = log.lines.lock().unwrap().clone();
    assert!(!lines.is_empty());
    assert!(lines.iter().all(|n| *n == 60), "{lines:?}");
}

/// A dead worker the liveness pass put back in the queue: it has a launch to book.
async fn requeued(fx: &Fx) -> fleet_orchestrator::store::RunRow {
    let run = fx.spawn("T-1").await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, None)
        .await
        .unwrap();
    fx.store
        .transition(run.id, RunState::Queued, Cause::Relaunch, None)
        .await
        .unwrap();
    run
}

#[tokio::test]
async fn a_failed_booking_of_a_requeued_close_never_leaves_a_launchable_run() {
    let fx = Fx::new().await;
    let run = requeued(&fx).await;
    fx.store
        .raw_connection()
        .unwrap()
        .execute("DROP TABLE outcomes", ())
        .await
        .unwrap();
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Abandoned, None)
        .await
        .unwrap_err();
    assert_ne!(
        fx.state(&run).await,
        RunState::Queued,
        "the queue must never launch a run the owner asked to close"
    );
}

#[tokio::test]
async fn closing_a_requeued_run_keeps_the_cancelled_status() {
    let fx = Fx::new().await;
    let run = requeued(&fx).await;
    ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Abandoned, None)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert_eq!(
        fs::read_to_string(fx.run_dir().join("status")).unwrap(),
        "closed\ncancelled\n"
    );
    assert_eq!(fx.store.list_outcomes(run.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn manual_relaunch_refused_while_no_spawn_unless_forced() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    fail_run(&fx, &run).await;
    fx.store
        .meta_set(
            fleet_orchestrator::queue::NO_SPAWN_KEY,
            "battery 19% (no spawn)",
        )
        .await
        .unwrap();
    let e = ops::relaunch_manual(
        &fx.ctx,
        &fx.r("T-1"),
        false,
        false,
        &Default::default(),
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(e.contains("battery 19% (no spawn)"), "{e}");
    assert_eq!(fx.state(&run).await, RunState::Failed);
    if let Some(t) = ops::relaunch_manual(
        &fx.ctx,
        &fx.r("T-1"),
        false,
        false,
        &Default::default(),
        true,
    )
    .await
    .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(fx.state(&run).await, RunState::Running);
}

/// The session of a placed run is its host's: the local Rex is never asked for it.
#[tokio::test]
async fn resolve_sessions_leaves_placed_runs_alone() {
    let mut fx = Fx::new().await;
    fs::write(fx.rex().join("sessions.json"), DUP_SESSIONS).unwrap();
    let labelled = fx.queue("T-1").await;
    let bare = without_session(&fx, "T-2").await;
    assert!(fx.store.place_run(labelled.id, Some("vm")).await.unwrap());
    assert!(fx.store.place_run(bare, Some("vm")).await.unwrap());
    fx.store
        .set_run_rex_session(labelled.id, "test")
        .await
        .unwrap();
    let mut cfg = fx.cfg.clone();
    cfg.rex_session = Some("test".into());
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    fleet_orchestrator::reconcile::resolve_sessions(&fx.ctx)
        .await
        .unwrap();
    let get = async |id| fx.store.get_run(id).await.unwrap().rex_session;
    assert_eq!(get(labelled.id).await.as_deref(), Some("test"));
    assert_eq!(get(bare).await, None);
}

/// `spawn --host <worker>` never resolves a label on the local Rex.
#[tokio::test]
async fn spawn_for_a_worker_host_keeps_the_label() {
    let fx = Fx::with(|c| {
        c.rex_session = Some("hub-only".into());
        c.requires.hosts = Some(vec!["vm".into()]);
        let mut h = vm_host();
        h.role = config::HostRole::Worker;
        c.hosts.push(h);
    })
    .await;
    for (given, want) in [(None, None), (Some("there"), Some("there"))] {
        let mut p = fx.params("T-1");
        p.ticket = format!("T-{}", if given.is_some() { 2 } else { 1 });
        p.host = Some("vm".into());
        p.rex_session = given.map(str::to_owned);
        p.brief_path = Some(
            fx.project
                .root
                .join(".fleet/tickets/T-1.md")
                .display()
                .to_string(),
        );
        let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
            .await
            .unwrap();
        assert_eq!(run.rex_session.as_deref(), want);
    }
}

/// A project whose runs may go to the worker host `vm` or stay here.
async fn vm_or_local(label: &str) -> Fx {
    let fx = Fx::with(|c| {
        c.rex_session = Some(label.into());
        c.requires.hosts = Some(vec!["vm".into(), "local".into()]);
        let mut h = vm_host();
        h.role = config::HostRole::Worker;
        c.hosts.push(h);
    })
    .await;
    fs::write(fx.rex().join("sessions.json"), DUP_SESSIONS).unwrap();
    fx
}

/// With a worker host among the candidates the session waits for the placement; a launch here
/// resolves it then.
#[tokio::test]
async fn a_label_waits_until_the_run_is_known_to_stay_here() {
    let fx = vm_or_local("test").await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    assert_eq!(run.rex_session, None);
    fleet_orchestrator::reconcile::resolve_sessions(&fx.ctx)
        .await
        .unwrap();
    let get = async || fx.store.get_run(run.id).await.unwrap();
    assert_eq!(get().await.rex_session, None, "still queued");
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let run = get().await;
    assert_eq!(run.state, RunState::Running);
    assert_eq!(run.rex_session.as_deref(), Some("S-test"));
}

/// A label this Rex does not know refuses no run that may go to a worker host.
#[tokio::test]
async fn an_unknown_label_does_not_refuse_a_run_a_host_may_take() {
    let fx = vm_or_local("hub-only").await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
}

/// `--host local` rules the worker hosts out: the label is resolved at spawn, as ever.
#[tokio::test]
async fn a_label_is_resolved_at_spawn_when_only_this_machine_is_left() {
    let fx = vm_or_local("test").await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    p.host = Some("local".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    assert_eq!(run.rex_session.as_deref(), Some("S-test"));
}

/// A run queued for a worker host and not placed yet keeps its label at a daemon start.
#[tokio::test]
async fn resolve_sessions_leaves_runs_queued_for_a_host_alone() {
    let fx = vm_or_local("test").await;
    let mut p = fx.params("T-1");
    p.host = Some("vm".into());
    p.rex_session = Some("test".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    fleet_orchestrator::reconcile::resolve_sessions(&fx.ctx)
        .await
        .unwrap();
    let got = fx.store.get_run(run.id).await.unwrap().rex_session;
    assert_eq!(got.as_deref(), Some("test"));
}

/// The tab of a launch on a worker host is not ours to close, nor to report as left open.
#[tokio::test]
async fn close_reports_no_tab_for_a_host_launch() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    let st = &fx.store;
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
    let left = ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
        .await
        .unwrap();
    assert_eq!(left, None);
    let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap_or_default();
    assert!(!calls.contains("close_window"), "{calls}");
}

fn window_news(fx: &Fx) -> Vec<String> {
    let calls = fx.calls();
    calls
        .lines()
        .filter(|l| l.contains(" window new "))
        .map(str::to_owned)
        .collect()
}

/// The worker host is dropped from `requires.hosts` while the run is queued: the launch still
/// resolves the label spawn left alone, and Rex never sees it.
#[tokio::test]
async fn a_label_left_at_spawn_is_resolved_after_a_config_change() {
    for given in [None, Some("test")] {
        let mut fx = vm_or_local("test").await;
        fs::write(fx.rex().join("strict_ids"), "").unwrap();
        let mut p = fx.params("T-1");
        p.rex_session = given.map(str::to_owned);
        let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
            .await
            .unwrap();
        assert_eq!(run.rex_session.as_deref(), given);
        let mut cfg = fx.cfg.clone();
        cfg.requires.hosts = None;
        cfg.hosts.clear();
        fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
        spawn::start(&fx.ctx, run.id).await.unwrap();
        let got = fx.store.get_run(run.id).await.unwrap();
        assert_eq!(got.state, RunState::Running);
        assert_eq!(got.rex_session.as_deref(), Some("S-test"), "{given:?}");
        let opened = window_news(&fx);
        assert_eq!(opened.len(), 1);
        assert!(opened[0].contains("window new -s S-test "), "{opened:?}");
        let left = ops::close(&fx.ctx, &fx.r("T-1"), Verdict::Pass, None)
            .await
            .unwrap();
        assert_eq!(left, None, "{given:?}");
    }
}

/// Once a run was launched here its session is known: a relaunch looks nothing up.
#[tokio::test]
async fn a_relaunch_here_does_not_look_the_session_up_again() {
    let fx = vm_or_local("test").await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let lookups = || fx.calls().matches("session.list {}").count();
    assert_eq!(lookups(), 1);
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), true, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    assert_eq!(window_news(&fx).len(), 2);
    assert_eq!(lookups(), 1);
}

/// A refused project label is not kept: the relaunch follows the corrected config.
#[tokio::test]
async fn a_refused_config_label_does_not_stick_to_the_run() {
    let mut fx = vm_or_local("hub-only").await;
    let mut p = fx.params("T-1");
    p.rex_session = None;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &p)
        .await
        .unwrap();
    let _ = spawn::start(&fx.ctx, run.id).await;
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!((got.state, got.rex_session), (RunState::Failed, None));
    assert_eq!(window_news(&fx).len(), 0);
    let mut cfg = fx.cfg.clone();
    cfg.rex_session = Some("test".into());
    fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
    if let Some(t) = ops::relaunch(&fx.ctx, &fx.r("T-1"), false, false, &Default::default())
        .await
        .unwrap()
    {
        t.await.unwrap();
    }
    let got = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(got.rex_session.as_deref(), Some("S-test"));
}

/// A running view for the column tests.
fn shown(project: &str, ticket: &str, manager: Option<&str>) -> RunView {
    serde_json::from_value(serde_json::json!({
        "id": 1, "project": project, "ticket": ticket, "kind": "work", "attempt": 1,
        "state": "running", "exec": "local", "runtime": "claude", "persona": "coder",
        "model": null, "launch_n": 1, "window_id": null, "block_id": null,
        "waiting_reason": null, "run_dir": "/r", "updated_at": 0, "manager": manager,
    }))
    .unwrap()
}

#[test]
fn ls_column_only_where_a_name_exists() {
    let views = [
        shown("demo", "T-1", Some("alpha")),
        shown("demo", "T-2", None),
        shown("side-app", "T-3", None),
    ];
    let line = |ticket: &str, manager: &str| {
        format!(
            "  {ticket:<12} {manager}work-1    running   claude/coder/-                     local      0s\n"
        )
    };
    assert_eq!(
        ops::format_ls(&views, 0),
        format!(
            "demo\n{}{}side-app\n{}",
            line("T-1", "alpha      "),
            line("T-2", "-          "),
            line("T-3", ""),
        )
    );
}

#[tokio::test]
async fn idle_reviews_counts_review_runs_with_a_live_worker() {
    let fx = Fx::new().await;
    let run = fx.spawn("T-1").await;
    let count = async || {
        let open = fx
            .store
            .list_runs(fleet_orchestrator::store::RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await
            .unwrap();
        fx.ctx.idle_reviews(&open).await.unwrap()
    };
    assert_eq!(count().await, 0, "a running worker is not idle");
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    assert_eq!(count().await, 1);
    // the tab is gone: the run stays in review, nothing holds memory
    fs::remove_dir_all(fx.rex().join("alive")).unwrap();
    fs::create_dir_all(fx.rex().join("alive")).unwrap();
    assert_eq!(count().await, 0);
}

/// The worker host of a placed run types its own inbox; this machine's copy stays.
#[tokio::test]
async fn the_pass_leaves_the_inbox_of_a_placed_run() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    let st = &fx.store;
    // a launch with a tab here, so that only the run's host keeps the pass away
    st.insert_launch(NewLaunch {
        id: "v1".into(),
        run_id: run.id,
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(st.place_run(run.id, Some("vm")).await.unwrap());
    assert!(st.claim_queued(run.id).await.unwrap());
    st.set_launch_rex("v1", Some("w1"), "b1").await.unwrap();
    st.transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await
        .unwrap();
    fs::create_dir_all(fx.rex().join("alive")).unwrap();
    fs::write(fx.rex().join("alive/b1"), "").unwrap();
    fs::create_dir_all(fx.run_dir()).unwrap();
    let mail = "\n## t manager\nkept words\n";
    fs::write(fx.run_dir().join("inbox.md"), mail).unwrap();
    fx.screen("b1", EMPTY_SCREEN);
    fx.program("idle");
    fx.pass().await;
    assert_eq!(fx.inbox(), mail);
    let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap_or_default();
    assert!(!calls.contains("paste"), "{calls}");
}

/// Issue #14: fleetd's tick writes the label when the worker changes its state.
#[test]
fn fleetd_labels_the_tab_with_the_new_state() {
    let env = TestEnv::new();
    let rexdir = env.temp.path().join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[timers]\ntick = \"100ms\"\n\
         [capacity]\nmin_disk_gb = 0\nreserve_gb = 0\nper_worker_gb = 0\nmax_load_ratio = 1000\n",
    )
    .unwrap();
    let root = git_project(&env);
    let _d = start_fleetd(&env, &rexdir);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&root)
            .env("PATH", std::env::var("PATH").unwrap());
        c
    };
    fleet(&["spawn", "T-1", "--session", "test"])
        .assert()
        .success();
    let label = || fs::read_to_string(rexdir.join("labels/w1")).unwrap_or_default();
    let wait = |want: &str| {
        let end = Instant::now() + support::WAIT;
        while label() != want {
            assert!(Instant::now() < end, "label: {}", label());
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    wait("T-1 running Fix it");
    let end = Instant::now() + support::WAIT;
    while fleet(&["state", "T-1"]).output().unwrap().stdout != b"running\n" {
        assert!(Instant::now() < end, "not running");
        std::thread::sleep(Duration::from_millis(50));
    }
    let run_dir = env.temp.path().join("state/runs/demo/T-1/work-1");
    let meta = fs::read_to_string(run_dir.join("meta.json")).unwrap();
    let meta: serde_json::Value = serde_json::from_str(&meta).unwrap();
    fleet(&["set", "blocked", "why"])
        .env("FLEET_RUN", &run_dir)
        .env("FLEET_LAUNCH", meta["launch_id"].as_str().unwrap())
        .assert()
        .success();
    wait("T-1 blocked Fix it");
}

/// A project whose runs only a worker host may take.
async fn worker_only() -> Fx {
    Fx::with(|c| {
        let mut vm = vm_host();
        vm.role = config::HostRole::Worker;
        c.hosts.push(vm);
        c.requires.hosts = Some(vec!["vm".into()]);
    })
    .await
}

#[tokio::test]
async fn forced_spawn_leaves_a_worker_only_project_to_its_host() {
    let fx = worker_only().await;
    let run = fx.queue("T-1").await;
    ops::force_start(&fx.ctx, run.id).await.unwrap();
    fx.ctx.run_locks.lock_for(run.id).lock_owned().await;
    let row = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Queued);
    assert_eq!(row.priority, 1, "ahead of the others");
    assert!(!fx.calls().contains("window new"), "{}", fx.calls());
}

/// A queue pass can hold the run's lock: the reply must not wait for it.
#[tokio::test]
async fn forced_spawn_does_not_wait_for_the_run_lock() {
    let fx = Fx::new().await;
    let run = fx.queue("T-1").await;
    let held = fx.ctx.run_locks.lock_for(run.id).lock_owned().await;
    tokio::time::timeout(Duration::from_secs(1), ops::force_start(&fx.ctx, run.id))
        .await
        .expect("force_start waits for the lock")
        .unwrap();
    drop(held);
    for _ in 0..500 {
        if fx.state(&run).await == RunState::Running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fx.state(&run).await, RunState::Running);
}

/// `relaunch --force` cannot start a run on another machine: it says that it waits.
#[tokio::test]
async fn forced_relaunch_of_a_run_waiting_for_a_host_says_so() {
    let fx = worker_only().await;
    let run = fx.queue("T-1").await;
    let r = fx.r("T-1");
    let o = Default::default();
    let done = ops::relaunch_gated(&fx.ctx, &r, false, false, &o, true, None, None)
        .await
        .unwrap();
    let why = done.queued.expect("not started");
    assert!(why.contains("first in the queue"), "{why}");
    assert!(why.contains("vm"), "{why}");
    let row = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Queued);
}
