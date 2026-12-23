//! The worker-side executor: hub calls carried out on this host.
mod fake_store;
mod support;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{self, Config, ExecGuard, ExecLevel, HubCfg};
use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::exec::Executor;
use fleet_orchestrator::link::wire::{HostCall, HostReply, LaunchRef, SpawnSpec, Spawned};
use fleet_orchestrator::ops::SayOutcome;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewRun, RunRow, Store, Verdict};
use tempfile::TempDir;

fn uuid(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_owned()
}

/// `remotes/<slug>.git` with one commit on `main` and one more on `pr`.
fn bare(t: &Path, slug: &str) {
    let src = t.join("src").join(slug);
    fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-q", "-b", "main"]);
    git(&src, &["commit", "-q", "--allow-empty", "-m", "one"]);
    git(&src, &["checkout", "-q", "-b", "pr"]);
    git(&src, &["commit", "-q", "--allow-empty", "-m", "two"]);
    git(&src, &["checkout", "-q", "main"]);
    let dest = t.join("remotes").join(format!("{slug}.git"));
    git(
        &src,
        &["clone", "-q", "--bare", ".", dest.to_str().unwrap()],
    );
}

struct Fx {
    dir: TempDir,
    exec: Executor,
    store: Arc<TursoStore>,
}

impl Fx {
    async fn new() -> Fx {
        Fx::with(&["work-app", "side-*"], |_| {}).await
    }

    async fn with(accept: &[&str], edit: impl FnOnce(&mut Config)) -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path().canonicalize().unwrap();
        bare(&t, "acme/work-app");
        for d in ["rex", "bin", "work", "config"] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        fs::write(t.join("bin/fleet"), "").unwrap();
        fs::write(t.join("config/config.toml"), "[machine]\nname = \"vm\"\n").unwrap();
        let state = t.join("state");
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(t.join("home").display().to_string()),
            "FLEET_STATE_DIR" => Some(state.display().to_string()),
            "FLEET_CONFIG_DIR" => Some(t.join("config").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .into(),
            ),
            _ => None,
        });
        let mut cfg = config::embedded_default().unwrap();
        edit(&mut cfg);
        let clock = Arc::new(FakeClock::new("2026-12-23T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&state, clock.clone()).await;
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", t.join("rex"));
        let ctx = Arc::new(SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(RecordingNotifier::default()),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            link: Default::default(),
        });
        let hub = HubCfg {
            accept: accept.iter().map(|s| (*s).to_owned()).collect(),
            root: Some(t.join("work").display().to_string()),
            ..Default::default()
        };
        let exec = Executor::new(ctx, hub)
            .with_gh(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/gh"));
        Fx { dir, exec, store }
    }

    fn t(&self) -> PathBuf {
        self.dir.path().canonicalize().unwrap()
    }

    fn read(&self, rel: &str) -> String {
        fs::read_to_string(self.t().join(rel)).unwrap_or_default()
    }

    fn tabs(&self) -> usize {
        self.read("rex/calls.log")
            .lines()
            .filter(|l| l.contains("window new"))
            .count()
    }

    async fn runs(&self) -> Vec<RunRow> {
        self.store.list_runs(Default::default()).await.unwrap()
    }

    async fn call(&self, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        self.exec.handle(call).await
    }

    async fn spawn(&self, s: SpawnSpec) -> fleet_orchestrator::Result<Spawned> {
        match self.call(HostCall::Spawn(Box::new(s))).await? {
            HostReply::Spawned(s) => Ok(s),
            other => panic!("unexpected reply {other:?}"),
        }
    }

    async fn err(&self, s: SpawnSpec) -> String {
        self.spawn(s).await.unwrap_err().to_string()
    }
}

fn at(run: i64, n: u32) -> LaunchRef {
    LaunchRef {
        run,
        launch_id: uuid(run as u32 * 100 + n),
        launch_n: n,
    }
}

fn spec(run: i64, n: u32) -> SpawnSpec {
    SpawnSpec {
        at: at(run, n),
        project: "work-app".into(),
        ticket: "T-1".into(),
        title: "Fix the thing".into(),
        kind: RunKind::Work,
        repo: "acme/work-app".into(),
        worktree: Some(WorktreeReq {
            branch: "feat/t-1".into(),
            base: Some("main".into()),
        }),
        reuse_run: None,
        review_sha: None,
        brief: "do it".into(),
        inbox: String::new(),
        goal: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        account: None,
        rounds: None,
        guard: GuardSpec::default(),
    }
}

#[tokio::test]
async fn spawn_clones_then_launches() {
    let fx = Fx::new().await;
    let s = fx.spawn(spec(7, 1)).await.unwrap();
    let gh = fx.read("gh.log");
    assert_eq!(gh.lines().count(), 1, "{gh}");
    assert!(gh.starts_with("repo clone acme/work-app "), "{gh}");
    assert_eq!(
        s.cwd,
        fx.t().join("work/work-app-wt-t-1").display().to_string()
    );
    assert_eq!(s.branch.as_deref(), Some("feat/t-1"));
    assert_eq!(s.window_id, "w1");
    assert_eq!(s.block_id.as_deref(), Some("b1"));
    assert_eq!(s.session, "fleet");
    assert_eq!(s.label, "T-1 running Fix the thing");
    assert_eq!(
        git(Path::new(&s.cwd), &["rev-parse", "--abbrev-ref", "HEAD"]),
        "feat/t-1"
    );
    assert_eq!(fx.tabs(), 1);
    assert!(
        fx.read("rex/calls.log")
            .contains(&format!("--env FLEET_LAUNCH={}", at(7, 1).launch_id))
    );
    assert_eq!(fx.runs().await[0].state, RunState::Running);
    let link = fx
        .store
        .link_launch(&at(7, 1).launch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((link.hub_run, link.hub_n), (7, 1));
    assert!(link.spawned.is_some());
}

#[tokio::test]
async fn spawn_twice_same_launch_opens_one_tab() {
    let fx = Fx::new().await;
    let (a, b) = tokio::join!(fx.spawn(spec(7, 1)), fx.spawn(spec(7, 1)));
    let c = fx.spawn(spec(7, 1)).await.unwrap();
    assert_eq!(a.unwrap(), c);
    assert_eq!(b.unwrap(), c);
    assert_eq!(fx.tabs(), 1);
}

#[tokio::test]
async fn failed_launch_is_never_reopened() {
    let fx = Fx::new().await;
    fs::write(fx.t().join("rex/fail"), "1").unwrap();
    fx.err(spec(7, 1)).await;
    fs::remove_file(fx.t().join("rex/fail")).unwrap();
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("no live tab"), "{e}");
    assert_eq!(fx.tabs(), 1);
    // a new launch number reuses the local run
    fx.spawn(spec(7, 2)).await.unwrap();
    assert_eq!(fx.runs().await.len(), 1);
}

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn spawn_refuses_unaccepted_project() {
    for accept in [&["other-*"][..], &[]] {
        let fx = Fx::with(accept, |_| {}).await;
        let log = Log::default();
        let sink = log.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || sink.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let e = {
            let _g = tracing::subscriber::set_default(sub);
            fx.err(spec(7, 1)).await
        };
        assert_eq!(e, "refused: vm does not accept work-app");
        assert_eq!(fx.read("gh.log"), "");
        assert!(fx.runs().await.is_empty());
        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.lines().count(), 1, "{text}");
    }
}

#[tokio::test]
async fn spawn_rejects_bad_names() {
    let fx = Fx::with(&["*"], |_| {}).await;
    type Edit = fn(&mut SpawnSpec);
    let cases: [Edit; 17] = [
        |s| s.project = "../x".into(),
        |s| s.ticket = "a/b".into(),
        |s| s.repo = "a/b;c".into(),
        |s| s.repo = "-a/b".into(),
        |s| s.repo = "a/..".into(),
        |s| s.worktree.as_mut().unwrap().branch = "-x".into(),
        |s| s.worktree.as_mut().unwrap().branch = "a..b".into(),
        |s| s.worktree.as_mut().unwrap().base = Some("--upload-pack=x".into()),
        |s| {
            s.worktree.as_mut().unwrap().base =
                Some("origin/--upload-pack=x;git-upload-pack".into())
        },
        |s| s.worktree.as_mut().unwrap().base = Some("origin/origin/-x".into()),
        |s| s.worktree.as_mut().unwrap().base = Some("feat/-x".into()),
        |s| s.worktree.as_mut().unwrap().branch = "origin/-x".into(),
        |s| s.at.launch_id = "not-a-uuid".into(),
        |s| s.guard.secrets_closed = false,
        |s| s.persona = Some("../../x".into()),
        |s| s.model = Some("-x".into()),
        |s| {
            s.guard.exec = ExecLevel::Remote;
            s.guard.host = Some("a b".into());
        },
    ];
    for (i, edit) in cases.iter().enumerate() {
        let mut s = spec(7, 1);
        edit(&mut s);
        assert!(fx.spawn(s).await.is_err(), "case {i}");
    }
    assert_eq!(fx.read("gh.log"), "");
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn spawn_takes_github_repo_names_up_to_200_bytes() {
    let long = |n: usize| format!("a/{}", "x".repeat(n - 2));
    for (repo, ok) in [
        ("acme/.github".to_string(), true),
        ("a_b/x".to_string(), true),
        (long(200), true),
        (long(201), false),
    ] {
        let fx = Fx::new().await;
        let mut s = spec(7, 1);
        s.repo = repo.clone();
        let done = fx.spawn(s).await;
        let cloned = fx
            .read("gh.log")
            .starts_with(&format!("repo clone {repo} "));
        assert_eq!(cloned, ok, "{repo}: {done:?}");
    }
}

#[tokio::test]
async fn spawn_refuses_foreign_clone() {
    let fx = Fx::new().await;
    let dir = fx.t().join("work/work-app");
    fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-q"]);
    git(
        &dir,
        &[
            "remote",
            "add",
            "origin",
            "https://example.com/other/thing.git",
        ],
    );
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("origin"), "{e}");
    // the right owner and name on another host
    git(
        &dir,
        &[
            "remote",
            "set-url",
            "origin",
            "https://example.com/acme/work-app.git",
        ],
    );
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("origin"), "{e}");
    assert_eq!(fx.tabs(), 0);
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn older_launch_number_is_refused() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 2)).await.unwrap();
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("stale launch"), "{e}");
    assert_eq!(fx.tabs(), 1);
}

#[tokio::test]
async fn say_peek_stop_need_held_launch() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let wrong_n = LaunchRef {
        launch_n: 2,
        ..at(7, 1)
    };
    for bad in [wrong_n, at(8, 1)] {
        for call in [
            HostCall::Say {
                at: bad.clone(),
                text: "hi".into(),
            },
            HostCall::Peek {
                at: bad.clone(),
                lines: 5,
            },
            HostCall::Stop {
                at: bad.clone(),
                close: None,
                note: None,
            },
            HostCall::Focus { at: bad.clone() },
        ] {
            let e = fx.call(call).await.unwrap_err().to_string();
            assert_eq!(e, "stale launch");
        }
    }
    fs::write(fx.t().join("rex/screen.b1"), "working on it\n").unwrap();
    let peek = fx
        .call(HostCall::Peek {
            at: at(7, 1),
            lines: 5,
        })
        .await
        .unwrap();
    assert_eq!(
        peek,
        HostReply::Screen {
            text: "working on it".into()
        }
    );
    let said = fx
        .call(HostCall::Say {
            at: at(7, 1),
            text: "hi".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(&said, HostReply::Said(s) if s.outcome == SayOutcome::Inboxed),
        "{said:?}"
    );
    // a newer launch supersedes the old one
    fx.spawn(spec(7, 2)).await.unwrap();
    let e = fx
        .call(HostCall::Peek {
            at: at(7, 1),
            lines: 5,
        })
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "stale launch");
    let held = fx.exec.held().await.unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].at, at(7, 2));
    assert!(held[0].alive && held[0].spawned.is_some());
}

fn stop(n: u32) -> HostCall {
    HostCall::Stop {
        at: at(7, n),
        close: None,
        note: None,
    }
}

#[tokio::test]
async fn stop_returns_tokens_and_keeps_worktree() {
    let fx = Fx::new().await;
    let s = fx.spawn(spec(7, 1)).await.unwrap();
    let dir = fx.t().join("claude/projects/p");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join(format!("{}.jsonl", at(7, 1).launch_id)),
        "{\"type\":\"assistant\",\"message\":{\"id\":\"m1\",\"usage\":{\"input_tokens\":3,\"output_tokens\":4}}}\n",
    )
    .unwrap();
    let HostReply::Stopped { tokens } = fx.call(stop(1)).await.unwrap() else {
        panic!("not stopped");
    };
    let t = tokens.unwrap();
    assert_eq!((t.input, t.output), (3, 4));
    assert!(Path::new(&s.cwd).is_dir());
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
}

#[tokio::test]
async fn stop_twice_is_ok() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let a = fx.call(stop(1)).await.unwrap();
    let b = fx.call(stop(1)).await.unwrap();
    assert_eq!(a, b);
    let e = fx.err(spec(7, 1)).await;
    assert_eq!(e, "refused: launch was stopped");
    // closing afterwards takes the tab down
    fx.call(HostCall::Stop {
        at: at(7, 1),
        close: Some(Verdict::Pass),
        note: None,
    })
    .await
    .unwrap();
    assert!(!fx.t().join("rex/alive/b1").exists());
    assert!(fx.exec.held().await.unwrap().is_empty());
}

fn review(run: i64, sha: &str) -> SpawnSpec {
    SpawnSpec {
        kind: RunKind::Review,
        review_sha: Some(sha.into()),
        worktree: Some(WorktreeReq {
            branch: format!("review/T-1-{}", &sha[..8]),
            base: Some("pr".into()),
        }),
        ..spec(run, 1)
    }
}

#[tokio::test]
async fn review_reuses_worktree() {
    let fx = Fx::new().await;
    let work = fx.spawn(spec(7, 1)).await.unwrap();
    let mut r = review(9, &"a".repeat(40));
    r.worktree = None;
    r.reuse_run = Some(7);
    let s = fx.spawn(r).await.unwrap();
    assert_eq!(s.cwd, work.cwd);
    assert_eq!(fx.tabs(), 2);
    let runs = fx.runs().await;
    let rev = runs.iter().find(|r| r.kind == RunKind::Review).unwrap();
    assert!(rev.parent_run.is_some());
}

#[tokio::test]
async fn review_worktree_checks_sha() {
    let fx = Fx::new().await;
    let e = fx.err(review(9, &"a".repeat(40))).await;
    assert!(e.contains("HEAD"), "{e}");
    assert_eq!(fx.tabs(), 0);
    assert!(fx.runs().await.is_empty());
    let head = git(
        &fx.t().join("remotes/acme/work-app.git"),
        &["rev-parse", "pr"],
    );
    let s = fx.spawn(review(10, &head)).await.unwrap();
    assert_eq!(git(Path::new(&s.cwd), &["rev-parse", "HEAD"]), head);
}

#[tokio::test]
async fn focus_returns_label_even_when_select_fails() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fs::write(fx.t().join("rex/fail"), "3").unwrap();
    let got = fx.call(HostCall::Focus { at: at(7, 1) }).await.unwrap();
    assert_eq!(
        got,
        HostReply::Focused {
            session: "fleet".into(),
            label: "T-1 running Fix the thing".into()
        }
    );
}

#[tokio::test]
async fn guard_block_only_grows() {
    let fx = Fx::with(&["work-app"], |c| {
        c.guards.exec.insert(
            ExecLevel::Local,
            ExecGuard {
                block: vec!["make".into(), "cargo test".into()],
            },
        );
    })
    .await;
    let mut s = spec(7, 1);
    s.guard.block = vec!["cargo test".into()];
    s.guard.secrets_allow = vec!["op://dev/a".into()];
    fx.spawn(s).await.unwrap();
    let run = &fx.runs().await[0];
    let guard: GuardSpec = serde_json::from_str(
        &fs::read_to_string(Path::new(&run.run_dir).join("guard.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(guard.block, ["cargo test", "make"]);
    assert_eq!(guard.secrets_allow, ["op://dev/a"]);
}

fn rpc(socket: &Path, method: &str, params: serde_json::Value) -> serde_json::Value {
    let mut s = std::os::unix::net::UnixStream::connect(socket).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut lines = BufReader::new(s.try_clone().unwrap());
    let mut call = |method: &str, params: serde_json::Value| -> serde_json::Value {
        let req =
            serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        writeln!(s, "{req}").unwrap();
        let mut line = String::new();
        lines.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let hello = call(
        "hello",
        serde_json::json!({"client_version": "test", "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION}),
    );
    assert!(hello["error"].is_null(), "{hello}");
    call(method, params)
}

#[tokio::test]
async fn worker_role_does_not_schedule() {
    let env = support::parity_env();
    let t = env.temp.path().to_path_buf();
    fs::write(
        t.join("config/config.toml"),
        "[machine]\nname = \"vm\"\nmode = \"hub\"\n[hub]\nrole = \"worker\"\naddr = \"hub.example.com:4433\"\nkey_ref = \"op://dev/fleet/key\"\n[timers]\ntick = \"50ms\"\n",
    )
    .unwrap();
    let paths = env.paths();
    let id = {
        let clock = Arc::new(FakeClock::new("2026-12-23T10:00:00Z".parse().unwrap()));
        let store = fake_store::open(&paths.state_dir, clock).await;
        assert_eq!(paths.db_path, paths.state_dir.join("fleet.db"));
        store
            .insert_run(NewRun {
                project: "work-app".into(),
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
                run_dir: paths.state_dir.join("runs/x"),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
                requires: Vec::new(),
            })
            .await
            .unwrap()
            .id
    };
    let mut cmd = env.fleetd_command();
    cmd.env(
        "FLEET_REX_BIN",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
    )
    .env("FAKE_REX_DIR", t.join("rex"))
    .env("PATH", std::env::var("PATH").unwrap());
    let child = cmd.spawn().unwrap();
    let socket = env.socket_path();
    let mut daemon = support::Fleetd {
        child,
        socket: socket.clone(),
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::os::unix::net::UnixStream::connect(&socket).is_err() {
        assert!(std::time::Instant::now() < deadline, "fleetd did not start");
        std::thread::sleep(Duration::from_millis(25));
    }
    for (method, params) in [
        (
            "spawn",
            serde_json::json!({"project_root": "/x", "ticket": "T-2"}),
        ),
        ("adopt", serde_json::json!({"project_root": "/x"})),
        ("auto_start.run", serde_json::json!({})),
    ] {
        let r = rpc(&socket, method, params);
        assert_eq!(
            r["error"]["message"], "this machine is a worker host: spawn on the hub",
            "{method}: {r}"
        );
    }
    let drained = rpc(&socket, "drain", serde_json::json!({}));
    assert!(drained["error"].is_null(), "{drained}");
    std::thread::sleep(Duration::from_millis(1500));
    assert!(daemon.stop().success());
    let clock = Arc::new(FakeClock::new("2026-12-23T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(&paths.state_dir, clock).await;
    assert_eq!(store.get_run(id).await.unwrap().state, RunState::Queued);
}

#[tokio::test]
async fn stop_releases_a_launch_that_never_opened() {
    let fx = Fx::new().await;
    let mut s = spec(7, 1);
    s.worktree.as_mut().unwrap().base = Some("nope".into());
    let e = fx.err(s).await;
    assert!(e.contains("nope"), "{e}");
    assert_eq!(fx.tabs(), 0);
    assert_ne!(fx.runs().await[0].state, RunState::Closed);
    let stopped = HostReply::Stopped { tokens: None };
    assert_eq!(fx.call(stop(1)).await.unwrap(), stopped);
    assert_eq!(fx.call(stop(1)).await.unwrap(), stopped);
    assert_eq!(fx.runs().await[0].state, RunState::Closed);
    let link = fx.store.link_launch(&at(7, 1).launch_id).await.unwrap();
    assert!(link.unwrap().stopped_at.is_some());
    assert_eq!(fx.err(spec(7, 1)).await, "refused: launch was stopped");
    // a later hub run of the ticket is not blocked
    fx.spawn(spec(8, 1)).await.unwrap();
    assert_eq!(fx.tabs(), 1);
}

#[tokio::test]
async fn spawn_without_worktree_starts_in_the_clone() {
    let fx = Fx::new().await;
    let root = fx.t().join("work/work-app").display().to_string();
    let mut s = spec(7, 1);
    s.worktree = None;
    let got = fx.spawn(s).await.unwrap();
    assert_eq!(got.cwd, root);
    assert_eq!(got.branch.as_deref(), Some("main"));
    assert_eq!(fx.runs().await[0].cwd.as_deref(), Some(root.as_str()));
    assert!(
        fx.read("rex/calls.log").contains(&format!(" -c {root} ")),
        "{}",
        fx.read("rex/calls.log")
    );
    // also when the open run had a worktree before
    fx.spawn(spec(8, 1).with_ticket("T-2")).await.unwrap();
    let mut s = spec(8, 2).with_ticket("T-2");
    s.worktree = None;
    assert_eq!(fx.spawn(s).await.unwrap().cwd, root);
}

trait WithTicket {
    fn with_ticket(self, t: &str) -> Self;
}

impl WithTicket for SpawnSpec {
    fn with_ticket(mut self, t: &str) -> Self {
        self.ticket = t.into();
        self.worktree.as_mut().unwrap().branch = format!("feat/{}", t.to_lowercase());
        self
    }
}

#[tokio::test]
async fn review_passes_once_the_push_lands() {
    let fx = Fx::new().await;
    let src = fx.t().join("src/acme/work-app");
    git(&src, &["checkout", "-q", "pr"]);
    git(&src, &["commit", "-q", "--allow-empty", "-m", "late"]);
    let sha = git(&src, &["rev-parse", "HEAD"]);
    let branch = format!("review/T-1-{}", &sha[..8]);
    let dir = fx.t().join(format!("work/work-app-wt-T-1-{}", &sha[..8]));
    let clone = fx.t().join("work/work-app");

    let e = fx.err(review(9, &sha)).await;
    assert!(e.contains("HEAD"), "{e}");
    assert!(!dir.exists());
    assert_eq!(git(&clone, &["branch", "--list", &branch]), "");

    let bare = fx.t().join("remotes/acme/work-app.git");
    git(&src, &["push", "-q", bare.to_str().unwrap(), "pr"]);
    let s = fx.spawn(review(9, &sha)).await.unwrap();
    assert_eq!(s.cwd, dir.display().to_string());
}

#[tokio::test]
async fn failed_review_keeps_what_existed_before() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let clone = fx.t().join("work/work-app");
    let sha = "a".repeat(40);
    let branch = "review/T-1-aaaaaaaa";
    let dir = fx.t().join("work/work-app-wt-T-1-aaaaaaaa");
    // a branch of an earlier attempt: it stays, the new worktree goes
    git(&clone, &["branch", branch]);
    fx.err(review(9, &sha)).await;
    assert!(!dir.exists());
    assert_ne!(git(&clone, &["branch", "--list", branch]), "");
    // an earlier worktree stays
    git(
        &clone,
        &["worktree", "add", "-q", dir.to_str().unwrap(), branch],
    );
    fx.err(review(9, &sha)).await;
    assert!(dir.is_dir());
    assert_ne!(git(&clone, &["branch", "--list", branch]), "");
}

#[tokio::test]
async fn held_fails_when_rex_does_not_answer() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    fs::write(fx.t().join("rex/down"), "").unwrap();
    let got = fx.exec.held().await;
    assert!(got.is_err(), "{got:?}");
}

#[tokio::test]
async fn same_launch_number_with_another_id_is_refused() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let mut s = spec(7, 1);
    s.at.launch_id = uuid(999);
    let e = fx.err(s).await;
    assert_eq!(e, "stale launch");
    assert_eq!(fx.tabs(), 1);
}

#[tokio::test]
async fn hung_or_failed_clone_is_killed_and_cleared() {
    use std::os::unix::fs::PermissionsExt;
    let mut fx = Fx::new().await;
    let gh = fx.t().join("bin/gh");
    let good = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/gh");
    // first call: half a clone, then hangs; second: fails; then the fake
    fs::write(
        &gh,
        format!(
            "#!/bin/sh\n[ \"$1\" = warm ] && exit 0\nt='{t}'\nif [ ! -e $t/one ]; then mkdir -p \"$4/.git\"; echo $$ > $t/one; exec sleep 60; fi\n\
             if [ ! -e $t/two ]; then mkdir -p \"$4/.git\"; touch $t/two; exit 1; fi\nexec '{good}' \"$@\"\n",
            t = fx.t().display(),
            good = good.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();
    // macOS checks a new executable on its first run, which may outlast the timeout
    assert!(Command::new(&gh).arg("warm").status().unwrap().success());
    fx.exec = fx.exec.with_gh(gh).with_gh_timeout(Duration::from_secs(5));
    let left = || fs::read_dir(fx.t().join("work")).unwrap().count();

    let started = std::time::Instant::now();
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("timed out"), "{e}");
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(left(), 0);
    let pid = fx.read("one");
    assert!(!pid.trim().is_empty(), "gh never ran");
    let alive = || {
        Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    for _ in 0..100 {
        if !alive() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!alive(), "gh still runs");

    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("gh repo clone failed"), "{e}");
    assert_eq!(left(), 0);
    fx.spawn(spec(7, 1)).await.unwrap();
}

/// Launch 1 of hub run 7 is live, launch 2 was recorded and then refused.
async fn refused_relaunch() -> Fx {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    refuse(&fx, 2).await;
    fx
}

/// Launch `n` is recorded, then the host cannot write its inbox: it never opens.
async fn refuse(fx: &Fx, n: u32) {
    let inbox = Path::new(&fx.runs().await[0].run_dir).join("inbox.md");
    let _ = fs::remove_file(&inbox);
    fs::create_dir(&inbox).unwrap();
    let mut s = spec(7, n);
    s.inbox = "hello".into();
    fx.err(s).await;
    fs::remove_dir(&inbox).unwrap();
    let link = fx.store.link_launch(&at(7, n).launch_id).await.unwrap();
    assert!(link.unwrap().spawned.is_none());
    assert_eq!(fx.tabs(), 1);
}

/// The launch that the signals of the local run are sent as.
async fn speaks_for(fx: &Fx) -> String {
    let run = fx.runs().await[0].id;
    let link = fx.store.link_launch_of_run(run).await.unwrap();
    link.unwrap().launch_id
}

#[tokio::test]
async fn a_launch_that_never_opened_hides_nothing() {
    let fx = refused_relaunch().await;
    let tab = fx.t().join("rex/alive/b1");
    // no stop of launch 2 came: launch 1 is still the run's worker
    assert_eq!(speaks_for(&fx).await, at(7, 1).launch_id);
    let r = fx
        .call(HostCall::Peek {
            at: at(7, 1),
            lines: 5,
        })
        .await
        .unwrap();
    assert!(matches!(r, HostReply::Screen { .. }), "{r:?}");
    let r = fx
        .call(HostCall::Stop {
            at: at(7, 1),
            close: Some(Verdict::Pass),
            note: None,
        })
        .await
        .unwrap();
    assert!(matches!(r, HostReply::Stopped { .. }), "{r:?}");
    assert!(!tab.exists());
}

#[tokio::test]
async fn a_stop_of_a_never_opened_launch_is_kept_whatever_came_after() {
    for opens in [false, true] {
        let fx = refused_relaunch().await;
        let tab = match opens {
            true => {
                fx.spawn(spec(7, 3)).await.unwrap();
                "rex/alive/b2"
            }
            false => {
                refuse(&fx, 3).await;
                "rex/alive/b1"
            }
        };
        let stop2 = HostCall::Stop {
            at: at(7, 2),
            close: Some(Verdict::Abandoned),
            note: None,
        };
        let r = fx.call(stop2).await.unwrap();
        assert_eq!(r, HostReply::Stopped { tokens: None });
        let link = fx.store.link_launch(&at(7, 2).launch_id).await.unwrap();
        assert!(link.unwrap().stopped_at.is_some());
        assert!(fx.t().join(tab).exists());
        assert_eq!(fx.runs().await[0].state, RunState::Running);
        assert_eq!(fx.err(spec(7, 2)).await, "refused: launch was stopped");
        let e = fx.call(stop(1)).await.map_err(|e| e.to_string());
        match opens {
            true => assert_eq!(e.unwrap_err(), "stale launch"),
            false => assert!(e.is_ok(), "{e:?}"),
        }
    }
}

#[tokio::test]
async fn a_late_stop_of_a_never_opened_launch_leaves_a_stopped_tab() {
    let fx = refused_relaunch().await;
    // `fleet stop` keeps the tab
    fx.call(stop(1)).await.unwrap();
    let tab = fx.t().join("rex/alive/b1");
    let kept = tab.exists();
    let calls = fx.read("rex/calls.log");
    fx.call(HostCall::Stop {
        at: at(7, 2),
        close: Some(Verdict::Abandoned),
        note: None,
    })
    .await
    .unwrap();
    assert_eq!(tab.exists(), kept);
    assert_eq!(fx.read("rex/calls.log"), calls);
}

#[tokio::test]
async fn stop_of_a_refused_launch_keeps_the_open_one() {
    for close in [None, Some(Verdict::Abandoned)] {
        let fx = refused_relaunch().await;
        let tab = fx.t().join("rex/alive/b1");
        let stop2 = HostCall::Stop {
            at: at(7, 2),
            close,
            note: None,
        };
        for _ in 0..2 {
            let r = fx.call(stop2.clone()).await.unwrap();
            assert_eq!(r, HostReply::Stopped { tokens: None });
        }
        assert!(tab.exists());
        assert_eq!(fx.runs().await[0].state, RunState::Running);
        let link = fx.store.link_launch(&at(7, 2).launch_id).await.unwrap();
        assert!(link.unwrap().stopped_at.is_some());
        let held = fx.exec.held().await.unwrap();
        assert_eq!(held.len(), 1);
        assert!(held[0].at == at(7, 1) && held[0].alive);
        // what the worker reports is launch 1's
        assert_eq!(speaks_for(&fx).await, at(7, 1).launch_id);
        // a spawn stays strict about the numbers it has seen
        let mut again = spec(7, 1);
        again.at.launch_id = uuid(999);
        assert_eq!(fx.err(again).await, "stale launch");

        let r = fx
            .call(HostCall::Stop {
                at: at(7, 1),
                close: Some(Verdict::Pass),
                note: None,
            })
            .await
            .unwrap();
        assert!(matches!(r, HostReply::Stopped { .. }), "{r:?}");
        assert!(!tab.exists());
        assert_eq!(fx.runs().await[0].state, RunState::Closed);
    }
}

#[tokio::test]
async fn relaunch_after_a_stopped_refusal_reuses_the_run() {
    let fx = refused_relaunch().await;
    fx.call(stop(2)).await.unwrap();
    fx.spawn(spec(7, 3)).await.unwrap();
    assert_eq!(fx.runs().await.len(), 1);
    assert!(!fx.t().join("rex/alive/b1").exists());
    assert_eq!(speaks_for(&fx).await, at(7, 3).launch_id);
}
