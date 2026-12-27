//! The worker-side executor: hub calls carried out on this host.
mod fake_store;
mod link_fx;
mod support;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::{ExecGuard, ExecLevel};
use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::exec::Executor;
use fleet_orchestrator::link::wire::{HostCall, HostReply, LaunchRef, SpawnSpec};
use fleet_orchestrator::ops::SayOutcome;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::rex::{
    BlockInfo, OpenWindow, ProcState, ProgramStatus, Result as RexResult, ResumeRecord, RexEvent,
    SessionInfo, Terminal, WindowRef,
};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{LinkLaunch, NewLaunch, NewRun, Store, Verdict};
use link_fx::*;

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
    assert_eq!(s.session, "S-fleet");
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
    fs::write(fx.t().join("rex/fail_new"), "").unwrap();
    fx.err(spec(7, 1)).await;
    fs::remove_file(fx.t().join("rex/fail_new")).unwrap();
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
    assert!(e.contains("origin is not github.com/acme/work-app"), "{e}");
    assert!(!e.contains(&fx.t().display().to_string()), "{e}");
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

fn reuse(run: i64, work: i64, sha: &str) -> SpawnSpec {
    SpawnSpec {
        worktree: None,
        reuse_run: Some(work),
        ..review(run, sha)
    }
}

#[tokio::test]
async fn no_reviewer_in_a_stopped_rebase_and_the_new_head_is_named_after_it() {
    let fx = Fx::new().await;
    let work = fx.spawn(spec(7, 1)).await.unwrap();
    let cwd = Path::new(&work.cwd);
    stop_rebase(cwd);
    let half = git(cwd, &["rev-parse", "HEAD"]);
    let e = fx.err(reuse(9, 7, &half)).await;
    assert!(
        e.ends_with("the worktree is stopped in a rebase of its branch"),
        "{e}"
    );
    assert_eq!(fx.tabs(), 1);
    assert_eq!(fx.runs().await.len(), 1);

    git(cwd, &["commit", "-q", "--allow-empty", "-m", "rest"]);
    git(cwd, &["rebase", "--continue"]);
    let head = git(cwd, &["rev-parse", "HEAD"]);
    let e = fx.err(reuse(9, 7, &half)).await;
    assert!(
        e.ends_with(&format!("the worktree is now at {head}")),
        "{e}"
    );
    assert_eq!(fx.tabs(), 1);

    fx.spawn(reuse(9, 7, &head)).await.unwrap();
    assert_eq!(fx.tabs(), 2);
}

/// The mark of a seen rebase is judged only on the run's own branch, and is gone once a review of
/// the head it left opened.
#[tokio::test]
async fn a_seen_rebase_is_forgotten_once_its_head_is_reviewed() {
    let fx = Fx::new().await;
    let work = fx.spawn(spec(7, 1)).await.unwrap();
    let cwd = Path::new(&work.cwd);
    let local = fx.runs().await[0].id;
    let key = format!("rebase_seen:{local}");
    let seen = || async { fx.store.meta_get(&key).await.unwrap() };
    stop_rebase(cwd);
    let half = git(cwd, &["rev-parse", "HEAD"]);
    fx.err(reuse(9, 7, &half)).await;
    assert_eq!(seen().await.as_deref(), Some("1"));

    git(cwd, &["rebase", "--abort"]);
    let branch = git(cwd, &["symbolic-ref", "--short", "HEAD"]);
    git(cwd, &["checkout", "-q", "-b", "other"]);
    fx.spawn(reuse(9, 7, &"a".repeat(40))).await.unwrap();
    assert_eq!(seen().await.as_deref(), Some("1"));

    git(cwd, &["checkout", "-q", &branch]);
    let again = |n, sha: &str| SpawnSpec {
        at: at(9, n),
        ..reuse(9, 7, sha)
    };
    let head = git(cwd, &["rev-parse", "HEAD"]);
    let e = fx.err(again(2, &"a".repeat(40))).await;
    assert!(e.contains(&format!("the worktree is now at {head}")), "{e}");
    fx.spawn(again(3, &head)).await.unwrap();
    assert_eq!(seen().await, None);
}

#[tokio::test]
async fn a_reviewer_reads_any_other_detached_head() {
    let fx = Fx::new().await;
    let work = fx.spawn(spec(7, 1)).await.unwrap();
    git(Path::new(&work.cwd), &["checkout", "-q", "--detach"]);
    fx.spawn(reuse(9, 7, &"a".repeat(40))).await.unwrap();
    assert_eq!(fx.tabs(), 2);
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
            session: "S-fleet".into(),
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
    s.set_read_timeout(Some(support::WAIT)).unwrap();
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

fn own_run(ticket: &str, run_dir: std::path::PathBuf) -> NewRun {
    NewRun {
        project: "work-app".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: None,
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
        requires: Vec::new(),
    }
}

fn worker_env() -> support::TestEnv {
    let env = support::parity_env();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[machine]\nname = \"vm\"\nmode = \"hub\"\n[hub]\nrole = \"worker\"\naddr = \"hub.example.com:4433\"\nkey_ref = \"op://dev/fleet/key\"\n[timers]\ntick = \"50ms\"\n",
    )
    .unwrap();
    env
}

async fn open_store(env: &support::TestEnv) -> Arc<TursoStore> {
    let clock = Arc::new(FakeClock::new("2026-12-23T10:00:00Z".parse().unwrap()));
    fake_store::open(&env.paths().state_dir, clock).await
}

fn worker_daemon(env: &support::TestEnv) -> support::Fleetd {
    let mut cmd = env.fleetd_command();
    cmd.env(
        "FLEET_REX_BIN",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
    )
    .env("FAKE_REX_DIR", env.temp.path().join("rex"))
    .env("PATH", std::env::var("PATH").unwrap());
    let child = cmd.spawn().unwrap();
    let socket = env.socket_path();
    let mut daemon = support::Fleetd {
        child,
        socket: socket.clone(),
    };
    support::wait_ready(&mut daemon.child, &socket, support::WAIT);
    daemon
}

#[test]
fn worker_role_refuses_handover() {
    let env = worker_env();
    let daemon = worker_daemon(&env);
    let r = rpc(
        &daemon.socket,
        "handover",
        serde_json::json!({"run": {"project": "x", "ticket": "T-2", "kind": "work"}}),
    );
    assert_eq!(
        r["error"]["message"], "this machine is a worker host: spawn on the hub",
        "{r}"
    );
}

#[tokio::test]
async fn worker_role_does_not_schedule() {
    let env = worker_env();
    let paths = env.paths();
    let id = {
        let store = open_store(&env).await;
        assert_eq!(paths.db_path, paths.state_dir.join("fleet.db"));
        let new = own_run("T-1", paths.state_dir.join("runs/x"));
        store.insert_run(new).await.unwrap().id
    };
    let mut daemon = worker_daemon(&env);
    for (method, params) in [
        (
            "spawn",
            serde_json::json!({"project_root": "/x", "ticket": "T-2"}),
        ),
        ("adopt", serde_json::json!({"project_root": "/x"})),
        ("auto_start.run", serde_json::json!({})),
    ] {
        let r = rpc(&daemon.socket, method, params);
        assert_eq!(
            r["error"]["message"], "this machine is a worker host: spawn on the hub",
            "{method}: {r}"
        );
    }
    let drained = rpc(&daemon.socket, "drain", serde_json::json!({}));
    assert!(drained["error"].is_null(), "{drained}");
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        daemon.stop().code(),
        Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
    );
    // a restart says nothing new
    let mut daemon = worker_daemon(&env);
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        daemon.stop().code(),
        Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
    );
    let store = open_store(&env).await;
    let run = store.get_run(id).await.unwrap();
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(
        run.waiting_reason.as_deref(),
        Some("this machine is a worker host: it only starts runs of its hub")
    );
    let mut told = fake_store::events(&store).await;
    // other notices depend on the machine, such as a low disk
    told.retain(|e| e.kind == "NEEDS_OWNER" && format!("{e:?}").contains("own_runs_wait"));
    assert_eq!(told.len(), 1, "{told:?}");
}

/// Its worker asks the owner.
async fn block(store: &TursoStore, run: i64) {
    for (to, cause) in [
        (RunState::Spawning, Cause::Scheduler),
        (RunState::Running, Cause::SpawnOk),
        (RunState::Blocked, Cause::Worker),
    ] {
        store.transition(run, to, cause, None).await.unwrap();
    }
}

#[tokio::test]
async fn stop_and_close_typed_on_a_worker_host_tell_the_hub() {
    let env = worker_env();
    let dir = env.paths().state_dir.join("runs");
    {
        let store = open_store(&env).await;
        for n in [1, 2] {
            let link = LinkLaunch {
                launch_id: at(i64::from(n), 1).launch_id,
                local_run: 0,
                hub_run: i64::from(n),
                hub_n: 1,
                spawned: None,
                stopped_at: None,
            };
            let run_dir = dir.join(n.to_string());
            fs::create_dir_all(&run_dir).unwrap();
            let new = own_run(&format!("T-{n}"), run_dir);
            let run = store.insert_linked_run(new, &link).await.unwrap();
            block(&store, run.id).await;
        }
        // no hub knows this one
        let run_dir = dir.join("3");
        fs::create_dir_all(&run_dir).unwrap();
        let run = store.insert_run(own_run("T-3", run_dir)).await.unwrap();
        block(&store, run.id).await;
    }
    let mut daemon = worker_daemon(&env);
    let run = |n: u32| serde_json::json!({"project": "work-app", "ticket": format!("T-{n}"), "kind": "work"});
    for (method, params) in [
        ("stop", run(1)),
        (
            "close",
            serde_json::json!({"run": run(2), "verdict": "pass"}),
        ),
        ("stop", run(3)),
    ] {
        let r = rpc(&daemon.socket, method, params);
        assert!(r["error"].is_null(), "{method}: {r}");
    }
    assert_eq!(
        daemon.stop().code(),
        Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
    );
    let store = open_store(&env).await;
    let mut out = store.link_outbox_head(100, usize::MAX).await.unwrap();
    out.retain(|e| e.body.contains("closed_on_host"));
    let launches: Vec<&str> = out.iter().map(|e| e.launch_id.as_str()).collect();
    assert_eq!(launches, [&at(1, 1).launch_id, &at(2, 1).launch_id]);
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

/// The fake Rex; the host starts the worker of the last run again during the first `times` looks
/// at a process.
struct Relaunches {
    inner: Arc<dyn Terminal>,
    store: Arc<TursoStore>,
    times: usize,
    seen: AtomicUsize,
}

impl Relaunches {
    async fn relaunch(&self, n: usize) {
        let mut row = self.store.link_launches().await.unwrap().pop().unwrap();
        row.launch_id = uuid::Uuid::new_v4().to_string();
        row.hub_n = n as u32 + 2;
        row.spawned = None;
        let own = format!("link_own:{}", row.launch_id);
        self.store.meta_set(&own, "1").await.unwrap();
        self.store.insert_link_launch(&row).await.unwrap();
        self.store
            .insert_launch(NewLaunch {
                id: row.launch_id,
                run_id: row.local_run,
                ..Default::default()
            })
            .await
            .unwrap();
    }
}

#[async_trait::async_trait]
impl Terminal for Relaunches {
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
        let n = self.seen.fetch_add(1, Ordering::SeqCst);
        if n < self.times {
            self.relaunch(n).await;
        }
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
    async fn cursor(&self, s: &str, b: &str) -> RexResult<Option<(usize, usize)>> {
        self.inner.cursor(s, b).await
    }
    async fn paste(&self, s: &str, b: &str, t: &str) -> RexResult<()> {
        self.inner.paste(s, b, t).await
    }
    async fn key(&self, s: &str, b: &str, k: &str) -> RexResult<()> {
        self.inner.key(s, b, k).await
    }
    async fn events(&self) -> RexResult<tokio::sync::mpsc::Receiver<RexEvent>> {
        self.inner.events().await
    }
}

/// What a host with two runs holds, when the second is relaunched during the look at the first.
async fn held_during(times: usize) -> fleet_orchestrator::Result<Vec<(i64, u32)>> {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let mut other = spec(8, 1);
    other.ticket = "T-2".into();
    other.worktree = None;
    fx.spawn(other).await.unwrap();
    let mut ctx = (*fx.ctx).clone();
    ctx.term = Arc::new(Relaunches {
        inner: ctx.term.clone(),
        store: fx.store.clone(),
        times,
        seen: AtomicUsize::new(0),
    });
    fx.ctx = Arc::new(ctx);
    let exec = Executor::new(fx.ctx.clone(), Default::default());
    let held = exec.held().await?;
    Ok(held.iter().map(|h| (h.at.run, h.at.launch_n)).collect())
}

#[tokio::test]
async fn held_never_leaves_out_a_run_relaunched_meanwhile() {
    assert_eq!(held_during(0).await.unwrap(), [(7, 1), (8, 1)]);
    assert_eq!(held_during(1).await.unwrap(), [(7, 1), (8, 2)]);
    // never quiet: no list is better than one with a hole
    assert!(held_during(usize::MAX).await.is_err());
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
            "#!/bin/sh\n[ \"$1\" = warm ] && exit 0\nt='{t}'\nif [ ! -e $t/one ]; then mkdir -p \"$4/.git\"; echo $$ > $t/one; exec sleep 600; fi\n\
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
    let work = fx.t().join("work");
    let left = || fs::read_dir(&work).unwrap().count();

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
    for _ in 0..support::polls(20) {
        if !alive() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!alive(), "gh still runs");

    // the calls from here on are answered: only the hung one needed a short limit
    fx.exec = fx.exec.with_gh_timeout(support::WAIT);
    let e = fx.err(spec(7, 1)).await;
    assert!(e.contains("gh repo clone failed"), "{e}");
    assert_eq!(left(), 0);
    fx.spawn(spec(7, 1)).await.unwrap();
}

/// The session a worker host stores is its own Rex's id for the configured label.
#[tokio::test]
async fn spawn_resolves_the_configured_session_label_on_this_host() {
    let fx = Fx::with(&["work-app"], |_| {}).await;
    fs::write(
        fx.t().join("config/config.toml"),
        "rex_session = \"test\"\n[machine]\nname = \"vm\"\n",
    )
    .unwrap();
    let s = fx.spawn(spec(7, 1)).await.unwrap();
    assert_eq!(s.session, "S-test");
    assert_eq!(fx.runs().await[0].rex_session.as_deref(), Some("S-test"));
}

/// `session.list` answers exactly these, whatever was created.
fn sessions(fx: &Fx, ids: &[&str]) {
    let all: Vec<String> = ids
        .iter()
        .map(|id| format!("{{\"session_id\":\"{id}\",\"label\":\"fleet\"}}"))
        .collect();
    fs::write(
        fx.t().join("rex/sessions.json"),
        format!("{{\"sessions\":[{}]}}", all.join(",")),
    )
    .unwrap();
}

async fn refused_without_a_run(fx: &Fx) -> String {
    let e = fx.err(spec(7, 1)).await;
    assert_eq!(fx.tabs(), 0, "{e}");
    assert!(fx.runs().await.is_empty(), "{e}");
    e
}

#[tokio::test]
async fn a_session_label_of_two_sessions_is_refused() {
    let fx = Fx::new().await;
    sessions(&fx, &["S-a", "S-b"]);
    let e = refused_without_a_run(&fx).await;
    assert!(e.contains("refused: ") && e.contains("\"fleet\""), "{e}");
}

#[tokio::test]
async fn a_session_label_rex_does_not_know_is_refused() {
    let fx = Fx::new().await;
    sessions(&fx, &[]);
    let e = refused_without_a_run(&fx).await;
    assert!(e.contains("refused: ") && e.contains("\"fleet\""), "{e}");
}

#[tokio::test]
async fn rex_down_stores_no_run() {
    let fx = Fx::new().await;
    fs::write(fx.t().join("rex/down"), "").unwrap();
    let e = refused_without_a_run(&fx).await;
    assert!(!e.contains("refused: "), "{e}");
}

#[tokio::test]
async fn a_stored_session_label_is_resolved_on_reuse() {
    let fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let run = fx.runs().await.remove(0);
    fx.store.set_run_rex_session(run.id, "fleet").await.unwrap();
    let s = fx.spawn(spec(7, 2)).await.unwrap();
    assert_eq!(s.session, "S-fleet");
}

#[tokio::test]
async fn two_first_spawns_create_one_session() {
    let fx = Fx::new().await;
    let hold = fx.t().join("rex/hold.session.list");
    fs::write(&hold, "").unwrap();
    let mut other = spec(8, 1);
    other.ticket = "T-2".into();
    other.worktree.as_mut().unwrap().branch = "feat/t-2".into();
    let release = async {
        while fx.read("rex/held.session.list").is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // long enough for the other run to reach its own listing
        tokio::time::sleep(Duration::from_secs(2)).await;
        fs::remove_file(&hold).unwrap();
    };
    let (a, b, ()) = tokio::join!(fx.spawn(spec(7, 1)), fx.spawn(other), release);
    assert_eq!(a.unwrap().session, "S-fleet");
    assert_eq!(b.unwrap().session, "S-fleet");
    let calls = fx.read("rex/calls.log");
    let new = calls.lines().filter(|l| l.contains("=false new ")).count();
    assert_eq!(new, 1, "{calls}");
}

#[tokio::test]
async fn a_worker_host_takes_rex_session_from_its_own_config_only() {
    let fx = Fx::with(&["work-app"], |c| c.rex_session = Some("from-repo".into())).await;
    fs::write(
        fx.t().join("config/config.toml"),
        "rex_session = \"host-own\"\n[machine]\nname = \"vm\"\n",
    )
    .unwrap();
    let log = Log::default();
    let sink = log.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _g = tracing::subscriber::set_default(sub);
    let a = fx.spawn(spec(7, 1)).await.unwrap();
    let mut other = spec(8, 1);
    other.ticket = "T-2".into();
    other.worktree.as_mut().unwrap().branch = "feat/t-2".into();
    let b = fx.spawn(other).await.unwrap();
    assert_eq!(
        (a.session.as_str(), b.session.as_str()),
        ("S-host-own", "S-host-own")
    );
    assert!(!fx.read("rex/calls.log").contains("new from-repo"));
    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(log.matches("rex_session").count(), 1, "{log}");
    assert!(log.contains(".fleet.toml"), "{log}");
}

/// The warning about an ignored `rex_session` names the file that sets it.
#[tokio::test]
async fn an_ignored_rex_session_names_the_projects_config_file() {
    let fx = Fx::with(&["work-app"], |c| c.rex_session = Some("theirs".into())).await;
    fs::create_dir_all(fx.t().join("config/projects")).unwrap();
    fs::write(
        fx.t().join("config/projects/work-app.toml"),
        "rex_session = \"theirs\"\n",
    )
    .unwrap();
    let log = Log::default();
    let sink = log.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _g = tracing::subscriber::set_default(sub);
    fx.spawn(spec(7, 1)).await.unwrap();
    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("projects/work-app.toml"), "{log}");
}

/// A broken global config.toml keeps the session label last read from it.
#[tokio::test]
async fn a_broken_global_config_keeps_the_last_loaded_session_label() {
    let fx = Fx::new().await;
    let config = fx.t().join("config/config.toml");
    fs::write(
        &config,
        "rex_session = \"host-own\"\n[machine]\nname = \"vm\"\n",
    )
    .unwrap();
    fx.spawn(spec(7, 1)).await.unwrap();
    fs::write(&config, "rex_session = [\n").unwrap();
    let mut other = spec(8, 1);
    other.ticket = "T-2".into();
    other.worktree.as_mut().unwrap().branch = "feat/t-2".into();
    let s = fx.spawn(other).await.unwrap();
    assert_eq!(s.session, "S-host-own");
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

/// `gh` that hangs for a clone of `side-app` and works for the rest.
fn gh_hung_on_side(fx: &Fx) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let gh = fx.t().join("bin/gh");
    let good = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/gh");
    let script = format!(
        "#!/bin/sh\n[ \"$1\" = warm ] && exit 0\n\
         case \"$3\" in */side-*) touch '{}'; exec sleep 60;; esac\nexec '{}' \"$@\"\n",
        fx.t().join("hung").display(),
        good.display()
    );
    fs::write(&gh, script).unwrap();
    fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();
    // macOS checks a new executable on its first run, which may outlast the timeout
    assert!(Command::new(&gh).arg("warm").status().unwrap().success());
    gh
}

fn side(run: i64, project: &str) -> SpawnSpec {
    SpawnSpec {
        project: project.into(),
        repo: format!("acme/{project}"),
        ..spec(run, 1)
    }
}

#[tokio::test]
async fn the_wait_for_another_clone_counts_inside_the_limit() {
    let mut fx = Fx::new().await;
    let gh = gh_hung_on_side(&fx);
    fx.exec = fx.exec.with_gh(gh).with_gh_timeout(Duration::from_secs(4));
    let started = std::time::Instant::now();
    let (a, b) = tokio::join!(fx.err(side(7, "side-app")), fx.err(side(8, "side-b")));
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "{:?}",
        started.elapsed()
    );
    // either one may take the turn first
    let timed_out = |e: &String| e.contains("gh repo clone timed out after 4s");
    let not_started = |e: &String| e.contains("not started: another clone still ran after 4s");
    assert!(timed_out(&a) || timed_out(&b), "{a} / {b}");
    for e in [&a, &b] {
        assert!(timed_out(e) || not_started(e), "{e}");
    }
    assert_eq!(fx.tabs(), 0);
}

#[tokio::test]
async fn a_cloned_project_waits_for_no_other_clone() {
    let mut fx = Fx::new().await;
    fx.spawn(spec(7, 1)).await.unwrap();
    let gh = gh_hung_on_side(&fx);
    fx.exec = fx.exec.with_gh(gh).with_gh_timeout(Duration::from_secs(20));
    let ready = async {
        while !fx.t().join("hung").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut s = spec(8, 1);
        s.ticket = "T-2".into();
        s.worktree.as_mut().unwrap().branch = "feat/t-2".into();
        let started = std::time::Instant::now();
        fx.spawn(s).await.unwrap();
        started.elapsed()
    };
    tokio::select! {
        e = fx.err(side(9, "side-app")) => panic!("the clone ended first: {e}"),
        took = ready => assert!(took < Duration::from_secs(15), "{took:?}"),
    }
}

#[tokio::test]
async fn an_inbox_flush_that_resumes_a_run_tells_the_hub() {
    for state in [RunState::Review, RunState::Blocked, RunState::Running] {
        let fx = Fx::new().await;
        fx.spawn(spec(7, 1)).await.unwrap();
        let run = fx.runs().await[0].clone();
        if state != RunState::Running {
            fx.store
                .transition(run.id, state, Cause::Worker, None)
                .await
                .unwrap();
        }
        let dir = Path::new(&run.run_dir);
        fs::write(dir.join("inbox.md"), "\n## t manager\nkept words\n").unwrap();
        let rule = "\u{2500}".repeat(60);
        let screen = format!("some output\n\n{rule}\n\u{276f} \n{rule}\n");
        fs::write(fx.t().join("rex/screen.b1"), screen).unwrap();
        fs::create_dir_all(fx.t().join("rex/status")).unwrap();
        let idle = r#"{"records":[{"state":"idle"}]}"#;
        fs::write(fx.t().join("rex/status/b1.json"), idle).unwrap();
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        assert_eq!(fs::read_to_string(dir.join("inbox.md")).unwrap(), "");
        let told: Vec<_> = fx
            .store
            .link_outbox_head(100, usize::MAX)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.body.contains(r#""kind":"resumed""#))
            .map(|e| (e.launch_id.clone(), e.body.contains("kept words")))
            .collect();
        let want = match state {
            RunState::Running => Vec::new(),
            _ => vec![(at(7, 1).launch_id, true)],
        };
        assert_eq!(told, want, "{state:?}");
    }
}
