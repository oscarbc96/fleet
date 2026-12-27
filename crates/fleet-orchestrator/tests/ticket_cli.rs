//! `fleet ticket` and `fleet tracker` through a real fleetd: local backend in a temp project,
//! GitHub backend against wiremock. No real trackers, network, Rex or 1Password.
mod support;

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{TrackerStatusParams, TrackerStatusView};
use fleet_orchestrator::rpc::client::Client;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewOutbox, NewRun, Store, SyncRow};
use serde_json::json;
use support::{Fleetd, TestEnv};
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn sys_path() -> String {
    std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into())
}

#[derive(Default)]
struct Seed {
    outbox: u32,
    /// Queued state writes for a ticket (due far in the future).
    queued_states: Vec<(&'static str, &'static str)>,
    /// An open work run for each of these tickets.
    open_runs: Vec<&'static str>,
    sync_cursor: Option<&'static str>,
    config: Option<String>,
    daemon_env: Vec<(String, String)>,
    /// The global `config.toml`.
    global: Option<String>,
    /// 1Password is locked from before fleetd starts.
    op_locked: bool,
}

struct Setup {
    env: TestEnv,
    root: PathBuf,
    name: String,
    _daemon: Fleetd,
}

fn git_init(root: &std::path::Path) {
    std::fs::create_dir_all(root).unwrap();
    let ok = std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
}

fn setup(seed: Seed) -> Setup {
    let env = TestEnv::new();
    let root = env.temp.path().join("proj");
    git_init(&root);
    let root = root.canonicalize().unwrap();
    if let Some(cfg) = &seed.config {
        std::fs::write(root.join(".fleet.toml"), cfg).unwrap();
    }
    let project: Project = fleet_orchestrator::project::resolve(&root, &[]).unwrap();
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&project).await.unwrap();
        s.mark_adopted(&project.name).await.unwrap();
        for i in 0..seed.outbox {
            s.outbox_push(NewOutbox {
                project: project.name.clone(),
                ticket: format!("T-{i}"),
                op: "comment".into(),
                payload: "{}".into(),
                // far in the future: the daemon outbox drain must leave them queued
                next_at: i64::MAX / 2,
            })
            .await
            .unwrap();
        }
        for (ticket, state) in &seed.queued_states {
            let (op, payload) = fleet_orchestrator::tracker::outbox::OutboxOp::SetState(
                fleet_orchestrator::tracker::TicketState::parse(state).unwrap(),
            )
            .to_row();
            s.outbox_push(NewOutbox {
                project: project.name.clone(),
                ticket: (*ticket).into(),
                op,
                payload,
                next_at: i64::MAX / 2,
            })
            .await
            .unwrap();
        }
        for t in &seed.open_runs {
            s.insert_run(NewRun {
                requires: Vec::new(),
                project: project.name.clone(),
                ticket: (*t).into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: format!("/r/{t}").into(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        }
        if let Some(c) = seed.sync_cursor {
            s.put_sync(SyncRow {
                project: project.name.clone(),
                cursor: Some(c.into()),
                ..Default::default()
            })
            .await
            .unwrap();
        }
    });
    drop(rt);
    if let Some(cfg) = &seed.global {
        let dir = env.temp.path().join("config");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("config.toml"), cfg).unwrap();
    }
    if seed.op_locked {
        // before fleetd: its first sync reads the token, and a later `ticket` call would
        // share that in-flight `op read` and get its pre-lock answer
        std::fs::write(env.temp.path().join("op/locked"), "").unwrap();
    }
    let mut cmd = env.fleetd_command();
    cmd.env("PATH", sys_path());
    for (k, v) in &seed.daemon_env {
        cmd.env(k, v);
    }
    cmd.stderr(Stdio::null());
    let daemon = support::start_daemon(cmd, env.socket_path(), Duration::from_secs(15));
    Setup {
        env,
        root,
        name: project.name,
        _daemon: daemon,
    }
}

impl Setup {
    fn fleet(&self, args: &[&str]) -> assert_cmd::Command {
        let mut c = self.env.fleet(args);
        c.env("PATH", sys_path()).current_dir(&self.root);
        c
    }

    fn out(&self, args: &[&str], stdin: Option<&str>) -> String {
        let mut c = self.fleet(args);
        if let Some(s) = stdin {
            c.write_stdin(s);
        }
        let o = c.assert().success().get_output().stdout.clone();
        String::from_utf8(o).unwrap()
    }

    fn new_ticket(&self, title: &str) -> String {
        let o = self.out(&["ticket", "new", title], None);
        o.split_whitespace().next().unwrap().to_string()
    }

    fn tracker_status(&self) -> Vec<TrackerStatusView> {
        let vars = self.env.env_vars();
        let paths =
            Paths::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()));
        let mut c = Client::connect(&paths).unwrap();
        c.call("tracker.status", &TrackerStatusParams { project: None })
            .unwrap()
    }

    fn ticket_file(&self, id: &str) -> String {
        std::fs::read_to_string(self.root.join(format!(".fleet/tickets/{id}.md"))).unwrap()
    }
}

#[test]
fn ticket_new_get_round_trip_local() {
    let s = setup(Seed::default());
    let out = s.out(
        &[
            "ticket",
            "new",
            "Fix the thing",
            "--body",
            "-",
            "--type",
            "bug",
            "--priority",
            "2",
        ],
        Some("details here\n"),
    );
    let file = s.root.join(".fleet/tickets/T-1.md");
    assert_eq!(out, format!("T-1 {}\n", file.display()));
    let got = s.out(&["ticket", "get", "T-1"], None);
    assert_eq!(
        got,
        format!("# {}\n{}", file.display(), s.ticket_file("T-1"))
    );
    assert!(got.contains("title: Fix the thing"));
    assert!(got.contains("details here"));
    assert!(got.contains("type: bug"));
    assert!(got.contains("priority: 2"));
}

#[test]
fn ticket_new_body_from_file() {
    let s = setup(Seed::default());
    let f = s.env.temp.path().join("body.md");
    std::fs::write(&f, "from a file").unwrap();
    s.out(&["ticket", "new", "T", "--body", f.to_str().unwrap()], None);
    assert!(s.ticket_file("T-1").contains("from a file"));
    s.fleet(&["ticket", "new", "x", "--priority", "9"])
        .assert()
        .failure();
}

#[test]
fn ticket_status_accepts_bash_spelling() {
    let s = setup(Seed::default());
    let id = s.new_ticket("Work");
    assert_eq!(
        s.out(&["ticket", "status", &id, "in-progress"], None),
        "T-1 status=in-progress\n"
    );
    assert!(s.ticket_file(&id).contains("status: in-progress"));
    assert_eq!(
        s.out(&["ticket", "list", "--status", "in-progress"], None),
        "T-1      in-progress  Work\n"
    );
    assert_eq!(
        s.out(&["ticket", "status", &id, "in_progress"], None),
        "T-1 status=in_progress\n"
    );
    s.fleet(&["ticket", "status", &id, "nonsense"])
        .assert()
        .failure()
        .code(1);
}

#[test]
fn explicit_status_cancels_queued_state_writes() {
    // A-I3: a queued older write must not land after the explicit status
    let s = setup(Seed {
        queued_states: vec![("T-1", "review")],
        ..Default::default()
    });
    assert_eq!(s.tracker_status()[0].outbox, 1);
    let id = s.new_ticket("Work");
    assert_eq!(id, "T-1");
    s.out(&["ticket", "status", &id, "blocked"], None);
    assert_eq!(
        s.tracker_status()[0].outbox,
        0,
        "the queued review is dropped"
    );
    assert!(s.ticket_file(&id).contains("status: blocked"));
}

#[test]
fn ticket_ready_excludes_open_runs() {
    let s = setup(Seed {
        open_runs: vec!["T-1"],
        ..Default::default()
    });
    s.new_ticket("One");
    s.new_ticket("Two");
    let out = s.out(&["ticket", "ready"], None);
    assert_eq!(out.lines().count(), 1, "{out}");
    assert!(out.starts_with("T-2\tTwo\t"), "{out}");
}

#[test]
fn ticket_ready_tab_format() {
    let s = setup(Seed::default());
    s.new_ticket("Only one");
    let file = s.root.join(".fleet/tickets/T-1.md");
    assert_eq!(
        s.out(&["ticket", "ready"], None),
        format!("T-1\tOnly one\t{}\n", file.display())
    );
    s.out(&["ticket", "status", "T-1", "done"], None);
    assert_eq!(s.out(&["ticket", "ready"], None), "");
}

#[test]
fn ticket_comment_from_stdin() {
    let s = setup(Seed::default());
    s.new_ticket("Talk");
    assert_eq!(
        s.out(&["ticket", "comment", "T-1", "-"], Some("hello from stdin")),
        "commented T-1\n"
    );
    assert!(s.ticket_file("T-1").contains("hello from stdin"));
    assert_eq!(
        s.out(&["ticket", "comment", "T-1", "inline text"], None),
        "commented T-1\n"
    );
    assert!(s.ticket_file("T-1").contains("inline text"));
    s.fleet(&["ticket", "comment", "T-99", "x"])
        .assert()
        .failure();
}

#[test]
fn ticket_list_status_filter() {
    let s = setup(Seed::default());
    s.new_ticket("Open one");
    s.new_ticket("Closed one");
    s.out(&["ticket", "status", "T-2", "done"], None);
    assert_eq!(
        s.out(&["ticket", "list", "--status", "todo"], None),
        "T-1      todo         Open one\n"
    );
    assert_eq!(
        s.out(&["ticket", "list", "--status", "done"], None),
        "T-2      done         Closed one\n"
    );
    let all = s.out(&["ticket", "list"], None);
    assert_eq!(all.lines().count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ticket_on_github_backend() {
    let gh = MockServer::start().await;
    let fixture = |n: &str| -> serde_json::Value {
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/http/github");
        serde_json::from_str(&std::fs::read_to_string(p.join(n)).unwrap()).unwrap()
    };
    Mock::given(method("POST"))
        .and(path("/repos/example-org/demo/issues"))
        .and(body_partial_json(
            json!({"title": "New issue", "body": "the body"}),
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(fixture("issue_todo.json")))
        .expect(1)
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/issues/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issue_todo.json")))
        .mount(&gh)
        .await;
    Mock::given(method("PATCH"))
        .and(path("/repos/example-org/demo/issues/1"))
        .and(body_partial_json(json!({"labels": ["status:in-progress"]})))
        .respond_with(ResponseTemplate::new(200).set_body_json(fixture("issue_status.json")))
        .expect(1)
        .mount(&gh)
        .await;
    let uri = gh.uri();
    let out = tokio::task::spawn_blocking(move || {
        let s = setup(Seed {
            config: Some("[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo\"\n".into()),
            daemon_env: vec![
                ("FLEET_GITHUB_API".into(), uri),
                ("FLEET_GITHUB_TOKEN".into(), "test-token".into()),
            ],
            ..Default::default()
        });
        let new = s.out(
            &["ticket", "new", "New issue", "--body", "-"],
            Some("the body"),
        );
        let st = s.out(&["ticket", "status", "GH-1", "in-progress"], None);
        (new, st)
    })
    .await
    .unwrap();
    assert_eq!(out.0, "GH-1 https://github.com/example-org/demo/issues/1\n");
    assert_eq!(out.1, "GH-1 status=in-progress\n");
    // expectations (one POST, one PATCH) are checked when the server drops
}

#[test]
fn tracker_status_shows_outbox_depth() {
    let s = setup(Seed {
        outbox: 2,
        ..Default::default()
    });
    let line = s.out(&["tracker", "status"], None);
    // first sync may race the status call
    let middle = line
        .strip_prefix(&format!("{} local ", s.name))
        .and_then(|r| r.strip_suffix(", outbox 2\n"));
    assert!(
        line.starts_with(&format!("{} local ", s.name))
            && line.ends_with(", outbox 2\n")
            && matches!(middle, Some(m) if m == "never synced" || m.starts_with("ok ")),
        "{line}"
    );
    s.new_ticket("Mirror me");
    let sync = s.out(&["tracker", "sync", "--project", &s.name], None);
    assert_eq!(sync, format!("synced {}\n", s.name));
    let line = s.out(&["tracker", "status", "--project", &s.name], None);
    assert!(
        line.starts_with(&format!("{} local ok ", s.name)) && line.ends_with(" ago, outbox 2\n"),
        "{line}"
    );
    s.fleet(&["tracker", "sync", "--project", "nope"])
        .assert()
        .failure();
}

#[test]
fn tracker_sync_full_resets_cursor() {
    let seeded = "340282366920938463463374607431768211455";
    let s = setup(Seed {
        sync_cursor: Some("local:340282366920938463463374607431768211455"),
        ..Default::default()
    });
    s.new_ticket("Cursor");
    s.out(&["tracker", "sync"], None);
    assert_eq!(s.tracker_status()[0].cursor.as_deref(), Some(seeded));
    s.out(&["tracker", "sync", "--full"], None);
    let cur = s.tracker_status()[0].cursor.clone().expect("cursor");
    assert_ne!(cur, seeded, "full sync lists everything again");
}

#[test]
fn ticket_without_fleetd_hints() {
    let env = TestEnv::new();
    let root = env.temp.path().join("proj");
    git_init(&root);
    for args in [
        vec!["ticket", "ready"],
        vec!["ticket", "list"],
        vec!["tracker", "status"],
    ] {
        env.fleet(&args)
            .env("PATH", sys_path())
            .current_dir(&root)
            .assert()
            .failure()
            .code(1)
            .stderr(predicates::str::contains("fleetd is not running"));
    }
}

fn github_cfg() -> String {
    "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo\"\n".into()
}

fn github_env(uri: String) -> Vec<(String, String)> {
    vec![
        ("FLEET_GITHUB_API".into(), uri),
        ("FLEET_GITHUB_TOKEN".into(), "test-token".into()),
    ]
}

fn issue_fixture(n: &str) -> serde_json::Value {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/http/github");
    serde_json::from_str(&std::fs::read_to_string(p.join(n)).unwrap()).unwrap()
}

/// I1: a remote write slower than the old 2 s client timeout still completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ticket_new_survives_a_slow_tracker() {
    let gh = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/repos/example-org/demo/issues"))
        .respond_with(
            ResponseTemplate::new(201)
                .set_body_json(issue_fixture("issue_todo.json"))
                .set_delay(Duration::from_millis(2600)),
        )
        .expect(1)
        .mount(&gh)
        .await;
    let uri = gh.uri();
    let out = tokio::task::spawn_blocking(move || {
        let s = setup(Seed {
            config: Some(github_cfg()),
            daemon_env: github_env(uri),
            ..Default::default()
        });
        s.out(&["ticket", "new", "Slow one"], None)
    })
    .await
    .unwrap();
    assert_eq!(out, "GH-1 https://github.com/example-org/demo/issues/1\n");
}

/// I2: fleetd bounds a tracker call and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ticket_call_times_out_inside_fleetd() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/issues/1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(issue_fixture("issue_todo.json"))
                .set_delay(Duration::from_secs(60)),
        )
        .mount(&gh)
        .await;
    let uri = gh.uri();
    tokio::task::spawn_blocking(move || {
        let mut env = github_env(uri);
        env.push(("FLEET_TRACKER_CALL_TIMEOUT_MS".into(), "400".into()));
        let s = setup(Seed {
            config: Some(github_cfg()),
            daemon_env: env,
            ..Default::default()
        });
        // warm fleetd first (it was already started by setup, this proves it answers), so the
        // clock below covers the tracker call only
        s.out(&["tracker", "status"], None);
        let started = Instant::now();
        s.fleet(&["ticket", "get", "GH-1"])
            .assert()
            .failure()
            .code(1)
            .stderr(predicates::str::contains("timed out"));
        // loose: well under the 60 s mock delay, whatever the machine load
        assert!(
            started.elapsed() < Duration::from_secs(25),
            "{:?}",
            started.elapsed()
        );
    })
    .await
    .unwrap();
}

/// I3: a locked 1Password is reported as such and raises the shared alert.
#[test]
fn ticket_locked_op_raises_the_shared_alert() {
    let s = setup(Seed {
        config: Some(
            "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo\"\n\n[tracker.auth]\ntoken = \"op://v/i/f\"\n"
                .into(),
        ),
        op_locked: true,
        ..Default::default()
    });
    s.fleet(&["ticket", "list"])
        .assert()
        .failure()
        .code(1)
        .stderr(predicates::str::contains("1Password locked"));
    // fleetd's startup sync reads the same locked secret, so either it or the call above
    // raises the alert: this checks that it is raised, not which of the two did it
    let db = s.env.temp.path().join("state/fleet.db");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let deadline = Instant::now() + support::WAIT;
    loop {
        let v = rt.block_on(async {
            let st = TursoStore::open_read_only(&db).await.unwrap();
            st.meta_get("tracker.op_locked").await.unwrap()
        });
        if v.is_some_and(|v| v != "0") {
            break;
        }
        assert!(Instant::now() < deadline, "alert never raised");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A sync asked while the first tick's `route` is still running does not wait for it: with no
/// answer yet the network is unknown, which is not offline.
#[test]
fn tracker_sync_during_the_first_route_read_does_not_wait() {
    let t = tempfile::tempdir().unwrap();
    let (gate, asked) = (t.path().join("gate"), t.path().join("gate.asked"));
    // the first call, the first tick's, answers only once the gate is open (or the temp dir is
    // gone); later calls answer at once. Down every time.
    let route = t.path().join("route-fake");
    let script = format!(
        "#!/bin/sh\nmkdir '{gate}.first' 2>/dev/null || exit 1\ntouch '{asked}'\n\
         while [ ! -e '{gate}' ] && [ -e '{asked}' ]; do sleep 0.02; done\nexit 1\n",
        gate = gate.display(),
        asked = asked.display(),
    );
    std::fs::write(&route, script).unwrap();
    std::fs::set_permissions(&route, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let s = setup(Seed {
        daemon_env: vec![("FLEET_ROUTE_BIN".into(), route.display().to_string())],
        ..Default::default()
    });
    let deadline = Instant::now() + support::WAIT;
    while !asked.exists() {
        assert!(Instant::now() < deadline, "the first tick never ran route");
        std::thread::sleep(Duration::from_millis(10));
    }
    let out = std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        let s = &s;
        scope.spawn(move || tx.send(s.out(&["tracker", "sync"], None)).unwrap());
        // inside the 5 s probe limit, with the gate still shut
        let early = rx.recv_timeout(Duration::from_secs(4));
        std::fs::write(&gate, "").unwrap();
        early.expect("the sync waited for route")
    });
    assert!(!out.contains("offline"), "{out}");
}

/// I4: a manual sync while offline skips, counts no failure and leaves `next_at` alone.
#[test]
fn tracker_sync_offline_skips_without_failure() {
    let t = tempfile::tempdir().unwrap();
    let (runs, route) = (t.path().join("runs"), t.path().join("route-down"));
    let script = format!("#!/bin/sh\necho x >> '{}'\nexit 1\n", runs.display());
    std::fs::write(&route, script).unwrap();
    std::fs::set_permissions(&route, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let s = setup(Seed {
        daemon_env: vec![("FLEET_ROUTE_BIN".into(), route.display().to_string())],
        global: Some("[timers]\ntick = \"100ms\"\n".into()),
        ..Default::default()
    });
    // a second run of `route` starts only once the first answer is kept
    let deadline = Instant::now() + support::WAIT;
    while std::fs::read_to_string(&runs).map_or(0, |r| r.lines().count()) < 2 {
        assert!(Instant::now() < deadline, "route did not run twice");
        std::thread::sleep(Duration::from_millis(10));
    }
    s.new_ticket("Offline");
    let out = s.out(&["tracker", "sync"], None);
    assert_eq!(out, format!("skipped {}: offline\n", s.name));
    let out = s.out(&["tracker", "sync", "--full"], None);
    assert_eq!(out, format!("skipped {}: offline\n", s.name));
    let st = &s.tracker_status()[0];
    assert!(
        st.last_err.is_none() && st.last_ok.is_none() && st.next_at.is_none(),
        "{st:?}"
    );
}
