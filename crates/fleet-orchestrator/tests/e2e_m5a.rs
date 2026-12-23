//! M5a acceptance: ticket labels, `--requires`, the PR loop and the secrets guard. The real
//! `fleetd` and `fleet` binaries run against a wiremock GitHub for `example-org/demo`; Rex and
//! the host tools are the checked-in fakes. The CPU gate at a fixed load runs in process with a
//! fake sampler, because the daemon samples the real machine. Nothing outside the temp
//! directory is read or written, and no request leaves the machine.

mod fake_store;
mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config;
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::queue::{RecentSpawns, Spawner, pass_with};
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{RunId, Store};
use serde_json::{Value, json};
use support::{Fleetd, TestEnv};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const REPORT: &str = "# Result\nDone.\n\n## Acceptance checks\n- `cargo nextest run` -> ok\n";

/// What GitHub says about PR #7 of `example-org/demo`; the test changes it step by step.
#[derive(Default)]
struct PrState {
    head: String,
    green: bool,
    merged: bool,
    reviews: Vec<Value>,
    comments: Vec<Value>,
    log: Vec<String>,
}

#[derive(Clone, Default)]
struct Gh(Arc<Mutex<PrState>>);

impl Respond for Gh {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let mut s = self.0.lock().unwrap();
        let path = req.url.path().to_owned();
        let method = req.method.as_str().to_owned();
        s.log.push(format!("{method} {path}"));
        let ok = |v: Value| ResponseTemplate::new(200).set_body_json(v);
        if method == "PUT" && path == "/repos/example-org/demo/pulls/7/merge" {
            s.merged = true;
            return ok(json!({"merged": true}));
        }
        if method != "GET" {
            return ResponseTemplate::new(204);
        }
        let repo = "/repos/example-org/demo";
        let commit = format!("{repo}/commits/{}", s.head);
        match path.as_str() {
            "/user" => ok(json!({"login": "fleet-bot"})),
            p if p == format!("{repo}/pulls") => ok(json!([{
                "number": 7,
                "state": if s.merged { "closed" } else { "open" },
                "merged_at": s.merged.then_some("2026-12-21T11:00:00Z"),
                "head": {"sha": s.head, "ref": "fleet/t-1"},
                "base": {"ref": "main"},
            }])),
            p if p == format!("{commit}/check-runs") => {
                let (status, conclusion) = if s.green {
                    ("completed", Some("success"))
                } else {
                    ("in_progress", None)
                };
                ok(json!({"total_count": 1, "check_runs": [
                    {"id": 1, "name": "test", "status": status, "conclusion": conclusion},
                ]}))
            }
            p if p == format!("{commit}/status") => ok(json!({"statuses": []})),
            p if p == format!("{repo}/pulls/7/reviews") => ok(json!(s.reviews)),
            p if p == format!("{repo}/pulls/7/comments") => ok(json!([])),
            p if p == format!("{repo}/issues/7/comments") => ok(json!(s.comments)),
            _ => ResponseTemplate::new(404).set_body_json(json!({"message": "Not Found"})),
        }
    }
}

fn review(id: u64, user: &str, state: &str, body: &str, sha: &str) -> Value {
    json!({
        "id": id, "user": {"login": user, "type": "User"}, "state": state, "body": body,
        "commit_id": sha, "submitted_at": format!("2026-12-21T10:0{id}:00Z"),
        "html_url": format!("https://github.com/example-org/demo/pull/7#pullrequestreview-{id}"),
    })
}

fn git(dir: &Path, home: &Path, args: &[&str]) -> String {
    let out = Std::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("HOME", home)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn make_repo(root: &Path, home: &Path, tickets: &[(&str, &str)]) {
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    for (id, front) in tickets {
        fs::write(
            root.join(format!(".fleet/tickets/{id}.md")),
            format!("---\nid: {id}\ntitle: Ticket {id}\nstate: ready\n{front}---\n\nDo {id}.\n"),
        )
        .unwrap();
    }
    git(root, home, &["init", "-q", "-b", "main"]);
    git(root, home, &["add", "-A"]);
    git(root, home, &["commit", "-q", "-m", "init"]);
}

/// `--env K=V` pairs of a recorded `window new` call.
fn env_of(call: &str) -> Vec<(String, String)> {
    let toks: Vec<&str> = call.split_whitespace().collect();
    toks.windows(2)
        .filter(|w| w[0] == "--env")
        .filter_map(|w| w[1].split_once('='))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

struct Rig {
    env: TestEnv,
    rt: tokio::runtime::Runtime,
    t: PathBuf,
    demo: PathBuf,
    side: PathBuf,
    gh: Gh,
    gh_server: MockServer,
    proxy: MockServer,
}

impl Rig {
    fn new() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().canonicalize().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let gh = Gh::default();
        let (gh_server, proxy) = rt.block_on(async {
            let g = MockServer::start().await;
            Mock::given(any()).respond_with(gh.clone()).mount(&g).await;
            // any request that honours the proxy variables lands here; the test asserts none did
            let p = MockServer::start().await;
            Mock::given(any())
                .respond_with(ResponseTemplate::new(502))
                .mount(&p)
                .await;
            (g, p)
        });
        let home = t.join("home");
        for d in [
            "home",
            "rexdir",
            "rexcfg",
            "bash",
            "trap",
            "config/projects",
        ] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            t.join("rex"),
        )
        .unwrap();
        fs::set_permissions(t.join("rex"), fs::Permissions::from_mode(0o755)).unwrap();
        // an `op` or `gh` found on PATH only leaves a trace; the test asserts there is none
        for tool in ["op", "gh"] {
            let p = t.join("trap").join(tool);
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\necho \"{tool} $*\" >> '{}'\nexit 1\n",
                    t.join("trapped.log").display()
                ),
            )
            .unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
        }

        let demo = t.join("demo");
        make_repo(
            &demo,
            &home,
            &[
                ("T-1", "fleet.exec: light\nfleet.color: red\n"),
                ("T-2", "fleet.exec: local\n"),
                ("T-4", ""),
            ],
        );
        git(
            &demo,
            &home,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/example-org/demo.git",
            ],
        );
        git(&demo, &home, &["checkout", "-q", "-b", "fleet/T-1"]);
        let side = t.join("side");
        make_repo(&side, &home, &[("DEMO-12", "")]);

        fs::write(
            t.join("config/config.toml"),
            "rex_session = \"S-test\"\n\n[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\n\
             light_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 0.01\n\
             light_min_free_gb = 0.1\nhard_max = 10\n\n[janitor]\nfree_gb_min = 0.01\n\n\
             [timers]\ntick = \"200ms\"\n",
        )
        .unwrap();
        let rig = Rig {
            env,
            rt,
            t,
            demo,
            side,
            gh,
            gh_server,
            proxy,
        };
        rig.demo_config("local");
        rig
    }

    fn demo_config(&self, exec: &str) {
        fs::write(
            self.t.join("config/projects/demo.toml"),
            format!(
                "exec = \"{exec}\"\nmerge = \"on_green\"\n\n[checks]\npoll = \"200ms\"\n\n\
                 [pr]\napprovals = 1\ntrusted = [\"alice\"]\n\n\
                 [guards]\nsecrets_allow = [\"op://Dev/demo\"]\n"
            ),
        )
        .unwrap();
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        let p = |s: &str| self.t.join(s).display().to_string();
        [
            ("PATH", format!("{}:/usr/bin:/bin", p("trap"))),
            ("FLEET_STATE_DIR", p("state")),
            ("FLEET_CONFIG_DIR", p("config")),
            ("FLEET_REX_BIN", p("rex")),
            ("FAKE_REX_DIR", p("rexdir")),
            ("FLEET_REX_CONFIG_DIR", p("rexcfg")),
            ("FLEET_GITHUB_API", self.gh_server.uri()),
            ("FLEET_GITHUB_TOKEN", "test-token".into()),
            ("FLEET_GH_BIN", p("trap/gh")),
            ("HTTP_PROXY", self.proxy.uri()),
            ("HTTPS_PROXY", self.proxy.uri()),
            ("ALL_PROXY", self.proxy.uri()),
            ("NO_PROXY", "127.0.0.1,localhost".into()),
        ]
        .map(|(k, v)| (k.to_owned(), v))
        .to_vec()
    }

    fn fleetd(&self) -> Fleetd {
        let mut cmd = self.env.fleetd_command();
        for (k, v) in self.extra_env() {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn fleetd");
        let socket = self.t.join("state/fleetd.sock");
        let deadline = Instant::now() + Duration::from_secs(20);
        while std::os::unix::net::UnixStream::connect(&socket).is_err() {
            if Instant::now() >= deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                panic!("fleetd did not start");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        Fleetd { child, socket }
    }

    fn run(&self, cwd: &Path, extra: &[(String, String)], args: &[&str]) -> Output {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(cwd);
        for (k, v) in self.env.env_vars().into_iter().chain(self.extra_env()) {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdin(Stdio::null());
        c.output().expect("run fleet")
    }

    /// `fleet args` in `cwd`; stdout, trimmed. Fails the test on a non-zero exit.
    fn ok_in(&self, cwd: &Path, extra: &[(String, String)], args: &[&str]) -> String {
        let o = self.run(cwd, extra, args);
        assert!(
            o.status.success(),
            "fleet {args:?} failed: {}{}\n{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr),
            self.diag()
        );
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    fn ok(&self, args: &[&str]) -> String {
        self.ok_in(&self.demo, &[], args)
    }

    fn row(&self, ticket: &str) -> Value {
        let rows: Value = serde_json::from_str(&self.ok(&["ls", "--all", "--json"])).unwrap();
        rows.as_array()
            .unwrap()
            .iter()
            .find(|r| r["ticket"] == ticket && r["kind"] == "work")
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn calls(&self) -> Vec<String> {
        fs::read_to_string(self.t.join("rexdir/calls.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Env of every tab opened for `ticket` whose run dir is `kind` (`work`, `review`).
    fn tabs(&self, ticket: &str, kind: &str) -> Vec<Vec<(String, String)>> {
        let want = ("FLEET_TICKET".to_owned(), ticket.to_owned());
        let dir = format!("/{ticket}/{kind}-");
        self.calls()
            .iter()
            .filter(|l| l.contains("window new"))
            .map(|l| env_of(l))
            .filter(|e| {
                e.contains(&want) && e.iter().any(|(k, v)| k == "FLEET_RUN" && v.contains(&dir))
            })
            .collect()
    }

    /// The env of the newest such tab.
    fn window_env(&self, ticket: &str, kind: &str) -> Vec<(String, String)> {
        self.tabs(ticket, kind)
            .pop()
            .unwrap_or_else(|| panic!("no {kind} tab for {ticket}\n{}", self.diag()))
    }

    fn sent(&self) -> String {
        fs::read_to_string(self.t.join("rexdir/sent.log")).unwrap_or_default()
    }

    fn events(&self, kind: &str) -> usize {
        self.ok(&["events", "--all", "--last", "500"])
            .lines()
            .filter(|l| l.split_whitespace().any(|w| w == kind))
            .count()
    }

    fn requests(&self, prefix: &str) -> usize {
        self.gh
            .0
            .lock()
            .unwrap()
            .log
            .iter()
            .filter(|l| l.starts_with(prefix))
            .count()
    }

    /// Wait until `n` more polls read the reviews of the PR (each tick acts on what it read).
    fn polls(&self, n: usize) {
        let get = "GET /repos/example-org/demo/pulls/7/reviews";
        let want = self.requests(get) + n;
        self.wait_for("PR polls", || self.requests(get) >= want);
    }

    fn pr_items(&self) -> Vec<String> {
        self.ok(&["review", "ls"])
            .lines()
            .filter(|l| l.contains("pr_comment") || l.contains("bob"))
            .map(str::to_owned)
            .collect()
    }

    /// Worker or reviewer side: report, then `fleet set ...` with the env of its tab.
    fn set(&self, env: &[(String, String)], args: &[&str]) {
        let (_, dir) = env
            .iter()
            .find(|(k, _)| k == "FLEET_RUN")
            .expect("FLEET_RUN");
        let dir = PathBuf::from(dir);
        fs::write(dir.join("report.md"), REPORT).unwrap();
        let mut a = vec!["set"];
        a.extend_from_slice(args);
        self.ok_in(&self.demo, env, &a);
    }

    fn diag(&self) -> String {
        let tail = |p: &str| {
            let t = fs::read_to_string(self.t.join(p)).unwrap_or_default();
            let v: Vec<&str> = t.lines().collect();
            v[v.len().saturating_sub(40)..].join("\n")
        };
        format!(
            "fleetd.log:\n{}\nrex calls:\n{}\nsent:\n{}\ngithub:\n{:?}",
            tail("state/fleetd.log"),
            tail("rexdir/calls.log"),
            tail("rexdir/sent.log"),
            self.gh.0.lock().unwrap().log.iter().rev().take(30),
        )
    }

    fn wait_for(&self, what: &str, mut f: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !f() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}\n{}",
                self.diag()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

struct Load(f64);

impl Sampler for Load {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(SystemSample {
            free_gb: 16.0,
            load1: self.0 / 100.0 * 8.0,
            ncpu: 8,
            disk_free_gb: 100.0,
            pressure: Pressure::Normal,
            thermal: Thermal::Nominal,
            ..Default::default()
        })
    }
}

#[derive(Default)]
struct Started(Mutex<Vec<RunId>>);

#[async_trait]
impl Spawner for Started {
    async fn start(&self, run: RunId) -> fleet_orchestrator::Result<()> {
        self.0.lock().unwrap().push(run);
        Ok(())
    }
}

/// Item 2: `--requires cpu<60` waits at 82 % and starts once the sample drops.
async fn requires_cpu_gate() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let home = t.join("home");
    fs::create_dir_all(&home).unwrap();
    let root = t.join("demo");
    make_repo(&root, &home, &[("T-3", "")]);
    fs::create_dir_all(t.join("rexdir")).unwrap();
    let vars = env.env_vars();
    let paths = Paths::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()));
    let cfg = config::embedded_default().unwrap();
    let cfg_for = {
        let c = cfg.clone();
        move |_: &str| c.clone()
    };
    let clock = Arc::new(FakeClock::new("2026-12-21T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(&t.join("state"), clock.clone()).await;
    let rex = RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
        .with_env("FAKE_REX_DIR", t.join("rexdir"));
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(rex),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(cfg_for.clone()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        link: Default::default(),
    };
    let project = Project {
        name: "demo".into(),
        root: root.clone(),
    };
    let p = SpawnParams {
        host: None,
        account: None,
        requires: Some("cpu<60".into()),
        project_root: root.display().to_string(),
        ticket: "T-3".into(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        exec: None,
        brief_path: None,
        goal: None,
        worktree: None,
        cwd: Some(root.display().to_string()),
        rex_session: Some("S-test".into()),
        force: false,
        rounds: None,
    };
    let run = spawn::prepare_run(&ctx, &project, &cfg, &p).await.unwrap();
    let started = Started::default();
    let pass = async |pct: f64| {
        pass_with(
            &*store,
            &Load(pct),
            &cfg_for,
            clock.as_ref(),
            &started,
            &cfg.capacity,
            &RecentSpawns::default(),
            &NoHosts,
            &|_| None,
        )
        .await
        .unwrap()
    };
    pass(82.0).await;
    let row = store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Queued);
    // the text `fleet ls` prints for a queued run
    assert_eq!(
        row.waiting_reason.as_deref(),
        Some("waiting: --requires cpu 82% > 60%")
    );
    assert!(started.0.lock().unwrap().is_empty());
    pass(20.0).await;
    assert_eq!(*started.0.lock().unwrap(), vec![run.id]);
    if let Some(trust) = spawn::start(&ctx, run.id).await.unwrap() {
        trust.await.unwrap();
    }
    let row = store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Running);
    assert_eq!(row.waiting_reason, None);
}

#[test]
fn m5a_end_to_end() {
    let rig = Rig::new();
    let home = rig.t.join("home");
    rig.gh.0.lock().unwrap().head = git(&rig.demo, &home, &["rev-parse", "HEAD"]);
    let _d = rig.fleetd();

    // 1. the ticket label tightens exec; `--explain` names it; a widening label is refused
    let o = rig.run(&rig.demo, &[], &["spawn", "T-1"]);
    let err = String::from_utf8_lossy(&o.stderr).into_owned();
    assert!(o.status.success(), "{err}");
    assert!(
        err.contains("warning: ignored label fleet:color (unknown key)"),
        "{err}"
    );
    rig.wait_for("T-1 running", || rig.row("T-1")["state"] == "running");
    assert_eq!(rig.row("T-1")["exec"], "light", "{}", rig.row("T-1"));
    let out = rig.ok(&["config", "show", "--ticket", "T-1", "--explain", "exec"]);
    assert!(
        out.contains("* ticket T-1 (label fleet:exec): light"),
        "{out}"
    );
    rig.demo_config("light");
    let o = rig.run(&rig.demo, &[], &["spawn", "T-2"]);
    let err = String::from_utf8_lossy(&o.stderr).into_owned();
    assert!(!o.status.success(), "{err}");
    assert!(
        err.contains(
            "ticket T-2 label fleet:exec=local would widen exec from light to local; refused (a ticket may only tighten exec)"
        ),
        "{err}"
    );
    assert_eq!(rig.row("T-2"), Value::Null);
    rig.demo_config("local");

    // 2. the CLI flag reaches the daemon and `fleet ls`; then the exact gate at a fixed load
    rig.ok(&["spawn", "T-4", "--requires", "cpu<0"]);
    rig.wait_for("T-4 waiting", || {
        let ls = rig.ok(&["ls"]);
        ls.contains("waiting: --requires cpu ") && ls.contains("% > 0%")
    });
    rig.rt.block_on(requires_cpu_gate());

    // 3. T-1 reaches review with a PR; alice requests changes: one round, one message
    // the run works in the project root, on the branch of the PR
    let cwd = rig.demo.clone();
    let commit = |file: &str| {
        fs::write(cwd.join(file), "x\n").unwrap();
        git(&cwd, &home, &["add", file]);
        git(&cwd, &home, &["commit", "-q", "-m", file]);
        git(&cwd, &home, &["rev-parse", "HEAD"])
    };
    let first = commit("one.txt");
    rig.gh.0.lock().unwrap().head = first.clone();
    let worker = rig.window_env("T-1", "work");
    rig.set(&worker, &["review", "ready"]);
    rig.wait_for("the PR on T-1", || rig.row("T-1")["pr"] == 7);
    rig.gh.0.lock().unwrap().reviews.push(review(
        1,
        "alice",
        "CHANGES_REQUESTED",
        "Please rename the thing.",
        &first,
    ));
    rig.wait_for("T-1 back at work", || rig.row("T-1")["state"] == "running");
    rig.polls(3);
    let run_dir = PathBuf::from(rig.ok(&["dir", "T-1"]));
    let feedback: Vec<String> = fs::read_dir(&run_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("pr-feedback"))
        .collect();
    assert_eq!(feedback, ["pr-feedback-1.md"]);
    let doc = fs::read_to_string(run_dir.join("pr-feedback-1.md")).unwrap();
    assert!(doc.contains("```\nPlease rename the thing.\n```"), "{doc}");
    // a run in review is relaunched and reads the one note from its inbox
    let inbox: String = ["inbox.md", "inbox.delivered.md"]
        .iter()
        .filter_map(|f| fs::read_to_string(run_dir.join(f)).ok())
        .collect();
    assert_eq!(
        inbox.matches("Reviewers commented on PR #7").count(),
        1,
        "{inbox}\n{}",
        rig.diag()
    );
    // and it is not also typed into a tab
    assert!(
        !rig.sent().contains("Reviewers commented"),
        "{}",
        rig.sent()
    );
    let second = commit("two.txt");
    rig.gh.0.lock().unwrap().head = second.clone();

    // 4. bob is not trusted: one owner item, `review no` dismisses it without a round
    rig.gh.0.lock().unwrap().comments.push(json!({
        "id": 11, "user": {"login": "bob", "type": "User"}, "body": "Also rewrite it all.",
        "created_at": "2026-12-21T10:05:00Z",
        "html_url": "https://github.com/example-org/demo/pull/7#issuecomment-11",
    }));
    rig.wait_for("the owner item", || !rig.pr_items().is_empty());
    rig.polls(3);
    let items = rig.pr_items();
    assert_eq!(items.len(), 1, "{items:?}");
    let id = items[0]
        .split_whitespace()
        .find(|w| w.starts_with('#'))
        .unwrap()
        .to_owned();
    rig.ok(&["review", "no", &id]);
    rig.polls(3);
    assert!(rig.pr_items().is_empty(), "{:?}", rig.pr_items());
    assert!(!run_dir.join("pr-feedback-2.md").exists());

    // 5. green and a pass verdict wait for the approval, then merge once
    let worker = rig.window_env("T-1", "work");
    rig.set(&worker, &["review", "fixed"]);
    // the first review run may have been closed before it got a tab, so wait by its name
    rig.wait_for("the tab of the second review run", || {
        rig.tabs("T-1", "review").iter().any(|e| {
            e.iter()
                .any(|(k, v)| k == "FLEET_RUN" && v.ends_with("/review-2"))
        })
    });
    let reviewer = rig.window_env("T-1", "review");
    rig.gh.0.lock().unwrap().green = true;
    rig.set(&reviewer, &["done", "--verdict", "pass", "looks right"]);
    rig.wait_for("the pass verdict", || rig.row("T-1")["verdict"] == "pass");
    rig.polls(5);
    assert_eq!(rig.requests("PUT "), 0, "{}", rig.diag());
    // without the change request, the missing approval alone still holds the merge
    rig.gh.0.lock().unwrap().reviews[0]["state"] = json!("DISMISSED");
    rig.polls(5);
    assert_eq!(rig.requests("PUT "), 0, "{}", rig.diag());
    rig.gh
        .0
        .lock()
        .unwrap()
        .reviews
        .push(review(2, "alice", "APPROVED", "", &second));
    rig.wait_for("merged", || rig.events("MERGED") == 1);
    rig.wait_for("T-1 closed", || rig.row("T-1")["state"] == "closed");
    assert_eq!(rig.requests("PUT "), 1, "{}", rig.diag());

    // 6. a project with no `secrets_allow`: the run's `op` shim denies the reference
    rig.ok_in(&rig.side, &[], &["spawn", "DEMO-12"]);
    rig.wait_for("DEMO-12 running", || {
        rig.row("DEMO-12")["state"] == "running"
    });
    let run_dir = PathBuf::from(rig.ok_in(&rig.side, &[], &["dir", "DEMO-12"]));
    // the shim an opencode run gets on its PATH, built from the run's own guard snapshot
    let shims =
        fleet_orchestrator::guard::shim::install(&run_dir, Path::new(env!("CARGO_BIN_EXE_fleet")))
            .unwrap();
    let o = Std::new(shims.join("op"))
        .env_clear()
        .args(["read", "op://Dev/x"])
        .env("FLEET_REAL_OP", rig.t.join("trap/op"))
        .env("FLEET_SECRETS_ALLOW", run_dir.join("secrets_allow"))
        .current_dir(&rig.side)
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&o.stderr).into_owned();
    assert_eq!(o.status.code(), Some(126), "{err}");
    assert!(err.contains("secrets_allow is empty"), "{err}");

    // 7. nothing left the machine; no `op` or `gh` ran; fleetd wrote nothing but the merge
    let proxied = rig
        .rt
        .block_on(rig.proxy.received_requests())
        .unwrap_or_default();
    assert!(proxied.is_empty(), "{proxied:?}");
    for l in &rig.gh.0.lock().unwrap().log {
        assert!(
            l.starts_with("GET /repos/example-org/demo/")
                || l == "GET /user"
                || l == "PUT /repos/example-org/demo/pulls/7/merge"
                || l.starts_with("DELETE /repos/example-org/demo/git/refs/heads/"),
            "{l}"
        );
    }
    assert!(!rig.t.join("trapped.log").exists());
    assert!(!rig.t.join("op/calls.log").exists());
}
