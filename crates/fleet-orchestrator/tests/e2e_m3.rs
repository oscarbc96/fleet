//! M3 acceptance: trackers, auto start, the review queue, ntfy and the palette setup through the
//! real `fleetd` and `fleet` binaries. GitHub and ntfy are two wiremock servers; Rex, `op`,
//! `ioreg` and the other host tools are the checked-in fakes. Nothing outside the one temp
//! directory is read or written, and no request leaves the machine.

mod support;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::{Fleetd, TestEnv};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const TOPIC_REF: &str = "op://Private/fleet-ntfy/topic";
const TOPIC: &str = "m3-test-topic";
const GH_TOKEN_REF: &str = "op://Private/fleet-gh2/token";
const GH_TOKEN_REF3: &str = "op://Private/fleet-gh3/token";

/// A stateful stand-in for the GitHub issues API of the repos `example-org/demo` and
/// `example-org/demo2`. It records every request as `METHOD path body`.
#[derive(Default)]
struct Gh {
    issues: Mutex<Vec<(String, Value)>>,
    log: Mutex<Vec<String>>,
    fail_writes: AtomicBool,
    clock: AtomicU64,
}

impl Gh {
    fn put(&self, repo: &str, number: u64, title: &str, labels: &[&str]) {
        let at = self.clock.fetch_add(1, Ordering::SeqCst) + 1;
        let labels: Vec<Value> = labels.iter().map(|l| json!({"name": l})).collect();
        self.issues.lock().unwrap().push((
            repo.to_owned(),
            json!({
                "number": number, "title": title, "body": format!("Body of {title}"),
                "state": "open", "state_reason": null, "labels": labels,
                "html_url": format!("https://github.com/example-org/{repo}/issues/{number}"),
                "updated_at": stamp(at),
            }),
        ));
    }

    /// Close an issue from outside, as a person would.
    fn close_from_outside(&self, repo: &str, number: u64, reason: &str) {
        let at = self.clock.fetch_add(1, Ordering::SeqCst) + 1;
        for (r, i) in self.issues.lock().unwrap().iter_mut() {
            if r == repo && i["number"] == number {
                i["state"] = json!("closed");
                i["state_reason"] = json!(reason);
                i["updated_at"] = json!(stamp(at));
            }
        }
    }

    fn requests(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    fn count(&self, needle: &str) -> usize {
        self.requests()
            .iter()
            .filter(|l| l.contains(needle))
            .count()
    }

    fn issue(&self, repo: &str, number: u64) -> Value {
        self.issues
            .lock()
            .unwrap()
            .iter()
            .find(|(r, i)| r == repo && i["number"] == number)
            .map(|(_, i)| i.clone())
            .unwrap_or_else(|| panic!("no issue {repo}#{number}"))
    }
}

fn stamp(n: u64) -> String {
    format!("2026-12-19T10:00:{:02}Z", n.min(59))
}

struct GhResponder(Arc<Gh>);

impl Respond for GhResponder {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let gh = &self.0;
        let path = req.url.path().to_owned();
        let body = String::from_utf8_lossy(&req.body).into_owned();
        gh.log
            .lock()
            .unwrap()
            .push(format!("{} {path} {body}", req.method));
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        // /repos/<owner>/<repo>/<what>[/<n>[/comments]]
        let ["repos", _owner, repo, what, rest @ ..] = parts.as_slice() else {
            return ResponseTemplate::new(404).set_body_json(json!({"message": "Not Found"}));
        };
        let write = req.method.as_str() != "GET";
        if write && gh.fail_writes.load(Ordering::SeqCst) {
            return ResponseTemplate::new(500).set_body_json(json!({"message": "boom"}));
        }
        match (*what, rest, req.method.as_str()) {
            ("issues", [], "GET") => {
                // like GitHub: an ETag per listing state, `since` is inclusive
                let etag = format!("\"v{}\"", gh.clock.load(Ordering::SeqCst));
                let same = req
                    .headers
                    .get("if-none-match")
                    .is_some_and(|v| v.to_str().is_ok_and(|v| v == etag));
                if same {
                    gh.log
                        .lock()
                        .unwrap()
                        .push(format!("  list {repo} 304 {etag}"));
                    return ResponseTemplate::new(304);
                }
                let since = req
                    .url
                    .query_pairs()
                    .find(|(k, _)| k == "since")
                    .map(|(_, v)| v.into_owned());
                let all: Vec<Value> = gh
                    .issues
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(r, _)| r == repo)
                    .filter(|(_, i)| {
                        since
                            .as_deref()
                            .is_none_or(|s| i["updated_at"].as_str().unwrap_or("") >= s)
                    })
                    .map(|(_, i)| i.clone())
                    .collect();
                gh.log.lock().unwrap().push(format!(
                    "  list {repo} since={since:?} etag={etag} -> {} issues",
                    all.len()
                ));
                ResponseTemplate::new(200)
                    .insert_header("etag", etag.as_str())
                    .set_body_json(all)
            }
            ("issues", [n], "GET") => {
                let n: u64 = n.parse().unwrap_or(0);
                match gh
                    .issues
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(r, i)| r == repo && i["number"] == n)
                {
                    Some((_, i)) => ResponseTemplate::new(200).set_body_json(i),
                    None => {
                        ResponseTemplate::new(404).set_body_json(json!({"message": "Not Found"}))
                    }
                }
            }
            ("issues", [n], "PATCH") => {
                let n: u64 = n.parse().unwrap_or(0);
                let patch: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                let at = gh.clock.fetch_add(1, Ordering::SeqCst) + 1;
                let mut issues = gh.issues.lock().unwrap();
                let Some((_, i)) = issues
                    .iter_mut()
                    .find(|(r, i)| r == repo && i["number"] == n)
                else {
                    return ResponseTemplate::new(404)
                        .set_body_json(json!({"message": "Not Found"}));
                };
                if let Some(s) = patch.get("state") {
                    i["state"] = s.clone();
                }
                if let Some(s) = patch.get("state_reason") {
                    i["state_reason"] = s.clone();
                }
                if let Some(Value::Array(ls)) = patch.get("labels") {
                    i["labels"] = Value::Array(ls.iter().map(|l| json!({"name": l})).collect());
                }
                i["updated_at"] = json!(stamp(at));
                ResponseTemplate::new(200).set_body_json(i.clone())
            }
            ("issues", [_, "comments"], "POST") => {
                ResponseTemplate::new(201).set_body_json(json!({"id": 1}))
            }
            ("labels", [], "POST") => ResponseTemplate::new(201).set_body_json(json!({"id": 1})),
            _ => ResponseTemplate::new(404).set_body_json(json!({"message": "Not Found"})),
        }
    }
}

struct Rig {
    env: TestEnv,
    rt: tokio::runtime::Runtime,
    rex: PathBuf,
    demo: PathBuf,
    demo2: PathBuf,
    demo3: PathBuf,
    gh: Arc<Gh>,
    gh_server: MockServer,
    ntfy_server: MockServer,
    proxy_server: MockServer,
}

fn git(dir: &Path, home: &Path, args: &[&str]) {
    let st = Std::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("HOME", home)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .unwrap();
    assert!(st.success(), "git {args:?}");
}

fn make_repo(root: &Path, home: &Path, name: &str, project_toml: &str) -> PathBuf {
    let repo = root.join(name);
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join(".fleet.toml"), project_toml).unwrap();
    fs::write(repo.join("README.md"), "demo\n").unwrap();
    git(&repo, home, &["init", "-q", "-b", "main"]);
    git(&repo, home, &["add", "-A"]);
    git(&repo, home, &["commit", "-q", "-m", "init"]);
    repo
}

impl Rig {
    fn new() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let gh = Arc::new(Gh::default());
        let (gh_server, ntfy_server, proxy_server) = rt.block_on(async {
            let g = MockServer::start().await;
            Mock::given(any())
                .respond_with(GhResponder(gh.clone()))
                .mount(&g)
                .await;
            let n = MockServer::start().await;
            Mock::given(any())
                .respond_with(ResponseTemplate::new(200))
                .mount(&n)
                .await;
            // any request that honours the proxy variables and is not for a mock lands here
            let p = MockServer::start().await;
            Mock::given(any())
                .respond_with(ResponseTemplate::new(502))
                .mount(&p)
                .await;
            (g, n, p)
        });
        let rex = t.join("rexdir");
        fs::create_dir_all(&rex).unwrap();
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            t.join("rex"),
        )
        .unwrap();
        fs::set_permissions(
            t.join("rex"),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        fs::create_dir_all(t.join("bash")).unwrap();
        fs::write(t.join("bash/marker"), "setup").unwrap();
        fs::create_dir_all(t.join("home")).unwrap();
        fs::create_dir_all(t.join("rexcfg")).unwrap();
        let home = t.join("home");
        // fake op: the GitHub token of `demo` and the ntfy topic
        let item = |r: &str| t.join("op/items").join(r.replace('/', "_"));
        fs::write(item("op://Private/fleet-gh/token"), "gh-token-1").unwrap();
        fs::write(item(GH_TOKEN_REF), "gh-token-2").unwrap();
        fs::write(item(GH_TOKEN_REF3), "gh-token-3").unwrap();
        fs::write(item(TOPIC_REF), TOPIC).unwrap();
        let demo = make_repo(
            &t,
            &home,
            "demo",
            "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo\"\npoll = \"1s\"\n",
        );
        let demo2 = make_repo(
            &t,
            &home,
            "demo2",
            &format!(
                "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo2\"\npoll = \"1s\"\n\
                 auth = {{ token = \"{GH_TOKEN_REF}\" }}\n"
            ),
        );
        let demo3 = make_repo(
            &t,
            &home,
            "demo3",
            &format!(
                "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo3\"\npoll = \"1s\"\n\
                 auth = {{ token = \"{GH_TOKEN_REF3}\" }}\n"
            ),
        );
        fs::create_dir_all(t.join("config")).unwrap();
        fs::write(
            t.join("config/config.toml"),
            format!(
                "rex_session = \"S-test\"\n\n[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\n\
                 max_load_ratio = 1000.0\nmin_disk_gb = 0.01\nlight_min_free_gb = 0.1\nhard_max = 1\n\n\
                 [janitor]\nfree_gb_min = 0.01\n\n[timers]\ntick = \"200ms\"\n\n\
                 [github]\ntoken = \"op://Private/fleet-gh/token\"\n\n\
                 [auto_start]\nenabled = true\nevery = \"1s\"\nmax = 1\n\n\
                 [ntfy]\nenabled = true\nserver = \"{}\"\ntopic = \"{TOPIC_REF}\"\n",
                ntfy_server.uri()
            ),
        )
        .unwrap();
        Rig {
            env,
            rt,
            rex,
            demo,
            demo2,
            demo3,
            gh,
            gh_server,
            ntfy_server,
            proxy_server,
        }
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        let t = self.env.temp.path();
        vec![
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_GITHUB_API".into(), self.gh_server.uri()),
            ("FLEET_TEST_OUTBOX_BASE_MS".into(), "100".into()),
            // a stray client that honours the proxy variables ends up at the proxy mock, which
            // the test asserts never saw a request; the mocks themselves are reached directly
            ("HTTP_PROXY".into(), self.proxy_server.uri()),
            ("HTTPS_PROXY".into(), self.proxy_server.uri()),
            ("ALL_PROXY".into(), self.proxy_server.uri()),
            ("NO_PROXY".into(), "127.0.0.1,localhost".into()),
            (
                "FLEET_REX_CONFIG_DIR".into(),
                t.join("rexcfg").display().to_string(),
            ),
            ("FLEET_GH_BIN".into(), "/nonexistent/gh".into()),
            (
                "FLEET_IOREG_BIN".into(),
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/ioreg"
                )
                .into(),
            ),
        ]
    }

    fn start(&self) -> Fleetd {
        let mut cmd = self.env.fleetd_command();
        for (k, v) in self.extra_env() {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn fleetd");
        let socket = self.env.socket_path();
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

    fn cli_in(
        &self,
        cwd: &Path,
        extra: &[(String, String)],
        args: &[&str],
    ) -> std::process::Output {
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

    /// `fleet args` in the demo repo; stdout, trimmed. Fails the test on a non-zero exit.
    fn ok(&self, args: &[&str]) -> String {
        let o = self.cli_in(&self.demo, &[], args);
        assert!(
            o.status.success(),
            "fleet {args:?} failed: {}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    /// Exit code and stdout plus stderr.
    fn run(&self, cwd: &Path, args: &[&str]) -> (bool, String) {
        let o = self.cli_in(cwd, &[], args);
        (
            o.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
        )
    }

    fn as_worker(&self, env: &[(String, String)], args: &[&str]) -> (bool, String) {
        let o = self.cli_in(&self.demo, env, args);
        (
            o.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
        )
    }

    fn calls(&self) -> Vec<String> {
        read_lines(&self.rex.join("calls.log"))
    }

    fn window_news(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter(|l| l.contains("window new"))
            .collect()
    }

    fn state(&self, ticket: &str) -> String {
        let o = self.cli_in(&self.demo, &[], &["state", ticket]);
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    fn events(&self) -> String {
        self.ok(&["events", "--all", "--last", "500"])
    }

    fn event_count(&self, needle: &str) -> usize {
        self.events().lines().filter(|l| l.contains(needle)).count()
    }

    fn ntfy_posts(&self) -> Vec<wiremock::Request> {
        self.rt
            .block_on(self.ntfy_server.received_requests())
            .unwrap_or_default()
    }

    fn diag(&self) -> String {
        let tail = |p: PathBuf| {
            let t = fs::read_to_string(p).unwrap_or_default();
            let v: Vec<&str> = t.lines().collect();
            v[v.len().saturating_sub(40)..].join("\n")
        };
        format!(
            "ls:\n{}\ntracker status:\n{}\ngithub: {:#?}\nfleetd.log:\n{}\nevents:\n{}\nreview:\n{}",
            self.run(&self.demo, &["ls", "--all"]).1,
            self.run(&self.demo, &["tracker", "status"]).1,
            self.gh.requests(),
            tail(self.env.temp.path().join("state/fleetd.log")),
            self.events(),
            self.run(&self.demo, &["review", "ls", "--all"]).1,
        )
    }

    fn wait_for(&self, what: &str, secs: u64, mut f: impl FnMut() -> bool) {
        // a poll deadline, not a budget: a loaded machine is slow, a pass never waits it out
        let deadline = Instant::now() + Duration::from_secs(secs * 3);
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

fn read_lines(p: &Path) -> Vec<String> {
    fs::read_to_string(p)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// `--env K=V` pairs of a recorded `window new` call.
fn env_of(call: &str) -> Vec<(String, String)> {
    let toks: Vec<&str> = call.split_whitespace().collect();
    let mut out = Vec::new();
    for i in 0..toks.len().saturating_sub(1) {
        if toks[i] == "--env"
            && let Some((k, v)) = toks[i + 1].split_once('=')
        {
            out.push((k.to_owned(), v.to_owned()));
        }
    }
    out
}

/// Path, size and mtime of every entry (directories: path only).
fn listing(dir: &Path) -> BTreeSet<(String, u64, u128)> {
    fn walk(d: &Path, out: &mut BTreeSet<(String, u64, u128)>) {
        let Ok(rd) = fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let p = e.path();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                out.insert((format!("{}/", p.display()), 0, 0));
                walk(&p, out);
            } else {
                let mtime = m
                    .modified()
                    .unwrap()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                out.insert((p.display().to_string(), m.len(), mtime));
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(dir, &mut out);
    out
}

#[test]
fn m3_end_to_end() {
    let rig = Rig::new();
    let t = rig.env.temp.path().to_path_buf();
    let bash_before = listing(&t.join("bash"));
    let home_before = listing(&t.join("home"));
    rig.gh.put("demo", 7, "Seven", &["fleet"]);
    let _d = rig.start();
    let o = rig.cli_in(&rig.demo, &[], &["adopt"]);
    assert!(
        o.status.success(),
        "adopt demo: {}",
        String::from_utf8_lossy(&o.stderr)
    );

    // 1. the issue is mirrored and auto started: one AUTO-STARTED, never NEW_ISSUE
    rig.wait_for("GH-7 running", 15, || rig.state("GH-7") == "running");
    assert_eq!(rig.event_count("AUTO-STARTED GH-7"), 1, "{}", rig.diag());
    assert_eq!(rig.event_count("NEW_ISSUE"), 0, "{}", rig.diag());
    let news = rig.window_news();
    assert_eq!(news.len(), 1, "{news:?}");
    let work_env = env_of(&news[0]);
    let run_dir = PathBuf::from(rig.ok(&["dir", "GH-7"]));
    assert!(run_dir.is_dir());
    rig.wait_for("in_progress label", 10, || {
        rig.gh.count("status:in-progress") > 0
    });
    // the run works on the issue's branch
    let git_out = |args: &[&str]| {
        let o = Std::new("git")
            .arg("-C")
            .arg(&rig.demo)
            .args(args)
            .env("HOME", t.join("home"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    };
    assert!(
        git_out(&["branch", "--list", "fleet/gh-7"]).contains("fleet/gh-7"),
        "{}",
        git_out(&["branch", "--all"])
    );
    assert!(
        git_out(&["worktree", "list", "--porcelain"]).contains("branch refs/heads/fleet/gh-7"),
        "{}",
        git_out(&["worktree", "list", "--porcelain"])
    );

    // 2. `ticket ready` lists nothing for an open run; a comment reaches the tracker
    assert!(!rig.ok(&["ticket", "ready"]).contains("GH-7"));
    rig.ok(&["ticket", "comment", "GH-7", "hello"]);
    assert_eq!(rig.gh.count("issues/7/comments"), 1);
    assert!(rig.gh.requests().iter().any(|l| l.contains("hello")));

    // 3. a second ready issue with every slot taken is never announced as NEW_ISSUE
    rig.gh.put("demo", 8, "Eight", &["fleet"]);
    rig.wait_for("#8 mirrored", 10, || {
        rig.ok(&["ticket", "list"]).contains("GH-8")
    });
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(rig.event_count("NEW_ISSUE"), 0, "{}", rig.diag());
    assert_eq!(rig.state("GH-7"), "running");

    // 4. review state and a close without a PR reach the tracker; one FYI is queued
    fs::write(
        run_dir.join("report.md"),
        "# Result\nDone.\n\n## Acceptance checks\n- `cargo nextest run` -> ok\n",
    )
    .unwrap();
    let (ok, out) = rig.as_worker(&work_env, &["set", "review", "ready"]);
    assert!(ok, "{out}");
    rig.wait_for("status:review", 10, || rig.gh.count("status:review") > 0);
    rig.ok(&["close", "GH-7", "--verdict", "pass"]);
    rig.wait_for("issue closed as completed", 10, || {
        rig.gh.issue("demo", 7)["state"] == "closed"
            && rig.gh.issue("demo", 7)["state_reason"] == "completed"
    });
    let fyi: Vec<String> = rig
        .ok(&["review", "ls", "--all"])
        .lines()
        // the daemon's closed "nobody is watching" item is not a decision to count here
        .filter(|l| l.contains("GH-7") && !l.contains("unseen-"))
        .map(str::to_owned)
        .collect();
    assert_eq!(fyi.len(), 1, "{fyi:?}");
    assert!(fyi[0].contains("fyi"), "{fyi:?}");

    // the freed slot starts #8
    rig.wait_for("GH-8 running", 30, || rig.state("GH-8") == "running");
    // (closing a run may open a review tab of its own: pick the work tab of GH-8)
    let news: Vec<String> = rig
        .window_news()
        .into_iter()
        .filter(|l| l.contains(" GH-8 "))
        .collect();
    assert_eq!(news.len(), 1, "{news:?}");
    let work_env8 = env_of(&news[0]);

    // 5. the issue is closed under a live run: one TICKET_CLOSED, the run is untouched, and a
    // label write that follows the close (the run goes to review) never reopens the issue
    let patches = |rig: &Rig| rig.gh.count("PATCH /repos/example-org/demo/issues/8");
    rig.gh.close_from_outside("demo", 8, "not_planned");
    rig.wait_for("TICKET_CLOSED", 10, || {
        rig.event_count("TICKET_CLOSED GH-8") >= 1
    });
    let patches_at_close = patches(&rig);
    let run_dir8 = PathBuf::from(rig.ok(&["dir", "GH-8"]));
    fs::write(
        run_dir8.join("report.md"),
        "# Result\nDone.\n\n## Acceptance checks\n- `cargo nextest run` -> ok\n",
    )
    .unwrap();
    let (ok, out) = rig.as_worker(&work_env8, &["set", "review", "ready"]);
    assert!(ok, "{out}");
    rig.wait_for("a write on #8 after the close", 10, || {
        rig.gh.requests().iter().any(|l| {
            l.starts_with("PATCH /repos/example-org/demo/issues/8") && l.contains("status:review")
        })
    });
    assert!(patches(&rig) > patches_at_close);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(rig.event_count("TICKET_CLOSED GH-8"), 1, "{}", rig.diag());
    assert_eq!(rig.state("GH-8"), "review");
    assert_eq!(rig.gh.issue("demo", 8)["state"], "closed", "{}", rig.diag());

    // 6. a review item: REVIEW.md, one ntfy post, a CHANGES event
    rig.ok(&[
        "review",
        "add",
        "GH-9",
        "--url",
        "https://github.com/example-org/demo/pull/9",
        "--kind",
        "pr",
        "--title",
        "t",
    ]);
    let md = fs::read_to_string(t.join("state/REVIEW.md")).unwrap();
    let pending = md
        .split("## Pending")
        .nth(1)
        .unwrap()
        .split("\n## ")
        .next()
        .unwrap();
    assert!(pending.contains("GH-9"), "{md}");
    let titled = |rig: &Rig| {
        rig.ntfy_posts()
            .iter()
            .filter(|r| r.headers.get("title").is_some_and(|v| v == "demo GH-9"))
            .count()
    };
    rig.wait_for("ntfy post", 10, || titled(&rig) >= 1);
    assert_eq!(titled(&rig), 1);
    let listing_out = rig.ok(&["review", "ls"]);
    let id = listing_out
        .lines()
        .find(|l| l.contains("GH-9"))
        .and_then(|l| l.split_whitespace().find(|w| w.starts_with('#')))
        .unwrap_or_else(|| panic!("no #n in {listing_out}"))
        .to_owned();
    rig.ok(&["review", "changes", &id, "fix x"]);
    rig.wait_for("CHANGES", 10, || rig.event_count("CHANGES GH-9") >= 1);

    // 7. five failed writes give up as one review item
    let patches_before = patches(&rig);
    rig.gh.fail_writes.store(true, Ordering::SeqCst);
    rig.ok(&["close", "GH-8", "--verdict", "abandoned"]);
    let failed = |rig: &Rig| {
        rig.ok(&["review", "ls", "--all"])
            .lines()
            .filter(|l| l.contains("tracker_write_failed"))
            .count()
    };
    rig.wait_for("tracker_write_failed", 30, || failed(&rig) >= 1);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(failed(&rig), 1);
    // `write_retries` = 5 tries, all failed
    assert_eq!(patches(&rig) - patches_before, 5, "{}", rig.diag());
    rig.gh.fail_writes.store(false, Ordering::SeqCst);

    // 8. a locked 1Password: one alert, sync paused; unlocked, sync resumes. The second project's
    // token is read for the first time while locked (read tokens are cached).
    rig.gh.put("demo2", 1, "One", &[]);
    fs::write(t.join("op/locked"), "").unwrap();
    let o = rig.cli_in(&rig.demo2, &[], &["adopt"]);
    assert!(
        o.status.success(),
        "adopt demo2: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    rig.wait_for("op_locked", 10, || {
        rig.event_count("NEEDS_OWNER 1password op_locked") >= 1
    });
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(
        rig.event_count("NEEDS_OWNER 1password op_locked"),
        1,
        "{}",
        rig.diag()
    );
    assert_eq!(rig.gh.count("/repos/example-org/demo2/"), 0);
    fs::remove_file(t.join("op/locked")).unwrap();
    // a locked read is cached for 60 s by design
    rig.wait_for("demo2 synced", 75, || {
        rig.run(&rig.demo2, &["tracker", "status", "--project", "demo2"])
            .1
            .contains("demo2 github ok ")
    });
    assert!(rig.gh.count("/repos/example-org/demo2/issues") > 0);
    assert_eq!(rig.event_count("NEEDS_OWNER 1password op_locked"), 1);
    // the unlock cleared the alert: a new lock episode raises a second one
    rig.gh.put("demo3", 1, "One", &[]);
    fs::write(t.join("op/locked"), "").unwrap();
    let o = rig.cli_in(&rig.demo3, &[], &["adopt"]);
    assert!(
        o.status.success(),
        "adopt demo3: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    rig.wait_for("op_locked again", 20, || {
        rig.event_count("NEEDS_OWNER 1password op_locked") >= 2
    });
    fs::remove_file(t.join("op/locked")).unwrap();

    // 9. the palette setup and doctor; nothing leaked
    rig.ok(&["setup", "rex"]);
    let (ok, out) = rig.run(&rig.demo, &["doctor"]);
    assert!(out.contains("ok   rex-actions current"), "{out}");
    // this rig's PATH lacks some tools: exit 1 exactly when a MISS line is printed
    assert!(
        !out.contains("MISS fleetd") && !out.contains("MISS rex"),
        "{out}"
    );
    assert_eq!(ok, !out.contains("MISS "), "{out}");
    assert_eq!(listing(&t.join("bash")), bash_before, "bash home changed");
    assert_eq!(listing(&t.join("home")), home_before, "HOME changed");
    // every request that reached a mock, as METHOD path
    let seen = |server: &MockServer| -> BTreeSet<String> {
        rig.rt
            .block_on(server.received_requests())
            .unwrap()
            .iter()
            .map(|r| format!("{} {}", r.method, r.url.path()))
            .collect()
    };
    let expected_gh: BTreeSet<String> = [
        "GET /repos/example-org/demo/issues",
        "GET /repos/example-org/demo/issues/7",
        "GET /repos/example-org/demo/issues/8",
        "PATCH /repos/example-org/demo/issues/7",
        "PATCH /repos/example-org/demo/issues/8",
        "POST /repos/example-org/demo/issues/7/comments",
        "GET /repos/example-org/demo2/issues",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let mut gh_seen = seen(&rig.gh_server);
    // the review sync may poll this pull request when its first run is late
    gh_seen.remove("GET /repos/example-org/demo/pulls/9");
    assert_eq!(gh_seen, expected_gh);
    assert_eq!(
        seen(&rig.ntfy_server),
        BTreeSet::from([format!("POST /{TOPIC}")])
    );
    // nothing went through the proxy variables, so no other host was contacted by a client that
    // honours them
    assert!(
        seen(&rig.proxy_server).is_empty(),
        "{:?}",
        seen(&rig.proxy_server)
    );
}
