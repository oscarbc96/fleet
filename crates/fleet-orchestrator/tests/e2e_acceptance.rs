//! M1 acceptance: one ticket through the whole worker life against the real `fleetd` and
//! `fleet-next` binaries, a fake rex and a fake Claude transcript. Everything lives in one
//! temp directory; the real fleet homes and Rex are never touched.

mod support;

use std::collections::BTreeSet;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{Store, Verdict};
use support::{Fleetd, TestEnv};

thread_local! {
    static DIAG: std::cell::RefCell<Option<Box<dyn Fn() -> String>>> = const { std::cell::RefCell::new(None) };
}

struct Rig {
    env: TestEnv,
    rex: PathBuf,
    repo: PathBuf,
    notify_log: PathBuf,
}

impl Rig {
    fn new() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let rex = t.join("rexdir");
        fs::create_dir_all(&rex).unwrap();
        // the fake rex is the "rex" the env points at
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
        // linked, not copied: a fresh copy is vetted by the OS on its first exec, which under
        // load outlasted the 15 s rex call limit ("rex whoami timed out")
        std::os::unix::fs::symlink(&fake, t.join("rex")).unwrap();
        // the bash fleet home exists with content the test must not see changed
        fs::create_dir_all(t.join("bash")).unwrap();
        fs::write(t.join("bash/marker"), "setup").unwrap();
        fs::create_dir_all(t.join("home")).unwrap();
        let repo = t.join("side");
        fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
        fs::write(
            repo.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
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
            let st = Std::new("git")
                .arg("-C")
                .arg(&repo)
                .args(&args)
                .env("HOME", t.join("home"))
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?}");
        }
        // The test must not depend on how loaded or full the host is: the default capacity
        // gates (25 GB free disk, load ratio) would queue the run forever on a busy machine.
        fs::create_dir_all(t.join("config")).unwrap();
        fs::write(
            t.join("config/config.toml"),
            "[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 1\nlight_min_free_gb = 0.1\n",
        )
        .unwrap();
        let notify_log = t.join("notify.log");
        Rig {
            env,
            rex,
            repo,
            notify_log,
        }
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        vec![
            // no gh, no real tools beyond git and the shell: PR checks find nothing to watch
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_OSASCRIPT".into(), "/usr/bin/true".into()),
            (
                "FLEET_TEST_NOTIFY_LOG".into(),
                self.notify_log.display().to_string(),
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
                let mut err = String::new();
                if let Some(mut e) = child.stderr.take() {
                    let _ = std::io::Read::read_to_string(&mut e, &mut err);
                }
                panic!("fleetd did not start: {err}");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        Fleetd { child, socket }
    }

    /// `fleet-next` in `cwd` with the test environment plus `extra` variables.
    fn cli(&self, cwd: &Path, extra: &[(String, String)], args: &[&str]) -> std::process::Output {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet-next"));
        c.env_clear().args(args).current_dir(cwd);
        for (k, v) in self.env.env_vars().into_iter().chain(self.extra_env()) {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdin(Stdio::null());
        c.output().expect("run fleet-next")
    }

    fn ok(&self, args: &[&str]) -> String {
        let o = self.cli(&self.repo, &[], args);
        assert!(
            o.status.success(),
            "fleet-next {args:?} failed: {}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    fn calls(&self) -> Vec<String> {
        fs::read_to_string(self.rex.join("calls.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn window_news(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter(|l| l.contains("window new"))
            .collect()
    }

    fn spool(&self) -> PathBuf {
        self.env.temp.path().join("state/spool.jsonl")
    }

    fn spool_lines(&self) -> usize {
        fs::read_to_string(self.spool())
            .map(|t| t.lines().filter(|l| !l.trim().is_empty()).count())
            .unwrap_or(0)
    }
}

/// Worker environment recorded in a `window new` call.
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

fn get<'a>(env: &'a [(String, String)], k: &str) -> &'a str {
    env.iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
        .unwrap_or_else(|| panic!("{k} missing in worker env {env:?}"))
}

fn wait_for(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !f() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}\n{}",
            DIAG.with(|d| d.borrow().as_ref().map(|f| f()).unwrap_or_default())
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn listing(dir: &Path) -> BTreeSet<(String, u64)> {
    fn walk(d: &Path, out: &mut BTreeSet<(String, u64)>) {
        let Ok(rd) = fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let p = e.path();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                out.insert((format!("{}/", p.display()), 0));
                walk(&p, out);
            } else {
                out.insert((p.display().to_string(), m.len()));
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(dir, &mut out);
    out
}

/// `state_changed` events of the work run that moved it into review, read from the store.
fn to_review_events(rig: &Rig, run_id: i64) -> usize {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = TursoStore::open_read_only(&rig.env.temp.path().join("state/fleet.db"))
            .await
            .unwrap();
        store
            .events_after(0, fleet_orchestrator::store::EventFilter::default(), 10_000)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| {
                e.kind == "state_changed"
                    && e.run_id == Some(run_id)
                    && e.payload.as_ref().is_some_and(|p| p["to"] == "review")
            })
            .count()
    })
}

fn events_text(rig: &Rig) -> String {
    rig.ok(&["events", "--project", "side", "--all", "--last", "500"])
}

#[test]
fn m1_ticket_end_to_end() {
    let rig = std::rc::Rc::new(Rig::new());
    {
        let r = rig.clone();
        DIAG.with(|d| {
            *d.borrow_mut() = Some(Box::new(move || {
                let o = r.cli(&r.repo, &[], &["ls", "--all"]);
                let tail = |p: PathBuf| {
                    let t = fs::read_to_string(p).unwrap_or_default();
                    let v: Vec<&str> = t.lines().collect();
                    v[v.len().saturating_sub(40)..].join("\n")
                };
                let cap = r.cli(&r.repo, &[], &["capacity"]);
                format!(
                    "capacity: {}\nls: {}{}\ncalls: {:#?}\nfleetd.log:\n{}\nevents:\n{}",
                    String::from_utf8_lossy(&cap.stdout),
                    String::from_utf8_lossy(&o.stdout),
                    String::from_utf8_lossy(&o.stderr),
                    r.calls(),
                    tail(r.env.temp.path().join("state/fleetd.log")),
                    events_text(&r)
                )
            }))
        });
    }
    let rig = &*rig;
    let bash_before = listing(&rig.env.temp.path().join("bash"));

    // 1. adopt
    let mut d = rig.start();
    let out = rig.ok(&["adopt"]);
    assert!(out.contains("side"), "adopt output: {out}");

    // 2. spawn
    let out = rig.ok(&["spawn", "T-1"]);
    let _ = out;
    wait_for("running", 20, || {
        let o = rig.cli(&rig.repo, &[], &["state", "T-1"]);
        String::from_utf8_lossy(&o.stdout).trim() == "running"
    });
    assert_eq!(rig.window_news().len(), 1, "calls: {:?}", rig.calls());
    let run_dir = PathBuf::from(rig.ok(&["dir", "T-1"]));
    let settings = fs::read_to_string(run_dir.join("settings.json")).unwrap();
    assert!(settings.contains("PreToolUse"), "{settings}");
    let guard = {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet-next"));
        c.env_clear()
            .args(["hook", "guard", "--run"])
            .arg(&run_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (k, v) in rig.env.env_vars() {
            c.env(k, v);
        }
        let mut ch = c.spawn().unwrap();
        ch.stdin
            .take()
            .unwrap()
            .write_all(br#"{"tool_name":"Bash","tool_input":{"command":"op item list"}}"#)
            .unwrap();
        ch.wait().unwrap()
    };
    assert_eq!(guard.code(), Some(2), "guard must block op item list");

    // 3. restart reattaches
    let before: serde_json::Value = serde_json::from_str(&rig.ok(&["get", "T-1"])).unwrap();
    d.kill9();
    let mut d = rig.start();
    wait_for("running after restart", 20, || {
        let o = rig.cli(&rig.repo, &[], &["state", "T-1"]);
        String::from_utf8_lossy(&o.stdout).trim() == "running"
    });
    // let startup reconcile finish before judging it
    std::thread::sleep(Duration::from_millis(800));
    let after: serde_json::Value = serde_json::from_str(&rig.ok(&["get", "T-1"])).unwrap();
    assert_eq!(rig.ok(&["state", "T-1"]), "running");
    assert_eq!(before["block_id"], after["block_id"], "same block");
    assert_eq!(
        rig.window_news().len(),
        1,
        "no second tab: {:?}",
        rig.calls()
    );

    // 4. spool while fleetd is down
    let run_id = before["id"].as_i64().unwrap();
    assert_eq!(to_review_events(rig, run_id), 0);
    d.stop();
    let work_env = env_of(&rig.window_news()[0]);
    let worker: Vec<(String, String)> = ["FLEET_RUN", "FLEET_LAUNCH", "FLEET_BIN"]
        .iter()
        .map(|k| ((*k).to_owned(), get(&work_env, k).to_owned()))
        .collect();
    let o = rig.cli(&rig.repo, &worker, &["set", "working", "spool test"]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(rig.spool_lines(), 1);
    // a real transition spooled too: only an applied op can move the run to review
    fs::write(
        run_dir.join("report.md"),
        "# Result\nDone.\n\n## Acceptance checks\n- `cargo nextest run` -> ok\n",
    )
    .unwrap();
    let o = rig.cli(&rig.repo, &worker, &["set", "review"]);
    assert!(
        o.status.success(),
        "set review: {}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(rig.spool_lines(), 2);
    let mut d = rig.start();
    wait_for("spool drained", 20, || rig.spool_lines() == 0);
    wait_for("review state", 20, || rig.ok(&["state", "T-1"]) == "review");
    assert_eq!(
        to_review_events(rig, run_id),
        1,
        "exactly one running -> review applied"
    );
    d.stop();
    let mut d = rig.start();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(to_review_events(rig, run_id), 1, "replay is idempotent");
    wait_for("reviewer window", 30, || rig.window_news().len() == 2);
    let rcall = rig.window_news()[1].clone();
    assert!(rcall.contains("--agent reviewer"), "{rcall}");
    let renv = env_of(&rcall);
    assert_eq!(get(&renv, "FLEET_EXEC"), "light");

    // 6. reviewer verdict reaches the manager stream
    let rdir = PathBuf::from(get(&renv, "FLEET_RUN"));
    // `window new` is logged before fleetd records the reviewer `running` (a label call and
    // the SpawnOk write follow it); a worker `set done` in that gap is refused as
    // "Spawning -> Closing by Worker". meta.json gets its block only after SpawnOk.
    wait_for("reviewer running", 30, || {
        fs::read_to_string(rdir.join("meta.json"))
            .ok()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
            .is_some_and(|m| m["block_id"].is_string())
    });
    fs::write(
        rdir.join("report.md"),
        "# Review\nLooks right.\n\n- `git diff` -> read\n",
    )
    .unwrap();
    let rworker: Vec<(String, String)> = ["FLEET_RUN", "FLEET_LAUNCH", "FLEET_BIN"]
        .iter()
        .map(|k| ((*k).to_owned(), get(&renv, k).to_owned()))
        .collect();
    let o = rig.cli(
        &rig.repo,
        &rworker,
        &["set", "done", "--verdict", "pass", "looks right"],
    );
    assert!(
        o.status.success(),
        "set done: {}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    let mut follow = Std::new(env!("CARGO_BIN_EXE_fleet-next"));
    follow
        .env_clear()
        .args(["events", "--project", "side", "--follow"])
        .current_dir(&rig.repo)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (k, v) in rig.env.env_vars().into_iter().chain(rig.extra_env()) {
        follow.env(k, v);
    }
    let mut child = follow.spawn().unwrap();
    let (tx, rx) = mpsc::channel();
    let so = child.stdout.take().unwrap();
    std::thread::spawn(move || {
        for l in BufReader::new(so).lines().map_while(Result::ok) {
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut found = false;
    while Instant::now() < deadline {
        if let Ok(l) = rx.recv_timeout(Duration::from_millis(200)) {
            seen.push(l.clone());
            if l.starts_with("REVIEW_DONE T-1 pass") {
                found = true;
                break;
            }
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(found, "no REVIEW_DONE line; saw {seen:?}");

    // 7. transcript, close, outcome
    let launch = get(&work_env, "FLEET_LAUNCH").to_owned();
    let proj = rig.env.temp.path().join("claude/projects/x");
    fs::create_dir_all(&proj).unwrap();
    fs::write(
        proj.join(format!("{launch}.jsonl")),
        concat!(
            r#"{"message":{"id":"m1","usage":{"input_tokens":100,"output_tokens":50,"cache_read_input_tokens":1000,"cache_creation_input_tokens":10}}}"#,
            "\n",
            r#"{"message":{"id":"m2","usage":{"input_tokens":10,"output_tokens":5,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}}"#,
            "\n"
        ),
    )
    .unwrap();
    rig.ok(&["close", "T-1", "--verdict", "pass"]);
    assert_eq!(rig.ok(&["state", "T-1"]), "closed");
    let work_block = before["block_id"].as_str().unwrap().to_owned();
    assert!(
        !rig.rex.join("alive").join(&work_block).exists(),
        "work window must be closed"
    );
    d.stop();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let _ = SystemClock;
        let store = TursoStore::open_read_only(&rig.env.temp.path().join("state/fleet.db"))
            .await
            .unwrap();
        let outs = store.list_outcomes(run_id).await.unwrap();
        let o = outs
            .iter()
            .find(|o| o.launch_id == launch)
            .unwrap_or_else(|| panic!("no outcome for launch {launch}: {outs:?}"));
        assert_eq!(o.verdict, Some(Verdict::Pass));
        let t = o.tokens.expect("tokens");
        assert_eq!(
            (t.input, t.output, t.cache_read, t.cache_write),
            (110, 55, 1000, 10)
        );
    });

    // 8. the bash fleet home is untouched
    assert_eq!(
        listing(&rig.env.temp.path().join("bash")),
        bash_before,
        "bash home changed"
    );
}
