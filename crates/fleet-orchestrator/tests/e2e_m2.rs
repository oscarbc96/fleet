//! M2 acceptance: remote execution, liveness, failover, host outage and the janitor through the
//! real `fleetd` and `fleet` binaries. The fake rex stands in for Rex and the host `vm`
//! (`vm.example.com`); the host tools are the checked-in host fakes. Nothing outside the one temp
//! directory is read or written.

mod support;

use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Stdio};
use std::time::{Duration, Instant};

use support::{Fleetd, TestEnv};

const REX_HOST: &str = "vm.example.com";

struct Rig {
    env: TestEnv,
    rex: PathBuf,
    side: PathBuf,
    demo: PathBuf,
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

fn make_repo(
    root: &Path,
    home: &Path,
    name: &str,
    tickets: &[&str],
    project_toml: &str,
) -> PathBuf {
    let repo = root.join(name);
    fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
    for t in tickets {
        fs::write(
            repo.join(format!(".fleet/tickets/{t}.md")),
            format!("---\nid: {t}\ntitle: Do {t}\nstate: ready\n---\n\nDo it.\n"),
        )
        .unwrap();
    }
    fs::write(repo.join(".fleet.toml"), project_toml).unwrap();
    git(&repo, home, &["init", "-q", "-b", "main"]);
    git(&repo, home, &["add", "-A"]);
    git(&repo, home, &["commit", "-q", "-m", "init"]);
    repo
}

impl Rig {
    fn new() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let rex = t.join("rexdir");
        fs::create_dir_all(&rex).unwrap();
        // the fake rex is the "rex" the env points at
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
        fs::create_dir_all(t.join("hostroot")).unwrap();
        fs::create_dir_all(t.join("hosttmp")).unwrap();
        let home = t.join("home");
        let side = make_repo(&t, &home, "side", &["T-1", "T-2"], "exec = \"remote:vm\"\n");
        // an origin that never sees the janitor's branch: "abandoned and never pushed"
        let origin = t.join("origin.git");
        let st = Std::new("git")
            .args(["clone", "-q", "--bare"])
            .arg(&side)
            .arg(&origin)
            .env("HOME", &home)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap();
        assert!(st.success());
        git(
            &side,
            &home,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        let demo = make_repo(
            &t,
            &home,
            "demo",
            &["T-9"],
            "[requires]\nnot_hosts = [\"vm\"]\n",
        );
        fs::create_dir_all(t.join("config")).unwrap();
        fs::write(
            t.join("config/config.toml"),
            format!(
                "[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\n\
                 max_load_ratio = 1000.0\nmin_disk_gb = 0.01\nlight_min_free_gb = 0.1\n\n\
                 [janitor]\nfree_gb_min = 0.01\n\n[timers]\ntick = \"200ms\"\n\n[liveness]\nstale_after = \"2s\"\nnudge_ignore = \"100ms\"\n\n\
                 [failover_chain]\ncoder = [\"claude:sonnet\", \"claude:opus\"]\n\n\
                 [[hosts]]\nname = \"vm\"\nrex = \"{REX_HOST}\"\nroot = \"{}\"\ntmp = \"{}\"\n",
                t.join("hostroot").display(),
                t.join("hosttmp").display()
            ),
        )
        .unwrap();
        Rig {
            env,
            rex,
            side,
            demo,
        }
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        vec![
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_TEST_HOST_SAMPLE_MS".into(), "300".into()),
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

    fn cli(&self, cwd: &Path, extra: &[(String, String)], args: &[&str]) -> std::process::Output {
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

    fn ok(&self, args: &[&str]) -> String {
        let o = self.cli(&self.side, &[], args);
        assert!(
            o.status.success(),
            "fleet {args:?} failed: {}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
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

    fn host_log(&self) -> Vec<String> {
        read_lines(&self.env.temp.path().join("host-calls.log"))
    }

    fn state(&self, ticket: &str) -> String {
        let o = self.cli(&self.side, &[], &["state", ticket]);
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    fn ls(&self) -> String {
        let o = self.cli(&self.side, &[], &["ls", "--all"]);
        String::from_utf8_lossy(&o.stdout).into_owned()
    }

    fn events(&self) -> String {
        self.ok(&["events", "--project", "side", "--all", "--last", "500"])
    }

    fn diag(&self) -> String {
        let tail = |p: PathBuf| {
            let t = fs::read_to_string(p).unwrap_or_default();
            let v: Vec<&str> = t.lines().collect();
            v[v.len().saturating_sub(40)..].join("\n")
        };
        format!(
            "ls:\n{}\ncapacity:\n{}\ncalls: {:#?}\nfleetd.log:\n{}\nevents:\n{}",
            self.ls(),
            String::from_utf8_lossy(&self.cli(&self.side, &[], &["capacity"]).stdout),
            self.calls(),
            tail(self.env.temp.path().join("state/fleetd.log")),
            self.events()
        )
    }

    fn wait_for(&self, what: &str, secs: u64, mut f: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(secs);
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

fn get<'a>(env: &'a [(String, String)], k: &str) -> &'a str {
    env.iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
        .unwrap_or_else(|| panic!("{k} missing in worker env {env:?}"))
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

/// Pipes `stdin` into `fleet args` run as the worker `env`; returns the exit code.
fn as_worker(rig: &Rig, env: &[(String, String)], args: &[&str], stdin: &str) -> (i32, String) {
    let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
    c.env_clear()
        .args(args)
        .current_dir(&rig.side)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in rig.env.env_vars().into_iter().chain(rig.extra_env()) {
        c.env(k, v);
    }
    for (k, v) in env {
        c.env(k, v);
    }
    let mut ch = c.spawn().unwrap();
    ch.stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let o = ch.wait_with_output().unwrap();
    (
        o.status.code().unwrap_or(-1),
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        ),
    )
}

fn age_all(p: &Path, by: Duration) {
    let t = std::time::SystemTime::now() - by;
    fn go(p: &Path, t: std::time::SystemTime) {
        let m = fs::symlink_metadata(p).unwrap();
        if m.is_dir() {
            for e in fs::read_dir(p).unwrap() {
                go(&e.unwrap().path(), t);
            }
            fs::File::open(p).unwrap().set_modified(t).unwrap();
        } else if m.is_file() {
            fs::File::open(p).unwrap().set_modified(t).unwrap();
        }
    }
    go(p, t);
}

#[test]
fn m2_end_to_end() {
    let rig = Rig::new();
    let t = rig.env.temp.path().to_path_buf();
    let bash_before = listing(&t.join("bash"));
    let home_before = listing(&t.join("home"));
    let _d = rig.start();
    for repo in [&rig.side, &rig.demo] {
        let o = rig.cli(repo, &[], &["adopt"]);
        assert!(o.status.success(), "adopt {repo:?}");
    }

    // 1. a project that excludes the host refuses a remote spawn; nothing is queued
    let o = rig.cli(&rig.demo, &[], &["spawn", "T-9", "--exec", "remote:vm"]);
    assert!(!o.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(text.contains("may not run on host vm"), "{text}");
    let o = rig.cli(&rig.demo, &[], &["ls", "--all"]);
    assert!(
        !String::from_utf8_lossy(&o.stdout).contains("T-9"),
        "nothing queued"
    );
    assert!(rig.window_news().is_empty());

    // 2. T-1 runs on the host `vm`, in a worktree so the janitor has one to take later
    rig.ok(&["spawn", "T-1", "--worktree", "t1", "--base", "main"]);
    rig.wait_for("T-1 running", 30, || rig.state("T-1") == "running");
    let news = rig.window_news();
    assert_eq!(news.len(), 1, "{news:?}");
    let work_env = env_of(&news[0]);
    assert_eq!(get(&work_env, "FLEET_HOST"), "vm");
    let run_dir = PathBuf::from(rig.ok(&["dir", "T-1"]));
    let settings = fs::read_to_string(run_dir.join("settings.json")).unwrap();
    assert!(settings.contains("PostToolUse"), "{settings}");
    assert!(settings.contains("StopFailure"), "{settings}");
    let run_arg = run_dir.to_str().unwrap().to_owned();

    // 3. the guard sends local builds to the host and lets `vm run` through
    let guard = |cmd: &str| {
        let payload = serde_json::json!({"tool_name": "Bash", "tool_input": {"command": cmd}});
        as_worker(
            &rig,
            &work_env,
            &["hook", "guard", "--run", &run_arg],
            &payload.to_string(),
        )
    };
    let (code, out) = guard("cargo test");
    assert_eq!(code, 2, "{out}");
    assert!(out.contains("vm run"), "vm hint missing: {out}");
    let (code, out) = guard("\"$FLEET_BIN\" vm run -- cargo test");
    assert_eq!(code, 0, "{out}");

    // 4. a command on the host keeps its output and exit code
    let (code, out) = as_worker(
        &rig,
        &work_env,
        &[
            "vm",
            "run",
            "-C",
            t.join("hosttmp").to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "echo hi; exit 3",
        ],
        "",
    );
    assert_eq!(code, 3, "{out}");
    assert!(out.contains("hi"), "{out}");
    assert!(
        rig.calls()
            .iter()
            .any(|l| l.starts_with(&format!("-S {REX_HOST} "))),
        "{:?}",
        rig.calls()
    );

    // the tool call ends: the PostToolUse beat clears the `vm run` tool marker
    let (code, _) = as_worker(&rig, &work_env, &["hook", "beat", "--run", &run_arg], "{}");
    assert_eq!(code, 0);

    // 5. no activity: one stalled alert; a beat clears it
    rig.wait_for("stalled", 20, || rig.ls().contains("stalled"));
    let stalled_lines = |rig: &Rig| {
        rig.host_log()
            .iter()
            .filter(|l| l.starts_with("osascript") && l.contains("T-1 stalled"))
            .count()
    };
    rig.wait_for("stalled notification", 10, || stalled_lines(&rig) >= 1);
    assert_eq!(stalled_lines(&rig), 1);
    assert!(rig.events().contains("NEEDS_OWNER"), "{}", rig.events());
    rig.wait_for("stall cleared by a beat", 20, || {
        let (code, _) = as_worker(&rig, &work_env, &["hook", "beat", "--run", &run_arg], "{}");
        assert_eq!(code, 0);
        !rig.ls().contains("stalled")
    });
    assert_eq!(stalled_lines(&rig), 1, "no second notification");

    // 6. a billing error fails over to the next chain entry
    let payload = r#"{"hook_event_name":"StopFailure","error":"billing_error","error_details":"out of credit"}"#;
    let (code, out) = as_worker(
        &rig,
        &work_env,
        &["hook", "status", "--run", &run_arg],
        payload,
    );
    assert_eq!(code, 0, "{out}");
    rig.wait_for("launch 2", 30, || rig.window_news().len() == 2);
    let second = rig.window_news()[1].clone();
    assert!(second.contains("--model opus"), "{second}\n{}", rig.diag());
    let failovers = rig
        .events()
        .lines()
        .filter(|l| l.contains("FAILOVER"))
        .count();
    assert_eq!(failovers, 1, "{}", rig.events());
    rig.wait_for("T-1 running again", 20, || rig.state("T-1") == "running");

    // 7. a host that is down keeps a run queued; it starts once the host is back
    let down = rig.rex.join("hosts").join(REX_HOST).join("down");
    fs::create_dir_all(down.parent().unwrap()).unwrap();
    fs::write(&down, "").unwrap();
    rig.wait_for("host seen down", 20, || {
        let o = rig.cli(&rig.side, &[], &["capacity"]);
        String::from_utf8_lossy(&o.stdout).contains("unreachable")
    });
    rig.ok(&["spawn", "T-2"]);
    rig.wait_for("T-2 waiting", 20, || {
        rig.ls().contains("waiting: host vm unreachable")
    });
    assert_eq!(rig.state("T-2"), "queued");
    let windows = rig.window_news().len();
    fs::remove_file(&down).unwrap();
    let back = Instant::now();
    rig.wait_for("T-2 running", 15, || rig.state("T-2") == "running");
    // two 300 ms host-sample rounds, plus queue tick, tab open and CLI start-up slack
    assert!(
        back.elapsed() < Duration::from_millis(2 * 300 + 2_500),
        "T-2 took {:?} to start after the host came back",
        back.elapsed()
    );
    assert_eq!(rig.window_news().len(), windows + 1);

    // 8. an abandoned, never-pushed worktree is cleaned up by the janitor
    let wt = PathBuf::from(rig.ok(&["worktree", "--print-path", rig.side.to_str().unwrap(), "t1"]));
    assert!(wt.is_dir(), "worktree {wt:?}");
    rig.ok(&["close", "T-1", "--verdict", "abandoned"]);
    assert_eq!(rig.state("T-1"), "closed");
    age_all(&wt, Duration::from_secs(5 * 86_400));
    let dry = rig.ok(&["janitor", "--dry-run", "--force"]);
    assert!(dry.contains("worktree") && dry.contains("t1"), "{dry}");
    assert!(wt.is_dir(), "dry run removed the worktree");
    let real = rig.ok(&["janitor", "--force"]);
    assert!(real.contains("worktree"), "{real}");
    assert!(!wt.exists(), "worktree still there: {real}");
    let branches = Std::new("git")
        .arg("-C")
        .arg(&rig.side)
        .args(["branch", "--list", "t1"])
        .env("HOME", t.join("home"))
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        !String::from_utf8_lossy(&branches.stdout).trim().is_empty(),
        "abandoned run's local branch deleted"
    );
    let janitor_events = rig
        .ok(&["events", "--all", "--last", "500"])
        .lines()
        .filter(|l| l.contains("JANITOR"))
        .count();
    assert_eq!(janitor_events, 1);

    // 9. nothing leaked: no write to the bash home or the test HOME, only the one host reached
    assert_eq!(listing(&t.join("bash")), bash_before, "bash home changed");
    assert_eq!(listing(&t.join("home")), home_before, "HOME changed");
    for l in rig.calls() {
        if let Some(rest) = l.strip_prefix("-S ") {
            assert!(rest.starts_with(REX_HOST), "unexpected host call: {l}");
        }
    }
}
