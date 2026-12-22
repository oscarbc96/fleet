//! M5b acceptance: personas, Claude accounts under a rate limit, `fleet switch` (handoff and
//! resume), an opencode account and the plugin version check. The real `fleetd` and `fleet`
//! binaries run against fake Rex, fake opencode and fake transcripts. Nothing outside the temp
//! directory is read or written, and no request leaves the machine.

mod opencode_db;
mod support;

use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::{Fleetd, TestEnv};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

struct Rig {
    env: TestEnv,
    rt: tokio::runtime::Runtime,
    t: PathBuf,
    demo: PathBuf,
    proxy: MockServer,
    tz: String,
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

fn get<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
}

fn git(dir: &Path, home: &Path, args: &[&str]) {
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
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        out.push(p.clone());
        if e.file_type().is_ok_and(|t| t.is_dir()) {
            walk(&p, out);
        }
    }
}

impl Rig {
    fn new() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().canonicalize().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // any request that honours the proxy variables or the GitHub API base lands here
        let proxy = rt.block_on(async {
            let p = MockServer::start().await;
            Mock::given(any())
                .respond_with(ResponseTemplate::new(502))
                .mount(&p)
                .await;
            p
        });
        for d in [
            "home", "rexdir", "rexcfg", "bash", "trap", "config", "claude",
        ] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            t.join("rex"),
        )
        .unwrap();
        fs::set_permissions(t.join("rex"), fs::Permissions::from_mode(0o755)).unwrap();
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
        fs::create_dir_all(demo.join(".fleet/tickets")).unwrap();
        for id in ["T-1", "T-2", "T-3", "T-4"] {
            fs::write(
                demo.join(format!(".fleet/tickets/{id}.md")),
                format!("---\nid: {id}\ntitle: Ticket {id}\nstate: ready\n---\n\nDo {id}.\n"),
            )
            .unwrap();
        }
        for args in [
            &["init", "-q", "-b", "main"][..],
            &["add", "-A"][..],
            &["commit", "-q", "-m", "init"][..],
        ] {
            git(&demo, &t.join("home"), args);
        }
        // a zone where it is about noon now, so `resets at 23:00` cannot pass during the test
        let utc_hour = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            / 3600
            % 24;
        let tz = format!("Etc/GMT{:+}", utc_hour as i64 - 12);
        let rig = Rig {
            env,
            rt,
            t,
            demo,
            proxy,
            tz,
        };
        rig.config("handoff");
        rig
    }

    /// The global config; `switch` is `[switch] claude`.
    fn config(&self, switch: &str) {
        let acc = |n: &str| self.t.join(format!("acc-{n}")).display().to_string();
        fs::write(
            self.t.join("config/config.toml"),
            format!(
                "rex_session = \"S-test\"\non_limit = \"wait\"\n\n[capacity]\nreserve_gb = 0.1\n\
                 per_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\n\
                 min_disk_gb = 0.01\nlight_min_free_gb = 0.1\nhard_max = 10\n\n\
                 [janitor]\nfree_gb_min = 0.01\n\n[timers]\ntick = \"200ms\"\n\n\
                 [opencode]\ndefault_model = \"fake/model-a\"\n\n\
                 [switch]\nclaude = \"{switch}\"\n\n\
                 [accounts.a]\nruntime = \"claude\"\nconfig_dir = \"{}\"\npriority = 1\n\n\
                 [accounts.b]\nruntime = \"claude\"\nconfig_dir = \"{}\"\npriority = 2\n\n\
                 [accounts.oc-a]\nruntime = \"opencode\"\nintegration = \"anthropic\"\n\
                 credential = \"work\"\n",
                acc("a"),
                acc("b"),
            ),
        )
        .unwrap();
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        let p = |s: &str| self.t.join(s).display().to_string();
        [
            ("PATH", format!("{}:/usr/bin:/bin", p("trap"))),
            ("TZ", self.tz.clone()),
            ("FLEET_REX_BIN", p("rex")),
            ("FAKE_REX_DIR", p("rexdir")),
            ("FLEET_REX_CONFIG_DIR", p("rexcfg")),
            ("FLEET_GITHUB_API", self.proxy.uri()),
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

    fn run(&self, extra: &[(String, String)], args: &[&str], stdin: &str) -> Output {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(&self.demo);
        for (k, v) in self.env.env_vars().into_iter().chain(self.extra_env()) {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = c.spawn().expect("run fleet");
        let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
        child.wait_with_output().expect("fleet output")
    }

    /// stdout and stderr, and the exit code.
    fn text(&self, args: &[&str]) -> (i32, String) {
        let o = self.run(&[], args, "");
        (
            o.status.code().unwrap_or(-1),
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
        )
    }

    fn ok(&self, args: &[&str]) -> String {
        let (code, out) = self.text(args);
        assert_eq!(code, 0, "fleet {args:?}: {out}\n{}", self.diag());
        out
    }

    fn row(&self, ticket: &str) -> Value {
        let o = self.run(&[], &["ls", "--all", "--json"], "");
        let rows: Value = serde_json::from_slice(&o.stdout).unwrap_or(Value::Null);
        rows.as_array()
            .into_iter()
            .flatten()
            .find(|r| r["ticket"] == ticket)
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn running(&self, ticket: &str) {
        self.wait_for(&format!("{ticket} running"), || {
            self.row(ticket)["state"] == "running"
        });
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.t.join("rexdir/calls.log")).unwrap_or_default()
    }

    /// The `window new` calls for `ticket`, oldest first.
    fn tabs(&self, ticket: &str) -> Vec<String> {
        self.calls()
            .lines()
            .filter(|l| l.contains("window new"))
            .filter(|l| get(&env_of(l), "FLEET_TICKET") == Some(ticket))
            .map(str::to_owned)
            .collect()
    }

    /// Env of the newest tab of `ticket`.
    fn tab_env(&self, ticket: &str) -> Vec<(String, String)> {
        let tab = self.tabs(ticket).pop();
        env_of(&tab.unwrap_or_else(|| panic!("no tab for {ticket}\n{}", self.diag())))
    }

    fn config_dir(&self, ticket: &str) -> Option<String> {
        get(&self.tab_env(ticket), "CLAUDE_CONFIG_DIR").map(str::to_owned)
    }

    fn acc(&self, name: &str) -> String {
        self.t.join(format!("acc-{name}")).display().to_string()
    }

    fn transcript(&self, account: &str, session: &str, input: u64, output: u64) {
        let dir = self.t.join(format!("acc-{account}/projects/-demo"));
        fs::create_dir_all(&dir).unwrap();
        let line = json!({"message": {"id": "m1",
            "usage": {"input_tokens": input, "output_tokens": output}}});
        fs::write(dir.join(format!("{session}.jsonl")), format!("{line}\n")).unwrap();
    }

    fn diag(&self) -> String {
        let tail = |p: &str| {
            let t = fs::read_to_string(self.t.join(p)).unwrap_or_default();
            let v: Vec<&str> = t.lines().collect();
            v[v.len().saturating_sub(40)..].join("\n")
        };
        format!(
            "fleetd.log:\n{}\nrex calls:\n{}",
            tail("state/fleetd.log"),
            tail("rexdir/calls.log"),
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

    /// The seed db fleetd copies into each opencode run, so no opencode builds one.
    fn seed_opencode(&self) {
        let kit = self.env.paths().with_oc_kit("");
        let p = fleet_orchestrator::opencode::seed_db_path(&kit);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        self.rt.block_on(async {
            let db = opencode_db::create(&p).await;
            opencode_db::exec(
                &db,
                "INSERT INTO account VALUES ('a1','me@example.test','https://x.test','tok','ref',1,1,1)",
            )
            .await;
            db.finish().await;
        });
    }
}

/// The session id of a recorded Claude launch.
fn session_of(call: &str) -> String {
    let toks: Vec<&str> = call.split_whitespace().collect();
    let i = toks.iter().position(|t| *t == "--session-id").unwrap();
    toks[i + 1].to_owned()
}

#[test]
fn m5b_end_to_end() {
    let rig = Rig::new();
    let _d = rig.fleetd();

    // 1. both runtimes get the persona; a hand edit is reported and not overwritten
    let out = rig.ok(&["setup", "personas"]);
    let claude_coder = rig.t.join("claude/agents/coder.md");
    assert!(claude_coder.is_file(), "{out}");
    assert!(
        rig.t.join("opencode-config/agent/coder.md").is_file(),
        "{out}"
    );
    let (_, doctor) = rig.text(&["doctor"]);
    assert!(
        doctor
            .lines()
            .any(|l| l.contains("personas") && l.contains("all current")),
        "{doctor}"
    );
    let mut edited = fs::read_to_string(&claude_coder).unwrap();
    edited.push_str("by hand\n");
    fs::write(&claude_coder, &edited).unwrap();
    let (_, doctor) = rig.text(&["doctor"]);
    assert!(doctor.contains("hand edited"), "{doctor}");
    let (code, out) = rig.text(&["setup", "personas"]);
    assert_eq!(code, 1, "{out}");
    assert_eq!(fs::read_to_string(&claude_coder).unwrap(), edited);

    // 2. T-1 runs on `a`; its rate limit marks the account
    rig.ok(&["spawn", "T-1"]);
    rig.running("T-1");
    assert_eq!(rig.config_dir("T-1"), Some(rig.acc("a")));
    let run_dir = rig.ok(&["dir", "T-1"]).trim().to_owned();
    let o = rig.run(
        &rig.tab_env("T-1"),
        &["hook", "status", "--run", &run_dir],
        r#"{"hook_event_name":"StopFailure","error":"rate_limit","error_details":"limit hit, resets at 23:00"}"#,
    );
    assert!(o.status.success(), "{o:?}");
    rig.wait_for("a limited", || {
        rig.ok(&["account", "ls"])
            .lines()
            .any(|l| l.starts_with("a ") && l.contains("limited until 23:00"))
    });

    // 3. the next spawn lands on `b`
    rig.ok(&["spawn", "T-2"]);
    rig.running("T-2");
    assert_eq!(rig.config_dir("T-2"), Some(rig.acc("b")));

    // 4. the tokens of each launch are booked to its account
    rig.transcript("a", &session_of(&rig.tabs("T-1")[0]), 100, 11);
    rig.transcript("b", &session_of(&rig.tabs("T-2")[0]), 200, 22);
    rig.ok(&["close", "T-1", "--verdict", "pass"]);
    rig.ok(&["close", "T-2", "--verdict", "pass"]);
    let stats: Value =
        serde_json::from_str(&rig.ok(&["stats", "--by", "account", "--json"])).unwrap();
    let got: Vec<(&str, u64)> = stats
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            (
                g["account"].as_str().unwrap(),
                g["tokens"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, [("a", 111), ("b", 222)], "{stats}");

    // 5. `a` limited and `b` paused: the run waits; clearing `a` starts it there
    rig.ok(&["account", "pause", "b"]);
    rig.ok(&["spawn", "T-3"]);
    rig.wait_for("T-3 waiting", || {
        rig.ok(&["ls"])
            .contains("waiting: all claude accounts limited until 23:00")
    });
    assert!(rig.tabs("T-3").is_empty());
    rig.ok(&["account", "resume", "a"]);
    rig.running("T-3");
    assert_eq!(rig.config_dir("T-3"), Some(rig.acc("a")));

    // 6. a paused account is refused; then the handoff switch, then the resume switch
    let (code, out) = rig.text(&["switch", "T-3", "b"]);
    assert_ne!(code, 0, "{out}");
    assert!(out.contains("account b is paused"), "{out}");
    assert_eq!(rig.tabs("T-3").len(), 1);
    rig.ok(&["account", "resume", "b"]);
    let out = rig.ok(&["switch", "T-3", "b", "--now"]);
    assert!(out.contains("(handoff)"), "{out}");
    rig.wait_for("T-3 on b", || rig.tabs("T-3").len() == 2);
    assert_eq!(rig.config_dir("T-3"), Some(rig.acc("b")));
    let t3 = PathBuf::from(rig.ok(&["dir", "T-3"]).trim().to_owned());
    let note = fs::read_to_string(t3.join("inbox.delivered.md")).unwrap();
    assert!(note.contains("from account a to account b"), "{note}");
    assert!(!rig.tabs("T-3")[1].contains("--resume"));

    let second = session_of(&rig.tabs("T-3")[1]);
    rig.transcript("b", &second, 1, 1);
    rig.config("resume");
    let out = rig.ok(&["switch", "T-3", "a", "--now"]);
    assert!(out.contains("(resume)"), "{out}");
    rig.wait_for("T-3 back on a", || rig.tabs("T-3").len() == 3);
    assert_eq!(rig.config_dir("T-3"), Some(rig.acc("a")));
    let third = rig.tabs("T-3")[2].clone();
    let want = format!("--resume {second} --fork-session --session-id ");
    assert!(third.contains(&want), "missing {want:?} in {third}");
    assert_ne!(session_of(&third), second);

    // 7. an opencode launch switches its account's credential in the run's own data dir
    rig.seed_opencode();
    rig.ok(&["spawn", "T-4", "--runtime", "opencode"]);
    rig.running("T-4");
    let mut files = Vec::new();
    walk(&rig.t, &mut files);
    let oc_log: String = files
        .iter()
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n == "host.log" || n == "host-calls.log")
        })
        .filter_map(|p| fs::read_to_string(p).ok())
        .collect();
    assert!(
        oc_log.contains("opencode auth switch --standalone anthropic work "),
        "{oc_log}\n{}",
        rig.diag()
    );

    // 8. a stale plugin is a warning; nothing left the machine or the temp directory
    fs::create_dir_all(rig.t.join("claude/plugins")).unwrap();
    fs::write(
        rig.t.join("claude/plugins/installed_plugins.json"),
        json!({"plugins": {"fleet@fleet": [{"scope": "user", "version": "0.0.1"}]}}).to_string(),
    )
    .unwrap();
    let (_, doctor) = rig.text(&["doctor"]);
    assert!(
        doctor.lines().any(|l| l.contains("claude-plugin")
            && l.contains("fleet@fleet 0.0.1")
            && l.contains("fleet is 0.5.1")),
        "{doctor}"
    );
    let proxied = rig
        .rt
        .block_on(rig.proxy.received_requests())
        .unwrap_or_default();
    assert!(proxied.is_empty(), "{proxied:?}");
    let mut home = Vec::new();
    walk(&rig.t.join("home"), &mut home);
    for p in home {
        if let Ok(real) = p.canonicalize() {
            assert!(real.starts_with(&rig.t), "{} leaves the env", p.display());
        }
    }
    // doctor may ask the fake `gh`; no `op` found on PATH ever ran
    let trapped = fs::read_to_string(rig.t.join("trapped.log")).unwrap_or_default();
    assert!(!trapped.lines().any(|l| l.starts_with("op ")), "{trapped}");
}
