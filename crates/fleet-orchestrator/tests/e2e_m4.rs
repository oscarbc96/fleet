//! M4 acceptance through the real `fleetd` and `fleet` binaries: the bash import, an opencode
//! run driven by plugin events, quota failover, nudges, the battery gate, close and stats. Rex,
//! `op`, `pmset`, `ps` and the other host tools are the checked-in fakes; the opencode plugin
//! events are fed through `fleet hook opencode` exactly as the plugin would. Nothing outside
//! the one temp directory is read or written, and no request leaves the machine.

mod opencode_db;
mod support;

use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command as Std, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use support::{ChildGuard, Fleetd, TestEnv};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

const REPORT: &str = "# Result\nDone.\n\n## Acceptance checks\n- `cargo nextest run` -> ok\n";

/// The only files under the bash home that may change: what the live bash worker of `demo/T-1`
/// writes into its own run dir (its status and its report), and the inbox notes fleetd saves
/// into the run dirs of the adopted live runs `demo/T-1-review` and `side/DEMO-12` (item 5
/// makes every quiet run nudgeable). Which of the two inbox names a run ends with depends on
/// delivery timing, so both are allowed for both runs. Item 8 asserts that what changed is a
/// subset of this list and that everything else is identical.
const ALLOWED_CHANGES: [&str; 6] = [
    "runs/demo/T-1/status",
    "runs/demo/T-1/report.md",
    "runs/demo/T-1-review/inbox.md",
    "runs/demo/T-1-review/inbox.delivered.md",
    "runs/side/DEMO-12/inbox.md",
    "runs/side/DEMO-12/inbox.delivered.md",
];

fn copy_tree(from: &Path, to: &Path, subst: &[(String, String)]) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &dst, subst);
        } else {
            let bytes = fs::read(e.path()).unwrap();
            match String::from_utf8(bytes.clone()) {
                Ok(mut s) => {
                    for (k, v) in subst {
                        s = s.replace(k, v);
                    }
                    fs::write(&dst, s).unwrap();
                }
                Err(_) => fs::write(&dst, bytes).unwrap(),
            }
        }
    }
}

/// Path, bytes and mtime of every entry under `root`, minus `skip` (relative paths).
fn tree(root: &Path, skip: &[&str]) -> Vec<(String, Vec<u8>, u128)> {
    fn walk(dir: &Path, root: &Path, skip: &[&str], out: &mut Vec<(String, Vec<u8>, u128)>) {
        let mut ents: Vec<_> = fs::read_dir(dir).unwrap().map(|e| e.unwrap()).collect();
        ents.sort_by_key(|e| e.file_name());
        for e in ents {
            let p = e.path();
            let rel = p.strip_prefix(root).unwrap().display().to_string();
            if skip.contains(&rel.as_str()) {
                continue;
            }
            let meta = fs::symlink_metadata(&p).unwrap();
            let mtime = meta
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            if meta.is_dir() {
                // a directory's own mtime moves with its live worker's files (skipped above)
                out.push((format!("{rel}/"), Vec::new(), 0));
                walk(&p, root, skip, out);
            } else {
                out.push((rel, fs::read(&p).unwrap(), mtime));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, skip, &mut out);
    out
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

fn read_lines(p: &Path) -> Vec<String> {
    fs::read_to_string(p)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// The `K=V` word of `call` named `key` (an `--env K=V` pair or an `env -i K=V` word).
fn word(call: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    call.split_whitespace()
        .find_map(|w| w.strip_prefix(&prefix).map(str::to_owned))
}

fn global_config(hard_max: u32, liveness: &str) -> String {
    format!(
        "rex_session = \"S-test\"\n\
         # Only the runtime step: with the default order (account, model, runtime) a quota failure on\n\
         # opencode:fake/model-a would first move to the next model of the same runtime, and item 4\n\
         # wants the hop to claude.\n\
         failover = [\"runtime\"]\n\n[power]\ncache_ttl = \"1s\"\n\n[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\n\
         light_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 0.01\n\
         light_min_free_gb = 0.1\nhard_max = {hard_max}\n\n[janitor]\nfree_gb_min = 0.01\n\n\
         [timers]\ntick = \"200ms\"\n\n[opencode]\ndefault_model = \"fake/model-a\"\n\n\
         [failover_chain]\ncoder = [\"opencode:fake/model-a\", \"claude:fake/model-c\"]\n\n\
         {liveness}"
    )
}

struct Rig {
    env: TestEnv,
    rt: tokio::runtime::Runtime,
    rex: PathBuf,
    demo: PathBuf,
    bash: PathBuf,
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
        let proxy = rt.block_on(async {
            let p = MockServer::start().await;
            // any request that honours the proxy variables lands here; the test asserts none did
            Mock::given(any())
                .respond_with(ResponseTemplate::new(502))
                .mount(&p)
                .await;
            p
        });
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let home = t.join("home");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(t.join("rexcfg")).unwrap();

        // the demo repo: the bash `demo` project root, with the tickets the test spawns
        let demo = t.join("demo");
        fs::create_dir_all(demo.join("tickets")).unwrap();
        for id in ["T-3", "T-4", "T-5", "T-6"] {
            fs::write(
                demo.join(format!("tickets/{id}.md")),
                format!("---\nid: {id}\ntitle: Ticket {id}\nstate: ready\n---\n\nDo {id}.\n"),
            )
            .unwrap();
        }
        fs::write(demo.join("README.md"), "demo\n").unwrap();
        git(&demo, &home, &["init", "-q", "-b", "main"]);
        git(&demo, &home, &["add", "-A"]);
        git(&demo, &home, &["commit", "-q", "-m", "init"]);

        // the bash home: the checked-in fixture with its placeholders filled; the imported
        // tabs are the first three blocks of the fake Rex
        let side = t.join("side");
        let bash = t.join("bash");
        let subst: Vec<(String, String)> = [
            ("/nonexistent/demo", demo.display().to_string()),
            ("@REPO@", side.display().to_string()),
            ("@HOME@", bash.display().to_string()),
            ("\"block:demo-t1\"", "\"b1\"".into()),
            ("\"window:demo-t1\"", "\"w1\"".into()),
            ("\"block:demo-t1-review\"", "\"b2\"".into()),
            ("\"window:demo-t1-review\"", "\"w2\"".into()),
            ("\"block:side-demo12\"", "\"b3\"".into()),
            ("\"window:side-demo12\"", "\"w3\"".into()),
        ]
        .map(|(k, v)| (k.to_owned(), v))
        .to_vec();
        copy_tree(&fixtures.join("bash-home"), &bash, &subst);
        copy_tree(&fixtures.join("bash-repo"), &side, &subst);
        // keep the tracker of the imported `side` project local
        let fj = side.join(".fleet.json");
        let text = fs::read_to_string(&fj)
            .unwrap()
            .replace("\"github\"", "\"local\"");
        fs::write(&fj, text).unwrap();

        // the fake Rex: three live imported tabs, new windows count on from w11
        let rex = t.join("rexdir");
        for sub in ["labels", "alive", "resume", "status", "exit"] {
            fs::create_dir_all(rex.join(sub)).unwrap();
        }
        for (n, label) in [
            (1, "T-1 running"),
            (2, "T-1 review"),
            (3, "DEMO-12 running"),
        ] {
            fs::write(rex.join(format!("labels/w{n}")), label).unwrap();
            fs::write(rex.join(format!("alive/b{n}")), "").unwrap();
        }
        fs::write(rex.join("n"), "10").unwrap();
        fs::copy(fixtures.join("fake-rex"), t.join("rex")).unwrap();
        fs::set_permissions(t.join("rex"), fs::Permissions::from_mode(0o755)).unwrap();

        // a fake `pmset` whose answer the test changes, a fake process table, the opencode seed
        fs::write(t.join("pmset.out"), power(true, 100)).unwrap();
        fs::write(
            t.join("pmset"),
            format!("#!/bin/sh\ncat '{}'\n", t.join("pmset.out").display()),
        )
        .unwrap();
        fs::set_permissions(t.join("pmset"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(t.join("ps.out"), "1 0 0.0 10:00 claude\n").unwrap();
        rt.block_on(async {
            let p = t.join("state/opencode-kit/seed/opencode/opencode.db");
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            let db = opencode_db::create(&p).await;
            opencode_db::exec(
                &db,
                "INSERT INTO account VALUES ('a1','me@example.test','https://x.test','tok','ref',1,1,1)",
            )
            .await;
            db.finish().await;
        });

        fs::create_dir_all(t.join("config")).unwrap();
        fs::write(t.join("config/config.toml"), global_config(12, "")).unwrap();
        Rig {
            env,
            rt,
            rex,
            demo,
            bash,
            proxy,
        }
    }

    fn t(&self) -> PathBuf {
        self.env.temp.path().canonicalize().unwrap()
    }

    fn extra_env(&self) -> Vec<(String, String)> {
        let t = self.t();
        let p = |s: &str| t.join(s).display().to_string();
        vec![
            ("PATH".into(), "/usr/bin:/bin".into()),
            // the canonical temp dir: the fixture roots and the CLI's cwd must agree
            ("FLEET_STATE_DIR".into(), p("state")),
            ("FLEET_CONFIG_DIR".into(), p("config")),
            ("FLEET_BASH_HOME".into(), p("bash")),
            ("FLEET_REX_BIN".into(), p("rex")),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_REX_CONFIG_DIR".into(), p("rexcfg")),
            ("FLEET_PMSET_BIN".into(), p("pmset")),
            ("FLEET_FAKE_PS_FILE".into(), p("ps.out")),
            ("HTTP_PROXY".into(), self.proxy.uri()),
            ("HTTPS_PROXY".into(), self.proxy.uri()),
            ("ALL_PROXY".into(), self.proxy.uri()),
            ("NO_PROXY".into(), "127.0.0.1,localhost".into()),
        ]
    }

    fn fleetd(&self) -> Fleetd {
        let mut cmd = self.env.fleetd_command();
        for (k, v) in self.extra_env() {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn fleetd");
        let socket = self.t().join("state/fleetd.sock");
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

    fn command(&self, cwd: &Path, extra: &[(String, String)], args: &[&str]) -> Std {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(cwd);
        for (k, v) in self.env.env_vars().into_iter().chain(self.extra_env()) {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdin(Stdio::null());
        c
    }

    fn cli(&self, extra: &[(String, String)], args: &[&str]) -> Output {
        self.command(&self.demo, extra, args)
            .output()
            .expect("run fleet")
    }

    /// `fleet args` in the demo repo; stdout, trimmed. Fails the test on a non-zero exit.
    fn ok(&self, args: &[&str]) -> String {
        let o = self.cli(&[], args);
        assert!(
            o.status.success(),
            "fleet {args:?} failed: {}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_owned()
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.ok(args)).expect("json output")
    }

    /// Exit status and stdout plus stderr.
    fn run_as(&self, env: &[(String, String)], args: &[&str]) -> (bool, String) {
        let o = self.cli(env, args);
        (
            o.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
        )
    }

    /// One plugin event, as `fleet hook opencode` receives it from the plugin.
    fn oc_event(&self, wenv: &[(String, String)], run_dir: &str, ev: Value) {
        let mut c = self.command(&self.demo, wenv, &["hook", "opencode", "--run", run_dir]);
        c.stdin(Stdio::piped());
        let mut child = c.spawn().expect("spawn hook");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(ev.to_string().as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success());
    }

    fn calls(&self) -> Vec<String> {
        read_lines(&self.rex.join("calls.log"))
    }

    /// The `window new` calls of a ticket, oldest first.
    fn windows_of(&self, ticket: &str) -> Vec<String> {
        let want = format!("FLEET_TICKET={ticket}");
        self.calls()
            .into_iter()
            .filter(|l| l.contains("window new") && l.split_whitespace().any(|w| w == want))
            .collect()
    }

    /// The worker env (`FLEET_*`) of a window call.
    fn worker_env(call: &str) -> Vec<(String, String)> {
        ["FLEET_RUN", "FLEET_LAUNCH", "FLEET_TICKET"]
            .iter()
            .filter_map(|k| word(call, k).map(|v| ((*k).to_owned(), v)))
            .collect()
    }

    fn sent(&self) -> String {
        fs::read_to_string(self.rex.join("sent.log")).unwrap_or_default()
    }

    /// The first open work run of a ticket as `ls --json` shows it.
    fn run_of(&self, ticket: &str) -> Option<Value> {
        let rows = self.json(&["ls", "--all", "--json"]);
        rows.as_array()?
            .iter()
            .find(|r| r["ticket"] == ticket && r["kind"] == "work")
            .cloned()
    }

    fn state(&self, ticket: &str) -> String {
        self.run_of(ticket)
            .map(|r| r["state"].as_str().unwrap_or("").to_owned())
            .unwrap_or_default()
    }

    fn events(&self) -> String {
        self.ok(&["events", "--all", "--last", "1000"])
    }

    fn event_lines(&self, kind: &str, ticket: &str) -> Vec<String> {
        self.events()
            .lines()
            .filter(|l| {
                l.split_whitespace().any(|w| w == kind) && l.split_whitespace().any(|w| w == ticket)
            })
            .map(str::to_owned)
            .collect()
    }

    fn reviews(&self, ticket: &str) -> Vec<String> {
        self.ok(&["review", "ls", "--all"])
            .lines()
            .filter(|l| l.contains(ticket))
            .map(str::to_owned)
            .collect()
    }

    fn diag(&self) -> String {
        let tail = |p: PathBuf| {
            let t = fs::read_to_string(p).unwrap_or_default();
            let v: Vec<&str> = t.lines().collect();
            v[v.len().saturating_sub(40)..].join("\n")
        };
        format!(
            "T-4: {:?}\nls:\n{}\nfleetd.log:\n{}\nevents:\n{}\nreview:\n{}\nrex calls:\n{}",
            self.run_of("T-4"),
            self.run_as(&[], &["ls", "--all"]).1,
            tail(self.t().join("state/fleetd.log")),
            self.events(),
            self.run_as(&[], &["review", "ls", "--all"]).1,
            self.calls().join("\n"),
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

/// The text `pmset -g batt` prints.
fn power(ac: bool, pct: u32) -> String {
    let src = if ac { "AC Power" } else { "Battery Power" };
    format!(
        "Now drawing from '{src}'\n -InternalBattery-0 (id=1)\t{pct}%; discharging; 3:00 remaining\n"
    )
}

#[test]
fn m4_end_to_end() {
    let rig = Rig::new();
    let t = rig.t();
    let bash_before = tree(&rig.bash, &[]);
    let mut d = rig.fleetd();
    // an attached manager for `demo`: a follower of its event stream
    let _manager = ChildGuard(
        rig.command(&rig.demo, &[], &["events", "--follow", "--project", "demo"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );

    // 1. import --dry-run prints the plan and writes nothing; import imports; the second one
    //    finds nothing new
    let plan = rig.ok(&["import", "--dry-run"]);
    assert!(plan.contains("run demo/T-1 open"), "{plan}");
    assert!(plan.contains("outcomes +11"), "{plan}");
    assert!(plan.contains("run side/GH-7 queued"), "{plan}");
    assert_eq!(tree(&rig.bash, &[]), bash_before, "dry run touched bash");
    assert!(!t.join("config/projects").exists(), "dry run wrote config");
    assert_eq!(rig.ok(&["ls", "--all"]), "", "dry run imported runs");
    assert!(
        rig.ok(&["stats", "--all-projects"])
            .contains("no outcomes yet")
    );

    let imported = rig.ok(&["import"]);
    assert!(imported.contains("imported:"), "{imported}");
    assert!(t.join("config/projects/demo.toml").is_file(), "{imported}");
    assert_eq!(rig.state("T-1"), "running", "{}", rig.diag());
    let again = rig.ok(&["import"]);
    assert!(again.contains("nothing new"), "{again}");
    assert_eq!(
        rig.json(&["ls", "--all", "--json"])
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["ticket"] == "T-1" && r["kind"] == "work")
            .count(),
        1,
        "the second import added a run"
    );
    let stats = rig.json(&["stats", "--all-projects", "--json"]);
    let outcomes: u64 = stats
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["n"].as_u64().unwrap())
        .sum();
    assert_eq!(outcomes, 11, "{stats}");

    // 2. the imported open Claude run is reattached by block id after a daemon restart (no new
    //    tab for it), and its worker's `set review` lands on it by the bash run dir
    d.stop();
    let mut d = rig.fleetd();
    let t1 = rig.run_of("T-1").expect("imported T-1");
    assert_eq!(t1["state"], "running", "{}", rig.diag());
    assert_eq!(t1["block_id"], "b1", "{t1}");
    assert_eq!(t1["window_id"], "w1", "{t1}");
    std::thread::sleep(Duration::from_millis(1500));
    assert!(
        rig.windows_of("T-1").is_empty(),
        "a tab was opened for the imported run: {:?}",
        rig.windows_of("T-1")
    );
    let bash_t1 = rig.bash.join("runs/demo/T-1");
    assert_eq!(
        t1["run_dir"],
        bash_t1.display().to_string().as_str(),
        "{t1}"
    );
    fs::write(bash_t1.join("report.md"), REPORT).unwrap();
    let worker1 = vec![
        ("FLEET_RUN".to_owned(), bash_t1.display().to_string()),
        (
            "FLEET_LAUNCH".to_owned(),
            "11111111-1111-4111-8111-111111111111".to_owned(),
        ),
        ("FLEET_TICKET".to_owned(), "T-1".to_owned()),
    ];
    let (ok, out) = rig.run_as(&worker1, &["set", "review", "ready"]);
    assert!(ok, "{out}");
    rig.wait_for("T-1 review", 10, || rig.state("T-1") == "review");

    // 3. an opencode run: isolated env, seed copied, plugin events drive running then review
    //    after round 2, and `say` lands in the inbox
    let spawned = rig.ok(&[
        "spawn",
        "T-3",
        "--runtime",
        "opencode",
        "--model",
        "fake/model-a",
        "--rounds",
        "3",
    ]);
    assert!(spawned.contains("T-3"), "{spawned}");
    rig.wait_for("T-3 window", 15, || !rig.windows_of("T-3").is_empty());
    let win3 = rig.windows_of("T-3").remove(0);
    assert!(win3.contains("/usr/bin/env -i "), "{win3}");
    let w3 = Rig::worker_env(&win3);
    let run3 = word(&win3, "FLEET_RUN").expect("FLEET_RUN");
    assert_eq!(
        word(&win3, "XDG_DATA_HOME").as_deref(),
        Some(format!("{run3}/data").as_str()),
        "{win3}"
    );
    assert_eq!(
        word(&win3, "XDG_CONFIG_HOME").as_deref(),
        Some(format!("{run3}/config").as_str()),
        "{win3}"
    );
    assert_eq!(
        word(&win3, "OPENCODE_DISABLE_MODELS_FETCH").as_deref(),
        Some("1")
    );
    let home = rig.env.paths().home.display().to_string();
    assert_eq!(word(&win3, "HOME"), Some(home), "{win3}");
    assert!(
        word(&win3, "PATH")
            .unwrap()
            .starts_with(&format!("{run3}/guardbin")),
        "{win3}"
    );
    assert!(win3.contains(r#""model":"fake/model-a""#), "{win3}");
    let run3 = PathBuf::from(run3);
    // the seed was copied (its account is there) and the plugin and the guard shim are in place
    let seeded = run3.join("data/opencode/opencode.db");
    assert!(seeded.is_file(), "no seed copy at {}", seeded.display());
    let seed_bytes = fs::read(&seeded).unwrap();
    assert!(
        seed_bytes
            .windows("me@example.test".len())
            .any(|w| w == b"me@example.test"),
        "the seed copy has no account row"
    );
    assert!(
        run3.join("config/opencode/plugins/fleet-opencode.ts")
            .is_file()
    );
    assert!(run3.join("guardbin").is_dir());
    rig.wait_for("T-3 running", 10, || rig.state("T-3") == "running");

    let run3_s = run3.display().to_string();
    let ev = |kind: &str, data: Value| json!({"type": kind, "data": data});
    let session = json!({"sessionID": "ses_e2e"});
    rig.oc_event(
        &w3,
        &run3_s,
        ev("session.execution.started", session.clone()),
    );
    rig.oc_event(
        &w3,
        &run3_s,
        ev(
            "session.usage.updated",
            json!({"sessionID": "ses_e2e", "tokens": {"input": 120, "output": 30, "cache": {"read": 0, "write": 0}}}),
        ),
    );
    // round 1 ends: the driver types round 2
    rig.oc_event(
        &w3,
        &run3_s,
        ev("session.execution.succeeded", session.clone()),
    );
    rig.wait_for("round 2 typed", 10, || rig.sent().contains("round 2 of 3"));
    // round 2: the agent finishes and asks for review; its turn then ends with nothing typed
    rig.oc_event(
        &w3,
        &run3_s,
        ev("session.execution.started", session.clone()),
    );
    fs::write(run3.join("report.md"), REPORT).unwrap();
    let (ok, out) = rig.run_as(&w3, &["set", "review", "ready"]);
    assert!(ok, "{out}");
    rig.wait_for("T-3 review", 10, || rig.state("T-3") == "review");
    // a message while the agent is mid turn waits in the inbox for round 3
    let said = rig.ok(&["say", "T-3", "hi"]);
    assert!(
        fs::read_to_string(run3.join("inbox.md"))
            .unwrap_or_default()
            .contains("hi"),
        "{said}\n{}",
        rig.diag()
    );
    rig.oc_event(&w3, &run3_s, ev("session.execution.succeeded", session));
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !rig.sent().contains("round 3 of 3"),
        "a finished run was typed another round: {}",
        rig.sent()
    );

    // 4. a second opencode run hits QuotaExceeded: it fails over to claude exactly once
    rig.ok(&[
        "spawn",
        "T-4",
        "--runtime",
        "opencode",
        "--model",
        "fake/model-a",
    ]);
    rig.wait_for("T-4 window", 15, || !rig.windows_of("T-4").is_empty());
    let win4 = rig.windows_of("T-4").remove(0);
    let w4 = Rig::worker_env(&win4);
    let run4 = word(&win4, "FLEET_RUN").unwrap();
    // the plugin only reports once the launch is running (a status in `spawning` is ignored)
    rig.wait_for("T-4 running", 15, || rig.state("T-4") == "running");
    let quota = ev(
        "session.execution.failed",
        json!({"sessionID": "ses_e2e4", "error": {"type": "provider.quota", "message": "QuotaExceeded: monthly token quota exhausted", "status": 403}}),
    );
    rig.oc_event(&w4, &run4, quota.clone());
    rig.wait_for("T-4 failed over", 30, || {
        !rig.event_lines("FAILOVER", "T-4").is_empty()
    });
    // the same failure delivered again (a retry of the hook) never fails over a second time
    rig.oc_event(&w4, &run4, quota);
    std::thread::sleep(Duration::from_millis(1500));
    let fo = rig.event_lines("FAILOVER", "T-4");
    assert_eq!(fo.len(), 1, "{fo:?}\n{}", rig.diag());
    // the quota failure (kind billing_error) moved the run from opencode to claude (the e2e
    // config limits failover to the runtime step, see `global_config`)
    assert!(
        fo[0].contains("opencode:fake/model-a -> claude:") && fo[0].contains("billing_error"),
        "{fo:?}"
    );
    rig.wait_for("T-4 on claude", 15, || {
        rig.run_of("T-4").is_some_and(|r| r["runtime"] == "claude")
    });
    assert_eq!(
        rig.windows_of("T-4").len(),
        2,
        "{:?}",
        rig.windows_of("T-4")
    );
    rig.ok(&["close", "T-4", "--verdict", "abandoned"]);

    // 5. a quiet Claude run gets one NUDGE, then after max_nudges with no progress one nudge-cap
    //    item
    fs::write(
        t.join("config/config.toml"),
        global_config(
            12,
            "[liveness]\nstale_after = \"3s\"\nnudge_ignore = \"1s\"\nmax_nudges = 1\n",
        ),
    )
    .unwrap();
    rig.ok(&["spawn", "T-5", "--runtime", "claude"]);
    rig.wait_for("T-5 window", 15, || !rig.windows_of("T-5").is_empty());
    let win5 = rig.windows_of("T-5").remove(0);
    let w5 = Rig::worker_env(&win5);
    let run5 = word(&win5, "FLEET_RUN").unwrap();
    let nudges = |rig: &Rig| rig.event_lines("NUDGE", "T-5");
    rig.wait_for("one NUDGE", 30, || nudges(&rig).len() == 1);
    // the worker answers after the ignore window, with no change in its status
    std::thread::sleep(Duration::from_millis(1500));
    let (ok, out) = rig.run_as(&w5, &["hook", "beat", "--run", &run5]);
    assert!(ok, "{out}");
    rig.wait_for("one nudge-cap item", 30, || {
        !rig.event_lines("NUDGE_CAP", "T-5").is_empty()
    });
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(nudges(&rig).len(), 1, "{}", rig.diag());
    assert_eq!(
        rig.event_lines("NUDGE_CAP", "T-5").len(),
        1,
        "{}",
        rig.diag()
    );
    let caps: Vec<String> = rig
        .reviews("T-5")
        .into_iter()
        .filter(|l| l.contains("nudge-cap") || l.contains("nudge_cap"))
        .collect();
    assert_eq!(caps.len(), 1, "{caps:?}\n{}", rig.diag());
    // the quiet runs are done: nothing else in this test wants a nudge
    fs::write(t.join("config/config.toml"), global_config(12, "")).unwrap();

    // 6. battery 19 % blocks a spawn (it queues), 25 % releases it; `power.cache_ttl` is 1 s, so
    //    a pmset change is seen within a second and a tick
    fs::write(t.join("pmset.out"), power(false, 19)).unwrap();
    rig.wait_for("spawns paused", 10, || {
        rig.events()
            .lines()
            .any(|l| l.contains("NO_SPAWN") && !l.contains("CLEARED"))
    });
    rig.ok(&["spawn", "T-6", "--runtime", "claude"]);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(rig.state("T-6"), "queued", "{}", rig.diag());
    assert!(rig.windows_of("T-6").is_empty());
    fs::write(t.join("pmset.out"), power(false, 25)).unwrap();
    rig.wait_for("T-6 released", 10, || rig.state("T-6") == "running");
    assert_eq!(
        rig.windows_of("T-6").len(),
        1,
        "{:?}",
        rig.windows_of("T-6")
    );

    // 7. close books tokens and removes data/; stats shows the opencode row, top the managers
    rig.ok(&["close", "T-3", "--verdict", "pass"]);
    assert!(!run3.join("data").exists(), "data/ survived the close");
    let stats = rig.json(&["stats", "--json"]);
    let row = stats
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["runtime"] == "opencode" && g["model"] == "fake/model-a")
        .unwrap_or_else(|| panic!("no opencode row: {stats}"));
    assert_eq!(row["pass_rate"], 100, "{stats}");
    assert_eq!(row["pass"], 1, "{stats}");
    assert_eq!(row["tokens"], 150, "{stats}");
    let top = rig.json(&["top", "--json"]);
    let managers = top["managers"].as_array().unwrap();
    assert!(
        managers
            .iter()
            .any(|m| m["project"] == "demo" && m["state"] == "up"),
        "{top}"
    );
    let review = &top["review"];
    assert!(review["pending"].as_u64().unwrap() >= 1, "{top}");
    assert!(
        review.get("changes").is_some() && review.get("fyi").is_some(),
        "{top}"
    );

    // 8. the bash tree is untouched (but for ALLOWED_CHANGES) and nothing left
    //    localhost
    d.stop();
    let after = tree(&rig.bash, &[]);
    let index = |t: &[(String, Vec<u8>, u128)]| {
        t.iter()
            .map(|e| (e.0.clone(), (e.1.clone(), e.2)))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let (ia, ib) = (index(&after), index(&bash_before));
    let mut changed: Vec<&str> = Vec::new();
    for (p, v) in &ia {
        if ib.get(p) != Some(v) {
            changed.push(p);
        }
    }
    for p in ib.keys() {
        if !ia.contains_key(p) {
            changed.push(p);
        }
    }
    let stray: Vec<_> = changed
        .iter()
        .filter(|p| !ALLOWED_CHANGES.contains(p))
        .collect();
    assert!(stray.is_empty(), "the bash tree changed: {stray:?}");
    let proxied = rig
        .rt
        .block_on(rig.proxy.received_requests())
        .unwrap_or_default();
    assert!(proxied.is_empty(), "requests left the machine: {proxied:?}");
}
