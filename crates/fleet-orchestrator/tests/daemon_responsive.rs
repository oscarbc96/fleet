//! The daemon answers RPCs while a slow scheduler pass runs: the pass (here a `git worktree
//! add` that takes seconds) must not sit in the accept loop. Everything lives in one temp
//! directory; the real fleet homes and Rex are never touched.

mod support;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command as Std, Stdio};
use std::time::{Duration, Instant};

use support::TestEnv;

fn git(repo: &Path, home: &Path, args: &[&str]) {
    let st = Std::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("HOME", home)
        .status()
        .unwrap();
    assert!(st.success(), "git {args:?}");
}

fn hello(socket: &Path) -> Duration {
    let t0 = Instant::now();
    let mut s = UnixStream::connect(socket).expect("connect");
    s.set_read_timeout(Some(support::WAIT)).unwrap();
    s.write_all(
        br#"{"jsonrpc":"2.0","id":1,"method":"hello","params":{"client_version":"x","protocol":[1,0]}}
"#,
    )
    .unwrap();
    let mut line = String::new();
    BufReader::new(&s).read_line(&mut line).unwrap();
    assert!(line.contains("\"result\""), "hello reply: {line}");
    t0.elapsed()
}

#[test]
fn rpc_answers_while_a_slow_queue_pass_runs() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let rex = t.join("rexdir");
    fs::create_dir_all(&rex).unwrap();
    // linked, not copied: the fixture's stable path is vetted once, a fresh copy on every exec
    std::os::unix::fs::symlink(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        t.join("rex"),
    )
    .unwrap();
    fs::create_dir_all(t.join("bash")).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    let repo = t.join("side");
    fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
    fs::write(
        repo.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    git(&repo, &t.join("home"), &["init", "-q", "-b", "main"]);
    git(&repo, &t.join("home"), &["add", "-A"]);
    git(
        &repo,
        &t.join("home"),
        &[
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
    );
    fs::create_dir_all(t.join("config")).unwrap();
    fs::write(
        t.join("config/config.toml"),
        "[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 1\nlight_min_free_gb = 0.1\n[timers]\ntick = \"100ms\"\nspool_replay = \"100ms\"\nidle_every = \"1h\"\n",
    )
    .unwrap();
    // a git that takes seconds to add a worktree
    let shim = t.join("shim");
    fs::create_dir_all(&shim).unwrap();
    let entered = t.join("slow-entered");
    std::os::unix::fs::symlink(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/slow-git"),
        shim.join("git"),
    )
    .unwrap();

    let extra = |path: String| {
        vec![
            ("PATH".to_owned(), path),
            ("FAKE_REX_DIR".to_owned(), rex.display().to_string()),
            ("FLEET_OSASCRIPT".to_owned(), "/usr/bin/true".to_owned()),
            ("SLOW_GIT_MARK".to_owned(), entered.display().to_string()),
        ]
    };
    let mut cmd = env.fleetd_command();
    for (k, v) in extra(format!("{}:/usr/bin:/bin", shim.display())) {
        cmd.env(k, v);
    }
    let daemon = support::start_daemon(cmd, env.socket_path(), Duration::from_secs(20));

    let cli = |args: &[&str]| {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(&repo);
        for (k, v) in env
            .env_vars()
            .into_iter()
            .chain(extra("/usr/bin:/bin".into()))
        {
            c.env(k, v);
        }
        c.stdin(Stdio::null());
        let o = c.output().expect("run fleet");
        assert!(
            o.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    };
    cli(&["adopt"]);
    cli(&["spawn", "T-1", "--worktree", "t1-branch"]);

    let wait_until = Instant::now() + Duration::from_secs(20);
    while !entered.exists() {
        assert!(
            Instant::now() < wait_until,
            "the slow worktree add never ran"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // the slow step is running now: every answer must still be quick
    let mut worst = Duration::ZERO;
    for _ in 0..10 {
        worst = worst.max(hello(&daemon.socket));
        std::thread::sleep(Duration::from_millis(100));
    }
    drop(daemon);
    // the slow git takes 4 s: an RPC stuck behind it waits that long; half of it leaves room
    // for a loaded machine
    assert!(
        worst < Duration::from_secs(2),
        "an RPC waited {worst:?} behind the queue pass"
    );
}

/// `route` hangs for its whole 5 s limit: `spawn`, `ls`, `top` and `capacity` still answer
/// within the client's 2 s.
#[test]
fn cli_calls_answer_while_route_hangs() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    fs::create_dir_all(t.join("rexdir")).unwrap();
    std::os::unix::fs::symlink(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        t.join("rex"),
    )
    .unwrap();
    fs::create_dir_all(t.join("bash")).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    let repo = t.join("side");
    fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
    fs::write(
        repo.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    git(&repo, &t.join("home"), &["init", "-q", "-b", "main"]);
    fs::create_dir_all(t.join("config")).unwrap();
    fs::write(
        t.join("config/config.toml"),
        "[timers]\ntick = \"100ms\"\nidle_every = \"1h\"\n",
    )
    .unwrap();
    // answers "up" until `hang` exists, then never within the probe limit
    let (hang, asked) = (t.join("hang"), t.join("asked"));
    let route = t.join("route-fake");
    fs::write(
        &route,
        format!(
            "#!/bin/sh\n[ -e '{}' ] || exit 0\ntouch '{}'\nexec sleep 5\n",
            hang.display(),
            asked.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&route, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

    let extra = [
        ("PATH", "/usr/bin:/bin".to_owned()),
        ("FAKE_REX_DIR", t.join("rexdir").display().to_string()),
        ("FLEET_ROUTE_BIN", route.display().to_string()),
    ];
    let mut cmd = env.fleetd_command();
    cmd.envs(extra.clone());
    let _daemon = support::start_daemon(cmd, env.socket_path(), Duration::from_secs(20));
    let cli = |args: &[&str]| {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(&repo);
        c.envs(env.env_vars()).envs(extra.clone());
        c.stdin(Stdio::null());
        let t0 = Instant::now();
        let o = c.output().expect("run fleet");
        (o, t0.elapsed())
    };
    let (o, _) = cli(&["adopt"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));

    fs::write(&hang, "").unwrap();
    let wait_until = Instant::now() + Duration::from_secs(20);
    while !asked.exists() {
        assert!(Instant::now() < wait_until, "the tick never ran route");
        std::thread::sleep(Duration::from_millis(10));
    }
    // all at once, inside the 5 s the tick's route is held
    let calls: [&[&str]; 4] = [&["spawn", "T-1"], &["ls"], &["top"], &["capacity"]];
    let done: Vec<_> = std::thread::scope(|s| {
        let cli = &cli;
        let running: Vec<_> = calls
            .iter()
            .map(|&args| s.spawn(move || (args, cli(args))))
            .collect();
        running.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for (args, (o, took)) in done {
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(o.status.success(), "{args:?} after {took:?}: {err}");
        // the client gives up on a reply after 2 s; the rest is process start on a loaded
        // machine, still well under the 5 s of a call that waited for `route`
        assert!(took < Duration::from_secs(4), "{args:?} took {took:?}");
    }
}

/// An adopted-to-be project with one ready ticket, a fake rex and the host fakes.
struct Side {
    env: TestEnv,
    repo: std::path::PathBuf,
    extra: Vec<(&'static str, String)>,
}

impl Side {
    fn new(config: &str) -> Side {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        fs::create_dir_all(t.join("rexdir")).unwrap();
        std::os::unix::fs::symlink(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
            t.join("rex"),
        )
        .unwrap();
        fs::create_dir_all(t.join("bash")).unwrap();
        fs::create_dir_all(t.join("home")).unwrap();
        let repo = t.join("side");
        fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
        fs::write(
            repo.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
        git(&repo, &t.join("home"), &["init", "-q", "-b", "main"]);
        fs::create_dir_all(t.join("config")).unwrap();
        fs::write(t.join("config/config.toml"), config).unwrap();
        let extra = vec![
            ("PATH", "/usr/bin:/bin".to_owned()),
            ("FAKE_REX_DIR", t.join("rexdir").display().to_string()),
        ];
        Side { env, repo, extra }
    }

    /// A host tool that runs `body`, used by fleetd and the CLI through `var`.
    fn tool(&mut self, var: &'static str, body: &str) {
        let p = self.env.temp.path().join(var);
        fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        self.extra.push((var, p.display().to_string()));
    }

    fn start(&self) -> support::Fleetd {
        let mut cmd = self.env.fleetd_command();
        cmd.envs(self.extra.clone());
        support::start_daemon(cmd, self.env.socket_path(), Duration::from_secs(20))
    }

    fn run(&self, args: &[&str]) -> std::process::Output {
        let mut c = Std::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(&self.repo);
        c.envs(self.env.env_vars()).envs(self.extra.clone());
        c.stdin(Stdio::null());
        c.output().expect("run fleet")
    }

    /// A successful `fleet` call: stdout, stderr and how long it took.
    fn cli(&self, args: &[&str]) -> (String, String, Duration) {
        let t0 = Instant::now();
        let o = self.run(args);
        let took = t0.elapsed();
        let err = String::from_utf8_lossy(&o.stderr).into_owned();
        assert!(o.status.success(), "{args:?} after {took:?}: {err}");
        (String::from_utf8_lossy(&o.stdout).into_owned(), err, took)
    }
}

fn wait_for(what: &str, mark: &Path) {
    let until = Instant::now() + Duration::from_secs(20);
    while !mark.exists() {
        assert!(Instant::now() < until, "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `capacity` reads a hung `pmset`: other calls still answer.
#[test]
fn ls_answers_while_capacity_reads_a_hung_pmset() {
    // one tick only, and a power reading that is stale at once: `capacity` is the reader
    let mut side =
        Side::new("[timers]\ntick = \"1h\"\nidle_every = \"1h\"\n[power]\ncache_ttl = \"1ms\"\n");
    let t = side.env.temp.path().to_path_buf();
    let (hang, asked, read) = (t.join("hang"), t.join("asked"), t.join("read"));
    side.tool(
        "FLEET_PMSET_BIN",
        &format!(
            "touch '{}'\n[ -e '{}' ] || exit 0\ntouch '{}'\nexec sleep 5",
            read.display(),
            hang.display(),
            asked.display()
        ),
    );
    let _daemon = side.start();
    wait_for("the first tick never read pmset", &read);
    // the rest of that tick
    std::thread::sleep(Duration::from_secs(1));
    fs::write(&hang, "").unwrap();
    std::thread::scope(|s| {
        let side = &side;
        // it may give up on its own reply: only the calls beside it are judged
        s.spawn(move || side.run(&["capacity"]));
        wait_for("capacity never ran pmset", &asked);
        for _ in 0..2 {
            let (_, err, took) = side.cli(&["ls"]);
            assert_eq!(err, "", "ls fell back after {took:?}");
        }
    });
}

/// A queue pass asked while the first `route` read is running takes its answer: offline, a run
/// that needs the network is not placed.
#[test]
fn a_pass_during_the_first_route_read_places_nothing_offline() {
    let mut side = Side::new(
        "[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 1\nlight_min_free_gb = 0.1\n[timers]\ntick = \"1h\"\nidle_every = \"1h\"\n",
    );
    let t = side.env.temp.path().to_path_buf();
    let (gate, asked) = (t.join("gate"), t.join("asked"));
    side.tool(
        "FLEET_ROUTE_BIN",
        &format!(
            "touch '{asked}'\nwhile [ ! -e '{gate}' ] && [ -e '{asked}' ]; do sleep 0.02; done\nexit 1",
            asked = asked.display(),
            gate = gate.display()
        ),
    );
    let _daemon = side.start();
    wait_for("the first tick never ran route", &asked);
    side.cli(&["spawn", "T-1"]);
    let report = std::thread::scope(|s| {
        let side = &side;
        let (tx, rx) = std::sync::mpsc::channel();
        s.spawn(move || tx.send(side.cli(&["drain"]).0).unwrap());
        // inside the 5 s probe limit, with the gate still shut
        let early = rx.recv_timeout(Duration::from_secs(2));
        fs::write(&gate, "").unwrap();
        early.unwrap_or_else(|_| rx.recv_timeout(support::WAIT).unwrap())
    });
    let (runs, _, _) = side.cli(&["ls", "--json"]);
    let runs: serde_json::Value = serde_json::from_str(&runs).unwrap();
    assert_eq!(runs[0]["state"], "queued", "drain: {report}; {runs}");
}
