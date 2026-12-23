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
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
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
    let mut child = cmd.spawn().expect("spawn fleetd");
    let socket = env.socket_path();
    let deadline = Instant::now() + Duration::from_secs(20);
    while UnixStream::connect(&socket).is_err() {
        assert!(Instant::now() < deadline, "fleetd did not start");
        std::thread::sleep(Duration::from_millis(25));
    }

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
        worst = worst.max(hello(&socket));
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let _ = child.wait();
    // the slow git takes 4 s: an RPC stuck behind it waits that long; half of it leaves room
    // for a loaded machine
    assert!(
        worst < Duration::from_secs(2),
        "an RPC waited {worst:?} behind the queue pass"
    );
}
