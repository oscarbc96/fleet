mod support;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard::{self, GuardSpec};
use support::TestEnv;

const FAKE_OP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/op");

struct Fx {
    env: TestEnv,
    allow: PathBuf,
}

fn fx(allow: &[&str]) -> Fx {
    let env = TestEnv::new();
    let dir = env.temp.path().join("op");
    std::fs::write(dir.join("capture_stdin"), "").unwrap();
    std::fs::write(dir.join("items/inject"), "injected\n").unwrap();
    std::fs::write(dir.join("items/op:__dev_a_b"), "secret\n").unwrap();
    let allow_file = env.temp.path().join("secrets_allow");
    let mut t = allow.join("\n");
    t.push('\n');
    let body = if allow.is_empty() {
        "#fleet:closed\n"
    } else {
        &t
    };
    std::fs::write(&allow_file, body).unwrap();
    Fx {
        env,
        allow: allow_file,
    }
}

impl Fx {
    fn op_dir(&self) -> PathBuf {
        self.env.temp.path().join("op")
    }

    fn cmd(&self, program: &Path, args: &[&str]) -> Command {
        let mut c = Command::new(program);
        c.env_clear()
            .args(args)
            .env("FAKE_OP_DIR", self.op_dir())
            .env("FLEET_REAL_OP", FAKE_OP)
            .env("FLEET_SECRETS_ALLOW", &self.allow);
        c
    }

    fn shim(&self, args: &[&str]) -> Command {
        let mut a = vec!["op-shim"];
        a.extend_from_slice(args);
        self.cmd(&assert_cmd::cargo::cargo_bin("fleet"), &a)
    }

    fn calls(&self) -> String {
        std::fs::read_to_string(self.op_dir().join("calls.log")).unwrap_or_default()
    }
}

fn run_stdin(mut c: Command, stdin: &[u8]) -> Output {
    c.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = c.spawn().unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    child.wait_with_output().unwrap()
}

fn out(mut c: Command) -> Output {
    c.stdin(Stdio::null());
    c.output().unwrap()
}

#[test]
fn read_in_allow_passes() {
    let f = fx(&["op://dev/"]);
    let o = out(f.shim(&["read", "op://dev/a/b"]));
    assert_eq!(o.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "secret\n");
}

#[test]
fn read_outside_allow_denied_126() {
    let f = fx(&["op://dev/"]);
    let o = out(f.shim(&["read", "op://prod/a/b"]));
    assert_eq!(o.status.code(), Some(126));
    let e = String::from_utf8_lossy(&o.stderr);
    assert!(
        e.starts_with("fleet: op read is blocked for workers: no browsing 1Password (op read: reference op://prod/a/b outside this project's secrets_allow). Use a known op:// reference with op read/op run; ask the manager for anything else."),
        "{e}"
    );
    assert_eq!(f.calls(), "");
}

#[test]
fn empty_allow_read_denied() {
    let f = fx(&[]);
    let o = out(f.shim(&["read", "op://dev/a/b"]));
    assert_eq!(o.status.code(), Some(126));
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("secrets_allow is empty"),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(out(f.shim(&["item", "list"])).status.code(), Some(126));
    assert_eq!(f.calls(), "");
}

#[test]
fn missing_allow_file_denies() {
    let f = fx(&[]);
    std::fs::remove_file(&f.allow).unwrap();
    let o = out(f.shim(&["read", "op://dev/a/b"]));
    assert_eq!(o.status.code(), Some(126));
    // the variable unset altogether is the same
    let mut c = f.shim(&["read", "op://dev/a/b"]);
    c.env_remove("FLEET_SECRETS_ALLOW");
    assert_eq!(out(c).status.code(), Some(126));
    assert_eq!(f.calls(), "");
}

#[test]
fn empty_allow_inject_stdin_denied() {
    let f = fx(&[]);
    let o = run_stdin(f.shim(&["inject"]), b"key: op://dev/a/b\n");
    assert_eq!(o.status.code(), Some(126));
    assert_eq!(f.calls(), "");
}

#[test]
fn legacy_empty_allow_file_keeps_old_allow() {
    // a secrets_allow file without the closed marker is a run opened by 0.4.x
    let f = fx(&[]);
    std::fs::write(&f.allow, "").unwrap();
    assert_eq!(
        out(f.shim(&["read", "op://dev/a/b"])).status.code(),
        Some(0)
    );
}

#[test]
fn inject_stdin_checked_and_forwarded() {
    let f = fx(&["op://dev/"]);
    let tpl = b"key: op://dev/a/b\r\n\x00binary\xff tail";
    let o = run_stdin(f.shim(&["inject"]), tpl);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(std::fs::read(f.op_dir().join("stdin.log")).unwrap(), tpl);
    let n = f.calls().lines().count();
    let o = run_stdin(f.shim(&["inject"]), b"key: op://prod/x/y\n");
    assert_eq!(o.status.code(), Some(126));
    assert_eq!(f.calls().lines().count(), n, "fake must not be called");
}

#[test]
fn env_prefix_ref_denied() {
    let f = fx(&["op://dev/"]);
    let mut c = f.shim(&["run", "--", "true"]);
    c.env("TOKEN", "op://prod/a/b");
    assert_eq!(out(c).status.code(), Some(126));
    let mut c = f.shim(&["run", "--", "true"]);
    c.env("TOKEN", "op://dev/a/b");
    // the fake exits 1 for unknown items; a pass is "reached the fake", not 126
    assert_ne!(out(c).status.code(), Some(126));
    assert_eq!(f.calls().lines().count(), 1);
}

#[test]
fn env_file_ref_denied() {
    let f = fx(&["op://dev/"]);
    let file = f.env.temp.path().join("e.env");
    std::fs::write(&file, "TOKEN=op://prod/a/b\n").unwrap();
    let p = file.to_str().unwrap();
    let eq = format!("--env-file={p}");
    assert_eq!(
        out(f.shim(&["run", &eq, "--", "true"])).status.code(),
        Some(126)
    );
    assert_eq!(
        out(f.shim(&["run", "--env-file", p, "--", "true"]))
            .status
            .code(),
        Some(126)
    );
}

#[test]
fn in_file_ref_denied() {
    let f = fx(&["op://dev/"]);
    let file = f.env.temp.path().join("t.tpl");
    std::fs::write(&file, "x: op://prod/a/b\n").unwrap();
    let p = file.to_str().unwrap();
    assert_eq!(out(f.shim(&["inject", "-i", p])).status.code(), Some(126));
    let (eq, glued) = (format!("-i={p}"), format!("-i{p}"));
    assert_eq!(out(f.shim(&["inject", &eq])).status.code(), Some(126));
    assert_eq!(out(f.shim(&["inject", &glued])).status.code(), Some(126));
    for g in [format!("-fi{p}"), format!("-fi={p}")] {
        assert_eq!(out(f.shim(&["inject", &g])).status.code(), Some(126), "{g}");
    }
    assert_eq!(out(f.shim(&["inject", "-fi", p])).status.code(), Some(126));
    std::fs::write(&file, "x: op://dev/a/b\n").unwrap();
    assert_ne!(out(f.shim(&["inject", "-i", p])).status.code(), Some(126));
    assert_eq!(f.calls().lines().count(), 1);
}

#[test]
fn whoami_version_help_pass() {
    let f = fx(&["op://dev/"]);
    for a in ["whoami", "--version", "--help"] {
        // the fake exits 1 for unknown items; a pass is "reached the fake", not 126
        let o = out(f.shim(&[a]));
        assert_ne!(o.status.code(), Some(126), "{a}");
    }
    assert_eq!(f.calls().lines().count(), 3);
}

#[test]
fn vault_document_account_signin_denied() {
    let f = fx(&["op://dev/"]);
    for a in ["vault", "document", "account", "signin"] {
        assert_eq!(out(f.shim(&[a, "list"])).status.code(), Some(126), "{a}");
    }
    assert_eq!(f.calls(), "");
}

#[test]
fn missing_real_op_exits_127() {
    let f = fx(&[]);
    let mut c = f.shim(&["whoami"]);
    c.env_remove("FLEET_REAL_OP");
    let o = out(c);
    assert_eq!(o.status.code(), Some(127));
    assert_eq!(
        String::from_utf8_lossy(&o.stderr),
        "fleet: real op not set\n"
    );
}

#[test]
fn symlink_argv0_dispatches_shim() {
    let f = fx(&["op://dev/"]);
    let link = f.env.temp.path().join("op-link-dir");
    std::fs::create_dir_all(&link).unwrap();
    let link = link.join("op");
    std::os::unix::fs::symlink(assert_cmd::cargo::cargo_bin("fleet"), &link).unwrap();
    let o = out(f.cmd(&link, &["item", "list"]));
    assert_eq!(o.status.code(), Some(126));
    let o = out(f.cmd(&link, &["read", "op://dev/a/b"]));
    assert_eq!(o.status.code(), Some(0));
}

fn install_fixture(f: &Fx, fleet_bin: &Path, allow: &[&str]) -> PathBuf {
    let run = f.env.temp.path().join("run");
    guard::write_run_files(
        &run,
        &GuardSpec {
            exec: ExecLevel::Local,
            secrets_allow: allow.iter().map(|s| s.to_string()).collect(),
            secrets_closed: true,
            block: vec![],
            host: None,
        },
        fleet_bin,
    )
    .unwrap();
    guard::shim::install(&run, fleet_bin).unwrap()
}

#[test]
fn install_writes_script_and_allow() {
    let f = fx(&[]);
    let bin = assert_cmd::cargo::cargo_bin("fleet");
    let dir = install_fixture(&f, &bin, &["op://dev/"]);
    let body = std::fs::read_to_string(dir.join("op")).unwrap();
    assert_eq!(
        body,
        format!("#!/bin/sh\nexec '{}' op-shim \"$@\"\n", bin.display())
    );
    let run = dir.parent().unwrap();
    assert_eq!(
        std::fs::read_to_string(run.join("secrets_allow")).unwrap(),
        "#fleet:closed\nop://dev/\n"
    );
    let allow = run.join("secrets_allow");
    let mut c = f.cmd(&dir.join("op"), &["read", "op://prod/a/b"]);
    c.env("FLEET_SECRETS_ALLOW", &allow);
    assert_eq!(out(c).status.code(), Some(126));
}

#[test]
fn install_keeps_existing_allow_when_guard_json_missing() {
    let f = fx(&[]);
    let bin = assert_cmd::cargo::cargo_bin("fleet");
    let run = f.env.temp.path().join("adopted");
    std::fs::create_dir_all(&run).unwrap();
    std::fs::write(run.join("secrets_allow"), "op://dev/\nop://ci/\n").unwrap();
    let spec = guard::load_with(&run, None);
    assert_eq!(spec.secrets_allow, vec!["op://dev/", "op://ci/"]);
    guard::shim::install(&run, &bin).unwrap();
    assert_eq!(
        std::fs::read_to_string(run.join("secrets_allow")).unwrap(),
        "op://dev/\nop://ci/\n"
    );
}

#[test]
fn install_without_guard_json_or_allow_writes_empty_allow() {
    let f = fx(&[]);
    let bin = assert_cmd::cargo::cargo_bin("fleet");
    let run = f.env.temp.path().join("adopted2");
    std::fs::create_dir_all(&run).unwrap();
    guard::shim::install(&run, &bin).unwrap();
    assert_eq!(
        std::fs::read_to_string(run.join("secrets_allow")).unwrap(),
        "#fleet:closed\n"
    );
}

#[test]
fn install_with_mise_style_fleet_bin() {
    // fleet_bin is a symlink named like a mise shim to an argv0-dispatching stub: running it as
    // `op` would resolve the real op. The script must call `op-shim`, so the stub sees it.
    let f = fx(&[]);
    let t = f.env.temp.path();
    let stub = t.join("stub.sh");
    std::fs::write(
        &stub,
        "#!/bin/sh\ncase \"$(basename \"$0\")\" in op) echo REAL; exit 0;; esac\necho \"shim:$1\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&stub, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let shimlink = t.join("fleet");
    std::os::unix::fs::symlink(&stub, &shimlink).unwrap();
    let dir = install_fixture(&f, &shimlink, &[]);
    let o = out(f.cmd(&dir.join("op"), &["whoami"]));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "shim:op-shim\n");
    assert!(
        std::fs::symlink_metadata(dir.join("op"))
            .unwrap()
            .file_type()
            .is_file()
    );
}

#[test]
fn install_survives_missing_target_exits_nonzero() {
    let f = fx(&[]);
    let dir = install_fixture(&f, &f.env.temp.path().join("gone/fleet"), &[]);
    let o = out(f.cmd(&dir.join("op"), &["whoami"]));
    assert_ne!(o.status.code(), Some(0));
    assert_eq!(f.calls(), "");
}

#[test]
fn real_op_pointing_at_the_shim_is_refused() {
    let f = fx(&[]);
    let bin = assert_cmd::cargo::cargo_bin("fleet");
    let dir = install_fixture(&f, &bin, &[]);
    for target in [dir.join("op"), bin] {
        let mut c = f.shim(&["whoami"]);
        c.env("FLEET_REAL_OP", &target);
        let o = out(c);
        assert_eq!(o.status.code(), Some(127), "{}", target.display());
        assert_eq!(
            String::from_utf8_lossy(&o.stderr),
            "fleet: real op not set\n"
        );
    }
}

#[test]
fn non_utf8_args_do_not_panic_normal_commands() {
    use std::os::unix::ffi::OsStrExt;
    let f = fx(&[]);
    let mut c = Command::new(assert_cmd::cargo::cargo_bin("fleet"));
    c.env_clear()
        .arg(std::ffi::OsStr::from_bytes(b"\xff"))
        .env("FLEET_STATE_DIR", f.env.temp.path().join("state"));
    let o = out(c);
    assert!(!String::from_utf8_lossy(&o.stderr).contains("panicked"));
}

#[test]
fn inject_with_in_file_does_not_read_stdin() {
    let f = fx(&["op://dev/"]);
    let file = f.env.temp.path().join("t.tpl");
    std::fs::write(&file, "x: op://dev/a/b\n").unwrap();
    let p = file.to_str().unwrap();
    // the fake would itself wait for stdin while capturing; only the shim is under test
    std::fs::remove_file(f.op_dir().join("capture_stdin")).unwrap();
    for arg in [format!("-i={p}"), format!("-fi={p}"), format!("-i{p}")] {
        // stdin stays open (never written, never closed); the child must not wait for it
        let mut c = f.shim(&["inject", &arg]);
        c.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = c.spawn().unwrap();
        let held = child.stdin.take().unwrap();
        let start = std::time::Instant::now();
        let status = loop {
            if let Some(s) = child.try_wait().unwrap() {
                break Some(s);
            }
            if start.elapsed() > std::time::Duration::from_secs(10) {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        drop(held);
        let status = status.unwrap_or_else(|| panic!("{arg}: shim waited for stdin"));
        assert_ne!(status.code(), Some(126), "{arg}");
    }
}

#[test]
fn relative_real_op_is_refused() {
    let f = fx(&[]);
    let mut c = f.shim(&["whoami"]);
    c.env("FLEET_REAL_OP", "op");
    c.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = c.spawn().unwrap();
    let start = std::time::Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > std::time::Duration::from_secs(10) {
            let _ = child.kill();
            panic!("shim did not return for a relative FLEET_REAL_OP");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let o = child.wait_with_output().unwrap();
    assert_eq!(o.status.code(), Some(127));
    assert_eq!(
        String::from_utf8_lossy(&o.stderr),
        "fleet: real op not set\n"
    );
}

#[test]
fn inject_out_file_value_does_not_hide_stdin() {
    let f = fx(&["op://dev/"]);
    let n = |f: &Fx| f.calls().lines().count();
    let cases: [&[&str]; 5] = [
        &["inject", "-oi"],
        &["inject", "-oinject.out"],
        &["inject", "-f", "-oi"],
        &["inject", "-o", "-ix"],
        &["inject", "--out-file", "-ix"],
    ];
    for args in cases {
        let before = n(&f);
        let mut c = f.shim(args);
        c.stdout(Stdio::null());
        let o = run_bounded(c, b"key: op://prod/x/y\n");
        assert_eq!(o.status.code(), Some(126), "{args:?}");
        assert_eq!(n(&f), before, "{args:?}: fake must not be called");
    }
    // allowed stdin still goes through for the same shapes
    let o = run_bounded(f.shim(&["inject", "-o", "-ix"]), b"key: op://dev/a/b\n");
    assert_ne!(o.status.code(), Some(126));
}

fn run_bounded(mut c: Command, stdin: &[u8]) -> Output {
    c.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = c.spawn().unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    let start = std::time::Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > std::time::Duration::from_secs(10) {
            let _ = child.kill();
            panic!("shim hung");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

#[test]
fn inject_round4_shapes_denied() {
    let f = fx(&["op://dev/"]);
    let good = f.env.temp.path().join("good.tpl");
    let bad = f.env.temp.path().join("bad.tpl");
    std::fs::write(&good, "x: op://dev/a/b\n").unwrap();
    std::fs::write(&bad, "x: op://prod/a/b\n").unwrap();
    let (g, b) = (good.to_str().unwrap(), bad.to_str().unwrap());
    let (ig, ib, fib, ifb) = (
        format!("-i{g}"),
        format!("-fi{b}"),
        format!("--in-file={b}"),
        String::new(),
    );
    let cases: Vec<(Vec<&str>, &[u8])> = vec![
        (vec!["inject", "-i", g, "-i", b], &b"k: op://dev/a/b\n"[..]),
        (
            vec!["inject", "--in-file", g, &fib],
            &b"k: op://dev/a/b\n"[..],
        ),
        (vec!["inject", &ig, &ib], &b"k: op://dev/a/b\n"[..]),
        (
            vec!["inject", "--cache", "-i", b],
            &b"k: op://dev/a/b\n"[..],
        ),
        (vec!["inject", "--in-file="], &b"k: op://prod/x/y\n"[..]),
        (vec!["inject", "-i="], &b"k: op://prod/x/y\n"[..]),
        (vec!["inject", "-i", &ifb], &b"k: op://prod/x/y\n"[..]),
        (
            vec!["inject", "--format", "-ix"],
            &b"k: op://prod/x/y\n"[..],
        ),
        (vec!["inject", "--weird-flag"], &b"k: op://dev/a/b\n"[..]),
    ];
    for (args, stdin) in cases {
        let mut c = f.shim(&args);
        c.stdout(Stdio::null());
        let o = run_bounded(c, stdin);
        assert_eq!(o.status.code(), Some(126), "{args:?}");
        assert_eq!(f.calls(), "", "{args:?}: fake must not be called");
    }
    // the same shapes with an allowed file or stdin still reach op
    for args in [
        vec!["inject", "-i", g, "-i", g],
        vec!["inject", "--cache", "-i", g],
        vec!["inject", "--in-file="],
        vec!["inject", "--format", "-ix"],
    ] {
        let o = run_bounded(f.shim(&args), b"k: op://dev/a/b\n");
        assert_ne!(o.status.code(), Some(126), "{args:?}");
    }
}

#[test]
fn inject_round5_unreadable_and_non_utf8_denied() {
    use std::os::unix::fs::PermissionsExt;
    let f = fx(&["op://dev/"]);
    let bad = f.env.temp.path().join("bad.tpl");
    std::fs::write(&bad, b"\xff\xfe x: op://prod/a/b\n").unwrap();
    let locked = f.env.temp.path().join("locked.tpl");
    std::fs::write(&locked, "x: op://prod/a/b\n").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    let missing = f.env.temp.path().join("missing.tpl");
    let dir = f.env.temp.path().to_path_buf();
    let (b, l, m, d) = (
        bad.to_str().unwrap(),
        locked.to_str().unwrap(),
        missing.to_str().unwrap(),
        dir.to_str().unwrap(),
    );
    let ok: &[u8] = b"k: op://dev/a/b\n";
    let cases: Vec<(Vec<&str>, &[u8])> = vec![
        (vec!["inject", "-i", b], ok),
        (vec!["run", "--env-file", b, "--", "true"], ok),
        (vec!["inject", "-i", l], ok),
        (vec!["run", "--env-file", l, "--", "true"], ok),
        (vec!["inject", "-i", m], ok),
        (vec!["inject", "-i", d], ok),
        (vec!["inject", "-i", "-"], b"k: op://prod/x/y\n"),
        (vec!["inject", "--in-file=-"], b"k: op://prod/x/y\n"),
        (vec!["inject", "-i", "/dev/stdin"], b"k: op://prod/x/y\n"),
    ];
    for (args, stdin) in cases {
        let mut c = f.shim(&args);
        c.stdout(Stdio::null());
        let o = run_bounded(c, stdin);
        assert_eq!(o.status.code(), Some(126), "{args:?}");
        assert_eq!(f.calls(), "", "{args:?}: fake must not be called");
    }
    let o = run_bounded(f.shim(&["inject", "-i", "-"]), ok);
    assert_ne!(o.status.code(), Some(126));
}
