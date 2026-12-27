#![allow(dead_code)]

pub mod fake_link;
pub mod mem_store;

use assert_cmd::Command;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::process::{Child, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

/// How long a test waits for something that will happen. A passing test never waits it out, so
/// it is far above what a loaded machine needs. nextest marks a test slow at this point (60 s) and
/// kills it at 600 s, so an expired wait still reports its own message.
pub const WAIT: Duration = Duration::from_secs(60);

/// How many polls, `every_ms` apart, add up to at least [`WAIT`].
pub const fn polls(every_ms: u64) -> u64 {
    WAIT.as_millis() as u64 / every_ms
}

pub struct TestEnv {
    pub temp: TempDir,
}

/// Run `fleetd` and `fleet` once, untimed, before any test starts a clock. macOS vets a
/// freshly linked binary on its first exec (about 2 s for these at a load of 12, far more
/// when many tests exec them at once), so without this the first spawn in a test pays the
/// vetting inside its deadline. Later execs, from any process, start in milliseconds.
pub fn warm_binaries() {
    static WARM: std::sync::Once = std::sync::Once::new();
    WARM.call_once(|| {
        for bin in [env!("CARGO_BIN_EXE_fleetd"), env!("CARGO_BIN_EXE_fleet")] {
            let _ = std::process::Command::new(bin)
                .arg("--version")
                .env_clear()
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    });
}

impl TestEnv {
    pub fn new() -> TestEnv {
        warm_binaries();
        let env = TestEnv {
            temp: TempDir::new().expect("tempdir"),
        };
        env.write_host_fakes();
        env
    }

    /// Dirs the host fakes need; the fakes themselves are the checked-in fixtures.
    fn write_host_fakes(&self) {
        std::fs::create_dir_all(self.temp.path().join("tmp")).expect("tmp dir");
        std::fs::create_dir_all(self.temp.path().join("op/items")).expect("op dir");
        std::fs::create_dir_all(self.temp.path().join("tailscale")).expect("tailscale dir");
    }

    /// The paths the CLI and fleetd resolve from this environment.
    pub fn paths(&self) -> fleet_orchestrator::paths::Paths {
        let vars = self.env_vars();
        fleet_orchestrator::paths::Paths::from_lookup(|k| {
            vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone())
        })
    }

    pub fn env_vars(&self) -> Vec<(String, String)> {
        let t = self.temp.path();
        let p = |s: &str| t.join(s).to_string_lossy().into_owned();
        // Stable fixture paths, not per-test scripts: the OS vets a script on its first exec, which
        // is slow under load and made fleetd's capacity probe miss the CLI's 2 s read timeout.
        let fake = |n: &str| {
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/").to_owned() + n
        };
        let mut v: Vec<(String, String)> = [
            ("FLEET_OSASCRIPT", "osascript"),
            ("FLEET_MISE_BIN", "mise"),
            ("FLEET_LSOF_BIN", "lsof"),
            ("FLEET_PMSET_BIN", "pmset"),
            ("FLEET_PS_BIN", "ps"),
            ("FLEET_ROUTE_BIN", "route"),
            ("FLEET_CAFFEINATE_BIN", "caffeinate"),
            ("FLEET_OP_BIN", "op"),
            ("FLEET_OPEN_BIN", "open"),
            ("FLEET_IOREG_BIN", "ioreg"),
            ("FLEET_OPENCODE_BIN", "opencode"),
            ("FLEET_TAILSCALE_BIN", "tailscale"),
        ]
        .into_iter()
        .map(|(k, n)| (k.to_string(), fake(n)))
        .collect();
        v.push(("FLEET_OPENCODE_HOME".into(), p("opencode-home")));
        v.push(("FLEET_OPENCODE_CONFIG_DIR".into(), p("opencode-config")));
        v.push(("TMPDIR".into(), p("tmp")));
        v.push(("FAKE_OP_DIR".into(), p("op")));
        v.push(("FAKE_TAILSCALE_DIR".into(), p("tailscale")));
        // hooks must never write badge sequences to the developer's real terminal
        v.push(("FLEET_BADGE_TTY".into(), "/dev/null".into()));
        v.push(("FLEET_TEST_HOST_LOG".into(), p("host-calls.log")));
        v.extend([
            ("HOME".into(), p("home")),
            ("FLEET_STATE_DIR".into(), p("state")),
            ("FLEET_CONFIG_DIR".into(), p("config")),
            ("FLEET_BUILDLOCK_DIR".into(), p("buildlock")),
            ("FLEET_BASH_HOME".into(), p("bash")),
            ("FLEET_CLAUDE_HOME".into(), p("claude")),
            ("FLEET_REX_BIN".into(), p("rex")),
            ("FLEET_LOG_DIR".into(), p("logs")),
        ]);
        v
    }

    /// Build a `fleet` command. The environment is cleared (`env_clear`), so PATH is
    /// dropped too; callers that spawn other programs must add PATH back with `.env`.
    pub fn fleet(&self, args: &[&str]) -> Command {
        let mut cmd = Command::cargo_bin("fleet").expect("fleet binary");
        cmd.env_clear().args(args);
        for (k, v) in self.env_vars() {
            cmd.env(k, v);
        }
        cmd
    }
}

pub struct Fleetd {
    pub child: Child,
    pub socket: std::path::PathBuf,
}

impl TestEnv {
    pub fn socket_path(&self) -> std::path::PathBuf {
        self.temp.path().join("state/fleetd.sock")
    }

    pub fn fleetd_command(&self) -> std::process::Command {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_fleetd"));
        cmd.env_clear();
        for (k, v) in self.env_vars() {
            cmd.env(k, v);
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        cmd
    }

    /// Spawn fleetd and wait until it answers `hello`.
    pub fn start_fleetd(&self) -> Fleetd {
        start_daemon(self.fleetd_command(), self.socket_path(), WAIT)
    }
}

/// Spawn a daemon and wait until it answers `hello`.
pub fn start_daemon(
    mut cmd: std::process::Command,
    socket: std::path::PathBuf,
    wait: Duration,
) -> Fleetd {
    let child = cmd.spawn().expect("spawn fleetd");
    // guarded before the wait: a panic from here on kills the daemon
    let mut daemon = Fleetd { child, socket };
    wait_ready(&mut daemon.child, &daemon.socket, wait);
    daemon
}

/// Wait until fleetd on `socket` answers `hello`. A connect is not enough: fleetd binds before
/// it migrates the store, and serves only after that. Panics when `child` exits first or
/// `wait` runs out; the caller's guard kills the daemon.
pub fn wait_ready(child: &mut Child, socket: &std::path::Path, wait: Duration) {
    let deadline = Instant::now() + wait;
    loop {
        let Err(last) = hello(socket, deadline) else {
            return;
        };
        if let Some(status) = child.try_wait().expect("try_wait") {
            let mut log = String::new();
            if let Some(mut e) = child.stderr.take() {
                let _ = e.read_to_string(&mut log);
            }
            panic!("fleetd did not start: {status} before answering hello: {log}");
        }
        assert!(
            Instant::now() < deadline,
            "fleetd did not start: no hello answer on {} within {wait:?}: {last}",
            socket.display()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// One `hello`, waiting for the reply until `deadline`.
fn hello(socket: &std::path::Path, deadline: Instant) -> std::io::Result<()> {
    let mut s = UnixStream::connect(socket)?;
    let left = deadline.saturating_duration_since(Instant::now());
    s.set_read_timeout(Some(left.max(Duration::from_millis(1))))?;
    let (major, minor) = fleet_orchestrator::protocol::PROTOCOL_VERSION;
    let line = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"hello\",\"params\":\
         {{\"client_version\":\"test\",\"protocol\":[{major},{minor}]}}}}\n"
    );
    s.write_all(line.as_bytes())?;
    let mut reply = String::new();
    BufReader::new(s).read_line(&mut reply)?;
    if reply.contains("\"result\"") {
        Ok(())
    } else {
        Err(std::io::Error::other(format!("reply: {reply:?}")))
    }
}

impl Fleetd {
    pub fn kill9(&mut self) {
        self.child.kill().expect("kill");
        self.child.wait().expect("wait");
    }

    /// SIGTERM and wait for the graceful exit (status `daemon::EXIT_SIGTERM`).
    pub fn stop(&mut self) -> ExitStatus {
        // SAFETY: plain signal to our own child.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        self.wait_exit()
    }

    pub fn wait_exit(&mut self) -> ExitStatus {
        // Not WAIT: on SIGTERM the daemon gives a stuck loop 10 s at most before it aborts it, so a
        // longer limit here would hide a loop that ignores `stop`.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(s) = self.child.try_wait().expect("try_wait") {
                return s;
            }
            assert!(Instant::now() < deadline, "fleetd did not exit");
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for Fleetd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
pub mod fake_store;

/// A spawned helper (a `--follow` CLI, say) that is killed and reaped on Drop, so a panicking
/// test never leaves it behind. Derefs to the `Child`.
pub struct ChildGuard(pub Child);

impl std::ops::Deref for ChildGuard {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for ChildGuard {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Accept one connection on a fake-daemon socket, or `None` after `timeout`: a test whose CLI
/// never connects fails fast instead of hanging until the nextest timeout. The returned stream
/// is blocking and has a read timeout.
pub fn accept_timeout(
    listener: &std::os::unix::net::UnixListener,
    timeout: Duration,
) -> Option<UnixStream> {
    listener.set_nonblocking(true).expect("nonblocking");
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((s, _)) => {
                s.set_nonblocking(false).expect("blocking");
                s.set_read_timeout(Some(timeout)).expect("read timeout");
                return Some(s);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
}

/// True while `pid` is a live process.
pub fn pid_alive(pid: u32) -> bool {
    // SAFETY: signal 0 only probes.
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

/// A `TestEnv` for the parity suite: the home, state, config, claude, logs, rex and opencode-home dirs exist; the bash home does not (see `bash_home_fixture`).
/// Fakes only: the host fakes, a fake Rex and fake opencode come from the fixtures.
pub fn parity_env() -> TestEnv {
    let env = TestEnv::new();
    for d in [
        "home",
        "state",
        "config",
        "claude",
        "logs",
        "rex",
        "opencode-home",
    ] {
        std::fs::create_dir_all(env.temp.path().join(d)).expect("parity dir");
    }
    env
}

/// Copy `tests/fixtures/bash-home/` into the env's `FLEET_BASH_HOME` (`<temp>/bash`) and return
/// that dir. Bash files are read only to fleet: tests hash this tree before and after.
pub fn bash_home_fixture(env: &TestEnv) -> std::path::PathBuf {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).expect("fixture dir");
        for e in std::fs::read_dir(from).expect("read fixture") {
            let e = e.expect("entry");
            let dest = to.join(e.file_name());
            if e.file_type().expect("type").is_dir() {
                copy(&e.path(), &dest);
            } else {
                std::fs::copy(e.path(), &dest).expect("copy fixture");
            }
        }
    }
    let to = env.temp.path().join("bash");
    copy(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bash-home"),
        &to,
    );
    to
}

/// Fake `mise` and `fleet` of a remote host, logging to `log` (and each `mise exec` to
/// `<log>.exec`). Version 9.9.9 cannot be installed: `mise exec` fails on it unless auto-install
/// is off, as the real one does. A mise config with `not toml` in it fails every `mise exec`.
/// With `$HOME/down-for` = N, the next N `fleet daemon` calls after a restart fail.
pub fn host_tools(bin: &std::path::Path, log: &std::path::Path) {
    let mise = r#"conf="$HOME/.config/mise/config.toml"
bad() { grep -q '"9\.9\.9"' "$conf" 2>/dev/null; }
if [ "$1" = exec ]; then
  grep -q 'not toml' "$conf" 2>/dev/null && { echo 'mise ERROR parse error' >&2; exit 1; }
  if bad && [ "${MISE_EXEC_AUTO_INSTALL:-1}" != 0 ]; then echo 'mise ERROR install' >&2; exit 1; fi
  shift; [ "$1" = -- ] && shift
  if [ "$1" = sh ]; then
    (shift 4; /usr/bin/perl -e '$_ = "@ARGV\n"; s/\Q$ENV{HOME}\E/~/g; syswrite STDOUT, $_' -- sh "$*") >> 'LOG.exec'
  else /usr/bin/perl -e 'syswrite STDOUT, "@ARGV\n"' -- "$@" >> 'LOG.exec'; fi
  exec "$@"
fi
/usr/bin/perl -e 'syswrite STDOUT, "@ARGV\n"' -- mise "$*" >> 'LOG'
if [ "$1" = ls ]; then
  [ -f "$HOME/ls-fails" ] && { echo 'mise ERROR ls' >&2; exit 1; }
  for v in $(cat "$HOME/installed" 2>/dev/null); do echo "github:oscarbc96/fleet  $v"; done
  exit 0
fi
if [ "$1" = install ]; then
  v=$(sed -n 's/.*oscarbc96\/fleet" = [^0-9]*\([0-9][0-9.]*\).*/\1/p' "$conf")
  if [ -f "$HOME/edit-on-install" ]; then
    for f in "$conf" "$HOME/.config/fleet/config.toml"; do echo '# mine' >> "$f"; done
  fi
  bad && { echo 'mise ERROR cannot install' >&2; exit 1; }
  [ -f "$HOME/install-fails" ] && { echo 'mise ERROR cannot install' >&2; exit 1; }
  echo "$v" >> "$HOME/installed"
  [ -f "$HOME/install-then-fail" ] && { echo 'mise ERROR hook' >&2; exit 1; }
  [ -f "$HOME/down-for" ] && cp "$HOME/down-for" "$HOME/down-left"
fi
exit 0
"#;
    let fleet = r#"[ "$*" = "ls --json" ] && { cat "$HOME/runs.json" 2>/dev/null; exit 0; }
/usr/bin/perl -e 'syswrite STDOUT, "@ARGV\n"' -- fleet "$*" >> 'LOG'
left=$(cat "$HOME/down-left" 2>/dev/null || echo 0)
if [ "$1" = daemon ] && [ "$left" -gt 0 ]; then
  echo $((left - 1)) > "$HOME/down-left"; echo 'fleetd is not running' >&2; exit 1
fi
[ "$1 $2" = "daemon restart" ] && [ -f "$HOME/down-for" ] && cp "$HOME/down-for" "$HOME/down-left"
exit 0
"#;
    for (name, body) in [("mise", mise), ("fleet", fleet)] {
        let body = body.replace("LOG", &log.display().to_string());
        script(&bin.join(name), &body);
    }
}

/// An executable shell script.
pub fn script(path: &std::path::Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}
pub mod test_pair;
