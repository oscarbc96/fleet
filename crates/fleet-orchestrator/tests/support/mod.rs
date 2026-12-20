#![allow(dead_code)]

pub mod mem_store;

use assert_cmd::Command;
use std::os::unix::net::UnixStream;
use std::process::{Child, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

pub struct TestEnv {
    pub temp: TempDir,
}

/// Run `fleetd` and `fleet-next` once, untimed, before any test starts a clock. macOS vets a
/// freshly linked binary on its first exec (about 2 s for these at a load of 12, far more
/// when many tests exec them at once), so without this the first spawn in a test pays the
/// vetting inside its deadline. Later execs, from any process, start in milliseconds.
pub fn warm_binaries() {
    static WARM: std::sync::Once = std::sync::Once::new();
    WARM.call_once(|| {
        for bin in [
            env!("CARGO_BIN_EXE_fleetd"),
            env!("CARGO_BIN_EXE_fleet-next"),
        ] {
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
            ("FLEET_ROUTE_BIN", "route"),
            ("FLEET_CAFFEINATE_BIN", "caffeinate"),
            ("FLEET_OP_BIN", "op"),
            ("FLEET_OPEN_BIN", "open"),
        ]
        .into_iter()
        .map(|(k, n)| (k.to_string(), fake(n)))
        .collect();
        v.push(("TMPDIR".into(), p("tmp")));
        v.push(("FAKE_OP_DIR".into(), p("op")));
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

    /// Build a `fleet-next` command. The environment is cleared (`env_clear`), so PATH is
    /// dropped too; callers that spawn other programs must add PATH back with `.env`.
    pub fn fleet(&self, args: &[&str]) -> Command {
        let mut cmd = Command::cargo_bin("fleet-next").expect("fleet-next binary");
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

    /// Spawn fleetd and wait until its socket answers.
    pub fn start_fleetd(&self) -> Fleetd {
        let child = self.fleetd_command().spawn().expect("spawn fleetd");
        let socket = self.socket_path();
        let deadline = Instant::now() + Duration::from_secs(10);
        while UnixStream::connect(&socket).is_err() {
            assert!(Instant::now() < deadline, "fleetd did not start");
            std::thread::sleep(Duration::from_millis(25));
        }
        Fleetd { child, socket }
    }
}

impl Fleetd {
    pub fn kill9(&mut self) {
        self.child.kill().expect("kill");
        self.child.wait().expect("wait");
    }

    /// SIGTERM and wait for a clean exit.
    pub fn stop(&mut self) -> ExitStatus {
        // SAFETY: plain signal to our own child.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        self.wait_exit()
    }

    pub fn wait_exit(&mut self) -> ExitStatus {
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
