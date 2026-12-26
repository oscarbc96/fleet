//! Auto-restart of an older fleetd, against fake daemons on temp sockets.
mod support;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::rpc::client::{ConnectError, UpgradeOpts, connect_upgrading_with};
use serde_json::{Value, json};

struct Fake {
    version: Mutex<String>,
    pid: AtomicU32,
    /// Version the daemon has after a restart.
    next_version: String,
    /// Protocol major announced; a client announcing another gets a mismatch error.
    major: u32,
    shutdowns: AtomicU32,
}

fn spawn_fake(dir: &Path, version: &str, next_version: &str, major: u32) -> (Paths, Arc<Fake>) {
    let sock = dir.join("fleetd.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let fake = Arc::new(Fake {
        version: Mutex::new(version.into()),
        pid: AtomicU32::new(100),
        next_version: next_version.into(),
        major,
        shutdowns: AtomicU32::new(0),
    });
    let f = fake.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let f = f.clone();
            std::thread::spawn(move || serve(stream, &f));
        }
    });
    let vars = [("FLEET_STATE_DIR", dir.to_string_lossy().into_owned())];
    let paths = Paths::from_lookup(|k| vars.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()));
    (paths, fake)
}

fn serve(stream: UnixStream, f: &Fake) {
    let mut w = stream.try_clone().unwrap();
    for line in BufReader::new(stream).lines().map_while(Result::ok) {
        let req: Value = serde_json::from_str(&line).unwrap();
        let id = req["id"].clone();
        let info = || {
            json!({
                "daemon_version": *f.version.lock().unwrap(),
                "protocol": [f.major, 0],
                "pid": f.pid.load(Ordering::SeqCst),
                "socket": "x",
            })
        };
        let reply = match req["method"].as_str().unwrap() {
            "hello" if req["params"]["protocol"][0] != f.major => json!({
                "jsonrpc": "2.0", "id": id,
                "error": {"code": 1005, "message": "protocol mismatch"},
            }),
            "hello" | "status" => json!({"jsonrpc": "2.0", "id": id, "result": info()}),
            "shutdown" => {
                f.shutdowns.fetch_add(1, Ordering::SeqCst);
                *f.version.lock().unwrap() = f.next_version.clone();
                f.pid.fetch_add(1, Ordering::SeqCst);
                json!({"jsonrpc": "2.0", "id": id, "result": {"pid": 100}})
            }
            _ => json!({"jsonrpc": "2.0", "id": id, "result": null}),
        };
        let _ = writeln!(w, "{reply}");
    }
}

fn opts(client: &str, enabled: bool) -> UpgradeOpts {
    UpgradeOpts {
        client_version: client.into(),
        enabled,
        wait: support::WAIT,
    }
}

#[test]
fn older_daemon_restarted_exactly_once_then_retried() {
    let dir = tempfile::tempdir().unwrap();
    let (paths, fake) = spawn_fake(dir.path(), "0.1.0", "0.2.0", 1);
    let c = connect_upgrading_with(&paths, &opts("0.2.0", true)).unwrap();
    assert_eq!(c.hello.daemon_version, "0.2.0");
    assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 1);
}

#[test]
fn restart_that_stays_old_does_not_loop() {
    let dir = tempfile::tempdir().unwrap();
    let (paths, fake) = spawn_fake(dir.path(), "0.1.0", "0.1.0", 1);
    let c = connect_upgrading_with(&paths, &opts("0.2.0", true)).unwrap();
    assert_eq!(c.hello.daemon_version, "0.1.0");
    assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 1);
}

#[test]
fn equal_or_newer_daemon_is_left_alone() {
    for daemon in ["0.2.0", "0.3.0"] {
        let dir = tempfile::tempdir().unwrap();
        let (paths, fake) = spawn_fake(dir.path(), daemon, daemon, 1);
        let c = connect_upgrading_with(&paths, &opts("0.2.0", true)).unwrap();
        assert_eq!(c.hello.daemon_version, daemon);
        assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn opt_out_never_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (paths, fake) = spawn_fake(dir.path(), "0.1.0", "0.2.0", 1);
    let c = connect_upgrading_with(&paths, &opts("0.2.0", false)).unwrap();
    assert_eq!(c.hello.daemon_version, "0.1.0");
    assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 0);
}

#[test]
fn stays_old_is_restarted_only_once_across_commands() {
    let dir = tempfile::tempdir().unwrap();
    let (paths, fake) = spawn_fake(dir.path(), "0.1.0", "0.1.0", 1);
    for _ in 0..2 {
        let c = connect_upgrading_with(&paths, &opts("0.2.0", true)).unwrap();
        assert_eq!(c.hello.daemon_version, "0.1.0");
    }
    assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 1);
}

#[test]
fn protocol_mismatch_with_older_daemon_restarts_once_and_fails_fast() {
    let dir = tempfile::tempdir().unwrap();
    // The fake keeps announcing major 2 after the restart, so the retry still mismatches.
    let (paths, fake) = spawn_fake(dir.path(), "0.1.0", "0.2.0", 2);
    let start = std::time::Instant::now();
    let r = connect_upgrading_with(&paths, &opts("0.2.0", true));
    assert!(matches!(r, Err(ConnectError::VersionMismatch { .. })));
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(fake.shutdowns.load(Ordering::SeqCst), 1);
}

#[test]
fn protocol_mismatch_with_newer_daemon_or_opt_out_does_not_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (paths, fake) = spawn_fake(dir.path(), "0.3.0", "0.3.0", 2);
    let r = connect_upgrading_with(&paths, &opts("0.2.0", true));
    assert!(matches!(r, Err(ConnectError::VersionMismatch { .. })));
    let dir2 = tempfile::tempdir().unwrap();
    let (paths2, fake2) = spawn_fake(dir2.path(), "0.1.0", "0.2.0", 2);
    let r = connect_upgrading_with(&paths2, &opts("0.2.0", false));
    assert!(matches!(r, Err(ConnectError::VersionMismatch { .. })));
    assert_eq!(
        fake.shutdowns.load(Ordering::SeqCst) + fake2.shutdowns.load(Ordering::SeqCst),
        0
    );
}

#[test]
fn no_daemon_is_down() {
    let dir = tempfile::tempdir().unwrap();
    let vars = [("FLEET_STATE_DIR", dir.path().to_string_lossy().into_owned())];
    let paths = Paths::from_lookup(|k| vars.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()));
    assert!(matches!(
        connect_upgrading_with(&paths, &opts("0.2.0", true)),
        Err(ConnectError::Down)
    ));
}
