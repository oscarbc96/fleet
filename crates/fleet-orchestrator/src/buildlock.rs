//! Machine-wide build slots shared with the bash `buildlock` (same directories and files).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, SystemTime};

use crate::clock::Clock;
use crate::config::ExecLevel;
use crate::paths::Paths;
use crate::protocol::{LockEvent, LockParams};
use crate::rpc::client::Client;
use crate::{Error, Result};

pub const SLOTS: [&str; 2] = ["buildlock.d", "buildlock.d.2"];

/// Build slot directories of a remote host: `<buildlock_dir>/hosts/<host>/slot.<i>`.
pub fn host_slot_dirs(paths: &Paths, host: &str, slots: u32) -> Vec<PathBuf> {
    let base = paths.buildlock_dir.join("hosts").join(host);
    (0..slots).map(|i| base.join(format!("slot.{i}"))).collect()
}

fn io(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

pub fn pid_alive(pid: u32) -> bool {
    let Ok(p) = i32::try_from(pid) else {
        return false;
    };
    if p <= 0 {
        return false;
    }
    // SAFETY: signal 0 only probes existence.
    let rc = unsafe { libc::kill(p, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn secs(t: SystemTime) -> i64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64),
    }
}

pub fn is_stale(dir: &Path, clock: &dyn Clock) -> bool {
    let Ok(mtime) = std::fs::metadata(dir).and_then(|m| m.modified()) else {
        return false;
    };
    let mtime = secs(mtime);
    let before_boot = mtime < clock.boot_time().as_second();
    // An empty pid is a winner between creating the file and writing it (bash `echo $$ > pid`
    // truncates first): treat it like a missing pid, as bash `lock_stale` does, so a waiter never
    // judges a fresh slot stale and moves it aside.
    let pid = std::fs::read_to_string(dir.join("pid"))
        .ok()
        .filter(|t| !t.trim().is_empty());
    match pid {
        Some(t) => match t.trim().parse::<u32>() {
            Ok(pid) => !pid_alive(pid) || before_boot,
            Err(_) => true,
        },
        None => before_boot || clock.now().as_second() - mtime > 60,
    }
}

fn write_owner(dir: &Path, cmd: &str, pid: u32) -> Result<()> {
    let short: String = cmd.chars().take(120).collect();
    // Written aside and renamed in, so `pid` is either absent or complete, never partial.
    let tmp = dir.join(format!(".pid.{pid}"));
    std::fs::write(&tmp, pid.to_string()).map_err(|e| io(dir, e))?;
    std::fs::rename(&tmp, dir.join("pid")).map_err(|e| io(dir, e))?;
    std::fs::write(dir.join("cmd"), short).map_err(|e| io(dir, e))
}

pub fn try_take(dir: &Path, cmd: &str, pid: u32, clock: &dyn Clock) -> Result<bool> {
    match std::fs::create_dir(dir) {
        Ok(()) => {
            write_owner(dir, cmd, pid)?;
            return Ok(true);
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(io(dir, e)),
    }
    if !is_stale(dir, clock) {
        return Ok(false);
    }
    reclaim(dir, cmd, pid, clock)
}

/// Replace a stale slot. Reclaiming is serialised through `<dir>.reclaim` (an atomic mkdir) and
/// the staleness is checked again under it: two waiters that both saw the same stale owner can
/// not both move a directory aside, so the second one never takes the first one's fresh slot.
fn reclaim(dir: &Path, cmd: &str, pid: u32, clock: &dyn Clock) -> Result<bool> {
    let mut lock_name = dir.as_os_str().to_owned();
    lock_name.push(".reclaim");
    let lock = PathBuf::from(lock_name);
    if std::fs::create_dir(&lock).is_err() {
        // another waiter is reclaiming; a lock left by a crashed one is cleared once old
        let old = std::fs::metadata(&lock)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > Duration::from_secs(30));
        if old {
            let _ = std::fs::remove_dir(&lock);
        }
        return Ok(false);
    }
    let taken = (|| {
        if !is_stale(dir, clock) {
            return Ok(false);
        }
        let mut name = dir.as_os_str().to_owned();
        name.push(format!(".stale.{pid}"));
        let moved = PathBuf::from(name);
        if std::fs::rename(dir, &moved).is_err() {
            return Ok(false);
        }
        let _ = std::fs::remove_dir_all(&moved);
        match std::fs::create_dir(dir) {
            Ok(()) => {
                write_owner(dir, cmd, pid)?;
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    })();
    let _ = std::fs::remove_dir(&lock);
    taken
}

pub fn release(dir: &Path, pid: u32) {
    let ours = std::fs::read_to_string(dir.join("pid"))
        .ok()
        .and_then(|t| t.trim().parse::<u32>().ok())
        == Some(pid);
    if ours {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Host of a remote run: `FLEET_HOST`, else the `host` of the run's `guard.json`.
fn remote_host() -> String {
    std::env::var("FLEET_HOST")
        .ok()
        .filter(|h| !h.is_empty())
        .or_else(|| {
            let run = std::env::var("FLEET_RUN").ok()?;
            let t = std::fs::read_to_string(PathBuf::from(run).join("guard.json")).ok()?;
            let v: serde_json::Value = serde_json::from_str(&t).ok()?;
            v["host"].as_str().map(str::to_owned)
        })
        .unwrap_or_else(|| "host".into())
}

/// Exec level that forbids local builds for the current run, if any.
pub fn refusal() -> Option<ExecLevel> {
    refusal_with(|k| std::env::var(k).ok())
}

pub fn refusal_with(get: impl Fn(&str) -> Option<String>) -> Option<ExecLevel> {
    let level = |s: &str| match s {
        "light" => Some(ExecLevel::Light),
        "ci" => Some(ExecLevel::Ci),
        "remote" => Some(ExecLevel::Remote),
        _ => None,
    };
    if let Some(run) = get("FLEET_RUN").filter(|r| !r.is_empty()) {
        let run = PathBuf::from(run);
        if let Ok(t) = std::fs::read_to_string(run.join("guard.json"))
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
        {
            return v["exec"].as_str().and_then(level);
        }
        if let Ok(t) = std::fs::read_to_string(run.join("meta.json"))
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
        {
            // The run's meta decides; an env override cannot undo it.
            return (v["light"] == serde_json::Value::Bool(true)).then_some(ExecLevel::Light);
        }
        // A run dir without either file falls through to the environment, like bash.
    }
    if get("FLEET_LIGHT").as_deref() == Some("1") {
        return Some(ExecLevel::Light);
    }
    get("FLEET_EXEC").as_deref().and_then(level)
}

static SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_signal(sig: libc::c_int) {
    SIGNAL.store(sig, Ordering::SeqCst);
}

const RPC_TIMEOUT: Duration = Duration::from_secs(2);

/// Best effort: fleetd down, slow or hung is ignored. The call runs on a detached thread and is
/// abandoned after 2 s, so this never depends on the client having its own timeout.
fn notify(paths: &Paths, event: LockEvent, slot: u32, pid: u32, cmd: &str) {
    // After one unanswered event fleetd is down or hung: do not pay up to 2 s again per event.
    if UNRESPONSIVE.load(Ordering::SeqCst) {
        return;
    }
    let paths = paths.clone();
    let params = LockParams {
        event,
        slot,
        pid,
        run_dir: std::env::var("FLEET_RUN").ok().filter(|r| !r.is_empty()),
        cmd: Some(cmd.chars().take(120).collect()),
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let answered = Client::connect(&paths)
            .ok()
            .is_some_and(|mut c| c.call::<_, serde_json::Value>("lock", &params).is_ok());
        let _ = tx.send(answered);
    });
    // The client's own read timeout is also 2 s, so a hung fleetd often reports a failed call
    // just before `recv_timeout` expires: any notify that did not get an answer counts.
    if rx.recv_timeout(RPC_TIMEOUT) != Ok(true) {
        UNRESPONSIVE.store(true, Ordering::SeqCst);
    }
}

static UNRESPONSIVE: AtomicBool = AtomicBool::new(false);

struct Held {
    dir: PathBuf,
    idx: u32,
    pid: u32,
}

impl Drop for Held {
    fn drop(&mut self) {
        release(&self.dir, self.pid);
    }
}

/// Take a slot (waiting while both are busy), run `argv` under the build caps, return its exit code.
pub fn run_locked(paths: &Paths, argv: &[String], clock: &dyn Clock) -> Result<i32> {
    if let Some(exec) = refusal() {
        let reason = if exec == ExecLevel::Remote {
            crate::guard::remote_deny_reason(&remote_host())
        } else {
            crate::guard::exec_deny_reason(exec)
        };
        eprintln!("fleet lock: {reason}");
        return Ok(3);
    }
    if argv.is_empty() {
        return Err(Error::Other("fleet lock: no command".into()));
    }
    let pid = std::process::id();
    let cmd = argv.join(" ");
    std::fs::create_dir_all(&paths.buildlock_dir).map_err(|e| io(&paths.buildlock_dir, e))?;
    let retry = std::env::var("FLEET_LOCK_RETRY_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(Duration::from_secs(15), Duration::from_millis);
    let held = loop {
        let mut got = None;
        for (idx, name) in SLOTS.iter().enumerate() {
            let dir = paths.buildlock_dir.join(name);
            if try_take(&dir, &cmd, pid, clock)? {
                got = Some(Held {
                    dir,
                    idx: idx as u32,
                    pid,
                });
                break;
            }
        }
        if let Some(h) = got {
            break h;
        }
        let cmds: Vec<String> = SLOTS
            .iter()
            .map(|n| {
                std::fs::read_to_string(paths.buildlock_dir.join(n).join("cmd"))
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            })
            .collect();
        eprintln!("fleet lock: both slots busy ({};{})", cmds[0], cmds[1]);
        std::thread::sleep(retry);
    };
    SIGNAL.store(0, Ordering::SeqCst);
    // SAFETY: the handler only stores into an atomic. Installed before the RPC so a signal
    // during the notify still reaches the child once it runs.
    unsafe {
        libc::signal(libc::SIGINT, on_signal as *const () as usize);
        libc::signal(libc::SIGTERM, on_signal as *const () as usize);
    }
    notify(paths, LockEvent::Acquire, held.idx, pid, &cmd);

    let goflags = match std::env::var("GOFLAGS") {
        Ok(v) if !v.is_empty() => format!("{v} -p=4"),
        _ => "-p=4".to_string(),
    };
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .env("GOFLAGS", goflags)
        .env("GOMAXPROCS", "4")
        .env("CARGO_BUILD_JOBS", "4")
        .spawn()
        .map_err(|e| io(Path::new(&argv[0]), e))?;
    let code = loop {
        let sig = SIGNAL.swap(0, Ordering::SeqCst);
        if sig != 0 {
            // SAFETY: forwarding to our own child.
            unsafe { libc::kill(child.id() as i32, sig) };
        }
        match child.try_wait() {
            Ok(Some(st)) => {
                use std::os::unix::process::ExitStatusExt;
                break st.code().unwrap_or_else(|| 128 + st.signal().unwrap_or(0));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => return Err(io(Path::new(&argv[0]), e)),
        }
    };
    notify(paths, LockEvent::Release, held.idx, pid, &cmd);
    Ok(code)
}
