//! Machine-wide build slots shared with the bash `buildlock` (same directories and files).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant, SystemTime};

use crate::clock::Clock;
use crate::config::ExecLevel;
use crate::paths::Paths;
use crate::protocol::{LockEvent, LockParams};
use crate::rpc::client::Client;
use crate::{Error, Result};

pub const SLOTS: [&str; 2] = ["buildlock.d", "buildlock.d.2"];

/// Waiters for `SLOTS`, one file each. Only `fleet lock` uses it: the bash `buildlock` takes a
/// free slot without queueing.
const QUEUE: &str = "buildlock.queue";
/// How often a waiter renews its file, also when it polls less often.
const RENEW: Duration = Duration::from_secs(5);
/// A waiter file not renewed for this long is left over: its pid may be alive again as another
/// process.
const EXPIRED_SECS: u64 = 30;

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

/// Whether `try_take` could get this slot now.
fn is_free(dir: &Path, clock: &dyn Clock) -> bool {
    !dir.exists() || is_stale(dir, clock)
}

/// This process's place in the queue: a file `<enqueue ns>-<pid>` holding the pid and command,
/// renewed while waiting and removed on drop.
struct Waiter {
    file: PathBuf,
    key: (u128, u32),
    text: String,
}

impl Waiter {
    fn join(queue: &Path, cmd: &str, pid: u32, clock: &dyn Clock) -> Self {
        let at = u128::try_from(clock.now().as_nanosecond()).unwrap_or(0);
        let short: String = cmd.chars().take(120).collect();
        let me = Self {
            // zero padded, so a plain `ls` shows the order
            file: queue.join(format!("{at:020}-{pid}")),
            key: (at, pid),
            text: format!("{pid}\n{short}\n"),
        };
        me.renew();
        me
    }

    /// Write the file again: a fresh mtime shows that this process still waits. If another waiter
    /// dropped the file (this one slept too long), the same key keeps the place.
    fn renew(&self) {
        if let Some(queue) = self.file.parent() {
            let _ = std::fs::create_dir_all(queue);
        }
        if std::fs::write(&self.file, &self.text).is_err() {
            let _ = std::fs::remove_file(&self.file);
        }
    }

    /// How many live waiters are ahead, and how many there are in all. `None` when the queue
    /// cannot be used: the caller then competes for a slot without an order.
    fn place(&self, clock: &dyn Clock) -> Option<(usize, usize)> {
        self.renew();
        let keys = live_waiters(self.file.parent()?, clock).ok()?;
        keys.contains(&self.key).then(|| {
            let ahead = keys.iter().filter(|k| **k < self.key).count();
            (ahead, keys.len())
        })
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.file);
    }
}

/// Keys of the live waiters. Files of dead processes, from before the boot or no longer
/// renewed are removed.
fn live_waiters(queue: &Path, clock: &dyn Clock) -> std::io::Result<Vec<(u128, u32)>> {
    let boot = clock.boot_time().as_second();
    let now = clock.now().as_second();
    let mut keys = Vec::new();
    for entry in std::fs::read_dir(queue)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(key) = name.to_str().and_then(|n| {
            let (at, pid) = n.split_once('-')?;
            Some((at.parse::<u128>().ok()?, pid.parse::<u32>().ok()?))
        }) else {
            continue;
        };
        let Ok(mtime) = entry.metadata().and_then(|m| m.modified()) else {
            continue; // left the queue since the listing
        };
        let mtime = secs(mtime);
        // the distance, so a clock set back does not keep a leftover file fresh
        let expired = now.abs_diff(mtime) > EXPIRED_SECS;
        if !pid_alive(key.1) || mtime < boot || expired {
            let _ = std::fs::remove_file(entry.path());
            continue;
        }
        keys.push(key);
    }
    Ok(keys)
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

/// Queue for a slot and take one when it is this process's turn, or return the signal that ended
/// the wait.
fn wait_for_slot(
    paths: &Paths,
    cmd: &str,
    pid: u32,
    retry: Duration,
    clock: &dyn Clock,
) -> Result<std::result::Result<Held, i32>> {
    let slots = SLOTS.map(|name| paths.buildlock_dir.join(name));
    let waiter = Waiter::join(&paths.buildlock_dir.join(QUEUE), cmd, pid, clock);
    let mut told = None;
    loop {
        let place = waiter.place(clock);
        let mut renewed = SystemTime::now();
        // Each waiter ahead has a claim on one free slot, so only the first `SLOTS.len()` can
        // ever try, and the second never takes the only free slot from the first.
        let my_turn = place.is_none_or(|(ahead, _)| {
            ahead < slots.iter().filter(|dir| is_free(dir, clock)).count()
        });
        if my_turn {
            for (idx, dir) in slots.iter().enumerate() {
                if try_take(dir, cmd, pid, clock)? {
                    return Ok(Ok(Held {
                        dir: dir.clone(),
                        idx: idx as u32,
                        pid,
                    }));
                }
            }
        }
        let ahead = place.map(|(ahead, _)| ahead);
        if told != Some(ahead) {
            told = Some(ahead);
            let cmds = slots.each_ref().map(|dir| {
                std::fs::read_to_string(dir.join("cmd"))
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            });
            let position = place.map_or(String::new(), |(ahead, all)| {
                format!(", position {} of {all}", ahead + 1)
            });
            eprintln!(
                "fleet lock: both slots busy ({};{}){position}",
                cmds[0], cmds[1]
            );
        }
        // in short steps, so a signal ends a long wait at once
        let until = Instant::now() + retry;
        loop {
            let sig = SIGNAL.load(Ordering::SeqCst);
            if sig != 0 {
                return Ok(Err(sig));
            }
            // wall clock, so it is due right after the machine slept
            if renewed.elapsed().map_or(true, |age| age >= RENEW) {
                waiter.renew();
                renewed = SystemTime::now();
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            std::thread::sleep(left.min(Duration::from_millis(50)));
        }
    }
}

/// Take a slot (waiting in order while both are busy), run `argv` under the build caps, return its exit code.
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
        .map_or(Duration::from_secs(1), Duration::from_millis);
    SIGNAL.store(0, Ordering::SeqCst);
    // SAFETY: the handler only stores into an atomic. Installed before queueing so a signal
    // while waiting still removes the waiter file, and one during the notify below still
    // reaches the child once it runs.
    unsafe {
        libc::signal(libc::SIGINT, on_signal as *const () as usize);
        libc::signal(libc::SIGTERM, on_signal as *const () as usize);
    }
    let held = match wait_for_slot(paths, &cmd, pid, retry, clock)? {
        Ok(held) => held,
        Err(sig) => return Ok(128 + sig),
    };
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
