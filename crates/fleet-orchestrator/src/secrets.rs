//! Secret resolution: `op://` references through the 1Password CLI, a small cache, and the
//! GitHub token lookup. Resolved values never appear in errors or logs.

use std::collections::HashMap;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Why a secret could not be read. `Display` never contains a secret value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretError {
    #[error("not an op:// reference")]
    NotARef(String),
    #[error("1Password is locked")]
    Locked,
    /// Not a lock: unlocking would change nothing.
    #[error("`op` is not on fleetd's PATH")]
    OpMissing,
    #[error("secret not found: {0}")]
    Missing(String),
    #[error("secret lookup failed: {0}")]
    Io(String),
}

pub trait SecretSource: Send + Sync {
    fn read(&self, reference: &str) -> Result<String, SecretError>;
    /// Forget any cached value for `reference` so the next read asks the vault again.
    fn invalidate(&self, _reference: &str) {}
}

/// Receives the news that 1Password is locked or answering. The daemon-wide `op_locked` alert
/// implements this; `checks::Runner` and the tracker sync report locks to it, and `OpCli`
/// reports answers.
pub trait LockSink: Send + Sync {
    fn op_locked(&self);
    /// There is no `op` to run; `op_unlocked` or `op_locked` says it is back.
    fn op_missing(&self);
    /// `op` ran and answered without a lock (a value, or an error that is not a lock): clear
    /// the alert. Never called for answers that did not come from `op`.
    fn op_unlocked(&self);
}

/// Mask `op://` references and secret shapes in a line of tool output.
fn scrub(line: &str) -> String {
    let masked: Vec<String> = line
        .split(' ')
        .map(|w| {
            if w.contains("op://") {
                "[redacted]".to_string()
            } else {
                w.to_string()
            }
        })
        .collect();
    crate::redact::redact(&masked.join(" "))
}

/// The `op` CLI (`FLEET_OP_BIN` or `op`).
#[derive(Clone)]
pub struct OpCli {
    bin: PathBuf,
    /// Told when the `op` process runs and answers without a lock.
    sink: Option<std::sync::Arc<dyn LockSink>>,
    /// `op read` is killed after this long and reported as locked.
    timeout: Duration,
}

/// Said of a missing `op`, here and by the doctor of a host.
pub(crate) const OP_NOT_FOUND: &str = "`op` is not on fleetd's PATH";

/// How long `op read` may take: a prompt nobody answers must not pin a thread forever.
const OP_TIMEOUT: Duration = Duration::from_secs(30);

impl std::fmt::Debug for OpCli {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpCli").field("bin", &self.bin).finish()
    }
}

impl OpCli {
    pub fn new(bin: impl Into<PathBuf>) -> OpCli {
        OpCli {
            bin: bin.into(),
            sink: None,
            timeout: OP_TIMEOUT,
        }
    }

    /// Replace the 30 s limit on one `op read`.
    pub fn with_timeout(mut self, timeout: Duration) -> OpCli {
        self.timeout = timeout;
        self
    }

    /// Run `op read`, killing it at the timeout. `None` means it timed out.
    fn run(&self, reference: &str) -> Result<Option<std::process::Output>, SecretError> {
        let mut child = Command::new(&self.bin)
            .args(["read", "--no-newline", reference])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::NotFound => SecretError::OpMissing,
                k => SecretError::Io(format!("cannot run op: {k}")),
            })?;
        fn drain<R: Read + Send + 'static>(r: Option<R>) -> std::thread::JoinHandle<Vec<u8>> {
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                if let Some(mut r) = r {
                    let _ = r.read_to_end(&mut buf);
                }
                buf
            })
        }
        let out = drain(child.stdout.take());
        let err = drain(child.stderr.take());
        let deadline = Instant::now() + self.timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break st,
                Ok(None) if Instant::now() >= deadline => {
                    // the readers are left to finish on their own: a grandchild may keep the pipes open
                    let _ = child.kill();
                    let _ = child.wait();
                    return Ok(None);
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(e) => {
                    return Err(SecretError::Io(format!(
                        "cannot wait for op: {:?}",
                        e.kind()
                    )));
                }
            }
        };
        Ok(Some(std::process::Output {
            status,
            stdout: out.join().unwrap_or_default(),
            stderr: err.join().unwrap_or_default(),
        }))
    }

    /// Report to `sink.op_unlocked()` whenever `op` responds without a lock.
    pub fn with_sink(mut self, sink: std::sync::Arc<dyn LockSink>) -> OpCli {
        self.sink = Some(sink);
        self
    }

    fn responded(&self) {
        if let Some(s) = &self.sink {
            s.op_unlocked();
        }
    }

    pub fn from_env() -> OpCli {
        OpCli::new(std::env::var_os("FLEET_OP_BIN").unwrap_or_else(|| "op".into()))
    }
}

impl Default for OpCli {
    fn default() -> Self {
        OpCli::from_env()
    }
}

impl SecretSource for OpCli {
    fn read(&self, reference: &str) -> Result<String, SecretError> {
        if !reference.starts_with("op://") {
            // decided here, `op` never ran: no evidence about the vault
            return Err(SecretError::NotARef(scrub(reference)));
        }
        // a timeout is a prompt nobody answered: the vault is as good as locked
        let Some(out) = self.run(reference)? else {
            return Err(SecretError::Locked);
        };
        if out.status.success() {
            self.responded();
            return Ok(String::from_utf8_lossy(&out.stdout).into_owned());
        }
        let stderr = String::from_utf8_lossy(&out.stderr).to_lowercase();
        let has = |ns: &[&str]| ns.iter().any(|n| stderr.contains(n));
        if lock_message(&stderr) {
            return Err(SecretError::Locked);
        }
        self.responded();
        if has(&["isn't an item", "could not find", "no item"]) {
            return Err(SecretError::Missing(reference.to_string()));
        }
        let first = String::from_utf8_lossy(&out.stderr)
            .lines()
            .next()
            .unwrap_or("")
            .to_string();
        Err(SecretError::Io(scrub(&first)))
    }
}

/// Whether `op`'s stderr says the vault is locked.
pub(crate) fn lock_message(stderr: &str) -> bool {
    let stderr = stderr.to_lowercase();
    [
        "not currently signed in",
        "locked",
        "authorization prompt dismissed",
        "connecting to desktop app",
    ]
    .iter()
    .any(|n| stderr.contains(n))
}

enum Entry {
    Value(String),
    Locked,
}

/// Value cache over a source. Values live `ttl`; a `Locked` result lives 60 s so a locked
/// vault is asked at most once a minute. Callers that see an auth error from the service a
/// cached value belongs to call [`Cached::invalidate`] to force a fresh read.
pub struct Cached<S> {
    inner: S,
    ttl: Duration,
    locked_ttl: Duration,
    map: Mutex<HashMap<String, (Instant, Entry)>>,
    /// Reads in progress by reference: concurrent misses share one call to the source.
    flights: Mutex<HashMap<String, Arc<Flight>>>,
}

#[derive(Default)]
struct Flight {
    result: Mutex<Option<Result<String, SecretError>>>,
    done: Condvar,
}

impl<S> Cached<S> {
    pub fn new(inner: S) -> Cached<S> {
        Cached::with_ttls(inner, Duration::from_secs(600), Duration::from_secs(60))
    }

    pub fn with_ttls(inner: S, ttl: Duration, locked_ttl: Duration) -> Cached<S> {
        Cached {
            inner,
            ttl,
            locked_ttl,
            map: Mutex::new(HashMap::new()),
            flights: Mutex::new(HashMap::new()),
        }
    }

    /// Drop the cached entry for one reference (value or lock).
    pub fn invalidate(&self, reference: &str) {
        self.map.lock().unwrap().remove(reference);
    }

    /// Drop every cached entry.
    pub fn invalidate_all(&self) {
        self.map.lock().unwrap().clear();
    }
}

impl<S: SecretSource> Cached<S> {
    /// Invalidate, then read from the source: the path for a caller that got an auth error.
    pub fn reresolve(&self, reference: &str) -> Result<String, SecretError> {
        self.invalidate(reference);
        self.read(reference)
    }
}

impl<S: SecretSource> SecretSource for Cached<S> {
    fn invalidate(&self, reference: &str) {
        Cached::invalidate(self, reference);
    }

    fn read(&self, reference: &str) -> Result<String, SecretError> {
        {
            let m = self.map.lock().unwrap();
            if let Some((at, e)) = m.get(reference) {
                match e {
                    Entry::Value(v) if at.elapsed() < self.ttl => return Ok(v.clone()),
                    Entry::Locked if at.elapsed() < self.locked_ttl => {
                        return Err(SecretError::Locked);
                    }
                    _ => {}
                }
            }
        }
        // single flight: one caller asks the source, the others wait for its answer
        let (flight, leader) = {
            let mut f = self.flights.lock().unwrap();
            match f.get(reference) {
                Some(x) => (x.clone(), false),
                None => {
                    let x = Arc::new(Flight::default());
                    f.insert(reference.to_string(), x.clone());
                    (x, true)
                }
            }
        };
        if !leader {
            let mut g = flight.result.lock().unwrap();
            while g.is_none() {
                g = flight.done.wait(g).unwrap();
            }
            return g.clone().unwrap();
        }
        // answers the followers even when the source panics
        struct Finish<'a>(
            &'a Mutex<HashMap<String, Arc<Flight>>>,
            &'a str,
            Arc<Flight>,
        );
        impl Drop for Finish<'_> {
            fn drop(&mut self) {
                self.0.lock().unwrap().remove(self.1);
                let mut g = self.2.result.lock().unwrap();
                if g.is_none() {
                    *g = Some(Err(SecretError::Io("secret lookup aborted".into())));
                }
                self.2.done.notify_all();
            }
        }
        let finish = Finish(&self.flights, reference, flight.clone());
        let r = self.inner.read(reference);
        {
            let mut m = self.map.lock().unwrap();
            self.store(&mut m, reference, &r);
        }
        *flight.result.lock().unwrap() = Some(r.clone());
        drop(finish);
        r
    }
}

impl<S> Cached<S> {
    fn store(
        &self,
        m: &mut HashMap<String, (Instant, Entry)>,
        reference: &str,
        r: &Result<String, SecretError>,
    ) {
        match r {
            Ok(v) => {
                m.insert(
                    reference.to_string(),
                    (Instant::now(), Entry::Value(v.clone())),
                );
            }
            Err(SecretError::Locked) => {
                m.insert(reference.to_string(), (Instant::now(), Entry::Locked));
            }
            Err(_) => {
                m.remove(reference);
            }
        }
    }
}

fn gh_token() -> Option<String> {
    let out = Command::new(gh_bin())
        .args(["auth", "token"])
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let t = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!t.is_empty()).then_some(t)
}

/// Whether there is no `gh` to run at all (as opposed to one that fails).
pub fn gh_missing() -> bool {
    Command::new(gh_bin())
        .arg("--version")
        .stdin(Stdio::null())
        .output()
        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}

fn gh_bin() -> std::ffi::OsString {
    std::env::var_os("FLEET_GH_BIN").unwrap_or_else(|| "gh".into())
}

/// `FLEET_GITHUB_TOKEN`, else the configured `op://` reference, else `gh auth token`.
/// An error reading a configured reference is returned as is (no silent fall through).
pub fn github_token(
    src: &dyn SecretSource,
    reference: Option<&str>,
) -> Result<String, SecretError> {
    if let Ok(t) = std::env::var("FLEET_GITHUB_TOKEN")
        && !t.is_empty()
    {
        return Ok(t);
    }
    if let Some(r) = reference {
        return src.read(r);
    }
    gh_token().ok_or_else(|| SecretError::Missing("gh auth token".into()))
}
