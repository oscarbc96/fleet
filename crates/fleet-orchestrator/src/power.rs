//! Power and network state: `pmset` and `route` parsing, and the caffeinate holder.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

fn bin_from_env(var: &str, system: &str) -> PathBuf {
    std::env::var_os(var).map_or_else(|| PathBuf::from(system), PathBuf::from)
}

pub fn pmset_bin() -> PathBuf {
    bin_from_env("FLEET_PMSET_BIN", "/usr/bin/pmset")
}

pub fn route_bin() -> PathBuf {
    bin_from_env("FLEET_ROUTE_BIN", "/sbin/route")
}

pub fn caffeinate_bin() -> PathBuf {
    bin_from_env("FLEET_CAFFEINATE_BIN", "/usr/bin/caffeinate")
}

/// `pmset -g batt` text -> (on AC, battery percent). `None` = unknown.
pub fn parse_pmset(text: &str) -> (Option<bool>, Option<f64>) {
    let ac = if text.contains("'AC Power'") {
        Some(true)
    } else if text.contains("'Battery Power'") {
        Some(false)
    } else {
        None
    };
    let pct = text.lines().find_map(|l| {
        let end = l.find('%')?;
        let digits: String = l[..end]
            .chars()
            .rev()
            .take_while(|c| c.is_ascii_digit() || *c == '.')
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        digits.parse().ok()
    });
    (ac, pct)
}

/// Longest an external tool (`pmset`, `route`, `osascript`) may run before it is killed.
pub const PROBE_LIMIT: Duration = Duration::from_secs(5);

/// How long `pmset` or `route` is left alone after it hung and was killed, so that one tick's
/// many readers do not each wait out the limit.
pub const PROBE_BACKOFF: Duration = Duration::from_secs(30);

static LIMIT_MS: AtomicU64 = AtomicU64::new(PROBE_LIMIT.as_millis() as u64);
static BACKOFF_MS: AtomicU64 = AtomicU64::new(PROBE_BACKOFF.as_millis() as u64);

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Change the process-wide limit of a `pmset` or `route` run (default [`PROBE_LIMIT`]).
pub fn set_probe_limit(limit: Duration) {
    LIMIT_MS.store(millis(limit), Ordering::Relaxed);
}

/// Change the process-wide pause after a hung probe (default [`PROBE_BACKOFF`]).
pub fn set_probe_backoff(backoff: Duration) {
    BACKOFF_MS.store(millis(backoff), Ordering::Relaxed);
}

fn probe_backoff() -> Duration {
    Duration::from_millis(BACKOFF_MS.load(Ordering::Relaxed))
}

fn probe_limit() -> Duration {
    Duration::from_millis(LIMIT_MS.load(Ordering::Relaxed))
}

/// Runs `cmd` and returns its stdout. A child still running after `limit` is killed and reaped,
/// and the error is `TimedOut`.
pub(crate) fn run_limited(
    mut cmd: Command,
    limit: Duration,
) -> std::io::Result<(ExitStatus, Vec<u8>)> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    crate::doctor::wait_reading(&mut child, Some(Instant::now() + limit))
}

/// Logs a hung probe once, until it answers again.
struct HangLog {
    tool: &'static str,
    hung: AtomicBool,
}

impl HangLog {
    const fn new(tool: &'static str) -> Self {
        Self {
            tool,
            hung: AtomicBool::new(false),
        }
    }

    fn timed_out(&self) {
        if !self.hung.swap(true, Ordering::Relaxed) {
            tracing::warn!("{} timed out, keeping the last known state", self.tool);
        }
    }

    fn answered(&self) {
        if self.hung.swap(false, Ordering::Relaxed) {
            tracing::info!("{} answers again", self.tool);
        }
    }
}

static PMSET_HANG: HangLog = HangLog::new("pmset");
static ROUTE_HANG: HangLog = HangLog::new("route");
/// Set from the first `route` run that failed until one starts again.
static ROUTE_FAILING: AtomicBool = AtomicBool::new(false);

/// One `pmset -g batt`; `None` when it hung and was killed.
fn probe_power(pmset: &Path) -> Option<PowerReading> {
    let mut cmd = Command::new(pmset);
    cmd.args(["-g", "batt"]);
    match run_limited(cmd, probe_limit()) {
        Err(e) if e.kind() == ErrorKind::TimedOut => {
            PMSET_HANG.timed_out();
            None
        }
        r => {
            PMSET_HANG.answered();
            Some(match r {
                Ok((status, out)) if status.success() => {
                    parse_pmset(&String::from_utf8_lossy(&out))
                }
                _ => (None, None),
            })
        }
    }
}

/// Runs `pmset -g batt`; `(None, None)` when it cannot be read.
pub fn read_power(pmset: &Path) -> (Option<bool>, Option<f64>) {
    probe_power(pmset).unwrap_or((None, None))
}

/// How long a `pmset` reading stays good: power state changes rarely, ticks run every few seconds.
/// Overridden by `power.cache_ttl` through [`set_power_ttl`].
pub const POWER_TTL: std::time::Duration = std::time::Duration::from_secs(30);

type PowerReading = (Option<bool>, Option<f64>);

/// A time-limited cache of one probe's answer. The lock is never held while a read runs, and only
/// one caller reads at a time. What the others do meanwhile depends on the cache: they get the
/// cached (stale) value at once ([`Self::new`]), so a hung tool cannot stall anything but the
/// caller that started the read; or they wait for that read and take its answer
/// ([`Self::joining`]), for at most the probe limit plus a margin. A read that gave no answer
/// (the tool hung) is not tried again until the back off ([`PROBE_BACKOFF`]) is over.
pub struct ProbeCache<T> {
    ttl_ms: AtomicU64,
    /// Whether callers wait for the read in flight.
    join: bool,
    state: Mutex<CacheState<T>>,
    /// Signalled when a read ends.
    read_over: Condvar,
}

/// The cache of the power reading.
pub type PowerCache = ProbeCache<PowerReading>;

struct CacheState<T> {
    last: Option<(Instant, T)>,
    in_flight: bool,
    /// Reads that ended, so a waiter can tell its read from the next one.
    ended: u64,
    /// Callers that went to wait for another's read.
    joins: u64,
    hung_at: Option<Instant>,
}

/// Clears `in_flight` and wakes the waiters when the read ends, also on a panic.
struct FlightGuard<'a, T>(&'a ProbeCache<T>);

impl<T> Drop for FlightGuard<'_, T> {
    fn drop(&mut self) {
        if let Ok(mut g) = self.0.state.lock() {
            g.in_flight = false;
            g.ended = g.ended.wrapping_add(1);
        }
        self.0.read_over.notify_all();
    }
}

/// How much longer than the probe limit a caller waits for another's read.
const JOIN_MARGIN: Duration = Duration::from_secs(1);

impl<T: Copy + Default> ProbeCache<T> {
    pub const fn new(ttl: Duration) -> Self {
        Self::with_join(ttl, false)
    }

    /// A cache whose callers wait for the read in flight instead of taking the cached value.
    pub const fn joining(ttl: Duration) -> Self {
        Self::with_join(ttl, true)
    }

    const fn with_join(ttl: Duration, join: bool) -> Self {
        Self {
            ttl_ms: AtomicU64::new(ttl.as_millis() as u64),
            join,
            state: Mutex::new(CacheState {
                last: None,
                in_flight: false,
                ended: 0,
                joins: 0,
                hung_at: None,
            }),
            read_over: Condvar::new(),
        }
    }

    /// Change how long a reading stays good.
    pub fn set_ttl(&self, ttl: Duration) {
        self.ttl_ms.store(millis(ttl), Ordering::Relaxed);
    }

    /// How many callers went to wait for another's read. Once one is counted it is waiting:
    /// the count and the wait are under one lock.
    fn joins(&self) -> u64 {
        self.state.lock().expect("probe cache lock").joins
    }

    /// The last reading, however old (the default before the first).
    pub fn peek(&self) -> T {
        self.state
            .lock()
            .expect("probe cache lock")
            .last
            .map_or_else(T::default, |(_, v)| v)
    }

    /// The cached reading, or `read()` when there is none or it is older than the ttl. While
    /// another caller's read is in flight this one returns the last reading, at once or after
    /// joining that read.
    pub fn get_at(&self, now: Instant, read: impl FnOnce() -> T) -> T {
        self.refresh_at(now, || Some(read()))
    }

    /// [`Self::get_at`] with a read that may give no answer (`None`): the last reading is then
    /// returned, and no read is made until the back off, counted from now on, is over.
    fn refresh_at(&self, now: Instant, read: impl FnOnce() -> Option<T>) -> T {
        {
            let mut g = self.state.lock().expect("probe cache lock");
            let ttl = Duration::from_millis(self.ttl_ms.load(Ordering::Relaxed));
            let fresh = g
                .last
                .is_some_and(|(at, _)| now.saturating_duration_since(at) < ttl);
            let backing_off = g.hung_at.is_some_and(|at| at.elapsed() < probe_backoff());
            if !fresh && !backing_off && g.in_flight && self.join {
                let joined = g.ended;
                g.joins += 1;
                g = self
                    .read_over
                    .wait_timeout_while(g, probe_limit() + JOIN_MARGIN, |s| s.ended == joined)
                    .expect("probe cache lock")
                    .0;
                return g.last.map_or_else(T::default, |(_, v)| v);
            }
            if fresh || backing_off || g.in_flight {
                return g.last.map_or_else(T::default, |(_, v)| v);
            }
            g.in_flight = true;
        }
        let guard = FlightGuard(self);
        let v = read();
        {
            let mut g = self.state.lock().expect("probe cache lock");
            // the read is over: a hung child is killed by now
            g.hung_at = v.is_none().then(Instant::now);
            if let Some(v) = v {
                g.last = Some((now, v));
            }
        }
        drop(guard);
        v.unwrap_or_else(|| self.peek())
    }
}

static POWER: PowerCache = PowerCache::new(POWER_TTL);

/// Set the process-wide cache lifetime (`power.cache_ttl`).
pub fn set_power_ttl(ttl: std::time::Duration) {
    POWER.set_ttl(ttl);
}

/// `read_power` through a process-wide cache (default [`POWER_TTL`]).
pub fn read_power_cached(pmset: &Path) -> (Option<bool>, Option<f64>) {
    POWER.refresh_at(Instant::now(), || probe_power(pmset))
}

/// Longest a tick waits for one `pmset` reading before it keeps the last known state.
pub const POWER_READ_TIMEOUT: Duration = PROBE_LIMIT;

/// `read_power_cached` off the runtime: the blocking read runs on the blocking pool and the
/// caller waits at most `timeout`. On a timeout the last known reading is returned; the cache's
/// in-flight mark and then its back off keep others from waiting on the hung tool.
pub async fn read_power_bounded(
    pmset: PathBuf,
    timeout: std::time::Duration,
) -> (Option<bool>, Option<f64>) {
    let job = tokio::task::spawn_blocking(move || read_power_cached(&pmset));
    match tokio::time::timeout(timeout, job).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "pmset read failed, keeping the last power state");
            POWER.peek()
        }
        Err(_) => {
            PMSET_HANG.timed_out();
            POWER.peek()
        }
    }
}

/// `route` answers, never cached between calls: callers during a run wait for its answer, and the
/// last one is kept when it hangs or cannot be started.
static ROUTE: ProbeCache<Option<bool>> = ProbeCache::joining(Duration::ZERO);

/// One `route -n get default`; `None` when it hung and was killed. A run that failed otherwise
/// repeats the last answer, with no back off.
fn probe_route(route_bin: &Path) -> Option<Option<bool>> {
    let mut cmd = Command::new(route_bin);
    cmd.args(["-n", "get", "default"]);
    match run_limited(cmd, probe_limit()) {
        Err(e) if e.kind() == ErrorKind::TimedOut => {
            ROUTE_FAILING.store(false, Ordering::Relaxed);
            ROUTE_HANG.timed_out();
            None
        }
        Err(e) => {
            let last = ROUTE.peek();
            // once a streak: a kept "offline" can hold the queue and must be visible
            if !ROUTE_FAILING.swap(true, Ordering::Relaxed) {
                let kept = match last {
                    Some(true) => "online",
                    Some(false) => "offline",
                    None => "unknown",
                };
                tracing::warn!(error = %e, "route cannot be run, keeping the last answer: {kept}");
            }
            Some(last)
        }
        Ok((status, _)) => {
            ROUTE_FAILING.store(false, Ordering::Relaxed);
            ROUTE_HANG.answered();
            Some(Some(status.success()))
        }
    }
}

/// How many [`network_up`] calls waited for another's `route` run (for tests).
#[doc(hidden)]
pub fn route_joins() -> u64 {
    ROUTE.joins()
}

/// What [`network_up`] last answered, without running `route` or waiting for a run in flight.
/// `None` before the first answer, which callers treat like any unknown state: not offline.
pub fn last_network() -> Option<bool> {
    ROUTE.peek()
}

/// `route -n get default` exit 0 means a default route exists. A call made while `route` runs
/// waits for that run. After a hang, when `route` cannot be started, or when reading it fails
/// after its start (a `try_wait` error), the last answer stands, so it is not seen as a network
/// change. `None` when there was never an answer.
pub fn network_up(route_bin: &Path) -> Option<bool> {
    ROUTE.refresh_at(Instant::now(), || probe_route(route_bin))
}

/// Keeps the machine awake (`caffeinate -i -w <fleetd pid>`) while workers run on AC power.
pub struct Caffeinate {
    bin: PathBuf,
    child: Mutex<Option<Child>>,
}

impl Default for Caffeinate {
    fn default() -> Self {
        Self::with_bin(caffeinate_bin())
    }
}

impl Caffeinate {
    pub fn with_bin(bin: PathBuf) -> Self {
        Self {
            bin,
            child: Mutex::new(None),
        }
    }

    /// Start the holder once when wanted, stop it when not. A holder that died is restarted.
    pub fn sync(&self, want: bool) {
        let mut g = self.child.lock().expect("caffeinate lock");
        if let Some(c) = g.as_mut()
            && !matches!(c.try_wait(), Ok(None))
        {
            *g = None;
        }
        match (want, g.is_some()) {
            (true, false) => {
                match Command::new(&self.bin)
                    .args(["-i", "-w", &std::process::id().to_string()])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                {
                    Ok(c) => *g = Some(c),
                    Err(e) => tracing::warn!(error = %e, "caffeinate failed to start"),
                }
            }
            (false, true) => {
                if let Some(mut c) = g.take() {
                    let _ = c.kill();
                    let _ = c.wait();
                }
            }
            _ => {}
        }
    }
}

impl Drop for Caffeinate {
    fn drop(&mut self) {
        self.sync(false);
    }
}

/// Whether the holder is wanted: enabled, on AC for sure, and at least one live worker.
pub fn caffeinate_wanted(enabled: bool, on_ac: Option<bool>, live_workers: usize) -> bool {
    enabled && on_ac == Some(true) && live_workers > 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::channel;

    #[test]
    fn a_joined_read_that_panics_wakes_the_waiter() {
        // wide: only the wake up, not the bound, may end the wait before `recv_timeout` does
        set_probe_limit(Duration::from_secs(60));
        let cache: ProbeCache<Option<bool>> = ProbeCache::joining(Duration::ZERO);
        let now = Instant::now();
        let (started, has_started) = channel();
        let (release, released) = channel::<()>();
        std::thread::scope(|s| {
            // owned here: a failed assert drops it, which ends the reader before the scope joins
            let release = release;
            let shared = &cache;
            let reader = s.spawn(move || {
                shared.get_at(now, || {
                    started.send(()).unwrap();
                    released.recv().unwrap();
                    panic!("boom")
                })
            });
            has_started.recv().unwrap();
            let (tx, rx) = channel();
            let cache = &cache;
            s.spawn(move || tx.send(cache.get_at(now, || Some(true))).unwrap());
            let t0 = Instant::now();
            while cache.joins() == 0 {
                let early = rx.try_recv();
                assert!(early.is_err(), "did not wait: {early:?}");
                assert!(t0.elapsed() < Duration::from_secs(30), "never joined");
                std::thread::yield_now();
            }
            release.send(()).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(30)), Ok(None));
            assert!(reader.join().is_err());
        });
        assert_eq!(cache.get_at(now, || Some(true)), Some(true));
    }
}
