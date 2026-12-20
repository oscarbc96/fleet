//! Power and network state: `pmset` and `route` parsing, and the caffeinate holder.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;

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

/// Runs `pmset -g batt`; `(None, None)` when it cannot be read.
pub fn read_power(pmset: &Path) -> (Option<bool>, Option<f64>) {
    Command::new(pmset)
        .args(["-g", "batt"])
        .stdin(Stdio::null())
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map_or((None, None), |o| {
            parse_pmset(&String::from_utf8_lossy(&o.stdout))
        })
}

/// How long a `pmset` reading stays good: power state changes rarely, ticks run every few seconds.
pub const POWER_TTL: std::time::Duration = std::time::Duration::from_secs(30);

type PowerReading = (Option<bool>, Option<f64>);

/// A time-limited cache of one power reading.
pub struct PowerCache {
    ttl: std::time::Duration,
    last: Mutex<Option<(std::time::Instant, PowerReading)>>,
}

impl PowerCache {
    pub const fn new(ttl: std::time::Duration) -> Self {
        Self {
            ttl,
            last: Mutex::new(None),
        }
    }

    /// The cached reading, or `read()` when there is none or it is older than the ttl.
    pub fn get_at(
        &self,
        now: std::time::Instant,
        read: impl FnOnce() -> (Option<bool>, Option<f64>),
    ) -> (Option<bool>, Option<f64>) {
        let mut g = self.last.lock().expect("power cache lock");
        if let Some((at, v)) = *g
            && now.saturating_duration_since(at) < self.ttl
        {
            return v;
        }
        let v = read();
        *g = Some((now, v));
        v
    }
}

static POWER: PowerCache = PowerCache::new(POWER_TTL);

/// `read_power` through a process-wide cache of [`POWER_TTL`].
pub fn read_power_cached(pmset: &Path) -> (Option<bool>, Option<f64>) {
    POWER.get_at(std::time::Instant::now(), || read_power(pmset))
}

/// `route -n get default` exit 0 means a default route exists. `None` when `route` cannot run.
pub fn network_up(route_bin: &Path) -> Option<bool> {
    Command::new(route_bin)
        .args(["-n", "get", "default"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .ok()
        .map(|s| s.success())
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
