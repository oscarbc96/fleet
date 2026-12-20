//! Cached host samples: the queue reads them, a daemon task refreshes them. The queue never
//! blocks on a host.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;

use super::RemoteHost;
use crate::clock::Clock;
use crate::config::HostCfg;
use crate::probe::SystemSample;

/// A sample older than this reads as stale (`Unknown`) until the next refresh round.
///
/// The daemon refreshes every 60 s and stamps a sample when its round finishes, so a 60 s
/// threshold would let a healthy host read `Unknown` for part of each cycle (and rewrite the
/// waiting reasons of its runs). Two rounds keep "refreshed every minute" true while a host
/// that stops answering still goes stale within two minutes.
pub const STALE_SECS: i64 = 120;

/// Longest one host sample may take before the host is recorded `Unreachable("timeout")`.
pub const SAMPLE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub enum HostState {
    /// Never sampled, or the last good sample is stale.
    Unknown,
    Unreachable(String),
    Up(SystemSample, Timestamp),
}

pub trait HostProbe: Send + Sync {
    fn get(&self, host: &str) -> HostState;
}

/// Probe for callers with no remote hosts: every host is `Unknown`.
pub struct NoHosts;

impl HostProbe for NoHosts {
    fn get(&self, _host: &str) -> HostState {
        HostState::Unknown
    }
}

pub struct HostCache {
    clock: Arc<dyn Clock>,
    entries: Mutex<HashMap<String, HostState>>,
    timeout: Duration,
}

impl HostCache {
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        HostCache {
            clock,
            entries: Mutex::new(HashMap::new()),
            timeout: SAMPLE_TIMEOUT,
        }
    }

    /// Per-host sample timeout (default [`SAMPLE_TIMEOUT`]).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Stores a state for `host` (the sampler's result, or a test's).
    pub fn put(&self, host: &str, state: HostState) {
        self.entries
            .lock()
            .expect("host cache lock")
            .insert(host.to_owned(), state);
    }

    fn is_fresh(&self, state: &HostState) -> bool {
        match state {
            HostState::Up(_, at) => self.clock.now().duration_since(*at).as_secs() <= STALE_SECS,
            _ => true,
        }
    }

    /// Samples every host, each on its own thread with its own timeout, and stores each result
    /// as it completes: a hung host cannot delay the others. Blocking: call under
    /// `spawn_blocking`; returns within about the timeout.
    pub fn refresh_all(&self, hosts: &[HostCfg], rex_bin: &Path) {
        std::thread::scope(|s| {
            for h in hosts {
                s.spawn(move || {
                    let state = match RemoteHost::new(h, rex_bin).sample_within(self.timeout) {
                        Ok(sample) => HostState::Up(sample, self.clock.now()),
                        Err(e) => HostState::Unreachable(e.to_string()),
                    };
                    self.put(&h.name, state);
                });
            }
        });
    }
}

impl HostProbe for HostCache {
    fn get(&self, host: &str) -> HostState {
        let g = self.entries.lock().expect("host cache lock");
        match g.get(host) {
            Some(s) if self.is_fresh(s) => s.clone(),
            _ => HostState::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;

    #[test]
    fn stale_up_reads_unknown() {
        let clock = Arc::new(FakeClock::new(
            Timestamp::from_second(1_800_000_000).unwrap(),
        ));
        let cache = HostCache::new(clock.clone());
        let at = clock.now();
        cache.put("vm", HostState::Up(SystemSample::default(), at));
        assert!(matches!(cache.get("vm"), HostState::Up(..)));
        clock.advance(std::time::Duration::from_secs(STALE_SECS as u64 + 1));
        assert!(matches!(cache.get("vm"), HostState::Unknown));
        assert!(matches!(cache.get("other"), HostState::Unknown));
    }

    #[test]
    fn unreachable_is_kept() {
        let clock = Arc::new(FakeClock::new(
            Timestamp::from_second(1_800_000_000).unwrap(),
        ));
        let cache = HostCache::new(clock);
        cache.put("vm", HostState::Unreachable("x".into()));
        assert!(matches!(cache.get("vm"), HostState::Unreachable(_)));
    }
}
