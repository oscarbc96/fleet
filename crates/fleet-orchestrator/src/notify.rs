//! Owner notifications. Backend `rex`: attached dash consumers first, else osascript.
//! notify-rust is not used (no banner seen in the 12-19 spike).

use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use crate::events::Dashes;
use crate::power::{PROBE_LIMIT, run_limited};
use crate::{Error, Result};

/// Result of handing a NEEDS_OWNER alert to a backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handoff {
    Delivered,
    /// Nobody could be reached (no dash attached and macOS notifications off).
    Undelivered,
}

/// No local notification.
pub(crate) struct Quiet;

impl Notifier for Quiet {
    fn notify(&self, _title: &str, _body: &str) -> Result<()> {
        Ok(())
    }
}

pub trait Notifier: Send + Sync {
    fn notify(&self, title: &str, body: &str) -> Result<()>;

    /// A run needs the owner. Backends that know about dashes route there first.
    fn needs_owner(
        &self,
        _ticket: &str,
        _reason: &str,
        title: &str,
        body: &str,
    ) -> Result<Handoff> {
        self.notify(title, body).map(|()| Handoff::Delivered)
    }

    /// A worker host needs the owner.
    fn host_notice(&self, host: &str, reason: &str, title: &str, body: &str) -> Result<Handoff> {
        self.needs_owner(host, reason, title, body)
    }

    /// The run left NEEDS YOU.
    fn clear(&self, _ticket: &str, _reason: &str) -> Result<()> {
        Ok(())
    }
}

/// `osascript -e 'display notification ...'`. The binary comes from `FLEET_OSASCRIPT`.
pub struct Osascript {
    bin: PathBuf,
    limit: Duration,
}

impl Osascript {
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: bin.into(),
            limit: PROBE_LIMIT,
        }
    }

    /// Change how long `osascript` may run (default [`PROBE_LIMIT`]).
    pub fn with_limit(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    pub fn from_env() -> Self {
        Self::new(std::env::var_os("FLEET_OSASCRIPT").unwrap_or_else(|| "osascript".into()))
    }

    fn escape(s: &str) -> String {
        s.replace('\\', "\\\\").replace('"', "\\\"")
    }

    pub fn script(title: &str, body: &str) -> String {
        format!(
            "display notification \"{}\" with title \"{}\"",
            Self::escape(body),
            Self::escape(title)
        )
    }
}

impl Notifier for Osascript {
    /// A timeout counts as handed off: the banner may be on screen, and a retry would repeat it
    /// on every pass.
    fn needs_owner(
        &self,
        _ticket: &str,
        _reason: &str,
        title: &str,
        body: &str,
    ) -> Result<Handoff> {
        match self.notify(title, body) {
            Err(e @ Error::NotifyTimedOut(_)) => {
                tracing::warn!(error = %e, "taking the notification as delivered");
                Ok(Handoff::Delivered)
            }
            r => r.map(|()| Handoff::Delivered),
        }
    }

    fn notify(&self, title: &str, body: &str) -> Result<()> {
        let mut cmd = Command::new(&self.bin);
        cmd.arg("-e").arg(Self::script(title, body));
        let (status, _) = run_limited(cmd, self.limit).map_err(|source| {
            if source.kind() == ErrorKind::TimedOut {
                Error::NotifyTimedOut(self.limit)
            } else {
                Error::Io {
                    path: self.bin.clone(),
                    source,
                }
            }
        })?;
        if status.success() {
            Ok(())
        } else {
            Err(Error::Other(format!("osascript exited with {status}")))
        }
    }
}

/// Default backend: dash consumers get a `notify` event, else osascript (when `macos`).
pub struct Rex {
    dashes: Arc<Dashes>,
    fallback: Osascript,
    macos: bool,
}

impl Rex {
    pub fn new(dashes: Arc<Dashes>, fallback: Osascript, macos: bool) -> Self {
        Self {
            dashes,
            fallback,
            macos,
        }
    }

    fn dash_notify(ticket: &str, reason: &str, state: &str) -> serde_json::Value {
        serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notify",
            "params": {"ticket": ticket, "reason": reason, "state": state},
        })
    }
}

impl Notifier for Rex {
    fn notify(&self, title: &str, body: &str) -> Result<()> {
        if self.macos {
            self.fallback.notify(title, body)
        } else {
            Ok(())
        }
    }

    fn needs_owner(&self, ticket: &str, reason: &str, title: &str, body: &str) -> Result<Handoff> {
        if self
            .dashes
            .send(&Self::dash_notify(ticket, reason, "blocked"))
            > 0
        {
            return Ok(Handoff::Delivered);
        }
        if !self.macos {
            return Ok(Handoff::Undelivered);
        }
        self.fallback.needs_owner(ticket, reason, title, body)
    }

    /// The dash shows the host from its own list, so the screen is told as well.
    fn host_notice(&self, host: &str, reason: &str, title: &str, body: &str) -> Result<Handoff> {
        let dashes = self
            .dashes
            .send(&Self::dash_notify(host, reason, "blocked"));
        if self.macos {
            return self.fallback.host_notice(host, reason, title, body);
        }
        Ok(if dashes > 0 {
            Handoff::Delivered
        } else {
            Handoff::Undelivered
        })
    }

    fn clear(&self, ticket: &str, reason: &str) -> Result<()> {
        self.dashes
            .send(&Self::dash_notify(ticket, reason, "clear"));
        Ok(())
    }
}

/// Test notifier: appends `title | body` lines to the file named by `FLEET_TEST_NOTIFY_LOG`.
pub struct RecordingNotifier {
    path: Option<PathBuf>,
}

impl RecordingNotifier {
    pub fn new() -> Self {
        Self {
            path: std::env::var_os("FLEET_TEST_NOTIFY_LOG").map(PathBuf::from),
        }
    }

    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            path: Some(path.into()),
        }
    }
}

impl Default for RecordingNotifier {
    fn default() -> Self {
        Self::new()
    }
}

impl Notifier for RecordingNotifier {
    fn notify(&self, title: &str, body: &str) -> Result<()> {
        let Some(path) = self.path.clone() else {
            return Err(Error::Other("FLEET_TEST_NOTIFY_LOG not set".into()));
        };
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|source| Error::Io {
                path: path.clone(),
                source,
            })?;
        writeln!(f, "{title} | {body}").map_err(|source| Error::Io { path, source })
    }
}
