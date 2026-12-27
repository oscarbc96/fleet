//! Blocking client: no runtime needed, so short CLI commands stay fast.
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::paths::Paths;
use crate::protocol::*;

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("fleetd not running")]
    Down,
    #[error("restart fleetd (daemon: {daemon})")]
    VersionMismatch { daemon: String },
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("io: {0}")]
    Io(std::io::Error),
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error("timed out waiting for fleetd")]
    Timeout,
    #[error("bad reply: {0}")]
    BadReply(String),
}

impl From<std::io::Error> for ClientError {
    fn from(e: std::io::Error) -> Self {
        use std::io::ErrorKind::{TimedOut, WouldBlock};
        match e.kind() {
            WouldBlock | TimedOut => ClientError::Timeout,
            _ => ClientError::Io(e),
        }
    }
}

/// First protocol whose daemon knows manager names.
const NAMES_PROTOCOL: (u32, u32) = (1, 7);

/// Default connect deadline and read/write timeout.
pub const DEFAULT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

pub struct Client {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    next_id: u64,
    pub hello: HelloResult,
}

/// Protocol the client announces; `FLEET_TEST_PROTOCOL=major.minor` overrides it in debug builds only.
fn client_protocol() -> (u32, u32) {
    if !cfg!(debug_assertions) {
        return PROTOCOL_VERSION;
    }
    std::env::var("FLEET_TEST_PROTOCOL")
        .ok()
        .and_then(|v| {
            let (a, b) = v.split_once('.')?;
            Some((a.parse().ok()?, b.parse().ok()?))
        })
        .unwrap_or(PROTOCOL_VERSION)
}

impl Client {
    /// Connect without the `hello` handshake. Only the stable methods (`status`, `shutdown`)
    /// may be called on such a connection, which works across protocol majors.
    pub fn connect_raw(paths: &Paths) -> Result<Client, ConnectError> {
        let path = paths.socket_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(UnixStream::connect(path));
        });
        let stream = match rx.recv_timeout(DEFAULT_TIMEOUT) {
            Ok(Ok(s)) => s,
            // no socket, or nobody listening on it: fleetd is not running
            Ok(Err(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                return Err(ConnectError::Down);
            }
            Ok(Err(e)) => return Err(ConnectError::Other(format!("fleetd socket: {e}"))),
            Err(_) => return Err(ConnectError::Other("fleetd socket: timed out".into())),
        };
        let _ = stream.set_read_timeout(Some(DEFAULT_TIMEOUT));
        let _ = stream.set_write_timeout(Some(DEFAULT_TIMEOUT));
        let writer = stream
            .try_clone()
            .map_err(|e| ConnectError::Other(e.to_string()))?;
        Ok(Client {
            reader: BufReader::new(stream),
            writer,
            next_id: 1,
            hello: HelloResult {
                daemon_version: String::new(),
                protocol: (0, 0),
                pid: 0,
                socket: String::new(),
            },
        })
    }

    /// Refuse a manager name a daemon from before named managers would drop without a word.
    pub fn require_names(&self, name: Option<&str>) -> Result<(), String> {
        let (major, minor) = self.hello.protocol;
        match name {
            Some(n) if n != crate::manager::DEFAULT && (major, minor) < NAMES_PROTOCOL => {
                Err(format!(
                    "manager {n}: fleetd is too old (protocol {major}.{minor}, needs {}.{}); {}",
                    NAMES_PROTOCOL.0,
                    NAMES_PROTOCOL.1,
                    crate::hints::restart_fleetd()
                ))
            }
            _ => Ok(()),
        }
    }

    /// Override the read/write timeout (for long calls).
    pub fn with_timeout(self, t: std::time::Duration) -> Client {
        let _ = self.writer.set_read_timeout(Some(t));
        let _ = self.writer.set_write_timeout(Some(t));
        self
    }

    /// Subscribers block on reads for as long as the stream lives: drop the read timeout.
    pub fn clear_read_timeout(&self) {
        let _ = self.writer.set_read_timeout(None);
    }

    pub fn connect(paths: &Paths) -> Result<Client, ConnectError> {
        let mut c = Client::connect_raw(paths)?;
        let params = HelloParams {
            client_version: env!("CARGO_PKG_VERSION").into(),
            protocol: client_protocol(),
        };
        match c.call::<_, HelloResult>("hello", &params) {
            Ok(h) => {
                c.hello = h;
                Ok(c)
            }
            Err(ClientError::Rpc(e)) if e.code == ERR_VERSION_MISMATCH => {
                Err(ConnectError::VersionMismatch { daemon: e.message })
            }
            Err(e) => Err(ConnectError::Other(e.to_string())),
        }
    }

    /// The connected socket, for callers that take over the stream after `hello` (subscribers).
    /// Nothing is buffered at that point: the server answers only what was asked.
    pub fn into_stream(self) -> UnixStream {
        self.writer
    }

    pub fn call<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: &P,
    ) -> Result<R, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        let params =
            serde_json::to_value(params).map_err(|e| ClientError::BadReply(e.to_string()))?;
        let mut line = serde_json::to_string(&Request::new(id, method, params))
            .map_err(|e| ClientError::BadReply(e.to_string()))?;
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        let mut reply = String::new();
        if self.reader.read_line(&mut reply)? == 0 {
            return Err(ClientError::BadReply("connection closed".into()));
        }
        let resp: Response =
            serde_json::from_str(&reply).map_err(|e| ClientError::BadReply(e.to_string()))?;
        if let Some(e) = resp.error {
            return Err(e.into());
        }
        let value = resp.result.unwrap_or(serde_json::Value::Null);
        serde_json::from_value(value).map_err(|e| ClientError::BadReply(e.to_string()))
    }
}

/// Opt-out for the automatic restart of an older fleetd.
pub const NO_AUTO_RESTART_ENV: &str = "FLEET_NO_AUTO_RESTART";

/// How long to wait for the service manager to bring fleetd back after a restart: the old one
/// may take 17 s to shut down (`daemon::shutdown_grace` and `blocking_grace`), then the new one
/// has to start.
pub const RESTART_WAIT: std::time::Duration = std::time::Duration::from_secs(25);

/// Parse `major.minor.patch`, ignoring any `-pre` or `+build` suffix.
fn parse_semver(v: &str) -> Option<(u64, u64, u64)> {
    let core = v.trim().split(['-', '+']).next()?;
    let mut it = core.split('.');
    let out = (
        it.next()?.parse().ok()?,
        it.next()?.parse().ok()?,
        it.next()?.parse().ok()?,
    );
    it.next().is_none().then_some(out)
}

/// True only when both versions parse and `daemon` is strictly older than `client`.
pub fn daemon_is_older(daemon: &str, client: &str) -> bool {
    matches!((parse_semver(daemon), parse_semver(client)), (Some(d), Some(c)) if d < c)
}

/// Settings for `connect_upgrading_with`.
pub struct UpgradeOpts {
    pub client_version: String,
    pub enabled: bool,
    pub wait: std::time::Duration,
}

/// True when the env value turns auto-restart off: set, non-empty and not "0".
pub fn auto_restart_disabled(value: Option<&str>) -> bool {
    value.is_some_and(|v| !v.is_empty() && v != "0")
}

/// `Client::connect`, but an older fleetd is restarted once (see `connect_upgrading_with`).
/// Honours `FLEET_NO_AUTO_RESTART=1`.
pub fn connect_upgrading(paths: &Paths) -> Result<Client, ConnectError> {
    let env = std::env::var(NO_AUTO_RESTART_ENV).ok();
    connect_upgrading_with(
        paths,
        &UpgradeOpts {
            client_version: env!("CARGO_PKG_VERSION").into(),
            enabled: !auto_restart_disabled(env.as_deref()),
            wait: RESTART_WAIT,
        },
    )
}

fn marker_path(paths: &Paths) -> std::path::PathBuf {
    paths.state_dir.join("auto-restart-attempt")
}

/// Did an earlier command already try to upgrade the daemon for this client version?
fn already_attempted(paths: &Paths, client_version: &str) -> bool {
    std::fs::read_to_string(marker_path(paths))
        .ok()
        .and_then(|s| s.lines().next().map(|l| l == client_version))
        .unwrap_or(false)
}

fn record_attempt(paths: &Paths, client_version: &str) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let _ = std::fs::write(marker_path(paths), format!("{client_version}\n{now}\n"));
}

/// Connect; if the daemon is older than the client (or the protocol major differs and the
/// daemon is older), ask it to restart once, wait for a new daemon, and connect again.
/// A newer or equal daemon is never restarted. If an earlier attempt for this client version
/// left the daemon old, no further restart is tried (a marker in the state dir remembers it).
pub fn connect_upgrading_with(paths: &Paths, opts: &UpgradeOpts) -> Result<Client, ConnectError> {
    let skipped = |daemon: &str| {
        eprintln!(
            "fleetd still older: {daemon} -> {} (auto-restart already tried; restart it with `{} daemon restart`)",
            opts.client_version,
            crate::BIN_NAME
        );
    };
    let (old_version, old_pid) = match Client::connect(paths) {
        Ok(c) => {
            if !opts.enabled || !daemon_is_older(&c.hello.daemon_version, &opts.client_version) {
                return Ok(c);
            }
            if already_attempted(paths, &opts.client_version) {
                skipped(&c.hello.daemon_version);
                return Ok(c);
            }
            (c.hello.daemon_version.clone(), c.hello.pid)
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => {
            if !opts.enabled {
                return Err(e);
            }
            let mut raw = Client::connect_raw(paths)?;
            let st: HelloResult = raw
                .call("status", &serde_json::json!({}))
                .map_err(|e| ConnectError::Other(e.to_string()))?;
            if !daemon_is_older(&st.daemon_version, &opts.client_version) {
                return Err(e);
            }
            if already_attempted(paths, &opts.client_version) {
                skipped(&st.daemon_version);
                return Err(e);
            }
            (st.daemon_version, st.pid)
        }
        Err(e) => return Err(e),
    };
    record_attempt(paths, &opts.client_version);
    let mut raw = Client::connect_raw(paths)?;
    raw.call::<_, serde_json::Value>("shutdown", &ShutdownParams { restart: true })
        .map_err(|e| ConnectError::Other(e.to_string()))?;
    drop(raw);
    let deadline = std::time::Instant::now() + opts.wait;
    loop {
        match Client::connect(paths) {
            Ok(c) if c.hello.pid != old_pid => {
                if daemon_is_older(&c.hello.daemon_version, &opts.client_version) {
                    skipped(&c.hello.daemon_version);
                } else {
                    eprintln!(
                        "fleetd upgraded {old_version} -> {}",
                        c.hello.daemon_version
                    );
                }
                return Ok(c);
            }
            Err(e @ ConnectError::VersionMismatch { .. }) => {
                // A new process that still mismatches: no point waiting.
                let new_pid = Client::connect_raw(paths)
                    .ok()
                    .and_then(|mut r| {
                        r.call::<_, HelloResult>("status", &serde_json::json!({}))
                            .ok()
                    })
                    .map(|h| h.pid);
                if new_pid.is_some_and(|p| p != old_pid) {
                    return Err(e);
                }
            }
            _ => {}
        }
        if std::time::Instant::now() >= deadline {
            return Err(ConnectError::Other(
                "fleetd did not come back after restart".into(),
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_compare() {
        assert!(daemon_is_older("0.1.0", "0.1.1"));
        assert!(daemon_is_older("0.9.9", "1.0.0"));
        assert!(daemon_is_older("1.2.3-rc1", "1.2.4+b"));
        assert!(!daemon_is_older("0.1.1", "0.1.1"));
        assert!(!daemon_is_older("0.2.0", "0.1.9"));
        assert!(!daemon_is_older("10.0.0", "9.0.0"));
        assert!(!daemon_is_older("garbage", "0.1.0"));
        assert!(!daemon_is_older("0.1", "0.1.0"));
    }

    #[test]
    fn env_opt_out_parsing() {
        assert!(!auto_restart_disabled(None));
        assert!(!auto_restart_disabled(Some("")));
        assert!(!auto_restart_disabled(Some("0")));
        assert!(auto_restart_disabled(Some("1")));
        assert!(auto_restart_disabled(Some("yes")));
    }
}
