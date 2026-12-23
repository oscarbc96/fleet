//! Tailnet identity of link peers, from the Tailscale CLI. Every failure is an error: a peer
//! that cannot be identified never matches.

use std::ffi::OsString;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use tokio::process::Command;

use crate::{Error, Result};

/// Where the CLI lives when the macOS app did not put it on PATH.
const MACOS_APP_BIN: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";

const TIMEOUT: Duration = Duration::from_secs(5);

#[async_trait]
pub trait Tailnet: Send + Sync {
    /// This machine's Tailscale addresses.
    async fn ips(&self) -> Result<Vec<IpAddr>>;
    /// The full tailnet name of the node behind `peer`.
    async fn whois(&self, peer: SocketAddr) -> Result<String>;
}

/// The `tailscale` CLI: `FLEET_TAILSCALE_BIN`, then PATH, then the macOS app.
pub struct TailscaleCli;

fn binary() -> PathBuf {
    if let Some(bin) = std::env::var_os("FLEET_TAILSCALE_BIN").filter(|b| !b.is_empty()) {
        return bin.into();
    }
    let path: OsString = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        // a relative entry would run whatever sits in the working directory
        .filter(|d| d.is_absolute())
        .map(|d| d.join("tailscale"))
        .find(|c| c.is_file())
        .unwrap_or_else(|| MACOS_APP_BIN.into())
}

/// Stdout of one CLI call. `what` names the call in errors.
async fn run(what: &str, args: &[&str]) -> Result<Vec<u8>> {
    let fail = |why: String| Error::Other(format!("tailscale {what}: {why}"));
    let mut cmd = Command::new(binary());
    cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
    let out = tokio::time::timeout(TIMEOUT, cmd.output())
        .await
        .map_err(|_| fail("timed out".into()))?
        .map_err(|e| fail(format!("cannot run: {}", e.kind())))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let first: String = stderr
            .lines()
            .next()
            .unwrap_or("")
            .chars()
            .take(200)
            .collect();
        return Err(fail(format!("{}: {first}", out.status)));
    }
    Ok(out.stdout)
}

#[derive(Deserialize)]
struct Whois {
    #[serde(rename = "Node")]
    node: Node,
}

#[derive(Deserialize)]
struct Node {
    #[serde(rename = "Name")]
    name: String,
}

#[async_trait]
impl Tailnet for TailscaleCli {
    async fn ips(&self) -> Result<Vec<IpAddr>> {
        let out = run("ip", &["ip"]).await?;
        let bad = || Error::Other("tailscale ip: unexpected output".into());
        let ips = String::from_utf8_lossy(&out)
            .lines()
            .map(|l| l.trim().parse().map_err(|_| bad()))
            .collect::<Result<Vec<IpAddr>>>()?;
        if ips.is_empty() {
            return Err(bad());
        }
        Ok(ips)
    }

    async fn whois(&self, peer: SocketAddr) -> Result<String> {
        let out = run("whois", &["whois", "--json", &peer.to_string()]).await?;
        serde_json::from_slice::<Whois>(&out)
            .ok()
            .map(|w| w.node.name)
            .filter(|n| !n.is_empty())
            .ok_or_else(|| Error::Other("tailscale whois: unexpected output".into()))
    }
}

/// In `100.64.0.0/10` or `fd7a:115c:a1e0::/48`, the ranges Tailscale assigns from.
fn in_tailscale_range(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            a == 100 && (64..128).contains(&b)
        }
        IpAddr::V6(v6) => v6.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
    }
}

/// The address the coordinator listens on: `bind` if it is one of `own`, else our own address
/// (IPv4 first). Never a wildcard, loopback or LAN address.
pub fn bind_addr(own: &[IpAddr], bind: Option<&str>, port: u16) -> Result<SocketAddr> {
    let mut ours = own.iter().copied().filter(in_tailscale_range);
    let ip = match bind {
        Some(b) => {
            let want = b.parse::<IpAddr>().ok();
            ours.find(|ip| Some(*ip) == want).ok_or_else(|| {
                Error::Other(format!(
                    "hub.bind: {b} is not a Tailscale address of this machine"
                ))
            })?
        }
        None => ours
            // false sorts first: any IPv4 beats IPv6
            .min_by_key(IpAddr::is_ipv6)
            .ok_or_else(|| {
                Error::Other("hub.bind: this machine has no Tailscale address".into())
            })?,
    };
    Ok(SocketAddr::new(ip, port))
}

/// Whether a `whois` name is the configured node: the full name, ignoring ASCII case and one
/// trailing dot. A short name never matches.
pub fn same_node(whois: &str, configured: &str) -> bool {
    let bare = |n: &str| n.strip_suffix('.').unwrap_or(n).to_ascii_lowercase();
    let (a, b) = (bare(whois), bare(configured));
    !a.is_empty() && a == b
}
