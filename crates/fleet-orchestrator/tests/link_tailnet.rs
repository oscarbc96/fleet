//! Tailnet identity through the fake CLI. The real `tailscale` is never run.

mod support;

use std::net::{IpAddr, SocketAddr};
use std::path::Path;

use fleet_orchestrator::link::tailnet::{Tailnet, TailscaleCli, bind_addr, same_node};
use tokio::sync::{Mutex, MutexGuard};

const FAKE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/host-fakes/tailscale"
);

const WHOIS: &str = r#"{"CapMap":{},"Node":{"Name":"vm.example.ts.net.","Addresses":["100.101.102.103/32","fd7a:115c:a1e0::1/128"]},"UserProfile":{}}"#;

/// The env vars the CLI reads are process wide.
static ENV: Mutex<()> = Mutex::const_new(());

async fn fake() -> (MutexGuard<'static, ()>, tempfile::TempDir) {
    let guard = ENV.lock().await;
    let dir = tempfile::tempdir().unwrap();
    unsafe {
        std::env::set_var("FLEET_TAILSCALE_BIN", FAKE);
        std::env::set_var("FAKE_TAILSCALE_DIR", dir.path());
    }
    (guard, dir)
}

fn put(dir: &Path, name: &str, text: &str) {
    std::fs::write(dir.join(name), text).unwrap();
}

fn calls(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("calls.log")).unwrap_or_default()
}

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

fn peer() -> SocketAddr {
    "100.101.102.103:41641".parse().unwrap()
}

/// The handshake's rule: only an answer can match.
async fn is_vm(peer: SocketAddr) -> bool {
    TailscaleCli
        .whois(peer)
        .await
        .is_ok_and(|n| same_node(&n, "vm.example.ts.net"))
}

#[tokio::test]
async fn ips_reads_one_address_per_line() {
    let (_g, dir) = fake().await;
    put(dir.path(), "ip", "100.101.102.103\nfd7a:115c:a1e0::1\n");
    let ips = TailscaleCli.ips().await.unwrap();
    assert_eq!(ips, [ip("100.101.102.103"), ip("fd7a:115c:a1e0::1")]);
    assert_eq!(calls(dir.path()), "ip\n");
}

#[tokio::test]
async fn ips_garbage_or_nothing_is_an_error() {
    let (_g, dir) = fake().await;
    for text in ["", "\n", "not an address\n", "100.101.102.103\nnope\n"] {
        put(dir.path(), "ip", text);
        assert!(TailscaleCli.ips().await.is_err(), "{text:?}");
    }
}

#[tokio::test]
async fn whois_reads_node_name() {
    let (_g, dir) = fake().await;
    put(dir.path(), "whois.json", WHOIS);
    let name = TailscaleCli.whois(peer()).await.unwrap();
    assert_eq!(name, "vm.example.ts.net.");
    assert!(is_vm(peer()).await);
    let v6: SocketAddr = "[fd7a:115c:a1e0::1]:41641".parse().unwrap();
    TailscaleCli.whois(v6).await.unwrap();
    assert!(calls(dir.path()).starts_with("whois --json 100.101.102.103:41641\n"));
    assert!(calls(dir.path()).ends_with("whois --json [fd7a:115c:a1e0::1]:41641\n"));
}

#[tokio::test]
async fn whois_garbage_is_an_error() {
    let (_g, dir) = fake().await;
    for text in [
        "",
        "not json",
        "{}",
        r#"{"Node":{}}"#,
        r#"{"Node":{"Name":""}}"#,
        r#"{"Node":{"Name":7}}"#,
    ] {
        put(dir.path(), "whois.json", text);
        assert!(TailscaleCli.whois(peer()).await.is_err(), "{text:?}");
        assert!(!is_vm(peer()).await);
    }
}

#[tokio::test]
async fn whois_failed_exit_is_an_error() {
    let (_g, dir) = fake().await;
    put(dir.path(), "whois.json", WHOIS);
    put(dir.path(), "fail", "");
    assert!(TailscaleCli.whois(peer()).await.is_err());
    assert!(!is_vm(peer()).await);
}

#[tokio::test]
async fn whois_timeout_is_an_error() {
    let (_g, dir) = fake().await;
    put(dir.path(), "whois.json", WHOIS);
    put(dir.path(), "hang", "");
    let start = std::time::Instant::now();
    let err = TailscaleCli.whois(peer()).await.unwrap_err();
    assert!(err.to_string().contains("timed out"), "{err}");
    assert!(start.elapsed() < std::time::Duration::from_secs(60));
}

#[tokio::test]
async fn cli_stderr_control_characters_are_escaped() {
    let (_g, dir) = fake().await;
    put(dir.path(), "fail", "no\x1b[31m way\r\x07\nsecond line\n");
    let err = TailscaleCli.ips().await.unwrap_err().to_string();
    assert!(err.contains("no\\u{1b}[31m way\\r\\u{7}"), "{err}");
    assert!(!err.chars().any(char::is_control), "{err:?}");
}

#[test]
fn test_env_points_at_the_fake_cli() {
    let env = support::TestEnv::new();
    let vars = env.env_vars();
    let get = |k: &str| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    assert_eq!(get("FLEET_TAILSCALE_BIN").as_deref(), Some(FAKE));
    let dir = get("FAKE_TAILSCALE_DIR").unwrap();
    assert!(Path::new(&dir).starts_with(env.temp.path()));
    assert!(Path::new(&dir).is_dir());
}

fn own() -> Vec<IpAddr> {
    vec![ip("fd7a:115c:a1e0::1"), ip("100.101.102.103")]
}

#[test]
fn bind_defaults_to_own_ip() {
    assert_eq!(
        bind_addr(&own(), None, 7493).unwrap(),
        "100.101.102.103:7493".parse().unwrap()
    );
    assert_eq!(
        bind_addr(&own()[..1], None, 7493).unwrap(),
        "[fd7a:115c:a1e0::1]:7493".parse().unwrap()
    );
    assert_eq!(
        bind_addr(&own(), Some("fd7a:115c:a1e0::1"), 1).unwrap(),
        "[fd7a:115c:a1e0::1]:1".parse().unwrap()
    );
    assert!(bind_addr(&[], None, 7493).is_err());
    assert!(bind_addr(&[ip("192.168.1.10")], None, 7493).is_err());
}

#[test]
fn bind_refuses() {
    for x in [
        "0.0.0.0",
        "::",
        "127.0.0.1",
        "192.168.1.10",
        "100.64.0.9",
        "vm.example.ts.net",
    ] {
        assert_eq!(
            bind_addr(&own(), Some(x), 7493).unwrap_err().to_string(),
            format!("hub.bind: {x} is not a Tailscale address of this machine")
        );
    }
    // not even when the CLI claims it as its own
    for x in ["0.0.0.0", "::", "127.0.0.1", "192.168.1.10", "100.128.0.1"] {
        assert!(bind_addr(&[ip(x)], Some(x), 7493).is_err(), "{x}");
    }
    // just outside the two ranges
    for x in ["100.63.255.255", "fd7a:115c:a1e1::1"] {
        assert!(bind_addr(&[ip(x)], Some(x), 7493).is_err(), "{x}");
        assert!(bind_addr(&[ip(x)], None, 7493).is_err(), "{x}");
    }
}

#[test]
fn same_node_is_exact() {
    assert!(same_node("vm.example.ts.net.", "VM.example.ts.net"));
    assert!(same_node("vm.example.ts.net", "vm.example.ts.net."));
    for other in [
        "vm.other.ts.net",
        "vm",
        "vm.example.ts.net..",
        "vm.example.ts.net.evil.example.com",
        "xvm.example.ts.net",
        "",
    ] {
        assert!(!same_node("vm.example.ts.net.", other), "{other:?}");
    }
    assert!(!same_node("", ""));
    assert!(!same_node(".", ""));
}
