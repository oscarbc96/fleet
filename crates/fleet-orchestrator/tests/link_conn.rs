//! The authenticated link over loopback, with a fake tailnet and fake host keys.

mod support;

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tracing_subscriber::filter::LevelFilter;

use fleet_orchestrator::link::auth::{LinkKey, Role};
use fleet_orchestrator::link::conn::{
    Backoff, Caps, Framed, HostKeys, Inbound, KnownHost, Peer, accept, dial, listen, run_conn,
};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::rpc::server::MAX_LINE;
use fleet_orchestrator::{Error, Result};

const KEY: &str = "0123456789abcdef0123456789abcdef";
const NEXT: &str = "fedcba9876543210fedcba9876543210";
const BAD: &str = "badbadbadbadbadbadbadbadbadbadbad";
const NODE: &str = "vm.example.ts.net";

fn key(s: &str) -> LinkKey {
    LinkKey::from_secret(s).unwrap()
}

fn seam() {
    // SAFETY: nextest runs each test in its own process, before any other thread reads env.
    unsafe { std::env::set_var("FLEET_TEST_LINK_LOOPBACK", "1") };
}

struct FakeNet(Option<String>);

#[async_trait]
impl Tailnet for FakeNet {
    async fn ips(&self) -> Result<Vec<IpAddr>> {
        Ok(vec!["100.101.102.103".parse().unwrap()])
    }
    async fn whois(&self, _peer: SocketAddr) -> Result<String> {
        self.0
            .clone()
            .ok_or_else(|| Error::Other("whois failed".into()))
    }
}

fn net() -> FakeNet {
    FakeNet(Some(format!("{NODE}.")))
}

/// The host `vm` with these keys.
struct Keys(Vec<&'static str>);

#[async_trait]
impl HostKeys for Keys {
    async fn get(&self, host: &str) -> Result<Option<KnownHost>> {
        Ok((host == "vm").then(|| KnownHost {
            name: "vm".into(),
            tailnet: NODE.into(),
            keys: self.0.iter().map(|k| key(k)).collect(),
        }))
    }
}

/// Records every call. `slow` waits for `release`.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<(String, String, Value)>>,
    release: Notify,
}

#[async_trait]
impl Inbound for Recorder {
    async fn on(&self, host: &str, method: &str, params: Value) -> Result<Value> {
        self.calls
            .lock()
            .unwrap()
            .push((host.into(), method.into(), params.clone()));
        if method == "host.spawn" {
            self.release.notified().await;
        }
        Ok(json!({"echo": params}))
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    /// Capture everything this thread logs, at every level.
    fn capture() -> (Logs, tracing::subscriber::DefaultGuard) {
        let logs = Logs::default();
        let writer = logs.clone();
        let sub = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::TRACE)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        (logs, tracing::subscriber::set_default(sub))
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    fn warnings(&self) -> Vec<String> {
        self.text()
            .lines()
            .filter(|l| l.contains(" WARN "))
            .map(String::from)
            .collect()
    }
}

async fn bind() -> (TcpListener, SocketAddr) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    (l, a)
}

/// Accept one connection with `keys` and `net`.
async fn hub(
    keys: Vec<&'static str>,
    net: FakeNet,
) -> (
    SocketAddr,
    tokio::task::JoinHandle<Result<(String, Framed)>>,
) {
    let (l, addr) = bind().await;
    let task = tokio::spawn(async move {
        let (sock, _) = l.accept().await.unwrap();
        accept(sock, &Keys(keys), &net).await
    });
    (addr, task)
}

async fn connect(addr: SocketAddr, host: &str, secret: &str) -> Result<Framed> {
    dial(&addr.to_string(), host, &key(secret), &net()).await
}

/// A good link, both ends running: (worker peer, hub peer, worker inbound, hub inbound).
async fn linked() -> (Peer, Peer, Arc<Recorder>, Arc<Recorder>) {
    let (addr, task) = hub(vec![KEY], net()).await;
    let worker = connect(addr, "vm", KEY).await.unwrap();
    let (host, hub_side) = task.await.unwrap().unwrap();
    let (on_worker, on_hub) = (Arc::new(Recorder::default()), Arc::new(Recorder::default()));
    let w = run_conn(
        worker,
        "vm".into(),
        Role::Worker,
        on_worker.clone(),
        Caps::default(),
    );
    let h = run_conn(
        hub_side,
        host,
        Role::Coordinator,
        on_hub.clone(),
        Caps::default(),
    );
    (w, h, on_worker, on_hub)
}

const T: Duration = Duration::from_secs(10);

async fn wait_closed(peer: &Peer) {
    let mut closed = peer.closed();
    tokio::time::timeout(support::WAIT, closed.wait_for(|c| *c))
        .await
        .expect("connection did not close")
        .ok();
}

#[tokio::test]
async fn good_handshake_carries_calls_both_ways() {
    seam();
    let (w, h, on_worker, on_hub) = linked().await;
    let got = w.request("host.beat", json!({"n": 1}), T).await.unwrap();
    assert_eq!(got, json!({"echo": {"n": 1}}));
    let got = h.request("host.peek", json!({"n": 2}), T).await.unwrap();
    assert_eq!(got, json!({"echo": {"n": 2}}));
    assert_eq!(on_hub.calls.lock().unwrap()[0].0, "vm");
    assert_eq!(on_hub.calls.lock().unwrap()[0].1, "host.beat");
    assert_eq!(on_worker.calls.lock().unwrap()[0].1, "host.peek");
}

#[tokio::test]
async fn a_long_call_does_not_block_others() {
    seam();
    let (w, h, on_worker, _) = linked().await;
    let slow = {
        let h = h.clone();
        tokio::spawn(async move { h.request("host.spawn", json!({}), T).await })
    };
    h.request("host.peek", json!({}), T).await.unwrap();
    w.request("host.beat", json!({}), T).await.unwrap();
    on_worker.release.notify_one();
    slow.await.unwrap().unwrap();
}

#[tokio::test]
async fn request_times_out_and_close_fails_pending_calls() {
    seam();
    let (w, h, _, _) = linked().await;
    let err = h
        .request("host.spawn", json!({}), Duration::from_millis(100))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timed out"), "{err}");
    let pending = {
        let h = h.clone();
        tokio::spawn(async move { h.request("host.spawn", json!({}), T).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    h.close("test");
    assert!(pending.await.unwrap().is_err());
    assert!(h.request("host.peek", json!({}), T).await.is_err());
    wait_closed(&h).await;
    wait_closed(&w).await;
}

#[tokio::test]
async fn request_errors_say_what_is_known() {
    let err = answered(r#","error":{"code":-32000,"message":"SIDE-1 is closed"}"#)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::HostRefused(t) if t == "SIDE-1 is closed"),
        "{err:?}"
    );
    let err = answered("").await.unwrap_err();
    assert!(matches!(err, Error::HostUnclear(_)), "{err:?}");

    let (w, h, _, _) = linked().await;
    let pending = {
        let h = h.clone();
        tokio::spawn(async move { h.request("host.spawn", json!({}), T).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    h.close("test");
    let err = pending.await.unwrap().unwrap_err();
    assert!(
        matches!(&err, Error::HostUnclear(t) if t == "host.spawn: link closed"),
        "{err:?}"
    );
    // nothing is written on a connection that is already closed
    let err = h.request("host.peek", json!({}), T).await.unwrap_err();
    assert!(
        matches!(&err, Error::HostAway(t) if t == "host.peek: link closed"),
        "{err:?}"
    );
    wait_closed(&w).await;
}

#[tokio::test]
async fn requests_over_the_inflight_cap_are_refused() {
    seam();
    let (addr, task) = hub(vec![KEY], net()).await;
    let worker = connect(addr, "vm", KEY).await.unwrap();
    let (host, hub_side) = task.await.unwrap().unwrap();
    let on_worker = Arc::new(Recorder::default());
    let caps = Caps {
        inflight: 1,
        ..Caps::default()
    };
    let _w = run_conn(worker, "vm".into(), Role::Worker, on_worker.clone(), caps);
    let h = run_conn(
        hub_side,
        host,
        Role::Coordinator,
        Arc::new(Recorder::default()),
        Caps::default(),
    );
    let slow = {
        let h = h.clone();
        tokio::spawn(async move { h.request("host.spawn", json!({}), T).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let err = h.request("host.peek", json!({}), T).await.unwrap_err();
    // the host did nothing with it
    assert!(
        matches!(&err, Error::HostAway(t) if t.contains("too many")),
        "{err:?}"
    );
    on_worker.release.notify_one();
    slow.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_worker_sees_a_busy_hub_as_an_answer() {
    seam();
    let (addr, task) = hub(vec![KEY], net()).await;
    let worker = connect(addr, "vm", KEY).await.unwrap();
    let (host, hub_side) = task.await.unwrap().unwrap();
    let w = run_conn(
        worker,
        "vm".into(),
        Role::Worker,
        Arc::new(Recorder::default()),
        Caps::default(),
    );
    let on_hub = Arc::new(Recorder::default());
    let caps = Caps {
        inflight: 0,
        ..Caps::default()
    };
    let _h = run_conn(hub_side, host, Role::Coordinator, on_hub, caps);
    // the link is fine: the worker keeps its queue and the connection
    let err = w.request("host.beat", json!({}), T).await.unwrap_err();
    assert!(matches!(err, Error::HostRefused(_)), "{err:?}");
}

#[tokio::test]
async fn an_oversized_request_is_not_transient() {
    seam();
    let (_w, h, on_worker, _) = linked().await;
    let brief = "x".repeat(MAX_LINE);
    let err = h
        .request("host.spawn", json!({"brief": brief}), T)
        .await
        .unwrap_err();
    assert!(!err.is_transient(), "{err:?}");
    let text = err.to_string();
    let limit = format!(" bytes, the limit is {MAX_LINE}");
    assert!(
        text.starts_with("host vm: the request is ") && text.ends_with(&limit),
        "{text}"
    );
    assert!(on_worker.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_request_that_never_left_the_queue_is_away() {
    seam();
    let (addr, task) = hub(vec![KEY], net()).await;
    // this peer never reads
    let _client = connect(addr, "vm", KEY).await.unwrap();
    let (host, hub_side) = task.await.unwrap().unwrap();
    let caps = Caps {
        frame_burst: 1,
        inflight: 1,
        ..Caps::default()
    };
    let inbound = Arc::new(Recorder::default());
    let h = run_conn(hub_side, host, Role::Coordinator, inbound, caps);
    let big = "x".repeat(MAX_LINE / 2);
    let mut away = None;
    for _ in 0..64 {
        let wait = Duration::from_millis(50);
        let err = h
            .request("host.spawn", json!({"brief": big}), wait)
            .await
            .unwrap_err();
        match err {
            Error::HostUnclear(_) => {}
            e => {
                away = Some(e);
                break;
            }
        }
    }
    assert!(
        matches!(&away, Some(Error::HostAway(t)) if t == "host.spawn: timed out"),
        "{away:?}"
    );
}

/// A refused handshake: the worker is told only `refused`, one warning says who and why.
async fn refused(keys: Vec<&'static str>, hub_net: FakeNet, host: &str, secret: &str, why: &str) {
    seam();
    let (logs, _guard) = Logs::capture();
    let (addr, task) = hub(keys, hub_net).await;
    let (proxy, seen) = proxy(addr).await;
    let dialled = connect(proxy, host, secret).await;
    assert!(dialled.is_err());
    assert!(task.await.unwrap().is_err());
    let hub_lines = seen.hub_lines();
    assert_eq!(hub_lines.len(), 2, "{}", hub_lines.len());
    assert!(hub_lines[0].starts_with(r#"{"nonce":""#));
    assert_eq!(hub_lines[1], r#"{"error":"refused"}"#);
    let warnings = logs.warnings();
    let hub_warnings: Vec<_> = warnings.iter().filter(|w| w.contains(host)).collect();
    assert_eq!(hub_warnings.len(), 1, "{warnings:?}");
    assert!(hub_warnings[0].contains(why), "{warnings:?}");
}

#[tokio::test]
async fn wrong_key_is_refused() {
    refused(vec![KEY], net(), "vm", BAD, "wrong key").await;
}

#[tokio::test]
async fn unknown_host_is_refused() {
    refused(vec![KEY], net(), "other-host", KEY, "unknown host").await;
}

#[tokio::test]
async fn wrong_tailnet_peer_is_refused() {
    let other = FakeNet(Some("other.example.ts.net.".into()));
    refused(vec![KEY], other, "vm", KEY, "wrong tailnet peer").await;
}

#[tokio::test]
async fn whois_error_is_refused() {
    refused(vec![KEY], FakeNet(None), "vm", KEY, "whois failed").await;
}

/// Lines both ways through a relay, so a test can see and replay the exchange.
#[derive(Clone, Default)]
struct Seen {
    worker: Arc<Mutex<Vec<u8>>>,
    hub: Arc<Mutex<Vec<u8>>>,
}

fn lines(b: &Mutex<Vec<u8>>) -> Vec<String> {
    String::from_utf8_lossy(&b.lock().unwrap())
        .lines()
        .map(String::from)
        .collect()
}

impl Seen {
    fn worker_lines(&self) -> Vec<String> {
        lines(&self.worker)
    }
    fn hub_lines(&self) -> Vec<String> {
        lines(&self.hub)
    }
}

async fn proxy(to: SocketAddr) -> (SocketAddr, Seen) {
    async fn copy(
        mut from: tokio::net::tcp::OwnedReadHalf,
        mut to: tokio::net::tcp::OwnedWriteHalf,
        seen: Arc<Mutex<Vec<u8>>>,
    ) {
        let mut buf = [0; 4096];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            seen.lock().unwrap().extend_from_slice(&buf[..n]);
            if to.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
    }
    let (l, addr) = bind().await;
    let seen = Seen::default();
    let s = seen.clone();
    tokio::spawn(async move {
        let (client, _) = l.accept().await.unwrap();
        let server = TcpStream::connect(to).await.unwrap();
        let (cr, cw) = client.into_split();
        let (sr, sw) = server.into_split();
        tokio::spawn(copy(cr, sw, s.worker));
        tokio::spawn(copy(sr, cw, s.hub));
    });
    (addr, seen)
}

#[tokio::test]
async fn recorded_handshake_replay_is_refused() {
    seam();
    let (addr, task) = hub(vec![KEY], net()).await;
    let (proxy, seen) = proxy(addr).await;
    connect(proxy, "vm", KEY).await.unwrap();
    task.await.unwrap().unwrap();
    let recorded = seen.worker_lines();
    assert_eq!(recorded.len(), 2);

    let (addr, task) = hub(vec![KEY], net()).await;
    let mut sock = BufReader::new(TcpStream::connect(addr).await.unwrap());
    let mut line = String::new();
    for sent in recorded {
        sock.write_all(format!("{sent}\n").as_bytes())
            .await
            .unwrap();
        line.clear();
        sock.read_line(&mut line).await.unwrap();
    }
    assert_eq!(line.trim_end(), r#"{"error":"refused"}"#);
    assert!(task.await.unwrap().is_err());
}

#[tokio::test]
async fn next_key_handshake_works() {
    seam();
    let (addr, task) = hub(vec![KEY, NEXT], net()).await;
    let (proxy, seen) = proxy(addr).await;
    // dial only returns once the hub answered with the key the worker used
    connect(proxy, "vm", NEXT).await.unwrap();
    assert_eq!(task.await.unwrap().unwrap().0, "vm");
    assert_eq!(seen.hub_lines().len(), 2);
}

/// A hub that answers the worker with `second` as line 4; returns what the worker sent after.
async fn fake_hub(second: String) -> (Result<Framed>, Vec<u8>) {
    seam();
    let (l, addr) = bind().await;
    let task = tokio::spawn(async move {
        let (sock, _) = l.accept().await.unwrap();
        let mut sock = BufReader::new(sock);
        let mut line = String::new();
        sock.read_line(&mut line).await.unwrap();
        let nonce = format!("{{\"nonce\":\"{}\"}}\n", "22".repeat(32));
        sock.write_all(nonce.as_bytes()).await.unwrap();
        line.clear();
        sock.read_line(&mut line).await.unwrap();
        sock.write_all(format!("{second}\n").as_bytes())
            .await
            .unwrap();
        let mut rest = Vec::new();
        sock.read_to_end(&mut rest).await.ok();
        rest
    });
    let dialled = connect(addr, "vm", KEY).await;
    let rest = tokio::time::timeout(support::WAIT, task)
        .await
        .unwrap()
        .unwrap();
    (dialled, rest)
}

#[tokio::test]
async fn worker_rejects_fake_hub() {
    for second in [
        format!("{{\"proof\":\"{}\"}}", "00".repeat(32)),
        "{\"proof\":\"zz\"}".into(),
        "{\"error\":\"refused\"}".into(),
        "{}".into(),
    ] {
        let (dialled, rest) = fake_hub(second).await;
        assert!(dialled.is_err());
        assert!(rest.is_empty(), "worker sent data to a fake hub");
    }
}

#[tokio::test]
async fn a_refusal_is_reported_as_one() {
    for second in [r#"{"error":"refused"}"#, r#"{"error":"peer text"}"#] {
        let (dialled, _) = fake_hub(second.into()).await;
        let err = dialled.expect_err("refused").to_string();
        assert!(err.contains("refused by the coordinator"), "{err}");
        assert!(!err.contains("peer text"), "{err}");
    }
    // and at line 2
    seam();
    let (l, addr) = bind().await;
    tokio::spawn(async move {
        let (sock, _) = l.accept().await.unwrap();
        let mut sock = BufReader::new(sock);
        let mut line = String::new();
        sock.read_line(&mut line).await.unwrap();
        sock.write_all(b"{\"error\":\"refused\"}\n").await.unwrap();
        sock.read_to_end(&mut Vec::new()).await.ok();
    });
    let err = connect(addr, "vm", KEY)
        .await
        .expect_err("refused")
        .to_string();
    assert!(err.contains("refused by the coordinator"), "{err}");
}

/// What a hub call resolves to when the worker answers it with `rest` next to the id.
async fn answered(rest: &str) -> Result<Value> {
    let (mut client, h) = raw_peer().await;
    let call = tokio::spawn(async move { h.request("host.peek", json!({}), T).await });
    let sent: Value = serde_json::from_str(&client.next().await.unwrap().unwrap()).unwrap();
    let id = &sent["id"];
    client.send(format!("{{\"id\":{id}{rest}}}")).await.unwrap();
    call.await.unwrap()
}

#[tokio::test]
async fn a_reply_needs_a_result_or_an_error() {
    let err = answered("").await.expect_err("neither");
    assert!(err.to_string().contains("without result"), "{err}");
    assert_eq!(answered(r#","result":null"#).await.unwrap(), Value::Null);
    assert_eq!(answered(r#","result":1"#).await.unwrap(), json!(1));
}

/// Send raw lines as a worker; returns the hub's answers.
async fn raw(lines: &[String]) -> (Vec<String>, Result<(String, Framed)>) {
    let (addr, task) = hub(vec![KEY], net()).await;
    let mut sock = BufReader::new(TcpStream::connect(addr).await.unwrap());
    let mut got = Vec::new();
    for sent in lines {
        sock.write_all(format!("{sent}\n").as_bytes()).await.ok();
        let mut line = String::new();
        if sock.read_line(&mut line).await.unwrap_or(0) == 0 {
            break;
        }
        got.push(line.trim_end().to_string());
    }
    (got, task.await.unwrap())
}

fn hello(host: &str, nonce: &str) -> String {
    json!({"hub": 1, "host": host, "nonce": nonce}).to_string()
}

#[tokio::test]
async fn bad_lines_are_refused() {
    let good = "11".repeat(32);
    let (logs, _guard) = Logs::capture();
    for host in ["", "VM", "-vm", "v|m", "vm\nx", &"a".repeat(64)] {
        let (got, done) = raw(&[hello(host, &good)]).await;
        assert_eq!(got, [r#"{"error":"refused"}"#], "{host:?}");
        assert!(done.is_err());
    }
    assert!(!logs.text().contains("v|m"));
    for nonce in ["", "zz", &good[2..]] {
        let (got, done) = raw(&[hello("vm", nonce)]).await;
        assert_eq!(got, [r#"{"error":"refused"}"#]);
        assert!(done.is_err());
    }
    for proof in [
        r#"{"proof":"zz"}"#.to_string(),
        r#"{"proof":7}"#.to_string(),
        "x".to_string(),
    ] {
        let (got, done) = raw(&[hello("vm", &good), proof]).await;
        assert_eq!(got[1], r#"{"error":"refused"}"#);
        assert!(done.is_err());
    }
}

#[tokio::test]
async fn handshake_line_cap() {
    let long = format!("{{\"hub\":1,\"host\":\"{}\"", "a".repeat(5 * 1024));
    let (_, done) = raw(&[long]).await;
    let err = done.expect_err("refused").to_string();
    assert!(err.contains("line too long"), "{err}");
}

#[tokio::test]
async fn handshake_times_out() {
    let (addr, task) = hub(vec![KEY], net()).await;
    let _silent = TcpStream::connect(addr).await.unwrap();
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let err = task.await.unwrap().expect_err("refused").to_string();
    assert!(err.contains("timed out"), "{err}");
    let took = start.elapsed();
    assert!(
        took > Duration::from_millis(4900) && took < Duration::from_millis(5100),
        "{took:?}"
    );
}

#[tokio::test]
async fn ninth_handshake_is_closed() {
    let (l, addr) = bind().await;
    let mut clients = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        clients.push(TcpStream::connect(addr).await.unwrap());
        let (sock, _) = l.accept().await.unwrap();
        tasks.push(tokio::spawn(async move {
            accept(sock, &Keys(vec![KEY]), &net()).await
        }));
    }
    tokio::task::yield_now().await;
    let mut ninth = TcpStream::connect(addr).await.unwrap();
    let (sock, _) = l.accept().await.unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(1),
        accept(sock, &Keys(vec![KEY]), &net()),
    )
    .await
    .expect("closed at once")
    .expect_err("refused");
    assert!(err.to_string().contains("too many"), "{err}");
    let mut rest = Vec::new();
    assert_eq!(ninth.read_to_end(&mut rest).await.unwrap(), 0);
}

async fn refuses(peer: &Peer, inbound: &Recorder, methods: &[&str]) {
    let (logs, _guard) = Logs::capture();
    for m in methods {
        let err = peer.request(m, json!({}), T).await.unwrap_err();
        assert!(
            matches!(&err, Error::HostRefused(t) if t == "unknown method"),
            "{err:?}"
        );
    }
    let long = format!("a\u{1b}\n{}", "z".repeat(100));
    peer.request(&long, json!({}), T).await.unwrap_err();
    assert!(inbound.calls.lock().unwrap().is_empty());
    let warnings = logs.warnings();
    assert_eq!(warnings.len(), methods.len() + 1, "{warnings:?}");
    for (w, m) in warnings.iter().zip(methods) {
        assert!(w.contains("vm") && w.contains(m), "{w}");
    }
    let last = &warnings[methods.len()];
    assert!(!last.contains('\u{1b}'));
    assert!(last.contains(&"z".repeat(61)) && !last.contains(&"z".repeat(62)));
}

#[tokio::test]
async fn hub_refuses_other_methods() {
    seam();
    let (w, _h, _, on_hub) = linked().await;
    refuses(&w, &on_hub, &["spawn", "shutdown", "host.spawn"]).await;
}

#[tokio::test]
async fn worker_refuses_other_methods() {
    seam();
    let (_w, h, on_worker, _) = linked().await;
    refuses(&h, &on_worker, &["host.beat", "shutdown"]).await;
}

/// A raw authenticated client against a running hub peer.
async fn raw_peer() -> (Framed, Peer) {
    seam();
    let (addr, task) = hub(vec![KEY], net()).await;
    let client = connect(addr, "vm", KEY).await.unwrap();
    let (host, hub_side) = task.await.unwrap().unwrap();
    let h = run_conn(
        hub_side,
        host,
        Role::Coordinator,
        Arc::new(Recorder::default()),
        Caps::default(),
    );
    (client, h)
}

fn beat(id: u64) -> String {
    json!({"jsonrpc": "2.0", "id": id, "method": "host.beat", "params": {}}).to_string()
}

#[tokio::test]
async fn oversized_frame_drops_connection() {
    let (logs, _guard) = Logs::capture();
    let (mut client, h) = raw_peer().await;
    client.send("x".repeat(MAX_LINE + 1)).await.ok();
    wait_closed(&h).await;
    assert!(logs.warnings().iter().any(|w| w.contains("line")));
}

#[tokio::test]
async fn flood_drops_connection() {
    let (logs, _guard) = Logs::capture();
    let (mut client, h) = raw_peer().await;
    for i in 0..300 {
        if client.feed(beat(i)).await.is_err() {
            break;
        }
    }
    SinkExt::<String>::flush(&mut client).await.ok();
    wait_closed(&h).await;
    assert!(logs.warnings().iter().any(|w| w.contains("rate cap")));
}

#[tokio::test]
async fn a_steady_trickle_keeps_the_connection() {
    let (logs, _guard) = Logs::capture();
    let (mut client, h) = raw_peer().await;
    for i in 0..60u64 {
        client.send(beat(i)).await.unwrap();
        let reply = client.next().await.unwrap().unwrap();
        assert!(reply.contains("result"));
        tokio::time::sleep(Duration::from_millis(33)).await;
    }
    assert!(!*h.closed().borrow());
    assert!(logs.warnings().is_empty());
}

#[tokio::test]
async fn listen_refuses_non_tailnet() {
    // the seam is not set
    let free = bind().await.1.port();
    for x in ["127.0.0.1", "0.0.0.0"] {
        let err = listen(Some(x), free, &net()).await.unwrap_err();
        assert!(err.to_string().contains("not a Tailscale address"), "{err}");
        assert!(TcpStream::connect(("127.0.0.1", free)).await.is_err());
    }
    assert!(
        dial("127.0.0.1:1", "vm", &key(KEY), &net())
            .await
            .expect_err("refused")
            .to_string()
            .contains("not a tailnet address")
    );
}

#[tokio::test]
async fn listen_accepts_loopback_with_the_seam() {
    seam();
    let l = listen(Some("127.0.0.1"), 0, &net()).await.unwrap();
    assert!(l.local_addr().unwrap().ip().is_loopback());
    assert!(listen(Some("0.0.0.0"), 0, &net()).await.is_err());
}

#[tokio::test]
async fn logs_hold_no_secret() {
    seam();
    let (logs, _guard) = Logs::capture();
    let mut wire = Vec::new();
    for secret in [KEY, BAD] {
        let (addr, task) = hub(vec![KEY], net()).await;
        let (proxy, seen) = proxy(addr).await;
        let dialled = connect(proxy, "vm", secret).await;
        let accepted = task.await.unwrap();
        assert_eq!(dialled.is_ok(), secret == KEY);
        if let (Ok(w), Ok((host, h))) = (dialled, accepted) {
            let caps = Caps::default;
            let w = run_conn(
                w,
                "vm".into(),
                Role::Worker,
                Arc::new(Recorder::default()),
                caps(),
            );
            let h = run_conn(
                h,
                host,
                Role::Coordinator,
                Arc::new(Recorder::default()),
                caps(),
            );
            w.request("host.beat", json!({}), T).await.unwrap();
            h.close("done");
        }
        wire.extend(seen.worker_lines());
        wire.extend(seen.hub_lines());
    }
    let mut secrets = vec![KEY.to_string(), BAD.to_string()];
    for k in [KEY, BAD] {
        secrets.push(hex::encode(k));
        secrets.push(
            format!("{:?}", &k.as_bytes()[..6])
                .trim_matches(['[', ']'])
                .into(),
        );
    }
    let mut values = 0;
    for line in wire {
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        for field in ["nonce", "proof"] {
            if let Some(h) = v[field].as_str() {
                values += 1;
                secrets.push(h.to_string());
                let bytes = hex::decode(h).unwrap();
                secrets.push(format!("{:?}", &bytes[..6]).trim_matches(['[', ']']).into());
            }
        }
    }
    assert!(values >= 7, "{values}");
    let text = logs.text();
    assert!(!text.is_empty());
    for s in secrets {
        assert!(!text.contains(&s), "a secret reached the log");
    }
}

#[test]
fn backoff_schedule() {
    let secs = |b: &mut Backoff, n: usize| -> Vec<u64> {
        (0..n).map(|_| b.next_delay().as_secs()).collect()
    };
    let mut b = Backoff::without_jitter();
    assert_eq!(secs(&mut b, 9), [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    b.connected(Duration::from_secs(59));
    assert_eq!(secs(&mut b, 1), [60]);
    b.connected(Duration::from_secs(60));
    assert_eq!(secs(&mut b, 2), [1, 2]);

    let mut b = Backoff::default();
    for full in [1, 2, 4, 8, 16, 32, 60, 60] {
        let d = b.next_delay();
        let full = Duration::from_secs(full);
        assert!(d >= full / 2 && d <= full, "{d:?}");
    }
}
