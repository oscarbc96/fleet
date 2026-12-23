//! Authenticated line JSON-RPC connection.
//!
//! [`accept`] and [`dial`] run the four line handshake (see [`crate::link::auth`]) and hand back
//! the framed socket; [`run_conn`] then carries requests both ways. Nothing a peer sends is
//! trusted: lines and rates are capped, only the methods of the peer's side are served, and no
//! key, nonce or proof is logged or put in an error.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, timeout};
use tokio_util::codec::{FramedParts, LinesCodec, LinesCodecError};

use crate::config::link_host_name;
use crate::link::auth::{LinkKey, Role, nonce, proof, verify};
use crate::link::tailnet::{Tailnet, bind_addr, in_tailscale_range, same_node};
use crate::link::wire::{HOST_TO_HUB, HUB_TO_HOST};
use crate::protocol::{ERR_UNKNOWN_METHOD, Request, Response, RpcError};
use crate::rpc::server::MAX_LINE;
use crate::{Error, Result};

/// A link socket split into lines.
pub type Framed = tokio_util::codec::Framed<TcpStream, LinesCodec>;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_LINE: usize = 4096;
const REFUSED: &str = r#"{"error":"refused"}"#;
/// Handshakes accepted at once, process wide.
static HANDSHAKES: Semaphore = Semaphore::const_new(8);

const ERR_FAILED: i64 = -32000;

/// The other end of the link, as the coordinator knows a worker host.
pub struct KnownHost {
    pub name: String,
    /// Full tailnet name of the host's node.
    pub tailnet: String,
    /// Accepted keys, more than one while a key is rotated.
    pub keys: Vec<LinkKey>,
}

#[async_trait]
pub trait HostKeys: Send + Sync {
    async fn get(&self, host: &str) -> Result<Option<KnownHost>>;
}

/// Serves the calls a peer is allowed to make.
#[async_trait]
pub trait Inbound: Send + Sync {
    async fn on(&self, host: &str, method: &str, params: Value) -> Result<Value>;
}

// The lines carry nonces and proofs: no `Debug`.
#[derive(Deserialize)]
struct Hello {
    hub: u32,
    host: String,
    nonce: String,
}

#[derive(Deserialize)]
struct NonceLine {
    nonce: String,
}

#[derive(Deserialize)]
struct ProofLine {
    proof: String,
}

/// Why a handshake failed: fixed text, so nothing a peer sent can end up in it.
type Why = &'static str;

async fn read_line(framed: &mut Framed) -> std::result::Result<String, Why> {
    match framed.next().await {
        Some(Ok(line)) => Ok(line),
        Some(Err(LinesCodecError::MaxLineLengthExceeded)) => Err("line too long"),
        Some(Err(_)) => Err("read failed"),
        None => Err("closed by the peer"),
    }
}

async fn read<T: serde::de::DeserializeOwned>(framed: &mut Framed) -> std::result::Result<T, Why> {
    let line = read_line(framed).await?;
    // the serde error would quote the line
    serde_json::from_str(&line).map_err(|_| "bad line")
}

async fn write(framed: &mut Framed, line: String) -> std::result::Result<(), Why> {
    framed.send(line).await.map_err(|_| "write failed")
}

fn bytes32(hex_text: &str) -> std::result::Result<[u8; 32], Why> {
    let mut out = [0; 32];
    hex::decode_to_slice(hex_text, &mut out).map_err(|_| "bad hex")?;
    Ok(out)
}

fn fresh_nonce() -> std::result::Result<[u8; 32], Why> {
    nonce().map_err(|_| "no randomness")
}

fn handshake_framed(sock: TcpStream) -> Framed {
    // lines are small and each side waits for the other
    let _ = sock.set_nodelay(true);
    Framed::new(sock, LinesCodec::new_with_max_length(HANDSHAKE_LINE))
}

/// Raise the line cap once the peer is known, keeping anything already buffered.
fn authenticated(framed: Framed) -> Framed {
    let old = framed.into_parts();
    let mut new = FramedParts::new::<String>(old.io, LinesCodec::new_with_max_length(MAX_LINE));
    new.read_buf = old.read_buf;
    new.write_buf = old.write_buf;
    Framed::from_parts(new)
}

/// The coordinator's half. `name` is set once the peer's host name passed the name rule.
async fn answer(
    framed: &mut Framed,
    peer: SocketAddr,
    keys: &dyn HostKeys,
    net: &dyn Tailnet,
    name: &mut Option<String>,
) -> std::result::Result<(), Why> {
    let hello: Hello = read(framed).await?;
    if hello.hub != 1 {
        return Err("unknown handshake version");
    }
    if !link_host_name(&hello.host) {
        return Err("bad host name");
    }
    let host = name.insert(hello.host).as_str();
    let worker = bytes32(&hello.nonce)?;
    let hub = fresh_nonce()?;
    write(framed, json!({"nonce": hex::encode(hub)}).to_string()).await?;
    let line: ProofLine = read(framed).await?;
    let got = bytes32(&line.proof)?;

    let known = keys.get(host).await.map_err(|_| "keys unavailable")?;
    // An unknown host goes through the same steps, against a key nobody has.
    let random;
    let candidates: &[LinkKey] = match &known {
        Some(k) => &k.keys,
        None => {
            random =
                [LinkKey::from_secret(&hex::encode(fresh_nonce()?))
                    .map_err(|_| "no randomness")?];
            &random
        }
    };
    let index = verify(candidates, Role::Worker, host, &worker, &hub, &got);
    let node = net.whois(peer).await;
    let known_host = known.as_ref().ok_or("unknown host")?;
    let index = index.ok_or("wrong key")?;
    match node {
        Ok(node) if same_node(&node, &known_host.tailnet) => {}
        Ok(_) => return Err("wrong tailnet peer"),
        Err(_) => return Err("whois failed"),
    }
    let ours = proof(&candidates[index], Role::Coordinator, host, &worker, &hub);
    write(framed, json!({"proof": hex::encode(ours)}).to_string()).await
}

/// Authenticate a worker that connected to us. Returns its host name.
pub async fn accept(
    sock: TcpStream,
    keys: &dyn HostKeys,
    net: &dyn Tailnet,
) -> Result<(String, Framed)> {
    let fail = |why: &str| Error::Other(format!("link handshake: {why}"));
    let peer = sock.peer_addr().map_err(|_| fail("the peer is gone"))?;
    let Ok(_slot) = HANDSHAKES.try_acquire() else {
        tracing::warn!(%peer, "link handshake refused: too many at once");
        return Err(fail("too many at once"));
    };
    let mut framed = handshake_framed(sock);
    let mut name = None;
    let done = timeout(HANDSHAKE_TIMEOUT, async {
        let done = answer(&mut framed, peer, keys, net, &mut name).await;
        if let Err(reason) = done {
            let host = name.as_deref().unwrap_or("?");
            tracing::warn!(host, %peer, reason, "link handshake refused");
            let _ = write(&mut framed, REFUSED.into()).await;
        }
        done
    })
    .await;
    match done {
        Ok(Ok(())) => {
            let host = name.ok_or_else(|| fail("no host name"))?;
            Ok((host, authenticated(framed)))
        }
        Ok(Err(why)) => Err(fail(why)),
        Err(_) => {
            let host = name.as_deref().unwrap_or("?");
            tracing::warn!(host, %peer, "link handshake timed out");
            Err(fail("timed out"))
        }
    }
}

#[cfg(feature = "test-hooks")]
const LOOPBACK_ENV: &str = "FLEET_TEST_LINK_LOOPBACK";

/// Keeps the name in every binary built with the seam, reached or not, so that CI's search of
/// the plain `fleetd` for it can fail.
#[cfg(feature = "test-hooks")]
#[used]
static SEAM_MARK: &str = LOOPBACK_ENV;

/// `FLEET_TEST_LINK_LOOPBACK=1` lets tests link over 127.0.0.1.
#[cfg(feature = "test-hooks")]
fn test_loopback(ip: IpAddr) -> bool {
    ip == IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        && std::env::var(LOOPBACK_ENV).is_ok_and(|v| v == "1")
}

#[cfg(not(feature = "test-hooks"))]
fn test_loopback(_: IpAddr) -> bool {
    false
}

/// The worker's half.
async fn introduce(framed: &mut Framed, host: &str, key: &LinkKey) -> std::result::Result<(), Why> {
    let worker = fresh_nonce()?;
    let hello = json!({"hub": 1, "host": host, "nonce": hex::encode(worker)});
    write(framed, hello.to_string()).await?;
    let line: NonceLine = read(framed).await?;
    let hub = bytes32(&line.nonce)?;
    let ours = proof(key, Role::Worker, host, &worker, &hub);
    write(framed, json!({"proof": hex::encode(ours)}).to_string()).await?;
    let line: ProofLine = read(framed).await?;
    let got = bytes32(&line.proof)?;
    let keys = std::slice::from_ref(key);
    verify(keys, Role::Coordinator, host, &worker, &hub, &got)
        .map(drop)
        .ok_or("the coordinator does not have our key")
}

/// Connect to the coordinator at `addr` as `host` and authenticate both ends.
pub async fn dial(addr: &str, host: &str, key: &LinkKey, _net: &dyn Tailnet) -> Result<Framed> {
    let fail = |why: &str| Error::Other(format!("link to {addr}: {why}"));
    if !link_host_name(host) {
        return Err(fail("bad host name"));
    }
    timeout(HANDSHAKE_TIMEOUT, async {
        let target = lookup_host(addr)
            .await
            .map_err(|_| fail("cannot resolve"))?
            .find(|a| in_tailscale_range(&a.ip()) || test_loopback(a.ip()))
            .ok_or_else(|| fail("not a tailnet address"))?;
        let sock = TcpStream::connect(target)
            .await
            .map_err(|e| fail(&format!("cannot connect: {}", e.kind())))?;
        let mut framed = handshake_framed(sock);
        introduce(&mut framed, host, key).await.map_err(fail)?;
        Ok(authenticated(framed))
    })
    .await
    .map_err(|_| fail("handshake timed out"))?
}

/// The coordinator's listener, on one of this machine's tailnet addresses only.
pub async fn listen(bind: Option<&str>, port: u16, net: &dyn Tailnet) -> Result<TcpListener> {
    let seam = bind
        .and_then(|b| b.parse().ok())
        .filter(|ip| test_loopback(*ip));
    let addr = match seam {
        Some(ip) => SocketAddr::new(ip, port),
        None => bind_addr(&net.ips().await?, bind, port)?,
    };
    TcpListener::bind(addr)
        .await
        .map_err(|e| Error::Other(format!("link listen on {addr}: {e}")))
}

/// What one connection may cost: inbound frames and bytes per second with their bursts, and
/// inbound requests being served at once.
#[derive(Debug, Clone, Copy)]
pub struct Caps {
    pub frames_per_s: u32,
    pub frame_burst: u32,
    pub bytes_per_s: u32,
    pub byte_burst: u32,
    pub inflight: usize,
}

impl Default for Caps {
    fn default() -> Self {
        Caps {
            frames_per_s: 50,
            frame_burst: 200,
            bytes_per_s: 4 << 20,
            byte_burst: 8 << 20,
            inflight: 32,
        }
    }
}

/// A token bucket.
struct Bucket {
    rate: f64,
    burst: f64,
    level: f64,
    at: Instant,
}

impl Bucket {
    fn new(rate: u32, burst: u32) -> Bucket {
        Bucket {
            rate: rate.into(),
            burst: burst.into(),
            level: burst.into(),
            at: Instant::now(),
        }
    }

    fn take(&mut self, n: usize) -> bool {
        let now = Instant::now();
        let refill = now.duration_since(self.at).as_secs_f64() * self.rate;
        self.level = (self.level + refill).min(self.burst);
        self.at = now;
        let n = n as f64;
        if self.level < n {
            return false;
        }
        self.level -= n;
        true
    }
}

type Answer = std::result::Result<Value, RpcError>;

struct Shared {
    host: String,
    out: mpsc::Sender<String>,
    /// `None` once the connection is closed.
    pending: Mutex<Option<HashMap<u64, oneshot::Sender<Answer>>>>,
    next_id: AtomicU64,
    closed: watch::Sender<bool>,
}

impl Shared {
    fn pending(&self) -> MutexGuard<'_, Option<HashMap<u64, oneshot::Sender<Answer>>>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Close once; false if it already was. Dropping the pending senders fails their calls.
    fn shut(&self) -> bool {
        let open = self.pending().take().is_some();
        if open {
            self.closed.send_replace(true);
        }
        open
    }

    /// Close because the peer broke a rule.
    fn fail(&self, why: &str) {
        if self.shut() {
            tracing::warn!(host = %self.host, why, "link dropped");
        }
    }
}

/// A handle to one authenticated connection.
#[derive(Clone)]
pub struct Peer {
    shared: Arc<Shared>,
}

impl Peer {
    pub async fn request(&self, method: &str, params: Value, wait: Duration) -> Result<Value> {
        let fail = |why: &str| Error::Other(format!("{method}: {why}"));
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        let line = serde_json::to_string(&Request::new(id, method, params))
            .map_err(|_| fail("cannot encode"))?;
        if line.len() > MAX_LINE {
            return Err(fail("request too large"));
        }
        let (tx, rx) = oneshot::channel();
        self.shared
            .pending()
            .as_mut()
            .ok_or_else(|| fail("link closed"))?
            .insert(id, tx);
        let exchange = async {
            self.shared.out.send(line).await.ok()?;
            rx.await.ok()
        };
        match timeout(wait, exchange).await {
            Ok(Some(Ok(v))) => Ok(v),
            // the message is the peer's text
            Ok(Some(Err(e))) => Err(fail(&format!(
                "rpc error {}: {}",
                e.code,
                printable(&e.message, 500)
            ))),
            Ok(None) => Err(fail("link closed")),
            Err(_) => {
                if let Some(pending) = self.shared.pending().as_mut() {
                    pending.remove(&id);
                }
                Err(fail("timed out"))
            }
        }
    }

    /// Turns true when the connection is over.
    pub fn closed(&self) -> watch::Receiver<bool> {
        self.shared.closed.subscribe()
    }

    pub fn close(&self, why: &str) {
        if self.shared.shut() {
            tracing::info!(host = %self.shared.host, why, "link closed");
        }
    }
}

/// Peer text cut to `max` characters, with control characters escaped.
fn printable(text: &str, max: usize) -> String {
    text.chars()
        .take(max)
        .flat_map(char::escape_default)
        .collect()
}

async fn until_closed(closed: &mut watch::Receiver<bool>) {
    // an error means the sender is gone, which is closed too
    let _ = closed.wait_for(|c| *c).await;
}

/// Serve an authenticated connection. `side` is the role of this end, which decides the methods
/// the peer may call; `host` is the worker host's name.
pub fn run_conn(
    framed: Framed,
    host: String,
    side: Role,
    inbound: Arc<dyn Inbound>,
    caps: Caps,
) -> Peer {
    // room for every reply a burst can cause; a peer that does not read fills it
    let (out, queued) = mpsc::channel(caps.frame_burst as usize + caps.inflight + 1);
    let shared = Arc::new(Shared {
        host,
        out,
        pending: Mutex::new(Some(HashMap::new())),
        next_id: AtomicU64::new(1),
        closed: watch::Sender::new(false),
    });
    let (sink, stream) = framed.split::<String>();
    tokio::spawn(write_loop(sink, queued, shared.clone()));
    let reader = Reader {
        shared: shared.clone(),
        allowed: match side {
            Role::Coordinator => &HOST_TO_HUB,
            Role::Worker => &HUB_TO_HOST,
        },
        inbound,
        serving: Arc::new(Semaphore::new(caps.inflight)),
    };
    tokio::spawn(reader.run(stream, caps));
    Peer { shared }
}

async fn write_loop(
    mut sink: SplitSink<Framed, String>,
    mut queued: mpsc::Receiver<String>,
    shared: Arc<Shared>,
) {
    let mut closed = shared.closed.subscribe();
    let write = async {
        while let Some(line) = queued.recv().await {
            if sink.send(line).await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        () = until_closed(&mut closed) => {}
        () = write => {
            if shared.shut() {
                tracing::info!(host = %shared.host, "link closed: write failed");
            }
        }
    }
}

#[derive(Deserialize)]
struct Frame {
    id: Option<u64>,
    method: Option<String>,
    #[serde(default)]
    params: Value,
    result: Option<Value>,
    error: Option<RpcError>,
}

/// A response as a line the peer will take.
fn encode(id: u64, answer: Answer) -> String {
    let response = match answer {
        Ok(v) => Response::ok(Some(id), v),
        Err(e) => Response::err(Some(id), e),
    };
    match serde_json::to_string(&response) {
        Ok(line) if line.len() <= MAX_LINE => line,
        _ => json!({"jsonrpc": "2.0", "id": id,
            "error": {"code": ERR_FAILED, "message": "reply too large"}})
        .to_string(),
    }
}

struct Reader {
    shared: Arc<Shared>,
    allowed: &'static [&'static str],
    inbound: Arc<dyn Inbound>,
    serving: Arc<Semaphore>,
}

impl Reader {
    async fn run(self, mut stream: SplitStream<Framed>, caps: Caps) {
        let mut closed = self.shared.closed.subscribe();
        let mut frames = Bucket::new(caps.frames_per_s, caps.frame_burst);
        let mut bytes = Bucket::new(caps.bytes_per_s, caps.byte_burst);
        loop {
            let next = tokio::select! {
                () = until_closed(&mut closed) => return,
                next = stream.next() => next,
            };
            let line = match next {
                Some(Ok(line)) => line,
                Some(Err(LinesCodecError::MaxLineLengthExceeded)) => {
                    return self.shared.fail("line over the size limit");
                }
                Some(Err(_)) | None => {
                    if self.shared.shut() {
                        tracing::info!(host = %self.shared.host, "link closed by the peer");
                    }
                    return;
                }
            };
            if !frames.take(1) || !bytes.take(line.len() + 1) {
                return self.shared.fail("rate cap exceeded");
            }
            if let Err(why) = self.dispatch(&line) {
                return self.shared.fail(why);
            }
        }
    }

    /// Never waits, so that a long call or a slow peer does not hold up replies to our calls.
    fn dispatch(&self, line: &str) -> std::result::Result<(), Why> {
        let frame: Frame = serde_json::from_str(line).map_err(|_| "malformed frame")?;
        let Some(method) = frame.method else {
            let id = frame.id.ok_or("malformed frame")?;
            let waiting = self.shared.pending().as_mut().and_then(|p| p.remove(&id));
            if let Some(tx) = waiting {
                let answer = match frame.error {
                    Some(e) => Err(e),
                    None => Ok(frame.result.unwrap_or(Value::Null)),
                };
                let _ = tx.send(answer);
            }
            return Ok(());
        };
        if !self.allowed.contains(&method.as_str()) {
            let method = printable(&method, 64);
            tracing::warn!(host = %self.shared.host, %method, "link: method refused");
            let e = RpcError::new(ERR_UNKNOWN_METHOD, "unknown method");
            return self.reply_now(frame.id, e);
        }
        let Ok(permit) = self.serving.clone().try_acquire_owned() else {
            let e = RpcError::new(ERR_FAILED, "too many requests in flight");
            return self.reply_now(frame.id, e);
        };
        let (shared, inbound) = (self.shared.clone(), self.inbound.clone());
        let (id, params) = (frame.id, frame.params);
        // not aborted on close: a half done `host.spawn` would be worse than a lost reply
        tokio::spawn(async move {
            let answer = inbound
                .on(&shared.host, &method, params)
                .await
                .map_err(|e| RpcError::new(ERR_FAILED, e.to_string()));
            if let Some(id) = id {
                let _ = shared.out.send(encode(id, answer)).await;
            }
            drop(permit);
        });
        Ok(())
    }

    fn reply_now(&self, id: Option<u64>, e: RpcError) -> std::result::Result<(), Why> {
        match id {
            Some(id) => self
                .shared
                .out
                .try_send(encode(id, Err(e)))
                .map_err(|_| "the peer is not reading"),
            None => Ok(()),
        }
    }
}

const BACKOFF_FIRST: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// A link that lasted this long was a good one.
const BACKOFF_RESET_AFTER: Duration = Duration::from_secs(60);

/// Delays between dials: 1 s doubling to 60 s, each shortened by up to half at random.
pub struct Backoff {
    next: Duration,
    jitter: bool,
}

impl Default for Backoff {
    fn default() -> Self {
        Backoff {
            next: BACKOFF_FIRST,
            jitter: true,
        }
    }
}

impl Backoff {
    /// The exact schedule, for tests.
    pub fn without_jitter() -> Backoff {
        Backoff {
            jitter: false,
            ..Backoff::default()
        }
    }

    /// How long to wait before the next dial.
    pub fn next_delay(&mut self) -> Duration {
        let full = self.next;
        self.next = (full * 2).min(BACKOFF_MAX);
        let mut random = [0; 4];
        if !self.jitter || getrandom::fill(&mut random).is_err() {
            return full;
        }
        let share = f64::from(u32::from_le_bytes(random)) / f64::from(u32::MAX);
        full / 2 + (full / 2).mul_f64(share)
    }

    /// Report how long the last connection lasted.
    pub fn connected(&mut self, up: Duration) {
        if up >= BACKOFF_RESET_AFTER {
            self.next = BACKOFF_FIRST;
        }
    }
}
