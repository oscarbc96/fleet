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
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::codec::{FramedParts, LinesCodec, LinesCodecError};

use crate::config::link_host_name;
use crate::hosts::scaled;
use crate::link::auth::{LinkKey, Role, nonce, proof, verify};
use crate::link::tailnet::{Tailnet, bind_addr, in_tailscale_range, same_node};
use crate::link::wire::{HOST_TO_HUB, HUB_TO_HOST};
use crate::protocol::{ERR_HOST_NOT_DONE, ERR_UNKNOWN_METHOD, Request, Response, RpcError};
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

/// [`read`] for the worker, which tells a refusal from garbage.
async fn read_from_hub<T: serde::de::DeserializeOwned>(
    framed: &mut Framed,
) -> std::result::Result<T, Why> {
    let line = read_line(framed).await?;
    serde_json::from_str(&line).map_err(|_| {
        match serde_json::from_str::<Value>(&line).is_ok_and(|v| v.get("error").is_some()) {
            true => "refused by the coordinator",
            false => "bad line",
        }
    })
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
    let line: NonceLine = read_from_hub(framed).await?;
    let hub = bytes32(&line.nonce)?;
    let ours = proof(key, Role::Worker, host, &worker, &hub);
    write(framed, json!({"proof": hex::encode(ours)}).to_string()).await?;
    let line: ProofLine = read_from_hub(framed).await?;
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
    let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
    let resolved = timeout_at(deadline, lookup_host(addr))
        .await
        .map_err(|_| fail("handshake timed out"))?
        .map_err(|_| fail("cannot resolve"))?;
    dial_each(resolved, deadline, host, key)
        .await
        .map_err(|why| fail(&why))
}

/// Try the allowed addresses in turn, each with an equal share of the time that is left, so a
/// silent one cannot use it all up. The error is that of the first address that connected, else
/// of the last one.
async fn dial_each(
    resolved: impl Iterator<Item = SocketAddr>,
    deadline: Instant,
    host: &str,
    key: &LinkKey,
) -> std::result::Result<Framed, String> {
    let allowed: Vec<SocketAddr> = resolved
        .filter(|a| in_tailscale_range(&a.ip()) || test_loopback(a.ip()))
        .collect();
    let mut answered = None;
    let mut last = String::from("not a tailnet address");
    for (tried, target) in allowed.iter().enumerate() {
        let left = deadline.saturating_duration_since(Instant::now());
        let share = left / u32::try_from(allowed.len() - tried).unwrap_or(u32::MAX);
        let mut connected = false;
        let attempt = timeout(share, async {
            let sock = TcpStream::connect(target)
                .await
                .map_err(|e| format!("cannot connect: {}", e.kind()))?;
            connected = true;
            let mut framed = handshake_framed(sock);
            introduce(&mut framed, host, key).await?;
            Ok::<_, String>(authenticated(framed))
        })
        .await;
        last = match attempt {
            Ok(Ok(framed)) => return Ok(framed),
            Ok(Err(why)) => why,
            Err(_) => "handshake timed out".into(),
        };
        if connected {
            answered.get_or_insert_with(|| last.clone());
        }
    }
    Err(answered.unwrap_or(last))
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
/// What came back for a call of ours; `Err(None)` is a reply that cannot be read.
type Reply = std::result::Result<Value, Option<RpcError>>;

struct Shared {
    host: String,
    /// This end is the hub.
    hub: bool,
    out: mpsc::Sender<String>,
    /// `None` once the connection is closed.
    pending: Mutex<Option<HashMap<u64, oneshot::Sender<Reply>>>>,
    next_id: AtomicU64,
    closed: watch::Sender<bool>,
}

impl Shared {
    fn pending(&self) -> MutexGuard<'_, Option<HashMap<u64, oneshot::Sender<Reply>>>> {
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

/// Forgets a call when its caller stops waiting, answered or not.
struct Forget<'a> {
    shared: &'a Shared,
    id: u64,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        if let Some(pending) = self.shared.pending().as_mut() {
            pending.remove(&self.id);
        }
    }
}

/// A handle to one authenticated connection.
#[derive(Clone)]
pub struct Peer {
    shared: Arc<Shared>,
}

impl Peer {
    /// The error says what is known: `HostAway` when nothing was written, `HostRefused` with the
    /// peer's text when it answered with an error, `HostUnclear` otherwise.
    pub async fn request(&self, method: &str, params: Value, wait: Duration) -> Result<Value> {
        let away = |why: &str| Error::HostAway(format!("{method}: {why}"));
        let unclear = |why: &str| Error::HostUnclear(format!("{method}: {why}"));
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        let line = serde_json::to_string(&Request::new(id, method, params))
            .map_err(|_| away("cannot encode"))?;
        if line.len() > MAX_LINE {
            // not transient: the same request would be refused again
            return Err(Error::Other(format!(
                "host {}: the request is {} bytes, the limit is {MAX_LINE}",
                self.shared.host,
                line.len()
            )));
        }
        let (tx, rx) = oneshot::channel();
        self.shared
            .pending()
            .as_mut()
            .ok_or_else(|| away("link closed"))?
            .insert(id, tx);
        let _forget = Forget {
            shared: &self.shared,
            id,
        };
        let mut queued = false;
        let exchange = async {
            let sent = self.shared.out.send(line).await;
            sent.map_err(|_| away("link closed"))?;
            queued = true;
            rx.await.map_err(|_| unclear("link closed"))
        };
        let reply = timeout(wait, exchange).await;
        match reply {
            Ok(reply) => match reply? {
                Ok(v) => Ok(v),
                Err(Some(e)) if e.code == ERR_HOST_NOT_DONE && self.shared.hub => {
                    // the peer's text already says which call, when it knows
                    Err(Error::HostAway(printable(&e.message, 500)))
                }
                // the message is the peer's text
                Err(Some(e)) => Err(Error::HostRefused(printable(&e.message, 500))),
                Err(None) => Err(unclear("reply without result or error")),
            },
            Err(_) if queued => Err(unclear("timed out")),
            Err(_) => Err(away("timed out")),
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
        hub: matches!(side, Role::Coordinator),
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
    /// `Some(Null)` for a `"result": null`, `None` for no result at all.
    #[serde(default, deserialize_with = "present")]
    result: Option<Value>,
    error: Option<RpcError>,
}

fn present<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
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
                let answer = match (frame.error, frame.result) {
                    (Some(e), _) => Err(Some(e)),
                    (None, Some(v)) => Ok(v),
                    (None, None) => Err(None),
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
            let e = RpcError::new(ERR_HOST_NOT_DONE, "too many requests in flight");
            return self.reply_now(frame.id, e);
        };
        let (shared, inbound) = (self.shared.clone(), self.inbound.clone());
        let (id, params) = (frame.id, frame.params);
        // not aborted on close: a half done `host.spawn` would be worse than a lost reply
        tokio::spawn(async move {
            let answer = inbound
                .on(&shared.host, &method, params)
                .await
                .map_err(|e| {
                    let code = match e {
                        Error::HostAway(_) => ERR_HOST_NOT_DONE,
                        _ => ERR_FAILED,
                    };
                    RpcError::new(code, e.to_string())
                });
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

/// Delays between dials: 1 s doubling to 60 s, each shortened by up to half at random. The test
/// link timers scale all three limits.
pub struct Backoff {
    next: Duration,
    jitter: bool,
}

impl Default for Backoff {
    fn default() -> Self {
        Backoff {
            next: scaled(BACKOFF_FIRST),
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
        self.next = (full * 2).min(scaled(BACKOFF_MAX));
        let mut random = [0; 4];
        if !self.jitter || getrandom::fill(&mut random).is_err() {
            return full;
        }
        let share = f64::from(u32::from_le_bytes(random)) / f64::from(u32::MAX);
        full / 2 + (full / 2).mul_f64(share)
    }

    /// Report how long the last connection lasted.
    pub fn connected(&mut self, up: Duration) {
        if up >= scaled(BACKOFF_RESET_AFTER) {
            self.next = scaled(BACKOFF_FIRST);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef";

    struct Node;

    #[async_trait]
    impl Tailnet for Node {
        async fn ips(&self) -> Result<Vec<IpAddr>> {
            Ok(Vec::new())
        }
        async fn whois(&self, _peer: SocketAddr) -> Result<String> {
            Ok("vm.example.ts.net.".into())
        }
    }

    struct Keys;

    #[async_trait]
    impl HostKeys for Keys {
        async fn get(&self, _host: &str) -> Result<Option<KnownHost>> {
            Ok(Some(KnownHost {
                name: "vm".into(),
                tailnet: "vm.example.ts.net".into(),
                keys: vec![key()],
            }))
        }
    }

    struct Nothing;

    #[async_trait]
    impl Inbound for Nothing {
        async fn on(&self, _host: &str, _method: &str, _params: Value) -> Result<Value> {
            Ok(Value::Null)
        }
    }

    fn key() -> LinkKey {
        LinkKey::from_secret(KEY).unwrap()
    }

    fn seam() {
        // SAFETY: nextest runs each test in its own process, before any other thread reads env.
        unsafe { std::env::set_var("FLEET_TEST_LINK_LOOPBACK", "1") };
    }

    async fn listener() -> (TcpListener, SocketAddr) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        (l, a)
    }

    /// A coordinator that authenticates one worker.
    async fn coordinator() -> SocketAddr {
        let (l, addr) = listener().await;
        tokio::spawn(async move {
            let (sock, _) = l.accept().await.unwrap();
            accept(sock, &Keys, &Node).await.unwrap();
        });
        addr
    }

    async fn each(addrs: &[SocketAddr]) -> std::result::Result<Framed, String> {
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        dial_each(addrs.iter().copied(), deadline, "vm", &key()).await
    }

    #[tokio::test]
    async fn dial_moves_on_from_an_address_that_refuses() {
        seam();
        let closed = listener().await.1;
        let good = coordinator().await;
        each(&[closed, good]).await.unwrap();
    }

    #[tokio::test]
    async fn dial_moves_on_from_an_address_that_does_not_answer() {
        seam();
        // the kernel takes the connection, nobody ever answers
        let (_silent, silent) = listener().await;
        let good = coordinator().await;
        let start = Instant::now();
        each(&[silent, good]).await.unwrap();
        assert!(start.elapsed() < HANDSHAKE_TIMEOUT);
    }

    #[tokio::test]
    async fn dial_shares_one_budget() {
        seam();
        let (_a, a) = listener().await;
        let (_b, b) = listener().await;
        let start = Instant::now();
        let err = each(&[a, b]).await.expect_err("no answer");
        assert!(err.contains("timed out"), "{err}");
        let took = start.elapsed();
        assert!(
            took < HANDSHAKE_TIMEOUT + Duration::from_millis(500),
            "{took:?}"
        );
    }

    #[tokio::test]
    async fn dial_skips_addresses_outside_the_ranges() {
        seam();
        let (l, _) = listener().await;
        let port = l.local_addr().unwrap().port();
        let outside = SocketAddr::from(([127, 0, 0, 2], port));
        let err = each(&[outside]).await.expect_err("refused");
        assert_eq!(err, "not a tailnet address");
        let good = coordinator().await;
        each(&[outside, good]).await.unwrap();
    }

    #[tokio::test]
    async fn a_cancelled_request_leaves_nothing_pending() {
        let (l, addr) = listener().await;
        let client = TcpStream::connect(addr).await.unwrap();
        let (_server, _) = l.accept().await.unwrap();
        let peer = run_conn(
            handshake_framed(client),
            "vm".into(),
            Role::Coordinator,
            Arc::new(Nothing),
            Caps::default(),
        );
        let waiting = || peer.shared.pending().as_ref().map(HashMap::len);
        let call = peer.request("host.peek", Value::Null, Duration::from_secs(60));
        // long enough to send, then dropped
        assert!(timeout(Duration::from_millis(50), call).await.is_err());
        assert_eq!(waiting(), Some(0));
    }
}
