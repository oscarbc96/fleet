//! Unix socket JSON-RPC server: one task per connection, line framed, owner-only.
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::{UnixListener, UnixStream};
use tokio_util::codec::{Framed, LinesCodec};

use crate::paths::Paths;
use crate::protocol::*;

/// Longest accepted request line (1 MiB).
pub const MAX_LINE: usize = 1 << 20;

#[derive(Debug, thiserror::Error)]
#[error("fleetd already running")]
pub struct AlreadyRunning;

#[async_trait]
pub trait Handler: Send + Sync {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, RpcError>;

    /// Take over the connection for a long-lived `subscribe` stream. The handler writes the
    /// reply itself. Default: not supported.
    async fn subscribe(&self, id: Option<u64>, _params: Value, stream: UnixStream) {
        use tokio::io::AsyncWriteExt;
        let resp = Response::err(
            id,
            RpcError::new(ERR_UNKNOWN_METHOD, "unknown method subscribe"),
        );
        let mut stream = stream;
        if let Ok(line) = serde_json::to_string(&resp) {
            let _ = stream.write_all(format!("{line}\n").as_bytes()).await;
        }
    }

    /// Called after the reply to `method` has been written and flushed.
    async fn after_reply(&self, _method: &str) {}
}

/// Bind the socket (refusing when a live daemon answers) and serve forever.
pub async fn serve(paths: &Paths, handler: Arc<dyn Handler>) -> anyhow::Result<()> {
    serve_bound(paths, bind(paths)?, handler).await
}

/// A bound socket plus the singleton lock that guards it.
pub type Bound = (UnixListener, std::fs::File);

/// Serve on a socket already taken with [`bind`], so the daemon can claim the singleton
/// before it opens the store.
pub async fn serve_bound(
    paths: &Paths,
    bound: Bound,
    handler: Arc<dyn Handler>,
) -> anyhow::Result<()> {
    let (listener, _lock) = bound;
    tracing::info!(socket = %paths.socket_path.display(), pid = std::process::id(), "fleetd started");
    let socket = paths.socket_path.display().to_string();
    loop {
        let (stream, _) = listener.accept().await?;
        let handler = handler.clone();
        let socket = socket.clone();
        tokio::spawn(async move {
            if let Err(e) = connection(stream, handler, socket).await {
                tracing::debug!(error = %e, "connection ended");
            }
        });
    }
}

/// Take the exclusive lock, then connect-check, remove a stale socket and bind.
/// The returned lock file must be kept alive for as long as the socket is served.
pub fn bind(paths: &Paths) -> anyhow::Result<Bound> {
    use std::os::fd::AsRawFd;
    let sock = &paths.socket_path;
    if let Some(dir) = sock.parent() {
        std::fs::create_dir_all(dir)?;
        // The socket lives in an owner-only directory, so no umask juggling is needed.
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(paths.state_dir.join("fleetd.lock"))?;
    // SAFETY: flock on a valid open fd.
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(AlreadyRunning.into());
    }
    if StdUnixStream::connect(sock).is_ok() {
        return Err(AlreadyRunning.into());
    }
    match std::fs::remove_file(sock) {
        Ok(()) => tracing::info!(path = %sock.display(), "removed stale socket"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    // Bind under a private name, fix the mode, then rename into place: a client that connects
    // the moment the socket appears never sees a wider mode.
    let tmp = sock.with_extension(format!("tmp{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let listener = UnixListener::bind(&tmp)?;
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    std::fs::rename(&tmp, sock)?;
    Ok((listener, lock))
}

async fn connection(
    stream: UnixStream,
    handler: Arc<dyn Handler>,
    socket: String,
) -> anyhow::Result<()> {
    let peer = stream.peer_cred()?;
    // SAFETY: getuid has no preconditions.
    if peer.uid() != unsafe { libc::getuid() } {
        anyhow::bail!("rejected peer uid {}", peer.uid());
    }
    let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_LINE));
    let mut greeted = false;
    while let Some(line) = framed.next().await {
        // An over-long line is an error here: drop the connection, the daemon carries on.
        let line = line?;
        if greeted
            && let Ok(req) = serde_json::from_str::<Request>(&line)
            && req.jsonrpc == "2.0"
            && req.method == "subscribe"
        {
            let stream = framed.into_inner();
            let id = req.id;
            handler.subscribe(id, req.params, stream).await;
            return Ok(());
        }
        let (resp, method) = respond(&line, &handler, &socket, &mut greeted).await;
        if let Some(resp) = resp {
            framed.send(serde_json::to_string(&resp)?).await?;
        }
        if let Some(m) = method {
            handler.after_reply(&m).await;
        }
    }
    Ok(())
}

async fn respond(
    line: &str,
    handler: &Arc<dyn Handler>,
    socket: &str,
    greeted: &mut bool,
) -> (Option<Response>, Option<String>) {
    let req: Request = match serde_json::from_str(line) {
        Ok(r) => r,
        Err(e) => {
            let e = RpcError::new(ERR_PARSE, format!("parse error: {e}"));
            return (Some(Response::err(None, e)), None);
        }
    };
    let reject =
        |code: i64, msg: &str| (Some(Response::err(req.id, RpcError::new(code, msg))), None);
    if req.jsonrpc != "2.0" {
        return reject(ERR_INVALID_REQUEST, "jsonrpc must be \"2.0\"");
    }
    if !*greeted && !STABLE_METHODS.contains(&req.method.as_str()) {
        return reject(ERR_INVALID_REQUEST, "first call must be hello");
    }
    let result = match req.method.as_str() {
        "hello" => {
            let r = hello(req.params.clone(), socket);
            *greeted = r.is_ok();
            r
        }
        "status" => status(socket),
        _ => handler.handle(&req.method, req.params.clone()).await,
    };
    let ok = result.is_ok();
    // Notifications (no id) get no reply.
    let resp = req.id.map(|id| match result {
        Ok(v) => Response::ok(Some(id), v),
        Err(e) => Response::err(Some(id), e),
    });
    (resp, ok.then_some(req.method))
}

fn info(socket: &str) -> Result<Value, RpcError> {
    let result = HelloResult {
        daemon_version: env!("CARGO_PKG_VERSION").into(),
        protocol: PROTOCOL_VERSION,
        pid: std::process::id(),
        socket: socket.into(),
    };
    serde_json::to_value(result).map_err(|e| RpcError::new(-32603, e.to_string()))
}

/// Stable across protocol majors: who is running, without the version gate.
fn status(socket: &str) -> Result<Value, RpcError> {
    info(socket)
}

fn hello(params: Value, socket: &str) -> Result<Value, RpcError> {
    let p: HelloParams =
        serde_json::from_value(params).map_err(|e| RpcError::new(ERR_BAD_PARAMS, e.to_string()))?;
    if p.protocol.0 != PROTOCOL_VERSION.0 {
        return Err(RpcError::new(
            ERR_VERSION_MISMATCH,
            format!(
                "protocol mismatch (client {}.{}, fleetd {}.{}): restart fleetd with `{} daemon restart`",
                p.protocol.0,
                p.protocol.1,
                PROTOCOL_VERSION.0,
                PROTOCOL_VERSION.1,
                crate::BIN_NAME
            ),
        ));
    }
    info(socket)
}
