//! Worker side of the link: queues what the hub must hear about its runs, dials the hub, sends
//! beats and drains the outbox. An entry leaves the outbox only when the hub acks its uuid, so a
//! lost connection or a restart resends it and the hub applies it once.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jiff::Timestamp;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

use crate::buildlock;
use crate::config::{self, Config};
use crate::hosts::{link_version, scaled};
use crate::link::auth::{LinkKey, Role};
use crate::link::conn::{self, Backoff, Caps, Inbound, Peer};
use crate::link::exec::Executor;
use crate::link::tailnet::TailscaleCli;
pub use crate::link::wire::REPORT_MAX;
use crate::link::wire::{
    AccountSeen, Ack, Beat, GitFacts, HelloParams, HelloReply, HostCall, LaunchRef, OpState,
    ReportParams, SignalBody, SignalEnvelope, SignalReply, is_beat_name,
};
use crate::probe::{MacSampler, Sampler, SystemSample};
use crate::redact::redact;
use crate::rpc::server::MAX_LINE;
use crate::secrets::{OpCli, SecretSource};
use crate::spawn::SpawnCtx;
use crate::state::WorkerState;
use crate::store::gate::read_report;
use crate::store::{LinkLaunch, OutboxEntry, RunId, SpoolOp, Store};
use crate::{Error, Result};

mod stops;
use stops::Stops;

const REPORT_HEAD: usize = 192 * 1024;
const REPORT_TAIL: usize = 48 * 1024;
/// Most bytes of a note, question or message carried by a signal.
pub(crate) const TEXT_MAX: usize = 16 * 1024;
/// Most bytes of a status word.
const WORD_MAX: usize = 64;
/// What the hub takes in a beat.
const BEAT_RUNTIMES: usize = 16;
const BEAT_ACCOUNTS: usize = 64;
/// An outbox whose oldest entry is older than this is worth a warning.
const STALE_OUTBOX: Duration = Duration::from_secs(3600);
/// Between two warnings of the same kind.
const WARN_EVERY: Duration = Duration::from_secs(600);
const BATCH: usize = 32;
const BATCH_BYTES: usize = 512 * 1024;
/// Room for the request around the params, under the line limit.
const ENVELOPE: usize = 4096;
const GIT_LIMIT: Duration = Duration::from_secs(10);
const OP_LIMIT: Duration = Duration::from_secs(30);

/// The owner ended a run of the hub on this host.
pub(crate) const CLOSED_REASON: &str = "closed_on_host";
/// Reason of a notice for a launch that waits on this host: the hub leaves the run as it is.
pub(crate) const WAITS_REASON: &str = "launch_waits";
const REPORT: &str = "report";
const SIGNAL: &str = "signal";

/// Set when a vault call found 1Password locked: probe again at once.
static OP_LOCK: Notify = Notify::const_new();

pub fn op_lock_seen() {
    OP_LOCK.notify_one();
}

// ---- which launch the hub knows ----

/// The link rows of one local run, oldest first.
pub(crate) async fn links_of(store: &dyn Store, run: RunId) -> Result<Vec<LinkLaunch>> {
    let mut links = store.link_launches().await?;
    links.retain(|l| l.local_run == run);
    Ok(links)
}

/// Marks a launch id this host made: the hub knows it only once it is announced.
pub(crate) fn own_key(launch_id: &str) -> String {
    format!("link_own:{launch_id}")
}

/// Whether the hub knows this launch: it gave the id, or it was announced to it.
pub(crate) async fn known(store: &dyn Store, l: &LinkLaunch) -> Result<bool> {
    Ok(l.spawned.is_some() || store.meta_get(&own_key(&l.launch_id)).await?.is_none())
}

/// The newest of `links` (oldest first). One that was stopped before it opened hides no other.
pub(crate) async fn newest(store: &dyn Store, links: &[LinkLaunch]) -> Result<Option<LinkLaunch>> {
    for l in links.iter().rev() {
        if l.stopped_at.is_none() || store.launch_run(&l.launch_id).await?.is_some() {
            return Ok(Some(l.clone()));
        }
    }
    Ok(links.last().cloned())
}

/// The newest of `links` (oldest first) the hub knows. One that never opened loses, as in
/// [`Store::link_launch_of_run`]: the hub judges what it hears against a launch that did.
pub(crate) async fn last_known(
    store: &dyn Store,
    links: &[LinkLaunch],
) -> Result<Option<LinkLaunch>> {
    let mut unopened = None;
    for l in links.iter().rev() {
        if known(store, l).await? {
            if store.launch_run(&l.launch_id).await?.is_some() {
                return Ok(Some(l.clone()));
            }
            unopened.get_or_insert_with(|| l.clone());
        }
    }
    Ok(unopened)
}

/// `reason` plus the last launch the hub knows: a notice keyed by it goes once per episode.
pub(crate) async fn episode_key(store: &dyn Store, run: RunId, reason: &str) -> Result<String> {
    let links = links_of(store, run).await?;
    Ok(match last_known(store, &links).await? {
        Some(l) => format!("{reason}/{}", l.launch_id),
        None => reason.into(),
    })
}

// ---- what goes into the outbox ----

/// The newest link row of a local run; `None` for a run the hub does not know.
pub async fn linked_launch(store: &dyn Store, run: RunId) -> Result<Option<LinkLaunch>> {
    store.link_launch_of_run(run).await
}

fn launch_ref(link: &LinkLaunch) -> LaunchRef {
    LaunchRef {
        run: link.hub_run,
        launch_id: link.launch_id.clone(),
        launch_n: link.hub_n,
    }
}

fn row(
    uuid: String,
    kind: &str,
    link: &LinkLaunch,
    body: &impl Serialize,
    ts_ms: i64,
) -> Result<OutboxEntry> {
    Ok(OutboxEntry {
        uuid,
        kind: kind.into(),
        launch_id: link.launch_id.clone(),
        body: serde_json::to_string(body)
            .map_err(|_| Error::Other("cannot encode a link signal".into()))?,
        created_at: ts_ms,
    })
}

pub(crate) fn signal_row(
    uuid: String,
    link: &LinkLaunch,
    body: &SignalBody,
    ts_ms: i64,
) -> Result<OutboxEntry> {
    let envelope = SignalEnvelope {
        uuid: uuid.clone(),
        at: launch_ref(link),
        ts_ms,
        body: serde_json::to_value(body)
            .map_err(|_| Error::Other("cannot encode a link signal".into()))?,
    };
    row(uuid, SIGNAL, link, &envelope, ts_ms)
}

/// Queue one signal about a linked launch.
pub async fn push_signal(store: &dyn Store, link: &LinkLaunch, body: SignalBody) -> Result<()> {
    let uuid = Uuid::new_v4().to_string();
    let entry = signal_row(uuid, link, &body, Timestamp::now().as_millisecond())?;
    store.link_outbox_push(&entry).await?;
    Ok(())
}

/// Queue one signal unless `(run, key)` was queued before; the mark and the row are one write.
pub async fn push_signal_once(
    store: &dyn Store,
    link: &LinkLaunch,
    key: &str,
    body: SignalBody,
) -> Result<bool> {
    let uuid = Uuid::new_v4().to_string();
    let entry = signal_row(uuid, link, &body, Timestamp::now().as_millisecond())?;
    store
        .link_outbox_push_once(link.local_run, key, &entry)
        .await
}

/// An owner notice about a run of the hub goes to the hub, not to this machine's owner. `None`
/// for a local run; else whether it was queued now (once per `key`).
pub async fn hub_notice(
    store: &dyn Store,
    run: RunId,
    key: &str,
    reason: &str,
    text: &str,
) -> Result<Option<bool>> {
    // under the newest launch the hub knows: it drops a notice under one it never heard of
    let links = links_of(store, run).await?;
    let Some(link) = last_known(store, &links).await? else {
        return Ok(None);
    };
    let body = SignalBody::NeedsOwner {
        reason: reason.into(),
        text: signal_text(text),
    };
    push_signal_once(store, &link, key, body).await.map(Some)
}

/// Tell the hub that its `run` was answered from the inbox of this host. Nothing for a local run.
pub(crate) async fn hub_resumed(store: &dyn Store, run: RunId, delivered: &str) -> Result<()> {
    let links = links_of(store, run).await?;
    let Some(link) = last_known(store, &links).await? else {
        return Ok(());
    };
    let text = signal_text(delivered);
    push_signal(store, &link, SignalBody::Resumed { text }).await
}

/// Tell the hub that its `run` was ended by hand on this host. Nothing for a local run.
pub(crate) async fn hub_closed(
    store: &dyn Store,
    run: &crate::store::RunRow,
    how: &str,
) -> Result<()> {
    let key = episode_key(store, run.id, CLOSED_REASON).await?;
    let text = format!("{} was {how} by hand on its worker host", run.ticket);
    hub_notice(store, run.id, &key, CLOSED_REASON, &text).await?;
    Ok(())
}

/// `text` without control characters; line breaks and tabs stay.
fn clean(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '\n' | '\r' | '\t' => c,
            c if c.is_control() => ' ',
            c => c,
        })
        .collect()
}

fn cut(text: String, max: usize) -> String {
    text[..text.floor_char_boundary(max)].to_owned()
}

/// Redacted, without control characters and cut to what a signal carries.
pub fn signal_text(text: &str) -> String {
    cut(clean(&redact(text)), TEXT_MAX)
}

/// How long the oldest message for the hub has waited, once that is over an hour.
pub async fn stale_outbox(store: &dyn Store) -> Option<Duration> {
    let head = store.link_outbox_head(1, usize::MAX).await.ok()?;
    let waited = Timestamp::now().as_millisecond() - head.first()?.created_at;
    let waited = Duration::from_millis(u64::try_from(waited).ok()?);
    (waited > STALE_OUTBOX).then_some(waited)
}

/// A report as it travels: redacted, without control characters (their JSON escapes would break
/// the line limit) and, past [`REPORT_MAX`], its head and tail around a line naming the file.
pub fn cap_report(text: &str, path_note: &str) -> String {
    let clean = clean(&redact(text));
    if clean.len() <= REPORT_MAX {
        return clean;
    }
    let head = clean.floor_char_boundary(REPORT_HEAD);
    let tail = clean.ceil_char_boundary(clean.len() - REPORT_TAIL);
    format!(
        "{}\n[cut: the full report is `{path_note}` on the worker host]\n{}",
        &clean[..head],
        &clean[tail..]
    )
}

async fn git_line(dir: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = tokio::process::Command::new("git");
    cmd.arg("-C")
        .arg(dir)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = timeout(GIT_LIMIT, cmd.output()).await.ok()?.ok()?;
    let line = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !line.is_empty()).then_some(line)
}

/// `owner/name` of a remote URL; `None` for a plain path.
fn repo_name(url: &str) -> Option<String> {
    let url = url.trim_end_matches('/');
    let url = url.strip_suffix(".git").unwrap_or(url);
    let path = match url.split_once("://") {
        Some(("file", _)) => return None,
        Some((_, rest)) => rest.split_once('/')?.1,
        None => url.split_once(':')?.1,
    };
    let mut parts = path.rsplit('/');
    let (name, owner) = (parts.next()?, parts.next()?);
    (!name.is_empty() && !owner.is_empty()).then(|| format!("{owner}/{name}"))
}

/// Repository, branch and head of the run's working directory, as far as git knows them.
pub(crate) async fn git_facts(store: &dyn Store, link: &LinkLaunch) -> Result<Option<GitFacts>> {
    let run = store.get_run(link.local_run).await?;
    let Some(dir) = run.cwd.as_deref() else {
        return Ok(None);
    };
    // the hub is about to hear a head of a half done rebase: its reviewer must not keep it
    if run.kind == crate::paths::RunKind::Work && crate::review::stopped_rebase(&run) {
        store
            .meta_set(&crate::review::rebase_seen_key(run.id), "1")
            .await?;
    }
    let dir = PathBuf::from(dir);
    let repo = git_line(&dir, &["remote", "get-url", "origin"])
        .await
        .and_then(|u| repo_name(&u));
    let branch = git_line(&dir, &["symbolic-ref", "--short", "-q", "HEAD"]).await;
    let head = git_line(&dir, &["rev-parse", "HEAD"]).await;
    let known = repo.is_some() || branch.is_some() || head.is_some();
    Ok(known.then_some(GitFacts { repo, branch, head }))
}

/// The report a `review`/`done` set or a `report` op carries, with the path to name in it.
fn report_of(op: &SpoolOp) -> Option<(String, PathBuf)> {
    let (run_dir, staged) = match op {
        SpoolOp::Set(p) if matches!(p.state, WorkerState::Review | WorkerState::Done) => {
            (&p.run_dir, None)
        }
        // live, the new report is still staged under the entry's name
        SpoolOp::Report(p) => {
            let staged = p.entry.parse::<Uuid>().ok();
            (&p.run_dir, staged.map(|id| format!("report.md.new.{id}")))
        }
        _ => return None,
    };
    let path = Path::new(run_dir).join("report.md");
    let mut bytes = staged.and_then(|name| read_report(&path.with_file_name(name)));
    if bytes.is_none() {
        bytes = read_report(&path);
    }
    let text = String::from_utf8_lossy(&bytes?).into_owned();
    (!text.trim().is_empty()).then_some((text, path))
}

fn forwarded(op: &SpoolOp) -> SpoolOp {
    let mut op = op.clone();
    match &mut op {
        SpoolOp::Set(p) => p.note = p.note.as_deref().map(signal_text),
        SpoolOp::Ask(p) => p.question = signal_text(&p.question),
        SpoolOp::Status(p) => {
            p.msg = p.msg.as_deref().map(signal_text);
            p.state = cut(clean(&p.state), WORD_MAX);
            p.kind = p.kind.as_deref().map(|k| cut(clean(k), WORD_MAX));
        }
        SpoolOp::Report(_) | SpoolOp::OpencodeEvent(_) => {}
    }
    op
}

/// The outbox rows of one applied op: a report goes before the signal that relies on it.
pub(crate) fn entries(
    link: &LinkLaunch,
    uuid: &str,
    op: &SpoolOp,
    ts_ms: i64,
    git: Option<GitFacts>,
) -> Result<Vec<OutboxEntry>> {
    let mut out = Vec::new();
    if let Some((text, path)) = report_of(op) {
        let id = Uuid::new_v4().to_string();
        let report = ReportParams {
            uuid: id.clone(),
            at: launch_ref(link),
            text: cap_report(&text, &path.display().to_string()),
        };
        out.push(row(id, REPORT, link, &report, ts_ms)?);
    }
    let body = SignalBody::Spool {
        op: forwarded(op),
        git,
    };
    out.push(signal_row(uuid.to_owned(), link, &body, ts_ms)?);
    Ok(out)
}

// ---- the beat ----

#[async_trait]
pub trait OpProbe: Send + Sync {
    async fn state(&self) -> OpState;
}

/// `op vault list`: its output is discarded and its errors only searched for lock words.
pub struct OpCliProbe {
    bin: PathBuf,
    limit: Duration,
}

impl OpCliProbe {
    pub fn new(bin: PathBuf, limit: Duration) -> Self {
        OpCliProbe { bin, limit }
    }
}

#[async_trait]
impl OpProbe for OpCliProbe {
    async fn state(&self) -> OpState {
        let child = tokio::process::Command::new(&self.bin)
            .args(["vault", "list"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn();
        let mut child = match child {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return OpState::Missing,
            Err(_) => return OpState::Unknown,
        };
        let run = async {
            let mut err = Vec::new();
            if let Some(mut pipe) = child.stderr.take() {
                let _ = pipe.read_to_end(&mut err).await;
            }
            (child.wait().await, err)
        };
        match timeout(self.limit, run).await {
            // a prompt nobody answered
            Err(_) => OpState::Locked,
            Ok((Ok(status), _)) if status.success() => OpState::Unlocked,
            Ok((_, err)) if crate::secrets::lock_message(&String::from_utf8_lossy(&err)) => {
                OpState::Locked
            }
            Ok(_) => OpState::Unknown,
        }
    }
}

/// What a host says about itself. Accounts go by name and runtime only. The hub refuses a whole
/// beat for one name outside its rules or one list too long, so those are left out.
pub fn beat(
    cfg: &Config,
    sample: SystemSample,
    live: Vec<LaunchRef>,
    lock_used: u32,
    op: OpState,
    runtimes: Vec<String>,
) -> Beat {
    Beat {
        sample,
        live,
        lock_used,
        lock_total: buildlock::SLOTS.len() as u32,
        op,
        accounts: cfg
            .accounts
            .iter()
            .filter(|(name, _)| is_beat_name(name))
            .take(BEAT_ACCOUNTS)
            .map(|(name, a)| AccountSeen {
                name: name.clone(),
                runtime: a.runtime.clone(),
            })
            .collect(),
        runtimes: runtimes
            .into_iter()
            .filter(|r| is_beat_name(r))
            .take(BEAT_RUNTIMES)
            .collect(),
        version: env!("CARGO_PKG_VERSION").into(),
        link: link_version(),
    }
}

// ---- the connection ----

#[derive(Debug, Clone)]
pub struct Timers {
    pub beat: Duration,
    /// Longest a request waits for its answer before the link is dropped.
    pub reply: Duration,
    /// How often an empty outbox is looked at.
    pub poll: Duration,
    /// Wait between tries while the held launches cannot be read.
    pub retry: Duration,
    pub op_probe: Duration,
    /// Beats refused for this long drop the link.
    pub beat_refused: Duration,
}

impl Default for Timers {
    fn default() -> Self {
        Timers {
            beat: scaled(Duration::from_secs(15)),
            reply: Duration::from_secs(15),
            poll: Duration::from_millis(500),
            retry: Duration::from_secs(2),
            op_probe: Duration::from_secs(300),
            beat_refused: Duration::from_secs(120),
        }
    }
}

/// A warning at most every [`WARN_EVERY`].
#[derive(Default)]
struct Sparse(Option<Instant>);

impl Sparse {
    fn due(&mut self) -> bool {
        if self.0.is_some_and(|t| t.elapsed() < WARN_EVERY) {
            return false;
        }
        self.0 = Some(Instant::now());
        true
    }
}

/// The answer to a call that arrives while the daemon stops.
fn stopping(method: &str) -> Error {
    Error::HostAway(format!("{method}: the host is stopping"))
}

/// Calls of the hub, run by the executor; none once the daemon stops.
struct ExecInbound(Arc<Executor>, Arc<Stops>, watch::Receiver<bool>);

#[async_trait]
impl Inbound for ExecInbound {
    async fn on(&self, _host: &str, method: &str, params: Value) -> Result<Value> {
        let bad = || Error::Other(format!("{method}: bad call"));
        if *self.2.borrow() {
            return Err(stopping(method));
        }
        let call: HostCall = serde_json::from_value(json!({"method": method, "params": params}))
            .map_err(|_| bad())?;
        self.1.requested(&call).await;
        serde_json::to_value(self.0.handle(call).await?).map_err(|_| bad())
    }
}

pub struct Service {
    ctx: Arc<SpawnCtx>,
    cfg: Config,
    exec: Arc<Executor>,
    stops: Arc<Stops>,
    addr: String,
    key_ref: String,
    pub secrets: Arc<dyn SecretSource>,
    pub probe: Arc<dyn OpProbe>,
    pub sampler: Arc<dyn Sampler>,
    pub timers: Timers,
}

impl Service {
    pub fn new(ctx: Arc<SpawnCtx>, cfg: Config) -> Result<Service> {
        let missing = |k: &str| Error::Other(format!("hub.{k} is not set"));
        let addr = cfg.hub.addr.clone().ok_or_else(|| missing("addr"))?;
        let key_ref = cfg.hub.key_ref.clone().ok_or_else(|| missing("key_ref"))?;
        let op = std::env::var_os("FLEET_OP_BIN").unwrap_or_else(|| OsString::from("op"));
        let exec = Arc::new(Executor::new(ctx.clone(), cfg.hub.clone()));
        Ok(Service {
            stops: Stops::new(exec.clone(), ctx.store.clone()),
            exec,
            ctx,
            cfg,
            addr,
            key_ref,
            secrets: Arc::new(OpCli::from_env()),
            probe: Arc::new(OpCliProbe::new(op.into(), OP_LIMIT)),
            sampler: Arc::new(MacSampler),
            timers: Timers::default(),
        })
    }

    /// Stay connected to the hub until `stop`.
    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let (op_tx, op) = watch::channel(OpState::Unknown);
        let (probe, every) = (self.probe.clone(), self.timers.op_probe);
        tokio::spawn(async move {
            loop {
                let state = probe.state().await;
                if op_tx.send(state).is_err() {
                    return;
                }
                tokio::select! {
                    _ = sleep(every) => {}
                    _ = OP_LOCK.notified() => {}
                    _ = op_tx.closed() => return,
                }
            }
        });
        tokio::spawn(watch_outbox(self.ctx.store.clone(), stop.clone()));
        let mut backoff = Backoff::default();
        let mut secret = None;
        while !*stop.borrow() {
            match self.session(&mut secret, &op, stop.clone()).await {
                Ok(up) => backoff.connected(up),
                Err(why) => tracing::warn!("link to the hub: {why}"),
            }
            tokio::select! {
                _ = sleep(backoff.next_delay()) => {}
                _ = stop.wait_for(|s| *s) => return,
            }
        }
    }

    /// The launches this host holds. Never a partial list: the hub takes a launch that is not
    /// named as lost, so this waits until Rex answers.
    async fn held(&self) -> Vec<crate::link::wire::HeldLaunch> {
        loop {
            match self.exec.held().await {
                Ok(held) => return held,
                Err(e) => tracing::warn!("cannot list the held launches yet: {e}"),
            }
            sleep(self.timers.retry).await;
        }
    }

    async fn key(&self, secret: &mut Option<String>) -> Result<LinkKey> {
        if secret.is_none() {
            let (source, reference) = (self.secrets.clone(), self.key_ref.clone());
            let read = tokio::task::spawn_blocking(move || source.read(&reference)).await;
            // the source's error can name the reference, so it is not passed on
            *secret = match read {
                Ok(Ok(s)) => Some(s),
                Ok(Err(e @ crate::secrets::SecretError::OpMissing)) => {
                    return Err(Error::Other(format!("the link key cannot be read: {e}")));
                }
                _ => return Err(Error::Other("the link key cannot be read".into())),
            };
        }
        LinkKey::from_secret(secret.as_deref().unwrap_or_default().trim())
            .inspect_err(|_| *secret = None)
    }

    /// One connection; returns how long it was up.
    async fn session(
        &self,
        secret: &mut Option<String>,
        op: &watch::Receiver<OpState>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<Duration> {
        let host = self.cfg.machine_name();
        let dial = async {
            let key = self.key(secret).await?;
            conn::dial(&self.addr, &host, &key, &TailscaleCli)
                .await
                .inspect_err(|e| {
                    // the handshake turned the key down: read it again next time
                    let e = e.to_string();
                    if e.ends_with("refused by the coordinator")
                        || e.ends_with("does not have our key")
                    {
                        *secret = None;
                    }
                })
        };
        let framed = tokio::select! {
            framed = dial => framed?,
            _ = stop.wait_for(|s| *s) => return Ok(Duration::ZERO),
        };
        let since = Instant::now();
        let inbound = Arc::new(ExecInbound(
            self.exec.clone(),
            self.stops.clone(),
            stop.clone(),
        ));
        let peer = conn::run_conn(framed, host.clone(), Role::Worker, inbound, Caps::default());
        let mut closed = peer.closed();
        let daemon = stop.clone();
        let serve = async {
            let paused = self.stops.pause().await;
            // read now: what is named here is what the hub keeps
            let hello = HelloParams {
                launches: self.held().await,
                host,
                version: env!("CARGO_PKG_VERSION").into(),
                link: link_version(),
            };
            let reply: HelloReply = self.call(&peer, "host.hello", &hello).await?;
            // the hub keeps what it does not stop; a skewed one looked at nothing
            if !reply.skewed {
                let kept = hello.launches.into_iter().map(|l| l.at);
                self.stops
                    .want(kept.filter(|at| !reply.stop.contains(&at.launch_id)));
            }
            self.stops.ask(reply.stop, &daemon);
            drop(paused);
            tokio::select! {
                r = self.beats(&peer, op) => r,
                r = self.send(&peer, reply.skewed, &daemon) => r,
            }
        };
        let end: Result<()> = tokio::select! {
            biased;
            _ = stop.wait_for(|s| *s) => Ok(()),
            r = serve => r,
            _ = closed.wait_for(|c| *c) => Ok(()),
        };
        peer.close("session over");
        if let Err(e) = end {
            tracing::warn!("link to the hub: {e}");
        }
        Ok(since.elapsed())
    }

    async fn call<T: DeserializeOwned>(
        &self,
        peer: &Peer,
        method: &str,
        params: &impl Serialize,
    ) -> Result<T> {
        let bad = || Error::Other(format!("{method}: cannot encode or decode"));
        let params = serde_json::to_value(params).map_err(|_| bad())?;
        let reply = peer
            .request(method, params, self.timers.reply)
            .await
            .map_err(|e| match e {
                // the hub's text alone does not say which call it was
                Error::HostRefused(text) => Error::HostRefused(format!("{method}: {text}")),
                e => e,
            })?;
        serde_json::from_value(reply).map_err(|_| bad())
    }

    async fn beats(&self, peer: &Peer, op: &watch::Receiver<OpState>) -> Result<()> {
        let mut live = Vec::new();
        let mut refused_since = None;
        let (mut failed, mut left_out) = (Sparse::default(), Sparse::default());
        loop {
            // Rex silent: say what was last known rather than "nothing runs"
            if let Ok(held) = self.exec.held().await {
                live = held.into_iter().filter(|h| h.alive).map(|h| h.at).collect();
            }
            let (sampler, disk) = (self.sampler.clone(), self.ctx.paths.state_dir.clone());
            let sample = tokio::task::spawn_blocking(move || sampler.sample(&disk))
                .await
                .map_err(|_| Error::Other("the system sample panicked".into()))
                .and_then(|r| r);
            let sample = match sample {
                Ok(sample) => sample,
                Err(e) => {
                    if failed.due() {
                        tracing::warn!("no beat, the system sample failed: {e}");
                    }
                    sleep(self.timers.beat).await;
                    continue;
                }
            };
            let dir = &self.ctx.paths.buildlock_dir;
            let lock_used = buildlock::SLOTS
                .iter()
                .map(|s| dir.join(s))
                .filter(|d| d.is_dir() && !buildlock::is_stale(d, &*self.ctx.clock))
                .count() as u32;
            let env = |k: &str| std::env::var(k).ok();
            let runtimes = self
                .cfg
                .runtimes
                .iter()
                .filter(|(_, r)| crate::doctor::find_bin(Path::new(&r.command), &env).is_some())
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>();
            let state = *op.borrow();
            let found = runtimes.len();
            let beat = beat(&self.cfg, sample, live.clone(), lock_used, state, runtimes);
            let cut = found - beat.runtimes.len() + self.cfg.accounts.len() - beat.accounts.len();
            if cut > 0 && left_out.due() {
                tracing::warn!(cut, "names left out of the beat: the hub would refuse it");
            }
            match self.call::<Ack>(peer, "host.beat", &beat).await {
                Ok(_) => refused_since = None,
                // the hub did not take it: the link is fine, until that lasts
                Err(e) if is_error_reply(&e) => {
                    let since = *refused_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= self.timers.beat_refused {
                        return Err(e);
                    }
                    if failed.due() {
                        tracing::warn!("the hub refused a beat: {e}");
                    }
                }
                Err(e) => return Err(e),
            }
            sleep(self.timers.beat).await;
        }
    }

    /// Drain the outbox in order. A hub of another link version gets nothing.
    async fn send(&self, peer: &Peer, skewed: bool, daemon: &watch::Receiver<bool>) -> Result<()> {
        if skewed {
            std::future::pending::<()>().await;
        }
        let store = &*self.ctx.store;
        let mut refused = Backoff::default();
        let mut stalled = Backoff::default();
        loop {
            let head = store.link_outbox_head(BATCH, BATCH_BYTES).await?;
            let Some(first) = head.first() else {
                sleep(self.timers.poll).await;
                continue;
            };
            if first.kind == REPORT {
                match sendable::<ReportParams>(first) {
                    Some(report) => {
                        let reply: Result<Ack> = self.call(peer, "host.report", &report).await;
                        if answered(reply, &mut refused).await?.is_none() {
                            continue;
                        }
                    }
                    None => tracing::warn!(uuid = %first.uuid, "dropping an unsendable report"),
                }
                store
                    .link_outbox_ack(std::slice::from_ref(&first.uuid))
                    .await?;
                continue;
            }
            let (mut signals, mut ids, mut unsendable) = (Vec::new(), Vec::new(), Vec::new());
            for entry in head.iter().take_while(|e| e.kind != REPORT) {
                match sendable::<SignalEnvelope>(entry) {
                    Some(s) => {
                        signals.push(s);
                        ids.push(entry.uuid.clone());
                    }
                    None => unsendable.push(entry.uuid.clone()),
                }
            }
            if !unsendable.is_empty() {
                tracing::warn!(count = unsendable.len(), "dropping unsendable signals");
                store.link_outbox_ack(&unsendable).await?;
                continue;
            }
            let params = json!({ "signals": signals });
            let reply = self.call::<SignalReply>(peer, "host.signal", &params).await;
            let Some(reply) = answered(reply, &mut refused).await? else {
                continue;
            };
            let sent = ids.len();
            ids.retain(|id| reply.acked.contains(id));
            self.stops.ask(reply.stop, daemon);
            store.link_outbox_ack(&ids).await?;
            // the hub could not take the rest yet: do not send it straight back
            if ids.len() < sent {
                sleep(stalled.next_delay()).await;
            } else {
                stalled = Backoff::default();
            }
        }
    }
}

/// An answer that is an error, as opposed to a lost or silent link.
fn is_error_reply(e: &Error) -> bool {
    matches!(e, Error::HostRefused(_))
}

/// Say in the log that messages for the hub are piling up.
async fn watch_outbox(store: Arc<dyn Store>, mut stop: watch::Receiver<bool>) {
    let mut said = Sparse::default();
    loop {
        if let Some(age) = stale_outbox(&*store).await
            && said.due()
        {
            let min = age.as_secs() / 60;
            tracing::warn!(min, "messages for the hub are waiting");
        }
        tokio::select! {
            _ = sleep(Duration::from_secs(60)) => {}
            _ = stop.wait_for(|s| *s) => return,
        }
    }
}

/// `None` after an error reply, as for a run the hub is still spawning: the link is fine and the
/// entries stay queued, so wait and send them again. A lost or silent link is an error.
async fn answered<T>(reply: Result<T>, backoff: &mut Backoff) -> Result<Option<T>> {
    match reply {
        Ok(v) => {
            *backoff = Backoff::default();
            Ok(Some(v))
        }
        Err(e) if is_error_reply(&e) => {
            tracing::warn!("the hub did not take it yet: {e}");
            sleep(backoff.next_delay()).await;
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// The stored body, when it decodes and fits a line. A batch is bounded by its bytes, so only a
/// single oversized entry can fail the size.
fn sendable<T: DeserializeOwned>(entry: &OutboxEntry) -> Option<T> {
    if entry.body.len() > MAX_LINE - ENVELOPE {
        return None;
    }
    serde_json::from_str(&entry.body).ok()
}

/// Start dialing the hub in the background. A config without `hub.addr` or `hub.key_ref` leaves
/// the machine unconnected, and the daemon running.
pub async fn start(ctx: &Arc<SpawnCtx>, stop: watch::Receiver<bool>) -> Result<()> {
    let (cfg, _) = config::load(&ctx.paths, None, &toml::Table::new())?;
    match Service::new(ctx.clone(), cfg) {
        Ok(service) => {
            tokio::spawn(service.run(stop));
        }
        Err(e) => tracing::warn!("not dialing the hub: {e}"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stopping_host_did_nothing() {
        let e = stopping("host.spawn");
        assert!(
            matches!(&e, Error::HostAway(t) if t == "host.spawn: the host is stopping"),
            "{e:?}"
        );
    }
}
