//! Coordinator (hub) side of the link: accepts the worker hosts, keeps each one's state in the
//! `hosts` table and carries the hub's calls to them.
//!
//! One connection per host. Every write of a host's row happens under one lock, and a call that
//! comes from a connection that has since been replaced writes nothing.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::clock::Clock;
use crate::config::{self, HostCfg, HostRole, HubCfg};
use crate::events::{EventKind, Hub};
use crate::hosts::{self, SKEWED_REASON, STRANDED_REASON, Timers, next_state, scaled};
use crate::link::HostLink;
use crate::link::apply::{apply_batch, apply_report};
use crate::link::auth::{LinkKey, Role};
use crate::link::conn::{self, Caps, HostKeys, Inbound, KnownHost, Peer};
use crate::link::resync;
use crate::link::tailnet::{Tailnet, TailscaleCli};
use crate::link::wire::{
    Ack, Beat, Compat, HelloParams, HelloReply, HostCall, HostReply, LINK_VERSION, ReportParams,
    SignalParams, compat, is_beat_name,
};
use crate::notify::{Handoff, Notifier};
use crate::placement::{HostState, WorkerHost};
use crate::project::validate_ticket;
use crate::remote::RemoteHost;
use crate::secrets::{Cached, OpCli, SecretError, SecretSource};
use crate::spawn::SpawnCtx;
use crate::spool::SetHook;
use crate::store::{HostRow, RunFilter, Store};
use crate::{Error, Result};

pub(super) const SPAWN_TIMEOUT: Duration = Duration::from_secs(600);
const CALL_TIMEOUT: Duration = Duration::from_secs(15);
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const LISTEN_RETRY: Duration = Duration::from_secs(30);
const TICK: Duration = Duration::from_secs(1);

/// Asks a host's fleetd whether it is there, by another way than the link.
#[async_trait]
pub trait Prober: Send + Sync {
    async fn probe(&self, host: &HostCfg) -> bool;
}

/// `fleet daemon status` over Rex.
struct RexProbe {
    rex_bin: std::path::PathBuf,
}

#[async_trait]
impl Prober for RexProbe {
    async fn probe(&self, host: &HostCfg) -> bool {
        RemoteHost::new(host, &self.rex_bin)
            .control(&["fleet", "daemon", "status"], PROBE_TIMEOUT)
            .await
            .is_ok_and(|(code, _)| code == 0)
    }
}

/// What the coordinator works with.
pub struct Deps {
    pub store: Arc<dyn Store>,
    pub hub: Arc<Hub>,
    pub notifier: Arc<dyn Notifier>,
    pub clock: Arc<dyn Clock>,
    /// The configured hosts; only the worker ones are served.
    pub hosts: Vec<HostCfg>,
    pub secrets: Arc<dyn SecretSource>,
    pub net: Arc<dyn Tailnet>,
    pub probe: Arc<dyn Prober>,
    /// Where `host.signal` and `host.report` are applied; with none the host keeps them.
    pub apply: Option<(Arc<SpawnCtx>, Arc<dyn SetHook>)>,
    /// `hub.strand_after`, before the test scale.
    pub strand_after: Duration,
}

struct Conn {
    generation: u64,
    peer: Peer,
    /// When the host last said something here, or connected.
    seen: i64,
}

#[derive(Default)]
struct Host {
    row: Option<HostRow>,
    /// The newest connection opened; only its calls write.
    generation: u64,
    conn: Option<Conn>,
    probe: Option<bool>,
    probed_at: Option<i64>,
    probing: bool,
    /// The connection that sent a compatible hello; only that one takes calls.
    greeted: Option<u64>,
    /// A hello has counted as a beat and no beat has followed it.
    hello_counted: bool,
}

impl Host {
    fn connected(&self) -> bool {
        self.conn
            .as_ref()
            .is_some_and(|c| !*c.peer.closed().borrow())
    }
}

pub struct Coordinator {
    deps: Deps,
    hosts: Mutex<HashMap<String, Host>>,
    /// Held over each read, change and write of a row.
    writer: tokio::sync::Mutex<()>,
}

/// The inbound side of one connection of one host.
pub struct Session {
    coord: Arc<Coordinator>,
    host: String,
    generation: u64,
}

impl Session {
    /// Make `peer` the host's connection, unless a newer one was opened meanwhile.
    pub fn attach(&self, peer: Peer) {
        let now = self.coord.now();
        let mut hosts = self.coord.lock();
        let host = hosts.entry(self.host.clone()).or_default();
        if host.generation != self.generation {
            peer.close("replaced");
            return;
        }
        let conn = Conn {
            generation: self.generation,
            peer,
            seen: now,
        };
        if let Some(old) = host.conn.replace(conn) {
            old.peer.close("replaced");
        }
    }
}

#[async_trait]
impl Inbound for Session {
    async fn on(&self, host: &str, method: &str, params: Value) -> Result<Value> {
        if host != self.host {
            return Err(Error::Other("wrong host".into()));
        }
        self.coord
            .inbound(host, Some(self.generation), method, params)
            .await
    }
}

#[async_trait]
impl Inbound for Coordinator {
    async fn on(&self, host: &str, method: &str, params: Value) -> Result<Value> {
        self.inbound(host, None, method, params).await
    }
}

/// Log what went wrong here; the peer gets no detail.
fn internal(host: &str, e: impl std::fmt::Display) -> Error {
    tracing::warn!(host, error = %e, "link: handling a host's call failed");
    Error::Other("hub: internal error".into())
}

fn bad_params() -> Error {
    Error::Other("bad params".into())
}

/// The peer's link version, read on its own: a skewed peer may send params we cannot decode.
fn peer_link(params: &Value) -> Result<(u32, u32)> {
    params
        .get("link")
        .and_then(|v| <(u32, u32)>::deserialize(v).ok())
        .ok_or_else(bad_params)
}

/// A ticket-style id: what runtime names and launch ids look like.
fn is_id(s: &str) -> bool {
    validate_ticket(s).is_ok()
}

fn is_version(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '+' | '_' | '-'))
}

/// Sizes and text of what goes to the store: anything off refuses the whole beat.
fn check_beat(b: &Beat) -> Result<()> {
    let ok = is_version(&b.version)
        && b.live.len() <= 1024
        && b.live.iter().all(|l| is_id(&l.launch_id))
        && b.runtimes.len() <= 16
        && b.runtimes.iter().all(|r| is_id(r))
        && b.accounts.len() <= 64
        && b.accounts
            .iter()
            .all(|a| is_beat_name(&a.name) && is_id(&a.runtime));
    ok.then_some(()).ok_or_else(bad_params)
}

/// A notification to send once the writer is free.
enum Notice {
    /// Host and reason of a notice that no longer holds.
    Clear(String, &'static str),
    NeedsOwner {
        host: String,
        reason: &'static str,
        title: String,
        text: String,
    },
}

impl Coordinator {
    /// A coordinator that knows what the store last saw of each worker host.
    pub async fn load(mut deps: Deps) -> Result<Arc<Coordinator>> {
        deps.hosts.retain(|h| h.role == HostRole::Worker);
        let rows = deps.store.list_hosts().await?;
        let hosts = deps
            .hosts
            .iter()
            .map(|h| {
                let row = rows.iter().find(|r| r.name == h.name).cloned();
                let host = Host {
                    row,
                    ..Default::default()
                };
                (h.name.clone(), host)
            })
            .collect();
        Ok(Arc::new(Coordinator {
            deps,
            hosts: Mutex::new(hosts),
            writer: Default::default(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Host>> {
        self.hosts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now(&self) -> i64 {
        self.deps.clock.now().as_second()
    }

    fn cfg(&self, name: &str) -> Option<&HostCfg> {
        self.deps.hosts.iter().find(|h| h.name == name)
    }

    /// Start a new connection of `name`. From now on the older ones write nothing.
    pub fn open(self: &Arc<Self>, name: &str) -> Session {
        let mut hosts = self.lock();
        let host = hosts.entry(name.to_owned()).or_default();
        host.generation += 1;
        Session {
            coord: self.clone(),
            host: name.to_owned(),
            generation: host.generation,
        }
    }

    /// Authenticate and serve the worker hosts that connect to `listener`.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            let sock = match listener.accept().await {
                Ok((sock, _)) => sock,
                Err(e) => {
                    tracing::warn!(error = %e.kind(), "link accept failed");
                    tokio::time::sleep(TICK).await;
                    continue;
                }
            };
            let coord = self.clone();
            tokio::spawn(async move {
                // a refusal is logged by `accept`
                let Ok((host, framed)) = conn::accept(sock, &*coord, &*coord.deps.net).await else {
                    return;
                };
                let session = Arc::new(coord.open(&host));
                let peer = conn::run_conn(
                    framed,
                    host,
                    Role::Coordinator,
                    session.clone(),
                    Caps::default(),
                );
                session.attach(peer);
            });
        }
    }

    /// Age the states: close the connections of hosts that stopped beating and start the
    /// probes that are due. The handles are those probes.
    pub async fn tick(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        let now = self.now();
        let t = Timers::current();
        let secs = |d: Duration| d.as_secs_f64();
        let mut probes = Vec::new();
        for cfg in &self.deps.hosts {
            let due = {
                let mut hosts = self.lock();
                let host = hosts.entry(cfg.name.clone()).or_default();
                let idle = host.conn.as_ref().is_some_and(|c| {
                    *c.peer.closed().borrow() || (now - c.seen) as f64 >= secs(t.fresh)
                });
                if idle && let Some(c) = host.conn.take() {
                    c.peer.close("no beat");
                    // a beat already on its way counts for nothing, unless a newer
                    // connection is opening
                    if c.generation == host.generation {
                        host.generation += 1;
                    }
                }
                let beat_age = host
                    .row
                    .as_ref()
                    .filter(|r| r.state != HostState::Skewed.as_str())
                    .and_then(|r| r.last_beat)
                    .map(|b| (now - b) as f64);
                let due = !host.probing
                    && beat_age.is_some_and(|a| a >= secs(t.probe_from))
                    && host
                        .probed_at
                        .is_none_or(|p| (now - p) as f64 >= secs(t.probe_every));
                if due {
                    (host.probing, host.probed_at) = (true, Some(now));
                }
                due.then(|| host.row.as_ref().and_then(|r| r.last_beat))
            };
            if let Err(e) = self.refresh(&cfg.name).await {
                tracing::warn!(host = %cfg.name, error = %e, "host state not saved");
            }
            if let Err(e) = self.strand(&cfg.name).await {
                tracing::warn!(host = %cfg.name, error = %e, "stranded host not reported");
            }
            if let Some(beat) = due {
                let (coord, cfg) = (self.clone(), cfg.clone());
                probes.push(tokio::spawn(async move {
                    let answered = coord.deps.probe.probe(&cfg).await;
                    {
                        let mut hosts = coord.lock();
                        let host = hosts.entry(cfg.name.clone()).or_default();
                        host.probing = false;
                        // a beat since makes the answer old news
                        if host.row.as_ref().and_then(|r| r.last_beat) == beat {
                            host.probe = Some(answered);
                        }
                    }
                    if let Err(e) = coord.refresh(&cfg.name).await {
                        tracing::warn!(host = %cfg.name, error = %e, "host state not saved");
                    }
                }));
            }
        }
        probes
    }

    /// Tell the owner, once per down period, of the open runs on a host that stays down.
    async fn strand(&self, name: &str) -> Result<()> {
        let down = HostState::Down.as_str();
        let seen_down = self
            .lock()
            .get(name)
            .and_then(|h| h.row.as_ref())
            .is_some_and(|r| r.state == down);
        if !seen_down {
            return Ok(());
        }
        let Some(row) = self.stored(name).await? else {
            return Ok(());
        };
        let now = self.now();
        let Some(since) = row.down_since else {
            return Ok(());
        };
        let age = Duration::from_secs(u64::try_from(now - since).unwrap_or(0));
        if row.state != down
            || row.strand_notified_at.is_some()
            || age < scaled(self.deps.strand_after)
        {
            return Ok(());
        }
        let filter = RunFilter {
            open_only: true,
            ..Default::default()
        };
        let mut runs = Vec::new();
        let mut hub_ok = true;
        for run in self.deps.store.list_runs(filter).await? {
            if run.host.as_deref() == Some(name) {
                hub_ok &= self.deps.apply.as_ref().is_none_or(|(ctx, _)| {
                    crate::ops::may_run_here(&(ctx.cfg_for)(&run.project), &run)
                });
                let label = self.deps.store.placed(run.id).await?.and_then(|p| p.label);
                runs.push((run.id, label.unwrap_or(run.ticket)));
            }
        }
        // nothing is claimed, so a run placed later still gets the alert
        if runs.is_empty() {
            return Ok(());
        }
        runs.sort_by_key(|r| r.0);
        let text = hosts::strand_text(name, age, &runs, hub_ok);
        let event = EventKind::NeedsOwner.new_event(None, None, Some(name), &text);
        // one transaction: a claimed alert always has its event
        if !self.deps.store.claim_strand_alert(name, now, event).await? {
            return Ok(());
        }
        self.deps.hub.wake_followers();
        self.send(Some(Notice::NeedsOwner {
            host: name.to_owned(),
            reason: STRANDED_REASON,
            title: format!("fleet: host {name} needs you"),
            text,
        }))
        .await
    }

    async fn stored(&self, name: &str) -> Result<Option<HostRow>> {
        let rows = self.deps.store.list_hosts().await?;
        Ok(rows.into_iter().find(|r| r.name == name))
    }

    /// Write the state a known host has by now, if it changed.
    async fn refresh(&self, name: &str) -> Result<()> {
        let writer = self.writer.lock().await;
        let Some(old) = self.stored(name).await? else {
            return Ok(());
        };
        let notice = self.save(old.clone(), old, false).await;
        drop(writer);
        self.send(notice?).await
    }

    /// Change the row of a host that said something on connection `generation`. `change`
    /// returns whether this was a sign of life, which makes the last probe answer old news.
    async fn record(
        &self,
        name: &str,
        generation: Option<u64>,
        change: impl FnOnce(&mut HostRow, i64, &mut Host) -> bool,
    ) -> Result<()> {
        let writer = self.writer.lock().await;
        let now = self.now();
        {
            let mut hosts = self.lock();
            let host = hosts.entry(name.to_owned()).or_default();
            if generation.is_some_and(|g| g != host.generation) {
                return Err(Error::Other("connection replaced".into()));
            }
            if let Some(c) = host.conn.as_mut()
                && c.generation == host.generation
            {
                c.seen = now;
            }
        }
        let old = self.stored(name).await.map_err(|e| internal(name, e))?;
        let old = old.unwrap_or_else(|| HostRow {
            name: name.to_owned(),
            state: HostState::Never.as_str().into(),
            detail: None,
            version: None,
            link_major: None,
            link_minor: None,
            last_beat: None,
            op_state: None,
            beat: None,
            drain: false,
            down_since: None,
            strand_notified_at: None,
            updated_at: now,
        });
        let mut new = old.clone();
        {
            let mut hosts = self.lock();
            let host = hosts.entry(name.to_owned()).or_default();
            // a newer connection may have opened while the store was read
            if generation.is_some_and(|g| g != host.generation) {
                return Err(Error::Other("connection replaced".into()));
            }
            if change(&mut new, now, host) {
                (host.probe, host.probed_at) = (None, None);
            }
        }
        let notice = self.save(old, new, true).await;
        drop(writer);
        self.send(notice.map_err(|e| internal(name, e))?)
            .await
            .map_err(|e| internal(name, e))?;
        Ok(())
    }

    /// Settle the state of `new`, store it and tell of a change of state. The writer is held.
    async fn save(&self, old: HostRow, mut new: HostRow, force: bool) -> Result<Option<Notice>> {
        let now = self.now();
        let (connected, probe) = {
            let hosts = self.lock();
            let host = hosts.get(&new.name);
            (
                host.is_some_and(Host::connected),
                host.and_then(|h| h.probe),
            )
        };
        let mut state = next_state(now, &new, connected, probe);
        // a restarted hub has no probe answer yet: a host stays down until it hears something
        if state == HostState::Stale && probe.is_none() && old.state == HostState::Down.as_str() {
            state = HostState::Down;
        }
        new.state = state.as_str().into();
        new.detail = match (state, new.link_major, new.link_minor) {
            (HostState::Skewed, Some(major), Some(minor)) => Some(format!(
                "link version {major}.{minor}, the hub has {}.{}",
                LINK_VERSION.0, LINK_VERSION.1
            )),
            (HostState::Stale, ..) if probe == Some(true) && !connected => {
                Some("fleetd answers, link is down".into())
            }
            // a probe answer holds until the next beat
            (HostState::Stale, ..) if probe.is_none() => old.detail.clone(),
            _ => None,
        };
        new.down_since = match state {
            HostState::Down => new.down_since.or(Some(now)),
            HostState::Up | HostState::Locked => None,
            _ => new.down_since,
        };
        if force || new != old {
            new.updated_at = now;
            self.deps.store.upsert_host(&new).await?;
        }
        if let Some(host) = self.lock().get_mut(&new.name) {
            host.row = Some(new.clone());
        }
        if new.state == old.state {
            return Ok(None);
        }
        let stranded = old.strand_notified_at.is_some();
        self.changed(&new, &old.state, stranded).await
    }

    async fn changed(&self, row: &HostRow, was: &str, stranded: bool) -> Result<Option<Notice>> {
        let name = row.name.as_str();
        tracing::info!(host = name, from = was, to = %row.state, "host state");
        let detail = format!("{was} -> {}", row.state);
        self.deps
            .hub
            .emit(EventKind::HostState.new_event(None, None, Some(name), &detail))
            .await?;
        if row.state == HostState::Skewed.as_str() {
            let text = format!(
                "{SKEWED_REASON}: host {name} has {}, upgrade fleet there",
                row.detail.as_deref().unwrap_or("another link version")
            );
            self.deps
                .hub
                .emit(EventKind::NeedsOwner.new_event(None, None, Some(name), &text))
                .await?;
            return Ok(Some(Notice::NeedsOwner {
                host: name.to_owned(),
                reason: SKEWED_REASON,
                title: format!("fleet: host {name} needs you"),
                text,
            }));
        }
        // the store drops the mark of a stranded host when it is back
        if stranded && matches!(row.state.as_str(), "up" | "locked") {
            return Ok(Some(Notice::Clear(name.to_owned(), STRANDED_REASON)));
        }
        let skew_over = was == HostState::Skewed.as_str();
        Ok(skew_over.then(|| Notice::Clear(name.to_owned(), SKEWED_REASON)))
    }

    /// Outside the writer: the notifier runs a command and must not hold up the other hosts.
    async fn send(&self, notice: Option<Notice>) -> Result<()> {
        match notice {
            Some(Notice::Clear(host, reason)) => {
                let _ = self.deps.notifier.clear(&host, reason);
            }
            Some(Notice::NeedsOwner {
                host,
                reason,
                title,
                text,
            }) => match self.deps.notifier.host_notice(&host, reason, &title, &text) {
                Ok(Handoff::Delivered) => {}
                Ok(Handoff::Undelivered) => {
                    let detail =
                        format!("{reason}: no dash attached and macOS notifications are off");
                    let event = EventKind::Undelivered.new_event(None, None, Some(&host), &detail);
                    self.deps.hub.emit(event).await?;
                }
                Err(_) => {
                    tracing::warn!(host, "notification failed");
                    let detail = format!("{reason}: the notification failed");
                    let event = EventKind::Undelivered.new_event(None, None, Some(&host), &detail);
                    self.deps.hub.emit(event).await?;
                }
            },
            None => {}
        }
        Ok(())
    }

    async fn inbound(
        &self,
        host: &str,
        generation: Option<u64>,
        method: &str,
        params: Value,
    ) -> Result<Value> {
        if self.cfg(host).is_none() {
            return Err(Error::Other("unknown host".into()));
        }
        match method {
            "host.hello" => self.hello(host, generation, params).await,
            "host.beat" => self.beat(host, generation, params).await,
            "host.signal" | "host.report" => self.hub_apply(host, method, params).await,
            _ => Err(Error::Other("unknown method".into())),
        }
    }

    async fn hello(&self, host: &str, generation: Option<u64>, params: Value) -> Result<Value> {
        let link = peer_link(&params)?;
        let skewed = compat(link) == Compat::Skewed;
        let mut held = Vec::new();
        let version = if skewed {
            params
                .get("version")
                .and_then(Value::as_str)
                .filter(|v| is_version(v))
                .map(str::to_owned)
        } else {
            let p = HelloParams::deserialize(&params).map_err(|_| bad_params())?;
            let ids = p.launches.iter().all(|l| is_id(&l.at.launch_id));
            held = p.launches;
            Some(p.version)
                .filter(|v| ids && is_version(v))
                .ok_or_else(bad_params)?
                .into()
        };
        // Compared before the host counts as greeted: a launch sent to it from then on is not in
        // `held`, and would look lost.
        let mut plan = None;
        if !skewed && let Some((ctx, _)) = &self.deps.apply {
            // an error ends the session: the host connects and says hello again
            let p = resync::plan(ctx, host, &held)
                .await
                .map_err(|e| internal(host, e))?;
            plan = Some((ctx.clone(), p));
        }
        self.record(host, generation, |row, now, host| {
            (row.link_major, row.link_minor) = (Some(link.0), Some(link.1));
            row.version = version.or_else(|| row.version.take());
            host.greeted = (!skewed).then_some(host.generation);
            if skewed {
                return true;
            }
            // what an old beat said is no longer true of the host
            let fresh = Timers::current().fresh.as_secs_f64();
            if row.last_beat.is_none_or(|t| (now - t) as f64 >= fresh) {
                (row.beat, row.op_state) = (None, None);
            }
            // one hello stands for a beat; a host whose beats never arrive ages all the same
            let counts = !host.hello_counted;
            if counts {
                row.last_beat = Some(now);
                host.hello_counted = true;
            }
            counts
        })
        .await?;
        let mut stop = Vec::new();
        if let Some((ctx, mut plan)) = plan {
            stop = std::mem::take(&mut plan.stop);
            resync::start(ctx, host.to_owned(), plan);
        }
        let reply = HelloReply { skewed, stop };
        serde_json::to_value(reply).map_err(|e| internal(host, e))
    }

    async fn beat(&self, host: &str, generation: Option<u64>, params: Value) -> Result<Value> {
        let link = peer_link(&params)?;
        let beat = if compat(link) == Compat::Skewed {
            None
        } else {
            let beat = Beat::deserialize(&params).map_err(|_| bad_params())?;
            check_beat(&beat)?;
            let json = serde_json::to_string(&beat).map_err(|e| internal(host, e))?;
            Some((beat, json))
        };
        self.record(host, generation, |row, now, host| {
            (row.link_major, row.link_minor) = (Some(link.0), Some(link.1));
            row.last_beat = Some(now);
            host.hello_counted = false;
            if let Some((beat, json)) = beat {
                row.version = Some(beat.version);
                row.op_state = Some(hosts::op_name(beat.op).into());
                row.beat = Some(json);
            }
            true
        })
        .await?;
        serde_json::to_value(Ack {}).map_err(|e| internal(host, e))
    }

    /// Apply a host's signals or report. A failure says only that, so the host sends it
    /// again; the detail stays in the hub's log.
    async fn hub_apply(&self, host: &str, method: &str, params: Value) -> Result<Value> {
        let Some((ctx, hook)) = &self.deps.apply else {
            tracing::debug!(host, method, "link: not applied yet");
            return Err(Error::Other("not applied yet, retry later".into()));
        };
        let done: Result<Value> = async {
            if method == "host.report" {
                let p = ReportParams::deserialize(&params).map_err(|_| bad_params())?;
                apply_report(ctx, host, p).await?;
                return serde_json::to_value(Ack {}).map_err(|e| internal(host, e));
            }
            let p = SignalParams::deserialize(&params).map_err(|_| bad_params())?;
            let reply = apply_batch(ctx, Some(&**hook), Some(&**ctx), host, p.signals).await?;
            serde_json::to_value(reply).map_err(|e| internal(host, e))
        }
        .await;
        done.map_err(|e| {
            tracing::warn!(host, method, error = %e, "link: not applied");
            Error::Other("not applied, retry later".into())
        })
    }

    fn close_all(&self) {
        for host in self.lock().values_mut() {
            if let Some(c) = host.conn.take() {
                c.peer.close("shutting down");
            }
        }
    }

    /// Listen on the tailnet, trying again while it is not there, and age the states.
    async fn run(self: Arc<Self>, hub: HubCfg, name: String, mut stop: watch::Receiver<bool>) {
        let listen = async {
            let mut logged = false;
            loop {
                match conn::listen(hub.bind.as_deref(), hub.port, &*self.deps.net).await {
                    Ok(listener) => {
                        tracing::info!(port = hub.port, "link listening");
                        return self.clone().serve(listener).await;
                    }
                    // the error quotes the configured address or the tailscale output
                    Err(_) if !logged => {
                        logged = true;
                        tracing::warn!(
                            host = %name,
                            port = hub.port,
                            "link cannot listen (no tailnet address or port taken), will retry"
                        );
                    }
                    Err(_) => tracing::debug!(host = %name, "link cannot listen"),
                }
                tokio::time::sleep(LISTEN_RETRY).await;
            }
        };
        let ticks = async {
            let mut tick = tokio::time::interval(scaled(TICK).max(Duration::from_millis(50)));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                // the probes run on their own
                drop(self.tick().await);
            }
        };
        tokio::select! {
            _ = stop.wait_for(|s| *s) => {}
            _ = async { tokio::join!(listen, ticks) } => {}
        }
        self.close_all();
    }
}

#[async_trait]
impl HostKeys for Coordinator {
    async fn get(&self, host: &str) -> Result<Option<KnownHost>> {
        let Some(cfg) = self.cfg(host) else {
            return Ok(None);
        };
        let secrets = self.deps.secrets.clone();
        let refs: Vec<String> = [&cfg.key_ref, &cfg.key_ref_next]
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        // the secret tool blocks
        let read = tokio::task::spawn_blocking(move || {
            refs.iter().map(|r| secrets.read(r)).collect::<Vec<_>>()
        })
        .await
        .map_err(|e| internal(host, e))?;
        let mut keys = Vec::new();
        for secret in read {
            // the errors are fixed words: a `SecretError` may quote the reference
            let why = match secret.map(|s| LinkKey::from_secret(&s)) {
                Ok(Ok(key)) => {
                    keys.push(key);
                    continue;
                }
                Ok(Err(_)) => "too short",
                Err(SecretError::Locked) => "1Password is locked",
                Err(SecretError::OpMissing) => crate::secrets::OP_NOT_FOUND,
                Err(SecretError::Missing(_)) => "not found",
                Err(SecretError::NotARef(_)) => "not an op reference",
                Err(SecretError::Io(_)) => "lookup failed",
            };
            tracing::warn!(host, why, "link key cannot be read");
        }
        if keys.is_empty() {
            return Err(Error::Other("no link key".into()));
        }
        Ok(cfg.tailnet.clone().map(|tailnet| KnownHost {
            name: cfg.name.clone(),
            tailnet,
            keys,
        }))
    }
}

impl Coordinator {
    /// The connection a call to `host` would use, or why nothing can be sent. No I/O.
    fn usable(&self, host: &str) -> Result<Peer> {
        let no = |why: &str| Error::HostAway(format!("host {host} {why}"));
        let hosts = self.lock();
        let found = hosts.get(host);
        let state = found
            .and_then(|h| h.row.as_ref())
            .and_then(|r| HostState::parse(&r.state));
        match state {
            Some(HostState::Skewed) => return Err(no("skewed")),
            Some(HostState::Down) => return Err(no("down")),
            _ => {}
        }
        found
            .filter(|h| h.connected())
            .and_then(|h| h.conn.as_ref().filter(|c| h.greeted == Some(c.generation)))
            .map(|c| c.peer.clone())
            .ok_or_else(|| no("not connected"))
    }
}

/// Whether `reply` is of the kind that answers `call`.
fn answers(call: &HostCall, reply: &HostReply) -> bool {
    matches!(
        (call, reply),
        (
            HostCall::Spawn(_) | HostCall::Relaunch { .. },
            HostReply::Spawned(_)
        ) | (HostCall::Stop { .. }, HostReply::Stopped { .. })
            | (HostCall::Say { .. }, HostReply::Said(_))
            | (HostCall::Peek { .. }, HostReply::Screen { .. })
            | (HostCall::Focus { .. }, HostReply::Focused { .. })
            | (HostCall::Doctor, HostReply::Checks(_))
    )
}

#[async_trait]
impl HostLink for Coordinator {
    async fn call(&self, host: &str, call: HostCall) -> Result<HostReply> {
        let peer = self.usable(host)?;
        let wait = match call {
            HostCall::Spawn(_) | HostCall::Relaunch { .. } => SPAWN_TIMEOUT,
            _ => CALL_TIMEOUT,
        };
        let mut wire = serde_json::to_value(&call)
            .map_err(|_| Error::HostAway(format!("host {host} cannot take this call")))?;
        let method = wire["method"].as_str().unwrap_or_default().to_owned();
        let params = wire.get_mut("params").map(Value::take).unwrap_or(json!({}));
        let reply = peer
            .request(&method, params, wait)
            .await
            .map_err(|e| match e {
                Error::HostAway(why) => Error::HostAway(format!("host {host}: not sent, {why}")),
                Error::HostRefused(text) => Error::HostRefused(format!("host {host}: {text}")),
                Error::HostUnclear(why) => Error::HostUnclear(format!("host {host}: {why}")),
                e => e,
            })?;
        serde_json::from_value(reply)
            .ok()
            .filter(|reply| answers(&call, reply))
            .ok_or_else(|| {
                Error::HostUnclear(format!("host {host} sent a reply the hub cannot read"))
            })
    }

    async fn ready(&self, host: &str) -> Result<()> {
        self.usable(host).map(drop)
    }

    fn hosts(&self) -> Vec<WorkerHost> {
        let hosts = self.lock();
        self.deps
            .hosts
            .iter()
            .map(|c| hosts::worker_host(c, hosts.get(&c.name).and_then(|h| h.row.as_ref())))
            .collect()
    }
}

pub async fn start(
    ctx: &Arc<SpawnCtx>,
    hook: Arc<dyn SetHook>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let (cfg, _) = config::load(&ctx.paths, None, &toml::Table::new())?;
    let name = cfg.machine_name();
    let coord = Coordinator::load(Deps {
        store: ctx.store.clone(),
        hub: ctx.hub.clone(),
        notifier: ctx.notifier.clone(),
        clock: ctx.clock.clone(),
        hosts: cfg.hosts,
        secrets: Arc::new(Cached::new(OpCli::from_env())),
        net: Arc::new(TailscaleCli),
        probe: Arc::new(RexProbe {
            rex_bin: ctx.paths.rex_bin.clone(),
        }),
        apply: Some((ctx.clone(), hook)),
        strand_after: cfg.hub.strand_after,
    })
    .await?;
    let _ = ctx.link.set(coord.clone());
    tokio::spawn(coord.run(cfg.hub, name, stop));
    Ok(())
}
