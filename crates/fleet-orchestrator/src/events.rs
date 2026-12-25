//! Events: kinds, formatting, the live hub (cursor consumers, dashes, IDLE, RELOAD),
//! the subscribe stream and the `fleet events` client.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader as TokioBufReader,
};
use tokio::sync::{mpsc, watch};

use crate::clock::Clock;
use crate::link::worker;
use crate::notify::{Handoff, Notifier};
use crate::paths::Paths;
use crate::protocol::SubscribeParams;
use crate::store::{EventFilter, EventId, EventRow, NewEvent, RunRow, Store};
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    NeedsOwner,
    Blocked,
    ReviewDone,
    Changes,
    Idle,
    Reload,
    NewIssue,
    AutoStarted,
    AutoQueued,
    StateChanged,
    Spawned,
    LaunchEnded,
    Report,
    Stray,
    ProgramStatus,
    Lock,
    SpoolRefused,
    Undelivered,
    CiRed,
    CiGreen,
    CiRerun,
    CiFix,
    Merged,
    Janitor,
    Failover,
    /// An idle worker in review was ended to free memory; its session is kept.
    Parked,
    ReviewAdded,
    TicketClosed,
    TrackerSync,
    AutoStartFailed,
    /// The review queue changed (no alert of its own): the dash refreshes its review rows.
    ReviewChanged,
    /// Battery below the stop level: spawns paused. Machine-wide (no project): a judgment event
    /// that every `manager:<project>` follower receives, but no project's own queries count.
    NoSpawn,
    /// Spawns allowed again (AC or the resume level).
    NoSpawnCleared,
    /// The supervisor nudged a quiet worker.
    Nudge,
    /// A worker kept ignoring nudges while nothing changed.
    NudgeCap,
    /// A run waits on a build slot whose holder is quiet.
    HolderStalled,
    /// A run sat in a wait command past `wait_max`.
    WaitOverdue,
    /// The model refused the request; the run is paused for the owner.
    Refusal,
    /// A run waits in `blocked`, `failed` or `review` with no manager attached (no alert of its
    /// own: the review item and the notification are the alert).
    Unseen,
    /// A PR comment the owner chose to discuss with the manager (`pr.others = discuss`).
    PrComment,
    /// The PR reached the approvals it needs.
    PrApproved,
    /// A reviewer requested changes on the PR.
    PrChanges,
    /// A worker host of the hub changed state.
    HostState,
    /// An account reached its usage limit.
    AccountLimited,
    /// A run moved to another account.
    Switched,
}

impl EventKind {
    pub fn wire(&self) -> &'static str {
        match self {
            EventKind::NeedsOwner => "NEEDS_OWNER",
            EventKind::Blocked => "BLOCKED",
            EventKind::ReviewDone => "REVIEW_DONE",
            EventKind::Changes => "CHANGES",
            EventKind::Idle => "IDLE",
            EventKind::Reload => "RELOAD",
            EventKind::NewIssue => "NEW_ISSUE",
            EventKind::AutoStarted => "AUTO-STARTED",
            EventKind::AutoQueued => "AUTO-QUEUED",
            EventKind::StateChanged => "state_changed",
            EventKind::Spawned => "spawned",
            EventKind::LaunchEnded => "launch_ended",
            EventKind::Report => "report",
            EventKind::Stray => "stray",
            EventKind::ProgramStatus => "program_status",
            EventKind::Lock => "lock",
            EventKind::SpoolRefused => "spool_refused",
            EventKind::Undelivered => "undelivered",
            EventKind::CiRed => "CI_RED",
            EventKind::CiGreen => "CI_GREEN",
            EventKind::CiRerun => "CI_RERUN",
            EventKind::CiFix => "CI_FIX",
            EventKind::Merged => "MERGED",
            EventKind::Janitor => "JANITOR",
            EventKind::Failover => "FAILOVER",
            EventKind::Parked => "PARKED",
            EventKind::ReviewAdded => "review_added",
            EventKind::TicketClosed => "TICKET_CLOSED",
            EventKind::TrackerSync => "tracker_sync",
            EventKind::AutoStartFailed => "auto_start_failed",
            EventKind::ReviewChanged => "review_changed",
            EventKind::NoSpawn => "NO_SPAWN",
            EventKind::NoSpawnCleared => "NO_SPAWN_CLEARED",
            EventKind::Nudge => "NUDGE",
            EventKind::NudgeCap => "NUDGE_CAP",
            EventKind::HolderStalled => "HOLDER_STALLED",
            EventKind::WaitOverdue => "WAIT_OVERDUE",
            EventKind::Refusal => "REFUSAL",
            EventKind::Unseen => "unseen",
            EventKind::PrComment => "PR_COMMENT",
            EventKind::PrApproved => "PR_APPROVED",
            EventKind::PrChanges => "PR_CHANGES",
            EventKind::AccountLimited => "ACCOUNT_LIMITED",
            EventKind::Switched => "SWITCHED",
            EventKind::HostState => "host_state",
        }
    }

    /// Judgment events are the ones a manager acts on.
    pub fn judgment(&self) -> bool {
        matches!(
            self,
            EventKind::NeedsOwner
                | EventKind::Blocked
                | EventKind::ReviewDone
                | EventKind::Changes
                | EventKind::Idle
                | EventKind::Reload
                | EventKind::NewIssue
                | EventKind::AutoStarted
                | EventKind::AutoQueued
                | EventKind::Undelivered
                | EventKind::Merged
                | EventKind::TicketClosed
                | EventKind::NudgeCap
                | EventKind::HolderStalled
                | EventKind::Refusal
                | EventKind::NoSpawn
                | EventKind::NoSpawnCleared
                | EventKind::PrComment
        )
    }

    /// Payload is JSON `{"detail": ...}`; `format_line` prints the detail.
    pub fn new_event(
        &self,
        project: Option<&str>,
        run_id: Option<i64>,
        ticket: Option<&str>,
        detail: &str,
    ) -> NewEvent {
        NewEvent {
            project: project.map(str::to_owned),
            run_id,
            ticket: ticket.map(str::to_owned),
            kind: self.wire().to_owned(),
            judgment: self.judgment(),
            payload: Some(json!({ "detail": detail })),
        }
    }
}

/// `<KIND> <ticket or -> <detail> (#<id>)`.
pub fn format_line(e: &EventRow) -> String {
    let detail = match &e.payload {
        None => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(v) => v
            .get("detail")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    };
    let mut line = format!(
        "{} {}",
        e.kind.to_uppercase(),
        e.ticket.as_deref().unwrap_or("-")
    );
    if !detail.is_empty() {
        line.push(' ');
        line.push_str(&detail);
    }
    // one line per event: detail may quote text from outside (a PR comment), which must not
    // start a line of its own or drive the terminal
    let line: String = line
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                c
            }
        })
        .collect();
    format!("{line} (#{})", e.id)
}

/// Sinks of attached dash consumers (`notify` events go here).
#[derive(Default)]
pub struct Dashes {
    sinks: Mutex<Vec<(u64, mpsc::Sender<Value>)>>,
}

impl Dashes {
    fn add(&self, id: u64, sink: mpsc::Sender<Value>) {
        self.sinks.lock().unwrap().push((id, sink));
    }

    fn remove(&self, id: u64) {
        self.sinks.lock().unwrap().retain(|(i, _)| *i != id);
    }

    pub fn attached(&self) -> usize {
        self.sinks
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| !s.is_closed())
            .count()
    }

    /// Deliver to every attached dash; returns how many accepted it.
    pub fn send(&self, msg: &Value) -> usize {
        let mut n = 0;
        for (_, s) in self.sinks.lock().unwrap().iter() {
            if s.try_send(msg.clone()).is_ok() {
                n += 1;
            }
        }
        n
    }
}

/// What the IDLE timer needs to know about a project.
#[async_trait]
pub trait IdleProbe: Send + Sync {
    /// `(queued runs, free slots of the project's default exec class)`.
    async fn state(&self, project: &str) -> Result<(u32, u32)>;
}

struct NamedSub {
    id: u64,
    name: String,
    sink: mpsc::Sender<Value>,
}

pub struct Hub {
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    pub dashes: Arc<Dashes>,
    named: Mutex<Vec<NamedSub>>,
    seen: Mutex<HashMap<String, i64>>,
    last_idle: Mutex<HashMap<String, i64>>,
    next_sub: Mutex<u64>,
    wake: watch::Sender<u64>,
    state_dir: std::sync::OnceLock<std::path::PathBuf>,
    claude_home: std::sync::OnceLock<std::path::PathBuf>,
}

fn is_dash(consumer: &Option<String>) -> bool {
    match consumer {
        None => true,
        Some(n) => n == "dash" || n.starts_with("dash:"),
    }
}

fn manager_project(name: &str) -> Option<&str> {
    name.strip_prefix("manager:")
}

impl Hub {
    pub fn new(store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Arc<Hub> {
        Arc::new(Hub {
            store,
            clock,
            dashes: Arc::new(Dashes::default()),
            named: Mutex::new(Vec::new()),
            seen: Mutex::new(HashMap::new()),
            last_idle: Mutex::new(HashMap::new()),
            next_sub: Mutex::new(0),
            wake: watch::channel(0).0,
            state_dir: std::sync::OnceLock::new(),
            claude_home: std::sync::OnceLock::new(),
        })
    }

    /// Where REVIEW.md lives (the state dir); set once by the daemon so the review queue's
    /// render seam can reach it.
    pub fn set_state_dir(&self, dir: std::path::PathBuf) {
        let _ = self.state_dir.set(dir);
    }

    pub fn state_dir(&self) -> Option<&std::path::Path> {
        self.state_dir.get().map(|p| p.as_path())
    }

    /// The default Claude home, for token reads on the event path; set once by the daemon.
    pub fn set_claude_home(&self, dir: std::path::PathBuf) {
        let _ = self.claude_home.set(dir);
    }

    pub fn claude_home(&self) -> Option<&std::path::Path> {
        self.claude_home.get().map(|p| p.as_path())
    }

    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }

    /// Append an event and wake the subscribers.
    pub async fn emit(&self, e: NewEvent) -> Result<EventId> {
        let id = self.store.append_event(e).await?;
        self.wake_followers();
        Ok(id)
    }

    /// Wake the subscribers after an event was appended straight to the store.
    pub fn wake_followers(&self) {
        self.wake.send_modify(|v| *v += 1);
    }

    fn touch(&self, name: &str) {
        // Only manager consumers matter to IDLE; throwaway `look:<pid>` names must not pile up.
        if manager_project(name).is_none() {
            return;
        }
        self.seen
            .lock()
            .unwrap()
            .insert(name.to_owned(), self.clock.now().as_second());
    }

    /// Consumers IDLE tracks (managers only); for tests.
    pub fn seen_len(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    /// Cursor just before the last `n` events that pass `filter`: the window before the newest
    /// event widens until it holds `n` of them (or the log starts).
    async fn tail_start(&self, filter: &EventFilter, n: u32) -> Result<EventId> {
        let max = self.latest().await?;
        let mut window = i64::from(n.max(1)) * 4;
        loop {
            let start = (max - window).max(0);
            let rows = self
                .store
                .events_after(start, filter.clone(), 100_000)
                .await?;
            if start == 0 || rows.len() >= n as usize {
                let skip = rows.len().saturating_sub(n as usize);
                return Ok(match rows.get(skip) {
                    Some(r) if skip > 0 => r.id - 1,
                    _ => start,
                });
            }
            window *= 4;
        }
    }

    async fn latest(&self) -> Result<EventId> {
        Ok(self.store.max_event_id().await?.unwrap_or(0))
    }

    /// Start a subscription. Messages (`event`, `notify`) arrive on the receiver; the sender takes acks.
    /// A named consumer resumes after its stored cursor; `None` / `dash` stream live only and store nothing.
    pub fn subscribe(
        self: &Arc<Self>,
        p: SubscribeParams,
    ) -> (mpsc::Receiver<Value>, mpsc::UnboundedSender<EventId>) {
        let (out, rx) = mpsc::channel::<Value>(256);
        let (ack_tx, mut acks) = mpsc::unbounded_channel::<EventId>();
        let id = {
            let mut n = self.next_sub.lock().unwrap();
            *n += 1;
            *n
        };
        let look = p.tail.is_some();
        let dash = is_dash(&p.consumer);
        let name = p.consumer.clone();
        if look {
            // read-only: no consumer registration, so no cursor or IDLE side effects
        } else if dash {
            self.dashes.add(id, out.clone());
        } else if let Some(n) = &name {
            self.named.lock().unwrap().push(NamedSub {
                id,
                name: n.clone(),
                sink: out.clone(),
            });
            self.touch(n);
        }
        let mut wake = self.wake.subscribe();
        let hub = Arc::clone(self);
        let filter = EventFilter {
            project: p.project.clone(),
            judgment_only: p.judgment_only,
            // managers also see the machine-wide power events
            with_global: name
                .as_deref()
                .is_some_and(|n| manager_project(n).is_some()),
            ..Default::default()
        };
        let tail = p.tail;
        tokio::spawn(async move {
            let res = hub
                .stream(&name, tail, &filter, &out, &mut acks, &mut wake)
                .await;
            if let Err(e) = res {
                tracing::warn!(error = %e, "subscription ended");
            }
            hub.dashes.remove(id);
            hub.named.lock().unwrap().retain(|s| s.id != id);
        });
        (rx, ack_tx)
    }

    async fn ack(
        &self,
        dash: bool,
        name: &Option<String>,
        stored: &mut EventId,
        n: EventId,
    ) -> Result<()> {
        if let (false, Some(c)) = (dash, name) {
            if n > *stored {
                self.store.set_cursor(c, n).await?;
                *stored = n;
            }
            self.touch(c);
        }
        Ok(())
    }

    /// Stream the backlog and then live events. Acks are applied while the backlog is still being
    /// sent (a slow or full output never blocks them), so the cursor advances during a long drain.
    async fn stream(
        &self,
        name: &Option<String>,
        tail: Option<u32>,
        filter: &EventFilter,
        out: &mpsc::Sender<Value>,
        acks: &mut mpsc::UnboundedReceiver<EventId>,
        wake: &mut watch::Receiver<u64>,
    ) -> Result<()> {
        let dash = is_dash(name);
        let mut pos = match (dash, name) {
            _ if tail.is_some() => {
                // a look never reads or writes a cursor: it starts N matching events before the end
                self.tail_start(filter, tail.unwrap_or(0)).await?
            }
            (false, Some(n)) => {
                let c = self.store.cursor(n).await?;
                if n.starts_with("manager:") {
                    // Make the consumer known to RELOAD even before its first ack.
                    self.store.set_cursor(n, c).await?;
                }
                c
            }
            _ => self.latest().await?,
        };
        let mut stored = pos;
        let mut acks_open = true;
        // events the store writes itself (a worker's `ask`) never pass through `emit`
        let mut written = self.store.events_written();
        loop {
            // a commit from here on is either read below or wakes the wait
            written.mark_unchanged();
            loop {
                let rows = self.store.events_after(pos, filter.clone(), 100).await?;
                if rows.is_empty() {
                    break;
                }
                for r in rows {
                    pos = r.id;
                    let msg = json!({"jsonrpc": "2.0", "method": "event", "params": r});
                    loop {
                        tokio::select! {
                            permit = out.reserve() => {
                                match permit {
                                    Ok(p) => p.send(msg),
                                    Err(_) => return Ok(()),
                                }
                                break;
                            }
                            ack = acks.recv(), if acks_open => match ack {
                                Some(_) if tail.is_some() => {}
                                Some(n) => self.ack(dash, name, &mut stored, n).await?,
                                None => acks_open = false,
                            },
                        }
                    }
                }
            }
            tokio::select! {
                changed = wake.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                }
                Ok(()) = written.changed() => {}
                ack = acks.recv(), if acks_open => match ack {
                    Some(_) if tail.is_some() => {}
                    Some(n) => self.ack(dash, name, &mut stored, n).await?,
                    None => acks_open = false,
                },
                () = out.closed() => return Ok(()),
            }
        }
    }

    /// True while a live subscription is registered under `consumer`.
    pub fn is_attached(&self, consumer: &str) -> bool {
        self.named
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.name == consumer && !s.sink.is_closed())
    }

    /// IDLE timer. Call on every daemon tick.
    pub async fn idle_tick(&self, probe: &dyn IdleProbe, idle_every: Duration) -> Result<()> {
        let now = self.clock.now().as_second();
        let every = i64::try_from(idle_every.as_secs()).unwrap_or(i64::MAX);
        let live: Vec<String> = {
            let named = self.named.lock().unwrap();
            named
                .iter()
                .filter(|s| !s.sink.is_closed())
                .map(|s| s.name.clone())
                .collect()
        };
        for n in &live {
            self.touch(n);
        }
        // names that stopped touching long ago are forgotten, so the map stays bounded
        self.seen
            .lock()
            .unwrap()
            .retain(|_, ts| now - *ts <= every.saturating_mul(4));
        let mut projects: Vec<String> = self
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, ts)| now - **ts <= every)
            .filter_map(|(n, _)| manager_project(n).map(str::to_owned))
            .collect();
        projects.sort();
        projects.dedup();
        for project in projects {
            if let Err(e) = self.idle_one(probe, &project, now, every).await {
                tracing::warn!(project, error = %e, "idle check failed");
            }
        }
        Ok(())
    }

    async fn idle_one(
        &self,
        probe: &dyn IdleProbe,
        project: &str,
        now: i64,
        every: i64,
    ) -> Result<()> {
        // auto start took a ticket within `idle_every`: the project is not idle
        let started = self
            .store
            .meta_get(&format!("autostart.started_at.{project}"))
            .await?
            .and_then(|v| v.parse::<i64>().ok());
        if started.is_some_and(|t| now - t < every) {
            return Ok(());
        }
        let (queued, free) = probe.state(project).await?;
        if queued > 0 || free == 0 {
            // The condition stopped holding: the next time it holds IDLE fires at once.
            self.last_idle.lock().unwrap().remove(project);
            return Ok(());
        }
        let due = {
            let last = self.last_idle.lock().unwrap();
            last.get(project).is_none_or(|t| now - *t >= every)
        };
        if !due {
            return Ok(());
        }
        let detail = format!("{free} free slots, nothing queued");
        self.emit(EventKind::Idle.new_event(Some(project), None, None, &detail))
            .await?;
        self.last_idle
            .lock()
            .unwrap()
            .insert(project.to_owned(), now);
        Ok(())
    }

    /// On start: compare `version` with the stored `last_version`; on change emit one RELOAD
    /// per project with a manager consumer. Returns the number of events emitted.
    pub async fn check_reload(&self, version: &str) -> Result<usize> {
        let prev = self.store.meta_get("last_version").await?;
        let Some(prev) = prev else {
            self.store.meta_set("last_version", version).await?;
            return Ok(0);
        };
        if prev == version {
            return Ok(0);
        }
        let mut projects: Vec<String> = self
            .store
            .list_consumers()
            .await?
            .iter()
            .filter_map(|n| manager_project(n).map(str::to_owned))
            .collect();
        projects.sort();
        projects.dedup();
        for p in &projects {
            let detail = reload_detail(&prev, version);
            self.emit(EventKind::Reload.new_event(Some(p), None, None, &detail))
                .await?;
        }
        self.store.meta_set("last_version", version).await?;
        Ok(projects.len())
    }
}

/// What RELOAD says: the upgrade and how to bring the Claude plugin up with it.
fn reload_detail(old: &str, new: &str) -> String {
    format!(
        "fleet {old} -> {new}; update the Claude plugin: {}",
        crate::hints::PLUGIN_UPDATE
    )
}

/// NEEDS_OWNER: always an event; one notification per run and reason.
pub async fn raise_needs_owner(
    hub: &Hub,
    notifier: &dyn Notifier,
    run: &RunRow,
    reason: &str,
    text: &str,
) -> Result<()> {
    let detail = format!("{reason}: {text}");
    hub.emit(EventKind::NeedsOwner.new_event(
        Some(&run.project),
        Some(run.id),
        Some(&run.ticket),
        &detail,
    ))
    .await?;
    // A run of the hub tells the hub, which notifies; the relaunch cap has its own signal.
    if reason != crate::reviewq::Reason::RelaunchCap.as_str() {
        let once = worker::episode_key(&*hub.store, run.id, reason).await?;
        if worker::hub_notice(&*hub.store, run.id, &once, reason, text)
            .await?
            .is_some()
        {
            return Ok(());
        }
    }
    if crate::reviewq::is_decision(reason)
        && let Err(e) = crate::reviewq::daemon_item(
            hub,
            Some(run),
            &run.project,
            &run.ticket,
            reason,
            text,
            None,
        )
        .await
    {
        tracing::warn!(error = %e, reason, "filing the decision item failed");
    }
    // The slot is consumed only after the notifier handed the alert off, so a failure retries.
    if hub.store.was_notified(run.id, reason).await? {
        return Ok(());
    }
    let title = format!("fleet: {} needs you", run.ticket);
    let body = format!("{} {reason}: {text}", run.ticket);
    match notifier.needs_owner(&run.ticket, reason, &title, &body) {
        Ok(Handoff::Delivered) => {
            hub.store.notify_once(run.id, reason).await?;
        }
        Ok(Handoff::Undelivered) => {
            hub.store.notify_once(run.id, reason).await?;
            let detail = format!("{reason}: no dash attached and macOS notifications are off");
            hub.emit(EventKind::Undelivered.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                &detail,
            ))
            .await?;
        }
        Err(e) => tracing::warn!(error = %e, "notification failed, will retry"),
    }
    Ok(())
}

/// The run left NEEDS YOU (state change or `say`): attached dashes get `clear`.
pub fn clear_needs_owner(notifier: &dyn Notifier, run: &RunRow, reason: &str) {
    if let Err(e) = notifier.clear(&run.ticket, reason) {
        tracing::warn!(error = %e, "clear notification failed");
    }
}

/// Serve `subscribe` on an accepted connection: answer the request, then stream events and read acks.
/// The daemon calls this when it reads a `subscribe` request and hands over the connection.
pub async fn serve_subscription<R, W>(
    hub: Arc<Hub>,
    id: Option<u64>,
    params: SubscribeParams,
    reader: R,
    mut writer: W,
) -> Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send,
{
    let io = |e: std::io::Error| Error::Other(e.to_string());
    let resp = json!({"jsonrpc": "2.0", "id": id, "result": {"subscribed": true}});
    writer
        .write_all(format!("{resp}\n").as_bytes())
        .await
        .map_err(io)?;
    let (mut rx, ack_tx) = hub.subscribe(params);
    let (eof_tx, mut eof_rx) = mpsc::channel::<()>(1);
    tokio::spawn(async move {
        let mut lines = TokioBufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(v) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if v.get("method").and_then(Value::as_str) == Some("subscribe.ack")
                && let Some(n) = v.pointer("/params/id").and_then(Value::as_i64)
            {
                let _ = ack_tx.send(n);
            }
        }
        let _ = eof_tx.send(()).await;
    });
    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                if writer.write_all(format!("{msg}\n").as_bytes()).await.is_err() {
                    break;
                }
            }
            _ = eof_rx.recv() => break,
        }
    }
    Ok(())
}

/// Options of `fleet events`.
pub struct FollowOpts {
    pub project: Option<String>,
    pub consumer: Option<String>,
    pub all: bool,
    pub follow: bool,
    /// Without `follow`: print only the last N lines.
    pub last: usize,
}

/// The daemon announced another protocol major: `fleet events --follow` exits 2.
#[derive(Debug)]
pub struct MajorMismatch(pub String);

impl std::fmt::Display for MajorMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MajorMismatch {}

extern "C" fn exit_on_signal(_: libc::c_int) {
    // SAFETY: `_exit` is async-signal-safe; every printed line is already flushed.
    unsafe { libc::_exit(0) }
}

/// `--follow` retries forever, so it must not outlive what it serves. It exits (status 1, one
/// stderr line) on a change from its starting state only: the parent pid differs from the one
/// at start (the parent died and we were reparented), or the state dir existed at start and is
/// now gone. A follower started under launchd (parent 1) or before the state dir exists keeps
/// running on its own rules.
fn spawn_orphan_watch(state_dir: std::path::PathBuf) {
    // SAFETY: plain getppid.
    let parent = unsafe { libc::getppid() };
    let had_state_dir = state_dir.exists();
    let spawned = std::thread::Builder::new()
        .name("follow-orphan-watch".into())
        .spawn(move || {
            loop {
                std::thread::sleep(Duration::from_millis(500));
                // SAFETY: plain getppid.
                let now = unsafe { libc::getppid() };
                let why = if now != parent {
                    "parent process gone"
                } else if had_state_dir && !state_dir.exists() {
                    "state dir removed"
                } else {
                    continue;
                };
                eprintln!("fleet: events --follow: {why}, exiting");
                // SAFETY: `_exit` skips destructors; a stdout line in flight could be cut, which
                // a consumer reading lines treats as a closed stream.
                unsafe { libc::_exit(1) }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!("follow orphan watch not started: {e}");
    }
}

/// First wait between reconnect attempts of `fleet events --follow`.
const RECONNECT_FIRST: Duration = Duration::from_millis(200);
/// Longest wait between reconnect attempts.
const RECONNECT_MAX: Duration = Duration::from_secs(5);
/// Down this long, `--follow` says so once on stderr.
const UNREACHABLE_AFTER: Duration = Duration::from_secs(30);

fn consumer_name(opts: &FollowOpts) -> String {
    opts.consumer.clone().unwrap_or_else(|| {
        if !opts.follow {
            return format!("look:{}", std::process::id());
        }
        match &opts.project {
            Some(p) => format!("manager:{p}"),
            None => "manager".to_owned(),
        }
    })
}

/// `fleet events --follow`: print events until a signal. Survives fleetd restarts: on EOF or a
/// reset it reconnects through `connect_upgrading` (200 ms doubling to 5 s, no cap on attempts)
/// and subscribes again under the same consumer, so the daemon resumes from its cursor. An
/// event already printed is not printed twice. Nothing is printed on reconnect, except one
/// stderr line after 30 s down. A protocol major mismatch is the only error after the start.
fn follow_events(paths: &Paths, opts: &FollowOpts, out: &mut dyn Write) -> anyhow::Result<()> {
    use crate::rpc::client::{ConnectError, connect_upgrading};
    // SAFETY: the handler only calls `_exit`.
    unsafe {
        libc::signal(libc::SIGINT, exit_on_signal as *const () as usize);
        libc::signal(libc::SIGTERM, exit_on_signal as *const () as usize);
    }
    spawn_orphan_watch(paths.state_dir.clone());
    let consumer = consumer_name(opts);
    let no_ack = std::env::var("FLEET_TEST_NO_ACK").is_ok_and(|v| v == "1");
    let mut last_id = 0i64;
    let mut ever_connected = false;
    let mut down_since: Option<std::time::Instant> = None;
    let mut warned = false;
    let mut backoff = RECONNECT_FIRST;
    loop {
        let client = match connect_upgrading(paths) {
            Ok(c) => c,
            Err(ConnectError::VersionMismatch { .. }) => {
                return Err(MajorMismatch(crate::hints::restart_fleetd()).into());
            }
            Err(ConnectError::Down) if !ever_connected => {
                anyhow::bail!(crate::hints::NOT_RUNNING)
            }
            Err(e) if !ever_connected => anyhow::bail!("{e}"),
            Err(_) => {
                let since = *down_since.get_or_insert_with(std::time::Instant::now);
                if !warned && since.elapsed() >= UNREACHABLE_AFTER {
                    eprintln!("fleet: fleetd unreachable, retrying");
                    warned = true;
                }
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(RECONNECT_MAX);
                continue;
            }
        };
        ever_connected = true;
        warned = false;
        backoff = RECONNECT_FIRST;
        follow_session(client, opts, &consumer, no_ack, &mut last_id, out)?;
        // the stream ended or broke: down until a connect works again
        down_since = Some(std::time::Instant::now());
        std::thread::sleep(backoff);
    }
}

/// One connection of `follow_events`. Returns when the stream ends or breaks; `Err` only for a
/// refused subscription or a failed write to `out`.
fn follow_session(
    client: crate::rpc::client::Client,
    opts: &FollowOpts,
    consumer: &str,
    no_ack: bool,
    last_id: &mut i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    use anyhow::Context;
    let mut stream = client.into_stream();
    let _ = stream.set_read_timeout(None);
    let Ok(clone) = stream.try_clone() else {
        return Ok(());
    };
    let mut reader = BufReader::new(clone);
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "subscribe", "params": {
        "consumer": consumer, "project": opts.project, "judgment_only": !opts.all,
        "tail": null}});
    if writeln!(stream, "{req}").is_err() {
        return Ok(());
    }
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return Ok(()),
            Ok(_) => {}
        }
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if let Some(err) = v.get("error") {
            anyhow::bail!("subscribe refused: {err}");
        }
        if v.get("method").and_then(Value::as_str) != Some("event") {
            continue;
        }
        let row: EventRow = serde_json::from_value(v["params"].clone()).context("bad event")?;
        // redelivered after a reconnect because its ack was lost: already printed
        if row.id > *last_id {
            writeln!(out, "{}", format_line(&row))?;
            out.flush()?;
            *last_id = row.id;
        }
        if !no_ack {
            let ack =
                json!({"jsonrpc": "2.0", "method": "subscribe.ack", "params": {"id": row.id}});
            if writeln!(stream, "{ack}").is_err() {
                return Ok(());
            }
        }
    }
}

/// `fleet events --follow`: subscribe as a consumer (default `manager:<project>`), print each event
/// line, ack after printing. Without `--follow` it is a read-only look: no ack, no cursor write, a
/// throwaway `look:<pid>` consumer unless `--consumer` is given; it prints the last `last` lines and
/// stops after 300 ms without a new event.
/// `FLEET_TEST_NO_ACK=1` skips the ack (test hook for at-least-once delivery).
pub fn run_events(paths: &Paths, opts: &FollowOpts, out: &mut dyn Write) -> anyhow::Result<()> {
    use anyhow::Context;
    if opts.follow {
        return follow_events(paths, opts, out);
    }
    let mut stream = match crate::rpc::client::Client::connect(paths) {
        Ok(c) => c.into_stream(),
        Err(crate::rpc::client::ConnectError::VersionMismatch { .. }) => {
            anyhow::bail!(crate::hints::restart_fleetd())
        }
        Err(crate::rpc::client::ConnectError::Down) => anyhow::bail!(crate::hints::NOT_RUNNING),
        Err(e) => anyhow::bail!("{e}"),
    };
    // subscribers block on reads for as long as the stream lives
    stream.set_read_timeout(None)?;
    let consumer = opts.consumer.clone().unwrap_or_else(|| {
        if !opts.follow {
            return format!("look:{}", std::process::id());
        }
        match &opts.project {
            Some(p) => format!("manager:{p}"),
            None => "manager".to_owned(),
        }
    });
    let mut tail: std::collections::VecDeque<String> = std::collections::VecDeque::new();
    let mut reader = BufReader::new(stream.try_clone()?);
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "subscribe", "params": {
        "consumer": consumer, "project": opts.project, "judgment_only": !opts.all,
        "tail": (!opts.follow).then_some(opts.last)}});
    writeln!(stream, "{req}")?;
    if !opts.follow {
        stream.set_read_timeout(Some(Duration::from_millis(300)))?;
    }
    let no_ack = !opts.follow || std::env::var("FLEET_TEST_NO_ACK").is_ok_and(|v| v == "1");
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(e) => return Err(e).context("reading events"),
        }
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if let Some(err) = v.get("error") {
            anyhow::bail!("subscribe refused: {err}");
        }
        if v.get("method").and_then(Value::as_str) != Some("event") {
            continue;
        }
        let row: EventRow = serde_json::from_value(v["params"].clone()).context("bad event")?;
        if !opts.follow {
            tail.push_back(format_line(&row));
            if tail.len() > opts.last {
                tail.pop_front();
            }
            continue;
        }
        writeln!(out, "{}", format_line(&row))?;
        out.flush()?;
        if !no_ack {
            let ack =
                json!({"jsonrpc": "2.0", "method": "subscribe.ack", "params": {"id": row.id}});
            writeln!(stream, "{ack}")?;
        }
    }
    for l in tail {
        writeln!(out, "{l}")?;
    }
    Ok(())
}
