//! Events: kinds, formatting, the live hub (cursor consumers, dashes, IDLE, RELOAD),
//! the subscribe stream and the `fleet events` client.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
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
use crate::manager::{
    self, Consumer, base_consumer, lane_consumer, parse_consumer, shared_consumer,
};
use crate::notify::{Handoff, Notifier};
use crate::paths::Paths;
use crate::protocol::SubscribeParams;
use crate::store::{EventFilter, EventId, EventRow, ManagerFilter, NewEvent, RunRow, Store};
use crate::{Error, Result};

/// A named manager's events go to the default follower once it was not attached for this long:
/// more than the longest reconnect wait, so a restart diverts nothing.
pub const LANE_GRACE_SECS: i64 = 60;
/// Longest wait of a named manager that attaches for the acks of the default follower.
pub const LANE_HANDOFF: Duration = Duration::from_secs(5);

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
    /// Runs of a ticket were handed to another manager.
    Handover,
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
            EventKind::Handover => "HANDOVER",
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
                | EventKind::Handover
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
    /// Lanes of named managers this default follower serves: the last id sent and not yet acked.
    held: HashMap<String, EventId>,
}

#[derive(Default)]
struct LaneUse {
    /// When its manager was last attached.
    seen: i64,
    /// How often it attached: a reader of the lane from before such a time is out of date.
    attaches: u64,
}

/// The named subscriptions and the use of the lanes. One lock covers both, so an event of a lane
/// goes either to the default follower or to the manager that attaches, never past both.
#[derive(Default)]
struct Subs {
    open: Vec<NamedSub>,
    /// By lane consumer.
    lanes: HashMap<String, LaneUse>,
    /// The detached lanes of the last tick.
    detached: Vec<String>,
}

impl Subs {
    /// `started` stands in for the last time a manager was attached that this daemon never saw.
    fn is_detached(&self, lane: &str, now: i64, started: i64) -> bool {
        let seen = self.lanes.get(lane).map_or(started, |l| l.seen);
        now - seen >= LANE_GRACE_SECS && !self.open.iter().any(|s| s.name == lane)
    }

    fn attaches(&self, lane: &str) -> u64 {
        self.lanes.get(lane).map_or(0, |l| l.attaches)
    }
}

/// One consumer a subscription serves.
struct Lane {
    consumer: String,
    filter: EventFilter,
    /// Every event of the lane up to here was sent. Can be past the stored cursor.
    pos: EventId,
    /// Set when the default follower serves it for a detached manager: the lane's `attaches`
    /// when `pos` was read.
    lent: Option<u64>,
}

/// The state of one subscription.
struct Follower {
    id: u64,
    /// The consumer it subscribed as; `None` when its acks count for nothing (dash, look).
    own: Option<String>,
    /// The project whose detached lanes it serves too.
    default_of: Option<String>,
    judgment_only: bool,
    lanes: Vec<Lane>,
    /// Ids sent and not yet acked, by consumer. Empty for a subscription with one fixed lane.
    sent: BTreeMap<String, BTreeSet<EventId>>,
    /// It has served more than its own lane: an ack counts only for the lane its id came from.
    mixed: bool,
}

/// What a subscription asks for.
enum Role {
    /// One filter on one cursor.
    Single,
    /// The default manager with a client that takes the lanes of detached managers.
    Default {
        project: String,
    },
    Named {
        project: String,
        name: String,
    },
}

fn role(p: &SubscribeParams) -> Role {
    let consumer = p.consumer.as_deref().and_then(parse_consumer);
    match consumer {
        _ if p.tail.is_some() => Role::Single,
        Some(Consumer {
            project,
            name: Some(name),
            shared: false,
        }) => Role::Named {
            project: project.into(),
            name: name.into(),
        },
        Some(Consumer {
            project,
            name: None,
            ..
        }) if p.lanes && p.project.as_deref() == Some(project) => Role::Default {
            project: project.into(),
        },
        _ => Role::Single,
    }
}

pub struct Hub {
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    pub dashes: Arc<Dashes>,
    subs: Mutex<Subs>,
    /// Bumped when events of a lane were acked or their subscription ended.
    released: watch::Sender<()>,
    started: i64,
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

/// The project of a default manager's consumer.
fn default_project(consumer: &str) -> Option<&str> {
    parse_consumer(consumer)
        .filter(|c| c.name.is_none())
        .map(|c| c.project)
}

fn is_lane(consumer: &str) -> bool {
    parse_consumer(consumer).is_some_and(|c| c.name.is_some() && !c.shared)
}

impl Hub {
    pub fn new(store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Arc<Hub> {
        Arc::new(Hub {
            started: clock.now().as_second(),
            store,
            clock,
            dashes: Arc::new(Dashes::default()),
            subs: Mutex::default(),
            released: watch::channel(()).0,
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
        // Only default managers matter to IDLE; throwaway `look:<pid>` names must not pile up.
        if default_project(name).is_none() {
            return;
        }
        self.seen
            .lock()
            .unwrap()
            .insert(name.to_owned(), self.clock.now().as_second());
    }

    /// Consumers IDLE tracks (default managers only); for tests.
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
        if look {
            // read-only: no consumer registration, so no cursor or IDLE side effects
        } else if dash {
            self.dashes.add(id, out.clone());
        } else if let Some(n) = &p.consumer {
            self.attach(id, n, out.clone());
        }
        let mut wake = self.wake.subscribe();
        let hub = Arc::clone(self);
        tokio::spawn(async move {
            let mut f = Follower {
                id,
                own: p.consumer.clone().filter(|_| !look && !dash),
                default_of: None,
                judgment_only: p.judgment_only,
                lanes: Vec::new(),
                sent: BTreeMap::new(),
                mixed: false,
            };
            let mut res = hub.stream(&mut f, &p, &out, &mut acks, &mut wake).await;
            // what was acked before the end is not sent again
            while let (Ok(()), Ok(n)) = (&res, acks.try_recv()) {
                res = hub.ack(&mut f, n).await;
            }
            if let Err(e) = res {
                tracing::warn!(error = %e, "subscription ended");
            }
            hub.dashes.remove(id);
            hub.detach(id);
        });
        (rx, ack_tx)
    }

    fn attach(&self, id: u64, name: &str, sink: mpsc::Sender<Value>) {
        {
            let mut subs = self.subs.lock().unwrap();
            subs.open.push(NamedSub {
                id,
                name: name.to_owned(),
                sink,
                held: HashMap::new(),
            });
            if is_lane(name) {
                let lane = subs.lanes.entry(name.to_owned()).or_default();
                lane.seen = self.clock.now().as_second();
                lane.attaches += 1;
                subs.detached.retain(|l| l != name);
            }
        }
        self.touch(name);
    }

    fn detach(&self, id: u64) {
        {
            let mut subs = self.subs.lock().unwrap();
            let Some(i) = subs.open.iter().position(|s| s.id == id) else {
                return;
            };
            let name = subs.open.remove(i).name;
            if let Some(lane) = subs.lanes.get_mut(&name) {
                lane.seen = self.clock.now().as_second();
            }
        }
        self.released.send_modify(|()| {});
    }

    /// Take event `id` of a detached lane for the default follower `sub`. False when the lane's
    /// manager attached since `attaches` was read.
    fn claim(&self, sub: u64, lane: &str, attaches: u64, id: EventId) -> bool {
        let mut subs = self.subs.lock().unwrap();
        let now = self.clock.now().as_second();
        if subs.attaches(lane) != attaches || !subs.is_detached(lane, now, self.started) {
            return false;
        }
        let Some(s) = subs.open.iter_mut().find(|s| s.id == sub) else {
            return false;
        };
        s.held.insert(lane.to_owned(), id);
        true
    }

    /// `sub` acked its events of `lane` up to `id`.
    fn release(&self, sub: u64, lane: &str, id: EventId) {
        {
            let mut subs = self.subs.lock().unwrap();
            let Some(s) = subs.open.iter_mut().find(|s| s.id == sub) else {
                return;
            };
            if s.held.get(lane).is_none_or(|last| id < *last) {
                return;
            }
            s.held.remove(lane);
        }
        self.released.send_modify(|()| {});
    }

    /// Wait until no default follower holds unacked events of `lane`, for [`LANE_HANDOFF`] at
    /// most: past it they are sent again. False when the subscriber left.
    async fn handoff(&self, lane: &str, out: &mpsc::Sender<Value>) -> bool {
        let mut released = self.released.subscribe();
        let timeout = tokio::time::sleep(LANE_HANDOFF);
        tokio::pin!(timeout);
        loop {
            released.mark_unchanged();
            let held = {
                let subs = self.subs.lock().unwrap();
                subs.open.iter().any(|s| s.held.contains_key(lane))
            };
            if !held {
                return true;
            }
            tokio::select! {
                _ = released.changed() => {}
                () = &mut timeout => {
                    let mut subs = self.subs.lock().unwrap();
                    for s in &mut subs.open {
                        s.held.remove(lane);
                    }
                    return true;
                }
                () = out.closed() => return false,
            }
        }
    }

    /// An ack moves the cursor of the consumer the event was sent for.
    async fn ack(&self, f: &mut Follower, n: EventId) -> Result<()> {
        let Some(own) = &f.own else {
            return Ok(());
        };
        let sent = f.sent.iter().find(|(_, ids)| ids.contains(&n));
        let consumer = match sent {
            Some((consumer, _)) => Some(consumer.clone()),
            None => (!f.mixed).then(|| own.clone()),
        };
        self.touch(own);
        if let Some(consumer) = consumer {
            self.store.advance_cursor(&consumer, n).await?;
            if consumer == *own
                && let Some(Consumer {
                    project,
                    name: Some(name),
                    shared: false,
                }) = parse_consumer(own)
            {
                // `top` reads when a named manager was last seen from the row only it writes
                let shared = shared_consumer(project, name);
                if let Err(e) = self.store.advance_cursor(&shared, 0).await {
                    tracing::warn!(error = %e, consumer = %own, "last seen not refreshed");
                }
            }
            if let Some(ids) = f.sent.get_mut(&consumer) {
                *ids = ids.split_off(&n.saturating_add(1));
            }
            self.release(f.id, &consumer, n);
        }
        Ok(())
    }

    /// Set the lanes of a new subscription. False when the subscriber left meanwhile.
    async fn open_lanes(
        &self,
        f: &mut Follower,
        p: &SubscribeParams,
        out: &mpsc::Sender<Value>,
    ) -> Result<bool> {
        let filter = |project: Option<String>, manager: ManagerFilter| EventFilter {
            project,
            judgment_only: p.judgment_only,
            manager,
            ..Default::default()
        };
        let role = role(p);
        if let Role::Named { project, name } = role {
            let lane = lane_consumer(&project, &name);
            let shared = shared_consumer(&project, &name);
            // a new name starts at now with what every manager reads
            let start = if self.store.list_consumers().await?.contains(&shared) {
                0
            } else {
                self.latest().await?
            };
            self.store.advance_cursor(&shared, start).await?;
            self.store.advance_cursor(&lane, 0).await?;
            if !self.handoff(&lane, out).await {
                return Ok(false);
            }
            for (consumer, manager) in [
                (lane, ManagerFilter::Named(name)),
                (shared, ManagerFilter::Shared),
            ] {
                f.lanes.push(Lane {
                    pos: self.store.cursor(&consumer).await?,
                    filter: filter(Some(project.clone()), manager),
                    consumer,
                    lent: None,
                });
            }
            f.mixed = true;
            return Ok(true);
        }
        if let (Some(n), Some(name)) = (p.tail, p.manager.as_deref()) {
            // a look shows what this manager's follower would get
            let project = p.project.clone();
            let lanes = if name == manager::DEFAULT {
                let mut own = filter(project, ManagerFilter::Default);
                own.with_global = true;
                vec![own]
            } else {
                let own = filter(project.clone(), ManagerFilter::Named(name.into()));
                vec![own, filter(project, ManagerFilter::Shared)]
            };
            for filter in lanes {
                f.lanes.push(Lane {
                    consumer: p.consumer.clone().unwrap_or_default(),
                    pos: self.tail_start(&filter, n).await?,
                    filter,
                    lent: None,
                });
            }
            return Ok(true);
        }
        let mut manager = ManagerFilter::Any;
        if let Role::Default { project } = role {
            manager = ManagerFilter::Default;
            f.default_of = Some(project);
        }
        let consumer = p.consumer.clone().unwrap_or_default();
        let is_manager = parse_consumer(&consumer).is_some();
        let filter = EventFilter {
            // managers also see the machine-wide events (`EventFilter::with_global`)
            with_global: is_manager,
            ..filter(p.project.clone(), manager)
        };
        let pos = if let Some(n) = p.tail {
            // a look never reads or writes a cursor: it starts N matching events before the end
            self.tail_start(&filter, n).await?
        } else if f.own.is_some() {
            if is_manager {
                // Make the consumer known to RELOAD even before its first ack.
                self.store.advance_cursor(&consumer, 0).await?;
            }
            self.store.cursor(&consumer).await?
        } else {
            self.latest().await?
        };
        f.lanes.push(Lane {
            consumer,
            filter,
            pos,
            lent: None,
        });
        Ok(true)
    }

    /// Take over the lanes that became detached, drop those whose manager attached.
    async fn refresh_lanes(&self, f: &mut Follower) -> Result<()> {
        let Some(project) = &f.default_of else {
            return Ok(());
        };
        let detached = self.detached_uses(project).await?;
        let lent: Vec<(String, u64)> = detached
            .iter()
            .map(|(name, attaches)| (lane_consumer(project, name), *attaches))
            .collect();
        f.lanes.retain(|l| {
            l.lent
                .is_none_or(|n| lent.iter().any(|(c, a)| *c == l.consumer && *a == n))
        });
        for ((name, _), (consumer, attaches)) in detached.into_iter().zip(lent) {
            if f.lanes.iter().any(|l| l.consumer == consumer) {
                continue;
            }
            f.mixed = true;
            f.lanes.push(Lane {
                pos: self.store.cursor(&consumer).await?,
                filter: EventFilter {
                    project: Some(project.clone()),
                    judgment_only: f.judgment_only,
                    manager: ManagerFilter::Named(name),
                    ..Default::default()
                },
                consumer,
                lent: Some(attaches),
            });
        }
        Ok(())
    }

    /// Note that event `id` of lane `i` goes out now. False when it is no longer this follower's.
    fn sending(&self, f: &mut Follower, i: usize, id: EventId) -> bool {
        let lane = &mut f.lanes[i];
        if let Some(attaches) = lane.lent
            && !self.claim(f.id, &lane.consumer, attaches, id)
        {
            return false;
        }
        lane.pos = id;
        if f.mixed || f.default_of.is_some() {
            match f.sent.get_mut(&lane.consumer) {
                Some(ids) => {
                    ids.insert(id);
                }
                None => {
                    f.sent.insert(lane.consumer.clone(), BTreeSet::from([id]));
                }
            }
        }
        true
    }

    /// Stream the backlog and then live events. Acks are applied while the backlog is still being
    /// sent (a slow or full output never blocks them), so the cursor advances during a long drain.
    async fn stream(
        &self,
        f: &mut Follower,
        p: &SubscribeParams,
        out: &mpsc::Sender<Value>,
        acks: &mut mpsc::UnboundedReceiver<EventId>,
        wake: &mut watch::Receiver<u64>,
    ) -> Result<()> {
        if !self.open_lanes(f, p, out).await? {
            return Ok(());
        }
        let mut acks_open = true;
        // events the store writes itself (a worker's `ask`) never pass through `emit`
        let mut written = self.store.events_written();
        loop {
            // a commit from here on is either read below or wakes the wait
            written.mark_unchanged();
            loop {
                self.refresh_lanes(f).await?;
                // Read before the lanes: what is written from here on has a larger id.
                let latest = self.latest().await?;
                let mut rows = Vec::new();
                for (i, l) in f.lanes.iter_mut().enumerate() {
                    let batch = self.store.events_after(l.pos, l.filter.clone(), 100);
                    let batch = batch.await?;
                    if batch.is_empty() {
                        // nothing for this lane up to there: do not scan it on every wake
                        l.pos = l.pos.max(latest);
                    }
                    rows.extend(batch.into_iter().map(|r| (i, r)));
                }
                if rows.is_empty() {
                    break;
                }
                rows.sort_by_key(|(_, r)| r.id);
                // a lane with a failed claim sends nothing more of this batch, so its cursor
                // cannot pass the unsent event
                let mut refused = BTreeSet::new();
                for (i, r) in rows {
                    if refused.contains(&i) {
                        continue;
                    }
                    let permit = loop {
                        tokio::select! {
                            permit = out.reserve() => match permit {
                                Ok(p) => break p,
                                Err(_) => return Ok(()),
                            },
                            ack = acks.recv(), if acks_open => match ack {
                                Some(n) => self.ack(f, n).await?,
                                None => acks_open = false,
                            },
                        }
                    };
                    if self.sending(f, i, r.id) {
                        permit.send(json!({"jsonrpc": "2.0", "method": "event", "params": r}));
                    } else {
                        refused.insert(i);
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
                    Some(n) => self.ack(f, n).await?,
                    None => acks_open = false,
                },
                () = out.closed() => return Ok(()),
            }
        }
    }

    /// True while a live subscription is registered under `consumer`.
    pub fn is_attached(&self, consumer: &str) -> bool {
        self.subs
            .lock()
            .unwrap()
            .open
            .iter()
            .any(|s| s.name == consumer && !s.sink.is_closed())
    }

    /// True while some named manager of `project` follows.
    pub fn named_attached(&self, project: &str) -> bool {
        self.subs.lock().unwrap().open.iter().any(|s| {
            !s.sink.is_closed()
                && parse_consumer(&s.name).is_some_and(|c| c.project == project && c.name.is_some())
        })
    }

    /// Named managers of a project whose events the default follower gets, sorted.
    pub async fn detached_lanes(&self, project: &str) -> Result<Vec<String>> {
        let uses = self.detached_uses(project).await?;
        Ok(uses.into_iter().map(|(name, _)| name).collect())
    }

    /// [`Hub::detached_lanes`], each with its `attaches`.
    async fn detached_uses(&self, project: &str) -> Result<Vec<(String, u64)>> {
        let consumers = self.store.list_consumers().await?;
        let subs = self.subs.lock().unwrap();
        let now = self.clock.now().as_second();
        let mut uses: Vec<(String, u64)> = consumers
            .iter()
            .filter(|c| is_lane(c) && subs.is_detached(c, now, self.started))
            .filter_map(|c| {
                let lane = parse_consumer(c).filter(|l| l.project == project)?;
                Some((lane.name?.to_owned(), subs.attaches(c)))
            })
            .collect();
        uses.sort();
        Ok(uses)
    }

    /// Note which lanes are attached now and wake the followers when the detached ones changed.
    async fn lanes_tick(&self) -> Result<()> {
        let consumers = self.store.list_consumers().await?;
        let changed = {
            let mut guard = self.subs.lock().unwrap();
            let subs = &mut *guard;
            let now = self.clock.now().as_second();
            for s in &subs.open {
                if let Some(lane) = subs.lanes.get_mut(&s.name) {
                    lane.seen = now;
                }
            }
            let detached: Vec<String> = consumers
                .into_iter()
                .filter(|c| is_lane(c) && subs.is_detached(c, now, self.started))
                .collect();
            let changed = detached != subs.detached;
            subs.detached = detached;
            changed
        };
        if changed {
            self.wake_followers();
        }
        Ok(())
    }

    /// IDLE timer. Call on every daemon tick.
    pub async fn idle_tick(&self, probe: &dyn IdleProbe, idle_every: Duration) -> Result<()> {
        let now = self.clock.now().as_second();
        let every = i64::try_from(idle_every.as_secs()).unwrap_or(i64::MAX);
        if let Err(e) = self.lanes_tick().await {
            tracing::warn!(error = %e, "event lanes not refreshed");
        }
        let live: Vec<String> = {
            let subs = self.subs.lock().unwrap();
            subs.open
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
            .filter_map(|(n, _)| default_project(n).map(str::to_owned))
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
        // a row never seen was never followed (seeded by schema v10, or a lane made for a run)
        let mut projects: Vec<String> = self
            .store
            .list_consumers_seen()
            .await?
            .iter()
            .filter(|(_, seen)| seen.is_some())
            .filter_map(|(n, _)| parse_consumer(n).map(|c| c.project.to_owned()))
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
    /// Named manager to follow for; an explicit `consumer` wins.
    pub manager: Option<String>,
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
            Some(p) => match &opts.manager {
                Some(m) if m != manager::DEFAULT => lane_consumer(p, m),
                _ => base_consumer(p),
            },
            None => "manager".to_owned(),
        }
    })
}

/// How many printed ids `--follow` remembers.
const PRINTED_MAX: usize = 4096;

/// The ids printed last: an event whose ack was lost comes again after a reconnect. Ids of
/// different managers arrive out of order, so a highest id would not do.
#[derive(Default)]
struct Printed {
    ids: HashSet<EventId>,
    order: VecDeque<EventId>,
}

impl Printed {
    fn contains(&self, id: EventId) -> bool {
        self.ids.contains(&id)
    }

    fn add(&mut self, id: EventId) {
        if self.ids.insert(id) {
            self.order.push_back(id);
        }
        if self.order.len() > PRINTED_MAX
            && let Some(old) = self.order.pop_front()
        {
            self.ids.remove(&old);
        }
    }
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
    let mut printed = Printed::default();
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
        if opts.consumer.is_none() {
            client
                .require_names(opts.manager.as_deref())
                .map_err(anyhow::Error::msg)?;
        }
        ever_connected = true;
        warned = false;
        backoff = RECONNECT_FIRST;
        follow_session(client, opts, &consumer, no_ack, &mut printed, out)?;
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
    printed: &mut Printed,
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
        "tail": null, "lanes": true}});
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
        if !printed.contains(row.id) {
            writeln!(out, "{}", format_line(&row))?;
            out.flush()?;
            printed.add(row.id);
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

/// `fleet events --follow`: subscribe as a consumer (default that of the manager), print each event
/// line, ack after printing. Without `--follow` it is a read-only look: no ack, no cursor write, a
/// throwaway `look:<pid>` consumer unless `--consumer` is given; it prints the last `last` lines and
/// stops after 300 ms without a new event.
/// `FLEET_TEST_NO_ACK=1` skips the follower's ack (test hook for at-least-once delivery).
pub fn run_events(paths: &Paths, opts: &FollowOpts, out: &mut dyn Write) -> anyhow::Result<()> {
    use anyhow::Context;
    if opts.follow {
        return follow_events(paths, opts, out);
    }
    // an explicit consumer says whose look it is
    let manager = opts.manager.as_ref().filter(|_| opts.consumer.is_none());
    // a named look has an older fleetd restarted first, like the other named commands
    let connect = if manager.is_some_and(|m| m != crate::manager::DEFAULT) {
        crate::rpc::client::connect_upgrading
    } else {
        crate::rpc::client::Client::connect
    };
    let client = match connect(paths) {
        Ok(c) => c,
        Err(crate::rpc::client::ConnectError::VersionMismatch { .. }) => {
            anyhow::bail!(crate::hints::restart_fleetd())
        }
        Err(crate::rpc::client::ConnectError::Down) => anyhow::bail!(crate::hints::NOT_RUNNING),
        Err(e) => anyhow::bail!("{e}"),
    };
    client
        .require_names(manager.map(String::as_str))
        .map_err(anyhow::Error::msg)?;
    let mut stream = client.into_stream();
    let mut req = json!({"jsonrpc": "2.0", "id": 1, "method": "subscribe", "params": {
        "consumer": consumer_name(opts), "project": opts.project, "judgment_only": !opts.all,
        "tail": opts.last}});
    if let Some(m) = manager {
        req["params"]["manager"] = json!(m);
    }
    let mut tail: Vec<(EventId, String)> = Vec::new();
    let mut reader = BufReader::new(stream.try_clone()?);
    writeln!(stream, "{req}")?;
    stream.set_read_timeout(Some(Duration::from_millis(300)))?;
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
        tail.push((row.id, format_line(&row)));
    }
    // a named look reads two lanes, so the daemon can send more than N and out of id order
    tail.sort_by_key(|(id, _)| *id);
    for (_, l) in tail.iter().skip(tail.len().saturating_sub(opts.last)) {
        writeln!(out, "{l}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumer_of_a_follower() {
        let mut o = FollowOpts {
            project: Some("demo".into()),
            consumer: None,
            manager: Some("alpha".into()),
            all: false,
            follow: true,
            last: 0,
        };
        assert_eq!(consumer_name(&o), "manager:demo/alpha");
        o.consumer = Some("mine".into());
        assert_eq!(consumer_name(&o), "mine");
        o.consumer = None;
        o.follow = false;
        assert!(consumer_name(&o).starts_with("look:"));
        o.follow = true;
        o.manager = None;
        assert_eq!(consumer_name(&o), "manager:demo");
    }

    #[test]
    fn printed_ids_are_bounded() {
        let mut p = Printed::default();
        let max = PRINTED_MAX as i64;
        for id in (0..=max).rev().chain([5, 5]) {
            p.add(id);
        }
        assert_eq!((p.ids.len(), p.order.len()), (PRINTED_MAX, PRINTED_MAX));
        assert!(!p.contains(max), "the oldest is forgotten");
        assert!(p.contains(0) && p.contains(max - 1));
    }
}
