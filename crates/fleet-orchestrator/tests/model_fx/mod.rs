//! A worker host as a small model: what `link::exec` answers and what is left on the host, for
//! one hub run, without Rex, git or a store. Fast enough for thousands of random steps.
#![allow(dead_code)]
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use fleet_orchestrator::link::wire::{
    HeldLaunch, HostCall, HostReply, LaunchRef, Signal, SignalBody, Spawned,
};
use fleet_orchestrator::ops::{SayOutcome, SayResult};
use fleet_orchestrator::{Error, Result};
use tokio::sync::oneshot;

pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// When the answer of a call reaches the hub.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    Now,
    LostAfter,
    LostBefore,
    HeldAfter,
    HeldBefore,
}

/// How a launch is refused.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Refusal {
    /// Before the host writes it down.
    Early,
    /// Written down, the worker before it lives on.
    Late,
    /// Its tab did not open, and the worker before it was closed for it.
    Retires,
}

#[derive(Debug, Clone)]
struct Launch {
    at: LaunchRef,
    /// The host's local run: one that was stopped is closed, and a later launch gets a new one.
    attempt: u32,
    spawned: Option<Spawned>,
    /// The order in which tabs opened.
    opened: u32,
    alive: bool,
    stopped: bool,
    /// The launch a relaunch of the host itself replaces.
    replaces: Option<String>,
}

impl Launch {
    fn is_open(&self) -> bool {
        self.spawned.is_some()
    }

    /// A launch of the hub, or one the hub was told about.
    fn known(&self) -> bool {
        self.is_open() || self.replaces.is_none()
    }
}

/// What happened at least once.
#[derive(Debug, Clone, Default)]
pub struct Seen {
    pub own: usize,
    pub own_unopened: usize,
    pub refused: usize,
    pub stopped_on_hello: usize,
    pub opened: usize,
}

struct Model {
    rng: Rng,
    /// Every call is done and answered at once.
    calm: bool,
    launches: Vec<Launch>,
    attempt: u32,
    closed: bool,
    /// The worker is dead and nothing here starts it again.
    given_up: bool,
    tabs: u32,
    /// Text that no worker has read yet, and what the workers read.
    inbox: String,
    read: String,
    outbox: Vec<Signal>,
    told: BTreeSet<String>,
    held: Vec<oneshot::Sender<()>>,
    seen: Seen,
}

type Done<T> = std::result::Result<T, String>;

fn stale<T>() -> Done<T> {
    Err("stale launch".into())
}

impl Model {
    fn find(&self, at: &LaunchRef) -> Option<usize> {
        self.launches.iter().position(|l| l.at == *at)
    }

    fn is_closed(&self, l: &Launch) -> bool {
        l.attempt < self.attempt || self.closed
    }

    /// The last launch that opened a tab in `attempt`.
    fn latest(&self, attempt: u32) -> Option<&Launch> {
        let of = |l: &&Launch| l.attempt == attempt && l.is_open();
        self.launches.iter().filter(of).max_by_key(|l| l.opened)
    }

    fn superseded(&self, at: &LaunchRef) -> bool {
        self.launches
            .iter()
            .any(|l| l.known() && l.at.launch_n >= at.launch_n && l.at.launch_id != at.launch_id)
    }

    fn taken_over(&self, at: &LaunchRef) -> bool {
        self.launches
            .iter()
            .any(|l| l.is_open() && l.at.launch_n > at.launch_n)
    }

    fn current(&self, at: &LaunchRef) -> Done<usize> {
        let Some(i) = self.find(at).filter(|&i| self.launches[i].is_open()) else {
            return stale();
        };
        let l = &self.launches[i];
        if self.taken_over(at) || self.latest(l.attempt).is_none_or(|x| x.at != l.at) {
            return stale();
        }
        Ok(i)
    }

    fn signal(&mut self, at: LaunchRef, body: SignalBody) {
        self.outbox.push(Signal {
            uuid: uuid::Uuid::new_v4().to_string(),
            at,
            ts_ms: 1,
            body,
        });
    }

    /// A new tab for launch `i`; the older ones are closed first.
    fn open(&mut self, i: usize) -> Spawned {
        for l in &mut self.launches {
            l.alive = false;
        }
        self.tabs += 1;
        let spawned = Spawned {
            cwd: "/srv/side-app".into(),
            branch: Some("feature-x".into()),
            session: "fleet".into(),
            window_id: format!("w{}", self.tabs),
            block_id: Some(format!("b{}", self.tabs)),
            label: "SIDE-1".into(),
            account: None,
            model: None,
        };
        let l = &mut self.launches[i];
        (l.alive, l.opened, l.spawned) = (true, self.tabs, Some(spawned.clone()));
        self.given_up = false;
        let text = std::mem::take(&mut self.inbox);
        self.read.push_str(&text);
        self.seen.opened += 1;
        spawned
    }

    /// `host.spawn`, or `host.relaunch` when `from` is set.
    fn launch(
        &mut self,
        from: Option<&LaunchRef>,
        at: &LaunchRef,
        inbox: &str,
        refusal: Option<Refusal>,
    ) -> Done<Spawned> {
        let known = self.find(at);
        if let Some(i) = known {
            if self.launches[i].stopped {
                return Err("refused: launch was stopped".into());
            }
            if let Some(s) = &self.launches[i].spawned {
                return Ok(s.clone());
            }
        } else if let Some(from) = from {
            match self.find(from) {
                None => return stale(),
                Some(i) if self.launches[i].is_open() => drop(self.current(from)?),
                Some(_) => {}
            }
        }
        if self.superseded(at) {
            return stale();
        }
        if refusal == Some(Refusal::Early) {
            self.seen.refused += 1;
            return Err("refused: no account".into());
        }
        if self.closed {
            (self.attempt, self.closed) = (self.attempt + 1, false);
        }
        let i = known.unwrap_or_else(|| {
            self.launches.push(Launch {
                at: at.clone(),
                attempt: 0,
                spawned: None,
                opened: 0,
                alive: false,
                stopped: false,
                replaces: None,
            });
            self.launches.len() - 1
        });
        self.launches[i].attempt = self.attempt;
        self.inbox.push_str(inbox);
        let Some(refusal) = refusal else {
            return Ok(self.open(i));
        };
        self.seen.refused += 1;
        if refusal == Refusal::Retires {
            self.launches.iter_mut().for_each(|l| l.alive = false);
        }
        let old = self.latest(self.attempt).filter(|l| !l.stopped && !l.alive);
        if let Some(old) = old.map(|l| l.at.clone()) {
            self.given_up = true;
            if self.told.insert(old.launch_id.clone()) {
                let body = SignalBody::NeedsOwner {
                    reason: "spawn_failed".into(),
                    text: "the launch failed on this host".into(),
                };
                self.signal(old, body);
            }
        }
        Err("SIDE-1 did not start: no tab".into())
    }

    fn stop(&mut self, at: &LaunchRef) -> Done<()> {
        let Some(i) = self.find(at) else {
            return stale();
        };
        let l = self.launches[i].clone();
        let spare = if l.is_open() {
            self.current(at)?;
            false
        } else {
            let another = self.latest(l.attempt).is_some_and(|x| !x.stopped);
            self.is_closed(&l) || self.taken_over(at) || another
        };
        if !spare && l.attempt == self.attempt {
            self.closed = true;
            self.launches.iter_mut().for_each(|l| l.alive = false);
        }
        self.launches[i].stopped = true;
        for x in &mut self.launches[i + 1..] {
            if !spare && x.attempt == l.attempt && !x.known() {
                x.stopped = true;
            }
        }
        Ok(())
    }

    /// The host relaunches its worker by itself; `opens` is false when it stops half way, with
    /// the launch written down and no tab.
    fn relaunch_itself(&mut self, opens: bool) -> bool {
        let Some(last) = self.latest(self.attempt).cloned() else {
            return false;
        };
        // as `link::worker::newest`: one that was stopped before it opened hides no other
        let shown = |l: &&Launch| l.is_open() || !l.stopped;
        let newest = self.launches.iter().rfind(shown).is_some_and(|l| l.stopped);
        if self.closed || self.given_up || last.stopped || newest {
            return false;
        }
        let id = &last.at.launch_id;
        let begun = self
            .launches
            .iter()
            .position(|l| !l.is_open() && !l.stopped && l.replaces.as_ref() == Some(id));
        let i = begun.unwrap_or_else(|| {
            self.launches.push(Launch {
                at: LaunchRef {
                    run: last.at.run,
                    launch_id: uuid::Uuid::new_v4().to_string(),
                    launch_n: last.at.launch_n + 1,
                },
                attempt: self.attempt,
                spawned: None,
                opened: 0,
                alive: false,
                stopped: false,
                replaces: Some(id.clone()),
            });
            self.launches.len() - 1
        });
        if !opens {
            self.seen.own_unopened += 1;
            return true;
        }
        let spawned = self.open(i);
        let at = self.launches[i].at.clone();
        let replaces = id.clone();
        self.signal(at, SignalBody::Launched { replaces, spawned });
        self.seen.own += 1;
        true
    }

    fn say(&mut self, at: &LaunchRef, text: &str) -> Done<SayOutcome> {
        let i = self.current(at)?;
        if self.closed {
            return Err("SIDE-1 is closed".into());
        }
        if self.launches[i].alive {
            if self.rng.below(2) == 0 {
                self.read.push_str(text);
                return Ok(SayOutcome::Typed);
            }
            self.inbox.push_str(text);
            return Ok(SayOutcome::Inboxed);
        }
        self.inbox.push_str(text);
        self.given_up = false;
        match self.relaunch_itself(true) {
            true => Ok(SayOutcome::InboxedRelaunched),
            false => Err("SIDE-1 did not start".into()),
        }
    }

    fn call(&mut self, call: &HostCall) -> Done<HostReply> {
        let refusal = match self.rng.below(12) {
            _ if self.calm => None,
            0 => Some(Refusal::Early),
            1 => Some(Refusal::Late),
            2 => Some(Refusal::Retires),
            _ => None,
        };
        Ok(match call {
            HostCall::Spawn(s) => HostReply::Spawned(self.launch(None, &s.at, &s.inbox, refusal)?),
            HostCall::Relaunch { from, spec } => {
                HostReply::Spawned(self.launch(Some(from), &spec.at, &spec.inbox, refusal)?)
            }
            HostCall::Stop { at, .. } => {
                self.stop(at)?;
                HostReply::Stopped { tokens: None }
            }
            HostCall::Say { at, text } => HostReply::Said(SayResult {
                outcome: self.say(at, text)?,
                message: "said".into(),
            }),
            other => panic!("not modelled: {other:?}"),
        })
    }
}

pub struct ModelHost {
    pub name: &'static str,
    model: Mutex<Model>,
}

impl ModelHost {
    pub fn new(name: &'static str, seed: u64) -> Arc<ModelHost> {
        Arc::new(ModelHost {
            name,
            model: Mutex::new(Model {
                rng: Rng(seed),
                calm: false,
                launches: Vec::new(),
                attempt: 0,
                closed: false,
                given_up: false,
                tabs: 0,
                inbox: String::new(),
                read: String::new(),
                outbox: Vec::new(),
                told: BTreeSet::new(),
                held: Vec::new(),
                seen: Seen::default(),
            }),
        })
    }

    fn model(&self) -> MutexGuard<'_, Model> {
        self.model.lock().unwrap()
    }

    fn answer(&self) -> Answer {
        let mut m = self.model();
        match m.rng.below(12) {
            _ if m.calm => Answer::Now,
            0 => Answer::LostAfter,
            1 => Answer::LostBefore,
            2 | 3 => Answer::HeldAfter,
            4 | 5 => Answer::HeldBefore,
            _ => Answer::Now,
        }
    }

    /// Wait for [`Self::release`]; false when the link broke first.
    async fn gate(&self) -> bool {
        let (tx, rx) = oneshot::channel();
        self.model().held.push(tx);
        rx.await.is_ok()
    }

    pub async fn handle(&self, call: HostCall) -> Result<HostReply> {
        let run = || {
            let done = self.model().call(&call);
            done.map_err(|e| Error::HostRefused(format!("host {}: {e}", self.name)))
        };
        let unclear = || {
            Err(Error::HostUnclear(format!(
                "host {}: link closed",
                self.name
            )))
        };
        match self.answer() {
            Answer::Now => run(),
            Answer::LostBefore => unclear(),
            Answer::LostAfter => {
                let _ = run();
                unclear()
            }
            Answer::HeldAfter => {
                let reply = run();
                if self.gate().await { reply } else { unclear() }
            }
            Answer::HeldBefore => {
                if self.gate().await {
                    return run();
                }
                // the call was on its way when the link broke: it may still arrive
                if self.model().rng.below(2) == 0 {
                    let _ = run();
                }
                unclear()
            }
        }
    }

    /// Let the calls that wait go on.
    pub fn release(&self) -> usize {
        let held = std::mem::take(&mut self.model().held);
        held.into_iter().filter_map(|tx| tx.send(()).ok()).count()
    }

    /// The link broke: nobody hears the answers that wait.
    pub fn cut(&self) {
        self.model().held.clear();
    }

    pub fn calm(&self) {
        self.model().calm = true;
    }

    /// What `host.hello` lists.
    pub fn holds(&self) -> Vec<HeldLaunch> {
        let m = self.model();
        let mut held = Vec::new();
        for l in m.launches.iter().filter(|l| !l.stopped) {
            let latest = m.latest(l.attempt).is_some_and(|x| x.at == l.at);
            if latest || (!l.is_open() && !m.is_closed(l)) {
                held.push(HeldLaunch {
                    at: l.at.clone(),
                    alive: l.alive,
                    spawned: l.spawned.clone(),
                });
            }
        }
        held
    }

    /// The hub's answer to a hello or to signals named these launches.
    pub fn stop(&self, ids: &[String]) {
        let mut m = self.model();
        for id in ids {
            let l = m.launches.iter().find(|l| l.at.launch_id == *id);
            if let Some(at) = l.filter(|l| !l.stopped).map(|l| l.at.clone()) {
                let _ = m.stop(&at);
                m.seen.stopped_on_hello += 1;
            }
        }
    }

    pub fn relaunch_itself(&self, opens: bool) -> bool {
        self.model().relaunch_itself(opens)
    }

    /// The host's own pass: it goes on with a relaunch that stopped half way, and starts a dead
    /// worker again unless it gave it up.
    pub fn pass(&self) -> bool {
        let mut m = self.model();
        let begun = |l: &Launch| !l.known() && !l.stopped && !m.is_closed(l);
        if m.launches.iter().any(|l| l.alive) && !m.launches.iter().any(begun) {
            return false;
        }
        m.relaunch_itself(true)
    }

    /// The worker dies; `told`: the host has given it up.
    pub fn exit(&self, told: bool) -> bool {
        let mut m = self.model();
        let Some(l) = m.launches.iter_mut().find(|l| l.alive) else {
            return false;
        };
        l.alive = false;
        let at = l.at.clone();
        if told {
            m.given_up = true;
            let body = SignalBody::NeedsOwner {
                reason: "relaunch_cap".into(),
                text: "it keeps dying".into(),
            };
            m.signal(at, body);
        }
        true
    }

    pub fn outbox(&self) -> Vec<Signal> {
        self.model().outbox.clone()
    }

    pub fn acked(&self, uuids: &[String]) {
        self.model().outbox.retain(|s| !uuids.contains(&s.uuid));
    }

    pub fn alive(&self) -> usize {
        self.model().launches.iter().filter(|l| l.alive).count()
    }

    /// Every text this host took.
    pub fn text(&self) -> String {
        let m = self.model();
        format!("{}{}", m.read, m.inbox)
    }

    /// The launches the host made by itself.
    pub fn own(&self) -> Vec<String> {
        let m = self.model();
        let own = m.launches.iter().filter(|l| l.replaces.is_some());
        own.map(|l| l.at.launch_id.clone()).collect()
    }

    pub fn seen(&self) -> Seen {
        self.model().seen.clone()
    }

    pub fn dump(&self) -> String {
        let m = self.model();
        let one = |l: &Launch| {
            let own = if l.replaces.is_some() { "own " } else { "" };
            format!(
                "{own}{}/{} open={} alive={} stopped={}",
                l.at.launch_n, l.attempt, l.opened, l.alive, l.stopped
            )
        };
        let tail = m.launches.len().saturating_sub(5);
        let all: Vec<_> = m.launches[tail..].iter().map(one).collect();
        format!("{} closed={} {all:?}", self.name, m.closed)
    }
}
