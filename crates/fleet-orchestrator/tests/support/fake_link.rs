//! A `HostLink` with scripted replies, for tests of the code that drives worker hosts.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::wire::{HostCall, HostReply};
use fleet_orchestrator::placement::WorkerHost;
use fleet_orchestrator::{Error, Result};
use tokio::sync::oneshot;

type Reply = Pin<Box<dyn Future<Output = Result<HostReply>> + Send>>;
type Handler = Arc<dyn Fn(HostCall) -> Reply + Send + Sync>;

enum Queued {
    Now(Result<HostReply>),
    Held(oneshot::Receiver<Result<HostReply>>),
}

#[derive(Default)]
struct State {
    replies: HashMap<String, VecDeque<Queued>>,
    away: HashMap<String, String>,
    away_next: HashMap<String, String>,
    calls: Vec<(String, HostCall)>,
    real: HashMap<String, Handler>,
}

pub struct FakeLink {
    hosts: Vec<WorkerHost>,
    state: Mutex<State>,
}

fn method(call: &HostCall) -> &'static str {
    match call {
        HostCall::Spawn(_) => "spawn",
        HostCall::Stop { .. } => "stop",
        HostCall::Say { .. } => "say",
        HostCall::Peek { .. } => "peek",
        HostCall::Relaunch { .. } => "relaunch",
        HostCall::Focus { .. } => "focus",
        HostCall::Doctor => "doctor",
    }
}

impl FakeLink {
    pub fn new(hosts: Vec<WorkerHost>) -> Arc<FakeLink> {
        Arc::new(FakeLink {
            hosts,
            state: Mutex::default(),
        })
    }

    fn queue(&self, method: &str, q: Queued) {
        let mut s = self.state.lock().unwrap();
        s.replies.entry(method.to_owned()).or_default().push_back(q);
    }

    /// Queue the reply of the next `method` call.
    pub fn answer(&self, method: &str, r: Result<HostReply>) {
        self.queue(method, Queued::Now(r));
    }

    /// The next `method` call stays open until the returned sender answers it.
    pub fn hold(&self, method: &str) -> oneshot::Sender<Result<HostReply>> {
        let (tx, rx) = oneshot::channel();
        self.queue(method, Queued::Held(rx));
        tx
    }

    /// `host` answers its calls with `handler` instead of the queue.
    pub fn drive(&self, host: &str, handler: Handler) {
        let mut s = self.state.lock().unwrap();
        s.real.insert(host.to_owned(), handler);
    }

    /// Nothing reaches `host` from now on.
    pub fn away(&self, host: &str, text: &str) {
        let mut s = self.state.lock().unwrap();
        s.away.insert(host.to_owned(), text.to_owned());
    }

    /// `host` is reachable again.
    pub fn back(&self, host: &str) {
        self.state.lock().unwrap().away.remove(host);
    }

    /// `host` answers one more `ready`, then nothing reaches it.
    pub fn away_after_ready(&self, host: &str, text: &str) {
        let mut s = self.state.lock().unwrap();
        s.away_next.insert(host.to_owned(), text.to_owned());
    }

    /// The calls that reached a host, in order.
    pub fn calls(&self) -> Vec<(String, HostCall)> {
        self.state.lock().unwrap().calls.clone()
    }
}

#[async_trait]
impl HostLink for FakeLink {
    async fn call(&self, host: &str, call: HostCall) -> Result<HostReply> {
        self.ready(host).await?;
        let name = method(&call);
        let real = {
            let mut s = self.state.lock().unwrap();
            s.calls.push((host.to_owned(), call.clone()));
            s.real.get(host).cloned()
        };
        if let Some(handler) = real {
            return handler(call).await;
        }
        let next = {
            let mut s = self.state.lock().unwrap();
            s.replies.get_mut(name).and_then(VecDeque::pop_front)
        };
        match next {
            Some(Queued::Now(r)) => r,
            Some(Queued::Held(rx)) => rx
                .await
                .unwrap_or_else(|_| Err(Error::HostUnclear(format!("{name}: link closed")))),
            None => panic!("no reply queued for {name}"),
        }
    }

    async fn ready(&self, host: &str) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if let Some(text) = s.away.get(host) {
            return Err(Error::HostAway(text.clone()));
        }
        if let Some(text) = s.away_next.remove(host) {
            s.away.insert(host.to_owned(), text);
        }
        Ok(())
    }

    fn hosts(&self) -> Vec<WorkerHost> {
        self.hosts.clone()
    }
}
