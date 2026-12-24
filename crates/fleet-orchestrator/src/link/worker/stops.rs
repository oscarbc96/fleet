//! The stops the hub asked for, each tried again until its launch is marked stopped.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{RwLock, watch};
use tokio::time::sleep;

use super::launch_ref;
use crate::link::conn::Backoff;
use crate::link::exec::{Executor, STALE};
use crate::link::wire::{HostCall, LaunchRef};
use crate::store::{LaunchId, Store};

/// What the hub asked for, in order.
#[derive(Default)]
struct State {
    seq: u64,
    /// The last stop of each launch that has a task.
    asked: HashMap<LaunchId, u64>,
    /// When the hub last wanted a launch to run. Only kept while a task may need it.
    wanted: HashMap<LaunchId, (LaunchRef, u64)>,
    /// A hello is open: its reply says what the hub wants.
    hello: bool,
}

pub(super) struct Stops {
    exec: Arc<Executor>,
    store: Arc<dyn Store>,
    state: Mutex<State>,
    /// Read by a try, from its look at `state` to its end.
    trying: RwLock<()>,
}

/// No stop is tried while this lives.
pub(super) struct Paused<'a>(&'a Stops);

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        self.0.state().hello = false;
    }
}

impl Stops {
    pub(super) fn new(exec: Arc<Executor>, store: Arc<dyn Store>) -> Arc<Stops> {
        Arc::new(Stops {
            exec,
            store,
            state: Mutex::default(),
            trying: RwLock::default(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("stops")
    }

    /// Start no try and wait for the running ones: a hello must not name a launch that is
    /// being stopped.
    pub(super) async fn pause(&self) -> Paused<'_> {
        self.state().hello = true;
        let paused = Paused(self);
        drop(self.trying.write().await);
        paused
    }

    /// The hub wants these launches. Whether that can matter to a task.
    pub(super) fn want(&self, launches: impl IntoIterator<Item = LaunchRef>) -> bool {
        let mut state = self.state();
        if state.asked.is_empty() {
            return false;
        }
        state.seq += 1;
        let seq = state.seq;
        let launches = launches.into_iter();
        let wanted = launches.map(|at| (at.launch_id.clone(), (at, seq)));
        state.wanted.extend(wanted);
        true
    }

    /// The hub wants the launch it asks for. Returns once no try from before runs.
    pub(super) async fn requested(&self, call: &HostCall) {
        let (HostCall::Spawn(spec) | HostCall::Relaunch { spec, .. }) = call else {
            return;
        };
        if self.want([spec.at.clone()]) {
            drop(self.trying.write().await);
        }
    }

    /// Stop `launches` beside the link, so a slow tab does not hold it. A launch has one task,
    /// however often the hub asks.
    pub(super) fn ask(self: &Arc<Self>, launches: Vec<LaunchId>, daemon: &watch::Receiver<bool>) {
        let mut state = self.state();
        for id in launches.into_iter().collect::<HashSet<_>>() {
            state.seq += 1;
            let seq = state.seq;
            if state.asked.insert(id.clone(), seq).is_none() {
                tokio::spawn(self.clone().run(id, daemon.clone()));
            }
        }
    }

    async fn run(self: Arc<Self>, id: LaunchId, mut daemon: watch::Receiver<bool>) {
        let mut backoff = Backoff::default();
        while !*daemon.borrow() {
            if self.attempt(&id).await {
                return;
            }
            tokio::select! {
                _ = sleep(backoff.next_delay()) => {}
                _ = daemon.wait_for(|s| *s) => return,
            }
        }
    }

    /// Try once. True when nothing is left to do and the task has given up its place.
    async fn attempt(&self, id: &LaunchId) -> bool {
        let _trying = self.trying.read().await;
        let asked = {
            let state = self.state();
            if state.hello {
                return false;
            }
            state.asked.get(id).copied().unwrap_or_default()
        };
        let link = match self.store.link_launch(id).await {
            Ok(Some(l)) if l.stopped_at.is_none() => l,
            Ok(_) => return self.leave(id, asked),
            Err(e) => {
                tracing::warn!("reading a launch the hub dropped failed, will retry: {e}");
                return false;
            }
        };
        let at = launch_ref(&link);
        // a newer launch of the run closes the tab of this one: a stop could take both
        let wanted = self.state().wanted.values().any(|(w, seq)| {
            *seq > asked
                && w.run == at.run
                && (w.launch_id == at.launch_id || w.launch_n > at.launch_n)
        });
        if wanted {
            return self.leave(id, asked);
        }
        let stop = HostCall::Stop {
            at,
            close: None,
            note: None,
        };
        match Box::pin(self.exec.handle(stop)).await {
            Ok(_) => self.leave(id, asked),
            // final: a newer launch took over, nothing older is left to stop
            Err(e) if e.to_string().ends_with(STALE) => self.leave(id, asked),
            Err(e) => {
                tracing::warn!("stopping a launch the hub dropped failed, will retry: {e}");
                false
            }
        }
    }

    /// Give up the place of the task, unless the hub asked again since.
    fn leave(&self, id: &LaunchId, asked: u64) -> bool {
        let mut state = self.state();
        if state.asked.get(id).is_some_and(|seq| *seq != asked) {
            return false;
        }
        state.asked.remove(id);
        if state.asked.is_empty() {
            state.wanted.clear();
        }
        true
    }
}
