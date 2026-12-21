//! In-memory tracker for tests of the sync loop, the outbox and the auto start pass.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{Changed, Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError};
use crate::config::TrackerBackend;

#[derive(Default)]
struct Inner {
    /// Tickets with the change sequence number of their last write.
    tickets: Vec<(u64, Ticket)>,
    seq: u64,
    fail: Option<TrackerError>,
    not_modified: bool,
    writes: Vec<String>,
    gate: Option<Arc<WriteGate>>,
}

/// Parks the next `set_state` before it does anything: `entered` fires when it arrives,
/// it goes on after `release`.
#[derive(Default)]
pub struct WriteGate {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

pub struct FakeTracker {
    backend: TrackerBackend,
    inner: Mutex<Inner>,
}

impl FakeTracker {
    pub fn with(tickets: Vec<Ticket>) -> FakeTracker {
        let f = FakeTracker {
            backend: TrackerBackend::Github,
            inner: Mutex::new(Inner::default()),
        };
        for t in tickets {
            f.push_change(t);
        }
        f
    }

    pub fn with_backend(mut self, b: TrackerBackend) -> FakeTracker {
        self.backend = b;
        self
    }

    /// Add or replace a ticket as if it changed upstream.
    pub fn push_change(&self, t: Ticket) {
        let mut g = self.inner.lock().unwrap();
        g.seq += 1;
        let seq = g.seq;
        match g.tickets.iter_mut().find(|(_, x)| x.id == t.id) {
            Some(slot) => *slot = (seq, t),
            None => g.tickets.push((seq, t)),
        }
    }

    /// The next call of any method fails with `err`.
    pub fn fail_next(&self, err: TrackerError) {
        self.inner.lock().unwrap().fail = Some(err);
    }

    /// The next `set_state` parks on the returned gate (a write in flight).
    pub fn gate_next_set_state(&self) -> Arc<WriteGate> {
        let g = Arc::new(WriteGate::default());
        self.inner.lock().unwrap().gate = Some(g.clone());
        g
    }

    /// The next `list_changed` answers not modified.
    pub fn not_modified_next(&self) {
        self.inner.lock().unwrap().not_modified = true;
    }

    /// Writes seen so far: `set_state GH-7 in_progress`, `comment GH-7 text`,
    /// `link_pr GH-7 url`, `create title`.
    pub fn writes(&self) -> Vec<String> {
        self.inner.lock().unwrap().writes.clone()
    }

    async fn write_state(
        &self,
        id: &str,
        s: TicketState,
        reopen: bool,
    ) -> Result<(), TrackerError> {
        let gate = self.inner.lock().unwrap().gate.take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        let seq = g.seq + 1;
        let slot = g
            .tickets
            .iter_mut()
            .find(|(_, t)| t.id == id)
            .ok_or_else(|| TrackerError::NotFound(id.to_string()))?;
        slot.0 = seq;
        if reopen || !slot.1.state.is_closed() || s.is_closed() || s == TicketState::Todo {
            slot.1.state = s;
        }
        g.seq = seq;
        g.writes.push(format!("set_state {id} {}", s.as_str()));
        Ok(())
    }

    fn check(g: &mut Inner) -> Result<(), TrackerError> {
        match g.fail.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl Tracker for FakeTracker {
    fn backend(&self) -> TrackerBackend {
        self.backend
    }

    async fn list_changed(&self, since: &Cursor) -> Result<Changed, TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        if std::mem::take(&mut g.not_modified) {
            return Ok(Changed {
                tickets: Vec::new(),
                cursor: since.clone(),
                not_modified: true,
            });
        }
        let after: Option<u64> = since.value.as_deref().and_then(|v| v.parse().ok());
        let tickets = g
            .tickets
            .iter()
            .filter(|(s, _)| after.is_none_or(|a| *s > a))
            .map(|(_, t)| t.clone())
            .collect();
        Ok(Changed {
            tickets,
            cursor: Cursor {
                value: Some(g.seq.to_string()),
                etag: None,
            },
            not_modified: false,
        })
    }

    async fn list(&self, state: Option<TicketState>) -> Result<Vec<Ticket>, TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        Ok(g.tickets
            .iter()
            .map(|(_, t)| t)
            .filter(|t| state.is_none_or(|s| t.state == s))
            .cloned()
            .collect())
    }

    async fn get(&self, id: &str) -> Result<Ticket, TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        g.tickets
            .iter()
            .map(|(_, t)| t)
            .find(|t| t.id == id)
            .cloned()
            .ok_or_else(|| TrackerError::NotFound(id.to_string()))
    }

    /// Like GitHub: a run-driven write never reopens a closed ticket (the write is recorded,
    /// the state stays closed); `set_state_explicit` does.
    async fn set_state(&self, id: &str, s: TicketState) -> Result<(), TrackerError> {
        self.write_state(id, s, false).await
    }

    async fn set_state_explicit(&self, id: &str, s: TicketState) -> Result<(), TrackerError> {
        self.write_state(id, s, true).await
    }

    async fn comment(&self, id: &str, text: &str) -> Result<(), TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        if !g.tickets.iter().any(|(_, t)| t.id == id) {
            return Err(TrackerError::NotFound(id.to_string()));
        }
        g.writes.push(format!("comment {id} {text}"));
        Ok(())
    }

    async fn create(&self, t: NewTicket) -> Result<Ticket, TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        g.seq += 1;
        let id = format!("FAKE-{}", g.seq);
        let ticket = Ticket {
            url: format!("fake://{id}"),
            id,
            title: t.title.clone(),
            state: TicketState::Todo,
            labels: t.labels,
            body: t.body,
            updated_at: None,
        };
        let seq = g.seq;
        g.tickets.push((seq, ticket.clone()));
        g.writes.push(format!("create {}", t.title));
        Ok(ticket)
    }

    async fn link_pr(&self, id: &str, url: &str) -> Result<(), TrackerError> {
        let mut g = self.inner.lock().unwrap();
        Self::check(&mut g)?;
        if !g.tickets.iter().any(|(_, t)| t.id == id) {
            return Err(TrackerError::NotFound(id.to_string()));
        }
        g.writes.push(format!("link_pr {id} {url}"));
        Ok(())
    }

    fn url(&self, id: &str) -> String {
        format!("fake://{id}")
    }
}
