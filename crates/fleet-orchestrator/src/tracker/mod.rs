//! Ticket trackers. M1 ships the local folder tracker only.

pub mod local;

use std::collections::BTreeSet;

use crate::Result;

pub use local::LocalTracker;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketState {
    Todo,
    Ready,
    InProgress,
    Done,
}

impl TicketState {
    pub fn as_str(self) -> &'static str {
        match self {
            TicketState::Todo => "todo",
            TicketState::Ready => "ready",
            TicketState::InProgress => "in_progress",
            TicketState::Done => "done",
        }
    }

    pub fn parse(s: &str) -> Option<TicketState> {
        Some(match s.trim() {
            "todo" => TicketState::Todo,
            "ready" => TicketState::Ready,
            "in_progress" => TicketState::InProgress,
            "done" => TicketState::Done,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    pub id: String,
    pub title: String,
    pub state: TicketState,
    pub labels: Vec<String>,
    pub body: String,
}

pub trait Tracker {
    /// Tickets that may start: state `ready`, or `todo` with label `fleet`, minus `exclude`
    /// (ids that already have an open run). A ticket that cannot be read is logged and skipped.
    fn list_ready(&self, exclude: &BTreeSet<String>) -> Result<Vec<Ticket>>;
    fn get(&self, id: &str) -> Result<Ticket>;
    fn set_state(&self, id: &str, s: TicketState) -> Result<()>;
    fn comment(&self, id: &str, text: &str) -> Result<()>;
    /// New `todo` ticket; returns it with its generated id.
    fn create(&self, title: &str, body: &str, labels: &[String]) -> Result<Ticket>;
    /// Record the pull request URL on the ticket.
    fn link_pr(&self, id: &str, url: &str) -> Result<()>;
}
