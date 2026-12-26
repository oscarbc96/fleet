//! `fleet dash`: read-only dashboard over the daemon, plus OSC 7501 owner alerts.
pub mod actions;
pub mod osc;

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use ratatui::Frame;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind};
use ratatui::layout::{Alignment, Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub use actions::{
    CTRL_C, CTRL_P, HostsUi, Keyed, OutcomeStats, PaletteState, RunCall, SayPrompt, Ui, VERDICTS,
    call_footer, fetch_outcomes, handle_key, key_code, outcome_stats, palette_items, palette_sel,
    render_hosts, render_outcomes, render_ui, run_ref, run_run_call,
};
pub use osc::{Alerts, OscRecord, osc7501, record_for_row};

use crate::capacity::Capacity;
use crate::hosts::{
    HostView, OWN_RUNS_REASON, SKEWED_REASON, STRANDED_REASON, UNLISTED_REASON, shown,
};
use crate::manager::Scope;
use crate::paths::{Paths, RunKind};
use crate::placement::HostState;
use crate::protocol::{
    ListParams, PROTOCOL_VERSION, PeekParams, ReviewItemView, ReviewLsParams, ReviewLsReply,
    ReviewSetParams, RunView,
};
use crate::rex::{RexError, Terminal};
use crate::rpc::client::Client;
use crate::store::EventRow;

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub run_id: i64,
    pub project: String,
    pub ticket: String,
    pub kind: RunKind,
    pub worker: String,
    /// `running`, `blocked`, `review`, `failed`, `queued`, ...
    pub state: String,
    /// Unix seconds of the last state change; orders NEEDS YOU by age.
    pub since: i64,
    /// Unix seconds of the last event seen for the run (the last-signal column).
    pub signal: i64,
    pub session: Option<String>,
    /// An open NEEDS_OWNER keeps the row in NEEDS YOU whatever its run state.
    pub owner: bool,
    /// Question, verdict, failure reason or waiting reason.
    pub text: String,
    pub tokens: String,
    /// `-`, `pend`, `red`, `green` or `merged`.
    pub checks: String,
    pub window_id: Option<String>,
    pub block_id: Option<String>,
    /// Exec tag when not local: `light`, `ci` or `remote:<host>`.
    pub exec: String,
    /// Liveness flagged the run as stalled: shown as `STALL` in the state column.
    pub stalled: bool,
    /// Its process ended to free memory: `PARKED` in the state column.
    pub parked: bool,
    /// `review.auto` of the run's project (`true` until a resync says otherwise).
    pub review_auto: bool,
    /// The state the open NEEDS_OWNER flag was raised in; the flag ends when the run leaves
    /// `failed` or `blocked` that it was raised in, not before.
    pub owner_state: String,
    /// Worker host the run is placed on: its tab is there, not in this machine's Rex.
    pub placed_on: Option<String>,
    /// That host's state when it is not up.
    pub host_state: Option<String>,
    /// A notice about a worker host (the ticket is its name), not a run.
    pub host_line: bool,
    /// Set for a review queue item (`#<n> <ticket> <kind> <title>`), not a run.
    pub review: Option<ReviewRow>,
    /// Named manager of the run or item.
    pub manager: Option<String>,
}

/// What a review queue row carries beyond the shared columns.
#[derive(Debug, Clone, PartialEq)]
pub struct ReviewRow {
    pub id: i64,
    pub url: String,
    pub kind: String,
    /// `pending` or `changes`.
    pub state: String,
}

/// Input plus output tokens, compact (`950`, `12.3k`, `1.2M`).
fn fmt_tokens(t: crate::store::Tokens) -> String {
    let n = t.input + t.output;
    match n {
        0..1000 => n.to_string(),
        1000..1_000_000 => format!("{:.1}k", n as f64 / 1e3),
        _ => format!("{:.1}M", n as f64 / 1e6),
    }
}

/// CHECKS column of a run.
fn fmt_checks(v: &RunView) -> String {
    if v.merged {
        return "merged".into();
    }
    match v.checks.as_deref() {
        Some("pending") => "pend",
        Some("red") => "red",
        Some("green") => "green",
        _ => "-",
    }
    .into()
}

impl Row {
    pub fn new(project: &str, ticket: &str) -> Row {
        Row {
            run_id: 0,
            project: project.into(),
            ticket: ticket.into(),
            kind: RunKind::Work,
            worker: String::new(),
            state: String::new(),
            since: 0,
            signal: 0,
            session: None,
            owner: false,
            text: String::new(),
            tokens: "-".into(),
            checks: "-".into(),
            window_id: None,
            block_id: None,
            exec: String::new(),
            stalled: false,
            parked: false,
            review_auto: true,
            owner_state: String::new(),
            placed_on: None,
            host_state: None,
            host_line: false,
            review: None,
            manager: None,
        }
    }

    /// A pending or changes review item as a NEEDS YOU row; it sorts after the runs.
    pub fn from_review(i: &ReviewItemView) -> Row {
        let mut r = Row::new(&i.project, &i.ticket);
        r.state = i.state.clone();
        r.since = i.created_at;
        r.signal = i.created_at;
        r.text = i.title.clone();
        r.manager = i.manager.clone();
        r.review = Some(ReviewRow {
            id: i.id,
            url: i.url.clone(),
            kind: i.kind.clone(),
            state: i.state.clone(),
        });
        r
    }

    /// The NEEDS YOU line of a host that is down or stale with its strand alert claimed and runs
    /// still open there, or skewed.
    fn from_host(h: &HostView) -> Option<Row> {
        let name = shown(&h.name);
        // a link that answers over Rex but stays down flaps to `stale`: same outage
        let down = h.state == HostState::Down.as_str() || h.state == HostState::Stale.as_str();
        // once its runs are closed or moved there is nothing left to act on
        let stranded = h.strand_notified_at.filter(|_| down && h.open_runs > 0);
        let (text, since) = if let Some(since) = stranded {
            let text = format!(
                "host {name} down with open runs: wait, or `fleet relaunch RUN --host NAME`"
            );
            (text, since)
        } else if h.state == HostState::Skewed.as_str() {
            let other = h.detail.as_deref().unwrap_or("another link version");
            let text = format!("host {name} has {}, upgrade fleet there", shown(other));
            (text, 0)
        } else {
            return None;
        };
        let mut r = Row::new("fleet", &h.name);
        r.state = h.state.clone();
        r.since = since;
        r.signal = since;
        r.owner = true;
        r.text = text;
        r.host_line = true;
        Some(r)
    }

    fn from_view(v: &RunView) -> Row {
        let state = v.state.as_str();
        let reason = v
            .question
            .clone()
            .or_else(|| v.waiting_reason.clone())
            .filter(|t| !t.is_empty());
        let pending = review_pending(state, v.review_auto, v.verdict.is_some());
        // A stalled run and a run that gave up (relaunch cap, failover chain end) need the
        // owner whatever their state says; a closed or queued run does not.
        let attention = v.needs_attention() && !matches!(state, "closed" | "queued");
        let needs =
            !pending && (section_of(state, reason.is_some()) == Section::Needs || attention);
        let owner = needs && !matches!(state, "blocked" | "review");
        let text = if needs {
            v.question
                .clone()
                .or_else(|| v.verdict.map(|d| d.as_str().to_string()))
                .or_else(|| v.waiting_reason.clone())
                .or_else(|| attention_text(v))
                .or_else(|| {
                    (state == "review" && !v.review_auto).then(|| "review: manual".to_string())
                })
        } else {
            v.waiting_reason.clone()
        };
        Row {
            run_id: v.id,
            project: v.project.clone(),
            ticket: v.ticket.clone(),
            kind: v.kind,
            worker: v.persona.clone().unwrap_or_else(|| v.runtime.clone()),
            state: state.to_string(),
            since: v.updated_at,
            signal: v.updated_at,
            session: v.rex_session.clone(),
            owner,
            text: text.unwrap_or_default(),
            tokens: v.tokens.map_or_else(|| "-".into(), fmt_tokens),
            checks: fmt_checks(v),
            window_id: v.window_id.clone(),
            block_id: v.block_id.clone(),
            exec: match v.exec.as_str() {
                "local" => String::new(),
                _ => v.exec_tag(),
            },
            stalled: v.stalled,
            parked: v.parked,
            review_auto: v.review_auto,
            owner_state: if owner {
                state.to_string()
            } else {
                String::new()
            },
            placed_on: v.placed_on.clone(),
            host_state: v.host_state.clone(),
            host_line: false,
            review: None,
            manager: v.manager.clone(),
        }
    }
}

/// Why a run needs the owner when nothing else says: a stall or a fail kind.
fn attention_text(v: &RunView) -> Option<String> {
    match v.fail_kind.as_deref() {
        Some("relaunch_cap") => Some("relaunch cap reached".into()),
        Some("failover_end") => Some("failover chain exhausted".into()),
        Some("worker_failed") => Some("worker gave up".into()),
        _ if v.stalled => Some("stalled".into()),
        _ => None,
    }
}

/// NEEDS YOU order: runs before review queue items (old ones must not bury a blocked or
/// failed run), each group oldest first.
fn sort_needs(rows: &mut [Row]) {
    rows.sort_by_key(|r| (r.review.is_some(), r.since));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Section {
    Needs,
    Running,
    Queue,
    Gone,
}

/// A `review` run with auto review on and no verdict yet: the reviewer is still working.
fn review_pending(state: &str, auto_review: bool, has_verdict: bool) -> bool {
    state == "review" && auto_review && !has_verdict
}

/// `has_reason`: a failed run is only NEEDS YOU when it carries a NEEDS_OWNER reason.
fn section_of(state: &str, has_reason: bool) -> Section {
    match state {
        "blocked" | "review" => Section::Needs,
        "failed" | "spawning" | "running" | "closing" if has_reason => Section::Needs,
        "queued" => Section::Queue,
        "spawning" | "running" | "closing" => Section::Running,
        _ => Section::Gone,
    }
}

#[derive(Debug, Clone, Default)]
pub struct Model {
    pub needs_you: Vec<Row>,
    pub running: Vec<Row>,
    pub queue: Vec<Row>,
    pub capacity: Capacity,
    pub free_gb: f64,
    /// Unix seconds, for ages.
    pub now: i64,
    pub down: bool,
    /// Shown instead of `fleetd down`, e.g. `restart fleetd`.
    pub notice: Option<String>,
    /// `review.auto`: a run in `review` without a verdict is still being reviewed, so it
    /// is RUNNING until the verdict lands.
    pub auto_review: bool,
    /// Remote hosts from `capacity`.
    pub hosts: Vec<crate::capacity::HostCapacity>,
    /// Configured worker hosts (`hosts.ls`); empty unless this machine is a hub with some.
    pub workers: Vec<HostView>,
    /// Review items filed as FYI: shown as a `FYI <n>` line under the NEEDS YOU header.
    pub fyi: usize,
    /// Whose runs and review items are shown.
    pub scope: Scope,
}

/// Identity of a selected line, stable across resyncs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelKey {
    Fyi,
    Review(i64),
    Run(i64),
    Named(String, String),
}

/// What a selection index points at.
#[derive(Debug, Clone, Copy)]
pub enum Target<'a> {
    Fyi,
    Row(&'a Row),
}

impl Model {
    /// The window of every row that has a tab.
    pub fn window_ids(&self) -> HashSet<String> {
        self.rows()
            .filter(|r| r.placed_on.is_none())
            .filter_map(|r| r.window_id.clone())
            .collect()
    }

    /// Unset the tab of every row whose window is in `closed`. The dash applies it to each
    /// frame's view only, so a later listing that finds the window shows the tab again.
    pub fn unset_tabs(&mut self, closed: &HashSet<String>) {
        for r in self
            .needs_you
            .iter_mut()
            .chain(&mut self.running)
            .chain(&mut self.queue)
        {
            if r.placed_on.is_none() && r.window_id.as_ref().is_some_and(|w| closed.contains(w)) {
                r.window_id = None;
                r.block_id = None;
            }
        }
    }

    /// Replace the review rows with the items of a `review.ls`: pending and changes items
    /// join NEEDS YOU (after the runs, oldest first), FYI items are only counted.
    pub fn set_review(&mut self, items: &[ReviewItemView]) {
        self.needs_you.retain(|r| r.review.is_none());
        let scope = self.scope.clone();
        let own = || items.iter().filter(|i| scope.admits(i.manager.as_deref()));
        self.fyi = own().filter(|i| i.state == "fyi").count();
        for i in own() {
            if matches!(i.state.as_str(), "pending" | "changes") {
                self.needs_you.push(Row::from_review(i));
            }
        }
        sort_needs(&mut self.needs_you);
    }

    /// Replace the worker hosts, and with them the host lines of NEEDS YOU.
    pub fn set_workers(&mut self, workers: Vec<HostView>) {
        self.needs_you.retain(|r| !r.host_line);
        self.needs_you
            .extend(workers.iter().filter_map(Row::from_host));
        sort_needs(&mut self.needs_you);
        self.workers = workers;
    }

    /// 1 when the FYI line takes the first selection slot.
    fn fyi_slots(&self) -> usize {
        usize::from(self.fyi > 0)
    }

    /// The identity of what `sel` points at, to keep the highlight on it across a resync.
    pub fn sel_key(&self, sel: usize) -> Option<SelKey> {
        Some(match self.target(sel)? {
            Target::Fyi => SelKey::Fyi,
            Target::Row(r) => match (&r.review, r.run_id) {
                (Some(rv), _) => SelKey::Review(rv.id),
                (None, id) if id != 0 => SelKey::Run(id),
                _ => SelKey::Named(r.project.clone(), r.ticket.clone()),
            },
        })
    }

    /// The index `key` has now.
    pub fn index_of(&self, key: &SelKey) -> Option<usize> {
        if *key == SelKey::Fyi {
            return (self.fyi > 0).then_some(0);
        }
        let i = self.rows().position(|r| match (key, &r.review) {
            (SelKey::Review(id), Some(rv)) => rv.id == *id,
            (SelKey::Run(id), None) => r.run_id == *id,
            (SelKey::Named(p, t), None) => r.run_id == 0 && r.project == *p && r.ticket == *t,
            _ => false,
        })?;
        Some(i + self.fyi_slots())
    }

    pub fn target(&self, sel: usize) -> Option<Target<'_>> {
        if self.fyi > 0 && sel == 0 {
            return Some(Target::Fyi);
        }
        self.selected(sel).map(Target::Row)
    }

    /// Build from a daemon `ls`. Texts already known for a run survive a resync.
    pub fn from_runs(views: &[RunView], old: &Model) -> Model {
        let mut m = Model {
            capacity: old.capacity.clone(),
            free_gb: old.free_gb,
            now: old.now,
            auto_review: old.auto_review,
            hosts: old.hosts.clone(),
            workers: old.workers.clone(),
            fyi: old.fyi,
            scope: old.scope.clone(),
            ..Model::default()
        };
        m.needs_you.extend(
            old.needs_you
                .iter()
                .filter(|r| r.review.is_some() || r.host_line)
                .cloned(),
        );
        for v in views {
            if !m.scope.admits(v.manager.as_deref()) {
                continue;
            }
            let mut row = Row::from_view(v);
            let section = if row.owner {
                Section::Needs
            } else if review_pending(&row.state, v.review_auto, v.verdict.is_some()) {
                Section::Running
            } else {
                section_of(&row.state, false)
            };
            if let Some(prev) = old.find(row.run_id) {
                if row.text.is_empty() && section == Section::Needs {
                    row.text = prev.text.clone();
                }
                row.signal = row.signal.max(prev.signal);
            }
            m.put(section, row);
        }
        m
    }

    /// `review.auto` of the run's project: the row's own value, else the global default.
    fn auto_for(&self, project: &str, ticket: &str, run_id: Option<i64>) -> bool {
        self.rows()
            .filter(|r| r.review.is_none())
            .find(|r| match run_id {
                Some(id) if id != 0 && r.run_id != 0 => r.run_id == id,
                _ => r.ticket == ticket && r.project == project,
            })
            .map_or(self.auto_review, |r| r.review_auto)
    }

    fn find(&self, run_id: i64) -> Option<&Row> {
        self.needs_you
            .iter()
            .chain(&self.running)
            .chain(&self.queue)
            .find(|r| r.run_id == run_id && run_id != 0)
    }

    pub fn rows(&self) -> impl Iterator<Item = &Row> {
        self.needs_you
            .iter()
            .chain(self.running.iter())
            .chain(self.queue.iter())
    }

    pub fn len(&self) -> usize {
        self.fyi_slots() + self.needs_you.len() + self.running.len() + self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn selected(&self, sel: usize) -> Option<&Row> {
        self.rows().nth(sel.checked_sub(self.fyi_slots())?)
    }

    fn put(&mut self, section: Section, row: Row) {
        match section {
            Section::Needs => {
                self.needs_you.push(row);
                sort_needs(&mut self.needs_you);
            }
            Section::Running => self.running.push(row),
            Section::Queue => self.queue.push(row),
            Section::Gone => {}
        }
    }

    fn take(&mut self, project: &str, ticket: &str, run_id: Option<i64>) -> Option<Row> {
        // By run id when the event has one (a work and a review run can share a
        // ticket); by project and ticket for events without a run id, and for rows an
        // earlier id-less event created (id 0), which then adopt the id.
        let probes: [&dyn Fn(&Row) -> bool; 2] = [
            &|r| {
                r.review.is_none()
                    && !r.host_line
                    && match run_id {
                        Some(id) => r.run_id == id,
                        None => r.ticket == ticket && r.project == project,
                    }
            },
            &|r| {
                r.review.is_none()
                    && run_id.is_some()
                    && r.run_id == 0
                    && r.ticket == ticket
                    && r.project == project
            },
        ];
        for probe in probes {
            for list in [&mut self.needs_you, &mut self.running, &mut self.queue] {
                if let Some(i) = list.iter().position(probe) {
                    return Some(list.remove(i));
                }
            }
        }
        None
    }

    /// A resync result plus the events that landed while its `ls` was in flight, so a
    /// stale snapshot never undoes them.
    pub fn merge_resync(mut fresh: Model, pending: &[EventRow]) -> Model {
        for ev in pending {
            fresh.apply(ev);
        }
        fresh
    }

    /// Apply one daemon event: moves the run to the section its new state belongs to.
    /// Returns true for kinds that change the layout (the caller resyncs), false for noise.
    pub fn apply(&mut self, ev: &EventRow) -> bool {
        // The queue changed (filed, resolved, synced): refetch the review rows.
        if matches!(ev.kind.as_str(), "review_added" | "review_changed") {
            return true;
        }
        // Another manager owns the run now, and no state change follows: refetch for the one
        // that gave it away, the one that got it and the column.
        if ev.kind == "HANDOVER" {
            return true;
        }
        let Some(ticket) = ev.ticket.as_deref() else {
            return false;
        };
        // A host's notice has no run and no row of its own: the resync reads the host list.
        if ev.kind == "NEEDS_OWNER"
            && ev.run_id.is_none()
            && detail(ev.payload.as_ref()).is_some_and(|d| {
                [
                    STRANDED_REASON,
                    SKEWED_REASON,
                    UNLISTED_REASON,
                    OWN_RUNS_REASON,
                ]
                .iter()
                .any(|r| d.split(": ").next() == Some(r))
            })
        {
            return true;
        }
        // another manager's event: a row shown here may have just left this view
        if !self.scope.admits(ev.manager.as_deref()) {
            return ev.run_id.is_some_and(|id| self.find(id).is_some());
        }
        let project = ev.project.clone().unwrap_or_default();
        let (state, section) = match ev.kind.as_str() {
            "BLOCKED" => ("blocked".to_string(), Section::Needs),
            "REVIEW_DONE" => ("review".to_string(), Section::Needs),
            "NEEDS_OWNER" => (String::new(), Section::Needs),
            "CHANGES" => ("running".to_string(), Section::Running),
            "state_changed" => {
                let to = ev
                    .payload
                    .as_ref()
                    .and_then(|p| p.get("to").or_else(|| p.get("state")))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                // Judgment events carry the text; a bare failed transition is not NEEDS YOU.
                let section =
                    if review_pending(to, self.auto_for(&project, ticket, ev.run_id), false) {
                        Section::Running
                    } else {
                        section_of(to, false)
                    };
                (to.to_string(), section)
            }
            _ => {
                // Any other event is still a signal for its row.
                let checks = match ev.kind.as_str() {
                    "CI_RED" => Some("red"),
                    "CI_GREEN" => Some("green"),
                    "MERGED" => Some("merged"),
                    "PR_CHANGES" => Some("changes"),
                    _ => None,
                };
                // PR_APPROVED carries `approvals n/m ...`: show it as the CHECKS text
                let approvals = (ev.kind == "PR_APPROVED")
                    .then(|| {
                        ev.payload
                            .as_ref()
                            .and_then(|p| p.get("detail"))
                            .and_then(Value::as_str)
                            .and_then(|d| d.split_whitespace().nth(1))
                            .map(|n| format!("approvals {n}"))
                    })
                    .flatten();
                for list in [&mut self.needs_you, &mut self.running, &mut self.queue] {
                    for r in list.iter_mut() {
                        if r.review.is_none() && r.ticket == ticket && r.project == project {
                            r.signal = ev.ts;
                            if let Some(c) = checks {
                                r.checks = c.into();
                            }
                            if let Some(a) = &approvals {
                                r.checks = a.clone();
                            }
                        }
                    }
                }
                return false;
            }
        };
        let auto = self.auto_for(&project, ticket, ev.run_id);
        let old = self.take(&project, ticket, ev.run_id);
        let mut section = section;
        // The owner flag ends when the run leaves the `failed` or `blocked` it was raised in.
        // One raised on a running run is not tied to a state: a pass through `blocked` (a
        // question, then the answer) must not drop it.
        let mut old = old;
        if let Some(o) = old.as_mut()
            && o.owner
            && ev.kind != "NEEDS_OWNER"
            && matches!(o.owner_state.as_str(), "failed" | "blocked")
            && !state.is_empty()
            && state != o.owner_state
            && state != o.state
        {
            o.owner = false;
        }
        if old.as_ref().is_some_and(|o| o.owner)
            && section != Section::Gone
            && section != Section::Needs
        {
            // The store clears NEEDS_OWNER; until a resync says so the row stays.
            section = Section::Needs;
        }
        if section == Section::Gone {
            return true;
        }
        let mut row = old.unwrap_or_else(|| {
            let mut r = Row::new(&project, ticket);
            r.review_auto = auto;
            r
        });
        let state = if ev.kind == "NEEDS_OWNER" {
            row.owner = true;
            let s = if row.state.is_empty() {
                "failed".to_string()
            } else {
                row.state.clone()
            };
            row.owner_state = s.clone();
            s
        } else {
            state
        };
        if let Some(id) = ev.run_id {
            row.run_id = id;
            row.manager = ev.manager.clone();
        }
        if row.project.is_empty() {
            row.project = project;
        }
        row.state = state;
        row.since = ev.ts;
        row.signal = ev.ts;
        match detail(ev.payload.as_ref()) {
            Some(d) => row.text = d,
            None if section != Section::Needs => row.text.clear(),
            None => {}
        }
        self.put(section, row);
        true
    }
}

/// The human text of an event payload (`detail`, `text`, `question`, `reason` or a bare string).
fn detail(p: Option<&Value>) -> Option<String> {
    let p = p?;
    if let Some(s) = p.as_str() {
        return Some(s.to_string());
    }
    ["detail", "text", "question", "reason", "note"]
        .iter()
        .find_map(|k| p.get(k).and_then(Value::as_str))
        .map(str::to_string)
}

fn age(now: i64, since: i64) -> String {
    let d = (now - since).max(0);
    match d {
        0..=59 => format!("{d}s"),
        60..=3599 => format!("{}m", d / 60),
        3600..=86399 => format!("{}h", d / 3600),
        _ => format!("{}d", d / 86400),
    }
}

fn header(title: &str) -> Line<'static> {
    Line::from(Span::styled(
        title.to_string(),
        Style::default().add_modifier(Modifier::BOLD),
    ))
}

fn row_line(text: String, selected: bool) -> Line<'static> {
    let style = if selected {
        Style::default().add_modifier(Modifier::REVERSED)
    } else {
        Style::default()
    };
    Line::from(Span::styled(
        format!("{} {text}", if selected { ">" } else { " " }),
        style,
    ))
}

/// State column text: the state, with `STALL` after it for a stalled run and `PARKED` for a
/// parked one.
fn state_col(r: &Row) -> String {
    if r.stalled {
        format!("{} STALL", r.state)
    } else if r.parked {
        format!("{} PARKED", r.state)
    } else {
        r.state.clone()
    }
}

/// Worker column text: the worker, with its non-local exec tag.
fn worker_col(r: &Row, workers: &[HostView]) -> String {
    let worker = if r.exec.is_empty() {
        r.worker.clone()
    } else {
        format!("{} {}", r.worker, r.exec)
    };
    format!("{worker}{}", host_mark(r, workers))
}

/// ` @vm` for a placed run, with the host's state when it is not up. The state is the one of
/// the hosts list, so a row and the `H` view cannot disagree; a host not listed there keeps
/// what the run list said.
fn host_mark(r: &Row, workers: &[HostView]) -> String {
    let Some(host) = &r.placed_on else {
        return String::new();
    };
    let state = match workers.iter().find(|w| w.name == *host) {
        Some(w) => Some(w.state.as_str()).filter(|s| *s != "up"),
        None => r.host_state.as_deref(),
    };
    match state {
        Some(s) => format!(" @{host} {s}"),
        None => format!(" @{host}"),
    }
}

/// Marks a row `enter` cannot jump to.
fn tab_mark(r: &Row) -> &'static str {
    if r.window_id.is_none() && r.placed_on.is_none() {
        "[no tab] "
    } else {
        ""
    }
}

/// Pure draw of the three sections. `sel` indexes needs_you, running, queue in order.
pub fn render(frame: &mut Frame, model: &Model, sel: usize) {
    let mut lines: Vec<Line> = Vec::new();
    // the line the selection is on, to scroll it into view
    let mut sel_line = 0;
    let notice = model
        .notice
        .as_deref()
        .or_else(|| model.down.then_some("fleetd down (retrying every 2s)"));
    let mut idx = 0usize;
    // the manager column of the projects that have a named one among their rows
    let named: HashSet<&str> = model
        .rows()
        .filter(|r| r.manager.is_some())
        .map(|r| r.project.as_str())
        .collect();
    let who = |r: &Row| match named.contains(r.project.as_str()) {
        true => format!(" {}", r.manager.as_deref().unwrap_or("-")),
        false => String::new(),
    };
    lines.push(header(&format!("NEEDS YOU ({})", model.needs_you.len())));
    if model.fyi > 0 {
        if idx == sel {
            sel_line = lines.len();
        }
        lines.push(row_line(format!("FYI {}", model.fyi), idx == sel));
        idx += 1;
    }
    for r in &model.needs_you {
        if idx == sel {
            sel_line = lines.len();
        }
        if let Some(rv) = &r.review {
            let ticket = format!("{}{}", r.ticket, who(r));
            let mut text = format!("#{} {ticket} {} {}", rv.id, rv.kind, r.text);
            if rv.state == "changes" {
                text.push_str(" (changes)");
            }
            lines.push(row_line(
                format!("{text}  {}", age(model.now, r.since)),
                idx == sel,
            ));
            idx += 1;
            continue;
        }
        if r.host_line {
            let since = match r.since {
                0 => String::new(),
                since => format!("  {}", age(model.now, since)),
            };
            lines.push(row_line(format!("{}{since}", r.text), idx == sel));
            idx += 1;
            continue;
        }
        lines.push(row_line(
            format!(
                "{}{} {}{} {} {} {} {} {}  {}",
                tab_mark(r),
                r.project,
                r.ticket,
                who(r),
                worker_col(r, &model.workers),
                state_col(r),
                age(model.now, r.since),
                r.checks,
                r.tokens,
                r.text
            ),
            idx == sel,
        ));
        idx += 1;
    }
    let c = &model.capacity;
    let remote = match c.remote_live {
        0 => String::new(),
        n => format!("  remote {n}"),
    };
    lines.push(header(&format!(
        "RUNNING ({})   local {}/{}  light {}/{}{remote}  mem {:.1} GB free",
        model.running.len(),
        c.live,
        c.live + c.slots,
        c.light_live,
        c.light_live + c.light_slots,
        model.free_gb
    )));
    for h in &model.hosts {
        lines.push(Line::from(Span::styled(
            format!("  {}", crate::capacity::render_host(h)),
            Style::default().fg(Color::DarkGray),
        )));
    }
    if let Some(w) = &c.battery_warn {
        lines.push(Line::from(Span::styled(
            format!("  {w}"),
            Style::default().fg(Color::Yellow),
        )));
    }
    for r in &model.running {
        if idx == sel {
            sel_line = lines.len();
        }
        lines.push(row_line(
            format!(
                "{}{} {}{} {} {} {} {} {}",
                tab_mark(r),
                r.project,
                r.ticket,
                who(r),
                worker_col(r, &model.workers),
                state_col(r),
                age(model.now, r.signal),
                r.checks,
                r.tokens
            ),
            idx == sel,
        ));
        idx += 1;
    }
    lines.push(header(&format!("QUEUE ({})", model.queue.len())));
    for r in &model.queue {
        if idx == sel {
            sel_line = lines.len();
        }
        lines.push(row_line(
            format!(
                "{}{} {}{}{} {}",
                tab_mark(r),
                r.project,
                r.ticket,
                who(r),
                host_mark(r, &model.workers),
                r.text
            ),
            idx == sel,
        ));
        idx += 1;
    }
    let mut hints: Vec<String> = if model.selected(sel).is_some_and(|r| r.review.is_some()) {
        vec!["o open  d done  S seen  c changes".into()]
    } else {
        vec![
            "up/down select  enter jump  p peek  s say  r relaunch  x close  q quit".into(),
            "/ filter  : palette  tab outcomes  d done  c changes  o open  S seen".into(),
        ]
    };
    if !model.workers.is_empty()
        && let Some(last) = hints.last_mut()
    {
        last.push_str("  H hosts");
    }
    let help: Vec<Line> = hints
        .into_iter()
        .map(|h| Line::from(Span::styled(h, Style::default().fg(Color::DarkGray))))
        .collect();
    // the notice and the key help stay put; the last line is free for the footer overlays
    let [top, list, bottom, _footer] = Layout::vertical([
        Constraint::Length(u16::from(notice.is_some())),
        Constraint::Min(0),
        Constraint::Length(help.len() as u16),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    if let Some(n) = notice {
        let line = Span::styled(n, Style::default().fg(Color::Red));
        frame.render_widget(Paragraph::new(Line::from(line)), top);
    }
    let scroll = (sel_line + 1).saturating_sub(list.height.into());
    frame.render_widget(
        Paragraph::new(lines).scroll((u16::try_from(scroll).unwrap_or(u16::MAX), 0)),
        list,
    );
    frame.render_widget(Paragraph::new(help), bottom);
}

/// Peek popup over the dashboard.
pub fn render_popup(frame: &mut Frame, title: &str, text: &str) {
    let area = frame.area();
    let [v] = Layout::vertical([Constraint::Percentage(80)])
        .flex(Flex::Center)
        .areas(area);
    let [popup]: [Rect; 1] = Layout::horizontal([Constraint::Percentage(90)])
        .flex(Flex::Center)
        .areas(v);
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(text.to_string())
            .wrap(Wrap { trim: false })
            .alignment(Alignment::Left)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title.to_string()),
            ),
        popup,
    );
}

/// Session id that owns `window_id`, found through the terminal.
async fn session_of(term: &dyn Terminal, row: &Row, window_id: &str) -> crate::rex::Result<String> {
    if let Some(s) = &row.session {
        return Ok(s.clone());
    }
    term.list_blocks(None)
        .await?
        .into_iter()
        .find(|b| b.window_id.as_deref() == Some(window_id))
        .map(|b| b.session)
        .ok_or_else(|| RexError::NotFound {
            method: "session.list_blocks".into(),
            msg: window_id.into(),
        })
}

/// Focus the tab of the selected row; `None` when it has none.
async fn focus(model: &Model, sel: usize, term: &dyn Terminal) -> Option<crate::rex::Result<()>> {
    let row = model.selected(sel)?;
    if row.placed_on.is_some() {
        return None;
    }
    let window = row.window_id.as_deref()?;
    Some(match session_of(term, row, window).await {
        Ok(session) => term.focus(&session, window).await,
        Err(e) => Err(e),
    })
}

/// `enter`: jump to the selected run's tab.
pub async fn focus_selected(model: &Model, sel: usize, term: &dyn Terminal) -> bool {
    matches!(focus(model, sel, term).await, Some(Ok(())))
}

/// The footer line of a jump that failed.
fn jump_error(res: Option<crate::rex::Result<()>>) -> Option<&'static str> {
    match res {
        Some(Err(RexError::NotFound { .. })) => Some("tab is gone"),
        Some(Err(_)) => Some("rex unreachable"),
        _ => None,
    }
}

/// Which of the `shown` windows Rex no longer has; `None` when it does not answer, which says
/// nothing about any tab. A window opened after `shown` was taken is never in the result.
pub async fn closed_windows(
    mut shown: HashSet<String>,
    term: &dyn Terminal,
) -> Option<HashSet<String>> {
    let blocks = tokio::time::timeout(LIST_BLOCKS_TIMEOUT, term.list_blocks(None))
        .await
        .ok()?
        .ok()?;
    for w in blocks.iter().filter_map(|b| b.window_id.as_ref()) {
        shown.remove(w);
    }
    Some(shown)
}

/// `p`: the last screen lines of the selected run's block; fleetd fetches those of a placed
/// run from its host.
pub async fn peek_selected(
    paths: &Paths,
    model: &Model,
    sel: usize,
    term: &dyn Terminal,
) -> Option<String> {
    let row = model.selected(sel)?;
    if row.placed_on.is_some() {
        let (paths, run) = (paths.clone(), actions::row_ref(row));
        let reply = tokio::task::spawn_blocking(move || {
            actions::placed_call::<_, Value>(&paths, "peek", &PeekParams { run, lines: 40 })
        })
        .await
        .ok()?;
        return Some(match reply {
            Ok(v) => v["text"].as_str().unwrap_or_default().to_string(),
            Err(e) => format!("peek: {e}"),
        });
    }
    if row.parked {
        return Some(crate::park::PEEK.into());
    }
    let (window, block) = (row.window_id.clone()?, row.block_id.clone()?);
    let session = session_of(term, row, &window).await.ok()?;
    let screen = term.capture(&session, &block, u32::MAX).await.ok()?;
    Some(crate::ops::tail_redacted(&screen, 40))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    None,
    Quit,
    Up,
    Down,
    Focus,
    Peek,
    ClosePopup,
}

/// Key map. Read-only: no write keys in M1.
pub fn action_for(code: KeyCode, popup_open: bool) -> Action {
    match code {
        KeyCode::Char('q') | CTRL_C => Action::Quit,
        KeyCode::Esc if popup_open => Action::ClosePopup,
        KeyCode::Esc => Action::Quit,
        _ if popup_open => Action::ClosePopup,
        KeyCode::Up | KeyCode::Char('k') => Action::Up,
        KeyCode::Down | KeyCode::Char('j') => Action::Down,
        KeyCode::Enter => Action::Focus,
        KeyCode::Char('p') => Action::Peek,
        _ => Action::None,
    }
}

/// One `review.set` call a key asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewCall {
    pub op: &'static str,
    /// `#<id>`, or `None` for `seen_all`.
    pub reference: Option<String>,
    pub note: Option<String>,
}

/// Run a `review.set` over the daemon socket (blocking: call it off the event loop).
pub fn run_review_call(paths: &Paths, call: &ReviewCall) -> Result<(), String> {
    let mut c = Client::connect(paths).map_err(|e| e.to_string())?;
    c.call::<_, Value>(
        "review.set",
        &ReviewSetParams {
            reference: call.reference.clone(),
            op: call.op.into(),
            note: call.note.clone(),
        },
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Open `url` with `$FLEET_OPEN_BIN` (default `open`).
pub fn open_url(url: &str) -> bool {
    let bin = std::env::var_os("FLEET_OPEN_BIN").unwrap_or_else(|| "open".into());
    std::process::Command::new(bin)
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// The one-line note prompt of the `c` key.
#[derive(Debug, Clone, PartialEq)]
pub struct Prompt {
    pub reference: String,
    pub text: String,
}

#[derive(Debug, Clone, Default)]
pub struct ReviewInput {
    pub prompt: Option<Prompt>,
}

/// Result of offering a key to the review handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Handled {
    /// Not a review key here: fall through to the run keys.
    No,
    /// Consumed, nothing to send.
    Yes,
    /// Consumed; the caller runs this call off the event loop, then resyncs.
    Set(ReviewCall),
}

/// Review keys: `d` done, `c` changes (note prompt), `o` open, `S` seen (seen all on the
/// FYI line). Only on a review row (or the FYI line); everything else falls through.
/// While the prompt is open every key goes to it.
pub fn handle_review_key(
    model: &Model,
    sel: usize,
    code: KeyCode,
    input: &mut ReviewInput,
    open: &dyn Fn(&str) -> bool,
) -> Handled {
    if let Some(p) = input.prompt.as_mut() {
        match code {
            KeyCode::Esc => input.prompt = None,
            KeyCode::Enter => {
                let note = p.text.trim().to_string();
                // the daemon rejects an empty note: keep the prompt open
                if !note.is_empty() {
                    let reference = Some(p.reference.clone());
                    input.prompt = None;
                    return Handled::Set(ReviewCall {
                        op: "changes",
                        reference,
                        note: Some(note),
                    });
                }
            }
            KeyCode::Backspace => {
                p.text.pop();
            }
            KeyCode::Char(c) if !c.is_control() => p.text.push(c),
            _ => {}
        }
        return Handled::Yes;
    }
    let call = |op, reference: Option<String>| {
        Handled::Set(ReviewCall {
            op,
            reference,
            note: None,
        })
    };
    match model.target(sel) {
        Some(Target::Fyi) if code == KeyCode::Char('S') => call("seen_all", None),
        Some(Target::Row(Row {
            review: Some(rv), ..
        })) => {
            let reference = format!("#{}", rv.id);
            match code {
                KeyCode::Char('d') => call("done", Some(reference)),
                KeyCode::Char('S') => call("seen", Some(reference)),
                KeyCode::Char('c') => {
                    input.prompt = Some(Prompt {
                        reference,
                        text: String::new(),
                    });
                    Handled::Yes
                }
                KeyCode::Char('o') => {
                    open(&rv.url);
                    Handled::Yes
                }
                _ => Handled::No,
            }
        }
        _ => Handled::No,
    }
}

/// Bottom-line prompt of the `c` key.
pub fn render_prompt(frame: &mut Frame, p: &Prompt) {
    let area = frame.area();
    let line = Rect::new(area.x, area.bottom().saturating_sub(1), area.width, 1);
    frame.render_widget(Clear, line);
    frame.render_widget(
        Paragraph::new(format!(
            "changes {}: {}_  (enter send, esc cancel; a note is required)",
            p.reference, p.text
        )),
        line,
    );
}

#[derive(Deserialize)]
struct CapacityReply {
    #[serde(flatten)]
    cap: Capacity,
    #[serde(default)]
    free_gb: f64,
    #[serde(default)]
    hosts: Vec<crate::capacity::HostCapacity>,
}

enum Msg {
    Key(KeyCode),
    Line(String),
    Disconnected,
    /// fleetd refused our protocol (1005).
    Restart,
    /// A background resync finished.
    Synced(Sync, Box<Model>),
    /// A background window listing finished: see [`closed_windows`].
    Closed(Option<HashSet<String>>),
    /// A `review.set` from a key finished.
    ReviewSet(Result<(), String>),
    /// A run call (say, relaunch, close) finished: its label and result.
    RunCall(&'static str, Result<Option<String>, String>),
    /// A `hosts.ls` for the worker hosts finished.
    Workers(Option<Vec<HostView>>),
    /// The outcomes list for the `tab` view.
    Outcomes(Result<Vec<crate::protocol::OutcomeView>, String>),
    /// A jump finished: its request id and the footer line, if there is one.
    Jumped(u64, Option<String>),
    /// A peek finished: its request id and the popup's title and text.
    Peeked(u64, Option<(String, String)>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RexAction {
    Jump,
    Peek,
}

/// The one jump or peek in flight. Dropping it cancels the call.
struct Pending {
    id: u64,
    action: RexAction,
    /// The row it was asked for, and its ticket.
    key: SelKey,
    ticket: String,
    /// The worker host asked, for a placed run.
    host: Option<String>,
    task: JoinHandle<()>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Ask Rex in the background to jump to, or peek at, the selected row. The newest request
/// replaces the one in flight; the same request again is ignored.
fn start_rex(
    (paths, term): (&Paths, &Arc<dyn Terminal>),
    action: RexAction,
    view: &Model,
    sel: usize,
    tx: &mpsc::UnboundedSender<Msg>,
    pending: &mut Option<Pending>,
    last_id: &mut u64,
) {
    let (Some(row), Some(key)) = (view.selected(sel), view.sel_key(sel)) else {
        return;
    };
    let placed = row.placed_on.is_some().then(|| actions::row_ref(row));
    let tab = placed.is_some()
        || row.window_id.is_some() && (action == RexAction::Jump || row.block_id.is_some());
    if !tab
        || pending
            .as_ref()
            .is_some_and(|p| p.action == action && p.key == key)
    {
        return;
    }
    let (ticket, host) = (row.ticket.clone(), row.placed_on.clone());
    *last_id += 1;
    let id = *last_id;
    let (view, term, tx, paths) = (view.clone(), term.clone(), tx.clone(), paths.clone());
    let task = tokio::spawn(async move {
        let _ = tx.send(match action {
            RexAction::Jump => Msg::Jumped(
                id,
                match placed {
                    Some(run) => {
                        tokio::task::spawn_blocking(move || actions::placed_jump(&paths, run))
                            .await
                            .unwrap_or_default()
                    }
                    None => jump_error(focus(&view, sel, term.as_ref()).await).map(Into::into),
                },
            ),
            RexAction::Peek => {
                let text = peek_selected(&paths, &view, sel, term.as_ref()).await;
                let title = view.selected(sel).map(|r| r.ticket.clone());
                Msg::Peeked(id, title.zip(text))
            }
        });
    });
    *pending = Some(Pending {
        id,
        action,
        key,
        ticket,
        host,
        task,
    });
}

#[derive(PartialEq)]
enum Sync {
    Ok,
    Down,
    Restart,
}

fn resync(paths: &Paths, model: &mut Model) -> Sync {
    let mut client = match Client::connect(paths) {
        Ok(c) => c,
        Err(crate::rpc::client::ConnectError::VersionMismatch { .. }) => return Sync::Restart,
        Err(_) => return Sync::Down,
    };
    let Ok(views) = client.call::<_, Vec<RunView>>(
        "ls",
        &ListParams {
            project: None,
            all: false,
        },
    ) else {
        return Sync::Down;
    };
    let cap = client.call::<_, CapacityReply>("capacity", &json!({})).ok();
    let review = client
        .call::<_, ReviewLsReply>("review.ls", &ReviewLsParams::default())
        .ok();
    let workers = client.call::<_, Vec<HostView>>("hosts.ls", &json!({})).ok();
    let mut fresh = Model::from_runs(&views, model);
    if let Some(w) = workers {
        fresh.set_workers(w);
    }
    if let Some(r) = review {
        fresh.set_review(&r.items);
    }
    fresh.now = jiff::Timestamp::now().as_second();
    if let Some(c) = cap {
        fresh.capacity = c.cap;
        fresh.free_gb = c.free_gb;
        fresh.hosts = c.hosts;
    }
    *model = fresh;
    Sync::Ok
}

/// Live-only subscription (`consumer: None`): lines are forwarded until the socket closes.
/// The `hello` and `subscribe` replies are checked; a 1005 becomes `Msg::Restart`.
fn spawn_subscription(paths: &Paths, tx: mpsc::UnboundedSender<Msg>) {
    let path = paths.socket_path.clone();
    std::thread::spawn(move || {
        let fail = |m: Msg| {
            let _ = tx.send(m);
        };
        let Ok(stream) = UnixStream::connect(path) else {
            return fail(Msg::Disconnected);
        };
        let Ok(mut w) = stream.try_clone() else {
            return fail(Msg::Disconnected);
        };
        let hello = json!({"jsonrpc":"2.0","id":1,"method":"hello",
            "params":{"client_version":env!("CARGO_PKG_VERSION"),"protocol":[PROTOCOL_VERSION.0, PROTOCOL_VERSION.1]}});
        let sub = json!({"jsonrpc":"2.0","id":2,"method":"subscribe",
            "params":{"consumer":null,"project":null,"judgment_only":false}});
        if writeln!(w, "{hello}")
            .and_then(|_| writeln!(w, "{sub}"))
            .is_err()
        {
            return fail(Msg::Disconnected);
        }
        for line in BufReader::new(stream).lines() {
            let Ok(line) = line else { break };
            if let Some(code) = reply_error(&line) {
                return fail(if code == 1005 {
                    Msg::Restart
                } else {
                    Msg::Disconnected
                });
            }
            if tx.send(Msg::Line(line)).is_err() {
                return;
            }
        }
        fail(Msg::Disconnected);
    });
}

/// Error code of a JSON-RPC error reply, if the line is one.
fn reply_error(line: &str) -> Option<i64> {
    let v: Value = serde_json::from_str(line).ok()?;
    v.get("error")?.get("code")?.as_i64()
}

/// Apply one pushed line. True when the layout changed and a (debounced) resync is due.
pub fn handle_line(
    line: &str,
    model: &mut Model,
    alerts: &mut Alerts<impl Write>,
    pending: Option<&mut Vec<EventRow>>,
) -> bool {
    let Ok(v) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    let params = v.get("params").cloned().unwrap_or(Value::Null);
    match v.get("method").and_then(Value::as_str) {
        Some("event") => {
            if let Ok(ev) = serde_json::from_value::<EventRow>(params) {
                let changed = model.apply(&ev);
                let _ = alerts.sync(model);
                if let Some(p) = pending {
                    p.push(ev);
                }
                return changed;
            }
        }
        Some("notify") => {
            let _ = alerts.on_notify(model, &params);
        }
        _ => {}
    }
    false
}

/// Run the RPC calls off the event loop so keys stay responsive.
fn start_resync(paths: &Paths, model: &Model, tx: &mpsc::UnboundedSender<Msg>) {
    let (paths, mut snapshot, tx) = (paths.clone(), model.clone(), tx.clone());
    tokio::task::spawn_blocking(move || {
        let status = resync(&paths, &mut snapshot);
        let _ = tx.send(Msg::Synced(status, Box::new(snapshot)));
    });
}

/// Ask Rex in the background which of the `shown` windows are gone.
fn start_listing(
    term: &Arc<dyn Terminal>,
    shown: HashSet<String>,
    tx: &mpsc::UnboundedSender<Msg>,
) {
    let (term, tx) = (term.clone(), tx.clone());
    tokio::spawn(async move {
        let _ = tx.send(Msg::Closed(closed_windows(shown, term.as_ref()).await));
    });
}

/// Ask fleetd for the worker hosts in the background: their beats raise no event.
fn start_workers(paths: &Paths, tx: &mpsc::UnboundedSender<Msg>) {
    let (paths, tx) = (paths.clone(), tx.clone());
    tokio::task::spawn_blocking(move || {
        let found = actions::placed_call(&paths, "hosts.ls", &json!({})).ok();
        let _ = tx.send(Msg::Workers(found));
    });
}

const DEBOUNCE: Duration = Duration::from_millis(250);
const LIST_BLOCKS_TIMEOUT: Duration = Duration::from_secs(2);

/// Run the dashboard until `q`. Alerts go to stdout (the dash's own terminal).
pub fn run(paths: &Paths, term: Arc<dyn Terminal>, scope: Scope) -> anyhow::Result<()> {
    // ratatui panics on a closed stdout: meet it first, with a sequence that changes nothing
    let mut out = crate::stdout_pipe::Stdout;
    out.write_all(b"\x1b[0m").and_then(|()| out.flush())?;
    block_on_then_leave(async {
        let (keys, key_rx) = mpsc::unbounded_channel::<KeyCode>();
        std::thread::spawn(move || {
            while let Ok(ev) = event::read() {
                if let Event::Key(k) = ev
                    && k.kind == KeyEventKind::Press
                    && keys.send(key_code(&k)).is_err()
                {
                    return;
                }
            }
        });

        let mut screen = ratatui::init();
        let out = std::io::stdout();
        let result = run_scoped(paths, term, &mut screen, out, key_rx, scope).await;
        ratatui::restore();
        result
    })
}

/// Longest wait on the way out for calls that change something: one that is not sent yet
/// would be lost.
const WRITE_GRACE: Duration = Duration::from_secs(2);

/// Run the dashboard's future `dash` to its end, then return without waiting for what it
/// left behind: dropping the runtime would wait for a call to a hung host, on its blocking
/// thread, until that call timed out.
pub fn block_on_then_leave<T>(dash: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = rt.block_on(dash);
    rt.shutdown_background();
    result
}

/// The event loop of [`run`]: draws on `terminal`, writes alerts to `alerts_out` and takes
/// its keys from `keys`. Returns on `q`, once the calls that change something have ended or
/// [`WRITE_GRACE`] is over.
pub async fn run_loop<B>(
    paths: &Paths,
    term: Arc<dyn Terminal>,
    terminal: &mut ratatui::Terminal<B>,
    alerts_out: impl Write,
    keys: mpsc::UnboundedReceiver<KeyCode>,
) -> anyhow::Result<()>
where
    B: ratatui::backend::Backend,
    B::Error: std::error::Error + Send + std::marker::Sync + 'static,
{
    run_scoped(paths, term, terminal, alerts_out, keys, Scope::All).await
}

/// [`run_loop`] showing only the rows of `scope`.
async fn run_scoped<B>(
    paths: &Paths,
    term: Arc<dyn Terminal>,
    terminal: &mut ratatui::Terminal<B>,
    alerts_out: impl Write,
    keys: mpsc::UnboundedReceiver<KeyCode>,
    scope: Scope,
) -> anyhow::Result<()>
where
    B: ratatui::backend::Backend,
    B::Error: std::error::Error + Send + std::marker::Sync + 'static,
{
    let mut writes = Vec::new();
    let events = handle_events(paths, term, terminal, alerts_out, keys, scope, &mut writes);
    let result = events.await;
    let sent = async {
        for write in writes {
            let _ = write.await;
        }
    };
    let _ = tokio::time::timeout(WRITE_GRACE, sent).await;
    result
}

/// Run `call`, which changes something, on a blocking thread and keep it in `writes`.
fn start_write(writes: &mut Vec<JoinHandle<()>>, call: impl FnOnce() + Send + 'static) {
    writes.retain(|w| !w.is_finished());
    writes.push(tokio::task::spawn_blocking(call));
}

async fn handle_events<B>(
    paths: &Paths,
    term: Arc<dyn Terminal>,
    terminal: &mut ratatui::Terminal<B>,
    alerts_out: impl Write,
    mut keys: mpsc::UnboundedReceiver<KeyCode>,
    scope: Scope,
    writes: &mut Vec<JoinHandle<()>>,
) -> anyhow::Result<()>
where
    B: ratatui::backend::Backend,
    B::Error: std::error::Error + Send + std::marker::Sync + 'static,
{
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    let key_tx = tx.clone();
    tokio::spawn(async move {
        while let Some(code) = keys.recv().await {
            if key_tx.send(Msg::Key(code)).is_err() {
                return;
            }
        }
    });
    let mut alerts = Alerts::new(alerts_out);
    let mut model = Model {
        auto_review: crate::config::load(paths, None, &toml::Table::new())
            .map(|(c, _)| c.review.auto)
            .unwrap_or(true),
        scope,
        ..Model::default()
    };
    let mut sel = 0usize;
    let mut popup: Option<(String, String)> = None;
    let mut review_input = ReviewInput::default();
    let mut ui = Ui::default();
    let mut outcomes: Vec<crate::protocol::OutcomeView> = Vec::new();
    let mut outcomes_err: Option<String> = None;
    let mut connected = false;
    let mut resync_due: Option<tokio::time::Instant> = None;
    let mut inflight = false;
    let mut pending: Vec<EventRow> = Vec::new();
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    // Windows of the last sync, the ones of them Rex no longer has, and the one listing
    // that may be in flight (`relist`: a sync arrived meanwhile). One at a time keeps
    // the results in order.
    let mut shown = HashSet::new();
    let mut closed = HashSet::new();
    let (mut listing, mut relist) = (false, false);
    let mut asked: Option<Pending> = None;
    let mut asking_workers = false;
    let mut last_id = 0u64;

    loop {
        model.now = jiff::Timestamp::now().as_second();
        model.down = !connected;
        let mut view = model.filtered(&ui.filter);
        view.unset_tabs(&closed);
        sel = sel.min(view.len().saturating_sub(1));
        // A peek is dropped once another row is picked or something else takes the screen its
        // popup would cover. A jump always completes.
        if asked.as_ref().is_some_and(|p| {
            p.action == RexAction::Peek
                && (view.sel_key(sel).as_ref() != Some(&p.key)
                    || ui.modal()
                    || review_input.prompt.is_some()
                    || ui.outcomes
                    || ui.hosts.is_some())
        }) {
            asked = None;
        }
        ui.waiting = asked.as_ref().map(|p| match p.action {
            RexAction::Jump => "jump",
            RexAction::Peek => "peek",
        });
        ui.waiting_on = asked.as_ref().and_then(|p| p.host.clone());
        terminal.draw(|f| {
            if let Some(h) = &ui.hosts {
                render_hosts(f, &view, h);
            } else if ui.outcomes {
                render_outcomes(f, &outcomes, outcomes_err.as_deref());
            } else {
                render(f, &view, sel);
            }
            if let Some((t, body)) = &popup {
                render_popup(f, t, body);
            }
            render_ui(f, &view, sel, &ui);
            if let Some(p) = &review_input.prompt {
                render_prompt(f, p);
            }
        })?;
        let due = resync_due;
        tokio::select! {
            _ = tick.tick() => {
                if !connected && !inflight {
                    inflight = true;
                    pending.clear();
                    start_resync(paths, &model, &tx);
                }
                if connected && !model.workers.is_empty() && !asking_workers {
                    asking_workers = true;
                    start_workers(paths, &tx);
                }
            }
            _ = async { tokio::time::sleep_until(due.unwrap()).await }, if due.is_some() => {
                resync_due = None;
                if !inflight {
                    inflight = true;
                    pending.clear();
                    start_resync(paths, &model, &tx);
                } else {
                    resync_due = Some(tokio::time::Instant::now() + DEBOUNCE);
                }
            }
            Some(msg) = rx.recv() => match msg {
                Msg::ReviewSet(Ok(())) => resync_due = Some(tokio::time::Instant::now()),
                Msg::ReviewSet(Err(e)) => model.notice = Some(format!("review: {e}")),
                Msg::RunCall(label, res) => {
                    ui.flash = call_footer(label, &res);
                    if res.is_ok() {
                        resync_due = Some(tokio::time::Instant::now());
                    }
                }
                Msg::Workers(found) => {
                    asking_workers = false;
                    if let Some(found) = found {
                        // a host that changed state changes the run list too, and a
                        // claimed strand alert is a new line to announce
                        let states = |w: &[HostView]| {
                            w.iter()
                                .map(|h| (h.state.clone(), h.strand_notified_at))
                                .collect::<Vec<_>>()
                        };
                        if states(&found) != states(&model.workers) {
                            resync_due = Some(tokio::time::Instant::now());
                        }
                        model.set_workers(found);
                    }
                }
                Msg::Outcomes(Ok(list)) => {
                    outcomes = list;
                    outcomes_err = None;
                }
                Msg::Outcomes(Err(e)) => outcomes_err = Some(e),
                Msg::Jumped(id, said) => {
                    if let Some(p) = asked.take_if(|p| p.id == id)
                        && let Some(said) = said
                    {
                        // name the ticket when the footer is no longer beside its row
                        ui.flash = Some(if view.sel_key(sel).as_ref() == Some(&p.key) {
                            said
                        } else {
                            format!("{}: {said}", p.ticket)
                        });
                    }
                }
                Msg::Peeked(id, shown) => {
                    if asked.as_ref().is_some_and(|p| p.id == id) {
                        asked = None;
                        popup = shown;
                    }
                }
                Msg::Synced(status, fresh) => {
                    inflight = false;
                    let keep = model.filtered(&ui.filter).sel_key(sel);
                    match status {
                        Sync::Ok => {
                            model = Model::merge_resync(*fresh, &pending);
                            pending.clear();
                            shown = model.window_ids();
                            if listing {
                                relist = true;
                            } else {
                                listing = true;
                                start_listing(&term, shown.clone(), &tx);
                            }
                            model.notice = None;
                            if !connected {
                                connected = true;
                                spawn_subscription(paths, tx.clone());
                            }
                            // Vanished items get their `clear` here.
                            alerts.sync(&model)?;
                            if let Some(i) = keep.and_then(|k| model.filtered(&ui.filter).index_of(&k)) {
                                sel = i;
                            }
                        }
                        Sync::Restart => model.notice = Some("restart fleetd".into()),
                        Sync::Down => {}
                    }
                }
                Msg::Closed(found) => {
                    if let Some(c) = found {
                        closed = c;
                    }
                    listing = relist;
                    if relist {
                        relist = false;
                        start_listing(&term, shown.clone(), &tx);
                    }
                }
                Msg::Disconnected => connected = false,
                Msg::Restart => {
                    connected = false;
                    model.notice = Some("restart fleetd".into());
                }
                Msg::Line(l) => {
                    let keep = model.filtered(&ui.filter).sel_key(sel);
                    if handle_line(&l, &mut model, &mut alerts, inflight.then_some(&mut pending))
                        && resync_due.is_none() {
                        resync_due = Some(tokio::time::Instant::now() + DEBOUNCE);
                    }
                    if let Some(i) = keep.and_then(|k| model.filtered(&ui.filter).index_of(&k)) {
                        sel = i;
                    }
                }
                Msg::Key(code) => match if popup.is_none() {
                    ui.flash = None;
                    handle_key(&view, sel, code, &mut ui, &mut review_input, &open_url)
                } else {
                    Keyed::No
                } {
                    Keyed::Yes => {}
                    Keyed::Outcomes(on) => {
                        if on {
                            let (p, tx) = (paths.clone(), tx.clone());
                            tokio::task::spawn_blocking(move || {
                                let _ = tx.send(Msg::Outcomes(fetch_outcomes(&p, None)));
                            });
                        }
                    }
                    Keyed::Review(call) => {
                        let (p, tx) = (paths.clone(), tx.clone());
                        start_write(writes, move || {
                            let _ = tx.send(Msg::ReviewSet(run_review_call(&p, &call)));
                        });
                    }
                    Keyed::Run(RunCall::Focus) => {
                        start_rex((paths, &term), RexAction::Jump, &view, sel, &tx, &mut asked, &mut last_id);
                    }
                    Keyed::Run(RunCall::Peek) => {
                        start_rex((paths, &term), RexAction::Peek, &view, sel, &tx, &mut asked, &mut last_id);
                    }
                    Keyed::Run(call) => {
                        let (p, tx) = (paths.clone(), tx.clone());
                        start_write(writes, move || {
                            let label = call.label();
                            let _ = tx.send(Msg::RunCall(label, run_run_call(&p, &call)));
                        });
                    }
                    Keyed::No => match action_for(code, popup.is_some()) {
                    Action::Quit => break,
                    Action::Up => sel = sel.saturating_sub(1),
                    Action::Down => sel += 1,
                    Action::ClosePopup => popup = None,
                    Action::Focus => {
                        start_rex((paths, &term), RexAction::Jump, &view, sel, &tx, &mut asked, &mut last_id);
                    }
                    Action::Peek => {
                        start_rex((paths, &term), RexAction::Peek, &view, sel, &tx, &mut asked, &mut last_id);
                    }
                    Action::None => {}
                    },
                },
            },
        }
    }
    Ok(())
}
