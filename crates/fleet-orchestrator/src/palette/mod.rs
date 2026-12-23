//! The palette action list: one list for `fleet palette`, the Rex Lua palette and the dashboard.
use serde_json::{Value, json};

pub mod rex;

use crate::dash::Model;
use crate::protocol::{ReviewItemView, RunView};

/// What an action acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// Needs no row.
    None,
    /// A run (its ticket).
    Run,
    /// A review item (`#n`).
    ReviewItem,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Action {
    pub id: &'static str,
    pub title: &'static str,
    pub target: Target,
    /// Shown in the Rex palette.
    pub rex: bool,
}

pub const ACTIONS: &[Action] = &[
    Action {
        id: "focus",
        title: "focus",
        target: Target::Run,
        rex: true,
    },
    Action {
        id: "peek",
        title: "peek",
        target: Target::Run,
        rex: true,
    },
    Action {
        id: "say",
        title: "say",
        target: Target::Run,
        rex: true,
    },
    Action {
        id: "relaunch",
        title: "relaunch",
        target: Target::Run,
        rex: false,
    },
    Action {
        id: "close",
        title: "close with verdict",
        target: Target::Run,
        rex: false,
    },
    Action {
        id: "review-done",
        title: "review: done",
        target: Target::ReviewItem,
        rex: false,
    },
    Action {
        id: "review-changes",
        title: "review: changes",
        target: Target::ReviewItem,
        rex: false,
    },
    Action {
        id: "review-open",
        title: "review: open",
        target: Target::ReviewItem,
        rex: false,
    },
    Action {
        id: "needs-you",
        title: "needs you",
        target: Target::None,
        rex: true,
    },
    Action {
        id: "dashboard",
        title: "open dashboard",
        target: Target::None,
        rex: true,
    },
    Action {
        id: "review-queue",
        title: "review queue",
        target: Target::None,
        rex: true,
    },
];

/// The action with this id.
pub fn find(id: &str) -> Option<&'static Action> {
    ACTIONS.iter().find(|a| a.id == id)
}

/// Actions for a row of kind `target`, plus every action that needs no row.
pub fn valid_for(target: Target) -> Vec<&'static Action> {
    ACTIONS
        .iter()
        .filter(|a| a.target == target || a.target == Target::None)
        .collect()
}

/// The `needs-you --json` list: runs the dashboard puts in NEEDS YOU, then pending review
/// items. `now` is unix seconds.
pub fn needs_you(runs: &[RunView], items: &[ReviewItemView], now: i64) -> Value {
    let model = Model::from_runs(runs, &Model::default());
    let mut out: Vec<Value> = model
        .needs_you
        .iter()
        .map(|r| {
            let reason = if r.text.is_empty() {
                r.state.clone()
            } else {
                r.text.clone()
            };
            let mut row = json!({
                "kind": "run",
                "ref": r.ticket,
                "run_kind": r.kind.as_str(),
                "project": r.project,
                "title": r.ticket,
                "reason": reason,
                "session": r.session,
                "window_id": r.window_id,
                "age_s": (now - r.since).max(0),
            });
            // its tab is in the Rex of that host: the ids mean nothing here
            if let Some(host) = &r.placed_on {
                row["session"] = Value::Null;
                row["window_id"] = Value::Null;
                row["placed_on"] = json!(host);
            }
            row
        })
        .collect();
    out.extend(items.iter().filter(|i| i.state == "pending").map(|i| {
        let reason = [&i.reason, &i.note, &i.review_note]
            .into_iter()
            .find(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| i.state.clone());
        json!({
            "kind": "review",
            "ref": format!("#{}", i.id),
            "project": i.project,
            "title": i.title,
            "reason": reason,
            "session": Value::Null,
            "window_id": Value::Null,
            "age_s": (now - i.created_at).max(0),
        })
    }));
    Value::Array(out)
}
