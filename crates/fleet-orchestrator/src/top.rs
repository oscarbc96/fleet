//! `fleet top`: runs, queue, capacity, owner queue and managers in one view.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::Result;
use crate::daemon::run_view;
use crate::ops::{age, format_ls};
use crate::protocol::{ManagerRow, ReviewCounts, RunView, TopReply};
use crate::state::RunState;
use crate::store::{ReviewFilter, ReviewState, RunFilter, Store};

/// A manager seen less than this many seconds ago, but not attached, is `stale`.
pub const STALE_S: i64 = 600;

/// Manager state: attached is `up`, seen recently `stale`, anything else `down`.
pub fn manager_state(attached: bool, last_seen_s: Option<i64>) -> &'static str {
    if attached {
        "up"
    } else if last_seen_s.is_some_and(|s| s < STALE_S) {
        "stale"
    } else {
        "down"
    }
}

/// Collect the view. `attached` says whether a consumer name has a live subscription.
pub async fn build<S: Store + ?Sized>(
    store: &S,
    attached: &(dyn Fn(&str) -> bool + Sync),
    now: i64,
    all: bool,
) -> Result<TopReply> {
    let runs = store
        .list_runs(RunFilter {
            open_only: !all,
            ..Default::default()
        })
        .await?;
    let mut queued: BTreeMap<String, u32> = BTreeMap::new();
    let mut open: BTreeMap<String, u32> = BTreeMap::new();
    let mut views = Vec::new();
    for r in runs {
        let is_open = r.state != RunState::Closed;
        if r.state == RunState::Queued {
            *queued.entry(r.project.clone()).or_default() += 1;
            continue;
        }
        if is_open {
            *open.entry(r.project.clone()).or_default() += 1;
        }
        let launch = store.latest_launch(r.id).await?;
        views.push(run_view(r, launch));
    }
    let mut counts = ReviewCounts::default();
    let items = store
        .list_review_items(ReviewFilter {
            states: vec![ReviewState::Pending, ReviewState::Changes, ReviewState::Fyi],
            ..Default::default()
        })
        .await?;
    for i in items {
        match i.state {
            ReviewState::Pending => counts.pending += 1,
            ReviewState::Changes => counts.changes += 1,
            ReviewState::Fyi => counts.fyi += 1,
            _ => {}
        }
    }
    let seen: BTreeMap<String, Option<i64>> = store
        .list_consumers_seen()
        .await?
        .into_iter()
        .filter_map(|(n, s)| n.strip_prefix("manager:").map(|p| (p.to_owned(), s)))
        .collect();
    let mut projects: BTreeSet<String> = seen.keys().cloned().collect();
    projects.extend(open.keys().cloned());
    projects.extend(queued.keys().cloned());
    let managers = projects
        .into_iter()
        .map(|p| {
            let last_seen_s = seen.get(&p).copied().flatten().map(|s| (now - s).max(0));
            ManagerRow {
                state: manager_state(attached(&format!("manager:{p}")), last_seen_s).into(),
                last_seen_s,
                open: open.get(&p).copied().unwrap_or(0),
                queued: queued.get(&p).copied().unwrap_or(0),
                project: p,
            }
        })
        .collect();
    Ok(TopReply {
        runs: views,
        queued,
        review: counts,
        managers,
    })
}

fn worker(v: &RunView) -> String {
    format!(
        "{}/{}/{}",
        if v.runtime.is_empty() {
            "-"
        } else {
            &v.runtime
        },
        v.persona.as_deref().unwrap_or("-"),
        v.model.as_deref().unwrap_or("-"),
    )
}

/// The `--json` object. `capacity` is the `capacity --json` object.
pub fn to_json(t: &TopReply, capacity: Value, now: i64) -> Value {
    let runs: Vec<Value> = t
        .runs
        .iter()
        .map(|v| {
            json!({
                "project": v.project,
                "ticket": v.ticket,
                "state": v.state.as_str(),
                "worker": worker(v),
                "age": age(now - v.updated_at),
                "proc": v.badge.as_deref().unwrap_or("-"),
                "last": v.waiting_reason.as_deref().or(v.question.as_deref()).unwrap_or(""),
            })
        })
        .collect();
    json!({
        "runs": runs,
        "queued": t.queued,
        "capacity": capacity,
        "review": t.review,
        "managers": t.managers,
    })
}

/// Text form. `capacity_line` is the one-line capacity text.
pub fn render(t: &TopReply, capacity_line: &str, now: i64) -> String {
    let mut out = format_ls(&t.runs, now);
    for (p, n) in &t.queued {
        out.push_str(&format!("{p}: {n} queued\n"));
    }
    out.push_str(capacity_line.trim_end());
    out.push('\n');
    out.push_str(&format!(
        "review queue: {} pending, {} changes, {} fyi\n",
        t.review.pending, t.review.changes, t.review.fyi
    ));
    if !t.managers.is_empty() {
        out.push_str("MANAGERS\n");
        out.push_str(&format!(
            "{:<16} {:<10} {:<6} {:<5} {}\n",
            "PROJECT", "LAST_SEEN", "STATE", "OPEN", "QUEUED"
        ));
        for m in &t.managers {
            let seen = m.last_seen_s.map_or("-".to_owned(), age);
            out.push_str(
                format!(
                    "{:<16} {:<10} {:<6} {:<5} {}\n",
                    m.project, seen, m.state, m.open, m.queued
                )
                .trim_end(),
            );
            out.push('\n');
        }
    }
    out
}
