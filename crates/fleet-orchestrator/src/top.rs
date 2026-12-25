//! `fleet top`: runs, queue, capacity, owner queue and managers in one view.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::Result;
use crate::manager::{Scope, base_consumer, lane_consumer, parse_consumer};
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
    // open and queued runs of each (project, manager)
    let mut counted: BTreeMap<(String, Option<String>), (u32, u32)> = BTreeMap::new();
    let mut views = Vec::new();
    for r in runs {
        let is_open = r.state != RunState::Closed;
        if is_open {
            let (open, waiting) = counted
                .entry((r.project.clone(), r.manager.clone()))
                .or_default();
            if r.state == RunState::Queued {
                *waiting += 1;
                *queued.entry(r.project.clone()).or_default() += 1;
                continue;
            }
            *open += 1;
        }
        views.push(crate::park::view(store, r).await?);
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
    // Rows come from the base and lane consumers. A named manager was last seen when its
    // shared row says so: only it writes that one, while the default follower also acks
    // (and so touches) the lane of a detached manager.
    let mut seen: BTreeMap<(String, Option<String>), Option<i64>> = BTreeMap::new();
    let mut shared: BTreeMap<(String, Option<String>), Option<i64>> = BTreeMap::new();
    for (n, s) in store.list_consumers_seen().await? {
        let Some(c) = parse_consumer(&n) else {
            continue;
        };
        let key = (c.project.to_owned(), c.name.map(str::to_owned));
        if c.shared {
            shared.insert(key, s);
        } else {
            seen.insert(key, s);
        }
    }
    let mut keys: BTreeSet<(String, Option<String>)> = seen.keys().cloned().collect();
    keys.extend(counted.keys().cloned());
    let managers = keys
        .into_iter()
        .filter_map(|key| {
            let rows = if key.1.is_some() { &shared } else { &seen };
            let last_seen_s = rows.get(&key).copied().flatten().map(|s| (now - s).max(0));
            let (open, queued) = counted.get(&key).copied().unwrap_or_default();
            let (project, name) = key;
            let consumer = match &name {
                Some(n) => lane_consumer(&project, n),
                None => base_consumer(&project),
            };
            let state = manager_state(attached(&consumer), last_seen_s);
            // a name nobody uses any more
            if name.is_some() && state == "down" && open == 0 && queued == 0 {
                return None;
            }
            Some(ManagerRow {
                state: state.into(),
                last_seen_s,
                open,
                queued,
                project,
                name,
            })
        })
        .collect();
    Ok(TopReply {
        runs: views,
        queued,
        review: counts,
        managers,
    })
}

/// The reply narrowed to the runs and managers of `scope`.
pub fn scoped(mut reply: TopReply, scope: &Scope) -> TopReply {
    if *scope == Scope::All {
        return reply;
    }
    reply.runs.retain(|r| scope.admits(r.manager.as_deref()));
    reply.managers.retain(|m| scope.admits(m.name.as_deref()));
    reply.queued = reply
        .managers
        .iter()
        .filter(|m| m.queued > 0)
        .map(|m| (m.project.clone(), m.queued))
        .collect();
    reply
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
            let mut run = json!({
                "project": v.project,
                "ticket": v.ticket,
                "state": v.state.as_str(),
                "worker": worker(v),
                "age": age(now - v.updated_at),
                "proc": v.badge.as_deref().unwrap_or("-"),
                "last": v.waiting_reason.as_deref().or(v.question.as_deref()).unwrap_or(""),
            });
            if let Some(m) = &v.manager {
                run["manager"] = json!(m);
            }
            run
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
            let project = match &m.name {
                Some(n) => format!("{}/{n}", m.project),
                None => m.project.clone(),
            };
            out.push_str(
                format!(
                    "{:<16} {:<10} {:<6} {:<5} {}\n",
                    project, seen, m.state, m.open, m.queued
                )
                .trim_end(),
            );
            out.push('\n');
        }
    }
    out
}
