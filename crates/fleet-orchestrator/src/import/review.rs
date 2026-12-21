//! `review.jsonl`: the owner queue. Numbers are kept when free; a duplicate `n` keeps the
//! line with the latest `updated`.

use std::path::Path;

use super::bash::{nonempty, parse_local, str_of};
use crate::store::{ReviewKind, ReviewState};

#[derive(Debug, Clone)]
pub struct PlannedItem {
    pub n: i64,
    /// `review:<n>:<updated>`
    pub key: String,
    pub project: String,
    pub ticket: String,
    pub kind: ReviewKind,
    pub url: String,
    pub title: String,
    pub note: String,
    pub review_note: String,
    pub state: ReviewState,
    pub created_at: i64,
    pub updated_at: i64,
}

fn state_of(s: &str) -> Option<ReviewState> {
    Some(match s {
        "pending" => ReviewState::Pending,
        "changes" => ReviewState::Changes,
        "reviewed" => ReviewState::Reviewed,
        // an fyi was only ever informational: seen history, not the pending queue
        "fyi" | "seen" => ReviewState::Seen,
        "merged" => ReviewState::Merged,
        "closed" => ReviewState::Closed,
        _ => return None,
    })
}

pub(crate) fn plan(home: &Path, marked: &dyn Fn(&str, &str) -> bool) -> Vec<PlannedItem> {
    let Ok(text) = std::fs::read_to_string(home.join("review.jsonl")) else {
        return Vec::new();
    };
    let mut best: std::collections::BTreeMap<i64, PlannedItem> = std::collections::BTreeMap::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let Some(item) = parse(line) else { continue };
        match best.get(&item.n) {
            Some(old) if old.updated_at > item.updated_at => {}
            _ => {
                best.insert(item.n, item);
            }
        }
    }
    best.into_values()
        .filter(|i| !marked("bash", &i.key))
        .collect()
}

fn parse(line: &str) -> Option<PlannedItem> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    let n = v.get("n")?.as_i64()?;
    let state = state_of(str_of(&v, "state")?)?;
    let added = str_of(&v, "added").and_then(parse_local).unwrap_or(0);
    let updated_s = str_of(&v, "updated").unwrap_or("");
    let updated = parse_local(updated_s).unwrap_or(added);
    let note = str_of(&v, "note").unwrap_or("").to_owned();
    Some(PlannedItem {
        n,
        key: format!("review:{n}:{updated_s}"),
        project: nonempty(&v, "project")?,
        ticket: str_of(&v, "ticket").unwrap_or("").to_owned(),
        kind: str_of(&v, "kind")
            .and_then(ReviewKind::parse)
            .unwrap_or(ReviewKind::Decision),
        url: str_of(&v, "url").unwrap_or("").to_owned(),
        title: str_of(&v, "title").unwrap_or("").to_owned(),
        note,
        review_note: str_of(&v, "review_note").unwrap_or("").to_owned(),
        state,
        created_at: added,
        updated_at: updated,
    })
}
