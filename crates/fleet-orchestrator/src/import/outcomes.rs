//! `outcomes.jsonl`: one `Outcome` per valid line, keyed by the sha1 of the line.

use std::path::Path;

use super::bash::{nonempty, parse_local, sha1_hex, str_of};
use crate::store::{Outcome, Tokens, Verdict};

#[derive(Debug, Clone)]
pub struct PlannedOutcome {
    /// `outcome:<sha1>`
    pub key: String,
    pub outcome: Outcome,
}

/// Valid, not yet imported rows, and the count of malformed lines.
pub(crate) fn plan(
    home: &Path,
    marked: &dyn Fn(&str, &str) -> bool,
) -> (Vec<PlannedOutcome>, usize) {
    let Ok(text) = std::fs::read_to_string(home.join("outcomes.jsonl")) else {
        return (Vec::new(), 0);
    };
    let (mut rows, mut malformed) = (Vec::new(), 0);
    let mut seen = std::collections::HashSet::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let Some(mut o) = parse(line) else {
            malformed += 1;
            continue;
        };
        let sha = sha1_hex(line);
        let key = format!("outcome:{sha}");
        if marked("bash", &key) || !seen.insert(sha.clone()) {
            continue;
        }
        o.launch_id = format!("bash-{sha}");
        rows.push(PlannedOutcome { key, outcome: o });
    }
    (rows, malformed)
}

fn parse(line: &str) -> Option<Outcome> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    v.as_object()?;
    let project = nonempty(&v, "project")?;
    let ticket = nonempty(&v, "ticket")?;
    let ts = parse_local(str_of(&v, "ts")?)?;
    let started = str_of(&v, "started").and_then(parse_local).unwrap_or(ts);
    let closed = str_of(&v, "closed").and_then(parse_local).unwrap_or(ts);
    let minutes = v
        .get("duration_min")
        .and_then(|d| d.as_f64())
        .unwrap_or(0.0);
    let int = |k: &str| v.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
    let tokens = v.get("tokens").filter(|t| t.is_object()).map(|t| {
        let n = |k: &str| t.get(k).and_then(|x| x.as_u64()).unwrap_or(0);
        Tokens {
            input: n("input"),
            output: n("output"),
            cache_read: n("cache_read"),
            cache_write: n("cache_write"),
        }
    });
    Some(Outcome {
        launch_id: String::new(),
        run_id: None,
        ts,
        project,
        ticket,
        runtime: nonempty(&v, "runtime"),
        persona: nonempty(&v, "persona"),
        model: nonempty(&v, "model"),
        effort: nonempty(&v, "effort"),
        started,
        closed,
        duration_s: (minutes * 60.0).round() as i64,
        final_state: str_of(&v, "final_state").unwrap_or("").to_owned(),
        verdict: str_of(&v, "verdict").and_then(Verdict::parse),
        launches: int("launches"),
        messages: int("messages"),
        note: nonempty(&v, "note"),
        tokens,
        source: Some("bash".into()),
        account: None,
    })
}
