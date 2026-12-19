//! Token totals of a Claude launch, read from its transcripts under `<claude_home>/projects`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::Result;
use crate::store::Tokens;

/// `message.usage` summed over the launch's transcript and its subagent transcripts
/// (`projects/*/<sid>.jsonl`, `projects/*/<sid>/subagents/*.jsonl`). A message that appears
/// several times (streamed updates) counts once, with its last usage. `None` when there is no
/// transcript or no line carries a usage.
pub fn claude(claude_home: &Path, session_id: &str) -> Result<Option<Tokens>> {
    // the id comes from a launch uuid; never let it walk out of the projects dir
    if session_id.is_empty()
        || !session_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Ok(None);
    }
    let projects = claude_home.join("projects");
    let Ok(dirs) = std::fs::read_dir(&projects) else {
        return Ok(None);
    };
    let mut dirs: Vec<PathBuf> = dirs.flatten().map(|e| e.path()).collect();
    dirs.sort();
    let mut files = Vec::new();
    for d in dirs {
        let main = d.join(format!("{session_id}.jsonl"));
        if main.is_file() {
            files.push(main);
        }
        if let Ok(subs) = std::fs::read_dir(d.join(session_id).join("subagents")) {
            let mut subs: Vec<PathBuf> = subs
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "jsonl") && p.is_file())
                .collect();
            subs.sort();
            files.extend(subs);
        }
    }
    if files.is_empty() {
        return Ok(None);
    }
    let mut last: HashMap<String, Value> = HashMap::new();
    for f in files {
        // a transcript can be mid-write or hold bad bytes: read what is there, never fail
        let Ok(bytes) = std::fs::read(&f) else {
            continue;
        };
        let text = String::from_utf8_lossy(&bytes);
        for line in text.lines() {
            let Ok(v) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let Some(msg) = v.get("message").filter(|m| m.is_object()) else {
                continue;
            };
            let Some(usage) = msg.get("usage").filter(|u| u.is_object()) else {
                continue;
            };
            let id = msg
                .get("id")
                .and_then(Value::as_str)
                .or_else(|| v.get("uuid").and_then(Value::as_str));
            // no id at all: each such line is its own message
            let key = id.map_or_else(|| format!("#{}", last.len()), str::to_owned);
            last.insert(key, usage.clone());
        }
    }
    if last.is_empty() {
        return Ok(None);
    }
    let sum = |k: &str| {
        last.values()
            .map(|u| u.get(k).and_then(Value::as_u64).unwrap_or(0))
            .sum::<u64>()
    };
    Ok(Some(Tokens {
        input: sum("input_tokens"),
        output: sum("output_tokens"),
        cache_read: sum("cache_read_input_tokens"),
        cache_write: sum("cache_creation_input_tokens"),
    }))
}
