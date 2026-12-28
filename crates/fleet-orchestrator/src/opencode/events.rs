//! opencode plugin events mapped to fleet actions (`hook opencode`).
//!
//! The plugin forwards every subscribed event as `{"type", "data"}` (the 2.6.4 envelope; a
//! legacy `properties` object is read when `data` is absent). [`map_event`] is pure; the hook
//! ([`run_hook`]) applies the actions: beats touch the run dir, statuses and the rest go through
//! the worker spool so a down fleetd loses nothing.

use std::path::Path;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::classify::{classify_text, oc_network, oc_quota};
use crate::hooks;
use crate::paths::Paths;
use crate::protocol::OpencodeEventParams;
use crate::spool::SpoolOp;
use crate::store::Tokens;
use crate::worker;

/// The message of a quota failure (failover picks the next `failover_chain` step under the
/// configured order, which is not always claude).
pub const QUOTA_MSG: &str = "opencode quota/account error: failing over to the next chain step";

/// The message of a quota failure that says the account's limit is used up, so failover marks
/// the account limited. A constant like [`QUOTA_MSG`]: the provider text is never kept.
pub const QUOTA_USED_MSG: &str =
    "opencode usage limit used up: failing over to the next chain step";

/// Whether the error says the limit is used up: the Go limit error or a `QuotaExceeded`. An
/// unavailable model, a lack of balance or a missing subscription is not that.
fn used_up(err: &Value, text: &str) -> bool {
    let go_limit = err["type"] == "provider.go-limit"
        || (text.contains("OpenCode Go") && text.contains("usage limit reached"));
    (go_limit || text.contains("QuotaExceeded")) && !text.contains("EntitlementError")
}

/// Most characters of an error text kept in a status message (the provider body can be long).
const ERROR_TEXT_MAX: usize = 500;

/// What one plugin event asks fleet to do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OcAction {
    /// Touch the run's heartbeat.
    Beat,
    /// A program status (the `HookStatusParams` path, so `billing_error` reaches failover).
    Status {
        state: String,
        kind: Option<String>,
        msg: Option<String>,
    },
    /// The session's running token total (`session.usage.updated` is cumulative).
    Usage(Tokens),
    /// The agent took a message from its inbox.
    InboxDelivered,
    /// The plugin is loaded and talking.
    PluginSeen,
    Ignore,
}

fn status(state: &str, kind: Option<&str>, msg: Option<String>) -> OcAction {
    OcAction::Status {
        state: state.into(),
        kind: kind.map(String::from),
        msg,
    }
}

/// Full text of an event error for the classifiers: type, message and the provider body.
fn error_text(err: &Value) -> String {
    let part = |p: &Value| p.as_str().unwrap_or_default().to_string();
    [
        part(&err["type"]),
        part(&err["message"]),
        part(&err["response"]["body"]),
    ]
    .join(" ")
    .trim()
    .to_string()
}

/// The text kept in a status or event: redacted like hook payloads, then capped.
fn stored_text(text: &str) -> String {
    crate::redact::redact(text)
        .chars()
        .take(ERROR_TEXT_MAX)
        .collect()
}

/// An error event as status actions. `terminal` is a turn that ended with the error
/// (`execution.failed`); a failed step reports only network errors, because the execution
/// failure follows it and carries the same text.
fn error_actions(err: &Value, terminal: bool) -> Vec<OcAction> {
    let text = error_text(err);
    let used_up = used_up(err, &text);
    if used_up || oc_quota(&text) {
        // One failover per failure: the terminal `execution.failed` always follows the step.
        if terminal {
            vec![status(
                "error",
                Some("billing_error"),
                Some(if used_up { QUOTA_USED_MSG } else { QUOTA_MSG }.into()),
            )]
        } else {
            vec![]
        }
    } else if oc_network(&text) {
        vec![status("working", Some("network"), Some(stored_text(&text)))]
    } else if terminal {
        vec![status(
            "error",
            Some(classify_text(&text).kind()),
            Some(stored_text(&text)),
        )]
    } else {
        vec![]
    }
}

fn tokens(v: &Value) -> Tokens {
    let n = |x: &Value| x.as_u64().unwrap_or(0);
    Tokens {
        input: n(&v["input"]),
        output: n(&v["output"]),
        cache_read: n(&v["cache"]["read"]),
        cache_write: n(&v["cache"]["write"]),
    }
}

/// The actions for one event. Unknown events give `[Ignore]`.
pub fn map_event(v: &Value) -> Vec<OcAction> {
    let data = if v["data"].is_object() {
        &v["data"]
    } else {
        &v["properties"]
    };
    let Some(kind) = v["type"].as_str() else {
        return vec![OcAction::Ignore];
    };
    match kind {
        "session.created" => vec![OcAction::PluginSeen],
        "session.execution.started" => vec![OcAction::Beat, status("working", None, None)],
        "session.step.started"
        | "session.step.ended"
        | "session.tool.called"
        | "session.tool.progress" => vec![OcAction::Beat],
        // A retry is waiting out a provider limit: never a stall and never a failed round.
        "session.retry.scheduled" => vec![
            OcAction::Beat,
            status(
                "working",
                Some("retry"),
                Some(stored_text(&error_text(&data["error"]))),
            ),
        ],
        "session.execution.failed" => error_actions(&data["error"], true),
        "session.step.failed" => error_actions(&data["error"], false),
        "session.execution.succeeded" => vec![status("idle", None, None)],
        // idle too, but marked: the owner pressed Esc, so the driver types nothing over it
        "session.execution.interrupted" => vec![status("idle", Some("interrupted"), None)],
        "session.usage.updated" => vec![OcAction::Usage(tokens(&data["tokens"]))],
        "session.inbox.delivered" => vec![OcAction::InboxDelivered],
        _ => vec![OcAction::Ignore],
    }
}

/// What `new` adds over the running total `prev`, and the new running total. Totals only grow
/// within a session, so a lower value (a reordered event) books nothing and keeps the maximum.
pub fn usage_delta(prev: Tokens, new: Tokens) -> (Tokens, Tokens) {
    let d = |p: u64, n: u64| n.saturating_sub(p);
    let m = |p: u64, n: u64| p.max(n);
    (
        Tokens {
            input: d(prev.input, new.input),
            output: d(prev.output, new.output),
            cache_read: d(prev.cache_read, new.cache_read),
            cache_write: d(prev.cache_write, new.cache_write),
        },
        Tokens {
            input: m(prev.input, new.input),
            output: m(prev.output, new.output),
            cache_read: m(prev.cache_read, new.cache_read),
            cache_write: m(prev.cache_write, new.cache_write),
        },
    )
}

fn session_of(v: &Value) -> String {
    let id = v["data"]["sessionID"]
        .as_str()
        .or_else(|| v["properties"]["sessionID"].as_str())
        .unwrap_or("none");
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect()
}

/// Book `cum` for the session against the running total in `<run>/oc-usage.<session>` and
/// return the delta. The read and the write happen under an exclusive `flock`, so concurrent
/// hooks book each token once.
fn book_usage(run_dir: &Path, session: &str, cum: Tokens) -> Tokens {
    use std::io::{Read, Seek, Write};
    use std::os::fd::AsRawFd;
    let file = run_dir.join(format!("oc-usage.{session}"));
    let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&file)
    else {
        return Tokens::default();
    };
    // SAFETY: the descriptor is valid for the lifetime of `f`; the lock goes with the close.
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Tokens::default();
    }
    let mut text = String::new();
    let _ = f.read_to_string(&mut text);
    let prev = serde_json::from_str::<Tokens>(&text).unwrap_or_default();
    let (delta, total) = usage_delta(prev, cum);
    if let Ok(s) = serde_json::to_string(&total)
        && f.set_len(0).is_ok()
        && f.rewind().is_ok()
    {
        let _ = f.write_all(s.as_bytes());
    }
    delta
}

fn submit_event(paths: &Paths, run_dir: &Path, launch_id: &str, action: OcAction) {
    let mut entry = worker::new_entry(
        SpoolOp::OpencodeEvent(OpencodeEventParams {
            run_dir: run_dir.to_string_lossy().into_owned(),
            launch_id: launch_id.to_string(),
            action,
            entry: String::new(),
        }),
        jiff::Timestamp::now(),
    );
    if let SpoolOp::OpencodeEvent(p) = &mut entry.op {
        p.entry = entry.uuid.to_string();
    }
    let _ = worker::submit_within(paths, entry, hooks::STATUS_TIMEOUT);
}

/// The `hook opencode` flow: one event JSON in, actions applied. Never fails and prints nothing.
pub fn run_hook(paths: &Paths, run_dir: &Path, launch_id: &str, ticket_env: &str, stdin: &str) {
    let Ok(v) = serde_json::from_str::<Value>(stdin) else {
        return;
    };
    let mut actions = map_event(&v);
    // The first event of a launch proves the plugin loaded, whatever it is.
    let seen = run_dir.join("oc-seen");
    if std::fs::read_to_string(&seen).ok().as_deref() != Some(launch_id)
        && !actions.contains(&OcAction::PluginSeen)
    {
        actions.push(OcAction::PluginSeen);
    }
    // Work after a reported retry or network error: the wait is over, so clear it. Not on
    // `step.started`, which also fires right before each retry. The marker spares every other
    // tool call a status report.
    let waiting = run_dir.join("oc-waiting");
    if matches!(
        v["type"].as_str(),
        Some("session.tool.called" | "session.step.ended")
    ) && waiting.exists()
    {
        actions.push(status("working", None, None));
    }
    for a in actions {
        match a {
            OcAction::Beat => {
                let _ = hooks::beat(run_dir, None, SystemTime::now());
            }
            OcAction::Status { state, kind, msg } => {
                if matches!(kind.as_deref(), Some("retry" | "network")) {
                    let _ = std::fs::write(&waiting, "");
                } else {
                    let _ = std::fs::remove_file(&waiting);
                }
                let _ = hooks::report(paths, run_dir, launch_id, ticket_env, (state, kind, msg));
            }
            OcAction::Usage(cum) => {
                let delta = book_usage(run_dir, &session_of(&v), cum);
                if delta != Tokens::default() {
                    submit_event(paths, run_dir, launch_id, OcAction::Usage(delta));
                }
            }
            OcAction::PluginSeen => {
                let _ = std::fs::write(&seen, launch_id);
                submit_event(paths, run_dir, launch_id, OcAction::PluginSeen);
            }
            OcAction::InboxDelivered => {
                submit_event(paths, run_dir, launch_id, OcAction::InboxDelivered);
            }
            OcAction::Ignore => {}
        }
    }
}
