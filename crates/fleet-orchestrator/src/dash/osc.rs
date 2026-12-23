//! OSC 7501 owner alerts: the dash writes these to its own terminal so Rex shows
//! system notifications.
use std::collections::BTreeMap;
use std::io::Write;

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;

use crate::redact::redact;

use super::{Model, Row};

const MAX_MSG: usize = 200;
const MAX_SEGMENT: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OscRecord {
    /// `fleet/<ticket>`.
    pub id: String,
    /// `blocked`, `done` or `clear`.
    pub state: &'static str,
    pub kind: Option<&'static str>,
    pub title: String,
    pub msg: String,
}

impl OscRecord {
    pub fn new(
        ticket: &str,
        state: &'static str,
        kind: Option<&'static str>,
        title: &str,
        msg: &str,
    ) -> Self {
        OscRecord {
            id: format!("fleet/{ticket}"),
            state,
            kind,
            title: title.into(),
            msg: msg.into(),
        }
    }
}

fn sanitize_id(id: &str) -> String {
    let (prefix, rest) = id.split_once('/').unwrap_or(("fleet", id));
    let clean = |s: &str| -> String {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '+' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .take(MAX_SEGMENT)
            .collect()
    };
    format!("{}/{}", clean(prefix), clean(rest))
}

fn plain(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).collect()
}

fn b64(s: &str) -> String {
    STANDARD_NO_PAD.encode(s.as_bytes())
}

/// Encode one record. Fixed key order: state, id, app, kind, title, msg. Empty title
/// and msg are left out (a `clear` record carries neither).
pub fn osc7501(rec: &OscRecord) -> String {
    let mut out = format!(
        "\x1b]7501;state={}:id={}:app=fleet",
        rec.state,
        sanitize_id(&rec.id)
    );
    if let Some(k) = rec.kind {
        out.push_str(&format!(":kind={k}"));
    }
    let title = plain(&rec.title);
    if !title.is_empty() {
        out.push_str(&format!(":title={}", b64(&title)));
    }
    let msg: String = redact(&plain(&rec.msg)).chars().take(MAX_MSG).collect();
    if !msg.is_empty() {
        out.push_str(&format!(":msg={}", b64(&msg)));
    }
    out.push_str("\x1b\\");
    out
}

/// The record for an open NEEDS YOU row. The id carries the project (tickets collide
/// across projects): `fleet/<project>.<ticket>`.
pub fn record_for_row(row: &Row) -> OscRecord {
    let (state, kind) = match row.state.as_str() {
        "review" => ("done", None),
        "blocked" => ("blocked", Some("question")),
        _ => ("blocked", None),
    };
    // A real question beats the owner flag; otherwise owner rows carry no kind.
    let (state, kind) = if row.owner && row.state != "blocked" {
        ("blocked", None)
    } else {
        (state, kind)
    };
    if let Some(rv) = &row.review {
        return OscRecord {
            id: format!("fleet/review-{}", rv.id),
            state: "done",
            kind: None,
            title: row.ticket.clone(),
            msg: row.text.clone(),
        };
    }
    if row.host_line {
        return OscRecord {
            id: format!("fleet/host-{}", row.ticket),
            state: "blocked",
            kind: None,
            title: row.ticket.clone(),
            msg: row.text.clone(),
        };
    }
    let id = row_id(row);
    OscRecord {
        id: format!("fleet/{id}"),
        state,
        kind,
        title: row.ticket.clone(),
        msg: row.text.clone(),
    }
}

/// `<6 hex of sha1(project, kind)>.<ticket>`: stable, and projects such as `a` and `a-wt`
/// (or a work and a review run on one ticket) never share an id. Shared with the run hooks.
pub fn run_id(project: &str, kind: &str, ticket: &str) -> String {
    let mut h = sha1_smol::Sha1::new();
    h.update(project.as_bytes());
    h.update(&[0]);
    h.update(kind.as_bytes());
    let hex = h.digest().to_string();
    format!("{}.{}", &hex[..6], ticket)
}

fn row_id(row: &Row) -> String {
    run_id(&row.project, row.kind.as_str(), &row.ticket)
}

type Key = (String, String, String);

fn key_of(r: &Row) -> Key {
    let kind = match &r.review {
        Some(rv) => format!("review-{}", rv.id),
        None if r.host_line => "host".into(),
        None => r.kind.as_str().to_string(),
    };
    (r.project.clone(), r.ticket.clone(), kind)
}

fn clear_record(id: &str) -> OscRecord {
    OscRecord {
        id: id.to_string(),
        state: "clear",
        kind: None,
        title: String::new(),
        msg: String::new(),
    }
}

/// What was announced for an item: record id, state, kind and text.
type Open = (String, &'static str, Option<&'static str>, String);

/// Writes alert records to the dash's own terminal (a `Vec<u8>` in tests) and remembers
/// which items are open, so each one is announced once and cleared when it leaves.
pub struct Alerts<W: Write> {
    out: W,
    open: BTreeMap<Key, Open>,
}

impl<W: Write> Alerts<W> {
    pub fn new(out: W) -> Self {
        Alerts {
            out,
            open: BTreeMap::new(),
        }
    }

    pub fn into_inner(self) -> W {
        self.out
    }

    pub fn emit(&mut self, rec: &OscRecord) -> std::io::Result<()> {
        self.out.write_all(osc7501(rec).as_bytes())?;
        self.out.flush()
    }

    /// Make the open records match NEEDS YOU: new items (or items whose state or kind
    /// changed) get a record, vanished ones get `clear`. Called after every model change,
    /// on resync and at start (where it re-emits every open item).
    pub fn sync(&mut self, model: &Model) -> std::io::Result<()> {
        let mut now: BTreeMap<Key, &Row> = BTreeMap::new();
        for r in &model.needs_you {
            // Only a pending item alerts; one sent back for changes is cleared.
            if r.review.as_ref().is_some_and(|v| v.state != "pending") {
                continue;
            }
            now.insert(key_of(r), r);
        }
        let gone: Vec<Key> = self
            .open
            .keys()
            .filter(|k| !now.contains_key(*k))
            .cloned()
            .collect();
        for k in gone {
            if let Some((id, ..)) = self.open.remove(&k) {
                self.emit(&clear_record(&id))?;
            }
        }
        for (k, row) in now {
            let rec = record_for_row(row);
            let tag = (rec.id.clone(), rec.state, rec.kind, rec.msg.clone());
            if self.open.get(&k) != Some(&tag) {
                self.open.insert(k, tag);
                self.emit(&rec)?;
            }
        }
        Ok(())
    }

    /// A `notify` from fleetd (`{"ticket","reason","state":"blocked"|"clear"}`). The dash
    /// already raises alerts from its own model, so this only fills gaps: a `blocked`
    /// for an item already announced is dropped, one for an unknown ticket is ignored
    /// (its event follows), and `clear` clears tracked items the model no longer has.
    pub fn on_notify(&mut self, model: &Model, params: &serde_json::Value) -> std::io::Result<()> {
        let ticket = params.get("ticket").and_then(|v| v.as_str()).unwrap_or("");
        match params.get("state").and_then(|v| v.as_str()).unwrap_or("") {
            "clear" => {
                let tracked: Vec<Key> = self
                    .open
                    .keys()
                    .filter(|k| k.1 == ticket && !model.needs_you.iter().any(|r| key_of(r) == **k))
                    .cloned()
                    .collect();
                for k in tracked {
                    if let Some((id, ..)) = self.open.remove(&k) {
                        self.emit(&clear_record(&id))?;
                    }
                }
                Ok(())
            }
            "blocked" => self.sync(model),
            _ => Ok(()),
        }
    }
}
