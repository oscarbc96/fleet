//! Local folder tracker: `<dir>/<ID>.md` or `<dir>/<ID>-<slug>.md` with flat front matter
//! between `---` lines. Reads both the bash form (`status: in-progress`) and the M1 form
//! (`state: in_progress`) and writes back the key and spelling it found.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{Changed, Cursor, NewTicket, Ticket, TicketState, Tracker, TrackerError};
use crate::clock::{Clock, SystemClock};
use crate::config::TrackerBackend;
use crate::project::validate_ticket;

pub struct LocalTracker {
    dir: PathBuf,
    prefix: String,
    clock: Arc<dyn Clock>,
    /// The files already warned about, with their (mtime, length) and the reason: the daemon
    /// polls, so a skipped file is logged again only when one of those changes.
    skipped: Mutex<HashMap<PathBuf, Skip>>,
}

type Skip = (Option<(u128, u64)>, String);

type R<T> = Result<T, TrackerError>;

fn err(msg: impl Into<String>) -> TrackerError {
    TrackerError::Other(msg.into())
}

fn unreadable(msg: impl Into<String>) -> TrackerError {
    TrackerError::Unreadable(msg.into())
}

fn io(path: &Path, e: std::io::Error) -> TrackerError {
    TrackerError::Other(format!("io error at {}: {e}", path.display()))
}

fn bad_id(id: &str) -> TrackerError {
    err(format!("invalid ticket id {id:?}"))
}

impl LocalTracker {
    pub fn new(dir: PathBuf) -> LocalTracker {
        LocalTracker::with_clock(dir, Arc::new(SystemClock))
    }

    pub fn with_clock(dir: PathBuf, clock: Arc<dyn Clock>) -> LocalTracker {
        LocalTracker {
            dir,
            prefix: "T".into(),
            clock,
            skipped: Mutex::default(),
        }
    }

    /// Prefix of ids made by `create` (default `T`).
    pub fn with_prefix(mut self, prefix: &str) -> LocalTracker {
        if !prefix.is_empty() {
            self.prefix = prefix.to_string();
        }
        self
    }

    /// Like bash `l_file`: the first `<id>-<slug>.md` in name order, else `<id>.md`.
    fn find(&self, id: &str) -> R<PathBuf> {
        validate_ticket(id).map_err(|_| bad_id(id))?;
        let pre = format!("{id}-");
        let mut hits: Vec<PathBuf> = self
            .md_files()?
            .into_iter()
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(&pre))
            })
            .collect();
        hits.sort();
        if let Some(p) = hits.into_iter().next() {
            return Ok(p);
        }
        let exact = self.dir.join(format!("{id}.md"));
        if exact.is_file() {
            return Ok(exact);
        }
        Err(TrackerError::NotFound(format!(
            "ticket {id} in {}",
            self.dir.display()
        )))
    }

    fn md_files(&self) -> R<Vec<PathBuf>> {
        let rd = match std::fs::read_dir(&self.dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io(&self.dir, e)),
        };
        let mut paths: Vec<PathBuf> = rd
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "md"))
            .collect();
        paths.sort();
        Ok(paths)
    }

    fn read(&self, id: &str) -> R<(PathBuf, String)> {
        let p = self.find(id)?;
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok((p, s)),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                Err(unreadable(format!("ticket {id}: not valid UTF-8")))
            }
            Err(e) => Err(io(&p, e)),
        }
    }

    /// True the first time `p` is skipped for `reason` as it is now.
    fn newly_skipped(&self, p: &Path, reason: &str) -> bool {
        let stamp = std::fs::metadata(p)
            .ok()
            .and_then(|m| Some((mtime_nanos(p)?, m.len())));
        let now = (stamp, reason.to_string());
        let mut skipped = self.skipped.lock().expect("skipped tickets lock");
        skipped.insert(p.to_path_buf(), now.clone()) != Some(now)
    }

    /// Every readable ticket with its mtime in nanoseconds, one per id (a slug file wins over
    /// `<id>.md`). Bad names, empty files and files without front matter are skipped, and
    /// logged once until they change.
    fn load_all(&self) -> R<Vec<(Ticket, u128)>> {
        let mut by_id: std::collections::BTreeMap<String, PathBuf> = Default::default();
        let files = self.md_files()?;
        // a file that went away is forgotten: put back, it is news again
        self.skipped
            .lock()
            .expect("skipped tickets lock")
            .retain(|p, _| files.binary_search(p).is_ok());
        for p in files {
            let stem = p
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            if let Err(e) = validate_ticket(&stem) {
                if self.newly_skipped(&p, &e.to_string()) {
                    tracing::warn!(file = %p.display(), error = %e, "skipping ticket with a bad file name");
                }
                continue;
            }
            let id = id_of(&stem);
            // md_files is sorted: keep a slug file over the bare `<id>.md`
            if stem == id && by_id.contains_key(&id) {
                continue;
            }
            by_id.insert(id, p);
        }
        let mut out = Vec::new();
        for (id, p) in by_id {
            match std::fs::read_to_string(&p)
                .map_err(|e| io(&p, e))
                .and_then(|text| parse(&id, &p, &text, true))
            {
                Ok(t) => {
                    self.skipped
                        .lock()
                        .expect("skipped tickets lock")
                        .remove(&p);
                    out.push((t, mtime_nanos(&p).unwrap_or(0)));
                }
                Err(e) => {
                    if self.newly_skipped(&p, &e.to_string()) {
                        tracing::warn!(file = %p.display(), error = %e, "skipping unreadable ticket");
                    }
                }
            }
        }
        Ok(out)
    }
}

/// `T-0003-fix-login` is ticket `T-0003`; `T-7` is `T-7`; anything else is its own id.
fn id_of(stem: &str) -> String {
    if let Some((pre, rest)) = stem.split_once('-') {
        let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
        if digits > 0 && (digits == rest.len() || rest[digits..].starts_with('-')) {
            return format!("{pre}-{}", &rest[..digits]);
        }
    }
    stem.to_string()
}

/// Split into (front matter lines, body). `None` when the file has no front matter.
fn split(text: &str) -> Option<(Vec<&str>, &str)> {
    let mut lines = text.split_inclusive('\n');
    let first = lines.next()?;
    if first.trim_end() != "---" {
        return None;
    }
    let mut fm = Vec::new();
    let mut consumed = first.len();
    for l in lines {
        consumed += l.len();
        if l.trim_end() == "---" {
            return Some((fm, &text[consumed..]));
        }
        fm.push(l.trim_end_matches(['\n', '\r']));
    }
    None
}

fn parse_labels(v: &str) -> Vec<String> {
    v.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .split(',')
        .map(|s| s.trim().trim_matches(['"', '\'']).to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn mtime(p: &Path) -> Option<i64> {
    let m = std::fs::metadata(p).ok()?.modified().ok()?;
    let d = m.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some(d.as_secs() as i64)
}

fn mtime_nanos(p: &Path) -> Option<u128> {
    let m = std::fs::metadata(p).ok()?.modified().ok()?;
    Some(m.duration_since(std::time::UNIX_EPOCH).ok()?.as_nanos())
}

/// `strict` rejects an empty file or one without front matter (a half-written file must not
/// show up as a todo ticket).
fn parse(id: &str, path: &Path, text: &str, strict: bool) -> R<Ticket> {
    let mut t = Ticket {
        id: id.to_string(),
        title: id.to_string(),
        state: TicketState::Todo,
        labels: Vec::new(),
        body: text.to_string(),
        url: path.display().to_string(),
        updated_at: mtime(path),
    };
    let Some((fm, body)) = split(text) else {
        if strict {
            return Err(unreadable(format!("ticket {id}: empty or no front matter")));
        }
        return Ok(t);
    };
    t.body = body.strip_prefix('\n').unwrap_or(body).to_string();
    let mut fleet_labels = Vec::new();
    for l in fm {
        let Some((k, v)) = l.split_once(':') else {
            continue;
        };
        let v = v.trim();
        match k.trim() {
            // the file name is the id: a differing `id:` line is ignored
            "title" => t.title = v.trim_matches('"').to_string(),
            "state" | "status" => {
                // bash has no `ready` status: a `todo` ticket is ready
                t.state = match TicketState::parse(v)
                    .ok_or_else(|| unreadable(format!("ticket {id}: unknown state {v:?}")))?
                {
                    TicketState::Todo => TicketState::Ready,
                    other => other,
                }
            }
            "labels" => t.labels = parse_labels(v),
            k if k.starts_with("fleet.") && k.len() > 6 => {
                let v = v.trim_matches(['"', '\'']);
                fleet_labels.push(format!("fleet:{}={v}", &k[6..]));
            }
            _ => {}
        }
    }
    t.labels.extend(fleet_labels);
    Ok(t)
}

/// Rewrite (or add) one front matter line, leaving every other byte alone. `keys` are the
/// accepted spellings of the key; `pick` gets the line found (key, value) and returns the
/// (key, value) to write. With no line found the new one goes before the closing `---`.
fn front_edit(
    id: &str,
    text: &str,
    keys: &[&str],
    pick: impl Fn(Option<(&str, &str)>) -> (String, String),
) -> R<String> {
    let mut lines = text.split_inclusive('\n');
    if lines.next().map(str::trim_end) != Some("---") {
        return Err(unreadable(format!("ticket {id} has no front matter")));
    }
    let mut out = String::from("---\n");
    let mut done = false;
    let mut closed = false;
    for l in lines {
        if closed {
            out.push_str(l);
            continue;
        }
        if l.trim_end() == "---" {
            if !done {
                let (k, v) = pick(None);
                out.push_str(&format!("{k}: {v}\n"));
                done = true;
            }
            closed = true;
            out.push_str(l);
            continue;
        }
        let hit = if done {
            None
        } else {
            l.split_once(':').filter(|(k, _)| keys.contains(&k.trim()))
        };
        if let Some((k, v)) = hit {
            let (nk, nv) = pick(Some((k.trim(), v.trim())));
            let eol = &l[l.trim_end_matches(['\n', '\r']).len()..];
            out.push_str(&format!("{nk}: {nv}{eol}"));
            done = true;
        } else {
            out.push_str(l);
        }
    }
    if !closed {
        return Err(unreadable(format!(
            "ticket {id}: front matter is not closed"
        )));
    }
    Ok(out)
}

fn state_value(s: TicketState, key: &str, old: &str) -> String {
    let hyphen = if old.contains("in-progress") {
        true
    } else if old.contains("in_progress") {
        false
    } else {
        key == "status"
    };
    match (s, hyphen) {
        (TicketState::InProgress, true) => "in-progress".into(),
        (TicketState::Ready, _) => "todo".into(),
        _ => s.as_str().into(),
    }
}

/// Append a log entry under `## Log` (created at the end when missing; an existing section
/// gets the entry at its end, before the next `## ` heading).
fn add_log(text: &str, stamp: &str, entry: &str) -> String {
    let block = format!("\n### {stamp}\n{entry}\n");
    let mut pos = 0;
    let mut log_end: Option<usize> = None;
    let mut in_log = false;
    for l in text.split_inclusive('\n') {
        let t = l.trim_end();
        if in_log && t.starts_with("## ") {
            log_end = Some(pos);
            in_log = false;
        }
        if t == "## Log" && log_end.is_none() {
            in_log = true;
        }
        pos += l.len();
    }
    if in_log {
        log_end = Some(text.len());
    }
    match log_end {
        Some(at) => {
            let mut head = text[..at].to_string();
            if !head.ends_with('\n') {
                head.push('\n');
            }
            format!("{head}{block}{}", &text[at..])
        }
        None => {
            let mut s = text.to_string();
            if !s.ends_with('\n') {
                s.push('\n');
            }
            format!("{s}\n## Log\n{block}")
        }
    }
}

impl LocalTracker {
    fn stamp(&self) -> String {
        self.clock
            .now()
            .to_zoned_datetime(jiff::tz::TimeZone::system())
            .strftime("%Y-%m-%d %H:%M:%S")
            .to_string()
    }

    /// Temp file in the same directory, then rename, so a reader never sees a half file.
    fn write(p: &Path, s: &str) -> R<()> {
        let name = p
            .file_name()
            .map(|n| n.to_string_lossy())
            .unwrap_or_default();
        let tmp = p.with_file_name(format!(".{name}.tmp{}", std::process::id()));
        std::fs::write(&tmp, s).map_err(|e| io(&tmp, e))?;
        std::fs::rename(&tmp, p).map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            io(p, e)
        })
    }
}

#[async_trait]
impl Tracker for LocalTracker {
    fn backend(&self) -> TrackerBackend {
        TrackerBackend::Local
    }

    async fn list_changed(&self, since: &Cursor) -> R<Changed> {
        let all = self.load_all()?;
        let after: Option<u128> = since.value.as_deref().and_then(|v| v.parse().ok());
        let max = all.iter().map(|(_, m)| *m).max();
        let tickets: Vec<Ticket> = all
            .into_iter()
            .filter(|(_, m)| after.is_none_or(|a| *m > a))
            .map(|(t, _)| t)
            .collect();
        let not_modified = after.is_some() && tickets.is_empty();
        let value = match (after, max) {
            (Some(a), Some(m)) => Some(a.max(m)),
            (a, m) => a.or(m),
        };
        Ok(Changed {
            tickets,
            cursor: Cursor {
                value: value.map(|v| v.to_string()),
                etag: None,
            },
            not_modified,
        })
    }

    async fn list(&self, state: Option<TicketState>) -> R<Vec<Ticket>> {
        Ok(self
            .load_all()?
            .into_iter()
            .map(|(t, _)| t)
            .filter(|t| state.is_none_or(|s| t.state == s))
            .collect())
    }

    async fn get(&self, id: &str) -> R<Ticket> {
        let (p, text) = self.read(id)?;
        parse(id, &p, &text, false)
    }

    /// A run-driven write never reopens a ticket the owner closed.
    async fn set_state(&self, id: &str, s: TicketState) -> R<()> {
        if !s.is_closed() && self.get(id).await?.state.is_closed() {
            return Ok(());
        }
        self.set_state_explicit(id, s).await
    }

    async fn set_state_explicit(&self, id: &str, s: TicketState) -> R<()> {
        let (p, text) = self.read(id)?;
        let edited = front_edit(id, &text, &["state", "status"], |found| match found {
            Some((k, old)) => (k.to_string(), state_value(s, k, old)),
            None => ("status".into(), state_value(s, "status", "")),
        })?;
        let logged = add_log(&edited, &self.stamp(), &format!("status -> {}", s.as_str()));
        Self::write(&p, &logged)
    }

    async fn comment(&self, id: &str, text: &str) -> R<()> {
        let (p, cur) = self.read(id)?;
        Self::write(&p, &add_log(&cur, &self.stamp(), text))
    }

    async fn create(&self, t: NewTicket) -> R<Ticket> {
        for l in &t.labels {
            if l.contains([',', ']', '[', '\n', '\r']) {
                return Err(err(format!("invalid label {l:?}")));
            }
        }
        if t.title.contains(['\n', '\r']) {
            return Err(err("title must be a single line"));
        }
        std::fs::create_dir_all(&self.dir).map_err(|e| io(&self.dir, e))?;
        if let Some(k) = &t.kind
            && (k.is_empty() || k.contains([',', ']', '[', '\n', '\r']))
        {
            return Err(err(format!("invalid type {k:?}")));
        }
        let labels = &t.labels;
        let mut extra = String::new();
        if let Some(k) = &t.kind {
            extra.push_str(&format!("type: {k}\n"));
        }
        if let Some(n) = t.priority {
            extra.push_str(&format!("priority: {n}\n"));
        }
        // `create_new` is the claim: a concurrent creator that took the same number makes
        // this open fail with AlreadyExists, and the next number is tried.
        let pre = format!("{}-", self.prefix);
        let mut id = String::new();
        for _ in 0..200 {
            let next = self
                .md_files()?
                .iter()
                .filter_map(|p| {
                    let stem = p.file_stem()?.to_string_lossy().into_owned();
                    id_of(&stem).strip_prefix(&pre)?.parse::<u64>().ok()
                })
                .max()
                .unwrap_or(0)
                + 1;
            let cand = format!("{pre}{next}");
            let p = self.dir.join(format!("{cand}.md"));
            let text = format!(
                "---\nid: {cand}\ntitle: {}\nstatus: todo\n{extra}labels: [{}]\n---\n\n{}\n",
                t.title,
                labels.join(", "),
                t.body
            );
            use std::io::Write;
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&p)
            {
                Ok(mut f) => {
                    f.write_all(text.as_bytes()).map_err(|e| io(&p, e))?;
                    id = cand;
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(io(&p, e)),
            }
        }
        if id.is_empty() {
            return Err(err("could not allocate a ticket id"));
        }
        self.get(&id).await
    }

    async fn link_pr(&self, id: &str, url: &str) -> R<()> {
        if url.contains(['\n', '\r']) {
            return Err(err("pr url must be a single line"));
        }
        let (p, text) = self.read(id)?;
        let edited = front_edit(id, &text, &["pr"], |_| ("pr".into(), url.to_string()))?;
        Self::write(&p, &edited)
    }

    fn url(&self, id: &str) -> String {
        match self.find(id) {
            Ok(p) => p.display().to_string(),
            Err(_) => self.dir.join(format!("{id}.md")).display().to_string(),
        }
    }
}
