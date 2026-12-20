//! Local folder tracker: `<dir>/<ID>.md` with flat front matter between `---` lines.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::clock::{Clock, SystemClock};

use super::{Ticket, TicketState, Tracker};
use crate::project::validate_ticket;
use crate::{Error, Result};

pub struct LocalTracker {
    dir: PathBuf,
    clock: Arc<dyn Clock>,
}

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn io(path: &Path, e: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source: e,
    }
}

impl LocalTracker {
    pub fn new(dir: PathBuf) -> LocalTracker {
        LocalTracker::with_clock(dir, Arc::new(SystemClock))
    }

    pub fn with_clock(dir: PathBuf, clock: Arc<dyn Clock>) -> LocalTracker {
        LocalTracker { dir, clock }
    }

    fn path(&self, id: &str) -> Result<PathBuf> {
        validate_ticket(id)?;
        Ok(self.dir.join(format!("{id}.md")))
    }

    fn read(&self, id: &str) -> Result<(PathBuf, String)> {
        let p = self.path(id)?;
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok((p, s)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(err(format!(
                "ticket {id} not found in {}",
                self.dir.display()
            ))),
            Err(e) => Err(io(&p, e)),
        }
    }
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

fn parse(stem: &str, text: &str) -> Result<Ticket> {
    let mut t = Ticket {
        id: stem.to_string(),
        title: stem.to_string(),
        state: TicketState::Todo,
        labels: Vec::new(),
        body: text.to_string(),
    };
    let Some((fm, body)) = split(text) else {
        return Ok(t);
    };
    t.body = body.strip_prefix('\n').unwrap_or(body).to_string();
    for l in fm {
        let Some((k, v)) = l.split_once(':') else {
            continue;
        };
        let v = v.trim();
        match k.trim() {
            // the file name is the id: a differing `id:` line is ignored
            "title" => t.title = v.trim_matches('"').to_string(),
            "state" => {
                t.state = TicketState::parse(v)
                    .ok_or_else(|| err(format!("ticket {stem}: unknown state {v:?}")))?
            }
            "labels" => t.labels = parse_labels(v),
            _ => {}
        }
    }
    Ok(t)
}

impl Tracker for LocalTracker {
    fn list_ready(&self, exclude: &BTreeSet<String>) -> Result<Vec<Ticket>> {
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
        let mut out = Vec::new();
        for p in paths {
            let stem = p
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            if let Err(e) = validate_ticket(&stem) {
                tracing::warn!(file = %p.display(), error = %e, "skipping ticket with a bad file name");
                continue;
            }
            if exclude.contains(&stem) {
                continue;
            }
            let t = match std::fs::read_to_string(&p)
                .map_err(|e| io(&p, e))
                .and_then(|text| parse(&stem, &text))
            {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!(file = %p.display(), error = %e, "skipping unreadable ticket");
                    continue;
                }
            };
            let ready = t.state == TicketState::Ready
                || (t.state == TicketState::Todo && t.labels.iter().any(|l| l == "fleet"));
            if ready {
                out.push(t);
            }
        }
        Ok(out)
    }

    fn get(&self, id: &str) -> Result<Ticket> {
        let (_, text) = self.read(id)?;
        parse(id, &text)
    }

    fn set_state(&self, id: &str, s: TicketState) -> Result<()> {
        self.set_front(id, "state", s.as_str())
    }

    fn comment(&self, id: &str, text: &str) -> Result<()> {
        use std::io::Write;
        let (p, _) = self.read(id)?;
        let now = self
            .clock
            .now()
            .to_zoned_datetime(jiff::tz::TimeZone::system())
            .strftime("%Y-%m-%d %H:%M");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&p)
            .map_err(|e| io(&p, e))?;
        write!(f, "\n## Comment {now}\n{text}\n").map_err(|e| io(&p, e))
    }

    fn create(&self, title: &str, body: &str, labels: &[String]) -> Result<Ticket> {
        for l in labels {
            if l.contains([',', ']', '[', '\n', '\r']) {
                return Err(err(format!("invalid label {l:?}")));
            }
        }
        std::fs::create_dir_all(&self.dir).map_err(|e| io(&self.dir, e))?;
        if title.contains(['\n', '\r']) {
            return Err(err("title must be a single line"));
        }
        // `create_new` is the claim: a concurrent creator that took the same number makes
        // this open fail with AlreadyExists, and the next number is tried.
        let mut id = String::new();
        for _ in 0..200 {
            let next = std::fs::read_dir(&self.dir)
                .map_err(|e| io(&self.dir, e))?
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    name.strip_suffix(".md")?
                        .strip_prefix("T-")?
                        .parse::<u64>()
                        .ok()
                })
                .max()
                .unwrap_or(0)
                + 1;
            let cand = format!("T-{next}");
            let p = self.path(&cand)?;
            let text = format!(
                "---\nid: {cand}\ntitle: {title}\nstate: todo\nlabels: [{}]\n---\n\n{body}\n",
                labels.join(", ")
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
        self.get(&id)
    }

    fn link_pr(&self, id: &str, url: &str) -> Result<()> {
        if url.contains(['\n', '\r']) {
            return Err(err("pr url must be a single line"));
        }
        self.set_front(id, "pr", url)
    }
}

impl LocalTracker {
    /// Rewrite (or add) one `key: value` front matter line, leaving every other byte alone.
    fn set_front(&self, id: &str, key: &str, value: &str) -> Result<()> {
        let (p, text) = self.read(id)?;
        let mut lines = text.split_inclusive('\n');
        if lines.next().map(str::trim_end) != Some("---") {
            return Err(err(format!("ticket {id} has no front matter")));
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
                    out.push_str(&format!("{key}: {value}\n"));
                    done = true;
                }
                closed = true;
                out.push_str(l);
            } else if !done && l.split_once(':').is_some_and(|(k, _)| k.trim() == key) {
                let eol = &l[l.trim_end_matches(['\n', '\r']).len()..];
                out.push_str(&format!("{key}: {value}{eol}"));
                done = true;
            } else {
                out.push_str(l);
            }
        }
        if !closed {
            return Err(err(format!("ticket {id}: front matter is not closed")));
        }
        std::fs::write(&p, out).map_err(|e| io(&p, e))
    }
}
