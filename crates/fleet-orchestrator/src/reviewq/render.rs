//! The rendered owner view of the review queue (`REVIEW.md`), same layout as the bash tool.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};

use jiff::Timestamp;

use crate::paths::Paths;
use crate::store::{ReviewItem, ReviewState};

const HISTORY: usize = 30;

fn stamp(secs: i64) -> String {
    Timestamp::from_second(secs)
        .map(|t| t.strftime("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default()
}

fn by_project<'a>(items: &[&'a ReviewItem]) -> BTreeMap<&'a str, Vec<&'a ReviewItem>> {
    let mut m: BTreeMap<&str, Vec<&ReviewItem>> = BTreeMap::new();
    for i in items {
        m.entry(i.project.as_str()).or_default().push(i);
    }
    for v in m.values_mut() {
        v.sort_by_key(|i| i.id);
    }
    m
}

/// The queue as markdown. Times are UTC.
pub fn render(items: &[ReviewItem], now: Timestamp) -> String {
    let mut o = String::new();
    let bin = crate::BIN_NAME;
    let _ = write!(
        o,
        "# Review queue\n\nUpdated {} UTC. **Pending** waits for you. **FYI** is work the fleet finished on its own: read, then mark seen.\n\
         Commands: `{bin} review ls`, `{bin} review done '#n' [note]`, `{bin} review changes '#n' 'note'`, `{bin} review seen '#n'|--all`.\n\n",
        stamp(now.as_second())
    );
    let open: Vec<&ReviewItem> = items
        .iter()
        .filter(|i| matches!(i.state, ReviewState::Pending | ReviewState::Changes))
        .collect();
    o.push_str("## Pending\n\n");
    for (p, v) in by_project(&open) {
        let _ = write!(o, "### {p}\n\n");
        for i in v {
            let _ = write!(
                o,
                "- [ ] #{} **{}** {} [{}]({}) - added {}",
                i.id,
                i.ticket,
                i.title,
                i.kind.as_str(),
                i.url,
                stamp(i.created_at)
            );
            if i.state == ReviewState::Changes {
                let _ = write!(o, " - **CHANGES ASKED:** {}", i.review_note);
            }
            o.push('\n');
            if !i.note.is_empty() {
                let _ = writeln!(o, "      {}", i.note);
            }
        }
        o.push('\n');
    }
    let fyi: Vec<&ReviewItem> = items
        .iter()
        .filter(|i| i.state == ReviewState::Fyi)
        .collect();
    o.push_str("## Done by the fleet, not read yet (FYI)\n\n");
    for (p, v) in by_project(&fyi) {
        let _ = write!(o, "### {p}\n\n");
        for i in v {
            let _ = writeln!(
                o,
                "- #{} **{}** {} [{}]({}) - {}",
                i.id,
                i.ticket,
                i.title,
                i.kind.as_str(),
                i.url,
                stamp(i.created_at)
            );
            if !i.note.is_empty() {
                let _ = writeln!(o, "      {}", i.note);
            }
        }
        o.push('\n');
    }
    let mut hist: Vec<&ReviewItem> = items
        .iter()
        .filter(|i| {
            !matches!(
                i.state,
                ReviewState::Pending | ReviewState::Changes | ReviewState::Fyi
            )
        })
        .collect();
    hist.sort_by_key(|i| std::cmp::Reverse((i.updated_at, i.id)));
    o.push_str("## History (last 30)\n\n");
    for i in hist.into_iter().take(HISTORY) {
        let _ = write!(
            o,
            "- [x] #{} {} **{}** {} [{}]({}) - {} {}",
            i.id,
            i.project,
            i.ticket,
            i.title,
            i.kind.as_str(),
            i.url,
            i.state.as_str(),
            stamp(i.updated_at)
        );
        if !i.review_note.is_empty() {
            let _ = write!(o, ": {}", i.review_note);
        }
        o.push('\n');
    }
    o
}

/// Render to `paths.review_md` through a temp file and a rename.
pub fn write(paths: &Paths, items: &[ReviewItem], now: Timestamp) -> io::Result<PathBuf> {
    write_to(&paths.review_md, items, now)?;
    Ok(paths.review_md.clone())
}

pub(crate) fn write_to(path: &Path, items: &[ReviewItem], now: Timestamp) -> io::Result<()> {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp = path.with_extension(format!(
        "md.{}.{}.tmp",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let r = std::fs::write(&tmp, render(items, now)).and_then(|()| std::fs::rename(&tmp, path));
    if r.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    r
}
