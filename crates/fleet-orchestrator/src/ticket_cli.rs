//! Output formats of `fleet ticket` and `fleet tracker`, bash-compatible.

use crate::protocol::{TicketView, TrackerStatusView};

/// `ticket list` row: `%-8s %-12s %s`, with the bash `in-progress` spelling.
pub fn list_line(t: &TicketView) -> String {
    format!("{:<8} {:<12} {}", t.id, t.state.replace('_', "-"), t.title)
}

/// `ticket get`: `# <url>` then the body.
pub fn get_text(t: &TicketView) -> String {
    format!("# {}\n{}", t.url, t.body)
}

/// `ticket ready` row: `ID<TAB>TITLE<TAB>URL`.
pub fn ready_line(t: &TicketView) -> String {
    format!("{}\t{}\t{}", t.id, t.title, t.url)
}

/// `ticket new` output: `<ID> <url>`.
pub fn new_line(t: &TicketView) -> String {
    format!("{} {}", t.id, t.url)
}

fn age(secs: i64) -> String {
    match secs.max(0) {
        s if s < 60 => format!("{s}s"),
        s if s < 3600 => format!("{}m", s / 60),
        s if s < 86_400 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86_400),
    }
}

/// `tracker status` line for one project.
pub fn status_line(v: &TrackerStatusView, now: i64) -> String {
    let head = format!("{} {}", v.project, v.backend);
    match (&v.last_err, v.last_ok) {
        (Some(e), _) => format!("{head} error: {e}, outbox {}", v.outbox),
        (None, Some(ok)) => format!("{head} ok {} ago, outbox {}", age(now - ok), v.outbox),
        (None, None) => format!("{head} never synced, outbox {}", v.outbox),
    }
}
