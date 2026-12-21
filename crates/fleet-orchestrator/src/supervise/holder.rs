//! `holder_stalled`: a run waits on a build slot whose holder run has gone quiet.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Mutex;

use crate::store::RunRow;

/// A command that waits for a build slot: the build-lock wrapper.
pub fn is_slot_wait(tool_cmd: &str) -> bool {
    let words: Vec<&str> = tool_cmd.split_whitespace().collect();
    words
        .iter()
        .any(|w| w.rsplit('/').next() == Some("buildlock"))
        || words.windows(2).any(|w| {
            w[0].rsplit('/')
                .next()
                .is_some_and(|b| b.starts_with("fleet"))
                && w[1] == "lock"
        })
}

/// The run's `tool` marker, `<secs> <command>`: when the tool call started and its command
/// (empty when the marker has none). `None` when there is no marker or its stamp is not a
/// number. The one parser behind liveness and the slot-wait check.
pub fn tool_marker(run_dir: &Path) -> Option<(i64, String)> {
    let text = std::fs::read_to_string(run_dir.join("tool")).ok()?;
    parse_tool_marker(&text)
}

fn parse_tool_marker(text: &str) -> Option<(i64, String)> {
    let text = text.trim_start();
    let (secs, cmd) = text.split_once(char::is_whitespace).unwrap_or((text, ""));
    Some((secs.parse().ok()?, cmd.trim().to_owned()))
}

/// The command of the run's `tool` marker.
pub fn tool_command(run_dir: &Path) -> Option<String> {
    tool_marker(run_dir).map(|(_, c)| c)
}

/// Stall windows already reported: `(waiter, holder)` pairs, dropped when the holder is
/// active again.
#[derive(Debug, Default)]
pub struct Windows {
    seen: Mutex<HashSet<(i64, i64)>>,
}

impl Windows {
    /// True the first time this waiter sees this holder quiet in the current window.
    pub fn first(&self, waiter: &RunRow, holder: &RunRow) -> bool {
        self.seen
            .lock()
            .expect("holder windows lock")
            .insert((waiter.id, holder.id))
    }

    /// The holder is active (or gone): its window is over.
    pub fn end(&self, holder: i64) {
        self.seen
            .lock()
            .expect("holder windows lock")
            .retain(|(_, h)| *h != holder);
    }

    /// Drop the windows of runs that are no longer open (as waiter or holder).
    pub fn retain_open(&self, open: &HashSet<i64>) {
        self.seen
            .lock()
            .expect("holder windows lock")
            .retain(|(w, h)| open.contains(w) && open.contains(h));
    }

    /// How many windows are tracked.
    pub fn len(&self) -> usize {
        self.seen.lock().expect("holder windows lock").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_parser_reads_stamp_and_command() {
        assert_eq!(
            parse_tool_marker("1700 fleet lock cargo test\n"),
            Some((1700, "fleet lock cargo test".into()))
        );
        assert_eq!(parse_tool_marker("1700"), Some((1700, String::new())));
        assert_eq!(parse_tool_marker("soon cargo"), None);
        assert_eq!(parse_tool_marker(""), None);
    }

    #[test]
    fn marker_file_feeds_both_readers() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(tool_marker(d.path()), None);
        std::fs::write(d.path().join("tool"), "42 buildlock cargo build").unwrap();
        assert_eq!(tool_marker(d.path()).map(|m| m.0), Some(42));
        assert_eq!(
            tool_command(d.path()).as_deref(),
            Some("buildlock cargo build")
        );
    }

    #[test]
    fn windows_of_closed_runs_are_dropped() {
        let w = Windows::default();
        w.seen.lock().unwrap().extend([(1, 2), (3, 2), (1, 9)]);
        w.retain_open(&HashSet::from([1, 2]));
        assert_eq!(w.len(), 1);
    }
}
