//! Read-only access to the bash fleet home: small parsers shared by the importers.

use std::path::{Path, PathBuf};

use jiff::civil::DateTime;
use jiff::tz::TimeZone;

pub(crate) fn read_json(p: &Path) -> Option<serde_json::Value> {
    serde_json::from_str(&std::fs::read_to_string(p).ok()?).ok()
}

/// `YYYY-MM-DD HH:MM:SS` in local time, as the bash fleet wrote it, to unix seconds.
pub(crate) fn parse_local(s: &str) -> Option<i64> {
    let dt: DateTime = s.trim().replacen(' ', "T", 1).parse().ok()?;
    let z = TimeZone::system()
        .to_ambiguous_zoned_datetime(dt)
        .compatible()
        .ok()?;
    Some(z.timestamp().as_second())
}

pub(crate) fn sha1_hex(s: &str) -> String {
    sha1_smol::Sha1::from(s.as_bytes()).digest().to_string()
}

pub(crate) fn str_of<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    v.get(key)?.as_str()
}

/// A non-empty string field.
pub(crate) fn nonempty(v: &serde_json::Value, key: &str) -> Option<String> {
    str_of(v, key)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// A bash watcher of `project` is alive (its pid file names a live `fleet watch`).
pub(crate) fn watch_alive(home: &Path, project: &str) -> bool {
    let file = home.join("runs").join(project).join(".watch/pid");
    let Ok(text) = std::fs::read_to_string(file) else {
        return false;
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return false;
    };
    pid != 0 && crate::adopt::alive(pid) && crate::adopt::is_fleet_watch(pid)
}

/// Directory entries sorted by name (unreadable directory: empty).
pub(crate) fn sorted_entries(dir: &Path) -> Vec<(String, PathBuf)> {
    let mut v: Vec<(String, PathBuf)> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}
