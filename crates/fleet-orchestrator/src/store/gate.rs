//! Report gate, mirrored from the worker CLI so the server can recheck it: a worker
//! cannot reach review or done by hand-writing a spool entry or a raw RPC.

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use jiff::Timestamp;

/// Most bytes read of a report; a longer one gives its head and its tail.
const READ_MAX: u64 = 4 << 20;

/// The bytes of a report. Only a regular file is read: no symlink is followed and a FIFO does
/// not block the caller.
pub fn read_report(path: &Path) -> Option<Vec<u8>> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let meta = file.metadata().ok().filter(|m| m.is_file())?;
    let mut out = Vec::new();
    if meta.len() <= READ_MAX {
        file.take(READ_MAX).read_to_end(&mut out).ok()?;
    } else {
        (&mut file).take(READ_MAX / 2).read_to_end(&mut out).ok()?;
        file.seek(SeekFrom::End(-((READ_MAX / 2) as i64))).ok()?;
        file.take(READ_MAX / 2).read_to_end(&mut out).ok()?;
    }
    Some(out)
}

/// True when `text` holds a backtick-quoted command on one line: `` `[^`\s][^`]*` ``.
pub fn has_backtick_command(text: &str) -> bool {
    text.lines().any(|line| {
        let b = line.as_bytes();
        (0..b.len().saturating_sub(1)).any(|i| {
            b[i] == b'`'
                && b[i + 1] != b'`'
                && !b[i + 1].is_ascii_whitespace()
                && b[i + 1..].contains(&b'`')
        })
    })
}

/// `$run_dir/report.md` must exist, be non-empty, be at least as new as this launch and
/// quote at least one command. The error text is the CLI's.
pub fn report_gate(run_dir: &Path, launch_started: Timestamp) -> Result<(), String> {
    let rp = run_dir.join("report.md");
    let meta = std::fs::symlink_metadata(&rp).ok();
    if meta.as_ref().is_some_and(|m| m.is_symlink()) {
        return Err(format!("{} is a link, write a regular file", rp.display()));
    }
    let meta = meta.filter(|m| m.is_file() && m.len() > 0);
    let Some(meta) = meta else {
        return Err(format!(
            "{} is missing or empty. Write it first (Result, Branch/PR, Acceptance checks with `command` -> result each, Files changed, Open issues)",
            rp.display()
        ));
    };
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| Timestamp::try_from(t).ok());
    if let Some(mtime) = mtime
        && mtime < launch_started
    {
        return Err(format!(
            "{} is older than this launch ({launch_started}): it is a previous launch's report. Rewrite it for this launch",
            rp.display()
        ));
    }
    let text = read_report(&rp)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default();
    if !has_backtick_command(&text) {
        return Err(format!(
            "{} has no backtick-quoted command. Every acceptance check needs the `command` you ran and its result",
            rp.display()
        ));
    }
    Ok(())
}
