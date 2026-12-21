//! Runtime hooks: heartbeat (`hook beat`), program status (`hook status`) and tab badges.
//!
//! The heartbeat is a plain file: `<run_dir>/beat` exists and its mtime is the last beat.
//! `<run_dir>/tool` holds `<unix secs> <first 200 chars of the tool command>` while a tool runs.
//! Hooks never block the runtime: every failure is swallowed by the callers.

use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::dash::osc::{OscRecord, osc7501};
use crate::guard::sh_quote;
use crate::paths::Paths;
use crate::protocol::HookStatusParams;
use crate::spool::SpoolOp;
use crate::worker;

const TOOL_MAX: usize = 200;
/// Under the 2 s hard cap for hook commands, leaving room for process start and the spool append.
pub const STATUS_TIMEOUT: Duration = Duration::from_millis(1500);

fn hook_cmd(fleet_bin: &Path, run_dir: &Path, sub: &str) -> Value {
    json!({"type": "command", "command": format!(
        "'{}' hook {sub} --run '{}'",
        sh_quote(&fleet_bin.display().to_string()),
        sh_quote(&run_dir.display().to_string())
    )})
}

/// Claude blocks a tool call on exit 2 only; any other failure lets it run. So the guard command
/// turns a missing or crashing binary into a deny.
const GUARD_FAIL_CLOSED: &str = r#" || { s=$?; [ "$s" -eq 2 ] || echo "fleet-guard: blocked: the guard did not run (exit $s), so the command is denied" >&2; exit 2; }"#;

/// The `hooks` object of a run's `settings.json`. The guard stays first under `PreToolUse`.
pub fn settings_hooks(fleet_bin: &Path, run_dir: &Path) -> Value {
    let entry = |matcher: Option<&str>, sub: &str| {
        let mut e = json!({"hooks": [hook_cmd(fleet_bin, run_dir, sub)]});
        if sub == "guard" {
            let cmd = e["hooks"][0]["command"].as_str().unwrap_or_default();
            e["hooks"][0]["command"] = json!(format!("{cmd}{GUARD_FAIL_CLOSED}"));
        }
        if let Some(m) = matcher {
            e["matcher"] = json!(m);
        }
        e
    };
    json!({
        "PreToolUse": [entry(Some("Bash"), "guard"), entry(Some("*"), "beat --pre")],
        "PostToolUse": [entry(Some("*"), "beat")],
        "PostToolUseFailure": [entry(Some("*"), "beat")],
        "SessionStart": [entry(None, "status")],
        "Notification": [entry(None, "status")],
        "Stop": [entry(None, "status")],
        "StopFailure": [entry(None, "status")],
        "SessionEnd": [entry(None, "status")],
    })
}

/// Touch `<run_dir>/beat` only (the guard hook uses this: it must not race the `tool` marker).
pub fn touch(run_dir: &Path, now: SystemTime) -> io::Result<()> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(run_dir.join("beat"))?;
    f.set_modified(now)
}

/// Touch `<run_dir>/beat` (mtime = `now`). With `pre` write `<run_dir>/tool`, otherwise remove it.
pub fn beat(run_dir: &Path, pre: Option<&str>, now: SystemTime) -> io::Result<()> {
    touch(run_dir, now)?;
    let tool = run_dir.join("tool");
    match pre {
        Some(cmd) => {
            let secs = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
            let cmd: String = crate::redact::redact(cmd).chars().take(TOOL_MAX).collect();
            std::fs::write(tool, format!("{secs} {cmd}"))
        }
        None => match std::fs::remove_file(tool) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        },
    }
}

/// Tool command from a `PreToolUse` payload (empty when absent or unparsable).
pub fn tool_command(stdin: &str) -> String {
    serde_json::from_str::<Value>(stdin)
        .ok()
        .and_then(|v| v["tool_input"]["command"].as_str().map(str::to_string))
        .unwrap_or_default()
}

type Mapped = (String, Option<String>, Option<String>);

/// Hook event to `(state, kind, msg)`; events that carry no status give `None`.
pub fn map_status(hook: &Value) -> Option<Mapped> {
    let s = |k: &str| hook[k].as_str().filter(|v| !v.is_empty()).map(String::from);
    let m = |state: &str, kind: &str| Some((state.to_string(), Some(kind.to_string()), None));
    match hook["hook_event_name"].as_str()? {
        "SessionStart" => m("working", "session_start"),
        "Stop" => m("idle", "turn_ended"),
        "SessionEnd" => m("idle", "session_end"),
        "Notification" => match hook["notification_type"].as_str()? {
            "idle_prompt" => m("idle", "idle_prompt"),
            "permission_prompt" => m("blocked", "permission"),
            t if t.starts_with("elicitation_") => m("blocked", "elicitation"),
            _ => None,
        },
        "StopFailure" => {
            let details = s("error_details");
            let kind = match s("error") {
                Some(k) if k != "unknown" => k,
                // no usable kind: the text decides
                _ => details.as_deref().map_or_else(
                    || "unknown".to_owned(),
                    |t| crate::classify::classify_text(t).kind().to_owned(),
                ),
            };
            Some(("error".to_string(), Some(kind), details))
        }
        _ => None,
    }
}

/// OSC 7501 badge for a program status. `idle` with kind `review` is a run waiting in review;
/// any other `idle` clears the badge.
pub fn badge(state: &str, kind: Option<&str>, ticket: &str) -> Option<String> {
    badge_for(state, kind, ticket, ticket)
}

/// [`badge`] with an explicit record id (`<6hex>.<ticket>`, see [`run_identity`]) and title.
pub fn badge_for(state: &str, kind: Option<&str>, id: &str, title: &str) -> Option<String> {
    let (st, k): (&'static str, Option<&'static str>) = match (state, kind) {
        ("working", _) => ("running", None),
        ("blocked", Some("question")) => ("blocked", Some("question")),
        ("blocked", _) => ("blocked", None),
        ("idle", Some("review")) => ("done", Some("review")),
        ("idle", _) => ("clear", None),
        ("error", _) => ("failed", None),
        _ => return None,
    };
    Some(osc7501(&OscRecord::new(id, st, k, title, "")))
}

/// Who a run dir (`<runs>/<project>/<ticket>/<kind>-<n>`) belongs to: `(badge id, ticket)`.
/// `ticket_env` (from `FLEET_TICKET`) wins over the directory name.
pub fn run_identity(run_dir: &Path, ticket_env: &str) -> (String, String) {
    let name = |p: Option<&Path>| {
        p.and_then(Path::file_name)
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    let leaf = name(Some(run_dir));
    let kind = match leaf.rsplit_once('-') {
        Some((k, n)) if n.chars().all(|c| c.is_ascii_digit()) => k.to_string(),
        _ => "work".to_string(),
    };
    let ticket_dir = run_dir.parent();
    let ticket = if ticket_env.is_empty() {
        name(ticket_dir)
    } else {
        ticket_env.to_string()
    };
    let project = name(ticket_dir.and_then(Path::parent));
    (crate::dash::osc::run_id(&project, &kind, &ticket), ticket)
}

/// First line of `<run>/status` (the worker word), if any.
fn worker_word(run_dir: &Path) -> Option<String> {
    std::fs::read_to_string(run_dir.join("status"))
        .ok()
        .and_then(|t| t.lines().next().map(|l| l.trim().to_string()))
}

/// Send one status (live within the timeout, else spooled) and return the badge line to print
/// (empty when the badge is unchanged).
pub(crate) fn report(
    paths: &Paths,
    run_dir: &Path,
    launch_id: &str,
    ticket_env: &str,
    mapped: Mapped,
) -> String {
    let (state, kind, msg) = mapped;
    let msg = msg.map(|m| crate::redact::redact(&m));
    let mut entry = worker::new_entry(
        SpoolOp::Status(HookStatusParams {
            run_dir: run_dir.to_string_lossy().into_owned(),
            launch_id: launch_id.to_string(),
            state: state.clone(),
            kind: kind.clone(),
            msg,
            entry: String::new(),
        }),
        jiff::Timestamp::now(),
    );
    // The entry id travels twice (spool uuid and the params `entry`); keep them equal.
    if let SpoolOp::Status(p) = &mut entry.op {
        p.entry = entry.uuid.to_string();
    }
    let _ = worker::submit_within(paths, entry, STATUS_TIMEOUT);
    // An idle turn end keeps what the worker asked for: review, or a question for the owner.
    let (badge_state, badge_kind) = match (state.as_str(), worker_word(run_dir).as_deref()) {
        ("idle", Some("review" | "done")) => ("idle", Some("review")),
        ("idle", Some("blocked")) => ("blocked", Some("question")),
        _ => (state.as_str(), kind.as_deref()),
    };
    let (id, ticket) = run_identity(run_dir, ticket_env);
    let Some(seq) = badge_for(badge_state, badge_kind, &id, &ticket) else {
        return String::new();
    };
    let file = run_dir.join("badge");
    if std::fs::read_to_string(&file).ok().as_deref() == Some(seq.as_str()) {
        return String::new();
    }
    // Claude Code ignores `terminalSequence` on most hooks, so also write it to the tty directly.
    // A failed write leaves the dedupe file alone, so the next hook retries the badge.
    if write_badge_tty(&seq) == TtyWrite::Done {
        let _ = std::fs::write(&file, &seq);
    }
    format!("{}\n", json!({"terminalSequence": seq}))
}

/// Total time the tty lookup and write may take; the hook must not stall.
const TTY_BUDGET: Duration = Duration::from_millis(200);
/// Most ancestors the tty walk visits.
const TTY_HOPS: usize = 8;

/// What happened to the direct badge write.
#[derive(Debug, PartialEq, Eq)]
enum TtyWrite {
    /// Written, or there is no tty to write to (retrying would never help).
    Done,
    /// A tty exists but the write failed or timed out: retry on the next hook.
    Failed,
}

/// Write the badge OSC in one `write()` to the controlling tty, else to the tty of the nearest
/// ancestor that has one. `FLEET_BADGE_TTY` names a path to append to instead (tests).
///
/// The sequence can interleave with claude's own output on that tty; this is accepted, the
/// terminal consumes the OSC whole because it is a single write.
fn write_badge_tty(seq: &str) -> TtyWrite {
    use std::os::unix::fs::OpenOptionsExt;
    let deadline = std::time::Instant::now() + TTY_BUDGET;
    let open = |path: &Path, create: bool| {
        let mut o = std::fs::OpenOptions::new();
        o.write(true).custom_flags(libc::O_NONBLOCK);
        if create {
            o.append(true).create(true);
        }
        o.open(path)
    };
    let put = |path: &Path, create: bool| match open(path, create) {
        Ok(mut f) => match std::io::Write::write(&mut f, seq.as_bytes()) {
            Ok(n) if n == seq.len() => TtyWrite::Done,
            // short write, EAGAIN (WouldBlock) or any other error: skip, retry on the next hook
            _ => TtyWrite::Failed,
        },
        Err(_) => TtyWrite::Failed,
    };
    if let Some(p) = std::env::var_os("FLEET_BADGE_TTY") {
        return put(Path::new(&p), true);
    }
    // the hook shares claude's session, so its own controlling tty is the right one
    if let Ok(mut f) = open(Path::new("/dev/tty"), false) {
        return match std::io::Write::write(&mut f, seq.as_bytes()) {
            Ok(n) if n == seq.len() => TtyWrite::Done,
            _ => TtyWrite::Failed,
        };
    }
    // SAFETY: getppid has no preconditions and cannot fail.
    let start = unsafe { libc::getppid() } as u32;
    match walk_ancestors(start, TTY_HOPS, |pid| ps_hop(pid, deadline)) {
        Some(tty) => put(&Path::new("/dev").join(tty), false),
        None if std::time::Instant::now() >= deadline => TtyWrite::Failed,
        None => TtyWrite::Done,
    }
}

/// `ps -o ppid=,tty= -p <pid>` output: the parent pid and the tty name, if parseable.
fn parse_hop(out: &str) -> Option<(u32, String)> {
    let mut it = out.split_whitespace();
    let ppid = it.next()?.parse().ok()?;
    Some((ppid, it.next().unwrap_or("").to_string()))
}

/// A tty name worth writing to (`ps` prints `??`, `?`, `-` or nothing for none).
fn tty_usable(tty: &str) -> bool {
    !matches!(tty, "" | "??" | "?" | "-")
}

/// The first usable tty from `start` upward, at most `hops` processes. `lookup` maps a pid to
/// its (parent pid, tty).
fn walk_ancestors(
    start: u32,
    hops: usize,
    mut lookup: impl FnMut(u32) -> Option<(u32, String)>,
) -> Option<String> {
    let mut pid = start;
    for _ in 0..hops {
        if pid <= 1 {
            return None;
        }
        let (ppid, tty) = lookup(pid)?;
        if tty_usable(&tty) {
            return Some(tty);
        }
        pid = ppid;
    }
    None
}

/// One `ps` call for one pid, within the shared deadline.
fn ps_hop(pid: u32, deadline: std::time::Instant) -> Option<(u32, String)> {
    use std::process::{Command, Stdio};
    let left = deadline.checked_duration_since(std::time::Instant::now())?;
    let mut child = Command::new("/bin/ps")
        .args(["-o", "ppid=,tty=", "-p", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    // read on a thread so the deadline also covers a stuck pipe
    let mut out = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = std::io::Read::read_to_string(&mut out, &mut buf);
        let _ = tx.send(buf);
    });
    let text = match rx.recv_timeout(left) {
        Ok(t) => t,
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
    };
    let _ = child.wait();
    parse_hop(&text)
}

/// The `hook status` flow. Returns what to print on stdout (empty for nothing). Never fails.
pub fn run_status(
    paths: &Paths,
    run_dir: &Path,
    launch_id: &str,
    ticket_env: &str,
    stdin: &str,
) -> String {
    let Some(mapped) = serde_json::from_str::<Value>(stdin)
        .ok()
        .and_then(|h| map_status(&h))
    else {
        return String::new();
    };
    report(paths, run_dir, launch_id, ticket_env, mapped)
}

/// A tool call proves the agent is working: when the badge is not already `running` (one small
/// file read), report `working`. The socket is only touched on a transition.
pub fn resume_working(paths: &Paths, run_dir: &Path, launch_id: &str, ticket_env: &str) -> String {
    if !run_dir.is_dir() {
        return String::new();
    }
    let (id, ticket) = run_identity(run_dir, ticket_env);
    let running = badge_for("working", None, &id, &ticket);
    let current = std::fs::read_to_string(run_dir.join("badge")).ok();
    if running.is_some() && current == running {
        return String::new();
    }
    report(
        paths,
        run_dir,
        launch_id,
        ticket_env,
        ("working".into(), Some("tool".into()), None),
    )
}

#[cfg(test)]
mod tty_tests {
    use super::*;

    #[test]
    fn parse_hop_reads_ppid_and_tty() {
        assert_eq!(parse_hop("  412 ttys010\n"), Some((412, "ttys010".into())));
        assert_eq!(parse_hop(" 1 ??\n"), Some((1, "??".into())));
        assert_eq!(parse_hop("77\n"), Some((77, String::new())));
        assert_eq!(parse_hop(""), None);
        assert_eq!(parse_hop("abc ttys1"), None);
    }

    #[test]
    fn tty_filter() {
        for bad in ["", "??", "?", "-"] {
            assert!(!tty_usable(bad), "{bad}");
        }
        assert!(tty_usable("ttys010"));
    }

    #[test]
    fn walk_finds_nearest_tty() {
        // 50 -> 40 -> 30 (tty)
        let got = walk_ancestors(50, 8, |p| match p {
            50 => Some((40, "??".into())),
            40 => Some((30, "??".into())),
            30 => Some((20, "ttys3".into())),
            _ => None,
        });
        assert_eq!(got.as_deref(), Some("ttys3"));
    }

    #[test]
    fn walk_is_capped_and_stops_at_init() {
        let mut calls = 0;
        // an endless chain without a tty: exactly 8 lookups
        let got = walk_ancestors(1000, 8, |p| {
            calls += 1;
            Some((p - 1, "??".into()))
        });
        assert_eq!((got, calls), (None, 8));
        // the tty sits on hop 9: not reached
        let got = walk_ancestors(1000, 8, |p| {
            Some((
                p - 1,
                if p == 992 {
                    "ttys9".into()
                } else {
                    "??".into()
                },
            ))
        });
        assert_eq!(got, None);
        // pid 1 ends the walk
        assert_eq!(walk_ancestors(1, 8, |_| panic!("no lookup")), None);
        // a failed lookup ends the walk
        assert_eq!(walk_ancestors(50, 8, |_| None), None);
    }
}
