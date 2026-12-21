//! `op` PATH shim: the worker's `PATH` starts with `<run_dir>/guardbin`, whose `op` runs the same
//! rules as the Claude hook (`check_op_argv`) before handing over to the real `op`.

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use super::{CLOSED_MARKER, check_op_argv_open, io_err, parse_allow, sh_quote};
use crate::error::Result;

const DENY_PREFIX: &str = "workers may not browse 1Password (";
const DENY_SUFFIX: &str = "). Use a known op:// reference";

/// Whether `inject` reads its template from stdin (last in-file absent or empty). Arguments the
/// parser rejects read nothing: `check_op_argv` denies them.
fn inject_from_stdin(argv: &[String]) -> bool {
    argv.get(1).map(String::as_str) == Some("inject")
        && super::inject_input(argv.get(2..).unwrap_or(&[])).is_ok_and(|i| i.stdin)
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
}

/// True when `real` is this binary or a `guardbin/op` script: exec'ing it would loop forever.
fn points_at_shim(real: &Path) -> bool {
    let Ok(canon) = real.canonicalize() else {
        return false;
    };
    if let Ok(me) = std::env::current_exe().and_then(|m| m.canonicalize())
        && me == canon
    {
        return true;
    }
    canon.file_name().is_some_and(|n| n == "op")
        && canon
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|d| d == "guardbin")
}

/// Entry point for `op` (argv0 dispatch or `op-shim`). `argv[0]` is `op`. Returns the exit code.
pub fn main(argv: Vec<String>) -> i32 {
    let Some(real) = std::env::var("FLEET_REAL_OP")
        .ok()
        .filter(|r| !r.is_empty())
    else {
        eprintln!("fleet: real op not set");
        return 127;
    };
    if !Path::new(&real).is_absolute() || points_at_shim(Path::new(&real)) {
        eprintln!("fleet: real op not set");
        return 127;
    }
    // An unset variable or a missing file is an empty list: every reference is denied. Only a
    // file without the closed marker and without prefixes (a run opened by 0.4.x) allows all.
    let (allow, closed) = std::env::var("FLEET_SECRETS_ALLOW")
        .ok()
        .filter(|p| !p.is_empty())
        .and_then(|p| std::fs::read_to_string(p).ok())
        .map(|t| parse_allow(&t))
        .unwrap_or((Vec::new(), true));
    let legacy_open = !closed && allow.is_empty();
    let env: Vec<(String, String)> = std::env::vars().collect();
    let stdin = if inject_from_stdin(&argv) {
        let mut buf = Vec::new();
        let _ = std::io::stdin().read_to_end(&mut buf);
        Some(buf)
    } else {
        None
    };
    // A named file the shim cannot read (missing, no permission, a directory) is denied: it
    // could hold any reference and op may still read it later.
    let unreadable = std::cell::RefCell::new(None::<PathBuf>);
    let read_file = |p: &Path| {
        let text = super::read_lossy(p);
        if text.is_none() {
            unreadable
                .borrow_mut()
                .get_or_insert_with(|| p.to_path_buf());
        }
        text
    };
    let sub = argv.get(1).map(String::as_str).unwrap_or("");
    let deny = |detail: &str| {
        eprintln!(
            "fleet: op {sub} is blocked for workers: no browsing 1Password ({detail}). Use a known op:// reference with op read/op run; ask the manager for anything else."
        );
        126
    };
    if let Err(d) = check_op_argv_open(
        &argv,
        &env,
        stdin.as_deref(),
        &allow,
        legacy_open,
        &read_file,
    ) {
        let detail = d
            .reason
            .strip_prefix(DENY_PREFIX)
            .and_then(|r| r.split_once(DENY_SUFFIX).map(|(d, _)| d))
            .unwrap_or(&d.reason);
        return deny(detail);
    }
    if let Some(p) = unreadable.into_inner() {
        return deny(&format!("op {sub}: cannot read file {}", p.display()));
    }
    let mut cmd = Command::new(&real);
    cmd.args(&argv[1..]);
    match stdin {
        None => {
            let err = cmd.exec();
            eprintln!("fleet: cannot run real op {real}: {err}");
            127
        }
        Some(bytes) => {
            cmd.stdin(Stdio::piped());
            match cmd.spawn() {
                Ok(mut child) => {
                    if let Some(mut si) = child.stdin.take() {
                        let _ = si.write_all(&bytes);
                    }
                    child.wait().map(exit_code).unwrap_or(1)
                }
                Err(err) => {
                    eprintln!("fleet: cannot run real op {real}: {err}");
                    127
                }
            }
        }
    }
}

/// Create `<run_dir>/guardbin/op` (a two-line `sh` script that runs `<fleet_bin> op-shim`, never a
/// symlink: under mise `fleet_bin` can be a shim that would resolve the real `op`) and write
/// `<run_dir>/secrets_allow` from the guard spec. Returns the dir to put first on `PATH`.
pub fn install(run_dir: &Path, fleet_bin: &Path) -> Result<PathBuf> {
    let spec = super::load_with(run_dir, None);
    let dir = run_dir.join("guardbin");
    std::fs::create_dir_all(&dir).map_err(|e| io_err(&dir, e))?;
    let script = dir.join("op");
    let body = format!(
        "#!/bin/sh\nexec '{}' op-shim \"$@\"\n",
        sh_quote(&fleet_bin.to_string_lossy())
    );
    std::fs::write(&script, body).map_err(|e| io_err(&script, e))?;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
        .map_err(|e| io_err(&script, e))?;
    let allow = run_dir.join("secrets_allow");
    let mut text = String::new();
    if spec.secrets_closed {
        text.push_str(CLOSED_MARKER);
        text.push('\n');
    }
    for p in &spec.secrets_allow {
        text.push_str(p);
        text.push('\n');
    }
    std::fs::write(&allow, text).map_err(|e| io_err(&allow, e))?;
    Ok(dir)
}
