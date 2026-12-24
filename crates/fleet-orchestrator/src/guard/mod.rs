//! Worker guards: 1Password browsing guard and local build/test block, plus the per-run
//! `guard.json` and `settings.json`. Best effort (it tokenizes command text), not a sandbox.
//!
//! Known bypasses, inherited from the bash guard and accepted: `sudo -u me cargo test` (sudo
//! flags with values), `env -S`, `python -X dev -m pytest` (interpreter flags with values) and
//! `go -C d test` (go flags with values).

pub mod shim;
pub mod tokenize;

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::config::ExecLevel;
use crate::error::{Error, Result as FleetResult};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GuardSpec {
    pub exec: ExecLevel,
    #[serde(default)]
    pub secrets_allow: Vec<String>,
    /// Written by fleet 0.5 and later: an empty `secrets_allow` denies every op reference. A
    /// 0.4.x snapshot lacks it (`false`) and keeps its old "empty allows all" meaning.
    #[serde(default)]
    pub secrets_closed: bool,
    #[serde(default)]
    pub block: Vec<String>,
    /// Host name when `exec` is `Remote`.
    #[serde(default)]
    pub host: Option<String>,
}

impl Default for GuardSpec {
    fn default() -> Self {
        GuardSpec {
            exec: ExecLevel::Local,
            secrets_allow: Vec::new(),
            secrets_closed: true,
            block: Vec::new(),
            host: None,
        }
    }
}

impl GuardSpec {
    /// A run opened by 0.4.x with an empty list: op references stay allowed for that snapshot.
    pub fn legacy_open(&self) -> bool {
        !self.secrets_closed && self.secrets_allow.is_empty()
    }
}

/// First line of a `secrets_allow` file written by 0.5 and later.
pub(crate) const CLOSED_MARKER: &str = "#fleet:closed";

/// Parse `secrets_allow` file text: one prefix per line, blanks and `#` lines skipped. Returns
/// the prefixes and whether the closed marker was present.
pub(crate) fn parse_allow(text: &str) -> (Vec<String>, bool) {
    let mut closed = false;
    let mut out = Vec::new();
    for l in text.lines().map(str::trim) {
        if l == CLOSED_MARKER {
            closed = true;
        } else if !l.is_empty() && !l.starts_with('#') {
            out.push(l.to_string());
        }
    }
    (out, closed)
}

/// Read `<run_dir>/guard.json` only: `None` when missing or unparseable (no env or built-in
/// fallback, unlike [`load`]).
pub fn read_spec(run_dir: &Path) -> Option<GuardSpec> {
    std::fs::read_to_string(run_dir.join("guard.json"))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
}

const EMPTY_ALLOW: &str = "op reference denied: secrets_allow is empty (fleet denies all op references until the project lists allowed prefixes)";

fn outside_deny(what: &str, r: &str, allow: &[String]) -> Deny {
    if allow.is_empty() {
        Deny {
            reason: EMPTY_ALLOW.to_string(),
            segment: String::new(),
        }
    } else {
        op_deny(&format!(
            "{what}: reference {r} outside this project's secrets_allow"
        ))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Deny {
    pub reason: String,
    /// The offending simple command, words joined by spaces.
    pub segment: String,
}

/// Refusal text for a blocked local build or test (shared with `fleet lock`).
pub fn exec_deny_reason(exec: ExecLevel) -> String {
    format!(
        "{} worker: no local builds or tests; push and let CI run them",
        exec.as_str()
    )
}

/// Refusal text for a blocked local build or test of a `remote:<host>` worker.
pub fn remote_deny_reason(host: &str) -> String {
    format!(
        "remote:{host} worker: run builds and tests on the host: \"$FLEET_BIN vm sync\" then \"$FLEET_BIN vm run -- <cmd>\""
    )
}

fn deny_reason(spec: &GuardSpec) -> String {
    match spec.exec {
        ExecLevel::Remote => remote_deny_reason(spec.host.as_deref().unwrap_or("host")),
        e => exec_deny_reason(e),
    }
}

/// `fleet vm ...` (any spelling of the fleet binary) is how a remote worker builds: never blocked.
fn is_vm_command(w: &[String]) -> bool {
    canon(&w[0]) == "fleet" && w.get(1).map(String::as_str) == Some("vm")
}

fn op_deny(detail: &str) -> Deny {
    Deny {
        reason: format!(
            "workers may not browse 1Password ({detail}). Use a known op:// reference with op read/op run; ask the manager for anything else."
        ),
        segment: String::new(),
    }
}

fn is_assign(w: &str) -> bool {
    match w.find('=') {
        Some(p) if p > 0 => {
            let name = &w[..p];
            let mut ch = name.chars();
            matches!(ch.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
                && ch.all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
        _ => false,
    }
}

fn base(w: &str) -> &str {
    w.rsplit('/').next().unwrap_or(w)
}

/// Drop wrapper prefixes (`env`, `nice`, `sudo`, `mise x --`, `bunx`, ...) and `VAR=val` prefixes.
pub fn strip_wrappers(words: &[String]) -> &[String] {
    let mut w = words;
    let skip = |w: &[String], n: usize| -> usize { n.min(w.len()) };
    while !w.is_empty() {
        match base(&w[0]) {
            "env" => {
                w = &w[1..];
                while let Some(f) = w.first() {
                    if matches!(f.as_str(), "-C" | "--chdir" | "-u" | "--unset" | "-S") {
                        w = &w[skip(w, 2)..];
                    } else if f.starts_with('-') || is_assign(f) {
                        w = &w[1..];
                    } else {
                        break;
                    }
                }
                continue;
            }
            "nice" => {
                w = &w[1..];
                match w.first().map(String::as_str) {
                    Some("-n" | "--adjustment") => w = &w[skip(w, 2)..],
                    Some(f) if f.starts_with('-') => w = &w[1..],
                    _ => {}
                }
                continue;
            }
            "caffeinate" => {
                w = &w[1..];
                while let Some(f) = w.first() {
                    if matches!(f.as_str(), "-t" | "-w") {
                        w = &w[skip(w, 2)..];
                    } else if f.starts_with('-') {
                        w = &w[1..];
                    } else {
                        break;
                    }
                }
                continue;
            }
            "mise" if matches!(w.get(1).map(String::as_str), Some("x" | "exec")) => {
                let rest = &w[2..];
                if let Some(p) = rest.iter().position(|a| a == "--") {
                    w = &rest[p + 1..];
                } else {
                    let mut r = rest;
                    while let Some(f) = r.first() {
                        if f.starts_with('-') || f.contains('@') {
                            r = &r[1..];
                        } else {
                            break;
                        }
                    }
                    w = r;
                }
                continue;
            }
            "sudo" | "command" | "exec" | "time" | "nohup" | "xargs" | "bunx" | "npx" => {
                w = &w[1..];
                continue;
            }
            "pnpm" if w.get(1).map(String::as_str) == Some("dlx") => {
                w = &w[2..];
                continue;
            }
            "uv" if w.get(1).map(String::as_str) == Some("run") => {
                w = &w[2..];
                continue;
            }
            _ => {}
        }
        if is_assign(&w[0]) || w[0].starts_with('-') {
            w = &w[1..];
            continue;
        }
        break;
    }
    w
}

/// Flags that take a separate value, per program (so the value is not mistaken for a subcommand).
fn flags_with_value(prog: &str) -> &'static [&'static str] {
    match prog {
        "cargo" => &[
            "--manifest-path",
            "--config",
            "-Z",
            "-C",
            "--color",
            "--target-dir",
            "--message-format",
            "--target",
            "--profile",
            "-j",
            "--jobs",
            "-p",
            "--package",
            "--features",
            "-F",
        ],
        "npm" | "bun" | "pnpm" | "yarn" | "npx" | "bunx" => &[
            "--filter",
            "-F",
            "--dir",
            "-C",
            "--prefix",
            "--workspace",
            "--cwd",
        ],
        "make" | "just" => &["-C", "-f"],
        _ => &[],
    }
}

fn canon(argv0: &str) -> &str {
    let b = base(argv0);
    match b {
        "python" | "python2" | "python3" => "python",
        _ if crate::ALIAS_NAMES.contains(&b) || b == "$FLEET_BIN" || b == "${FLEET_BIN}" => "fleet",
        _ => b,
    }
}

/// Positional arguments of a command (flags and their values skipped, stops at `--`).
fn positionals<'a>(prog: &str, args: &'a [String]) -> Vec<&'a str> {
    let with_value = flags_with_value(prog);
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--" {
            break;
        }
        if a.starts_with('-') || a.starts_with('+') {
            i += if with_value.contains(&a) { 2 } else { 1 };
            continue;
        }
        out.push(a);
        i += 1;
    }
    out
}

fn is_pm(p: &str) -> bool {
    matches!(p, "npm" | "bun" | "pnpm" | "yarn")
}

fn run_word(a: &str) -> bool {
    matches!(
        a,
        "run" | "run-script" | "rum" | "urn" | "exec" | "dlx" | "x"
    )
}

/// Package-manager positionals: leading `run`-style words dropped, `t`/`tst` read as `test`.
/// Returns the index of each positional in `args` with it.
fn pm_positionals<'a>(prog: &str, args: &'a [String]) -> Vec<(usize, &'a str)> {
    let with_value = flags_with_value(prog);
    let mut out: Vec<(usize, &str)> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--" {
            break;
        }
        if a.starts_with('-') || a.starts_with('+') {
            i += if with_value.contains(&a) { 2 } else { 1 };
            continue;
        }
        if out.is_empty() && run_word(a) {
            i += 1;
            continue;
        }
        out.push((i, a));
        i += 1;
    }
    if let Some(first) = out.first_mut()
        && matches!(first.1, "t" | "tst")
    {
        first.1 = "test";
    }
    out
}

/// Rule grammar: first word is the program (basename, `python3?` aliased, `fleet-next` is
/// `fleet`); words starting with `-` must appear literally among the arguments; `...` lets the
/// remaining positional words appear anywhere; other words are consecutive positionals from the
/// first positional.
fn rule_matches(words: &[String], rule: &str) -> bool {
    let rw: Vec<&str> = rule.split_whitespace().collect();
    let Some((prog, rest)) = rw.split_first() else {
        return false;
    };
    let cmd = canon(&words[0]);
    if is_pm(cmd) && cmd != canon(prog) {
        // `npm exec vitest`, `pnpm vitest`: the tool after the manager is the program.
        return match pm_positionals(cmd, &words[1..]).first() {
            Some(&(i, _)) => rule_matches(&words[1 + i..], rule),
            None => false,
        };
    }
    if cmd != canon(prog) {
        return false;
    }
    let args = &words[1..];
    let pm = is_pm(cmd);
    let gap = rest.contains(&"...");
    let literals: Vec<&str> = rest
        .iter()
        .copied()
        .filter(|r| r.starts_with('-'))
        .collect();
    let mut wanted: Vec<&str> = rest
        .iter()
        .copied()
        .filter(|r| *r != "..." && !r.starts_with('-'))
        .collect();
    if !literals.iter().all(|l| args.iter().any(|a| a == l)) {
        return false;
    }
    if pm {
        while wanted.first().is_some_and(|w| run_word(w)) {
            wanted.remove(0);
        }
        if let Some(first) = wanted.first_mut()
            && matches!(*first, "t" | "tst")
        {
            *first = "test";
        }
    }
    if wanted.is_empty() {
        return true;
    }
    let pos: Vec<&str> = if pm {
        pm_positionals(cmd, args)
            .into_iter()
            .map(|(_, a)| a)
            .collect()
    } else {
        positionals(cmd, args)
    };
    if gap {
        pos.windows(wanted.len())
            .any(|win| win == wanted.as_slice())
    } else {
        pos.starts_with(&wanted)
    }
}

/// Whether the reference `r` starts with an allowed prefix. An empty list allows nothing.
pub fn allowed(r: &str, allow: &[String]) -> bool {
    allow
        .iter()
        .any(|p| !p.is_empty() && r.starts_with(p.as_str()))
}

/// Every `op://` reference in `text`.
fn refs(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(p) = rest.find("op://") {
        let tail = &rest[p..];
        let end = tail
            .find(|c: char| c.is_whitespace() || "\"'`;|&<>()".contains(c))
            .unwrap_or(tail.len());
        out.push(&tail[..end]);
        rest = &tail[end.max(5)..];
    }
    out
}

fn check_refs(text: &str, what: &str, allow: &[String]) -> Result<(), Deny> {
    for r in refs(text) {
        if !allowed(r, allow) {
            return Err(outside_deny(what, r, allow));
        }
    }
    Ok(())
}

/// Read a file as text whatever its encoding (invalid UTF-8 is replaced, never skipped), so an
/// `op://` reference in a non-UTF-8 template is still seen. `None` only when it cannot be read.
pub fn read_lossy(p: &Path) -> Option<String> {
    std::fs::read(p)
        .ok()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
}

/// In-file values op reads from stdin; never opened by the guard (that would consume stdin).
const STDIN_ALIASES: [&str; 4] = ["-", "/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"];

/// The in-file sources of `op inject` arguments, parsed to the end like pflag.
#[derive(Debug, Default)]
pub(crate) struct InjectInput<'a> {
    /// Every non-empty in-file value, in order; all are checked.
    pub files: Vec<&'a str>,
    /// True when the last in-file is absent, empty or missing its value: op reads stdin.
    pub stdin: bool,
}

/// Parse `op inject` arguments pflag style and fail closed. Value flags: short `o`, `i`; long
/// `--out-file`, `--in-file`, `--file-mode`, `--account`, `--config`, `--session`, `--encoding`,
/// `--format`. Bool flags: short `f`; long `--force`, `--cache`, `--debug`, `--no-color`,
/// `--iso-timestamps`, `--help`. Short groups go letter by letter; a value letter takes the rest of
/// the token (minus a leading `=`) or the next argument; `--` ends flags. Any other long flag or
/// short letter is denied. The one place that decides this, for the hook and the shim alike.
pub(crate) fn inject_input(args: &[String]) -> Result<InjectInput<'_>, Deny> {
    const LONG_VALUE: [&str; 8] = [
        "out-file",
        "in-file",
        "file-mode",
        "account",
        "config",
        "session",
        "encoding",
        "format",
    ];
    const LONG_BOOL: [&str; 6] = [
        "force",
        "cache",
        "debug",
        "no-color",
        "iso-timestamps",
        "help",
    ];
    let unknown = |f: &str| op_deny(&format!("op inject: unknown flag {f}"));
    // `None` = no in-file seen; `Some(None)` = last in-file had no value.
    let mut last: Option<Option<&str>> = None;
    let mut files = Vec::new();
    let mut k = 0;
    while k < args.len() {
        let a = args[k].as_str();
        k += 1;
        if a == "--" {
            break;
        }
        if let Some(long) = a.strip_prefix("--") {
            let (name, inline) = match long.split_once('=') {
                Some((n, v)) => (n, Some(v)),
                None => (long, None),
            };
            if LONG_BOOL.contains(&name) {
                continue;
            }
            if !LONG_VALUE.contains(&name) {
                return Err(unknown(a));
            }
            let value = match inline {
                Some(v) => Some(v),
                None => {
                    let v = args.get(k).map(String::as_str);
                    k += 1;
                    v
                }
            };
            if name == "in-file" {
                files.extend(value.filter(|v| !v.is_empty() && !STDIN_ALIASES.contains(v)));
                last = Some(value);
            }
            continue;
        }
        let Some(group) = a.strip_prefix('-').filter(|g| !g.is_empty()) else {
            continue;
        };
        for (pos, c) in group.char_indices() {
            let rest = &group[pos + c.len_utf8()..];
            match c {
                'f' => {
                    if rest.starts_with('=') {
                        break;
                    }
                }
                'o' | 'i' => {
                    let rest = rest.strip_prefix('=').unwrap_or(rest);
                    let value = if rest.is_empty() {
                        let v = args.get(k).map(String::as_str);
                        k += 1;
                        v
                    } else {
                        Some(rest)
                    };
                    if c == 'i' {
                        files.extend(value.filter(|v| !v.is_empty() && !STDIN_ALIASES.contains(v)));
                        last = Some(value);
                    }
                    break;
                }
                _ => return Err(unknown(&format!("-{c}"))),
            }
        }
    }
    let stdin = match last {
        None => true,
        Some(v) => v.is_none_or(|v| v.is_empty() || STDIN_ALIASES.contains(&v)),
    };
    Ok(InjectInput { files, stdin })
}

/// The one `op` rule set, shared by the hook (`check_op`) and the PATH shim. `argv` is the whole
/// command (`op`, subcommand, arguments); `env` is the process environment (only `run` and
/// `inject` look at it) and `stdin` the template for `inject` without `-i`/`--in-file`.
pub fn check_op_argv(
    argv: &[String],
    env: &[(String, String)],
    stdin: Option<&[u8]>,
    allow: &[String],
    read_file: &dyn Fn(&Path) -> Option<String>,
) -> Result<(), Deny> {
    check_op_argv_open(argv, env, stdin, allow, false, read_file)
}

/// [`check_op_argv`] with `legacy_open`: the snapshot of a run opened by 0.4.x with an empty
/// list, where `read`, `run` and `inject` stay allowed.
pub fn check_op_argv_open(
    argv: &[String],
    env: &[(String, String)],
    stdin: Option<&[u8]>,
    allow: &[String],
    legacy_open: bool,
    read_file: &dyn Fn(&Path) -> Option<String>,
) -> Result<(), Deny> {
    let sub = argv.get(1).map(String::as_str).unwrap_or("");
    let args = argv.get(2..).unwrap_or(&[]);
    match sub {
        "read" => {
            if legacy_open && allow.is_empty() {
                return Ok(());
            }
            let found: Vec<&str> = args.iter().flat_map(|a| refs(a)).collect();
            if found.is_empty() {
                return Err(op_deny("op read without an op:// reference"));
            }
            for r in found {
                if !allowed(r, allow) {
                    return Err(outside_deny("op read", r, allow));
                }
            }
            Ok(())
        }
        "run" | "inject" => {
            if legacy_open && allow.is_empty() {
                return Ok(());
            }
            let what = format!("op {sub}");
            for a in args {
                check_refs(a, &what, allow)?;
            }
            for (k, v) in env {
                check_refs(v, &format!("{what} environment {k}"), allow)?;
            }
            for (k, a) in args.iter().enumerate() {
                let f = if let Some(v) = a.strip_prefix("--env-file=") {
                    Some(v)
                } else if a == "--env-file" {
                    args.get(k + 1).map(String::as_str)
                } else {
                    None
                };
                if let Some(content) = f
                    .filter(|f| !f.is_empty())
                    .and_then(|f| read_file(Path::new(f)))
                {
                    check_refs(&content, &format!("{what} file"), allow)?;
                }
            }
            if sub == "inject" {
                let input = inject_input(args)?;
                for f in &input.files {
                    if let Some(content) = read_file(Path::new(f)) {
                        check_refs(&content, &format!("{what} file"), allow)?;
                    }
                }
                if input.stdin
                    && let Some(bytes) = stdin
                {
                    check_refs(&String::from_utf8_lossy(bytes), "op inject stdin", allow)?;
                }
            }
            Ok(())
        }
        "whoami" | "--version" | "-v" | "--help" | "-h" | "help" | "" => Ok(()),
        other => Err(op_deny(&format!("op {other}"))),
    }
}

/// Hook front end: the same rules, plus the references in the raw command text (this is where
/// `VAR=op://... op run` prefixes are visible).
fn check_op(
    w: &[String],
    text: &str,
    spec: &GuardSpec,
    read_file: &dyn Fn(&Path) -> Option<String>,
) -> Result<(), Deny> {
    let sub = w.get(1).map(String::as_str).unwrap_or("");
    if matches!(sub, "run" | "inject") && !spec.legacy_open() {
        check_refs(text, &format!("op {sub}"), &spec.secrets_allow)?;
    }
    check_op_argv_open(
        w,
        &[],
        None,
        &spec.secrets_allow,
        spec.legacy_open(),
        read_file,
    )
}

fn check_text(
    text: &str,
    spec: &GuardSpec,
    read_file: &dyn Fn(&Path) -> Option<String>,
    depth: u8,
) -> Result<(), Deny> {
    if depth > 8 {
        return Ok(());
    }
    for cmd in tokenize::commands(text) {
        let w = strip_wrappers(&cmd);
        if w.is_empty() {
            continue;
        }
        if is_vm_command(w) {
            continue;
        }
        if spec.block.iter().any(|r| rule_matches(w, r)) {
            return Err(Deny {
                reason: deny_reason(spec),
                segment: w.join(" "),
            });
        }
        match base(&w[0]) {
            "sh" | "bash" | "zsh" | "dash" | "ksh" => {
                for (k, a) in w.iter().enumerate().skip(1) {
                    if a.starts_with('-') {
                        if a.contains('c') {
                            if let Some(next) = w.get(k + 1).filter(|n| !n.is_empty()) {
                                check_text(next, spec, read_file, depth + 1)?;
                            }
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
            "eval" => check_text(&w[1..].join(" "), spec, read_file, depth + 1)?,
            "op" => check_op(w, text, spec, read_file).map_err(|mut d| {
                if d.segment.is_empty() {
                    d.segment = w.join(" ");
                }
                d
            })?,
            _ => {}
        }
    }
    Ok(())
}

/// Check one Bash command line against the guards.
pub fn check(
    cmd: &str,
    spec: &GuardSpec,
    read_file: &dyn Fn(&Path) -> Option<String>,
) -> Result<(), Deny> {
    check_text(cmd, spec, read_file, 0)
}

const OP_DENY: [&str; 9] = [
    "item",
    "vault",
    "document",
    "account",
    "signin",
    "user",
    "group",
    "connect",
    "service-account",
];

fn io_err(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Escape `'` for use inside a single-quoted shell string.
pub(crate) fn sh_quote(s: &str) -> String {
    s.replace('\'', "'\\''")
}

/// Write `<run_dir>/guard.json` and `<run_dir>/settings.json`.
pub fn write_run_files(run_dir: &Path, spec: &GuardSpec, fleet_bin: &Path) -> FleetResult<()> {
    std::fs::create_dir_all(run_dir).map_err(|e| io_err(run_dir, e))?;
    let deny: Vec<String> = OP_DENY.iter().map(|s| format!("Bash(op {s}:*)")).collect();
    let mut env = serde_json::json!({
        "FLEET_EXEC": spec.exec.as_str(),
        // Claude's grey suggestion in the input box reads as typed text to `fleet say`
        "CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION": "false",
    });
    if let (ExecLevel::Remote, Some(h)) = (spec.exec, &spec.host) {
        env["FLEET_HOST"] = serde_json::Value::String(h.clone());
    }
    let settings = serde_json::json!({
        "env": env,
        "permissions": {"deny": deny},
        "hooks": crate::hooks::settings_hooks(fleet_bin, run_dir),
    });
    let write = |name: &str, v: &serde_json::Value| -> FleetResult<()> {
        let p = run_dir.join(name);
        let text = serde_json::to_string_pretty(v).map_err(|e| Error::Other(e.to_string()))?;
        std::fs::write(&p, text + "\n").map_err(|e| io_err(&p, e))
    };
    write(
        "guard.json",
        &serde_json::to_value(spec).map_err(|e| Error::Other(e.to_string()))?,
    )?;
    write("settings.json", &settings)
}

/// `command` with every absolute path to a retired CLI name ([`crate::ALIAS_NAMES`]) replaced
/// by `fleet_bin`; the rest of the string stays byte for byte.
fn unalias_command(command: &str, fleet_bin: &Path) -> String {
    let new = format!("'{}'", sh_quote(&fleet_bin.display().to_string()));
    let mut out = String::new();
    let mut copied = 0;
    // the shell word being read: where it starts and its unquoted text
    let mut start = None;
    let mut word = String::new();
    let mut quote = None;
    let mut chars = command.char_indices();
    loop {
        let next = chars.next();
        let end = next.map_or(command.len(), |(i, _)| i);
        match (next.map(|(_, c)| c), quote) {
            (Some(c), Some(q)) if c == q => quote = None,
            (Some('\\'), Some('"') | None) => {
                start.get_or_insert(end);
                word.extend(chars.next().map(|(_, c)| c));
            }
            (Some(c), Some(_)) => word.push(c),
            (Some(c @ ('\'' | '"')), None) => {
                start.get_or_insert(end);
                quote = Some(c);
            }
            (Some(c), None) if !c.is_whitespace() && !";&|<>()".contains(c) => {
                start.get_or_insert(end);
                word.push(c);
            }
            // a word boundary or the end
            (c, _) => {
                let path = Path::new(&word);
                let alias = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| crate::ALIAS_NAMES.contains(&n));
                if let Some(from) = start.take()
                    && alias
                    && path.is_absolute()
                {
                    out.push_str(&command[copied..from]);
                    out.push_str(&new);
                    copied = end;
                }
                word.clear();
                if c.is_none() {
                    break;
                }
            }
        }
    }
    out.push_str(&command[copied..]);
    out
}

/// Move the hook commands of `<run_dir>/settings.json` off a retired CLI name: once the alias
/// symlink is gone the fail closed guard denies every command. Only `hooks.*[].hooks[].command`
/// strings change. Returns whether the file was rewritten; a run dir without one is left alone.
pub fn migrate_hook_alias(run_dir: &Path, fleet_bin: &Path) -> FleetResult<bool> {
    let path = run_dir.join("settings.json");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(io_err(&path, e)),
    };
    let bad = |e: &dyn std::fmt::Display| Error::Other(format!("{}: {e}", path.display()));
    let mut v: serde_json::Value = serde_json::from_str(&text).map_err(|e| bad(&e))?;
    let mut changed = false;
    let entries = v
        .get_mut("hooks")
        .and_then(|h| h.as_object_mut())
        .into_iter()
        .flat_map(|events| events.values_mut())
        .filter_map(|e| e.as_array_mut())
        .flatten()
        .filter_map(|e| e.get_mut("hooks")?.as_array_mut())
        .flatten();
    for hook in entries {
        let Some(serde_json::Value::String(command)) = hook.get_mut("command") else {
            continue;
        };
        let new = unalias_command(command, fleet_bin);
        if new != *command {
            *command = new;
            changed = true;
        }
    }
    if changed {
        let text = serde_json::to_string_pretty(&v).map_err(|e| bad(&e))?;
        crate::worker::atomic_write(&path, (text + "\n").as_bytes())?;
    }
    Ok(changed)
}

/// Point the hooks of an existing `<run_dir>/settings.json` at `fleet_bin`, keeping every other
/// key: the file may name the binary of an older release. A run dir without one is left alone.
pub fn refresh_hooks(run_dir: &Path, fleet_bin: &Path) -> FleetResult<()> {
    let path = run_dir.join("settings.json");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io_err(&path, e)),
    };
    let bad = |e: &dyn std::fmt::Display| Error::Other(format!("{}: {e}", path.display()));
    let mut v: serde_json::Value = serde_json::from_str(&text).map_err(|e| bad(&e))?;
    let Some(settings) = v.as_object_mut() else {
        return Err(bad(&"not a JSON object"));
    };
    settings.insert(
        "hooks".into(),
        crate::hooks::settings_hooks(fleet_bin, run_dir),
    );
    let text = serde_json::to_string_pretty(&v).map_err(|e| bad(&e))?;
    std::fs::write(&path, text + "\n").map_err(|e| io_err(&path, e))
}

thread_local! {
    static FALLBACK_WARNING: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Load `<run_dir>/guard.json`. A missing or unreadable file must not open the guard: fall back to
/// the exec level in `FLEET_EXEC` (set by `settings.json`, else the default config level) with the
/// compiled-in block lists, and warn on stderr.
pub fn load(run_dir: &Path) -> GuardSpec {
    let mut spec = load_with(run_dir, std::env::var("FLEET_EXEC").ok().as_deref());
    if spec.exec == ExecLevel::Remote && spec.host.is_none() {
        spec.host = std::env::var("FLEET_HOST").ok().filter(|h| !h.is_empty());
    }
    spec
}

pub fn load_with(run_dir: &Path, env_exec: Option<&str>) -> GuardSpec {
    let path = run_dir.join("guard.json");
    if let Some(spec) = read_spec(run_dir) {
        return spec;
    }
    let cfg = crate::config::embedded_default().ok();
    let exec = match env_exec {
        Some("local") => ExecLevel::Local,
        Some("remote") => ExecLevel::Remote,
        Some("light") => ExecLevel::Light,
        Some("ci") => ExecLevel::Ci,
        _ => cfg.as_ref().map_or(ExecLevel::Light, |c| c.exec.level),
    };
    let block = cfg
        .and_then(|c| c.guards.exec.get(&exec).map(|g| g.block.clone()))
        .unwrap_or_default();
    FALLBACK_WARNING.with(|w| {
        *w.borrow_mut() = Some(format!(
            "fleet-guard: warning: {} missing or unreadable, using exec level {} with built-in lists",
            path.display(),
            exec.as_str()
        ));
    });
    // An adopted bash run has no guard.json but may hold a secrets_allow file: keep it, so a
    // relaunch never widens the guard. Without the closed marker (a bash or 0.4.x file) an empty
    // list keeps its old allow-all meaning; a missing file denies.
    let (secrets_allow, secrets_closed) =
        match std::fs::read_to_string(run_dir.join("secrets_allow")) {
            Ok(t) => parse_allow(&t),
            Err(_) => (Vec::new(), true),
        };
    GuardSpec {
        exec,
        secrets_allow,
        secrets_closed,
        block,
        host: None,
    }
}

/// Deny a tool call the guard cannot read. Returns the hook's blocking exit code.
pub fn unreadable(why: &str) -> i32 {
    eprintln!("fleet-guard: blocked: {why}, so the command is denied");
    2
}

/// Entry point for `hook guard --run DIR`: returns the process exit code.
pub fn hook(run_dir: &Path, stdin: &str) -> i32 {
    // The guard runs before every Bash call, so it doubles as a heartbeat.
    let _ = crate::hooks::touch(run_dir, std::time::SystemTime::now());
    let Ok(v) = serde_json::from_str::<serde_json::Value>(stdin) else {
        return unreadable("the hook input is not JSON");
    };
    let Some(tool) = v["tool_name"].as_str() else {
        return unreadable("the hook input names no tool");
    };
    if tool != "Bash" {
        return 0;
    }
    let Some(cmd) = v["tool_input"]["command"].as_str() else {
        return unreadable("the Bash call has no command string");
    };
    if cmd.is_empty() {
        return 0;
    }
    let spec = load(run_dir);
    let result = check(cmd, &spec, &read_lossy);
    // The one-line fallback warning goes after any deny line, which stays first on stderr.
    let warn = || {
        if let Some(w) = FALLBACK_WARNING.with(|w| w.borrow_mut().take()) {
            eprintln!("{w}");
        }
    };
    match result {
        Ok(()) => {
            warn();
            0
        }
        Err(d) => {
            eprintln!("fleet-guard: blocked '{}': {}", d.segment, d.reason);
            warn();
            2
        }
    }
}
