//! Spike: does `claude --resume` work after the transcript moves to another `CLAUDE_CONFIG_DIR`?
//!
//! Runs the real `claude` only in `-p` mode, against a localhost stub, with a cleared environment
//! under a temp dir and a trap proxy that must record nothing. No login is needed.
//!
//! Subcommands: `stub`, `part-a`, `opencode-probe`, `plugin-probe`, `all` (default).

use std::ffi::OsString;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const REPLY: &str = "stub-reply-1";
const U1: &str = "11111111-1111-4111-8111-111111111111";
const U2: &str = "22222222-2222-4222-8222-222222222222";
const TIMEOUT: Duration = Duration::from_secs(120);

/// Bodies of every request the stub got on `POST /v1/messages`.
type Recorder = Arc<Mutex<Vec<String>>>;

struct Stub(Recorder);

impl Respond for Stub {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        if req.method.as_str() != "POST" || req.url.path() != "/v1/messages" {
            return ResponseTemplate::new(200).set_body_json(json!({}));
        }
        let body = String::from_utf8_lossy(&req.body).into_owned();
        let parsed: Value = serde_json::from_str(&body).unwrap_or_default();
        self.0.lock().expect("recorder").push(body);
        let model = parsed["model"].as_str().unwrap_or("stub-model").to_owned();
        let message = |content: Value, stop: Value| {
            json!({
                "id": "msg_stub", "type": "message", "role": "assistant", "model": model,
                "content": content, "stop_reason": stop, "stop_sequence": null,
                "usage": {"input_tokens": 1, "output_tokens": 1}
            })
        };
        if parsed["stream"] != json!(true) {
            let content = json!([{"type": "text", "text": REPLY}]);
            return ResponseTemplate::new(200).set_body_json(message(content, json!("end_turn")));
        }
        let events = [
            json!({"type": "message_start", "message": message(json!([]), Value::Null)}),
            json!({"type": "content_block_start", "index": 0,
                   "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_delta", "index": 0,
                   "delta": {"type": "text_delta", "text": REPLY}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta",
                   "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                   "usage": {"output_tokens": 1}}),
            json!({"type": "message_stop"}),
        ];
        let sse: String = events
            .iter()
            .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap_or("")))
            .collect();
        ResponseTemplate::new(200).set_body_raw(sse, "text/event-stream")
    }
}

async fn stub() -> (MockServer, Recorder) {
    let server = MockServer::start().await;
    let recorder = Recorder::default();
    Mock::given(any())
        .respond_with(Stub(recorder.clone()))
        .mount(&server)
        .await;
    (server, recorder)
}

/// The isolated world every child process runs in.
struct Iso {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    home: PathBuf,
    a: PathBuf,
    b: PathBuf,
    work: PathBuf,
    claude: PathBuf,
    stub_url: String,
    trap_url: String,
}

impl Iso {
    fn new(claude: PathBuf, stub_url: String, trap_url: String) -> Result<Self> {
        let tmp = tempfile::TempDir::new()?;
        let root = tmp.path().canonicalize()?;
        let iso = Iso {
            home: root.join("home"),
            a: root.join("A"),
            b: root.join("B"),
            work: root.join("work"),
            _tmp: tmp,
            root,
            claude,
            stub_url,
            trap_url,
        };
        for dir in [&iso.home, &iso.a, &iso.b, &iso.work] {
            std::fs::create_dir_all(dir)?;
        }
        for cfg in [&iso.a, &iso.b] {
            std::fs::write(
                cfg.join(".claude.json"),
                r#"{"hasCompletedOnboarding": true}"#,
            )?;
        }
        Ok(iso)
    }

    /// Refuses to run anything when an isolation dir escapes the temp root.
    fn check_isolated(&self) -> Result<()> {
        for dir in [&self.home, &self.a, &self.b, &self.work] {
            let real = dir.canonicalize()?;
            ensure!(
                real.starts_with(&self.root) && real != self.root,
                "isolation broken: {} is not under the temp dir",
                dir.display()
            );
        }
        Ok(())
    }

    fn proxy_env(&self, cmd: &mut Command) {
        cmd.env("HTTPS_PROXY", &self.trap_url)
            .env("HTTP_PROXY", &self.trap_url)
            .env("NO_PROXY", "127.0.0.1,localhost");
    }

    /// One line, temp root and real home hidden, no em dashes, bounded length.
    fn clean(&self, text: &str) -> String {
        let root = self.root.to_string_lossy();
        // Claude names transcript dirs after the cwd, with every other character as `-`.
        let slugged = root.replace(|c: char| !c.is_ascii_alphanumeric(), "-");
        let mut s = text
            .replace(&*root, "<tmp>")
            .replace(&slugged, "<tmp-slug>");
        if let Some(home) = std::env::var_os("HOME") {
            s = s.replace(&*home.to_string_lossy(), "~");
        }
        let line = s.split_whitespace().collect::<Vec<_>>().join(" ");
        line.replace('\u{2014}', "-").chars().take(300).collect()
    }
}

/// Runs `cmd` with a deadline; output goes through files so a full pipe cannot stall it.
fn run(env: &Iso, mut cmd: Command) -> Output {
    let spawn = |cmd: &mut Command| -> Result<Output> {
        let out = tempfile::NamedTempFile::new_in(&env.root)?;
        let err = tempfile::NamedTempFile::new_in(&env.root)?;
        let mut child = cmd
            .current_dir(&env.work)
            .stdin(Stdio::null())
            .stdout(out.reopen()?)
            .stderr(err.reopen()?)
            .spawn()?;
        let start = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if start.elapsed() > TIMEOUT {
                child.kill()?;
                break child.wait()?;
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        Ok(Output {
            status,
            stdout: std::fs::read(out.path())?,
            stderr: std::fs::read(err.path())?,
        })
    };
    spawn(&mut cmd).unwrap_or_else(|e| Output {
        status: std::os::unix::process::ExitStatusExt::from_raw(127 << 8),
        stdout: Vec::new(),
        stderr: format!("spawn failed: {e}").into_bytes(),
    })
}

fn child(env: &Iso, cfg_dir: &Path, args: &[&str]) -> Output {
    let mut path = OsString::from(env.claude.parent().unwrap_or(Path::new("/usr/bin")));
    path.push(":/usr/bin:/bin");
    let mut cmd = Command::new(&env.claude);
    cmd.args(args)
        .env_clear()
        .env("PATH", path)
        .env("HOME", &env.home)
        .env("CLAUDE_CONFIG_DIR", cfg_dir)
        .env("ANTHROPIC_BASE_URL", &env.stub_url)
        .env("ANTHROPIC_API_KEY", "fake-key")
        .env("DISABLE_TELEMETRY", "1")
        .env("DISABLE_ERROR_REPORTING", "1")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .env("DISABLE_AUTOUPDATER", "1");
    env.proxy_env(&mut cmd);
    run(env, cmd)
}

fn find_transcript(cfg_dir: &Path, id: &str) -> Option<PathBuf> {
    std::fs::read_dir(cfg_dir.join("projects"))
        .ok()?
        .filter_map(Result::ok)
        .map(|slug| slug.path().join(format!("{id}.jsonl")))
        .find(|p| p.is_file())
}

fn copy_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let dest = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &dest)?;
        } else {
            std::fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

/// Copies transcript `from` (and its `<id>/` dir) under the same slug of `to_cfg`.
fn copy_session(from: &Path, to_cfg: &Path, id: &str) -> std::io::Result<PathBuf> {
    let src = from
        .parent()
        .ok_or_else(|| std::io::Error::other("transcript has no parent"))?;
    let slug = src
        .file_name()
        .ok_or_else(|| std::io::Error::other("transcript has no slug"))?;
    let dest = to_cfg.join("projects").join(slug);
    std::fs::create_dir_all(&dest)?;
    let file = dest.join(format!("{id}.jsonl"));
    std::fs::copy(from, &file)?;
    if src.join(id).is_dir() {
        copy_dir(&src.join(id), &dest.join(id))?;
    }
    Ok(file)
}

#[derive(Clone, Copy, PartialEq)]
enum Status {
    Pass,
    Fail,
    Info,
}

impl Status {
    fn word(self) -> &'static str {
        match self {
            Status::Pass => "PASS",
            Status::Fail => "FAIL",
            Status::Info => "INFO",
        }
    }
}

struct Check {
    id: &'static str,
    name: &'static str,
    status: Status,
    detail: String,
    /// Extra `KEY: value` result lines this check contributes.
    keys: Vec<String>,
}

impl Check {
    fn new(id: &'static str, name: &'static str, pass: bool, detail: String) -> Self {
        let status = if pass { Status::Pass } else { Status::Fail };
        Check {
            id,
            name,
            status,
            detail,
            keys: Vec::new(),
        }
    }

    fn info(id: &'static str, name: &'static str, detail: String, keys: Vec<String>) -> Self {
        Check {
            id,
            name,
            status: Status::Info,
            detail,
            keys,
        }
    }
}

fn decide(lines: &[Check]) -> &'static str {
    let passed = |id| lines.iter().any(|c| c.id == id && c.status == Status::Pass);
    if ["A1", "A2", "A3", "A5"].into_iter().all(passed) {
        "resume-optin"
    } else {
        "handoff"
    }
}

fn report(lines: &[Check]) -> String {
    let mut out: Vec<String> = lines
        .iter()
        .map(|c| format!("{} {}: {} {}", c.id, c.name, c.status.word(), c.detail))
        .collect();
    out.push(String::new());
    for c in lines.iter().filter(|c| c.id.starts_with('A')) {
        out.push(format!("{}: {} {}", c.id, c.status.word(), c.detail));
    }
    out.extend(lines.iter().flat_map(|c| c.keys.iter().cloned()));
    out.push("PART_B: pending".into());
    out.push(format!("DECISION: {}", decide(lines)));
    out.join("\n")
}

/// Exit status plus what the process said, for a check detail.
fn said(env: &Iso, out: &Output) -> String {
    env.clean(&format!(
        "exit={} stdout={:?} stderr={:?}",
        out.status.code().map_or("signal".into(), |c| c.to_string()),
        String::from_utf8_lossy(&out.stdout).trim(),
        String::from_utf8_lossy(&out.stderr).trim(),
    ))
}

fn line_count(path: &Path) -> usize {
    std::fs::read_to_string(path).map_or(0, |s| s.lines().count())
}

/// The last messages request holds every marker.
fn last_has(rec: &Recorder, markers: &[&str]) -> Vec<String> {
    let rec = rec.lock().expect("recorder");
    let last = rec.last().map(String::as_str).unwrap_or("");
    markers
        .iter()
        .filter(|m| !last.contains(**m))
        .map(|m| (*m).to_owned())
        .collect()
}

async fn part_a(env: &Iso, rec: &Recorder, trap: &MockServer) -> Result<Vec<Check>> {
    env.check_isolated()?;
    let mut checks = Vec::new();

    let out = child(env, &env.a, &["-p", "--session-id", U1, "marker-1"]);
    let first = find_transcript(&env.a, U1);
    let sent = rec
        .lock()
        .expect("recorder")
        .iter()
        .any(|b| b.contains("marker-1"));
    let slug = first
        .as_deref()
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .map_or("none".into(), |s| s.to_string_lossy().into_owned());
    checks.push(Check::new(
        "A1",
        "start-in-a",
        out.status.success() && first.is_some() && sent,
        format!(
            "slug={} transcript={} request-has-marker-1={sent} {}",
            env.clean(&slug),
            first.is_some(),
            said(env, &out)
        ),
    ));

    let out = child(env, &env.b, &["-p", "--resume", U1, "marker-2"]);
    let text = [&out.stdout[..], &out.stderr[..]].concat();
    let missing = String::from_utf8_lossy(&text).contains("No conversation found");
    checks.push(Check::new(
        "A2",
        "control-no-copy",
        first.is_some() && (!out.status.success() || missing),
        said(env, &out),
    ));

    let copied = match &first {
        Some(t) => Some(copy_session(t, &env.b, U1)?),
        None => None,
    };
    match &copied {
        Some(copy) => {
            let before = line_count(copy);
            let out = child(env, &env.b, &["-p", "--resume", U1, "marker-2"]);
            let after = line_count(copy);
            let absent = last_has(rec, &["marker-1", REPLY, "marker-2"]);
            checks.push(Check::new(
                "A3",
                "resume-after-copy",
                out.status.success() && absent.is_empty() && after > before,
                format!(
                    "lines={before}->{after} missing-in-request={absent:?} {}",
                    said(env, &out)
                ),
            ));
            let args = [
                "-p",
                "--resume",
                U1,
                "--fork-session",
                "--session-id",
                U2,
                "marker-3",
            ];
            let out = child(env, &env.b, &args);
            let forked = find_transcript(&env.b, U2).is_some();
            let absent = last_has(rec, &["marker-1", "marker-3"]);
            let pass = out.status.success() && forked && absent.is_empty();
            let mut a4 = Check::new(
                "A4",
                "fork-with-our-id",
                pass,
                format!(
                    "transcript={forked} missing-in-request={absent:?} {}",
                    said(env, &out)
                ),
            );
            let (yes, argv) = if pass {
                (
                    "yes",
                    "--resume {old} --fork-session --session-id {launch_id}",
                )
            } else {
                ("no", "--resume {old}")
            };
            a4.keys = vec![
                format!("FORK_WITH_SESSION_ID: {yes}"),
                format!("RESUME_ARGV: {argv}"),
            ];
            checks.push(a4);
        }
        None => {
            for (id, name) in [("A3", "resume-after-copy"), ("A4", "fork-with-our-id")] {
                let mut c = Check::new(id, name, false, "no transcript from A1".into());
                if id == "A4" {
                    c.keys = vec![
                        "FORK_WITH_SESSION_ID: no".into(),
                        "RESUME_ARGV: --resume {old}".into(),
                    ];
                }
                checks.push(c);
            }
        }
    }

    let hosts: Vec<String> = trapped(trap).await;
    let detail = if hosts.is_empty() {
        "trap recorded 0 requests".into()
    } else {
        format!("INCONCLUSIVE, trap recorded {}: {hosts:?}", hosts.len())
    };
    checks.push(Check::new("A5", "isolation", hosts.is_empty(), detail));
    Ok(checks)
}

async fn trapped(trap: &MockServer) -> Vec<String> {
    trap.received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| format!("{} {}", r.method, r.url))
        .collect()
}

/// A trap that cannot see a proxy CONNECT would make A5 pass vacuously, so prove it can.
async fn trap() -> Result<MockServer> {
    let trap = MockServer::start().await;
    let mut conn = TcpStream::connect(trap.address())?;
    conn.set_read_timeout(Some(Duration::from_secs(5)))?;
    conn.write_all(b"CONNECT example.invalid:443 HTTP/1.1\r\nHost: example.invalid:443\r\n\r\n")?;
    let _ = conn.read(&mut [0u8; 64])?;
    ensure!(
        trapped(&trap).await.len() == 1,
        "trap does not record CONNECT requests"
    );
    trap.reset().await;
    Ok(trap)
}

fn opencode_probe(env: &Iso) -> Check {
    let Some(opencode) = which("opencode") else {
        return Check::info(
            "O1",
            "opencode-auth",
            "opencode not on PATH".into(),
            vec![
                "OPENCODE_AUTH_SWITCH: no".into(),
                "opencode --version: not found".into(),
            ],
        );
    };
    let oc = |args: &[&str]| {
        let mut cmd = Command::new(&opencode);
        cmd.args(args).env_clear().env("HOME", &env.home);
        for var in [
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "XDG_CACHE_HOME",
        ] {
            cmd.env(var, env.root.join(var.to_lowercase()));
        }
        cmd.env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "1");
        env.proxy_env(&mut cmd);
        let out = run(env, cmd);
        let text = [&out.stdout[..], &out.stderr[..]].concat();
        (out.status, String::from_utf8_lossy(&text).into_owned())
    };
    let (_, version) = oc(&["--version"]);
    let (status, help) = oc(&["auth", "--help"]);
    let usage = help.lines().find(|l| {
        l.split_whitespace()
            .take_while(|w| !w.starts_with(char::is_uppercase))
            .any(|w| w == "switch")
    });
    let mut keys = vec![format!(
        "OPENCODE_AUTH_SWITCH: {}",
        if usage.is_some() { "yes" } else { "no" }
    )];
    if let Some(usage) = usage {
        keys.push(format!("OPENCODE_AUTH_SWITCH_USAGE: {}", env.clean(usage)));
    }
    keys.push(format!("opencode --version: {}", env.clean(&version)));
    Check::info(
        "O1",
        "opencode-auth",
        format!("exit={:?} help={}", status.code(), env.clean(&help)),
        keys,
    )
}

fn plugin_probe(env: &Iso) -> Check {
    let out = child(env, &env.a, &["plugin", "--help"]);
    let help = String::from_utf8_lossy(&out.stdout);
    let listed = help.lines().any(|l| {
        l.split_whitespace()
            .next()
            .is_some_and(|w| w == "update" || w.starts_with("update|"))
    });
    let cmd = if listed {
        "claude plugin update fleet@fleet"
    } else {
        "none"
    };
    Check::info(
        "P1",
        "plugin-update",
        format!("exit={:?} update-listed={listed}", out.status.code()),
        vec![format!("PLUGIN_UPDATE_CMD: {cmd}")],
    )
}

fn claude_version(env: &Iso) -> Check {
    let out = child(env, &env.a, &["--version"]);
    let version = env.clean(&String::from_utf8_lossy(&out.stdout));
    Check::info(
        "V1",
        "claude-version",
        version.clone(),
        vec![format!("claude --version: {version}")],
    )
}

fn which(name: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let sub = std::env::args().nth(1).unwrap_or_else(|| "all".into());
    let (server, rec) = stub().await;
    if sub == "stub" {
        println!("stub on {} (ctrl-c to stop)", server.uri());
        tokio::signal::ctrl_c().await?;
        return Ok(());
    }
    if !["part-a", "opencode-probe", "plugin-probe", "all"].contains(&sub.as_str()) {
        bail!("usage: claude_resume_spike stub|part-a|opencode-probe|plugin-probe|all");
    }
    let claude = std::env::var_os("FLEET_SPIKE_CLAUDE")
        .map(PathBuf::from)
        .or_else(|| which("claude"))
        .context("claude not found on PATH or FLEET_SPIKE_CLAUDE")?;
    let trap = trap().await?;
    let env = Iso::new(claude, server.uri(), trap.uri())?;
    env.check_isolated()?;

    let checks = match sub.as_str() {
        "part-a" => part_a(&env, &rec, &trap).await?,
        "opencode-probe" => vec![opencode_probe(&env)],
        "plugin-probe" => vec![plugin_probe(&env)],
        _ => {
            let mut checks = part_a(&env, &rec, &trap).await?;
            checks.push(claude_version(&env));
            if trapped(&trap).await.is_empty() {
                checks.push(opencode_probe(&env));
                checks.push(plugin_probe(&env));
                let hosts = trapped(&trap).await;
                checks.push(Check::info(
                    "T1",
                    "probe-trap",
                    format!("trap after probes recorded {}: {hosts:?}", hosts.len()),
                    Vec::new(),
                ));
            }
            checks
        }
    };
    println!("{}", report(&checks));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(id: &'static str, pass: bool) -> Check {
        Check::new(id, "x", pass, "d".into())
    }

    #[test]
    fn decision_needs_a1_a2_a3_a5_but_not_a4() {
        let mut ok: Vec<Check> = ["A1", "A2", "A3", "A5"].map(|i| check(i, true)).into();
        ok.push(check("A4", false));
        assert!(report(&ok).ends_with("PART_B: pending\nDECISION: resume-optin"));
        ok[3] = check("A5", false);
        assert!(report(&ok).ends_with("DECISION: handoff"));
    }

    #[test]
    fn copy_session_takes_the_transcript_and_its_dir_under_the_same_slug() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = (tmp.path().join("A"), tmp.path().join("B"));
        let slug = a.join("projects/-w");
        std::fs::create_dir_all(slug.join("u/sub")).unwrap();
        std::fs::write(slug.join("u.jsonl"), "1\n").unwrap();
        std::fs::write(slug.join("u/sub/f"), "2").unwrap();
        let found = find_transcript(&a, "u").unwrap();
        let copy = copy_session(&found, &b, "u").unwrap();
        assert_eq!(copy, b.join("projects/-w/u.jsonl"));
        assert!(b.join("projects/-w/u/sub/f").is_file());
    }
}
