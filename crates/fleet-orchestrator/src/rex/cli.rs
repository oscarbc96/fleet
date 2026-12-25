use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

use super::{
    BlockInfo, MAX_LABEL, OpenWindow, ProcState, ProgStatus, ProgramStatus, Result, ResumeRecord,
    RexError, RexEvent, SessionInfo, Terminal, WindowRef,
};

/// `Terminal` backed by the `rex` command line.
#[derive(Debug, Clone)]
pub struct RexCli {
    bin: PathBuf,
    env: Vec<(OsString, OsString)>,
    timeout: Duration,
    backoff_initial: Duration,
    backoff_cap: Duration,
}

impl RexCli {
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: bin.into(),
            env: Vec::new(),
            timeout: Duration::from_secs(10),
            backoff_initial: Duration::from_secs(1),
            backoff_cap: Duration::from_secs(30),
        }
    }

    /// The `--timeout` of one call; a wedged child is killed 5 s after it.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_backoff(mut self, initial: Duration, cap: Duration) -> Self {
        self.backoff_initial = initial;
        self.backoff_cap = cap;
        self
    }

    pub fn with_env(mut self, k: impl Into<OsString>, v: impl Into<OsString>) -> Self {
        self.env.push((k.into(), v.into()));
        self
    }

    fn command(&self) -> Command {
        let mut c = Command::new(&self.bin);
        c.envs(self.env.iter().map(|(k, v)| (k, v)));
        c.kill_on_drop(true);
        c
    }

    /// Run rex, return stdout. Non-zero exit is `Unreachable` unless stdout is
    /// a JSON object carrying an `error`, which is a `Call` failure.
    async fn run(&self, what: &str, args: &[String]) -> Result<String> {
        let mut cmd = self.command();
        cmd.arg("--timeout")
            .arg(format!("{}s", self.timeout.as_secs()))
            .arg("--autostart=false")
            .args(args)
            .stdin(Stdio::null());
        // rex enforces --timeout itself; the extra margin guards a wedged child.
        let fut = cmd.output();
        let out = tokio::time::timeout(self.timeout + Duration::from_secs(5), fut)
            .await
            .map_err(|_| RexError::Unreachable(format!("{what}: timed out")))?
            .map_err(|e| RexError::Unreachable(format!("{what}: {e}")))?;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        if out.status.success() {
            return Ok(stdout);
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        Err(classify(what, out.status.code(), &stderr))
    }

    async fn run_json(&self, what: &str, args: &[String]) -> Result<Value> {
        let s = self.run(what, args).await?;
        serde_json::from_str(s.trim()).map_err(|e| RexError::Call {
            method: what.into(),
            msg: format!("bad json: {e}"),
        })
    }

    async fn api(&self, session: Option<&str>, method: &str, args: Value) -> Result<Value> {
        let mut a: Vec<String> = vec!["api".into(), "call".into()];
        if let Some(s) = session {
            a.push("-s".into());
            a.push(s.into());
        }
        a.push(method.into());
        a.push(args.to_string());
        self.run_json(method, &a).await
    }

    async fn block_method(&self, session: &str, block: &str, method: &str) -> Result<Value> {
        self.api(
            Some(session),
            "block.method",
            json!({"session_id": session, "block_id": block, "method": method}),
        )
        .await
    }

    async fn block_event(&self, session: &str, block: &str, event: Value) -> Result<()> {
        self.api(
            Some(session),
            "block.event",
            json!({"session_id": session, "block_id": block, "event": event}),
        )
        .await
        .map(|_| ())
    }
}

/// The cursor of a screen in the vt format, which ends with its position (`ESC [ row ; col H`).
fn cursor_of(vt: &str) -> Option<(usize, usize)> {
    if vt.contains("\u{1b}[?25l") {
        return None;
    }
    let (_, at) = vt.trim_end().strip_suffix('H')?.rsplit_once("\u{1b}[")?;
    let (row, col) = at.split_once(';')?;
    Some((row.parse().ok()?, col.parse().ok()?))
}

/// Map a failed rex invocation to an error. Only a failure to reach the
/// server (exit 4, killed, spawn failure, timeout) is `Unreachable`. Server
/// errors end in `(status=NNN code=...)`; 404 or exit 3 is `NotFound`; anything
/// else, including 5xx, is `Call`.
pub fn classify(what: &str, exit: Option<i32>, stderr: &str) -> RexError {
    let msg = stderr.trim().to_owned();
    // The structured tail is the last "(status=" in the message.
    let status = stderr
        .rfind("(status=")
        .map(|i| &stderr[i + "(status=".len()..])
        .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|n| n.parse::<u16>().ok());
    match (exit, status) {
        (Some(4) | None, _) => RexError::Unreachable(format!("{what}: {msg}")),
        (_, Some(404)) | (Some(3), _) => RexError::NotFound {
            method: what.into(),
            msg,
        },
        _ => RexError::Call {
            method: what.into(),
            msg,
        },
    }
}

fn truncate_label(label: &str) -> String {
    label.chars().take(MAX_LABEL).collect()
}

fn bad(method: &str, msg: &str) -> RexError {
    RexError::Call {
        method: method.into(),
        msg: msg.into(),
    }
}

fn str_field(v: &Value, k: &str) -> Option<String> {
    v.get(k).and_then(Value::as_str).map(str::to_owned)
}

/// The entries of a `{"sessions":[...]}` listing, `None` for one without a session id. A null
/// list is an empty one (Rex's schema allows it); no list at all when `v` has another shape.
pub(crate) fn session_entries(v: &Value) -> Option<Vec<Option<SessionInfo>>> {
    let all = match v.get("sessions")? {
        Value::Null => return Some(Vec::new()),
        all => all.as_array()?,
    };
    let entry = |s: &Value| {
        Some(SessionInfo {
            id: str_field(s, "session_id")?,
            label: str_field(s, "label").unwrap_or_default(),
        })
    };
    Some(all.iter().map(entry).collect())
}

#[async_trait]
impl Terminal for RexCli {
    async fn whoami(&self) -> Result<String> {
        let v = self
            .run_json("whoami", &["whoami".into(), "--json".into()])
            .await?;
        str_field(&v, "session_id").ok_or_else(|| bad("whoami", "no session_id"))
    }

    async fn sessions(&self) -> Result<Vec<SessionInfo>> {
        let v = self.api(None, "session.list", json!({})).await?;
        Ok(session_entries(&v)
            .into_iter()
            .flatten()
            .flatten()
            .collect())
    }

    async fn ensure_session(&self, name: &str) -> Result<()> {
        if name.starts_with('-') {
            return Err(bad("new", "session name must not start with '-'"));
        }
        // an id is Rex's to give: creating from it would only make a session labelled with it
        if name.starts_with("session:") {
            return Ok(());
        }
        let v = self.api(None, "session.list", json!({})).await?;
        let known = v
            .get("sessions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .any(|s| {
                ["session_id", "label"]
                    .iter()
                    .any(|k| str_field(s, k).as_deref() == Some(name))
            });
        if !known {
            self.run("new", &["new".into(), name.into()]).await?;
        }
        Ok(())
    }

    async fn open_window(&self, w: OpenWindow) -> Result<WindowRef> {
        if w.label.starts_with('-') {
            return Err(bad("window.new", "label must not start with '-'"));
        }
        let mut a: Vec<String> = vec![
            "window".into(),
            "new".into(),
            "-s".into(),
            w.session.clone(),
            truncate_label(&w.label),
            "-c".into(),
            w.cwd.clone(),
        ];
        if w.keep_open {
            a.push("--keep-open".into());
        }
        for (k, v) in &w.env {
            a.push("--env".into());
            a.push(format!("{k}={v}"));
        }
        a.extend(["--focus=false".into(), "--json".into(), "--".into()]);
        a.extend(w.argv.iter().cloned());
        let v = self.run_json("window.new", &a).await?;
        let window_id =
            str_field(&v, "window_id").ok_or_else(|| bad("window.new", "no window_id"))?;
        let block_id = v
            .get("block_ids")
            .and_then(|b| b.get(0))
            .and_then(Value::as_str)
            .ok_or_else(|| bad("window.new", "no block_ids"))?
            .to_owned();
        Ok(WindowRef {
            window_id,
            block_id,
        })
    }

    async fn set_label(&self, session: &str, window_id: &str, label: &str) -> Result<()> {
        self.api(
            Some(session),
            "session.set_window_label",
            json!({"session_id": session, "window_id": window_id, "label": truncate_label(label)}),
        )
        .await
        .map(|_| ())
    }

    async fn close_window(&self, session: &str, window_id: &str) -> Result<()> {
        self.api(
            Some(session),
            "session.close_window",
            json!({"session_id": session, "window_id": window_id}),
        )
        .await
        .map(|_| ())
    }

    async fn focus(&self, session: &str, window_id: &str) -> Result<()> {
        self.api(
            Some(session),
            "session.focus_window",
            json!({"session_id": session, "window_id": window_id}),
        )
        .await?;
        // Also ask the app client to select the window so the UI follows.
        let clients = self.api(None, "client.list", json!({})).await?;
        let apps: Vec<&Value> = clients
            .get("clients")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|c| {
                c.get("info")
                    .and_then(|i| i.get("kind"))
                    .and_then(Value::as_str)
                    == Some("app")
                    && c.get("connection_state").and_then(Value::as_str) != Some("lost")
            })
            .collect();
        let has_session = |c: &Value| {
            c.get("session_ids")
                .and_then(Value::as_array)
                .is_some_and(|ids| ids.iter().any(|i| i.as_str() == Some(session)))
        };
        let app = apps
            .iter()
            .find(|c| has_session(c))
            .or_else(|| apps.first())
            .and_then(|c| str_field(c, "client_id"));
        let Some(client_id) = app else {
            return Ok(());
        };
        self.api(
            None,
            "client.perform",
            json!({
                "client_id": client_id,
                "action": "session.select",
                "session_id": session,
                "args": {"session_id": session, "window_id": window_id},
                "origin": "api",
            }),
        )
        .await
        .map(|_| ())
    }

    async fn list_blocks(&self, session: Option<&str>) -> Result<Vec<BlockInfo>> {
        let sessions: Vec<String> = match session {
            Some(s) => vec![s.to_owned()],
            None => {
                let v = self.api(None, "session.list", json!({})).await?;
                v.get("sessions")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| str_field(s, "session_id"))
                            .collect()
                    })
                    .unwrap_or_default()
            }
        };
        let mut out = Vec::new();
        for s in sessions {
            let v = self
                .api(Some(&s), "session.list_blocks", json!({"session_id": s}))
                .await?;
            for b in v
                .get("blocks")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let Some(block_id) = str_field(b, "block_id") else {
                    continue;
                };
                out.push(BlockInfo {
                    session: s.clone(),
                    window_id: str_field(b, "window_id"),
                    block_id,
                    label: str_field(b, "label").unwrap_or_default(),
                });
            }
        }
        Ok(out)
    }

    async fn process(&self, session: &str, block: &str) -> Result<ProcState> {
        let v = self.block_method(session, block, "process").await?;
        if let Some(pid) = v
            .get("child")
            .and_then(|c| c.get("pid"))
            .and_then(Value::as_u64)
        {
            return Ok(ProcState::Running { pid: pid as u32 });
        }
        let code = match v.get("last_exit") {
            Some(Value::Object(o)) => o.get("exit_code").and_then(Value::as_i64),
            Some(Value::Number(n)) => n.as_i64(),
            _ => None,
        };
        match code {
            Some(c) => Ok(ProcState::Exited { code: c as i32 }),
            // No child and no recorded exit: the terminal never ran a program.
            None => Err(bad("process", "no child and no exit status")),
        }
    }

    async fn resume_records(&self, session: &str, block: &str) -> Result<Vec<ResumeRecord>> {
        let v = self
            .block_method(session, block, "program_resume_records")
            .await?;
        let mut out = Vec::new();
        for r in v
            .get("records")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let mut env = BTreeMap::new();
            match r.get("env") {
                Some(Value::Array(a)) => {
                    for e in a.iter().filter_map(Value::as_str) {
                        if let Some((k, val)) = e.split_once('=') {
                            env.insert(k.to_owned(), val.to_owned());
                        }
                    }
                }
                Some(Value::Object(o)) => {
                    for (k, val) in o {
                        if let Some(s) = val.as_str() {
                            env.insert(k.clone(), s.to_owned());
                        }
                    }
                }
                _ => {}
            }
            out.push(ResumeRecord {
                chosen: r.get("chosen").and_then(Value::as_bool).unwrap_or(false),
                trusted: r.get("trusted").and_then(Value::as_bool).unwrap_or(false),
                env,
                command: r
                    .get("command")
                    .and_then(Value::as_array)
                    .map(|c| {
                        c.iter()
                            .filter_map(|x| x.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default(),
            });
        }
        Ok(out)
    }

    async fn program_status(&self, session: &str, block: &str) -> Result<Vec<ProgramStatus>> {
        let v = self.block_method(session, block, "program_status").await?;
        Ok(v.get("records")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|r| ProgramStatus {
                id: str_field(r, "id"),
                state: ProgStatus::parse(&str_field(r, "state").unwrap_or_default()),
                app: str_field(r, "effective_app").or_else(|| str_field(r, "app")),
                kind: str_field(r, "kind"),
                msg: str_field(r, "msg"),
            })
            .filter(|p| !p.is_fleet_badge())
            .collect())
    }

    async fn capture(&self, session: &str, block: &str, lines: u32) -> Result<String> {
        let args: Vec<String> = ["capture", "-s", session, "-b", block, "--trim"]
            .map(String::from)
            .to_vec();
        let s = self.run("capture", &args).await?;
        let all: Vec<&str> = s.lines().collect();
        let start = all.len().saturating_sub(lines as usize);
        let mut out = all[start..].join("\n");
        if !out.is_empty() {
            out.push('\n');
        }
        Ok(out)
    }

    async fn cursor(&self, session: &str, block: &str) -> Result<Option<(usize, usize)>> {
        let args = json!({"format": "vt", "extra_cursor": true, "extra_modes": true});
        let v = self
            .api(
                Some(session),
                "block.method",
                json!({"session_id": session, "block_id": block, "method": "format", "args": args}),
            )
            .await?;
        Ok(cursor_of(&str_field(&v, "content").unwrap_or_default()))
    }

    async fn paste(&self, session: &str, block: &str, text: &str) -> Result<()> {
        self.block_event(
            session,
            block,
            json!({"type": "paste", "payload": {"text": text}}),
        )
        .await
    }

    async fn key(&self, session: &str, block: &str, key: &str) -> Result<()> {
        let args: Vec<String> = ["send-key", "-s", session, "-b", block, "--", key]
            .map(String::from)
            .to_vec();
        self.run("send-key", &args).await.map(|_| ())
    }

    async fn events(&self) -> Result<mpsc::Receiver<RexEvent>> {
        let (tx, rx) = mpsc::channel(256);
        let this = self.clone();
        tokio::spawn(async move { this.event_loop(tx).await });
        Ok(rx)
    }
}

impl RexCli {
    async fn event_loop(&self, tx: mpsc::Sender<RexEvent>) {
        let mut backoff = self.backoff_initial;
        loop {
            let mut cmd = self.command();
            cmd.args(["--autostart=false", "events", "--all", "--json"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                // the stream child must not outlive this loop (tx closed, task dropped)
                .kill_on_drop(true);
            let mut got_line = false;
            if let Ok(mut child) = cmd.spawn()
                && let Some(out) = child.stdout.take()
            {
                let mut lines = BufReader::new(out).lines();
                loop {
                    tokio::select! {
                        _ = tx.closed() => return,
                        line = lines.next_line() => match line {
                            Ok(Some(l)) => {
                                got_line = true;
                                for ev in parse_events(&l) {
                                    if tx.send(ev).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            _ => break,
                        }
                    }
                }
                let _ = child.kill().await;
            }
            if tx.send(RexEvent::Disconnected).await.is_err() {
                return;
            }
            if got_line {
                backoff = self.backoff_initial;
            }
            tokio::select! {
                _ = tx.closed() => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(self.backoff_cap);
        }
    }
}

/// Map one JSON line from `rex events --all --json` to a `RexEvent`.
/// Lines are `{"type":"session_event","payload":{"session_id","event":{"type","payload"}}}`
/// for session events; blank lines are skipped.
pub fn parse_event(line: &str) -> Option<RexEvent> {
    parse_events(line).into_iter().next()
}

/// Map one line of `rex events --all --json` to events. One line can yield
/// several (a `program_status_removed` lists ids) or none (a removal with no
/// ids, or a blank line). Shapes were captured from rex 1.0.1.
pub fn parse_events(line: &str) -> Vec<RexEvent> {
    let line = line.trim();
    if line.is_empty() {
        return vec![];
    }
    let Ok(v) = serde_json::from_str::<Value>(line) else {
        return vec![RexEvent::Other(Value::String(line.to_owned()))];
    };
    if v.get("type").and_then(Value::as_str) != Some("session_event") {
        return vec![RexEvent::Other(v)];
    }
    let outer = v.get("payload").cloned().unwrap_or(Value::Null);
    let session = str_field(&outer, "session_id");
    let ev = outer.get("event").cloned().unwrap_or(Value::Null);
    let p = ev.get("payload").cloned().unwrap_or(Value::Null);
    let s = |k: &str| str_field(&p, k);
    let mapped: Option<Vec<RexEvent>> = match ev.get("type").and_then(Value::as_str) {
        Some("window_created") => {
            s("window_id").map(|window_id| vec![RexEvent::WindowOpened { session, window_id }])
        }
        Some("window_closed") => {
            s("window_id").map(|window_id| vec![RexEvent::WindowClosed { session, window_id }])
        }
        Some("block_closed") => {
            s("block_id").map(|block_id| vec![RexEvent::BlockClosed { session, block_id }])
        }
        Some("window_label_changed") => match (s("window_id"), s("label")) {
            (Some(window_id), Some(label)) => Some(vec![RexEvent::LabelChanged {
                session,
                window_id,
                label,
            }]),
            _ => None,
        },
        Some("block_event") => block_event(session, &p),
        _ => None,
    };
    mapped.unwrap_or_else(|| vec![RexEvent::Other(v)])
}

fn block_event(session: Option<String>, p: &Value) -> Option<Vec<RexEvent>> {
    let block_id = str_field(p, "block_id")?;
    let inner = p.get("payload").cloned().unwrap_or(Value::Null);
    match p.get("name").and_then(Value::as_str)? {
        "program_resume_changed" => Some(vec![RexEvent::ResumeChanged { session, block_id }]),
        "process_changed" => Some(vec![RexEvent::ProcessChanged { session, block_id }]),
        "child_exited" => {
            let code = inner.get("exit_code").and_then(Value::as_i64).unwrap_or(-1) as i32;
            Some(vec![RexEvent::BlockExited {
                session,
                block_id,
                code,
            }])
        }
        "program_status_changed" => {
            let r = inner.get("record").cloned().unwrap_or(Value::Null);
            let id = str_field(&inner, "id").filter(|s| !s.is_empty());
            let app = str_field(&r, "effective_app").or_else(|| str_field(&r, "app"));
            if super::is_fleet_badge(id.as_deref(), app.as_deref()) {
                return Some(vec![]);
            }
            Some(vec![RexEvent::ProgramStatus {
                session,
                block_id,
                id,
                state: ProgStatus::parse(&str_field(&r, "state").unwrap_or_default()),
                kind: str_field(&r, "kind")
                    .filter(|k| matches!(k.as_str(), "permission" | "question" | "auth")),
                app,
                msg: str_field(&r, "msg"),
            }])
        }
        "program_status_removed" => {
            let ids = inner.get("ids").and_then(Value::as_array)?;
            Some(
                ids.iter()
                    .filter(|i| !super::is_fleet_badge(i.as_str(), None))
                    .map(|i| RexEvent::ProgramStatusRemoved {
                        session: session.clone(),
                        block_id: block_id.clone(),
                        id: i.as_str().filter(|s| !s.is_empty()).map(str::to_owned),
                    })
                    .collect(),
            )
        }
        _ => None,
    }
}
