//! `runs/<project>/<ticket>/`: open runs are adopted in place (their run dir stays the bash
//! dir, the live worker's `FLEET_RUN` points there), queued runs are re-queued. Closed run
//! dirs and `archive/` are not imported; their outcomes are.

use std::path::{Path, PathBuf};

use super::bash::{nonempty, parse_local, read_json, sorted_entries, str_of, watch_alive};
use crate::paths::RunKind;
use crate::project::validate_ticket;
use crate::state::RunState;

#[derive(Debug, Clone)]
pub struct PlannedRun {
    pub project: String,
    /// The ticket (a `<t>-review` dir is ticket `<t>`, kind review).
    pub ticket: String,
    pub kind: RunKind,
    pub dir: PathBuf,
    /// `run:<project>/<dir name>:<launch id>`
    pub key: String,
    pub queued: bool,
    pub state: RunState,
    pub root: Option<PathBuf>,
    pub runtime: Option<String>,
    pub persona: Option<String>,
    /// The bash meta model, `None` when empty (the persona default is resolved on apply).
    pub model: Option<String>,
    pub effort: Option<String>,
    pub cwd: Option<PathBuf>,
    pub rex_session: Option<String>,
    pub rounds: Option<u32>,
    pub oc_session: Option<String>,
    /// The bash `session_id` (or `launch_id`); a new UUID is made on apply when absent.
    pub session_id: Option<String>,
    pub block_id: Option<String>,
    pub window_id: Option<String>,
    pub started_at: Option<i64>,
    pub messages: i64,
    pub oc_base: Option<i64>,
    /// `queued.json` `at`.
    pub enqueued_at: Option<i64>,
    pub brief: Option<PathBuf>,
}

#[derive(Debug, Default)]
pub(crate) struct RunsPlan {
    pub runs: Vec<PlannedRun>,
    pub skipped: Vec<(String, String)>,
    pub refused: Vec<String>,
}

fn state_of(status: &str) -> Option<RunState> {
    Some(match status {
        "working" => RunState::Running,
        "blocked" => RunState::Blocked,
        "review" | "done" => RunState::Review,
        "failed" => RunState::Failed,
        _ => return None,
    })
}

/// The value after `--flag` in a spawn argument list.
fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .filter(|v| !v.is_empty() && !v.starts_with("--"))
        .cloned()
}

pub(crate) fn plan(home: &Path, marked: &dyn Fn(&str, &str) -> bool) -> RunsPlan {
    let mut out = RunsPlan::default();
    for (project, pdir) in sorted_entries(&home.join("runs")) {
        if project.starts_with('.') || !pdir.is_dir() {
            continue;
        }
        if watch_alive(home, &project) {
            out.refused.push(format!(
                "bash watch running for {project}: run fleet adopt first"
            ));
            continue;
        }
        for (name, dir) in sorted_entries(&pdir) {
            // `.watch/`, `archive/` and plain files are bookkeeping, not runs
            if name.starts_with('.') || name == "archive" || !dir.is_dir() {
                continue;
            }
            let rel = format!("runs/{project}/{name}");
            let (ticket, kind) = match name.strip_suffix("-review") {
                Some(t) if validate_ticket(t).is_ok() => (t.to_owned(), RunKind::Review),
                _ => {
                    if validate_ticket(&name).is_err() {
                        out.skipped.push((rel, "invalid ticket id".into()));
                        continue;
                    }
                    (name.clone(), RunKind::Work)
                }
            };
            if dir.join("closed").exists() {
                continue;
            }
            match one(&project, &name, ticket, kind, &dir, marked) {
                Ok(Some(r)) => out.runs.push(r),
                Ok(None) => {}
                Err(why) => out.skipped.push((rel, why)),
            }
        }
    }
    out
}

fn one(
    project: &str,
    name: &str,
    ticket: String,
    kind: RunKind,
    dir: &Path,
    marked: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<PlannedRun>, String> {
    let meta = read_json(&dir.join("meta.json"));
    let queued = read_json(&dir.join("queued.json"));
    let m = meta.clone().unwrap_or(serde_json::Value::Null);
    let status = std::fs::read_to_string(dir.join("status")).unwrap_or_default();
    let status = status.lines().next().unwrap_or("").trim().to_owned();
    let real_rt = nonempty(&m, "runtime").filter(|r| r != "-");
    let root = nonempty(&m, "root").map(PathBuf::from);
    let mut r = PlannedRun {
        project: project.to_owned(),
        ticket,
        kind,
        dir: dir.to_path_buf(),
        key: String::new(),
        queued: false,
        state: RunState::Queued,
        root,
        runtime: real_rt.clone(),
        persona: nonempty(&m, "persona"),
        model: nonempty(&m, "model"),
        effort: nonempty(&m, "effort"),
        cwd: nonempty(&m, "cwd").map(PathBuf::from),
        rex_session: nonempty(&m, "rex_session"),
        rounds: m.get("rounds").and_then(|x| x.as_u64()).map(|n| n as u32),
        oc_session: nonempty(&m, "oc_session"),
        session_id: None,
        block_id: None,
        window_id: None,
        started_at: None,
        messages: 0,
        oc_base: None,
        enqueued_at: None,
        brief: None,
    };
    if let Some(q) = queued {
        let args: Vec<String> = q
            .get("args")
            .and_then(|a| a.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        r.queued = true;
        r.state = RunState::Queued;
        r.runtime = flag(&args, "--runtime").or(real_rt);
        r.persona = flag(&args, "--persona").or(r.persona);
        r.model = flag(&args, "--model").or(r.model);
        r.effort = flag(&args, "--effort").or(r.effort);
        r.rounds = flag(&args, "--rounds")
            .and_then(|n| n.parse().ok())
            .or(r.rounds);
        r.cwd = nonempty(&q, "cwd").map(PathBuf::from).or(r.cwd);
        r.rex_session = nonempty(&q, "rex_session").or(r.rex_session);
        r.enqueued_at = q.get("at").and_then(|a| a.as_i64());
        let brief = nonempty(&q, "brief").map(PathBuf::from);
        r.brief = brief.filter(|b| b.exists()).or_else(|| {
            let b = dir.join("brief.md");
            b.exists().then_some(b)
        });
        // a queued run has no worker, so no session, block or window
        r.oc_session = None;
        r.key = format!("run:{project}/{name}:queued");
    } else {
        if meta.is_none() || m.get("runtime").is_none() || r.runtime.is_none() {
            return Err("no meta.json with a launch".into());
        }
        r.state = state_of(&status).ok_or_else(|| format!("unknown status {status:?}"))?;
        r.session_id = nonempty(&m, "session_id").or_else(|| nonempty(&m, "launch_id"));
        r.block_id = nonempty(&m, "block_id");
        r.window_id = nonempty(&m, "window_id");
        r.started_at = str_of(&m, "launch_started")
            .or_else(|| str_of(&m, "started"))
            .and_then(parse_local);
        let int = |k: &str| m.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
        r.messages = (int("messages") - int("recorded_messages")).max(0);
        r.oc_base = m.get("oc_base").and_then(|x| x.as_i64());
        let lid = r.session_id.clone().unwrap_or_else(|| "0".into());
        r.key = format!("run:{project}/{name}:{lid}");
    }
    if marked("bash", &r.key) {
        return Ok(None);
    }
    Ok(Some(r))
}
