//! Spawn: enqueue a run (`prepare_run`, cheap, called inside the RPC), then open its tab
//! (`launch`, run by the daemon after the reply; the queue's `Spawner::start` is `launch` with
//! `Cause::Scheduler`, relaunch uses the other causes).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::clock::Clock;
use crate::config::{Config, ExecLevel, ExecSpec, Templates, host_allowed};
use crate::events::{Hub, raise_needs_owner};
use crate::guard::{GuardSpec, write_run_files};
use crate::notify::Notifier;
use crate::paths::{Paths, RunKind};
use crate::project::{Project, validate_ticket};
use crate::protocol::{SpawnParams, WorktreeReq};
use crate::queue::Spawner;
use crate::rex::{OpenWindow, ProcState, Terminal};
use crate::state::{Cause, RunState};
use crate::store::{
    LaunchRow, NewLaunch, NewRun, Outcome, RunId, RunParams, RunRow, Store, Verdict,
};
use crate::tracker::{LocalTracker, Tracker};
use crate::{Error, Result};

const GOAL_TEMPLATE: &str = include_str!("../templates/goal.txt");
/// Where the goal condition ends and the standard sentences begin.
const GOAL_TAIL_MARKER: &str = ". Start by loading";

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn io(path: &Path, e: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source: e,
    }
}

/// Everything spawning needs from the daemon.
pub struct SpawnCtx {
    pub store: Arc<dyn Store>,
    pub hub: Arc<Hub>,
    pub term: Arc<dyn Terminal>,
    pub notifier: Arc<dyn Notifier>,
    pub clock: Arc<dyn Clock>,
    pub paths: Paths,
    /// Merged config of a project by name.
    pub cfg_for: Arc<dyn Fn(&str) -> Config + Send + Sync>,
    /// Pause between screen polls while the folder-trust prompt may show (1 s in the daemon).
    pub trust_poll: Duration,
    /// Builds the project's tracker (title and brief of a tracked ticket). Set once by the
    /// daemon; empty means the local folder tracker.
    pub tracker_opener: std::sync::OnceLock<Arc<dyn crate::tracker::TrackerOpener>>,
}

/// What `prepare_run` records for `launch`: the store has no columns for these.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct SpawnFile {
    pub(crate) title: String,
    #[serde(default)]
    pub(crate) goal: Option<String>,
    #[serde(default)]
    pub(crate) project_root: String,
    #[serde(default)]
    pub(crate) worktree: Option<WorktreeReq>,
}

/// Window label: `"<ticket> <state> <title>"`. Rex truncates it (`Terminal::set_label`).
pub fn label(ticket: &str, state: &str, title: &str) -> String {
    format!("{ticket} {state} {title}")
}

/// Goal text from the `goal` template (override in config `[templates]`, else the embedded one).
/// `condition` replaces only the goal condition (the text after `/goal `); the prefix and the
/// standard sentences stay. `relaunch` picks the relaunch sentence; on a first launch the extra
/// only names a non-empty `inbox.now.md`.
pub fn goal_text(
    tpl: &Templates,
    ticket: &str,
    run_dir: &Path,
    relaunch: bool,
    condition: Option<&str>,
) -> String {
    goal_text_on(tpl, ticket, run_dir, relaunch, condition, None)
}

/// `goal_text` for a run placed on `host` (`remote:<host>`): adds the sentence that sends
/// builds and tests to the host.
pub fn goal_text_on(
    tpl: &Templates,
    ticket: &str,
    run_dir: &Path,
    relaunch: bool,
    condition: Option<&str>,
    host: Option<&str>,
) -> String {
    let mut text = tpl
        .0
        .get("goal")
        .map(String::as_str)
        .unwrap_or(GOAL_TEMPLATE)
        .trim_end()
        .to_string();
    let mut appended = None;
    if let Some(c) = condition {
        let c = c.trim().trim_end_matches('.');
        match text.find(GOAL_TAIL_MARKER) {
            Some(i) => text = format!("/goal {c}{}", &text[i..]),
            // a custom template without the marker: keep the override, never drop it
            None => appended = Some(c.to_string()),
        }
    }
    let rd = run_dir.display();
    let now = run_dir.join("inbox.now.md");
    let has_inbox = std::fs::metadata(&now).is_ok_and(|m| m.len() > 0);
    let extra = if relaunch {
        let inb = if has_inbox {
            format!(", {rd}/inbox.now.md (new manager messages)")
        } else {
            String::new()
        };
        format!(
            " This is a relaunch: read {rd}/report.md (if any){inb} and git status first, then continue."
        )
    } else if has_inbox {
        format!(" Manager messages are waiting in {rd}/inbox.now.md: read it after the brief.")
    } else {
        String::new()
    };
    let extra = match host {
        Some(h) => format!(
            "{extra} Builds and tests run on host {h}: $FLEET_BIN vm sync, then $FLEET_BIN vm run -- <cmd>. Nothing heavy runs on this machine."
        ),
        None => extra,
    };
    let mut out = text
        .replace("{ticket}", ticket)
        .replace("{run_dir}", &rd.to_string())
        .replace("{extra}", &extra);
    if let Some(c) = appended {
        out = format!("{out} Goal condition: {c}.");
    }
    out
}

fn write(path: &Path, text: &str) -> Result<()> {
    std::fs::write(path, text).map_err(|e| io(path, e))
}

fn new_uuid() -> Result<String> {
    use std::io::Read;
    let mut b = [0u8; 16];
    let p = Path::new("/dev/urandom");
    std::fs::File::open(p)
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| io(p, e))?;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    ))
}

/// Resolve an exec request against the level in force (`current`, config or the run's own):
/// the level only tightens, and `remote:<h>` needs a `[[hosts]]` entry the project may use.
/// Returns the level and its host (`None` unless the level is `Remote`). No request keeps the
/// current level and the configured host.
pub(crate) fn resolve_exec(
    cfg: &Config,
    project: &str,
    current: ExecLevel,
    current_host: Option<&str>,
    req: Option<&str>,
) -> Result<(ExecLevel, Option<String>)> {
    let (level, host) = match req {
        Some(s) => {
            let spec: ExecSpec = s.parse().map_err(err)?;
            (current.tighten(spec.level)?, spec.host)
        }
        None => (current, current_host.map(str::to_owned)),
    };
    if level != ExecLevel::Remote {
        return Ok((level, None));
    }
    let Some(h) = host else {
        return Err(err("remote exec needs a host: use remote:<host>"));
    };
    let Some(hc) = cfg.host(&h) else {
        return Err(err(format!("no [[hosts]] entry named {h}")));
    };
    host_allowed(&cfg.requires, hc)
        .map_err(|e| err(format!("project {project} may not run on host {h}: {e}")))?;
    Ok((level, Some(h)))
}

/// Guard spec of a run at `exec` (and `host` when remote) from the project config.
pub(crate) fn guard_spec(cfg: &Config, exec: ExecLevel, host: Option<String>) -> GuardSpec {
    GuardSpec {
        exec,
        secrets_allow: cfg.guards.secrets_allow.clone(),
        block: cfg
            .guards
            .exec
            .get(&exec)
            .map(|g| g.block.clone())
            .unwrap_or_default(),
        host,
    }
}

/// Enqueue: validate, resolve the brief, insert the run `queued`, then create the run dir and
/// its files. Nothing slow runs here (no worktree, no window): the daemon calls `launch` after
/// replying.
pub async fn prepare_run(
    ctx: &SpawnCtx,
    project: &Project,
    cfg: &Config,
    p: &SpawnParams,
) -> Result<RunRow> {
    let ticket = p.ticket.as_str();
    validate_ticket(ticket)?;
    let prev = ctx
        .store
        .find_run(&project.name, ticket, RunKind::Work)
        .await?;
    if prev.as_ref().is_some_and(|r| r.state != RunState::Closed) {
        // --force is not a double start in M1: an open run is never replaced here.
        return Err(err(format!("{ticket} already has an open run")));
    }
    let (exec, exec_host) = resolve_exec(
        cfg,
        &project.name,
        cfg.exec.level,
        cfg.exec.host.as_deref(),
        p.exec.as_deref(),
    )?;
    let runtime = p
        .runtime
        .clone()
        .unwrap_or_else(|| cfg.defaults.runtime.clone());
    if !cfg.runtimes.contains_key(&runtime) {
        return Err(err(format!("unknown runtime {runtime:?}")));
    }
    if let Some(w) = &p.worktree
        && (w.branch.is_empty() || w.branch.starts_with('-'))
    {
        return Err(err(format!("invalid branch name {:?}", w.branch)));
    }
    let persona = p
        .persona
        .clone()
        .unwrap_or_else(|| cfg.defaults.persona.clone());
    // No model asked for: book what is launched, the persona's failover chain start for this
    // runtime, so the first failover moves to the entry after it.
    let model = p
        .model
        .clone()
        .or_else(|| cfg.defaults.model.clone())
        .or_else(|| {
            cfg.failover_chain.get(&persona)?.iter().find_map(|e| {
                e.split_once(':')
                    .filter(|(rt, _)| *rt == runtime)
                    .map(|(_, m)| m.to_owned())
            })
        });
    let effort = p.effort.clone().or_else(|| cfg.defaults.effort.clone());

    let tracked = tracked_ticket(ctx, project, cfg, ticket).await;
    let title = tracked
        .as_ref()
        .map(|t| t.title.clone())
        .unwrap_or_else(|| ticket.to_string());
    let brief = match (&p.brief_path, &tracked) {
        (Some(f), _) => {
            let f = Path::new(f);
            std::fs::read_to_string(f).map_err(|e| io(f, e))?
        }
        (None, Some(t)) => format!("# {}\n\n{}", t.title, t.body),
        (None, None) => {
            return Err(err(
                "no brief: pass --brief FILE or add .fleet/tickets/<ID>.md",
            ));
        }
    };

    let attempt = prev.map(|r| r.attempt + 1).unwrap_or(1);
    let run_dir = ctx
        .paths
        .run_dir(&project.name, ticket, RunKind::Work, attempt);
    let spec = guard_spec(cfg, exec, exec_host.clone());
    ctx.store.upsert_project(project).await?;
    let new = NewRun {
        project: project.name.clone(),
        ticket: ticket.to_string(),
        kind: RunKind::Work,
        parent_run: None,
        exec,
        exec_host,
        runtime: Some(runtime),
        persona: Some(persona),
        model,
        effort,
        // with a worktree the real cwd is only known once `launch` created it
        cwd: Some(
            p.cwd
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_else(|| project.root.clone()),
        ),
        rex_session: p.rex_session.clone(),
        run_dir: run_dir.clone(),
        priority: 0,
        review_sha: None,
    };
    let sf = SpawnFile {
        title,
        goal: p.goal.clone(),
        project_root: project.root.display().to_string(),
        worktree: p.worktree.clone(),
    };
    let run = enqueue_run(ctx, new, &brief, &spec, &sf).await?;
    crate::tracker::outbox::enqueue_logged(
        &*ctx.store,
        &*ctx.clock,
        &project.name,
        ticket,
        crate::tracker::outbox::OutboxOp::SetState(crate::tracker::TicketState::InProgress),
    )
    .await;
    Ok(run)
}

/// Longest a spawn waits for the tracker (open plus read).
const TRACKER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// `FLEET_TRACKER_TIMEOUT_MS` overrides the wait (tests).
fn tracker_timeout() -> Duration {
    std::env::var("FLEET_TRACKER_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map_or(TRACKER_READ_TIMEOUT, Duration::from_millis)
}

/// The tracked ticket (title and body) from the project's tracker. When the tracker cannot
/// be opened or does not answer, the local folder tracker is tried; `None` when neither knows
/// the ticket. The spawn never fails on a tracker outage.
async fn tracked_ticket(
    ctx: &SpawnCtx,
    project: &Project,
    cfg: &Config,
    ticket: &str,
) -> Option<crate::tracker::Ticket> {
    if let Some(opener) = ctx.tracker_opener.get() {
        // opening can wait on a 1Password prompt: bound it together with the read
        let read = async {
            let tracker = opener.open(&cfg.tracker, &project.root).await.ok()?;
            tracker.get(ticket).await.ok()
        };
        if let Ok(Some(t)) = tokio::time::timeout(tracker_timeout(), read).await {
            return Some(t);
        }
    }
    LocalTracker::new(project.root.join(&cfg.tracker.dir))
        .get(ticket)
        .await
        .ok()
}

/// Insert the run `queued`, then create its run dir and files; the dir is removed and the run
/// cancelled when that fails. Shared by `prepare_run` and the review flow.
pub(crate) async fn enqueue_run(
    ctx: &SpawnCtx,
    new: NewRun,
    brief: &str,
    spec: &GuardSpec,
    sf: &SpawnFile,
) -> Result<RunRow> {
    let run_dir = new.run_dir.clone();
    let run = ctx.store.insert_run(new).await?;
    if let Err(e) = write_run_dir(ctx, &run_dir, brief, spec, sf) {
        // never leave an orphan dir or a run that can never start
        let _ = std::fs::remove_dir_all(&run_dir);
        let _ = ctx
            .store
            .transition(run.id, RunState::Closed, Cause::Cancel, Some(e.to_string()))
            .await;
        return Err(e);
    }
    Ok(run)
}

fn write_run_dir(
    ctx: &SpawnCtx,
    run_dir: &Path,
    brief: &str,
    spec: &GuardSpec,
    sf: &SpawnFile,
) -> Result<()> {
    std::fs::create_dir_all(run_dir).map_err(|e| io(run_dir, e))?;
    write(&run_dir.join("brief.md"), brief)?;
    write(&run_dir.join("status"), "queued\n")?;
    let inbox = run_dir.join("inbox.md");
    if !inbox.exists() {
        write(&inbox, "")?;
    }
    write_run_files(run_dir, spec, &ctx.paths.fleet_bin)?;
    let text = serde_json::to_string_pretty(sf).map_err(|e| err(e.to_string()))?;
    write(&run_dir.join("spawn.json"), &text)
}

/// Argv of the worker: runtime command and args with placeholders filled, model and effort
/// flags when set, the goal last.
fn build_argv(cfg: &Config, run: &RunRow, launch_id: &str, goal: &str) -> Result<Vec<String>> {
    let runtime = run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
    let rt = cfg
        .runtimes
        .get(runtime)
        .ok_or_else(|| err(format!("unknown runtime {runtime:?}")))?;
    let fill = |s: &str| {
        s.replace(
            "{persona}",
            run.persona.as_deref().unwrap_or(&cfg.defaults.persona),
        )
        .replace("{project}", &run.project)
        .replace("{ticket}", &run.ticket)
        .replace("{launch_id}", launch_id)
        .replace("{run_dir}", &run.run_dir)
    };
    let mut argv = vec![rt.command.clone()];
    argv.extend(rt.args.iter().map(|a| fill(a)));
    if let (Some(flag), Some(m)) = (&rt.model_flag, &run.model) {
        argv.extend([flag.clone(), m.clone()]);
    }
    if let (Some(flag), Some(e)) = (&rt.effort_flag, &run.effort) {
        argv.extend([flag.clone(), e.clone()]);
    }
    argv.push(goal.to_string());
    Ok(argv)
}

/// Move undelivered `inbox.md` to `inbox.now.md` and `inbox.delivered.md`, empty it.
fn deliver_inbox(run_dir: &Path) -> Result<()> {
    use std::io::Write;
    let (inbox, now, delivered) = (
        run_dir.join("inbox.md"),
        run_dir.join("inbox.now.md"),
        run_dir.join("inbox.delivered.md"),
    );
    let _ = std::fs::remove_file(&now);
    let text = std::fs::read_to_string(&inbox).unwrap_or_default();
    if !text.is_empty() {
        write(&now, &text)?;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&delivered)
            .map_err(|e| io(&delivered, e))?;
        f.write_all(text.as_bytes())
            .map_err(|e| io(&delivered, e))?;
    }
    write(&inbox, "")
}

fn stamp(clock: &dyn Clock) -> String {
    clock
        .now()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%F %T")
        .to_string()
}

/// `meta.json`: for humans and bash-era tools (`light` is read by the bash `buildlock`,
/// `kind` by the report gate); the store is the truth. Rewritten on every launch.
fn write_meta(
    run: &RunRow,
    launch_id: &str,
    started: &str,
    window: Option<(&str, &str)>,
) -> Result<()> {
    let meta = serde_json::json!({
        "ticket": run.ticket,
        "project": run.project,
        "kind": run.kind.as_str(),
        "runtime": run.runtime,
        "persona": run.persona,
        "model": run.model,
        "effort": run.effort,
        "exec": run.exec.as_str(),
        "light": run.exec != ExecLevel::Local,
        "launch_id": launch_id,
        "launch_started": started,
        "window_id": window.map(|w| w.0),
        "block_id": window.map(|w| w.1),
    });
    let text = serde_json::to_string_pretty(&meta).map_err(|e| err(e.to_string()))?;
    write(&Path::new(&run.run_dir).join("meta.json"), &text)
}

/// Queue entry point: the run is claimed (`spawning`) or still `queued`.
pub async fn start(ctx: &SpawnCtx, id: RunId) -> Result<Option<TrustTask>> {
    launch(ctx, id, Cause::Scheduler).await
}

/// The detached folder-trust watcher of a launch (tests join it; the daemon drops it).
pub type TrustTask = tokio::task::JoinHandle<()>;

/// What a failed launch had already created, to undo it.
#[derive(Default)]
struct Progress {
    launch_id: Option<String>,
    window: Option<(String, String)>,
    trust: Option<TrustTask>,
}

/// The launch of this run that is still alive: its tab has a running process.
async fn live_launch(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<LaunchRow>> {
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    let Some(prev) = ctx.store.latest_launch(run.id).await? else {
        return Ok(None);
    };
    let alive = prev.ended_at.is_none()
        && prev.window_id.is_some()
        && match &prev.block_id {
            Some(b) => matches!(
                ctx.term.process(&session, b).await,
                Ok(ProcState::Running { .. })
            ),
            None => false,
        };
    Ok(alive.then_some(prev))
}

/// A run that is `queued` or `spawning` while its launch is alive (the daemon died between
/// opening the tab and recording `running`): adopt the launch instead of opening a second tab.
/// A queued run is claimed first. The run moves to `running` by `SpawnOk`, `meta.json` gets the
/// open launch's window and block, and the folder-trust watcher starts.
async fn adopt_live(ctx: &SpawnCtx, run: RunRow, live: LaunchRow) -> Result<Option<TrustTask>> {
    let run = if run.state == RunState::Queued {
        if !ctx.store.claim_queued(run.id).await? {
            return Ok(None);
        }
        ctx.store.get_run(run.id).await?
    } else {
        run
    };
    if run.state != RunState::Spawning {
        return Ok(None);
    }
    tracing::warn!(ticket = %run.ticket, launch = %live.id, "run has a live launch; adopting it");
    ctx.store
        .transition(run.id, RunState::Running, Cause::SpawnOk, None)
        .await?;
    let (Some(window), Some(block)) = (live.window_id.clone(), live.block_id.clone()) else {
        return Ok(None);
    };
    let run_dir = PathBuf::from(&run.run_dir);
    // the launch's own stamp, so the watcher stops when the worker rewrites the status
    let started = std::fs::read_to_string(run_dir.join("status"))
        .ok()
        .and_then(|t| {
            t.lines()
                .nth(1)
                .and_then(|l| l.strip_prefix("spawned "))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| stamp(ctx.clock.as_ref()));
    write_meta(&run, &live.id, &started, Some((&window, &block)))?;
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    let (term, poll, ticket) = (ctx.term.clone(), ctx.trust_poll, run.ticket.clone());
    Ok(Some(tokio::spawn(async move {
        accept_trust(
            term.as_ref(),
            poll,
            &session,
            &block,
            &run_dir,
            &started,
            &ticket,
        )
        .await;
    })))
}

/// Open the run's tab: queued to spawning to running, or failed. `cause` is `Scheduler` for the
/// queue (the run is already claimed, or still queued and claimed here) and `Relaunch` or
/// `RelaunchReplace` for relaunch (the run moves to `spawning` here). A run that was closed
/// while it waited stays closed and opens nothing. Any error after the claim fails the run,
/// ends the launch and raises NEEDS_OWNER `spawn_failed`: no run is left in `spawning`.
pub async fn launch(ctx: &SpawnCtx, id: RunId, cause: Cause) -> Result<Option<TrustTask>> {
    let run = ctx.store.get_run(id).await?;
    let run = if cause == Cause::Scheduler {
        if matches!(run.state, RunState::Queued | RunState::Spawning)
            && let Some(live) = live_launch(ctx, &run).await?
        {
            // a live launch exists: never a second tab, never moved back to queued
            return adopt_live(ctx, run, live).await;
        }
        let run = if run.state == RunState::Queued {
            if !ctx.store.claim_queued(id).await? {
                return Ok(None);
            }
            ctx.store.get_run(id).await?
        } else {
            run
        };
        if run.state != RunState::Spawning {
            return Ok(None);
        }
        // A requeued dead worker had queue precedence only to be placed.
        if run.priority != 0 {
            ctx.store
                .update_run_params(
                    id,
                    RunParams {
                        priority: Some(0),
                        ..Default::default()
                    },
                )
                .await?;
        }
        run
    } else {
        if run.state == RunState::Closed {
            return Ok(None);
        }
        crate::state::check(run.state, RunState::Spawning, cause)?;
        let cfg = (ctx.cfg_for)(&run.project);
        if let Some(session) = run.rex_session.clone().or_else(|| cfg.rex_session.clone()) {
            retire_previous(ctx, &run, &session).await?;
        }
        ctx.store
            .transition(id, RunState::Spawning, cause, None)
            .await?
    };
    let mut progress = Progress::default();
    match launch_inner(ctx, &run, cause, &mut progress).await {
        Ok(()) => Ok(progress.trust.take()),
        Err(e) => {
            let reason = e.to_string();
            fail_launch(ctx, &run, progress, reason.clone()).await?;
            // The queue reads the failed run from the store; an operator command (relaunch,
            // say) must hear about it.
            if cause == Cause::Scheduler {
                Ok(None)
            } else {
                Err(err(format!("spawn failed: {reason}")))
            }
        }
    }
}

async fn fail_launch(
    ctx: &SpawnCtx,
    run: &RunRow,
    progress: Progress,
    reason: String,
) -> Result<()> {
    let text = format!("spawn failed: {reason}");
    tracing::warn!(ticket = %run.ticket, %text, "launch failed");
    if let Some((session, window)) = &progress.window {
        let _ = ctx.term.close_window(session, window).await;
    }
    if let Some(l) = &progress.launch_id {
        let _ = ctx.store.end_launch(l, Verdict::Abandoned, None).await;
    }
    // `spawning` fails by SpawnFailed, `running` (a late error) by Daemon; anything else was
    // closed meanwhile and stays as it is
    let cause = match ctx.store.get_run(run.id).await?.state {
        RunState::Spawning => Cause::SpawnFailed,
        RunState::Running => Cause::Daemon,
        _ => return Ok(()),
    };
    let _ = write(
        &Path::new(&run.run_dir).join("status"),
        &format!("failed\n{text}\n"),
    );
    let failed = ctx
        .store
        .transition(run.id, RunState::Failed, cause, Some(text.clone()))
        .await?;
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        &failed,
        "spawn_failed",
        &text,
    )
    .await
}

/// The `/goal <condition>` line a worker needs typed again after a blocked or review wait:
/// the run's stored goal (or the template default), cut before the "Start by loading" tail.
pub fn goal_command(ctx: &SpawnCtx, run: &RunRow) -> Result<String> {
    let run_dir = PathBuf::from(&run.run_dir);
    let sf_path = run_dir.join("spawn.json");
    let sf: SpawnFile =
        serde_json::from_str(&std::fs::read_to_string(&sf_path).map_err(|e| io(&sf_path, e))?)
            .map_err(|e| err(format!("{}: {e}", sf_path.display())))?;
    let cfg = (ctx.cfg_for)(&run.project);
    let text = goal_text(
        &cfg.templates,
        &run.ticket,
        &run_dir,
        false,
        sf.goal.as_deref(),
    );
    Ok(match text.find(GOAL_TAIL_MARKER) {
        Some(i) => text[..i].to_owned(),
        None => text,
    })
}

/// Book the previous launch of a run that never closed it. A launch a failed spawn already
/// ended keeps its own verdict (`abandoned`) in the outcome row; an open one is `relaunched`.
async fn book_relaunched(ctx: &SpawnCtx, run: &RunRow, prev: &LaunchRow) -> Result<()> {
    let now = ctx.clock.now().as_second();
    let tokens = match prev.tokens {
        Some(t) => Some(t),
        None if run.runtime.as_deref() == Some("claude") => {
            crate::tokens::claude(&ctx.paths.claude_home, &prev.id)
                .inspect_err(|e| tracing::warn!(error = %e, "token read failed"))
                .ok()
                .flatten()
        }
        None => None,
    };
    let verdict = if prev.ended_at.is_none() {
        ctx.store
            .end_launch(&prev.id, Verdict::Relaunched, tokens)
            .await?;
        Verdict::Relaunched
    } else {
        prev.verdict.unwrap_or(Verdict::Relaunched)
    };
    let started = prev.started_at.unwrap_or(now);
    ctx.store
        .insert_outcome(Outcome {
            launch_id: prev.id.clone(),
            run_id: run.id,
            ts: now,
            project: run.project.clone(),
            ticket: run.ticket.clone(),
            // a launch from before the upgrade has no runtime or model of its own
            runtime: prev.runtime.clone().or_else(|| run.runtime.clone()),
            persona: run.persona.clone(),
            model: prev.model.clone().or_else(|| run.model.clone()),
            effort: run.effort.clone(),
            started,
            closed: now,
            duration_s: (now - started).max(0),
            final_state: verdict.as_str().into(),
            verdict: Some(verdict),
            launches: i64::from(prev.n),
            messages: prev.messages,
            note: Some("relaunched without a close".into()),
            tokens,
        })
        .await?;
    Ok(())
}

/// Book every launch without an outcome (one still open, or one a failed spawn abandoned) and
/// close the tab of an open one. Idempotent: a launch with an outcome is left alone. A
/// relaunch runs it before the run moves to `spawning`, so a Rex exit event for the old tab
/// can never find a `spawning` run with its old launch still open and fail it.
async fn retire_previous(ctx: &SpawnCtx, run: &RunRow, session: &str) -> Result<()> {
    let id = run.id;
    if let Some(prev) = ctx.store.latest_launch(id).await?
        && ctx
            .store
            .list_outcomes(id)
            .await?
            .iter()
            .all(|o| o.launch_id != prev.id)
    {
        // End the old launch first: Rex reports the window it is about to lose, and the
        // reconcile join key (the latest launch) must already be closed by then, or the run
        // would be failed for a worker we closed on purpose.
        book_relaunched(ctx, run, &prev).await?;
        // A dead worker's tab goes before its replacement opens (placement of a requeued
        // run included); a live one was adopted above and never reaches here.
        if prev.ended_at.is_none()
            && let Some(w) = &prev.window_id
        {
            let _ = ctx.term.close_window(session, w).await;
        }
    }
    Ok(())
}

async fn launch_inner(
    ctx: &SpawnCtx,
    run: &RunRow,
    cause: Cause,
    progress: &mut Progress,
) -> Result<()> {
    let id = run.id;
    let cfg = (ctx.cfg_for)(&run.project);
    let session = run
        .rex_session
        .clone()
        .or_else(|| cfg.rex_session.clone())
        .ok_or_else(|| err("no rex session: the caller must send one"))?;
    if run.exec == ExecLevel::Remote
        && let Some(h) = run.exec_host.as_deref()
    {
        // the project may have excluded the host while the run waited or died
        resolve_exec(&cfg, &run.project, run.exec, Some(h), None)?;
    }

    retire_previous(ctx, run, &session).await?;

    let run_dir = PathBuf::from(&run.run_dir);
    let sf_path = run_dir.join("spawn.json");
    let sf: SpawnFile =
        serde_json::from_str(&std::fs::read_to_string(&sf_path).map_err(|e| io(&sf_path, e))?)
            .map_err(|e| err(format!("{}: {e}", sf_path.display())))?;
    let title = if sf.title.is_empty() {
        run.ticket.clone()
    } else {
        sf.title.clone()
    };

    let cwd = match &sf.worktree {
        Some(w) => {
            let (root, branch, base) = (
                PathBuf::from(&sf.project_root),
                w.branch.clone(),
                w.base.clone(),
            );
            tokio::task::spawn_blocking(move || {
                crate::worktree::ensure(&root, &branch, base.as_deref())
            })
            .await
            .map_err(|e| err(e.to_string()))??
            .display()
            .to_string()
        }
        None => run.cwd.clone().unwrap_or_else(|| ".".into()),
    };

    // the run lives in the worktree from here on: the janitor and the checks read `run.cwd`
    if sf.worktree.is_some() {
        ctx.store.set_run_cwd(id, &cwd).await?;
    }

    // closed while the worktree was being built (or while queued): open nothing
    match ctx.store.get_run(id).await?.state {
        RunState::Spawning => {}
        RunState::Closing | RunState::Closed => return Ok(()),
        other => {
            return Err(err(format!(
                "run left spawning ({}) before its tab opened",
                other.as_str()
            )));
        }
    }

    let launch_id = new_uuid()?;
    let launch = ctx
        .store
        .insert_launch(NewLaunch {
            id: launch_id.clone(),
            run_id: id,
            account: None,
            runtime: run.runtime.clone(),
            model: run.model.clone(),
        })
        .await?;
    progress.launch_id = Some(launch_id.clone());
    // the previous launch's last status (a billing error that moved us here) is not this one's
    if run.prog_state.is_some() || run.prog_kind.is_some() || run.prog_msg.is_some() {
        ctx.store.set_program_status(id, None, None, None).await?;
    }
    ctx.store
        .set_launch_cause(&launch_id, cause.as_str())
        .await?;
    // a rate-limit wait belongs to the launch that hit it
    if run.limited_until.is_some() {
        ctx.store.set_limited_until(id, None).await?;
    }
    deliver_inbox(&run_dir)?;
    let host = (run.exec == ExecLevel::Remote)
        .then_some(run.exec_host.as_deref())
        .flatten();
    let goal = goal_text_on(
        &cfg.templates,
        &run.ticket,
        &run_dir,
        launch.n > 1,
        sf.goal.as_deref(),
        host,
    );
    let argv = build_argv(&cfg, run, &launch_id, &goal)?;
    let started = stamp(ctx.clock.as_ref());
    write(
        &run_dir.join("status"),
        &format!("working\nspawned {started}\n"),
    )?;
    write_meta(run, &launch_id, &started, None)?;

    let fleet_bin =
        std::path::absolute(&ctx.paths.fleet_bin).unwrap_or_else(|_| ctx.paths.fleet_bin.clone());
    let mut env = vec![
        ("FLEET_RUN".into(), run.run_dir.clone()),
        ("FLEET_TICKET".into(), run.ticket.clone()),
        ("FLEET_LAUNCH".into(), launch_id.clone()),
        ("FLEET_EXEC".into(), run.exec.as_str().into()),
        ("FLEET_BIN".into(), fleet_bin.display().to_string()),
    ];
    // A daemon on overridden paths: the worker's hooks and CLI must reach it, not the default.
    env.extend(ctx.paths.overrides.iter().cloned());
    if let (ExecLevel::Remote, Some(h)) = (run.exec, &run.exec_host) {
        env.push(("FLEET_HOST".into(), h.clone()));
    }
    let w = ctx
        .term
        .open_window(OpenWindow {
            session: session.clone(),
            label: label(&run.ticket, "spawning", &title),
            cwd,
            env,
            keep_open: false,
            argv,
        })
        .await
        .map_err(|e| e.to_string())
        .map_err(err)?;
    progress.window = Some((session.clone(), w.window_id.clone()));
    ctx.store
        .set_launch_rex(&launch_id, Some(&w.window_id), &w.block_id)
        .await?;
    if let Err(e) = ctx
        .term
        .set_label(
            &session,
            &w.window_id,
            &crate::checks::label_with_ci(
                &label(&run.ticket, "running", &title),
                run.checks.as_deref(),
            ),
        )
        .await
    {
        tracing::warn!(error = %e, ticket = %run.ticket, "label update failed");
    }
    ctx.store
        .transition(id, RunState::Running, Cause::SpawnOk, None)
        .await?;
    write_meta(run, &launch_id, &started, Some((&w.window_id, &w.block_id)))?;
    // the queue pass must not wait for the trust prompt: watch it in its own task
    let (term, poll) = (ctx.term.clone(), ctx.trust_poll);
    let (block, ticket) = (w.block_id.clone(), run.ticket.clone());
    progress.trust = Some(tokio::spawn(async move {
        accept_trust(
            term.as_ref(),
            poll,
            &session,
            &block,
            &run_dir,
            &started,
            &ticket,
        )
        .await;
    }));
    Ok(())
}

fn trust_dialog(screen: &str) -> bool {
    [
        "trust this folder",
        "Trust every worktree of:",
        "This folder says it's in a worktree of:",
    ]
    .iter()
    .any(|m| screen.contains(m))
}

/// The cursor sits on a "Yes, trust ..." option (rows may hold NBSP). Port of bash `trust_on_yes`.
fn trust_on_yes(screen: &str) -> bool {
    screen.replace('\u{a0}', " ").lines().any(|l| {
        let Some(rest) = l.trim_start().strip_prefix('\u{276f}') else {
            return false;
        };
        let rest = rest.trim_start();
        let rest = match rest.split_once(". ") {
            Some((n, r)) if !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()) => r,
            _ => rest,
        };
        rest.starts_with("Yes, trust") || rest.starts_with("Yes, I trust")
    })
}

/// Port of bash `accept_trust`: poll the screen up to 40 times; on Claude's folder-trust menu
/// press `enter` on every poll while the cursor is on "Yes, trust", else move with `down`.
/// Stops when the goal started. Best effort: capture errors are ignored, nothing is raised when
/// it gives up.
async fn accept_trust(
    term: &dyn Terminal,
    poll: Duration,
    session: &str,
    block: &str,
    run_dir: &Path,
    started: &str,
    ticket: &str,
) {
    for _ in 0..40 {
        let Ok(screen) = term.capture(session, block, 60).await else {
            tokio::time::sleep(poll).await;
            continue;
        };
        if screen.contains("Goal set") || screen.contains("Goal achieved") {
            return;
        }
        let status2 = std::fs::read_to_string(run_dir.join("status")).unwrap_or_default();
        if status2
            .lines()
            .nth(1)
            .is_some_and(|l| l != format!("spawned {started}"))
        {
            return;
        }
        let tail: String = {
            let lines: Vec<&str> = screen.lines().collect();
            lines[lines.len().saturating_sub(30)..].join("\n")
        };
        if trust_dialog(&tail) {
            if trust_on_yes(&tail) {
                tokio::time::sleep(poll / 2).await;
                match term.key(session, block, "enter").await {
                    Ok(()) => tracing::info!(ticket, "accepted the folder-trust prompt"),
                    Err(e) => {
                        tracing::warn!(ticket, error = %e, "could not accept the folder-trust prompt")
                    }
                }
                tokio::time::sleep(poll * 2).await;
            } else {
                tokio::time::sleep(poll).await;
                let _ = term.key(session, block, "down").await;
                tokio::time::sleep(poll * 7 / 10).await;
            }
            continue;
        }
        tokio::time::sleep(poll).await;
    }
    tracing::warn!(ticket, "did not see the goal start; check with fleet peek");
}

#[async_trait]
impl Spawner for SpawnCtx {
    async fn start(&self, run: RunId) -> Result<()> {
        // the trust watcher keeps running detached; the queue pass does not wait for it
        start(self, run).await.map(drop)
    }
}

/// RPC `spawn`: resolve the project, enqueue. The daemon then runs a queue pass, which calls
/// `Spawner::start` when a slot is free.
pub async fn rpc_spawn(ctx: &SpawnCtx, p: &SpawnParams, known: &[Project]) -> Result<RunRow> {
    let project = crate::project::resolve(Path::new(&p.project_root), known)?;
    let cfg = (ctx.cfg_for)(&project.name);
    prepare_run(ctx, &project, &cfg, p).await
}
