//! Spawn: enqueue a run (`prepare_run`, cheap, called inside the RPC), then open its tab
//! (`launch`, run by the daemon after the reply; the queue's `Spawner::start` is `launch` with
//! `Cause::Scheduler`, relaunch uses the other causes).

use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};

use crate::accounts::{self, Bound, Pick};
use crate::clock::Clock;
use crate::config::{Config, ExecLevel, ExecSpec, Templates, host_allowed};
use crate::cswap::CswapSource;
use crate::events::{EventKind, Hub, raise_needs_owner};
use crate::guard::{GuardSpec, write_run_files};
use crate::link::wire::{HeldLaunch, HostCall, HostReply, LaunchRef, SpawnSpec};
use crate::link::worker;
use crate::manager;
use crate::notify::{Notifier, Quiet};
use crate::ops::SayOutcome;
use crate::paths::{Paths, RunKind};
use crate::project::{Project, validate_ticket};
use crate::protocol::{SpawnOverrides, SpawnParams, WorktreeReq};
use crate::queue::Spawner;
use crate::review::ReviewSource;
use crate::rex::{OpenWindow, ProcState, RexError, Terminal};
use crate::state::{Cause, RunState};
use crate::store::{
    LaunchRow, LinkLaunch, NewLaunch, NewRun, Outcome, PlacedRow, RunFilter, RunGate, RunId,
    RunParams, RunRow, Store, Verdict,
};
use crate::tracker::{LocalTracker, Tracker};
use crate::{Error, Result};

/// Claude accepts our `--session-id` on a forked resume (docs/spikes/claude-accounts.md).
pub const FORK_WITH_SESSION_ID: bool = true;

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

/// Everything spawning needs from the daemon. A clone shares the run locks and the set-once
/// fields, so a background task can take one at any time.
#[derive(Clone)]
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
    pub tracker_opener: Arc<std::sync::OnceLock<Arc<dyn crate::tracker::TrackerOpener>>>,
    /// One lock per run: relaunch, launch and (later) the worker apply serialize on it.
    pub run_locks: RunLocks,
    /// The cached cswap reading. Set once by the daemon when it has one.
    pub cswap: Arc<std::sync::OnceLock<Arc<dyn CswapSource>>>,
    /// The cached opencode Go usage reading. Set once by the daemon when it has one.
    pub opencode: Arc<std::sync::OnceLock<Arc<dyn crate::opencode::OpencodeUsageSource>>>,
    /// The worker hosts of a coordinator. Set once by the link; empty in standalone.
    pub link: Arc<std::sync::OnceLock<Arc<dyn crate::link::HostLink>>>,
}

impl SpawnCtx {
    pub(crate) fn cswap_source(&self) -> &dyn CswapSource {
        match self.cswap.get() {
            Some(source) => &**source,
            None => &crate::cswap::NotRead,
        }
    }

    pub(crate) fn opencode_source(&self) -> &dyn crate::opencode::OpencodeUsageSource {
        match self.opencode.get() {
            Some(source) => &**source,
            None => &crate::opencode::NotRead,
        }
    }
}

/// Per-run async locks. `lock_for(run)` returns the run's mutex; hold its guard for the whole
/// retire-and-launch (or any other read-modify-write of the run's launches). Daemon code
/// takes the same lock for the same run, so two operations on one run never interleave. Locks
/// of different runs are independent. Never take the lock of a run while holding another's.
#[derive(Clone, Default)]
pub struct RunLocks {
    map: Arc<std::sync::Mutex<std::collections::HashMap<RunId, Arc<tokio::sync::Mutex<()>>>>>,
    calls: Arc<std::sync::Mutex<HashSet<String>>>,
    /// `(project, ticket)` of the spawns under way, with how many hold each.
    spawning: Arc<std::sync::Mutex<HashMap<(String, String), usize>>>,
    /// The launches [`start_detached`] left behind; closed once the daemon shuts down.
    pub(crate) launches: tokio_util::task::TaskTracker,
    /// Makes the closed check and the spawn of [`detach`] one step against the close.
    closing: Arc<std::sync::Mutex<()>>,
    /// Runs whose relaunch the daemon has under way.
    relaunching: Arc<InFlight>,
}

/// The runs the daemon is relaunching, each with whether it still waits for a slot.
type InFlight = std::sync::Mutex<HashMap<RunId, Arc<AtomicBool>>>;

/// Held while the daemon relaunches a run.
pub(crate) struct Relaunching {
    set: Arc<InFlight>,
    run: RunId,
    pub(crate) waiting: Arc<AtomicBool>,
}

impl Drop for Relaunching {
    fn drop(&mut self) {
        self.set.lock().expect("relaunching").remove(&self.run);
    }
}

impl RunLocks {
    /// Shutdown has begun: the queue starts nothing more.
    pub fn stop_launches(&self) {
        let _closing = self.closing.lock().expect("closing");
        self.launches.close();
    }

    /// While another relaunch of the run is under way, `Err` says whether it waits for a slot.
    pub(crate) fn relaunching(&self, run: RunId) -> std::result::Result<Relaunching, bool> {
        let mut set = self.relaunching.lock().expect("relaunching");
        if let Some(waiting) = set.get(&run) {
            return Err(waiting.load(Ordering::SeqCst));
        }
        let waiting = Arc::new(AtomicBool::new(false));
        set.insert(run, waiting.clone());
        Ok(Relaunching {
            set: self.relaunching.clone(),
            run,
            waiting,
        })
    }

    /// Run `work` as a launch shutdown waits for; `None` once it has begun.
    pub(crate) fn spawn_launch<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Option<tokio::task::JoinHandle<T>> {
        let _closing = self.closing.lock().expect("closing");
        (!self.launches.is_closed()).then(|| self.launches.spawn(work))
    }

    /// The run's lock (created on first use). Unused locks of other runs are dropped here.
    pub fn lock_for(&self, run: RunId) -> Arc<tokio::sync::Mutex<()>> {
        let mut m = self.map.lock().expect("run locks map");
        m.retain(|k, v| *k == run || Arc::strong_count(v) > 1);
        m.entry(run).or_default().clone()
    }

    /// A spawn of the ticket is under way until the guard is dropped: the tracker sync holds
    /// its NEW_ISSUE back. Kept in memory only: after a restart no spawn is under way.
    pub(crate) fn spawn_guard(&self, project: &str, ticket: &str) -> SpawnGuard {
        let key = (project.to_owned(), ticket.to_owned());
        let mut m = self.spawning.lock().expect("spawning");
        *m.entry(key.clone()).or_default() += 1;
        SpawnGuard {
            spawning: self.spawning.clone(),
            key,
        }
    }

    pub(crate) fn spawning(&self, project: &str, ticket: &str) -> bool {
        let key = (project.to_owned(), ticket.to_owned());
        self.spawning.lock().expect("spawning").contains_key(&key)
    }

    /// The call of this launch to its host was sent by this process and has no answer yet.
    /// Kept in memory only: after a restart nobody waits for the answer.
    pub(crate) fn call_open(&self, launch: &str) -> bool {
        self.calls.lock().expect("open calls").contains(launch)
    }

    fn set_call(&self, launch: &str, open: bool) {
        let mut calls = self.calls.lock().expect("open calls");
        if open {
            calls.insert(launch.to_owned());
        } else {
            calls.remove(launch);
        }
    }
}

/// See [`RunLocks::spawn_guard`].
pub(crate) struct SpawnGuard {
    spawning: Arc<std::sync::Mutex<HashMap<(String, String), usize>>>,
    key: (String, String),
}

impl Drop for SpawnGuard {
    fn drop(&mut self) {
        let mut m = self.spawning.lock().expect("spawning");
        if let Some(n) = m.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.key);
            }
        }
    }
}

/// The daemon applies a worker's `set` or `ask` under the run's lock, so it never interleaves
/// with `say` or a relaunch of the same run.
#[async_trait]
impl crate::spool::ApplyGate for SpawnCtx {
    async fn enter(&self, run_dir: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.try_enter(run_dir).await.ok().flatten()
    }

    async fn try_enter(&self, run_dir: &str) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        Ok(match self.store.run_by_dir(run_dir).await? {
            Some(run) => Some(self.run_locks.lock_for(run.id).lock_owned().await),
            None => None,
        })
    }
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
    /// The session was stored as given, not looked up: the first launch here resolves it,
    /// whatever the config says by then.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) session_unresolved: bool,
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

pub(crate) fn new_uuid() -> Result<String> {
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
        secrets_closed: true,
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
    Ok(prepare_run_warned(ctx, project, cfg, p).await?.0)
}

/// `prepare_run` plus the ticket-label warnings, for the caller to show.
pub async fn prepare_run_warned(
    ctx: &SpawnCtx,
    project: &Project,
    cfg: &Config,
    p: &SpawnParams,
) -> Result<(RunRow, Vec<String>)> {
    let ticket = p.ticket.as_str();
    // the daemon trusts no client: the name is checked before anything is stored
    let requested = p.manager.as_deref().map(manager::parse).transpose()?;
    let manager = requested.flatten();
    validate_ticket(ticket)?;
    let _spawning = ctx.run_locks.spawn_guard(&project.name, ticket);
    let prev = ctx
        .store
        .find_run(&project.name, ticket, RunKind::Work)
        .await?;
    if let Some(open) = prev.as_ref().filter(|r| r.state != RunState::Closed) {
        // --force is not a double start in M1: an open run is never replaced here.
        return Err(already_open(ticket, open, manager.as_deref()));
    }
    if let Some(w) = &p.worktree
        && (w.branch.is_empty() || w.branch.starts_with('-'))
    {
        return Err(err(format!("invalid branch name {:?}", w.branch)));
    }

    // The ticket layer: labels of the tracked ticket tighten the project config; the CLI flags
    // come last and only tighten from there.
    let tracked = tracked_ticket(ctx, project, cfg, ticket).await?;
    let layer = crate::ticket_cfg::parse_labels(
        ticket,
        tracked.as_ref().map_or(&[][..], |t| t.labels.as_slice()),
    )?;
    let applied = crate::ticket_cfg::apply(cfg, cfg.exec.level, &layer, ticket)?;
    for w in &applied.warnings {
        tracing::warn!(ticket, "warning: {w}");
    }
    let (exec, exec_host) = resolve_exec(
        cfg,
        &project.name,
        applied.exec,
        applied.exec_host.as_deref(),
        p.exec.as_deref(),
    )?;
    let mut gates = applied.gates.clone();
    if let Some(text) = &p.requires {
        gates.push(RunGate {
            source: "cli".into(),
            requires: crate::ticket_cfg::parse_requires_flag(text)?,
        });
    }
    if let Some(host) = &p.host {
        gates.push(RunGate {
            source: "cli".into(),
            requires: crate::placement::narrow_to(cfg, host).map_err(err)?,
        });
    }
    let runtime = p
        .runtime
        .clone()
        .or_else(|| applied.runtime.clone())
        .unwrap_or_else(|| cfg.defaults.runtime.clone());
    if !cfg.runtimes.contains_key(&runtime) {
        return Err(err(format!("unknown runtime {runtime:?}")));
    }
    if p.rounds.is_some() && runtime != "opencode" {
        return Err(err("--rounds is for opencode runs".to_string()));
    }
    let persona = p
        .persona
        .clone()
        .or_else(|| applied.persona.clone())
        .unwrap_or_else(|| cfg.defaults.persona.clone());
    // Model and effort: CLI, ticket, the persona's own (per runtime first), then the defaults.
    // A model nobody set is booked as the persona's failover chain start for this runtime, so
    // the first failover moves to the entry after it.
    let own = cfg.persona.get(&persona);
    let model = p
        .model
        .clone()
        .or_else(|| applied.model.clone())
        .or_else(|| {
            let own = own?;
            let per_runtime = match runtime.as_str() {
                "claude" => own.claude.model.clone(),
                "opencode" => own.opencode.model.clone(),
                _ => None,
            };
            per_runtime.or_else(|| own.model.clone())
        })
        .or_else(|| cfg.defaults.model.clone())
        .or_else(|| {
            cfg.failover_chain.get(&persona)?.iter().find_map(|e| {
                e.split_once(':')
                    .filter(|(rt, _)| *rt == runtime)
                    .map(|(_, m)| m.to_owned())
            })
        });
    let effort = p
        .effort
        .clone()
        .or_else(|| applied.effort.clone())
        .or_else(|| own.and_then(|o| o.effort.clone()))
        .or_else(|| cfg.defaults.effort.clone());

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
    let mut spec = guard_spec(cfg, exec, exec_host.clone());
    spec.secrets_allow = applied.guard_allow.clone();
    spec.block = applied.guard_block.get(&exec).cloned().unwrap_or_default();
    ctx.store.upsert_project(project).await?;
    // a label is resolved to its id once, before the run is stored; one for a run that may go
    // to a worker host waits for the placement (`launch_inner`)
    let may_leave = crate::placement::may_leave(cfg, &gates);
    let rex_session = match (&p.rex_session, &cfg.rex_session) {
        _ if may_leave => p.rex_session.clone(),
        (Some(s), _) => Some(crate::rex::resolve_session(&*ctx.term, s).await?),
        (None, Some(c)) => {
            let id = crate::rex::resolve_session(&*ctx.term, c).await?;
            (id != *c).then_some(id)
        }
        (None, None) => None,
    };
    let new = NewRun {
        requires: gates,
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
        rex_session,
        run_dir: run_dir.clone(),
        priority: 0,
        review_sha: None,
        rounds: p.rounds,
        oc_session: None,
    };
    let sf = SpawnFile {
        title,
        goal: p.goal.clone(),
        project_root: project.root.display().to_string(),
        worktree: p.worktree.clone(),
        session_unresolved: may_leave,
    };
    let mut run = match enqueue_run(ctx, new, manager.as_deref(), None, &brief, &spec, &sf).await {
        Ok(run) => run,
        // another spawn of the ticket got there first
        Err(Error::RunExists) => {
            let open = ctx
                .store
                .find_run(&project.name, ticket, RunKind::Work)
                .await?;
            return Err(match open {
                Some(open) => already_open(ticket, &open, manager.as_deref()),
                None => Error::RunExists,
            });
        }
        Err(e) => return Err(e),
    };
    // the ticket has its run: a NEW_ISSUE the sync held back is not owed any more
    let held = crate::tracker::sync::deferred_key(&project.name, ticket);
    if let Err(e) = ctx.store.meta_delete(&held).await {
        tracing::warn!(ticket, error = %e, "held NEW_ISSUE not dropped");
    }
    // the requested account is the run's own from the start: a held run keeps asking for it
    if let Some(account) = &p.account {
        ctx.store.set_run_account(run.id, Some(account)).await?;
        run.account = Some(account.clone());
    }
    crate::tracker::outbox::enqueue_logged(
        &*ctx.store,
        &*ctx.clock,
        &project.name,
        ticket,
        crate::tracker::outbox::OutboxOp::SetState(crate::tracker::TicketState::InProgress),
    )
    .await;
    Ok((run, applied.warnings))
}

/// Refusal of a second run of a ticket. It names whose the open one is, unless neither side
/// uses a name.
fn already_open(ticket: &str, open: &RunRow, requested: Option<&str>) -> Error {
    let mut text = format!("{ticket} already has an open run");
    let owner = open.manager.as_deref();
    if owner.is_some() || requested.is_some() {
        text = format!("{text} ({})", manager::label(owner));
    }
    err(text)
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

/// The tracked ticket (title, body and labels). A project on the local tracker never fails here:
/// `None` when the folder does not know the ticket. On a remote tracker the labels carry policy,
/// so a tracker that cannot be opened, errors or does not answer refuses the spawn; only a
/// ticket the tracker does not know falls back to the local folder.
async fn tracked_ticket(
    ctx: &SpawnCtx,
    project: &Project,
    cfg: &Config,
    ticket: &str,
) -> Result<Option<crate::tracker::Ticket>> {
    let remote = cfg.tracker.backend != crate::config::TrackerBackend::Local;
    if let Some(opener) = ctx.tracker_opener.get() {
        // opening can wait on a 1Password prompt: bound it together with the read
        let read = async {
            let tracker = opener.open(&cfg.tracker, &project.root).await?;
            tracker.get(ticket).await
        };
        match tokio::time::timeout(tracker_timeout(), read).await {
            Ok(Ok(t)) => return Ok(Some(t)),
            Ok(Err(crate::tracker::TrackerError::NotFound(_))) => {}
            Ok(Err(e)) if remote => return Err(unreadable(&e.to_string())),
            Err(_) if remote => return Err(unreadable("timed out")),
            _ => {}
        }
    }
    Ok(LocalTracker::new(project.root.join(&cfg.tracker.dir))
        .get(ticket)
        .await
        .ok())
}

fn unreadable(why: &str) -> Error {
    err(format!(
        "ticket labels unreadable ({why}); retry when the tracker answers"
    ))
}

/// Insert the run `queued`, then create its run dir and files; the dir is removed and the run
/// cancelled when that fails. Shared by `prepare_run` and the review flow.
pub(crate) async fn enqueue_run(
    ctx: &SpawnCtx,
    new: NewRun,
    manager: Option<&str>,
    link: Option<&LinkLaunch>,
    brief: &str,
    spec: &GuardSpec,
    sf: &SpawnFile,
) -> Result<RunRow> {
    let run_dir = new.run_dir.clone();
    let run = match link {
        Some(l) => ctx.store.insert_linked_run(new, l).await?,
        None => ctx.store.insert_managed_run(new, manager).await?,
    };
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

pub(crate) fn write_run_dir(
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

/// Argv of a launch that carries on `old_session`: with `fork_with_id` Claude forks it into the
/// launch's own `--session-id`, else the old session is resumed as it is.
pub fn resume_argv(mut argv: Vec<String>, old_session: &str, fork_with_id: bool) -> Vec<String> {
    let id = argv.iter().position(|a| a == "--session-id");
    // custom runtime args without a session id: right after the command
    let at = id.unwrap_or(1).min(argv.len());
    let resume = ["--resume".to_owned(), old_session.to_owned()];
    if fork_with_id {
        argv.splice(
            at..at,
            resume.into_iter().chain(["--fork-session".to_owned()]),
        );
    } else {
        let end = id.map_or(at, |i| (i + 2).min(argv.len()));
        argv.splice(at..end, resume);
    }
    argv
}

/// Move undelivered `inbox.md` to `inbox.now.md` and `inbox.delivered.md`, empty it.
pub(crate) fn redeliver_inbox(run_dir: &Path) -> Result<()> {
    let (inbox, now) = (run_dir.join("inbox.md"), run_dir.join("inbox.now.md"));
    let Ok(mut text) = std::fs::read_to_string(&now) else {
        return Ok(());
    };
    text.push_str(&std::fs::read_to_string(&inbox).unwrap_or_default());
    write(&inbox, &text)?;
    std::fs::remove_file(&now).map_err(|e| io(&now, e))
}

/// A placed run's inbox is `inbox.md` (waiting on the hub), [`NOW`] (inside a call to the host
/// with no final answer) and `inbox.carried.md` (left the hub, never sent again by itself). Its
/// files are read and written under the run's lock.
const NOW: &str = "inbox.now.md";

/// `text` leaves `from` for good. Appended first: a crash between the two repeats it.
fn carry_inbox(run_dir: &Path, from: &str, text: &str) -> Result<()> {
    append(&run_dir.join("inbox.carried.md"), text)?;
    cut_inbox(run_dir, from, text)
}

/// The host has the launch: all that was inside the call has left the hub.
/// The caller holds the run's lock (the mutex is not reentrant, so this takes none).
pub(crate) fn carry_now(run_dir: &Path) -> Result<()> {
    match std::fs::read_to_string(run_dir.join(NOW)) {
        Ok(text) => carry_inbox(run_dir, NOW, &text),
        Err(_) => Ok(()),
    }
}

/// Who settles the text in [`NOW`].
enum Holder<'a> {
    /// A launch on this machine took it: the file is what its worker reads.
    Hub,
    /// It left with this launch, whose host has not answered: that answer settles it.
    Launch(&'a LaunchRow),
    /// No launch has it. The late say that is open settles it; after a restart nothing does.
    Say,
}

fn now_holder<'a>(run: &RunRow, launches: &'a [LaunchRow]) -> Holder<'a> {
    // a host may adopt a launch without naming its block: its run is live, nothing is awaited
    let live = matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    );
    match launches.last() {
        Some(l) if l.on_hub() => Holder::Hub,
        Some(l) if !live && crate::link::apply::unanswered(l) => Holder::Launch(l),
        None if run.host.is_none() => Holder::Hub,
        _ => Holder::Say,
    }
}

/// The launch whose late say wrote [`NOW`] last. A launch the host adopts leaves the file alone,
/// one sent from here takes it: only this tells the two apart when the reply comes.
fn late_say_key(run: RunId) -> String {
    format!("late_say:{run}")
}

/// At daemon start, before anything is sent to a host: the late says of the last daemon died
/// with it, so their text waits on the hub again. The host may have it already: a repeat, never
/// a loss. The text of an unanswered launch stays with that launch.
pub async fn settle_inboxes(ctx: &SpawnCtx) -> Result<()> {
    let filter = RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(filter).await? {
        let dir = Path::new(&run.run_dir);
        if !dir.join(NOW).exists() {
            continue;
        }
        let lock = ctx.run_locks.lock_for(run.id);
        let _guard = lock.lock().await;
        let launches = ctx.store.list_launches(run.id).await?;
        if matches!(now_holder(&run, &launches), Holder::Say)
            && let Err(e) = redeliver_inbox(dir)
        {
            tracing::warn!(ticket = %run.ticket, error = %e, "messages not put back");
        }
    }
    Ok(())
}

/// Take `text` out of `from`; an emptied [`NOW`] goes.
fn cut_inbox(run_dir: &Path, from: &str, text: &str) -> Result<()> {
    let path = run_dir.join(from);
    let all = std::fs::read_to_string(&path).map_err(|e| io(&path, e))?;
    let rest = all.replacen(text, "", 1);
    if from == NOW && rest.is_empty() {
        return std::fs::remove_file(&path).map_err(|e| io(&path, e));
    }
    write(&path, &rest)
}

fn append(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut f| f.write_all(text.as_bytes()))
        .map_err(|e| io(path, e))
}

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

/// [`start`] for the queue pass: returns when the launch ended, or already when its tab is open
/// and only the wait for opencode's first message is left. That wait goes on in a task of its
/// own, with the run's lock held and the run `spawning`, so it keeps its slot. A daemon that
/// shuts down waits for these tasks ([`RunLocks::launches`]).
pub async fn start_detached(ctx: &SpawnCtx, id: RunId) -> Result<()> {
    let guard = ctx.run_locks.lock_for(id).lock_owned().await;
    let work = move |ctx: SpawnCtx, opened| async move {
        let o = SpawnOverrides::default();
        let mode = Mode {
            asked: None,
            defer: false,
            opened: Some(opened),
            claimed: None,
            force: false,
        };
        launch_held(&ctx, id, Cause::Scheduler, mode, &o)
            .await
            .map(drop)
    };
    if !detach(ctx, id, guard, "queued launch failed", work).await?
        && ctx.store.get_run(id).await?.state == RunState::Spawning
    {
        // shutdown began after the claim: the next daemon starts it
        ctx.store
            .transition(id, RunState::Queued, Cause::SpawnAborted, None)
            .await?;
    }
    Ok(())
}

/// Runs a launch in a task of [`RunLocks::launches`] that owns `guard` (the run's lock) until
/// the whole of `work` ended. Returns when `work` tells `opened`, or with its result when it
/// ends before. Nobody reads the result once the caller went on, so the task logs its own
/// error, as `what`. A panic in `work` fails a run it left `spawning`. False, with `work` not
/// begun, once [`RunLocks::stop_launches`] was called.
pub(crate) async fn detach<G, F, Fut>(
    ctx: &SpawnCtx,
    id: RunId,
    guard: G,
    what: &'static str,
    work: F,
) -> Result<bool>
where
    G: Send + 'static,
    F: FnOnce(SpawnCtx, tokio::sync::oneshot::Sender<()>) -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let (opened, on_open) = tokio::sync::oneshot::channel();
    let owned = ctx.clone();
    let work = work(ctx.clone(), opened);
    let closing = ctx.run_locks.closing.lock().expect("closing");
    if ctx.run_locks.launches.is_closed() {
        tracing::debug!(run = id, "shutting down: nothing is started");
        return Ok(false);
    }
    let mut task = ctx.run_locks.launches.spawn(async move {
        let _guard = guard;
        let res = match AssertUnwindSafe(work).catch_unwind().await {
            Ok(res) => res,
            Err(_) => Err(fail_panicked(&owned, id).await),
        };
        if let Err(e) = &res {
            tracing::warn!(run = id, error = %e, "{what}");
        }
        res
    });
    drop(closing);
    tokio::select! {
        biased;
        Ok(()) = on_open => Ok(true),
        res = &mut task => res.map_err(|e| err(format!("launch task: {e}")))?.map(|()| true),
    }
}

/// A panic outside the launch itself (which catches its own): no run is left `spawning`
/// unless its tab is alive, which liveness adopts once the spawn grace is over.
pub(crate) async fn fail_panicked(ctx: &SpawnCtx, id: RunId) -> Error {
    let why = "the launch panicked";
    let failed = async {
        let run = ctx.store.get_run(id).await?;
        if run.state == RunState::Spawning && live_launch(ctx, &run).await?.is_none() {
            fail_launch(ctx, &run, Progress::default(), why.to_owned()).await?;
        }
        Ok::<_, Error>(())
    };
    if let Err(e) = failed.await {
        tracing::warn!(run = id, error = %e, "failing the panicked launch failed");
    }
    err(why)
}

/// How a launch behaves towards its caller.
#[derive(Default)]
pub(crate) struct Mode {
    /// A transient failure leaves the run where it can be tried again, see [`launch_locked`].
    pub(crate) defer: bool,
    /// Told once the tab is open and only opencode's first message is left to wait for.
    pub(crate) opened: Option<tokio::sync::oneshot::Sender<()>>,
    /// Who asked for this launch, when a person did: kept with its state change.
    pub(crate) asked: Option<&'static str>,
    /// Told once the run is claimed: nothing can refuse the launch any more.
    pub(crate) claimed: Option<Claimed>,
    /// Asked to start over the worker limit: a login timeout says that force was not kept.
    pub(crate) force: bool,
}

/// The sign that a relaunch can no longer be refused, with what it has to tell the operator.
pub(crate) struct Claimed {
    pub(crate) notes: Vec<String>,
    pub(crate) tx: tokio::sync::oneshot::Sender<Vec<String>>,
}

impl Claimed {
    pub(crate) fn send(self) {
        // the caller may be gone
        let _ = self.tx.send(self.notes);
    }
}

/// The detached folder-trust watcher of a launch (tests join it; the daemon drops it).
pub type TrustTask = tokio::task::JoinHandle<()>;

/// What a failed launch had already created, to undo it.
#[derive(Default)]
struct Progress {
    launch_id: Option<String>,
    /// The session this launch opens its tab in, when not the stored one of the run.
    session: Option<String>,
    window: Option<(String, String)>,
    /// The inbox was handed to the launch.
    delivered: bool,
    /// An old tab of the run could not be closed: nothing was opened.
    stuck: bool,
    /// Rex refused the connection for `window new`: no tab was opened.
    refused: bool,
    trust: Option<TrustTask>,
    /// Told once the tab is open and only opencode's first message is left to wait for.
    opened: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Progress {
    /// What there is to undo, without the tasks and channels of the launch itself.
    fn left(&self) -> Progress {
        Progress {
            launch_id: self.launch_id.clone(),
            session: self.session.clone(),
            window: self.window.clone(),
            delivered: self.delivered,
            stuck: self.stuck,
            refused: self.refused,
            trust: None,
            opened: None,
        }
    }
}

/// The launch of this run that is still alive: its tab has a running process.
pub(crate) async fn live_launch(ctx: &SpawnCtx, run: &RunRow) -> Result<Option<LaunchRow>> {
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(None);
    };
    let launches = ctx.store.list_launches(run.id).await?;
    let Some(prev) = crate::link::apply::current_launch(&launches).cloned() else {
        return Ok(None);
    };
    // a launch of a worker host names a window of another machine
    let alive = prev.on_hub()
        && prev.ended_at.is_none()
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
pub(crate) async fn adopt_live(
    ctx: &SpawnCtx,
    run: RunRow,
    live: LaunchRow,
) -> Result<Option<TrustTask>> {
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
    if crate::opencode::launch::unstarted(&live) {
        let cfg = (ctx.cfg_for)(&run.project);
        let session = run.rex_session.clone().or(cfg.rex_session);
        let progress = Progress {
            launch_id: Some(live.id),
            window: session.zip(live.window_id),
            delivered: true,
            ..Default::default()
        };
        let why = crate::opencode::launch::UNSTARTED.to_owned();
        fail_launch(ctx, &run, progress, why).await?;
        return Ok(None);
    }
    tracing::warn!(ticket = %run.ticket, launch = %live.id, "run has a live launch; adopting it");
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await?;
    ctx.store.meta_delete(&login_retry_key(run.id)).await?;
    ctx.store
        .meta_delete(&crate::liveness::spawn_recovery_key(run.id))
        .await?;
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
    let lock = ctx.run_locks.lock_for(id);
    let _guard = lock.lock().await;
    launch_locked(ctx, id, cause, false, &SpawnOverrides::default()).await
}

enum Claim {
    /// A live launch exists: never a second tab, never moved back to queued.
    Adopt(Box<RunRow>, Box<LaunchRow>),
    /// The run is `spawning` and needs a tab.
    Launch(Box<RunRow>),
    Nothing,
}

/// Claim a run for the queue's launch.
async fn scheduler_claim(ctx: &SpawnCtx, id: RunId, asked: Option<&'static str>) -> Result<Claim> {
    let run = ctx.store.get_run(id).await?;
    if matches!(run.state, RunState::Queued | RunState::Spawning)
        && let Some(live) = live_launch(ctx, &run).await?
    {
        return Ok(Claim::Adopt(Box::new(run), Box::new(live)));
    }
    let run = match (run.state, asked) {
        (RunState::Queued, None) => {
            if !ctx.store.claim_queued(id).await? {
                return Ok(Claim::Nothing);
            }
            ctx.store.get_run(id).await?
        }
        (RunState::Queued, Some(note)) => {
            let (to, why) = (RunState::Spawning, Cause::Scheduler);
            ctx.store.transition(id, to, why, Some(note.into())).await?
        }
        _ => run,
    };
    Ok(if run.state == RunState::Spawning {
        Claim::Launch(Box::new(run))
    } else {
        Claim::Nothing
    })
}

/// [`launch`] with the run's lock already held by the caller (`ops::relaunch`). With `defer`, a
/// transient failure of a relaunch (Rex unreachable, a busy lock) leaves the run where it was
/// instead of failing it: the error is returned and the caller schedules a retry.
///
/// Boxed in a function of its own: a caller's poll frame holds a copy or more of every future it
/// awaits (about ten times the future's size in a debug build), and this one is large and sits
/// at the bottom of long chains, so unboxed it overflows a 2 MB thread stack.
pub(crate) fn launch_locked<'a>(
    ctx: &'a SpawnCtx,
    id: RunId,
    cause: Cause,
    defer: bool,
    o: &'a SpawnOverrides,
) -> Pin<Box<dyn Future<Output = Result<Option<TrustTask>>> + Send + 'a>> {
    let mode = Mode {
        asked: None,
        defer,
        opened: None,
        claimed: None,
        force: false,
    };
    launch_held(ctx, id, cause, mode, o)
}

/// [`launch_locked`] with the whole [`Mode`].
pub(crate) fn launch_held<'a>(
    ctx: &'a SpawnCtx,
    id: RunId,
    cause: Cause,
    mode: Mode,
    o: &'a SpawnOverrides,
) -> Pin<Box<dyn Future<Output = Result<Option<TrustTask>>> + Send + 'a>> {
    Box::pin(launch_locked_inner(ctx, id, cause, mode, o))
}

async fn launch_locked_inner(
    ctx: &SpawnCtx,
    id: RunId,
    cause: Cause,
    mode: Mode,
    o: &SpawnOverrides,
) -> Result<Option<TrustTask>> {
    let Mode {
        defer,
        opened,
        asked,
        claimed,
        force,
    } = mode;
    // checked before anything touches the run: it never launches here instead
    let run = ctx.store.get_run(id).await?;
    if run.host.is_some() {
        launch_placed(ctx, &run, cause, o).await?;
        return Ok(None);
    }
    let mut prior = RunState::Queued;
    let run = if cause == Cause::Scheduler {
        match scheduler_claim(ctx, id, asked).await {
            // errors of the adoption leave the run `spawning`: liveness adopts it again
            Ok(Claim::Adopt(run, live)) => return adopt_live(ctx, *run, *live).await,
            Ok(Claim::Launch(run)) => *run,
            Ok(Claim::Nothing) => return Ok(None),
            // a worker host that cannot tell (Rex unreachable) asks again, as for the launch
            Err(e)
                if defer && e.is_transient() && crate::link::exec::is_linked(ctx, id).await? =>
            {
                if let Ok(run) = ctx.store.get_run(id).await {
                    hold_launch(ctx, &run, e.to_string()).await?;
                }
                return Ok(None);
            }
            Err(e) => {
                // the queue had claimed the run: it must not stay `spawning`
                if let Ok(run) = ctx.store.get_run(id).await
                    && run.state == RunState::Spawning
                {
                    let reason = format!("{e} (a previous tab may still be open)");
                    fail_launch(ctx, &run, Progress::default(), reason).await?;
                    return Ok(None);
                }
                return Err(e);
            }
        }
    } else {
        let run = ctx.store.get_run(id).await?;
        prior = run.state;
        if run.state == RunState::Closed {
            return Ok(None);
        }
        crate::state::check(run.state, RunState::Spawning, cause)?;
        if let Err(e) = linked_accepted(ctx, &run).await {
            fail_refused(ctx, &run, &e.to_string()).await?;
            return Err(e);
        }
        // The old tab closes while the run is still running: Rex's exit event for it must
        // never find a `spawning` run. The run's lock is held, so this is the only retire.
        let cfg = (ctx.cfg_for)(&run.project);
        if let Some(session) = run.rex_session.clone().or_else(|| cfg.rex_session.clone()) {
            stop_elsewhere(ctx, &run, None).await?;
            let unbooked = unbooked_launches(ctx, id).await?;
            retire_previous(ctx, &run, &session, &unbooked).await?;
        }
        ctx.store
            .transition(id, RunState::Spawning, cause, asked.map(str::to_owned))
            .await?
    };
    if let Some(claimed) = claimed {
        claimed.send();
    }
    // a detached launch has no caller to take a panic: it fails the launch instead
    let detached = opened.is_some();
    let mut progress = Progress {
        opened,
        ..Default::default()
    };
    // The run is claimed: from here every error must fail the launch, never just return.
    let prepared = async {
        if cause != Cause::Scheduler {
            // A relaunch retired its own above, so `launch_inner` has nothing left to retire.
            return Ok(Vec::new());
        }
        linked_accepted(ctx, &run).await?;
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
        // The launches still unbooked now (the lock is held): the only ones this launch retires.
        unbooked_launches(ctx, id).await
    }
    .await;
    let unbooked = match prepared {
        Ok(u) => u,
        Err(e) => {
            fail_launch(ctx, &run, progress, e.to_string()).await?;
            return Ok(None);
        }
    };
    let launched = {
        let launch = launch_inner(ctx, &run, cause, o, &unbooked, &mut progress);
        match detached {
            false => launch.await,
            true => AssertUnwindSafe(launch)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(err("the launch panicked".to_owned()))),
        }
    };
    // undoing a failed launch can panic too: what is left is undone by the same record
    let left = progress.left();
    let started = matches!(launched, Ok(None));
    let settle = async move {
        // the hub fails a run it placed here at the first error: none of those waits for another try
        let hub_waits = !defer && crate::link::exec::is_linked(ctx, id).await?;
        match launched {
            Ok(Some(reason)) => {
                hold_launch(ctx, &run, reason).await?;
                Ok(None)
            }
            Ok(None) => {
                // any launch that starts ends a deferred-relaunch streak
                ctx.store
                    .meta_delete(&crate::ops::relaunch_retry_key(id))
                    .await?;
                ctx.store
                    .meta_delete(&crate::liveness::spawn_recovery_key(id))
                    .await?;
                ctx.store.meta_delete(&open_unknown_key(id)).await?;
                ctx.store.meta_delete(&login_retry_key(id)).await?;
                Ok(progress.trust.take())
            }
            Err(e) if defer && cause != Cause::Scheduler && e.is_transient() => {
                tracing::warn!(ticket = %run.ticket, error = %e, "relaunch deferred");
                undo_launch(ctx, &run, &progress).await;
                // the worker never started: its messages wait for the launch that does
                // A failure here must not stop the way back: the run would stay `spawning` for good.
                if progress.delivered
                    && let Err(e) = redeliver_inbox(Path::new(&run.run_dir))
                {
                    let note = format!("messages not put back in the inbox: {e}");
                    tracing::warn!(ticket = %run.ticket, "{note}");
                    if let Err(e) = ctx
                        .store
                        .append_event(EventKind::Failover.new_event(
                            Some(&run.project),
                            Some(id),
                            Some(&run.ticket),
                            &note,
                        ))
                        .await
                    {
                        tracing::warn!(error = %e, "event failed");
                    }
                    ctx.hub.wake_followers();
                }
                // back where it was: a failed run stays failed and a blocked one stays blocked (it
                // waits on the owner: showing it running would hide the question); any other
                // relaunchable run was running
                let (to, why) = match prior {
                    RunState::Failed => (RunState::Failed, Cause::SpawnFailed),
                    RunState::Blocked => (RunState::Blocked, Cause::SpawnAborted),
                    _ => (RunState::Running, Cause::SpawnOk),
                };
                if ctx.store.get_run(id).await?.state == RunState::Spawning {
                    ctx.store
                        .transition(id, to, why, Some(format!("relaunch deferred: {e}")))
                        .await?;
                }
                Err(e)
            }
            // a slow login passes: back to the queue, a bounded number of times
            Err(e @ Error::LoginTimeout(_))
                if !hub_waits && !(defer && cause != Cause::Scheduler) =>
            {
                let tries = login_tries(ctx, id).await?.saturating_add(1);
                if tries >= (ctx.cfg_for)(&run.project).liveness.relaunch_max {
                    let reason = format!("{e}, {tries} tries in a row");
                    fail_launch(ctx, &run, progress, reason.clone()).await?;
                    return match cause {
                        Cause::Scheduler => Ok(None),
                        _ => Err(err(format!("spawn failed: {reason}"))),
                    };
                }
                tracing::warn!(ticket = %run.ticket, error = %e, "launch waits for another try");
                undo_launch(ctx, &run, &progress).await;
                // the worker never started: not one of the dead-worker relaunches
                if let Some(l) = &progress.launch_id {
                    ctx.store.set_launch_cause(l, "login_timeout").await?;
                }
                if progress.delivered
                    && let Err(e) = redeliver_inbox(Path::new(&run.run_dir))
                {
                    tracing::warn!(ticket = %run.ticket, "messages not put back in the inbox: {e}");
                }
                let force_note = if force { ", force not kept" } else { "" };
                hold_launch(ctx, &run, format!("waiting: {e}, trying again{force_note}")).await?;
                let next_at =
                    ctx.clock.now().as_second() + crate::ops::relaunch_backoff_secs(tries);
                ctx.store
                    .meta_set(&login_retry_key(id), &format!("{tries}:{next_at}"))
                    .await?;
                Ok(None)
            }
            // no queue retries a linked run's failed launch: a transient error holds it
            Err(e)
                if defer
                    && cause == Cause::Scheduler
                    && e.is_transient()
                    && crate::link::exec::is_linked(ctx, id).await? =>
            {
                tracing::warn!(ticket = %run.ticket, error = %e, "launch held");
                undo_launch(ctx, &run, &progress).await;
                // as above: a failure here must not stop the way back to the queue
                if progress.delivered
                    && let Err(e) = redeliver_inbox(Path::new(&run.run_dir))
                {
                    tracing::warn!(ticket = %run.ticket, "messages not put back in the inbox: {e}");
                }
                // a refused connection opened nothing and never fails the run
                let unknown = progress.launch_id.is_some() && !progress.refused;
                hold_open(ctx, &run, e.to_string(), unknown, progress.stuck).await?;
                Ok(None)
            }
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
    };
    if !detached {
        return settle.await;
    }
    match AssertUnwindSafe(settle).catch_unwind().await {
        Ok(res) => res,
        Err(_) => {
            let why = "the launch panicked".to_owned();
            let run = ctx.store.get_run(id).await?;
            // the worker runs: only clean-up was left, and a live run is not failed for that
            if started && run.state == RunState::Running {
                tracing::warn!(run = id, "panic after the launch started");
                return Ok(None);
            }
            // failed already: the panic was inside `fail_launch`, which is safe to run again
            if matches!(run.state, RunState::Spawning | RunState::Failed) {
                fail_launch(ctx, &run, left, why.clone()).await?;
            }
            Err(err(why))
        }
    }
}

/// A run of the hub starts no worker once `[hub] accept` stops naming its project, whoever
/// asks for the launch.
async fn linked_accepted(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    if !crate::link::exec::is_linked(ctx, run.id).await? {
        return Ok(());
    }
    let accept = (ctx.cfg_for)(&run.project).hub.accept;
    crate::link::exec::accepted(&ctx.paths, &accept, &run.project)
}

/// A refused relaunch of a run that counts as working ends it `failed` and tells the hub.
async fn fail_refused(ctx: &SpawnCtx, run: &RunRow, text: &str) -> Result<()> {
    if !matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    ) {
        return Ok(());
    }
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await?;
    write(
        &Path::new(&run.run_dir).join("status"),
        &format!("failed\n{text}\n"),
    )?;
    let failed = ctx
        .store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some(text.into()))
        .await?;
    let notifier = ctx.notifier.as_ref();
    raise_needs_owner(&ctx.hub, notifier, &failed, "spawn_failed", text).await
}

/// No account can take the launch: the run goes back to the queue with the reason, and the
/// queue asks again every pass.
async fn hold_launch(ctx: &SpawnCtx, run: &RunRow, reason: String) -> Result<()> {
    if ctx.store.get_run(run.id).await?.state != RunState::Spawning {
        return Ok(());
    }
    ctx.store
        .transition(run.id, RunState::Queued, Cause::SpawnAborted, None)
        .await?;
    write(&Path::new(&run.run_dir).join("status"), "queued\n")?;
    ctx.store.set_waiting_reason(run.id, Some(reason)).await?;
    // the launch reached an answer: a later stall counts as new
    ctx.store
        .meta_delete(&crate::liveness::spawn_recovery_key(run.id))
        .await?;
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await
}

/// Meta key of the opens of a run in a row that may have opened a tab.
fn open_unknown_key(run: RunId) -> String {
    format!("link_open_unknown:{run}")
}

/// Meta key of a queued run whose login timed out: `<tries>:<next_at>` (unix seconds).
pub(crate) fn login_retry_key(run: RunId) -> String {
    format!("login_retry:{run}")
}

pub(crate) async fn login_tries(ctx: &SpawnCtx, id: RunId) -> Result<u32> {
    let v = ctx.store.meta_get(&login_retry_key(id)).await?;
    Ok(v.and_then(|v| crate::ops::parse_relaunch_retry(&v))
        .map_or(0, |(n, _)| n))
}

/// A linked run's open failed for a passing reason: back to the queue until its backoff is
/// over. After `relaunch_max` opens in a row with an `unknown` outcome it is `failed`. A run
/// `stuck` on an old tab that does not close stays queued, and the hub is told after as many.
async fn hold_open(
    ctx: &SpawnCtx,
    run: &RunRow,
    reason: String,
    unknown: bool,
    stuck: bool,
) -> Result<()> {
    let retry = crate::ops::relaunch_retry_key(run.id);
    let attempt = ctx
        .store
        .meta_get(&retry)
        .await?
        .and_then(|v| crate::ops::parse_relaunch_retry(&v))
        .map_or(1, |(n, _)| n.saturating_add(1));
    let key = open_unknown_key(run.id);
    let mut lost: u32 = ctx
        .store
        .meta_get(&key)
        .await?
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if unknown {
        lost += 1;
        if lost >= (ctx.cfg_for)(&run.project).liveness.relaunch_max {
            return fail_launch(ctx, run, Progress::default(), reason).await;
        }
        ctx.store.meta_set(&key, &lost.to_string()).await?;
    }
    if stuck && attempt >= (ctx.cfg_for)(&run.project).liveness.relaunch_max {
        let once = worker::episode_key(&*ctx.store, run.id, "tab_stuck").await?;
        let text = "an old tab of the run cannot be closed on this host; the run waits for it";
        worker::hub_notice(&*ctx.store, run.id, &once, worker::WAITS_REASON, text).await?;
    }
    hold_launch(ctx, run, reason).await?;
    let next_at = ctx.clock.now().as_second() + crate::ops::relaunch_backoff_secs(attempt);
    ctx.store
        .meta_set(&retry, &format!("{attempt}:{next_at}"))
        .await
}

/// Close the tab a failed launch of a linked run may have left: `window`, else (the reply to
/// `window new` was lost) every tab of the ticket no other run owns that still reads
/// `spawning` or resumes this launch. An error: not known to be gone.
async fn close_left_tab(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    launch_id: &str,
    window: Option<&str>,
) -> Result<()> {
    let gone = |e: RexError| Error::Terminal(format!("closing the tab of a failed launch: {e}"));
    let windows = match window {
        Some(w) => vec![w.to_owned()],
        None => {
            let blocks = match ctx.term.list_blocks(Some(session)).await {
                Ok(b) => b,
                Err(RexError::NotFound { .. }) => Vec::new(),
                Err(e) => return Err(gone(e)),
            };
            let mut owned = std::collections::HashSet::new();
            for other in ctx.store.list_runs(Default::default()).await? {
                if other.id != run.id
                    && let Some(l) = ctx.store.latest_launch(other.id).await?
                    && l.ended_at.is_none()
                {
                    owned.extend(l.block_id);
                }
            }
            let fresh = label(&run.ticket, "spawning", "");
            let mut found = Vec::new();
            for b in blocks {
                if owned.contains(&b.block_id)
                    || b.label.split_whitespace().next() != Some(run.ticket.as_str())
                {
                    continue;
                }
                let mut ours = b.label.starts_with(&fresh);
                if !ours {
                    ours = match ctx.term.resume_records(session, &b.block_id).await {
                        Ok(rs) => rs
                            .iter()
                            .any(|r| crate::reconcile::matches_record(r, run, launch_id)),
                        Err(RexError::NotFound { .. }) => false,
                        Err(e) => return Err(gone(e)),
                    };
                }
                if ours {
                    found.extend(b.window_id);
                }
            }
            found
        }
    };
    for w in windows {
        match ctx.term.close_window(session, &w).await {
            Ok(()) | Err(RexError::NotFound { .. }) => {}
            Err(e) => return Err(gone(e)),
        }
    }
    Ok(())
}

/// [`close_left_tab`] for every launch of a linked run that may have left a tab, before a stop
/// or close of the run is reported done.
pub(crate) async fn close_left_tabs(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    if !crate::link::exec::is_linked(ctx, run.id).await? {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
        return Ok(());
    };
    for l in ctx.store.list_launches(run.id).await? {
        if l.verdict == Some(Verdict::Abandoned) || l.window_id.is_none() {
            close_left_tab(ctx, run, &session, &l.id, l.window_id.as_deref()).await?;
        }
    }
    Ok(())
}

/// Close what a failed launch had opened: its tab, and its launch row (abandoned).
async fn undo_launch(ctx: &SpawnCtx, run: &RunRow, progress: &Progress) {
    let linked = crate::link::exec::is_linked(ctx, run.id)
        .await
        .unwrap_or(false);
    // the launch may have left the run's stored session: its tab is in the one it resolved
    let session = progress
        .window
        .as_ref()
        .map(|w| w.0.clone())
        .or_else(|| progress.session.clone())
        .or_else(|| run.rex_session.clone())
        .or_else(|| (ctx.cfg_for)(&run.project).rex_session);
    if linked && let (Some(l), Some(session)) = (&progress.launch_id, &session) {
        let window = progress.window.as_ref().map(|w| w.1.as_str());
        // a tab left open here is closed before the next open (`retire_previous`)
        if let Err(e) = close_left_tab(ctx, run, session, l, window).await {
            tracing::warn!(error = %e, ticket = %run.ticket, "the tab may still be open");
        }
    } else if let Some((session, window)) = &progress.window {
        let _ = ctx.term.close_window(session, window).await;
    }
    if let Some(l) = &progress.launch_id {
        let _ = ctx.store.end_launch(l, Verdict::Abandoned, None).await;
    }
}

/// Ids of the run's launches with no outcome yet (still open, or abandoned by a failed spawn).
pub(crate) async fn unbooked_launches(ctx: &SpawnCtx, id: RunId) -> Result<Vec<String>> {
    let booked: std::collections::HashSet<String> = ctx
        .store
        .list_outcomes(id)
        .await?
        .into_iter()
        .map(|o| o.launch_id)
        .collect();
    Ok(ctx
        .store
        .list_launches(id)
        .await?
        .into_iter()
        .filter(|l| !booked.contains(&l.id))
        .map(|l| l.id)
        .collect())
}

/// The cause a launch is recorded with. A queue pass that starts the owner's waiting relaunch
/// still records it as the owner's, so it does not count against the dead-worker cap. Any
/// other launch ends that relaunch's claim on the run.
pub(crate) async fn recorded_cause(
    ctx: &SpawnCtx,
    run: RunId,
    cause: Cause,
) -> Result<&'static str> {
    let key = crate::queue::owner_relaunch_key(run);
    if cause != Cause::Scheduler {
        ctx.store.meta_delete(&key).await?;
        return Ok(cause.as_str());
    }
    let owner = ctx.store.meta_get(&key).await?.is_some();
    Ok(if owner { Cause::Relaunch } else { cause }.as_str())
}

/// The run goes to `failed`; `None` when it was closed or failed meanwhile and stays as it is.
async fn record_failure(ctx: &SpawnCtx, run: &RunRow, text: &str) -> Result<Option<RunRow>> {
    // `spawning` fails by SpawnFailed, `running` (a late error) by Daemon
    let cause = match ctx.store.get_run(run.id).await?.state {
        RunState::Spawning => Cause::SpawnFailed,
        RunState::Running => Cause::Daemon,
        _ => return Ok(None),
    };
    let _ = write(
        &Path::new(&run.run_dir).join("status"),
        &format!("failed\n{text}\n"),
    );
    ctx.store
        .transition(run.id, RunState::Failed, cause, Some(text.to_owned()))
        .await
        .map(Some)
}

/// What the hub hears of a launch that failed on this host: the reason can name local paths.
pub(crate) const LINKED_FAILED: &str = "the launch failed on this host; see its log";

async fn fail_launch(
    ctx: &SpawnCtx,
    run: &RunRow,
    progress: Progress,
    reason: String,
) -> Result<()> {
    let text = format!("spawn failed: {reason}");
    tracing::warn!(ticket = %run.ticket, %text, "launch failed");
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await?;
    ctx.store.meta_delete(&open_unknown_key(run.id)).await?;
    ctx.store.meta_delete(&login_retry_key(run.id)).await?;
    // before the tab closes: Rex reports that as an event, which would fail the run first with
    // "window closed" as the reason
    let failed = record_failure(ctx, run, &text).await;
    // a panic here would cost the notice below: by the next call the run is `failed` and says
    // nothing. Tried once more, as the hub must hear only of a closed tab
    for _ in 0..2 {
        let undo = undo_launch(ctx, run, &progress);
        if AssertUnwindSafe(undo).catch_unwind().await.is_ok() {
            break;
        }
        tracing::warn!(ticket = %run.ticket, "undoing the failed launch panicked");
    }
    // the worker never started: its messages wait for the launch that does, also when Rex's
    // event failed the run first. The run's lock keeps the next launch out until then. A worker
    // that did read them may get them twice, which is better than never
    if progress.delivered
        && let Err(e) = redeliver_inbox(Path::new(&run.run_dir))
    {
        tracing::warn!(ticket = %run.ticket, "messages not put back in the inbox: {e}");
    }
    let Some(failed) = failed? else {
        return Ok(());
    };
    // a run of the hub tells the hub and nobody here; the reason stays on this host, as it can
    // name local paths
    let (notifier, text): (&dyn Notifier, &str) =
        if crate::link::exec::is_linked(ctx, run.id).await? {
            (&Quiet, LINKED_FAILED)
        } else {
            (ctx.notifier.as_ref(), &text)
        };
    raise_needs_owner(&ctx.hub, notifier, &failed, "spawn_failed", text).await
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

/// The launch's token use: stored (usage events), or read from the runtime's own record: the
/// Claude transcripts, or the opencode session's total in the run's db minus the launch baseline.
pub(crate) async fn launch_tokens(
    ctx: &SpawnCtx,
    run: &RunRow,
    prev: &LaunchRow,
) -> Option<crate::store::Tokens> {
    launch_tokens_in(Some(&ctx.paths.claude_home), run, prev).await
}

/// [`launch_tokens`] for a caller that has no [`SpawnCtx`]. Without a `claude_home` only the
/// account's own home is read.
pub(crate) async fn launch_tokens_in(
    claude_home: Option<&Path>,
    run: &RunRow,
    prev: &LaunchRow,
) -> Option<crate::store::Tokens> {
    if let Some(t) = prev.tokens {
        return Some(t);
    }
    if !prev.on_hub() {
        return None;
    }
    match prev.runtime.as_deref().or(run.runtime.as_deref()) {
        Some("claude") => {
            let home = prev.claude_home.as_deref().map(Path::new).or(claude_home)?;
            crate::tokens::claude(home, accounts::launch_session(prev))
                .inspect_err(|e| tracing::warn!(error = %e, "token read failed"))
                .ok()
                .flatten()
        }
        Some("opencode") => crate::opencode::driver::tokens_from_db(run, prev).await,
        _ => None,
    }
}

/// Book the previous launch of a run that never closed it. A launch a failed spawn already
/// ended keeps its own verdict (`abandoned`) in the outcome row; an open one is `relaunched`.
pub(crate) async fn book_relaunched(ctx: &SpawnCtx, run: &RunRow, prev: &LaunchRow) -> Result<()> {
    let now = ctx.clock.now().as_second();
    let tokens = launch_tokens(ctx, run, prev).await;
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
            run_id: Some(run.id),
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
            source: None,
            account: prev.account.clone(),
        })
        .await?;
    Ok(())
}

/// Book the given launches (those without an outcome when the run's lock was taken) and close
/// the tab of an open one. Idempotent: a launch with an outcome is left alone. It runs once per
/// launch, inside `launch_inner`, and never touches a launch of another relaunch: the new
/// launch is not in `unbooked`, and the run's lock keeps two relaunches apart. The old launch is
/// ended first and booked only after its tab closed (or is confirmed gone), so a failed close is retried.
async fn retire_previous(
    ctx: &SpawnCtx,
    run: &RunRow,
    session: &str,
    unbooked: &[String],
) -> Result<()> {
    let id = run.id;
    let booked: std::collections::HashSet<String> = ctx
        .store
        .list_outcomes(id)
        .await?
        .into_iter()
        .map(|o| o.launch_id)
        .collect();
    let linked = crate::link::exec::is_linked(ctx, id).await?;
    for prev in ctx.store.list_launches(id).await? {
        if !unbooked.contains(&prev.id) || booked.contains(&prev.id) {
            continue;
        }
        // The launch ends first, so Rex's exit event for its tab finds nothing to fail. Its
        // outcome is booked only once the tab is closed (or confirmed gone): a failed close
        // leaves the launch without an outcome, and the next attempt closes the tab again.
        let was_open = prev.ended_at.is_none();
        if was_open {
            ctx.store
                .end_launch(
                    &prev.id,
                    Verdict::Relaunched,
                    launch_tokens(ctx, run, &prev).await,
                )
                .await?;
        }
        // A dead worker's tab goes before its replacement opens (placement of a requeued
        // run included); a live one was adopted above and never reaches here.
        if (was_open || prev.verdict == Some(Verdict::Relaunched))
            && prev.on_hub()
            && let Some(w) = &prev.window_id
        {
            match ctx.term.close_window(session, w).await {
                Ok(()) | Err(crate::rex::RexError::NotFound { .. }) => {}
                Err(e) => {
                    return Err(match e {
                        crate::rex::RexError::Unreachable(_) => Error::Terminal(e.to_string()),
                        e => err(format!("closing the old tab failed: {e}")),
                    });
                }
            }
        }
        // no window stored: the daemon may have died between the open and the store
        if linked && (prev.verdict == Some(Verdict::Abandoned) || prev.window_id.is_none()) {
            close_left_tab(ctx, run, session, &prev.id, prev.window_id.as_deref()).await?;
        }
        let ended = ctx
            .store
            .list_launches(id)
            .await?
            .into_iter()
            .find(|l| l.id == prev.id)
            .unwrap_or(prev);
        book_relaunched(ctx, run, &ended).await?;
    }
    Ok(())
}

async fn launch_inner(
    ctx: &SpawnCtx,
    run: &RunRow,
    cause: Cause,
    o: &SpawnOverrides,
    unbooked: &[String],
    progress: &mut Progress,
) -> Result<Option<String>> {
    crate::ops::close_legacy_guard(Path::new(&run.run_dir), &ctx.paths.fleet_bin)?;
    let id = run.id;
    let cfg = (ctx.cfg_for)(&run.project);
    let mut session = run
        .rex_session
        .clone()
        .or_else(|| cfg.rex_session.clone())
        .ok_or_else(|| err("no rex session: the caller must send one"))?;
    // a run that could have gone to a worker host was stored with its label as given (the
    // config may have dropped the host since); one launched here before has its id, and a run
    // here for another machine has its session from `link::exec`
    let unresolved = crate::placement::may_leave(&cfg, &run.requires)
        || crate::link::exec::spawn_file(run).is_ok_and(|s| s.session_unresolved);
    if unresolved
        && !ctx
            .store
            .list_launches(id)
            .await?
            .iter()
            .any(|l| l.on_hub())
        && !crate::link::exec::is_linked(ctx, id).await?
    {
        let found = crate::rex::resolve_session(&*ctx.term, &session).await?;
        if found != session {
            ctx.store.set_run_rex_session(id, &found).await?;
            session = found;
        }
    }
    if run.exec == ExecLevel::Remote
        && let Some(h) = run.exec_host.as_deref()
    {
        // the project may have excluded the host while the run waited or died
        resolve_exec(&cfg, &run.project, run.exec, Some(h), None)?;
    }

    let runtime = run
        .runtime
        .clone()
        .unwrap_or_else(|| cfg.defaults.runtime.clone());
    let sticky = sticky_account(&cfg, &runtime, run.account.as_deref());
    // a parked session goes on, on its own account, unless the caller names another one
    let wake = match &o.resume_session {
        Some(_) => None,
        None => crate::park::wake(&*ctx.store, &cfg, run, &runtime).await?,
    };
    let parked_on = wake.as_ref().and_then(|w| w.account.as_deref());
    let requested = o.account.as_deref().or(parked_on).or(sticky);
    let picked = pick_account(ctx, &cfg, &run.project, &runtime, requested).await?;
    // an account asked for with this launch sticks, also while the run is held
    if let Some(account) = &o.account
        && !o.unpinned
        && picked != Pick::Legacy
    {
        ctx.store.set_run_account(id, Some(account)).await?;
    }
    // an account of the runtime the run has left would hold it for good
    if o.account.is_none() && sticky.is_none() && run.account.is_some() {
        ctx.store.set_run_account(id, None).await?;
    }
    stop_elsewhere(ctx, run, None).await?;
    retire_previous(ctx, run, &session, unbooked)
        .await
        .inspect_err(|_| progress.stuck = true)?;
    // what a host's launch left there is unsettled: one that opened carried its own text
    let launches = ctx.store.list_launches(id).await?;
    if launches.last().is_some_and(|l| !l.on_hub()) {
        redeliver_inbox(Path::new(&run.run_dir))?;
    }

    let bound: Option<Bound> = match picked {
        Pick::Legacy => None,
        Pick::Use(b) => Some(b),
        Pick::Hold(reason) => return Ok(Some(reason)),
    };

    let run_dir = PathBuf::from(&run.run_dir);
    crate::guard::refresh_hooks(&run_dir, &ctx.paths.fleet_bin)?;
    let sf_path = run_dir.join("spawn.json");
    let sf: SpawnFile =
        serde_json::from_str(&std::fs::read_to_string(&sf_path).map_err(|e| io(&sf_path, e))?)
            .map_err(|e| err(format!("{}: {e}", sf_path.display())))?;
    let title = if sf.title.is_empty() {
        run.ticket.clone()
    } else {
        sf.title.clone()
    };

    let root = PathBuf::from(&sf.project_root);
    let cwd = match (&sf.worktree, &run.cwd) {
        (Some(w), _) => ensure_worktree(root, w.clone()).await?,
        (None, Some(cwd)) => cwd.clone(),
        // a review run bound to the hub after it was made: its directory is not known yet
        (None, None) if run.kind == RunKind::Review => match crate::review::source(ctx, run).await?
        {
            ReviewSource::Cwd(cwd) => cwd,
            ReviewSource::Worktree(w) => {
                let branch = w.branch.clone();
                let dir = ensure_worktree(root, w).await?;
                let head = git(&dir, &["rev-parse", "HEAD"]).await.unwrap_or_default();
                let sha = run.review_sha.as_deref().unwrap_or_default();
                if head != sha {
                    return Err(err(format!("HEAD of {branch} is {head}, not {sha}")));
                }
                dir
            }
            ReviewSource::Reuse(_) => {
                return Err(err(format!(
                    "{}: the work run is on a worker host",
                    run.ticket
                )));
            }
        },
        // a run bound back to the hub has no directory: the project's
        (None, None) => sf.project_root.clone(),
    };

    // the run lives there from here on: the janitor and the checks read `run.cwd`
    if sf.worktree.is_some() || run.cwd.is_none() {
        ctx.store.set_run_cwd(id, &cwd).await?;
    }

    // closed while the worktree was being built (or while queued): open nothing
    match ctx.store.get_run(id).await?.state {
        RunState::Spawning => {}
        RunState::Closing | RunState::Closed => return Ok(None),
        other => {
            return Err(err(format!(
                "run left spawning ({}) before its tab opened",
                other.as_str()
            )));
        }
    }

    // a launch of a run the hub placed is recorded for it before the tab opens
    let linked = match &o.launch_id {
        Some(l) => Some(l.clone()),
        None => crate::link::exec::next_launch(ctx, id).await?,
    };
    let placed = linked.is_some();
    let launch_id = match linked {
        Some(l) => l,
        None => new_uuid()?,
    };
    let launch = ctx
        .store
        .insert_launch(NewLaunch {
            id: launch_id.clone(),
            run_id: id,
            account: bound.as_ref().map(|b| b.name.clone()),
            claude_home: bound
                .as_ref()
                .and_then(|b| b.claude_home.as_ref())
                .map(|h| h.display().to_string()),
            // the effective runtime and model, never `None`: failover reads them back
            runtime: Some(runtime.clone()),
            model: run.model.clone().or_else(|| cfg.defaults.model.clone()),
            host: None,
        })
        .await?;
    progress.launch_id = Some(launch_id.clone());
    if run.waiting_reason.is_some() {
        ctx.store.set_waiting_reason(id, None).await?;
    }
    // the previous launch's last status (a billing error that moved us here) is not this one's
    if run.prog_state.is_some() || run.prog_kind.is_some() || run.prog_msg.is_some() {
        ctx.store.set_program_status(id, None, None, None).await?;
    }
    let recorded = recorded_cause(ctx, id, cause).await?;
    ctx.store.set_launch_cause(&launch_id, recorded).await?;
    // a rate-limit wait belongs to the launch that hit it
    if run.limited_until.is_some() {
        ctx.store.set_limited_until(id, None).await?;
    }
    let is_oc = runtime == "opencode";
    // the session is carried over before the inbox is delivered: a failed copy starts fresh,
    // and its handoff note must reach this launch
    let mut resume = None;
    // opencode opens the session the run holds by itself
    let old = o.resume_session.as_ref();
    if !is_oc && let Some(old) = old.or(wake.as_ref().map(|w| &w.session)) {
        let home = bound
            .as_ref()
            .and_then(|b| b.claude_home.clone())
            .unwrap_or_else(|| ctx.paths.claude_home.clone());
        match carry_session(ctx, id, &launch_id, &home, old).await {
            Ok(()) => {
                if let Some(w) = &wake {
                    crate::park::woke(&*ctx.store, id, w, &launch_id).await?;
                }
                resume = Some(old);
            }
            Err(e) => {
                let from = ctx
                    .store
                    .list_launches(id)
                    .await?
                    .into_iter()
                    .rev()
                    .find(|l| l.id != launch_id && l.verdict != Some(Verdict::Abandoned))
                    .and_then(|l| l.account);
                let to = bound.as_ref().map(|b| b.name.as_str());
                resume_failed(ctx, &cfg, run, from.as_deref(), to, &e.to_string()).await?;
                crate::park::clear(&*ctx.store, id).await?;
            }
        }
    } else if let Some(dead) = crate::park::failed_wake(&*ctx.store, id, &launch_id).await? {
        // the copy was fine but Claude did not start on it: its messages were never read
        redeliver_inbox(&run_dir)?;
        let to = bound.as_ref().map(|b| b.name.as_str());
        let why = "the resumed worker ended before its first turn";
        resume_failed(ctx, &cfg, run, dead.account.as_deref(), to, why).await?;
        crate::park::clear(&*ctx.store, id).await?;
    }
    deliver_inbox(&run_dir)?;
    progress.delivered = true;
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
    let mut argv = if is_oc {
        Vec::new()
    } else {
        build_argv(&cfg, run, &launch_id, &goal)?
    };
    if runtime == "claude" {
        let home = bound
            .as_ref()
            .and_then(|b| b.claude_home.as_ref())
            .unwrap_or(&ctx.paths.claude_home);
        crate::persona::ensure(
            &cfg,
            &ctx.paths,
            run.persona.as_deref().unwrap_or(&cfg.defaults.persona),
            crate::persona::Runtime::Claude,
            &home.join("agents"),
        )?;
    }
    if let Some(old) = resume {
        argv = resume_argv(argv, old, FORK_WITH_SESSION_ID);
        if !FORK_WITH_SESSION_ID {
            ctx.store.set_launch_session(&launch_id, old).await?;
        }
    }
    // last, so that `resume_argv` still sees the claude binary in front
    if let Some(b) = bound.as_ref().filter(|b| !b.argv_prefix.is_empty()) {
        argv.splice(..1, b.argv_prefix.iter().cloned());
    }
    let started = stamp(ctx.clock.as_ref());
    write(
        &run_dir.join("status"),
        &format!("working\nspawned {started}\n"),
    )?;
    write_meta(run, &launch_id, &started, None)?;
    let mut first = None;
    if is_oc {
        // the real cwd (a worktree is known only now) and the session the run already holds
        let mut oc_run = ctx.store.get_run(id).await?;
        oc_run.cwd = Some(cwd.clone());
        let (cmd, message) = crate::opencode::driver::prepare(ctx, &cfg, &oc_run, &launch).await?;
        argv = cmd;
        first = Some(message);
    }

    let mut env = vec![
        ("FLEET_RUN".into(), run.run_dir.clone()),
        ("FLEET_TICKET".into(), run.ticket.clone()),
        ("FLEET_LAUNCH".into(), launch_id.clone()),
        ("FLEET_EXEC".into(), run.exec.as_str().into()),
        ("FLEET_BIN".into(), ctx.paths.tab_fleet_bin()),
    ];
    if let Some(b) = &bound {
        env.extend(b.env.iter().cloned());
    }
    // A daemon on overridden paths: the worker's hooks and CLI must reach it, not the default.
    env.extend(ctx.paths.worker_env());
    if let (ExecLevel::Remote, Some(h)) = (run.exec, &run.exec_host) {
        env.push(("FLEET_HOST".into(), h.clone()));
    }
    // a worker host opens the session nobody is there to create
    let session = if placed {
        crate::link::exec::host_session(ctx, run, session)
            .await
            .inspect_err(|_| progress.refused = true)?
    } else {
        session
    };
    progress.session = Some(session.clone());
    let w = async {
        ctx.term
            .open_window(OpenWindow {
                session: session.clone(),
                label: label(&run.ticket, "spawning", &title),
                cwd,
                env,
                keep_open: false,
                argv,
            })
            .await
    }
    .await
    .map_err(|e| {
        progress.refused = e.refused();
        match e {
            // Rex not there: may pass; any other answer is a refusal
            RexError::Unreachable(_) => Error::Terminal(e.to_string()),
            e => err(e.to_string()),
        }
    })?;
    progress.window = Some((session.clone(), w.window_id.clone()));
    ctx.store
        .set_launch_rex(&launch_id, Some(&w.window_id), &w.block_id)
        .await?;
    if let Some(first) = first {
        let tab = (session.as_str(), w.block_id.as_str());
        if let Some(opened) = progress.opened.take() {
            let _ = opened.send(());
        }
        crate::opencode::launch::send(ctx, &cfg, run, &launch, first, tab).await?;
        // the session holds the messages now: a late failure must not hand them out again
        progress.delivered = false;
    }
    let shown = crate::checks::label_with_ci(
        &label(&run.ticket, "running", &title),
        run.checks.as_deref(),
    );
    match ctx.term.set_label(&session, &w.window_id, &shown).await {
        Ok(()) => crate::labels::written(ctx, &launch_id, &shown).await,
        Err(e) => tracing::warn!(error = %e, ticket = %run.ticket, "label update failed"),
    }
    ctx.store
        .transition(id, RunState::Running, Cause::SpawnOk, None)
        .await?;
    // the worker runs from here on: a panic in what is left must not fail it
    let bookkeeping = async {
        write_meta(run, &launch_id, &started, Some((&w.window_id, &w.block_id)))?;
        // a launch this host started itself; the liveness pass tries again when this fails
        if o.launch_id.is_none()
            && let Err(e) = crate::link::exec::announce(ctx, id).await
        {
            tracing::warn!(error = %e, ticket = %run.ticket, "telling the hub about the launch failed");
        }
        Ok::<_, Error>(())
    };
    match AssertUnwindSafe(bookkeeping).catch_unwind().await {
        Ok(res) => res?,
        Err(_) => tracing::warn!(ticket = %run.ticket, "panic after the launch started"),
    }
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
    Ok(None)
}

/// The launch cannot go on with the old session: it starts fresh, with the handoff note.
async fn resume_failed(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    from: Option<&str>,
    to: Option<&str>,
    why: &str,
) -> Result<()> {
    let note = format!("resume failed: {why}; started fresh with handoff");
    tracing::warn!(ticket = %run.ticket, "{note}");
    let name = |a: Option<&str>| a.unwrap_or("default").to_owned();
    crate::switch::handoff_note(ctx, cfg, run, &name(from), &name(to))?;
    ctx.store
        .append_event(EventKind::Failover.new_event(
            Some(&run.project),
            Some(run.id),
            Some(&run.ticket),
            &note,
        ))
        .await?;
    ctx.hub.wake_followers();
    Ok(())
}

/// The run's own account, unless it belongs to another runtime than the one being launched.
pub(crate) fn sticky_account<'a>(
    cfg: &Config,
    runtime: &str,
    account: Option<&'a str>,
) -> Option<&'a str> {
    account.filter(|a| cfg.accounts.get(*a).is_none_or(|c| c.runtime == runtime))
}

/// The account of a launch. A runtime without accounts is not looked at any further.
pub(crate) async fn pick_account(
    ctx: &SpawnCtx,
    cfg: &Config,
    project: &str,
    runtime: &str,
    requested: Option<&str>,
) -> Result<Pick> {
    if !cfg.accounts.values().any(|a| a.runtime == runtime) {
        return Ok(Pick::Legacy);
    }
    let now = ctx.clock.now().as_second();
    let view = accounts::view(
        &*ctx.store,
        cfg,
        &ctx.paths,
        Some(ctx.cswap_source()),
        Some(ctx.opencode_source()),
        now,
    )
    .await?;
    Ok(accounts::pick(
        cfg, &ctx.paths, &view, runtime, project, requested, now,
    ))
}

/// Copy the transcript of `session`, from the home of the launch that ran it, into `to_home`.
async fn carry_session(
    ctx: &SpawnCtx,
    run: RunId,
    new_launch: &str,
    to_home: &Path,
    session: &str,
) -> Result<()> {
    let from = ctx
        .store
        .list_launches(run)
        .await?
        .iter()
        .rev()
        .find(|l| {
            l.id != new_launch
                && l.verdict != Some(Verdict::Abandoned)
                && accounts::launch_session(l) == session
        })
        .map_or_else(
            || ctx.paths.claude_home.clone(),
            |l| accounts::launch_home(&ctx.paths.claude_home, l).to_path_buf(),
        );
    let (to, session) = (to_home.to_path_buf(), session.to_owned());
    let fork = new_launch.to_owned();
    tokio::task::spawn_blocking(move || {
        accounts::copy_transcript(&from, &to, &session)?;
        if FORK_WITH_SESSION_ID {
            crate::tokens::write_fork_base(&to, &fork, &session)?;
        }
        Ok(())
    })
    .await
    .map_err(|e| err(e.to_string()))?
}

fn trust_dialog(screen: &str) -> bool {
    [
        "trust this folder",
        "Trust this repository?",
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
pub(crate) async fn accept_trust(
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

async fn ensure_worktree(root: PathBuf, w: WorktreeReq) -> Result<String> {
    let dir = tokio::task::spawn_blocking(move || {
        crate::worktree::ensure(&root, &w.branch, w.base.as_deref())
    })
    .await
    .map_err(|e| err(e.to_string()))??;
    Ok(dir.display().to_string())
}

pub(crate) async fn git(dir: &str, args: &[&str]) -> Option<String> {
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .await
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// The text shown for a host nothing can be sent to.
pub(crate) fn away_text(host: &str, e: &Error) -> String {
    let why = if e.to_string().ends_with("skewed") {
        "skewed"
    } else {
        "down"
    };
    format!("host {host} {why}")
}

/// A launch whose call to the worker host is on its way.
struct Sent {
    ctx: SpawnCtx,
    link: Arc<dyn crate::link::HostLink>,
    host: String,
    at: LaunchRef,
    repo: String,
    /// The first call never got its answer: the host may have the launch whatever this one says.
    resend: bool,
}

/// Why a run waits while a host has not said whether its last launch opened.
pub(crate) fn unanswered_text(host: &str) -> String {
    format!("waiting: host {host} has not answered the last launch")
}

/// Launch a run placed on a worker host. The caller holds the run's lock; the call itself is
/// sent from a task of its own, so no lock is held while it is open.
pub(crate) async fn launch_placed(
    ctx: &SpawnCtx,
    run: &RunRow,
    cause: Cause,
    o: &SpawnOverrides,
) -> Result<()> {
    let id = run.id;
    let mut run = ctx.store.get_run(id).await?;
    let Some(host) = run.host.clone() else {
        return Err(err(format!("run {id} is not placed on a worker host")));
    };
    let queue = cause == Cause::Scheduler;
    if queue {
        // a send with no answer may have opened a tab: only its own reply or the host's
        // hello settles it, so nothing is claimed, sent or requeued from here
        let launches = ctx.store.list_launches(id).await?;
        let silent = crate::link::apply::current_launch(&launches).is_some_and(|l| {
            l.host.as_deref() == Some(host.as_str()) && crate::link::apply::unanswered(l)
        });
        if silent && run.state == RunState::Queued {
            return ctx
                .store
                .set_waiting_reason(id, Some(unanswered_text(&host)))
                .await;
        }
        if run.state == RunState::Queued && ctx.store.claim_queued(id).await? {
            run = ctx.store.get_run(id).await?;
        }
        if run.state != RunState::Spawning || silent {
            return Ok(());
        }
    } else {
        if run.state == RunState::Closed {
            return Ok(());
        }
        crate::state::check(run.state, RunState::Spawning, cause)?;
    }
    // for the queue a failure is one of the launch; a command gets the run back unchanged
    let refuse = async |e: Error| -> Result<()> {
        if queue {
            fail_placed(ctx, &run, &host, None, e.to_string()).await
        } else {
            Err(e)
        }
    };
    let Some(link) = ctx.link.get().cloned() else {
        return refuse(err(format!(
            "run {id} is placed on {host}, but this machine has no link to worker hosts"
        )))
        .await;
    };
    if let Err(e) = link.ready(&host).await {
        return match e {
            Error::HostAway(_) if queue => {
                let why = format!("waiting: {}", away_text(&host, &e));
                hold_launch(ctx, &run, why).await
            }
            e => refuse(e).await,
        };
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let spec = match placed_spec(ctx, &cfg, &run, o).await {
        Ok(s) => s,
        Err(e) => return refuse(e).await,
    };
    if !queue {
        ctx.store
            .transition(id, RunState::Spawning, cause, None)
            .await?;
    }
    // The run is claimed: from here every error must requeue or fail it.
    let mut inserted = None;
    let prepared = prepare_placed(ctx, &cfg, &run, &host, cause, o, spec, &mut inserted).await;
    let (call, at, repo) = match prepared {
        Ok(p) => p,
        Err(e) => {
            if let Some(l) = &inserted {
                ctx.store.end_launch(l, Verdict::Abandoned, None).await?;
            }
            // must not stop the way back: the run would stay `spawning` for good
            if let Err(e) = redeliver_inbox(Path::new(&run.run_dir)) {
                tracing::warn!(ticket = %run.ticket, error = %e, "messages not put back");
            }
            if e.is_transient() {
                return hold_launch(ctx, &run, format!("waiting: {e}")).await;
            }
            let reason = e.to_string();
            fail_placed(ctx, &run, &host, inserted.as_deref(), reason.clone()).await?;
            return if queue {
                Ok(())
            } else {
                Err(err(format!("spawn failed: {reason}")))
            };
        }
    };
    // set under the run's lock, and taken back under it by the reply
    ctx.run_locks.set_call(&at.launch_id, true);
    let sent = Sent {
        ctx: ctx.clone(),
        link,
        host,
        at,
        repo,
        resend: false,
    };
    tokio::spawn(async move {
        let reply = sent.link.call(&sent.host, call).await;
        if let Err(e) = sent.on_reply(reply, false).await {
            tracing::warn!(run = sent.at.run, error = %e, "the launch reply was not applied");
        }
    });
    Ok(())
}

/// The dead tabs of earlier launches here go; another machine's ids are never used here. One
/// already ended as relaunched but not booked is a tab whose close failed.
pub(crate) async fn retire_hub_tabs(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    launches: &[LaunchRow],
) -> Result<()> {
    let tabs: Vec<String> = launches
        .iter()
        .filter(|l| l.on_hub() && (l.ended_at.is_none() || l.verdict == Some(Verdict::Relaunched)))
        .map(|l| l.id.clone())
        .collect();
    if let Some(session) = run.rex_session.clone().or_else(|| cfg.rex_session.clone()) {
        retire_previous(ctx, run, &session, &tabs).await?;
    }
    Ok(())
}

/// Record the launch of a claimed run and build the call for its host.
#[allow(clippy::too_many_arguments)]
async fn prepare_placed(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    host: &str,
    cause: Cause,
    o: &SpawnOverrides,
    mut spec: SpawnSpec,
    inserted: &mut Option<String>,
) -> Result<(HostCall, LaunchRef, String)> {
    let id = run.id;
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
    // an account asked for with this launch sticks
    if let Some(account) = &o.account
        && !o.unpinned
    {
        ctx.store.set_run_account(id, Some(account)).await?;
    }
    let runtime = run
        .runtime
        .clone()
        .unwrap_or_else(|| cfg.defaults.runtime.clone());
    let run_dir = PathBuf::from(&run.run_dir);
    let launches = ctx.store.list_launches(id).await?;
    // text moved aside that no opened launch took: an opened host launch removes the file
    // the new launch is not recorded yet, so it has no id to leave out
    let unread = crate::park::failed_wake(&*ctx.store, id, "")
        .await?
        .is_some();
    if !unread
        && launches
            .last()
            .is_some_and(|l| l.on_hub() && l.block_id.is_some())
    {
        // the worker here had it: gone now, so that no failure below puts it back
        let _ = std::fs::remove_file(run_dir.join(NOW));
    } else {
        redeliver_inbox(&run_dir)?;
    }
    let prev = crate::link::apply::current_launch(&launches).cloned();
    retire_hub_tabs(ctx, cfg, run, &launches).await?;
    let launch_id = match &o.launch_id {
        Some(l) => l.clone(),
        None => new_uuid()?,
    };
    let launch = ctx
        .store
        .insert_launch(NewLaunch {
            id: launch_id.clone(),
            run_id: id,
            account: None,
            claude_home: None,
            runtime: Some(runtime),
            model: run.model.clone().or_else(|| cfg.defaults.model.clone()),
            host: Some(host.to_string()),
        })
        .await?;
    *inserted = Some(launch_id.clone());
    // after the row: a crash never leaves text in the file with no launch that holds it
    deliver_inbox(&run_dir)?;
    spec.inbox = std::fs::read_to_string(run_dir.join(NOW)).unwrap_or_default();
    ctx.store.set_waiting_reason(id, None).await?;
    ctx.store.set_program_status(id, None, None, None).await?;
    let recorded = recorded_cause(ctx, run.id, cause).await?;
    ctx.store.set_launch_cause(&launch_id, recorded).await?;
    ctx.store.set_limited_until(id, None).await?;
    write_meta(run, &launch_id, &stamp(ctx.clock.as_ref()), None)?;
    spec.at = LaunchRef {
        run: id,
        launch_id,
        launch_n: launch.n,
    };
    name_review(ctx, &spec).await?;
    stop_elsewhere(ctx, run, Some(host)).await?;
    // only a launch that opened on this host can be relaunched there, unless the host lost it
    let known = match prev {
        Some(p) if p.host.as_deref() == Some(host) && p.block_id.is_some() => {
            let lost = ctx.store.meta_get(&lost_key(&p.id)).await?.is_some();
            (!lost).then_some(p)
        }
        _ => None,
    };
    let from = known.map(|p| LaunchRef {
        run: id,
        launch_id: p.id,
        launch_n: p.n,
    });
    let (at, repo) = (spec.at.clone(), spec.repo.clone());
    let call = match from {
        Some(from) => HostCall::Relaunch {
            from,
            spec: Box::new(spec),
        },
        None => HostCall::Spawn(Box::new(spec)),
    };
    Ok((call, at, repo))
}

/// Before a reviewer's spec is sent: the commit its brief names.
async fn name_review(ctx: &SpawnCtx, spec: &SpawnSpec) -> Result<()> {
    if spec.kind != RunKind::Review {
        return Ok(());
    }
    let sha = spec.review_sha.as_deref();
    crate::review::name_launch(&*ctx.store, &spec.at.launch_id, sha).await
}

/// The run is starting somewhere else than the hosts of these launches: book every one still
/// open and tell its host to stop it. A host that is away is told when it signals again.
async fn stop_elsewhere(ctx: &SpawnCtx, run: &RunRow, here: Option<&str>) -> Result<()> {
    for l in ctx.store.list_launches(run.id).await? {
        let Some(host) = l.host.clone().filter(|h| Some(h.as_str()) != here) else {
            continue;
        };
        if l.ended_at.is_some() {
            continue;
        }
        book_relaunched(ctx, run, &l).await?;
        let at = LaunchRef {
            run: run.id,
            launch_id: l.id.clone(),
            launch_n: l.n,
        };
        send_stop(ctx, run.clone(), host, at, Verdict::Relaunched).await?;
    }
    Ok(())
}

/// Set while the unsettled launch of a placed run is one that took it out of `review`: a failed
/// launch puts it back.
pub(crate) fn from_review_key(run: RunId) -> String {
    format!("launch_from_review:{run}")
}

/// A placed launch failed. A worker of the run still open on the host keeps the run: it goes
/// back to its live state and the owner is told. Without one the run fails.
async fn fail_placed(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    sent: Option<&str>,
    reason: String,
) -> Result<()> {
    let key = from_review_key(run.id);
    let review = ctx.store.meta_get(&key).await?.is_some();
    ctx.store.meta_delete(&key).await?;
    let launches = ctx.store.list_launches(run.id).await?;
    let kept = launches.iter().rev().find(|l| {
        Some(l.id.as_str()) != sent
            && l.host.as_deref() == Some(host)
            && l.block_id.is_some()
            && l.ended_at.is_none()
    });
    let Some(kept) = kept else {
        let progress = Progress {
            launch_id: sent.map(str::to_owned),
            ..Default::default()
        };
        return fail_launch(ctx, run, progress, reason).await;
    };
    if let Some(l) = sent {
        ctx.store.end_launch(l, Verdict::Abandoned, None).await?;
    }
    if ctx.store.get_run(run.id).await?.state != RunState::Spawning {
        return Ok(());
    }
    let text = format!("spawn failed: {reason}");
    tracing::warn!(ticket = %run.ticket, %text, "launch failed, the last worker stays");
    let mut back = ctx
        .store
        .transition(
            run.id,
            RunState::Running,
            Cause::SpawnOk,
            Some(text.clone()),
        )
        .await?;
    if review {
        back = ctx
            .store
            .transition(run.id, RunState::Review, Cause::Worker, None)
            .await?;
    }
    let started = stamp(ctx.clock.as_ref());
    let word = if review { "review" } else { "working" };
    write(
        &Path::new(&run.run_dir).join("status"),
        &format!("{word}\nspawned {started}\n"),
    )?;
    let window = kept.window_id.as_deref().zip(kept.block_id.as_deref());
    write_meta(run, &kept.id, &started, window)?;
    ctx.store
        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
        .await?;
    ctx.store
        .meta_delete(&crate::liveness::spawn_recovery_key(run.id))
        .await?;
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        &back,
        "spawn_failed",
        &text,
    )
    .await?;
    // a moved head said of the kept launch while the refused one was in its call
    if run.kind == RunKind::Review {
        crate::review::take_kept_head(ctx, run.id, host, &kept.id).await?;
    }
    crate::link::apply::settle_kept(ctx, run.id);
    Ok(())
}

/// Stop a launch on a host without waiting for it. The stop stays owed until the host confirms
/// it.
async fn send_stop(
    ctx: &SpawnCtx,
    run: RunRow,
    host: String,
    at: LaunchRef,
    close: Verdict,
) -> Result<()> {
    let owed = crate::ops::OwedStop::new(&host, &at, close);
    crate::ops::owe_stop(ctx, &owed).await?;
    let ctx = ctx.clone();
    tokio::spawn(async move {
        if let Some(why) = crate::ops::settle_owed(&ctx, &run, &owed, None).await {
            tracing::warn!(ticket = %run.ticket, %why, "stopping a launch failed");
        }
    });
    Ok(())
}

/// Everything the host needs for a launch; `at` and `inbox` are filled in by the caller. No
/// path of this machine goes into it.
pub(crate) async fn placed_spec(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    o: &SpawnOverrides,
) -> Result<SpawnSpec> {
    let run_dir = PathBuf::from(&run.run_dir);
    let sf_path = run_dir.join("spawn.json");
    let sf: SpawnFile =
        serde_json::from_str(&std::fs::read_to_string(&sf_path).map_err(|e| io(&sf_path, e))?)
            .map_err(|e| err(format!("{}: {e}", sf_path.display())))?;
    let repo = git(&sf.project_root, &["remote", "get-url", "origin"])
        .await
        .and_then(|url| crate::forge::RepoRef::from_remote(&url))
        .ok_or_else(|| {
            err(format!(
                "{}: a placed run needs a github.com origin",
                run.project
            ))
        })?
        .to_string();
    let brief_path = run_dir.join("brief.md");
    let mut brief = std::fs::read_to_string(&brief_path).map_err(|e| io(&brief_path, e))?;
    let guard = crate::guard::read_spec(&run_dir)
        .ok_or_else(|| err(format!("{}: the run has no guard file", run.ticket)))?;
    let (mut worktree, mut reuse_run, mut review_sha, mut goal) = (None, None, None, None);
    if run.kind == RunKind::Review {
        match crate::review::source(ctx, run).await? {
            ReviewSource::Reuse(work) => reuse_run = Some(work),
            ReviewSource::Worktree(w) => worktree = Some(w),
            ReviewSource::Cwd(_) => {
                return Err(err(format!("{}: the work run is on the hub", run.ticket)));
            }
        }
        (review_sha, brief) = crate::review::next_review(&*ctx.store, run, brief).await?;
    } else {
        worktree = sf.worktree.clone();
        goal = sf.goal.clone();
    }
    let runtime = run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
    let account = o
        .account
        .as_deref()
        .or_else(|| sticky_account(cfg, runtime, run.account.as_deref()))
        .map(str::to_owned);
    Ok(SpawnSpec {
        at: LaunchRef {
            run: run.id,
            launch_id: String::new(),
            launch_n: 0,
        },
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        title: if sf.title.is_empty() {
            run.ticket.clone()
        } else {
            sf.title
        },
        kind: run.kind,
        repo,
        worktree,
        reuse_run,
        review_sha,
        brief,
        inbox: String::new(),
        goal,
        runtime: run.runtime.clone(),
        persona: run.persona.clone(),
        model: run.model.clone(),
        effort: run.effort.clone(),
        account,
        rounds: run.rounds,
        guard,
    })
}

/// What is left to do for a reply once the run's lock is free.
enum Then {
    Nothing,
    /// Text for the worker that just opened.
    Say(String),
    /// The head a rebase left, for the work run's row: under that run's lock.
    Head {
        work: RunId,
        head: String,
    },
    /// Send this owed stop, and tell the owner when it is not confirmed.
    Stop {
        owed: crate::ops::OwedStop,
        tell: bool,
    },
}

impl Sent {
    /// Apply what the host answered, with the run read again under its lock. Whatever it is, the
    /// launch is decided now: stops of older launches that waited for it are sent again.
    /// `claim`: the answer comes from a hello, so the run may wait in another state for it.
    async fn on_reply(&self, reply: Result<HostReply>, claim: bool) -> Result<()> {
        let ctx = &self.ctx;
        let lock = ctx.run_locks.lock_for(self.at.run);
        let guard = lock.lock().await;
        let mut then = Then::Nothing;
        if claim
            && (ctx.run_locks.call_open(&self.at.launch_id)
                || claim_silent(ctx, &self.host, &self.at, true)
                    .await?
                    .is_none())
        {
            return Ok(());
        }
        let read = again(|| ctx.store.get_run(self.at.run)).await;
        let mut done = match &read {
            Ok(run) => self.apply(run, reply, &mut then).await,
            Err(_) => Ok(()),
        };
        // the call counts as open until the stop of this launch is recorded
        ctx.run_locks.set_call(&self.at.launch_id, false);
        drop(guard);
        let run = read?;
        match then {
            Then::Nothing => {}
            Then::Say(text) => done = self.say_late(&run, text).await,
            Then::Head { work, head } => {
                done = crate::review::take_work_head(ctx, work, &self.host, &head).await;
            }
            Then::Stop { owed, tell: true } => {
                crate::ops::settle_and_tell(ctx, &run, &owed).await;
            }
            Then::Stop { owed, tell: false } => {
                if let Some(why) = crate::ops::settle_owed(ctx, &run, &owed, None).await {
                    tracing::warn!(ticket = %run.ticket, %why, "stopping a launch failed");
                }
            }
        }
        crate::ops::settle_older(ctx, &run, &self.host, self.at.launch_n).await;
        done
    }

    async fn apply(&self, run: &RunRow, reply: Result<HostReply>, then: &mut Then) -> Result<()> {
        let (ctx, id, launch) = (&self.ctx, self.at.run, &self.at.launch_id);
        let launches = match again(|| ctx.store.list_launches(id)).await {
            Ok(l) => l,
            Err(e) => {
                // surely not the run's any more: its stop does not wait for the store
                let left = run.state != RunState::Spawning || self.moved(run);
                if left && (self.resend || !matches!(reply, Err(Error::HostAway(_)))) {
                    *then = self.stop_left(run, Verdict::Stopped, true).await;
                }
                return Err(e);
            }
        };
        let current = run.state == RunState::Spawning
            && run.host.as_deref() == Some(self.host.as_str())
            && crate::link::apply::current_launch(&launches)
                .is_some_and(|l| l.id == self.at.launch_id);
        let run_dir = PathBuf::from(&run.run_dir);
        match reply {
            Ok(HostReply::Spawned(s)) => {
                if !current {
                    // closed, stopped or replaced meanwhile: the worker must not stay
                    *then = self.stop_left(run, Verdict::Stopped, true).await;
                    return Ok(());
                }
                let facts = crate::link::apply::checked(&s);
                let Some(block) = facts.block_id.clone() else {
                    tracing::warn!(ticket = %run.ticket, "launch outcome unknown: no block id");
                    return Ok(());
                };
                self.running(run, &launches, facts, &block).await?;
                // said while the launch was in its call: the worker is gone already
                let news = crate::link::apply::heard_moved(ctx, id, &self.host, launch).await?;
                if let Some((work, head)) = news {
                    *then = Then::Head { work, head };
                } else if let Some(text) = self.take_waiting(&run_dir).await? {
                    *then = Then::Say(text);
                }
                Ok(())
            }
            Err(e @ Error::HostAway(_)) if current && !self.resend => {
                ctx.store
                    .end_launch(&self.at.launch_id, Verdict::Abandoned, None)
                    .await?;
                redeliver_inbox(&run_dir)?;
                let why = format!("waiting: {}", away_text(&self.host, &e));
                hold_launch(ctx, run, why).await
            }
            Err(e @ (Error::HostUnclear(_) | Error::HostAway(_)))
                if self.resend || matches!(e, Error::HostUnclear(_)) =>
            {
                tracing::warn!(ticket = %run.ticket, error = %e, "launch outcome unknown");
                // a run that only settled keeps its worker: stop only a launch it left
                let left = run.state == RunState::Closed
                    || run.host.as_deref() != Some(self.host.as_str())
                    || crate::link::apply::current_launch(&launches)
                        .is_none_or(|l| l.id != self.at.launch_id || l.ended_at.is_some());
                if left {
                    *then = self.stop_left(run, Verdict::Stopped, true).await;
                }
                Ok(())
            }
            // no reviewer in a stopped rebase: it goes back to the queue, not failed
            Err(Error::HostRefused(ref why))
                if current
                    && run.kind == RunKind::Review
                    && let Some(refusal) = crate::review::rebase_refusal(why) =>
            {
                ctx.store
                    .end_launch(&self.at.launch_id, Verdict::Abandoned, None)
                    .await?;
                redeliver_inbox(&run_dir)?;
                if let (crate::review::RebaseRefusal::Moved(head), Some(work)) =
                    (&refusal, run.parent_run)
                {
                    let head = head.clone();
                    *then = Then::Head { work, head };
                }
                let why = crate::review::wait_for_rebase(ctx, run, &self.host, refusal).await?;
                hold_launch(ctx, run, why).await?;
                crate::ops::clear_owed_stop(ctx, &self.at.launch_id).await
            }
            Err(e) if self.resend || matches!(e, Error::HostRefused(_)) => {
                let why = match e {
                    Error::HostRefused(why) => why,
                    e => e.to_string(),
                };
                // the host may hold part of it, and could open it later
                if !current {
                    *then = self.stop_left(run, Verdict::Abandoned, true).await;
                    return Ok(());
                }
                let done = self.failed(run, why).await;
                *then = self.stop_left(run, Verdict::Abandoned, false).await;
                done
            }
            // nothing was sent and a retry cannot help
            Err(e) if current && !matches!(e, Error::HostAway(_)) => {
                self.failed(run, e.to_string()).await
            }
            // the launch never reached the host: nothing to stop there
            Err(_) => crate::ops::clear_owed_stop(ctx, &self.at.launch_id).await,
            Ok(_) => Ok(()),
        }
    }

    /// The text waiting on the hub, now inside a call: before the lock goes, so that a crash
    /// between the two repeats it.
    async fn take_waiting(&self, run_dir: &Path) -> Result<Option<String>> {
        let text = std::fs::read_to_string(run_dir.join("inbox.md")).unwrap_or_default();
        if text.is_empty() {
            return Ok(None);
        }
        self.ctx
            .store
            .meta_set(&late_say_key(self.at.run), &self.at.launch_id)
            .await?;
        append(&run_dir.join(NOW), &text)?;
        write(&run_dir.join("inbox.md"), "")?;
        Ok(Some(text))
    }

    /// Owe the stop of this launch. It is sent even when it cannot be recorded.
    async fn stop_left(&self, run: &RunRow, close: Verdict, tell: bool) -> Then {
        let owed = crate::ops::OwedStop::new(&self.host, &self.at, close);
        if let Err(e) = crate::ops::owe_stop(&self.ctx, &owed).await {
            tracing::warn!(ticket = %run.ticket, error = %e, "owed stop not recorded");
        }
        Then::Stop { owed, tell }
    }

    async fn failed(&self, run: &RunRow, why: String) -> Result<()> {
        redeliver_inbox(Path::new(&run.run_dir))?;
        fail_placed(&self.ctx, run, &self.host, Some(&self.at.launch_id), why).await
    }

    /// The host opened the worker. The run goes `running` last, so that a daemon killed on the
    /// way leaves it `spawning`.
    async fn running(
        &self,
        run: &RunRow,
        launches: &[LaunchRow],
        s: crate::link::apply::Checked,
        block: &str,
    ) -> Result<()> {
        let (ctx, id, launch) = (&self.ctx, run.id, &self.at.launch_id);
        ctx.store
            .set_launch_rex(launch, s.window_id.as_deref(), block)
            .await?;
        ctx.store
            .set_launch_ran(launch, s.account.as_deref(), s.model.as_deref())
            .await?;
        let old = crate::placed::row(&*ctx.store, run).await?;
        ctx.store
            .upsert_placed(&PlacedRow {
                run_id: id,
                host: self.host.clone(),
                repo: old
                    .as_ref()
                    .and_then(|p| p.repo.clone())
                    .or_else(|| Some(self.repo.clone()).filter(|r| !r.is_empty())),
                branch: s
                    .branch
                    .or_else(|| old.as_ref().and_then(|p| p.branch.clone())),
                host_cwd: s
                    .cwd
                    .or_else(|| old.as_ref().and_then(|p| p.host_cwd.clone())),
                head_sha: old.and_then(|p| p.head_sha),
                rex_session: s.session,
                label: s.label,
                program_status: None,
                updated_at: ctx.clock.now().as_second(),
            })
            .await?;
        crate::review::rebase_over(ctx, run).await?;
        // the worker has its text
        carry_now(Path::new(&run.run_dir))?;
        let unbooked = unbooked_launches(ctx, id).await?;
        for l in launches {
            // a newer one was refused: booked as replaced, it would count as the current one
            if l.n < self.at.launch_n && unbooked.contains(&l.id) {
                book_relaunched(ctx, run, l).await?;
            }
        }
        let started = stamp(ctx.clock.as_ref());
        write(
            &Path::new(&run.run_dir).join("status"),
            &format!("working\nspawned {started}\n"),
        )?;
        let window = s.window_id.as_deref().map(|w| (w, block));
        write_meta(run, launch, &started, window)?;
        ctx.store
            .meta_delete(&crate::ops::relaunch_retry_key(id))
            .await?;
        ctx.store
            .meta_delete(&crate::liveness::spawn_recovery_key(id))
            .await?;
        ctx.store.meta_delete(&from_review_key(id)).await?;
        ctx.store
            .transition(id, RunState::Running, Cause::SpawnOk, None)
            .await?;
        crate::link::apply::settle_kept(ctx, id);
        Ok(())
    }

    /// Text that reached the hub's inbox while the launch was on its way, now in [`NOW`]. It is
    /// sent once by itself: only a refusal or a call that sent nothing puts it back.
    async fn say_late(&self, run: &RunRow, text: String) -> Result<()> {
        let call = HostCall::Say {
            at: self.at.clone(),
            text: text.clone(),
        };
        let reply = self.link.call(&self.host, call).await;
        let lock = self.ctx.run_locks.lock_for(run.id);
        let _guard = lock.lock().await;
        let ticket = &run.ticket;
        let (run, reason, text) = match reply {
            Ok(HostReply::Said(said)) => {
                self.settle_say(run, &text, true).await?;
                if matches!(
                    said.outcome,
                    SayOutcome::Typed | SayOutcome::InboxedRelaunched
                ) && let Some(mut row) = crate::placed::row(&*self.ctx.store, run).await?
                {
                    row.program_status = Some("working".into());
                    row.updated_at = self.ctx.clock.now().as_second();
                    self.ctx.store.upsert_placed(&row).await?;
                }
                return Ok(());
            }
            Err(Error::HostRefused(why)) => {
                let (run, waits) = self.settle_say(run, &text, false).await?;
                let place = if waits {
                    "stays in the inbox for the next launch"
                } else {
                    "is no longer in the inbox: a newer launch took it, or it was dismissed"
                };
                (run, "say_refused", format!("{why}: the message {place}"))
            }
            Ok(_) | Err(Error::HostUnclear(_)) => {
                let (run, _) = self.settle_say(run, &text, true).await?;
                let place = if self.moved(&run) {
                    "; the run has moved, so it goes to its new worker"
                } else {
                    " and is not sent again; it is in inbox.delivered.md"
                };
                let text = format!("the message to host {} may have arrived{place}", self.host);
                (run, "say_unclear", text)
            }
            Err(e) => {
                tracing::warn!(%ticket, error = %e, "the message stays in the inbox");
                self.settle_say(run, &text, false).await?;
                return Ok(());
            }
        };
        raise_needs_owner(
            &self.ctx.hub,
            self.ctx.notifier.as_ref(),
            &run,
            reason,
            &text,
        )
        .await
    }

    /// The run is no longer bound to the host of this launch.
    fn moved(&self, run: &RunRow) -> bool {
        run.host.as_deref() != Some(self.host.as_str())
    }

    /// Settle the text of a late say: `taken` when the host has it, or may have it; else it waits
    /// on the hub again. A dismissal may have edited it, and a newer launch may have taken it
    /// along with text of its own. Returns the run as it is now and whether the text waits.
    async fn settle_say(&self, run: &RunRow, sent: &str, taken: bool) -> Result<(RunRow, bool)> {
        let store = &self.ctx.store;
        let run = store.get_run(run.id).await?;
        // the worker that took it is replaced on another machine: the new one has not seen it
        let taken = taken && !self.moved(&run);
        let launches = store.list_launches(run.id).await?;
        let dir = Path::new(&run.run_dir);
        let read = |name| std::fs::read_to_string(dir.join(name)).unwrap_or_default();
        let (now, waiting) = (read(NOW), read("inbox.md"));
        let key = late_say_key(run.id);
        let own = store.meta_get(&key).await?.as_deref() == Some(self.at.launch_id.as_str());
        let done = |from, text: &str| {
            append(&dir.join("inbox.delivered.md"), text)?;
            carry_inbox(dir, from, text)
        };
        let mut waits = !taken && waiting.contains(sent);
        match now_holder(&run, &launches) {
            // the worker that replaced this one, here or on another host, has its own copy
            Holder::Hub => {}
            Holder::Launch(l) if l.host.as_deref() != Some(self.host.as_str()) => {}
            Holder::Launch(_) if !taken => {}
            Holder::Launch(_) if now.contains(sent) => done(NOW, sent)?,
            Holder::Say if own && !now.is_empty() => {
                if taken {
                    done(NOW, &now)?;
                } else {
                    redeliver_inbox(dir)?;
                    waits = true;
                }
            }
            // the launch that took it along did not open and put it back
            _ if taken && waiting.contains(sent) => done("inbox.md", sent)?,
            _ => {}
        }
        if own {
            store.meta_delete(&key).await?;
        }
        Ok((run, waits))
    }
}

/// The host gave up launch `l`, whose answer never came: settle what that answer would have. The
/// caller holds the run's lock.
pub(crate) async fn settle_given_up(
    ctx: &SpawnCtx,
    run: &RunRow,
    l: &LaunchRow,
    reason: &str,
) -> Result<()> {
    let dir = Path::new(&run.run_dir);
    // a worker that was cut off or closed as it started may not have read its text: it may come
    // twice, never not at all
    if matches!(
        reason,
        "spawn_interrupted" | crate::link::worker::CLOSED_REASON
    ) {
        redeliver_inbox(dir)?;
    } else {
        carry_now(dir)?;
    }
    let unbooked = unbooked_launches(ctx, run.id).await?;
    for old in ctx.store.list_launches(run.id).await? {
        if old.n < l.n && unbooked.contains(&old.id) {
            book_relaunched(ctx, run, &old).await?;
        }
    }
    for key in [
        crate::ops::relaunch_retry_key(run.id),
        crate::liveness::spawn_recovery_key(run.id),
        from_review_key(run.id),
    ] {
        ctx.store.meta_delete(&key).await?;
    }
    Ok(())
}

/// Set for a launch its host no longer knows: a relaunch cannot start from it.
fn lost_key(launch: &str) -> String {
    format!("launch_lost/{launch}")
}

/// A store read, tried again for a second: the answer of a host comes once.
async fn again<'a, T>(
    read: impl Fn() -> std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>,
) -> Result<T> {
    for _ in 0..4 {
        match read().await {
            Err(e) if !matches!(e, Error::NotFound(_)) => {
                tracing::warn!(error = %e, "store read failed, trying again");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            done => return done,
        }
    }
    read().await
}

/// The run, `spawning`, when `at` is its current launch on `host` and the hub still waits for
/// what became of it. The caller holds the run's lock.
async fn claim_silent(
    ctx: &SpawnCtx,
    host: &str,
    at: &LaunchRef,
    opened: bool,
) -> Result<Option<RunRow>> {
    let id = at.run;
    let run = ctx.store.get_run(id).await?;
    let launches = ctx.store.list_launches(id).await?;
    let Some(l) = crate::link::apply::current_launch(&launches).filter(|l| {
        l.id == at.launch_id
            && l.n == at.launch_n
            && l.host.as_deref() == Some(host)
            && l.ended_at.is_none()
    }) else {
        return Ok(None);
    };
    if run.host.as_deref() != Some(host) {
        return Ok(None);
    }
    match run.state {
        RunState::Spawning => {}
        RunState::Queued if l.block_id.is_none() => {
            if !ctx.store.claim_queued(id).await? {
                return Ok(None);
            }
        }
        RunState::Failed if l.block_id.is_none() && opened => {
            ctx.store
                .transition(id, RunState::Spawning, Cause::Relaunch, None)
                .await?;
        }
        _ => return Ok(None),
    }
    ctx.store.get_run(id).await.map(Some)
}

fn sent(ctx: &SpawnCtx, host: &str, at: &LaunchRef, repo: String) -> Option<Sent> {
    Some(Sent {
        ctx: ctx.clone(),
        link: ctx.link.get().cloned()?,
        host: host.to_owned(),
        at: at.clone(),
        repo,
        resend: false,
    })
}

/// A host opened this launch and its answer never came: apply it now, as that answer.
pub(crate) async fn adopt_held(ctx: &SpawnCtx, host: &str, held: HeldLaunch) -> Result<()> {
    if !held.alive && crate::link::apply::give_up_dead(ctx, &held.at).await? {
        return Ok(());
    }
    let run = ctx.store.get_run(held.at.run).await?;
    let cfg = (ctx.cfg_for)(&run.project);
    let repo = placed_spec(ctx, &cfg, &run, &Default::default())
        .await
        .map(|s| s.repo)
        .unwrap_or_default();
    match (held.spawned, sent(ctx, host, &held.at, repo)) {
        (Some(s), Some(sent)) => sent.on_reply(Ok(HostReply::Spawned(s)), true).await,
        _ => Ok(()),
    }
}

/// Send a launch whose answer never came once more, under the same id: a host that has it
/// answers with the tab it opened, and one that does not opens it. Nothing happens while the
/// host is away: its hello comes here again.
pub(crate) async fn resend_placed(ctx: &SpawnCtx, host: &str, at: &LaunchRef) -> Result<()> {
    let lock = ctx.run_locks.lock_for(at.run);
    let guard = lock.lock().await;
    let Some(mut sent) = sent(ctx, host, at, String::new()) else {
        return Ok(());
    };
    sent.resend = true;
    if ctx.run_locks.call_open(&at.launch_id) || sent.link.ready(host).await.is_err() {
        return Ok(());
    }
    let Some(run) = claim_silent(ctx, host, at, false).await? else {
        return Ok(());
    };
    let cfg = (ctx.cfg_for)(&run.project);
    let mut spec = match placed_spec(ctx, &cfg, &run, &Default::default()).await {
        Ok(s) => s,
        Err(e) => {
            // as an answer: the launch fails, and the host is told to stop what it has of it.
            // In its call until then, so that a hello behind this lock does not adopt it.
            ctx.run_locks.set_call(&at.launch_id, true);
            drop(guard);
            return Box::pin(sent.on_reply(Err(err(e.to_string())), false)).await;
        }
    };
    spec.at = at.clone();
    name_review(ctx, &spec).await?;
    let launches = ctx.store.list_launches(run.id).await?;
    if launches
        .iter()
        .any(|l| l.id == at.launch_id && l.block_id.is_none())
    {
        spec.inbox = std::fs::read_to_string(Path::new(&run.run_dir).join(NOW)).unwrap_or_default();
    }
    sent.repo = spec.repo.clone();
    let spec = Box::new(spec);
    // the same call as the first time: a run that came back to this host is spawned there
    let before = launches.partition_point(|l| l.n < at.launch_n);
    let from = crate::link::apply::current_launch(&launches[..before])
        .filter(|l| l.host.as_deref() == Some(host) && l.block_id.is_some());
    let from = match from {
        Some(l) if ctx.store.meta_get(&lost_key(&l.id)).await?.is_some() => None,
        from => from,
    };
    let call = match from {
        Some(p) => HostCall::Relaunch {
            from: LaunchRef {
                run: run.id,
                launch_id: p.id.clone(),
                launch_n: p.n,
            },
            spec,
        },
        None => HostCall::Spawn(spec),
    };
    ctx.run_locks.set_call(&at.launch_id, true);
    tokio::spawn(async move {
        let reply = sent.link.call(&sent.host, call).await;
        if let Err(e) = sent.on_reply(reply, false).await {
            tracing::warn!(run = sent.at.run, error = %e, "the launch reply was not applied");
        }
    });
    Ok(())
}

/// The host no longer knows a launch that opened there. Nothing is started for it: the run
/// fails, so that the owner can look at the host and relaunch.
pub(crate) async fn lose_placed(ctx: &SpawnCtx, host: &str, at: &LaunchRef) -> Result<()> {
    let lock = ctx.run_locks.lock_for(at.run);
    let _guard = lock.lock().await;
    let run = ctx.store.get_run(at.run).await?;
    let launches = ctx.store.list_launches(at.run).await?;
    let current = crate::link::apply::current_launch(&launches).filter(|l| {
        l.id == at.launch_id && (l.ended_at.is_none() || l.verdict == Some(Verdict::Abandoned))
    });
    let live = matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    );
    let Some(launch) = current.filter(|_| live && run.host.as_deref() == Some(host)) else {
        return Ok(());
    };
    ctx.store.meta_set(&lost_key(&at.launch_id), "1").await?;
    // ended first: the next resync finishes what a crash cuts short here
    if launch.ended_at.is_none() {
        ctx.store
            .end_launch(&at.launch_id, Verdict::Abandoned, None)
            .await?;
    }
    let text = format!(
        "{} (run {}): host {host} no longer knows launch {}; its work may still be there, \
         start it again with `fleet relaunch`",
        run.ticket, run.id, at.launch_n
    );
    let _ = write(
        &Path::new(&run.run_dir).join("status"),
        &format!("failed\n{text}\n"),
    );
    // told first: a crash between the two tells it again, and never hides it
    raise_needs_owner(&ctx.hub, ctx.notifier.as_ref(), &run, "launch_lost", &text).await?;
    ctx.store
        .transition(at.run, RunState::Failed, Cause::Daemon, Some(text))
        .await?;
    Ok(())
}

/// Send the text that waits on the hub to the worker that runs as `at`. A message still inside
/// another call is waited for, so that each has its own answer.
pub(crate) async fn send_waiting(ctx: &SpawnCtx, host: &str, at: &LaunchRef) -> Result<()> {
    let Some(sent) = sent(ctx, host, at, String::new()) else {
        return Ok(());
    };
    for _ in 0..SAY_TRIES {
        let lock = ctx.run_locks.lock_for(at.run);
        let guard = lock.lock().await;
        let run = ctx.store.get_run(at.run).await?;
        let launches = ctx.store.list_launches(at.run).await?;
        let runs = matches!(
            run.state,
            RunState::Running | RunState::Blocked | RunState::Review
        ) && run.host.as_deref() == Some(host)
            && crate::link::apply::current_launch(&launches)
                .is_some_and(|l| l.id == at.launch_id && l.ended_at.is_none());
        // a relaunch that waits takes the text along: this worker is about to be replaced
        let retry = crate::ops::relaunch_retry_key(at.run);
        if ctx.store.meta_get(&retry).await?.is_some() {
            return Ok(());
        }
        let dir = Path::new(&run.run_dir);
        let waits = std::fs::read_to_string(dir.join("inbox.md")).is_ok_and(|t| !t.is_empty());
        if !runs || !waits || sent.link.ready(host).await.is_err() {
            return Ok(());
        }
        if dir.join(NOW).exists() {
            drop(guard);
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        let text = sent.take_waiting(dir).await?;
        drop(guard);
        return match text {
            Some(text) => sent.say_late(&run, text).await,
            None => Ok(()),
        };
    }
    Ok(())
}

/// Half seconds a waiting text gives an earlier one: longer than a say may take.
const SAY_TRIES: u32 = 40;

#[async_trait]
impl Spawner for SpawnCtx {
    async fn start(&self, run: RunId) -> Result<()> {
        start_detached(self, run).await
    }

    fn stopping(&self) -> bool {
        self.run_locks.launches.is_closed()
    }

    async fn live_here(&self, runs: &[RunRow]) -> Result<HashSet<RunId>> {
        let mut live = HashSet::new();
        for run in runs {
            let launches = self.store.list_launches(run.id).await?;
            let Some(l) = crate::link::apply::current_launch(&launches) else {
                continue;
            };
            if !l.on_hub() || l.ended_at.is_some() || l.window_id.is_none() {
                continue;
            }
            let cfg = (self.cfg_for)(&run.project);
            let session = run.rex_session.clone().or_else(|| cfg.rex_session.clone());
            if let (Some(session), Some(block)) = (session, &l.block_id)
                && crate::ops::alive(self, &session, block).await?
            {
                live.insert(run.id);
            }
        }
        Ok(live)
    }

    async fn idle_reviews(&self, open: &[RunRow]) -> Result<u32> {
        let mut n = 0;
        for run in open.iter().filter(|r| r.state == RunState::Review) {
            // only a report: a run Rex cannot answer for is not counted
            if matches!(live_launch(self, run).await, Ok(Some(_))) {
                n += 1;
            }
        }
        Ok(n)
    }

    async fn park_one(&self, open: &[RunRow]) -> Result<Option<RunId>> {
        crate::park::park_one(self, open, &crate::supervise::signals::ps_bin()).await
    }

    async fn account_holds(&self, runs: &[RunRow]) -> Result<HashMap<RunId, String>> {
        let now = self.clock.now().as_second();
        let mut holds = HashMap::new();
        // accounts are machine wide: one view serves every run of the pass
        let mut view = None;
        for run in runs {
            let cfg = (self.cfg_for)(&run.project);
            let runtime = run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
            if !cfg.accounts.values().any(|a| a.runtime == runtime) {
                continue;
            }
            let view = match &mut view {
                Some(v) => v,
                none => none.insert(
                    accounts::view(
                        &*self.store,
                        &cfg,
                        &self.paths,
                        Some(self.cswap_source()),
                        Some(self.opencode_source()),
                        now,
                    )
                    .await?,
                ),
            };
            // a parked run waits for the account that has its session
            let wake = crate::park::wake(&*self.store, &cfg, run, runtime).await?;
            let picked = accounts::pick(
                &cfg,
                &self.paths,
                view,
                runtime,
                &run.project,
                wake.as_ref()
                    .and_then(|w| w.account.as_deref())
                    .or_else(|| sticky_account(&cfg, runtime, run.account.as_deref())),
                now,
            );
            // a run with a live launch is adopted, never held
            if let Pick::Hold(reason) = picked
                && live_launch(self, run).await?.is_none()
            {
                holds.insert(run.id, reason);
            }
        }
        Ok(holds)
    }
}

/// RPC `spawn`: resolve the project, enqueue. The daemon then runs a queue pass, which calls
/// `Spawner::start` when a slot is free.
pub async fn rpc_spawn(ctx: &SpawnCtx, p: &SpawnParams, known: &[Project]) -> Result<RunRow> {
    let project = crate::project::resolve(Path::new(&p.project_root), known)?;
    let cfg = (ctx.cfg_for)(&project.name);
    prepare_run(ctx, &project, &cfg, p).await
}

#[cfg(test)]
mod trust_tests {
    use super::{trust_dialog, trust_on_yes};

    #[test]
    fn repository_trust_dialog() {
        let on_no = include_str!("../tests/fixtures/screens/claude-trust-repository.txt");
        assert!(trust_dialog(on_no));
        assert!(!trust_on_yes(on_no));
        let on_yes = on_no
            .replace("\u{276f} No, exit", "  No, exit")
            .replace("  Yes, I trust", "\u{276f} Yes, I trust");
        assert!(trust_dialog(&on_yes));
        assert!(trust_on_yes(&on_yes));
    }
}
