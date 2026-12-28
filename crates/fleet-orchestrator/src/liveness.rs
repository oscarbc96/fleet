//! Liveness: a stall flag for quiet runs, a reset after the machine slept, and a capped
//! relaunch of workers that died. A stall is a flag on the run (`stalled_at`), not a state.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Mutex;

use jiff::Timestamp;
use uuid::Uuid;

use crate::Result;
use crate::events::{EventKind, clear_needs_owner, raise_needs_owner};
use crate::link::worker;
use crate::protocol::{RunRef, SetParams};
use crate::rex::{ProcState, ProgStatus, RexError};
use crate::spawn::{SpawnCtx, adopt_live};
use crate::state::{Cause, RunState, WorkerState};
use crate::store::{ApplyResult, LaunchRow, RunFilter, RunRow, SpoolOp};
use crate::supervise::{holder, mtime, nudge, signals};

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PassReport {
    pub stalled: Vec<i64>,
    pub cleared: Vec<i64>,
    pub relaunched: Vec<i64>,
    pub capped: Vec<i64>,
}

#[derive(Debug, Default)]
pub struct Liveness {
    /// Wall and monotonic readings of the previous pass.
    last_tick: Mutex<Option<(Timestamp, std::time::Duration)>>,
    reset_at: Mutex<Option<Timestamp>>,
    /// Per run, since its limit wait ended: `continue`s kept from a worker at rest, and errors
    /// in a row.
    say_fails: Mutex<std::collections::HashMap<i64, (u32, u32)>>,
    /// Owning run, last screen hash and when it changed, per launch (hookless runtimes only).
    screens: Mutex<std::collections::HashMap<String, (i64, u64, i64)>>,
    holders: holder::Windows,
    /// When CPU or a wait command last showed a run busy: the quiet clock restarts there.
    busy_at: Mutex<std::collections::HashMap<i64, i64>>,
    /// `ps` override for tests; `None` resolves `FLEET_PS_BIN` at use.
    ps: Option<std::path::PathBuf>,
    /// How the network is probed (`Off` for fixtures that do not test it).
    net: NetProbe,
    /// When the network went down; set while liveness is paused for the outage.
    down_since: Mutex<Option<i64>>,
    /// Runs still to be told that the network is back, with the start of the outage and the
    /// attempts that typed nothing.
    net_due: Mutex<std::collections::HashMap<i64, (i64, u32)>>,
    /// A status file that disagrees with its run, as last seen.
    status_seen: Mutex<std::collections::HashMap<i64, StatusSeen>>,
}

/// One version of a status file (its mtime) and whether it was already acted on.
#[derive(Debug, Clone, Copy)]
struct StatusSeen {
    mtime_ms: i64,
    done: bool,
}

/// Where the network state comes from.
#[derive(Debug, Default, Clone)]
enum NetProbe {
    /// `route -n get default` through `FLEET_ROUTE_BIN` or the system one.
    #[default]
    Real,
    /// Never probed: the network counts as up.
    Off,
    Bin(std::path::PathBuf),
}

/// What the signals beyond the lock and the tool marker say about a run.
#[derive(Debug, Clone, Copy)]
struct Observed {
    at: Timestamp,
    cpu_busy: bool,
    /// Last second CPU or a live wait child was seen; never clamped by a nudge.
    busy: Option<Timestamp>,
}

/// The review flow of an applied set, as the daemon runs it for a live one.
struct StatusFollowUp<'a>(&'a SpawnCtx);

#[async_trait::async_trait]
impl crate::spool::SetHook for StatusFollowUp<'_> {
    async fn after_set(&self, p: &SetParams, was: RunState) -> bool {
        let Ok(Some(run)) = self.0.store.run_by_dir(&p.run_dir).await else {
            return false;
        };
        let cfg = (self.0.cfg_for)(&run.project);
        // as for a live set, a worker host runs no review flow: the hub does
        if cfg.link_role() == Some(crate::config::HubRole::Worker) {
            return true;
        }
        if let Err(e) = crate::review::after_set(self.0, &cfg, p, was).await {
            tracing::warn!(error = %e, run_dir = %p.run_dir, "review flow failed after set");
        }
        true
    }
}

/// How much further the wall clock may move than the monotonic clock between two passes
/// before the machine counts as having slept (clock steps and timer jitter stay below it).
const SLEEP_SLACK_MS: i128 = 5_000;

/// Priority a requeued dead worker gets, so the next queue pass places it first.
pub const RELAUNCH_PRIORITY: i64 = 1000;

/// Failed `say continue` attempts after a limit wait before the run is flagged stalled.
pub const CONTINUE_ATTEMPTS: u32 = 3;

/// How long a `spawning` run with no tab may sit before it counts as stuck. A launch in
/// progress also holds the run's lock (building a worktree can take longer than this); the
/// grace covers the gap between the queue's claim and the launch taking that lock.
pub const SPAWN_GRACE_SECS: i64 = 5 * 60;

/// Meta key: the run was already requeued once for being stuck in `spawning`.
pub(crate) fn spawn_recovery_key(run: i64) -> String {
    format!("spawn_recovery:{run}")
}

/// When the run's deferred relaunch is due (unix seconds), if one waits.
async fn retry_at(ctx: &SpawnCtx, run: i64) -> Result<Option<i64>> {
    let v = ctx
        .store
        .meta_get(&crate::ops::relaunch_retry_key(run))
        .await?;
    Ok(v.as_deref()
        .and_then(crate::ops::parse_relaunch_retry)
        .map(|(_, next_at)| next_at))
}

/// Recover a `spawning` run nobody is launching (fleetd restarted mid-claim, a store error,
/// Rex down at startup): adopt its worker if that is alive, else requeue it, and hand it to the
/// owner if that happens again. A tab labelled with the ticket that no other run owns may be the
/// worker: never requeued. Nothing is done while Rex cannot answer.
async fn recover_spawning(ctx: &SpawnCtx, id: i64, now_s: i64) -> Result<()> {
    let lock = ctx.run_locks.lock_for(id);
    // held: a launch (or relaunch) of this run is under way
    let Ok(_guard) = lock.try_lock() else {
        return Ok(());
    };
    let run = ctx.store.get_run(id).await?;
    if run.state != RunState::Spawning
        || run.updated_at.is_some_and(|t| now_s - t < SPAWN_GRACE_SECS)
    {
        return Ok(());
    }
    let launch = ctx.store.latest_launch(id).await?;
    if let Some(host) = run.host.as_deref() {
        // Rex here knows nothing of it. A launch its host has not answered is asked about again,
        // now or when the host says hello; without one nothing was sent, so it is requeued
        let launches = ctx.store.list_launches(id).await?;
        if let Some(l) = crate::link::apply::current_launch(&launches)
            .filter(|l| l.host.as_deref() == Some(host) && l.ended_at.is_none())
        {
            let at = crate::link::wire::LaunchRef {
                run: id,
                launch_id: l.id.clone(),
                launch_n: l.n,
            };
            drop(_guard);
            return crate::spawn::resend_placed(ctx, host, &at).await;
        }
    } else if let Some(launch) = launch.filter(|l| l.ended_at.is_none()) {
        // Rex unreachable: cannot tell whether a tab is open, look again next pass
        let Ok(blocks) = ctx.term.list_blocks(None).await else {
            return Ok(());
        };
        if let Some(bid) = launch.block_id.as_deref() {
            let session = blocks
                .iter()
                .find(|b| b.block_id == bid)
                .map(|b| b.session.clone())
                .or_else(|| run.rex_session.clone())
                .or_else(|| (ctx.cfg_for)(&run.project).rex_session);
            if let Some(session) = session {
                match ctx.term.process(&session, bid).await {
                    Ok(ProcState::Running { .. }) => {
                        // the folder-trust watcher runs detached
                        adopt_live(ctx, run, launch).await?;
                        return Ok(());
                    }
                    Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. }) => {}
                    Err(RexError::Unreachable(_)) => return Ok(()),
                    // Rex answered but cannot say: the worker may be alive, never requeued
                    Err(e) => {
                        let text = format!(
                            "spawn interrupted for {}: a tab may be open ({bid}): {e}",
                            run.ticket
                        );
                        return fail_stuck(ctx, id, "spawn_interrupted", &text).await;
                    }
                }
            }
        }
        // the launch's own block is dead or unknown; other runs' blocks are theirs
        let mut owned: HashSet<String> = launch.block_id.into_iter().collect();
        for other in ctx.store.list_runs(RunFilter::default()).await? {
            if other.id == id {
                continue;
            }
            if let Some(l) = ctx.store.latest_launch(other.id).await?
                && l.ended_at.is_none()
                && l.on_hub()
            {
                owned.extend(l.block_id);
            }
        }
        let mut ids: Vec<&str> = blocks
            .iter()
            .filter(|b| {
                !owned.contains(&b.block_id)
                    && b.label.split_whitespace().next() == Some(run.ticket.as_str())
            })
            .map(|b| b.block_id.as_str())
            .collect();
        if !ids.is_empty() {
            ids.sort_unstable();
            let text = format!(
                "spawn interrupted for {}: a tab may be open ({})",
                run.ticket,
                ids.join(",")
            );
            return fail_stuck(ctx, id, "spawn_interrupted", &text).await;
        }
    }
    let key = spawn_recovery_key(id);
    if ctx.store.meta_get(&key).await?.is_some() {
        let text = format!("spawn stuck twice for {}", run.ticket);
        fail_stuck(ctx, id, "spawn_failed", &text).await?;
        return ctx.store.meta_delete(&key).await;
    }
    tracing::warn!(ticket = %run.ticket, "run stuck in spawning, requeueing");
    ctx.store.meta_set(&key, "1").await?;
    ctx.store
        .transition(
            id,
            RunState::Queued,
            Cause::SpawnAborted,
            Some("stuck in spawning, requeued".into()),
        )
        .await?;
    Ok(())
}

async fn fail_stuck(ctx: &SpawnCtx, id: i64, reason: &str, text: &str) -> Result<()> {
    let failed = ctx
        .store
        .transition(id, RunState::Failed, Cause::SpawnFailed, Some(text.into()))
        .await?;
    raise_needs_owner(&ctx.hub, ctx.notifier.as_ref(), &failed, reason, text).await
}

/// Run dirs of the build-lock holders whose process still exists. A holder killed without a
/// release (a dead tab, a lost RPC) must not keep its run looking busy.
pub fn live_holder_dirs(
    holders: impl IntoIterator<Item = (u32, Option<String>)>,
) -> HashSet<String> {
    holders
        .into_iter()
        .filter(|(pid, _)| crate::buildlock::pid_alive(*pid))
        .filter_map(|(_, d)| d)
        .collect()
}

/// The newest sign of life: the launch start, the last progress, and the mtimes of `beat`,
/// `status` and `report.md` in the run dir.
pub fn last_activity(run: &RunRow, launch: &LaunchRow, run_dir: &Path) -> Timestamp {
    let secs = |s: Option<i64>| s.and_then(|s| Timestamp::from_second(s).ok());
    // A repeated `idle` report says the worker sits at its prompt: never progress.
    let prog = if run.prog_state.as_deref() == Some("idle") {
        None
    } else {
        run.prog_at
    };
    [
        secs(launch.started_at),
        secs(prog),
        secs(launch.plugin_seen_at),
        mtime(&run_dir.join("beat")),
        mtime(&run_dir.join("status")),
        mtime(&run_dir.join("report.md")),
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or(Timestamp::UNIX_EPOCH)
}

/// Whether a tool hook of the worker ran after its last status report: a beat or a tool marker.
fn active_since_report(run: &RunRow) -> bool {
    let dir = Path::new(&run.run_dir);
    let beat = mtime(&dir.join("beat")).map(Timestamp::as_second);
    run.prog_at
        .is_some_and(|at| beat.max(tool_started(dir)).is_some_and(|ts| ts > at))
}

/// How the wait for a usage limit goes on once its time is over.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitEnd {
    /// Over: the worker was told, or needs no telling.
    Over,
    /// Over: the worker works again, so it is judged in this pass.
    Resumed,
    /// Kept: the worker looks busy, so it is judged in this pass.
    Busy,
    /// The `continue` could not be sent.
    Failed,
}

/// What came of a `continue` after a network outage.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Nudged {
    Typed,
    Kept,
    Failed,
}

/// Whether the worker is known to be at rest, so a message it cannot take needs a person. A tool
/// that runs, or a turn that runs, is not; neither is a worker nothing is known of.
async fn at_rest(ctx: &SpawnCtx, run: &RunRow, now_s: i64, tool_max: u64) -> bool {
    let tool = tool_started(Path::new(&run.run_dir))
        .is_some_and(|ts| now_s - ts >= 0 && ((now_s - ts) as u64) < tool_max);
    if tool || run.prog_state.as_deref() == Some("working") {
        return false;
    }
    let Ok(Some((session, launch))) = crate::ops::target(ctx, run).await else {
        return false;
    };
    let block = launch.block_id.unwrap_or_default();
    let Ok(status) = ctx.term.program_status(&session, &block).await else {
        return false;
    };
    if status.iter().any(|s| !s.is_fleet_badge()) {
        return !status
            .iter()
            .any(|s| !s.is_fleet_badge() && s.state == ProgStatus::Working);
    }
    // no record: the reported end of a turn, or a draft left in the box
    matches!(run.prog_state.as_deref(), Some("idle" | "done" | "error"))
        || ctx
            .term
            .capture(&session, &block, 60)
            .await
            .is_ok_and(|screen| crate::ops::prompt_holds_text(&screen))
}

/// Timestamp (seconds) written by the `tool` marker: `<secs> <command>`.
fn tool_started(run_dir: &Path) -> Option<i64> {
    holder::tool_marker(run_dir).map(|(secs, _)| secs)
}

impl Liveness {
    pub fn new() -> Liveness {
        Liveness::default()
    }

    /// A liveness that reads process snapshots from `bin` instead of `FLEET_PS_BIN`.
    pub fn with_ps_bin(bin: std::path::PathBuf) -> Liveness {
        Liveness {
            ps: Some(bin),
            net: NetProbe::Off,
            ..Liveness::default()
        }
    }

    /// Probe the network with `bin` (a `route` stand-in) instead of leaving it unprobed.
    pub fn with_route_bin(mut self, bin: std::path::PathBuf) -> Liveness {
        self.net = NetProbe::Bin(bin);
        self
    }

    /// A worker whose `fleet` only writes `<run>/status` never reaches fleetd. A word of the
    /// current launch that still disagrees with the run on the next pass goes through the normal
    /// `set` path, report gate included. A file older than the last state change is refused by
    /// the store and ignored. Returns whether the run changed.
    async fn status_file(&self, ctx: &SpawnCtx, run: &RunRow) -> Result<bool> {
        // a placed run's files are its host's to apply
        if run.host.is_some()
            || !matches!(
                run.state,
                RunState::Running | RunState::Blocked | RunState::Review
            )
        {
            return Ok(false);
        }
        let path = Path::new(&run.run_dir).join("status");
        let found = std::fs::read_to_string(&path).ok().and_then(|body| {
            let mut lines = body.lines();
            let word = lines.next()?.trim();
            let state: WorkerState = serde_json::from_value(word.into()).ok()?;
            // `YYYY-MM-DD HH:MM:SS note`
            let note = lines.next().and_then(|l| l.get(20..)).map(str::to_owned);
            Some((state, note, mtime(&path)?))
        });
        let Some((state, note, at)) = found.filter(|(s, ..)| s.run_state() != run.state) else {
            self.status_seen
                .lock()
                .expect("status_seen lock")
                .remove(&run.id);
            return Ok(false);
        };
        let Some(launch) = ctx.store.latest_launch(run.id).await? else {
            return Ok(false);
        };
        if !launch.on_hub()
            || launch.started_at.is_none_or(|s| at.as_second() < s)
            || crate::spool::pending_for_launch(&ctx.paths, &launch.id)
        {
            return Ok(false);
        }
        let mtime_ms = at.as_millisecond();
        {
            let mut seen = self.status_seen.lock().expect("status_seen lock");
            match seen.get_mut(&run.id) {
                Some(s) if s.mtime_ms == mtime_ms => {
                    if s.done {
                        return Ok(false);
                    }
                }
                _ => {
                    let first = StatusSeen {
                        mtime_ms,
                        done: false,
                    };
                    seen.insert(run.id, first);
                    return Ok(false);
                }
            }
        }
        let word = crate::worker::worker_word(state);
        // one op per version of the file, so a restarted daemon never applies it twice
        // a real uuid: the hub drops a signal of a worker host with any other id
        let name = format!("status-file/{}/{mtime_ms}", launch.id);
        let uuid = Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes()).to_string();
        let op = SpoolOp::Set(SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: launch.id.clone(),
            state,
            note,
            verdict: None,
            entry: uuid.clone(),
        });
        let hook = StatusFollowUp(ctx);
        // the store refuses an op older than the last state change; a millisecond off makes the
        // file have to be strictly newer
        let written = Timestamp::from_millisecond(mtime_ms - 1).unwrap_or(at);
        let res = crate::spool::apply_op_gated(
            &*ctx.store,
            &uuid,
            op,
            Some(written),
            Some(&hook),
            Some(ctx),
        )
        .await?;
        // only now: a store error leaves this version of the file to the next pass
        if let Some(s) = self
            .status_seen
            .lock()
            .expect("status_seen lock")
            .get_mut(&run.id)
        {
            s.done = true;
        }
        match res {
            ApplyResult::Refused(why)
                if !why.starts_with("stale op") && !why.starts_with("stale launch") =>
            {
                let text = format!(
                    "the status file says {word} but the run is {}: {why}",
                    run.state.as_str()
                );
                raise_needs_owner(
                    &ctx.hub,
                    ctx.notifier.as_ref(),
                    run,
                    "status_refused",
                    &text,
                )
                .await?;
                Ok(false)
            }
            ApplyResult::Applied => Ok(true),
            _ => Ok(false),
        }
    }

    /// Forget the per-run state of runs that are no longer open, so a long-lived daemon does
    /// not keep a screen hash, a busy mark, a failed-continue count or a holder window for
    /// every run it ever judged.
    fn prune(&self, open: &HashSet<i64>) {
        self.screens
            .lock()
            .expect("screens lock")
            .retain(|_, (run, _, _)| open.contains(run));
        self.busy_at
            .lock()
            .expect("busy_at lock")
            .retain(|run, _| open.contains(run));
        self.say_fails
            .lock()
            .expect("say_fails lock")
            .retain(|run, _| open.contains(run));
        self.net_due
            .lock()
            .expect("net_due lock")
            .retain(|run, _| open.contains(run));
        self.holders.retain_open(open);
        self.status_seen
            .lock()
            .expect("status_seen lock")
            .retain(|run, _| open.contains(run));
    }

    /// How much per-run state is held: screens, busy marks, failed-continue counts, holder
    /// windows. For tests of the pruning.
    pub fn tracked(&self) -> (usize, usize, usize, usize) {
        (
            self.screens.lock().expect("screens lock").len(),
            self.busy_at.lock().expect("busy_at lock").len(),
            self.say_fails.lock().expect("say_fails lock").len(),
            self.holders.len(),
        )
    }

    async fn network_up(&self) -> Option<bool> {
        let bin = match &self.net {
            NetProbe::Off => return None,
            NetProbe::Real => crate::power::route_bin(),
            NetProbe::Bin(b) => b.clone(),
        };
        tokio::task::spawn_blocking(move || crate::power::network_up(&bin))
            .await
            .ok()
            .flatten()
    }

    async fn ps_text(&self, cell: &tokio::sync::OnceCell<Option<String>>) -> Option<String> {
        cell.get_or_init(|| async {
            let bin = self.ps.clone().unwrap_or_else(signals::ps_bin);
            signals::snapshot(&bin).await
        })
        .await
        .clone()
    }

    /// The pid of the run's worker, `None` when Rex cannot say.
    async fn root_pid(ctx: &SpawnCtx, run: &RunRow, launch: &LaunchRow) -> Option<u32> {
        let session = run
            .rex_session
            .clone()
            .or((ctx.cfg_for)(&run.project).rex_session)?;
        match ctx
            .term
            .process(&session, launch.block_id.as_deref()?)
            .await
        {
            Ok(crate::rex::ProcState::Running { pid }) => Some(pid),
            _ => None,
        }
    }

    /// Whether an opencode launch has a talking plugin. One that stays silent for the
    /// configured `plugin_wait` files the review item `opencode_plugin` once; the run is then
    /// read like a hookless one.
    async fn plugin_hooks(
        &self,
        ctx: &SpawnCtx,
        run: &RunRow,
        launch: &LaunchRow,
        cfg: &crate::config::Config,
        now_s: i64,
    ) -> bool {
        if launch.plugin_seen_at.is_some() {
            return true;
        }
        let started = launch.started_at.unwrap_or(now_s);
        if now_s - started < cfg.opencode.plugin_wait.as_secs() as i64 {
            return false;
        }
        // one item per launch, even after the owner resolved it
        let key = format!("oc-plugin-item:{}", launch.id);
        if ctx.store.meta_get(&key).await.ok().flatten().is_some() {
            return false;
        }
        let reason = crate::reviewq::Reason::OpencodePlugin.as_str();
        let why = "plugin sent no event; liveness falls back to output";
        match worker::hub_notice(&*ctx.store, run.id, &key, reason, why).await {
            Ok(None) => {}
            Ok(Some(_)) => return false,
            Err(e) => {
                tracing::warn!(error = %e, "queueing the opencode_plugin notice failed");
                return false;
            }
        }
        match crate::reviewq::daemon_item(
            &ctx.hub,
            Some(run),
            &run.project,
            &run.ticket,
            reason,
            why,
            None,
        )
        .await
        {
            Ok(_) => {
                if let Err(e) = ctx.store.meta_set(&key, "1").await {
                    tracing::warn!(error = %e, "recording the opencode_plugin item failed");
                }
            }
            Err(e) => tracing::warn!(error = %e, "filing the opencode_plugin item failed"),
        }
        false
    }

    /// Hookless runtimes send no beats: a change of the screen is their output.
    async fn screen_output(
        &self,
        ctx: &SpawnCtx,
        run: &RunRow,
        launch: &LaunchRow,
        now_s: i64,
    ) -> Option<i64> {
        let session = run
            .rex_session
            .clone()
            .or((ctx.cfg_for)(&run.project).rex_session)?;
        let screen = ctx
            .term
            .capture(&session, launch.block_id.as_deref()?, 60)
            .await
            .ok()?;
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        screen.hash(&mut h);
        let h = h.finish();
        let mut m = self.screens.lock().expect("screens lock");
        match m.get_mut(&launch.id) {
            Some(e) if e.1 == h => Some(e.2).filter(|t| *t > 0),
            Some(e) => {
                e.1 = h;
                e.2 = now_s;
                Some(now_s)
            }
            None => {
                // a relaunch starts a new launch: the run's older screens are dead weight
                m.retain(|_, (r, _, _)| *r != run.id);
                m.insert(launch.id.clone(), (run.id, h, 0));
                None
            }
        }
    }

    /// The cheap signals: beats, status, report, progress, plugin events and, for a hookless
    /// runtime, the screen.
    async fn observe(
        &self,
        ctx: &SpawnCtx,
        run: &RunRow,
        launch: &LaunchRow,
        hooks: bool,
        now_s: i64,
    ) -> Observed {
        // the same output signal `fleet health` reports: transcripts and opencode logs count
        let mut at = {
            let (r, l, home) = (run.clone(), launch.clone(), ctx.paths.claude_home.clone());
            tokio::task::spawn_blocking(move || crate::health::last_output_cheap(&r, &l, &home))
                .await
                .unwrap_or_else(|_| last_activity(run, launch, Path::new(&run.run_dir)))
        };
        if !hooks
            && let Some(t) = self.screen_output(ctx, run, launch, now_s).await
            && let Ok(t) = Timestamp::from_second(t)
        {
            at = at.max(t);
        }
        let mut busy = None;
        if let Some(b) = self.busy_at.lock().expect("busy_at lock").get(&run.id)
            && let Ok(b) = Timestamp::from_second(*b)
        {
            at = at.max(b);
            busy = Some(b);
        }
        Observed {
            at,
            cpu_busy: false,
            busy,
        }
    }

    #[allow(clippy::too_many_arguments)]
    /// The costly signals, read only once the cheap ones say quiet: process CPU, a live wait
    /// command and writes to the worktree.
    async fn deepen(
        &self,
        ctx: &SpawnCtx,
        run: &RunRow,
        launch: &LaunchRow,
        cfg: &crate::config::LivenessCfg,
        now: Timestamp,
        ps: &tokio::sync::OnceCell<Option<String>>,
        obs: &mut Observed,
    ) {
        if run.cwd.is_some() {
            let (r, now_s) = (run.clone(), now.as_second());
            // files stamped in the future are clock skew, dropped per file
            if let Ok(Some(t)) =
                tokio::task::spawn_blocking(move || crate::health::worktree_output(&r, now_s)).await
            {
                obs.at = obs.at.max(t);
            }
        }
        let Some(root) = Self::root_pid(ctx, run, launch).await else {
            return;
        };
        let Some(text) = self.ps_text(ps).await else {
            return;
        };
        if signals::tree_cpu(&text, root) >= cfg.cpu_busy {
            obs.cpu_busy = true;
            obs.at = now;
            obs.busy = Some(now);
            self.busy_at
                .lock()
                .expect("busy_at lock")
                .insert(run.id, now.as_second());
        }
        let Ok(re) = regex::Regex::new(&cfg.wait_re) else {
            return;
        };
        if let Some((cmd, age)) = signals::wait_child(&text, root, &re) {
            if age < cfg.wait_max.as_secs() {
                obs.at = now;
                obs.busy = Some(now);
                self.busy_at
                    .lock()
                    .expect("busy_at lock")
                    .insert(run.id, now.as_second());
            } else if ctx
                .store
                .notify_once(run.id, &format!("wait_overdue:{}", launch.id))
                .await
                .unwrap_or(false)
            {
                let detail = format!("{} min in `{}`", age / 60, crate::redact::redact(&cmd));
                if let Err(e) = ctx
                    .hub
                    .emit(EventKind::WaitOverdue.new_event(
                        Some(&run.project),
                        Some(run.id),
                        Some(&run.ticket),
                        &detail,
                    ))
                    .await
                {
                    tracing::warn!(error = %e, "wait overdue event failed");
                }
            }
        }
    }

    /// One liveness pass. `lock_run_dirs` are the run dirs that hold a build slot (a waiter is
    /// covered by its `tool` marker). A second stall of the same run emits the event but no new
    /// notification (notifications dedupe per run and reason). A tab the owner closes by hand
    /// counts as a death and relaunches under the cap; `stop` never does.
    pub async fn pass(
        &self,
        ctx: &SpawnCtx,
        lock_run_dirs: &HashSet<String>,
    ) -> Result<PassReport> {
        let now = ctx.clock.now();
        let now_s = now.as_second();
        let mut report = PassReport::default();
        {
            let mono = ctx.clock.monotonic();
            let mut last = self.last_tick.lock().expect("last_tick lock");
            // The first pass counts as a wake: workers kept running while fleetd was away.
            // After that a sleep is wall time the monotonic clock did not see; a slow pass
            // (inline launches, a gate wait) moves both clocks alike and is not a sleep.
            let slept = last.is_none_or(|(wall, m)| {
                let wall_ms = i128::from(now.as_millisecond() - wall.as_millisecond());
                let mono_ms = mono.saturating_sub(m).as_millis() as i128;
                wall_ms - mono_ms > SLEEP_SLACK_MS
            });
            if slept {
                *self.reset_at.lock().expect("reset_at lock") = Some(now);
            }
            *last = Some((now, mono));
        }
        // A network outage pauses the judgment of every run; when the network is back the timers
        // restart (like after a sleep) and a run that was quiet for the whole outage is nudged.
        let net = self.network_up().await;
        let mut net_back: Option<i64> = None;
        {
            let mut down = self.down_since.lock().expect("down_since lock");
            match (net, *down) {
                (Some(false), None) => *down = Some(now_s),
                (Some(false), Some(_)) => {}
                (_, Some(since)) => {
                    *down = None;
                    net_back = Some(since);
                    *self.reset_at.lock().expect("reset_at lock") = Some(now);
                }
                _ => {}
            }
            if down.is_some() {
                return Ok(report);
            }
        }
        let reset_at = *self.reset_at.lock().expect("reset_at lock");
        let ps: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::new();
        let mut holders: Vec<(RunRow, LaunchRow, Observed, bool)> = Vec::new();
        let mut waiters: Vec<RunRow> = Vec::new();

        let open = ctx
            .store
            .list_runs(RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await?;
        self.prune(&open.iter().map(|r| r.id).collect());
        for mut run in open {
            let cfg = (ctx.cfg_for)(&run.project).liveness;
            if (run.state != RunState::Running || run.host.is_some()) && run.stalled_at.is_some() {
                ctx.store.set_stalled(run.id, None).await?;
                clear_needs_owner(
                    ctx.notifier.as_ref(),
                    &run,
                    crate::reviewq::Reason::Stalled.as_str(),
                );
                report.cleared.push(run.id);
            }
            // A deferred relaunch (a transient failure, see `ops::relaunch_or_fail`) is retried
            // once its backoff is over; until then the run is not judged for its quiet.
            if run.state == RunState::Running
                && let Some(next_at) = retry_at(ctx, run.id).await?
            {
                if next_at > now_s {
                    continue;
                }
                // shutting down: the retry stays due for the next daemon
                if ctx.run_locks.launches.is_closed() {
                    continue;
                }
                // the pass never waits for a run's lock: a busy run is looked at next time
                let Ok(guard) = ctx.run_locks.lock_for(run.id).try_lock_owned() else {
                    tracing::debug!(ticket = %run.ticket, "busy: the relaunch retry waits");
                    continue;
                };
                // what was read before the lock may be over
                let now_run = ctx.store.get_run(run.id).await?;
                if now_run.state != RunState::Running
                    || retry_at(ctx, run.id).await?.is_none_or(|at| at > now_s)
                {
                    continue;
                }
                // a run with a live launch has nothing to retry: the key is stale (a launch
                // started some other way), so it goes and the run is judged normally
                let live = match crate::spawn::live_launch(ctx, &now_run).await {
                    Ok(l) => l.is_some(),
                    // Rex unreachable: leave the key, look again next pass
                    Err(_) => continue,
                };
                if live {
                    ctx.store
                        .meta_delete(&crate::ops::relaunch_retry_key(run.id))
                        .await?;
                    // judging the run may take its lock
                    drop(guard);
                } else {
                    let o = ctx
                        .store
                        .meta_get(&crate::ops::relaunch_overrides_key(run.id))
                        .await?
                        .and_then(|v| serde_json::from_str(&v).ok())
                        .unwrap_or_default();
                    // the task logs its own failure
                    let _ = crate::ops::relaunch_or_fail_detached(ctx, &now_run, o, guard).await;
                    continue;
                }
            }
            // the rest judges a tab and files of this machine: a placed run belongs to its host
            if run.host.is_some() {
                if run.state == RunState::Spawning {
                    recover_spawning(ctx, run.id, now_s).await?;
                }
                continue;
            }
            match self.status_file(ctx, &run).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(error = %e, ticket = %run.ticket, "status file check failed")
                }
            }
            match run.state {
                RunState::Spawning => recover_spawning(ctx, run.id, now_s).await?,
                RunState::Running => {
                    // paused on a refusal: no stall judgment, no continue nudge, until the
                    // worker reports real progress (a new turn: `working`); the idle prompt the
                    // refused turn leaves behind is not progress
                    if run.waiting_reason.as_deref() == Some(crate::failover::REFUSAL_PAUSE) {
                        if run.prog_state.as_deref() != Some("working") {
                            continue;
                        }
                        ctx.store.set_waiting_reason(run.id, None).await?;
                    }
                    if let Some(until) = run.limited_until {
                        if until > now_s {
                            continue;
                        }
                        // The wait is over: tell a worker still stopped on the limit to go on
                        // (a failed say keeps the wait, so the next pass retries), and restart
                        // its activity clock so it is not flagged for the quiet it spent waiting.
                        let mut end = WaitEnd::Over;
                        if matches!(run.prog_state.as_deref(), Some("idle" | "error")) {
                            let at_rest = at_rest(ctx, &run, now_s, cfg.tool_max.as_secs()).await;
                            if !at_rest && active_since_report(&run) {
                                // resumed by hand: nothing is left to continue
                                end = WaitEnd::Resumed;
                                if run.stalled_at.is_some() {
                                    unflag_stalled(ctx, &run, &mut report).await?;
                                    run.stalled_at = None;
                                }
                            } else {
                                let r = RunRef {
                                    project: run.project.clone(),
                                    ticket: run.ticket.clone(),
                                    kind: run.kind,
                                };
                                match crate::ops::say_retry(ctx, &r, crate::ops::CONTINUE).await {
                                    Ok(s) if s.outcome == crate::ops::SayOutcome::Inboxed => {
                                        // not typed: the wait stays and the next pass tries again.
                                        // After the bound of tries on a worker at rest the owner
                                        // is told, once
                                        let n = {
                                            let mut m =
                                                self.say_fails.lock().expect("say_fails lock");
                                            let (kept, errors) = m.entry(run.id).or_default();
                                            *errors = 0;
                                            if at_rest {
                                                *kept = kept.saturating_add(1);
                                            }
                                            *kept
                                        };
                                        if !at_rest {
                                            // a worker that looks busy may hang: judge it too
                                            end = WaitEnd::Busy;
                                        } else {
                                            if n == CONTINUE_ATTEMPTS && run.stalled_at.is_none() {
                                                let why = format!(
                                                    "could not send continue after the limit ({n} attempts)"
                                                );
                                                flag_stalled(ctx, &run, now_s, &mut report, why)
                                                    .await?;
                                            }
                                            continue;
                                        }
                                    }
                                    Ok(_) => {
                                        let at = std::time::UNIX_EPOCH
                                            + std::time::Duration::from_secs(now_s as u64);
                                        let _ = crate::hooks::touch(Path::new(&run.run_dir), at);
                                    }
                                    Err(e) => {
                                        tracing::warn!(error = %e, ticket = %run.ticket, "continue after the limit failed");
                                        end = WaitEnd::Failed;
                                    }
                                }
                            }
                        }
                        if end == WaitEnd::Failed {
                            let n = {
                                let mut m = self.say_fails.lock().expect("say_fails lock");
                                let (_, errors) = m.entry(run.id).or_default();
                                *errors += 1;
                                *errors
                            };
                            if n < CONTINUE_ATTEMPTS {
                                continue;
                            }
                            // stop retrying: the owner has to look at this run
                            if run.stalled_at.is_none() {
                                let why = format!(
                                    "could not send continue after the limit ({n} attempts)"
                                );
                                flag_stalled(ctx, &run, now_s, &mut report, why).await?;
                            }
                        }
                        if end != WaitEnd::Busy {
                            self.say_fails
                                .lock()
                                .expect("say_fails lock")
                                .remove(&run.id);
                            ctx.store.set_limited_until(run.id, None).await?;
                        }
                        if matches!(end, WaitEnd::Over | WaitEnd::Failed) {
                            continue;
                        }
                    }
                    let Some(launch) = ctx.store.latest_launch(run.id).await? else {
                        continue;
                    };
                    let dir = Path::new(&run.run_dir);
                    let active = last_activity(&run, &launch, dir).as_second();
                    let due = {
                        let mut due = self.net_due.lock().expect("net_due lock");
                        if let Some(since) = net_back {
                            due.insert(run.id, (since, 0));
                        }
                        due.get(&run.id).copied()
                    };
                    // done once typed, or once the run moved on by itself
                    if let Some((since, missed)) = due {
                        let nudge = match active <= since {
                            true => Some(self.network_back_nudge(ctx, &run).await),
                            false => None,
                        };
                        let typed = nudge == Some(Nudged::Typed);
                        if typed || active > since {
                            self.net_due.lock().expect("net_due lock").remove(&run.id);
                            if typed && run.stalled_at.is_some() {
                                unflag_stalled(ctx, &run, &mut report).await?;
                                run.stalled_at = None;
                            }
                        } else if nudge == Some(Nudged::Kept)
                            && at_rest(ctx, &run, now_s, cfg.tool_max.as_secs()).await
                        {
                            // only a worker at rest counts: a busy one is tried again, silently
                            let n = missed.saturating_add(1);
                            self.net_due
                                .lock()
                                .expect("net_due lock")
                                .insert(run.id, (since, n));
                            if n == CONTINUE_ATTEMPTS && run.stalled_at.is_none() {
                                let why = format!(
                                    "could not send continue after the network came back ({n} attempts)"
                                );
                                flag_stalled(ctx, &run, now_s, &mut report, why).await?;
                                run.stalled_at = Some(now_s);
                            }
                        }
                    }
                    let hooks = {
                        let full = (ctx.cfg_for)(&run.project);
                        let (rt, _, _) = crate::failover::current(&full, &run);
                        if rt == "opencode" {
                            // the plugin is the hook: until it reports in, the screen is the output
                            self.plugin_hooks(ctx, &run, &launch, &full, now_s).await
                        } else {
                            full.runtimes.get(&rt).is_none_or(|r| r.hooks)
                        }
                    };
                    let stale_s = cfg.stale_after.as_secs() as i64;
                    // Real activity only: a reset (sleep, restart) moves the stall timer
                    // forward but is never a sign of life, so it cannot clear a raised stall.
                    let mut obs = self.observe(ctx, &run, &launch, hooks, now_s).await;
                    let held = lock_run_dirs.contains(&run.run_dir);
                    let tool_active = tool_started(dir).is_some_and(|ts| {
                        now_s - ts >= 0 && ((now_s - ts) as u64) < cfg.tool_max.as_secs()
                    });
                    // One timer for both the deepen gate and the stale test: the nudge-ignore
                    // clamp applies to output only, never to CPU or wait-child time.
                    let timer_of = |obs: &Observed| {
                        let mut real = obs.at;
                        if let Some(n) = launch.nudged_at
                            && real.as_second() > n
                            && real.as_second() <= n + cfg.nudge_ignore.as_secs() as i64
                            && !obs.cpu_busy
                            && let Ok(t) = Timestamp::from_second(n)
                        {
                            real = t;
                        }
                        if let Some(b) = obs.busy {
                            real = real.max(b);
                        }
                        if held || tool_active {
                            real = now;
                        }
                        let mut timer = reset_at.map_or(real, |r| real.max(r));
                        if launch.nudges > 0
                            && let Some(t) = launch
                                .nudged_at
                                .and_then(|n| Timestamp::from_second(n).ok())
                        {
                            timer = timer.max(t);
                        }
                        (real, timer)
                    };
                    if !held && !tool_active && now_s - timer_of(&obs).1.as_second() > stale_s {
                        self.deepen(ctx, &run, &launch, &cfg, now, &ps, &mut obs)
                            .await;
                    }
                    let (real, timer) = timer_of(&obs);
                    let quiet = now_s - timer.as_second();
                    let stale = quiet > stale_s;
                    if stale && run.stalled_at.is_none() {
                        self.stalled_flow(
                            ctx,
                            &run,
                            &launch,
                            &cfg,
                            real,
                            quiet,
                            now_s,
                            &mut report,
                        )
                        .await?;
                    } else if !stale && run.stalled_at.is_some_and(|at| real.as_second() > at) {
                        ctx.store.set_stalled(run.id, None).await?;
                        clear_needs_owner(
                            ctx.notifier.as_ref(),
                            &run,
                            crate::reviewq::Reason::Stalled.as_str(),
                        );
                        report.cleared.push(run.id);
                    }
                    if held {
                        holders.push((run.clone(), launch.clone(), obs, hooks));
                    } else if tool_active
                        && holder::tool_command(dir).is_some_and(|c| holder::is_slot_wait(&c))
                    {
                        waiters.push(run.clone());
                    }
                }
                RunState::Blocked if run.limited_until.is_some_and(|u| u <= now_s) => {
                    // nothing to continue: the worker waits for its owner
                    ctx.store.set_limited_until(run.id, None).await?;
                }
                RunState::Failed if run.fail_kind.as_deref() == Some("process_exited") => {
                    let window = cfg.relaunch_window.as_secs() as i64;
                    // Dead-worker relaunches in the window; the first launch, failovers and
                    // owner relaunches are not counted.
                    let n = ctx
                        .store
                        .count_scheduler_relaunches(run.id, now_s - window)
                        .await?;
                    // A worker that died on a rate limit waits it out: the same model would
                    // hit the limit again at once.
                    if run.limited_until.is_some_and(|u| u > now_s) {
                        continue;
                    }
                    if n < cfg.relaunch_max {
                        // this requeue is the scheduler's own, whatever the owner asked before
                        ctx.store
                            .meta_delete(&crate::queue::owner_relaunch_key(run.id))
                            .await?;
                        // Everything the placement reads is written while the run is still
                        // `failed` (never claimable); the move to `queued` is the last step, so
                        // a queue pass can never place the old model or leave the priority
                        // behind. A placement that fails ends in `failed` without the
                        // `process_exited` kind, so it is never retried here.
                        let cfg_full = (ctx.cfg_for)(&run.project);
                        let used = crate::failover::used_entries(
                            &cfg_full,
                            &ctx.store.list_launches(run.id).await?,
                        );
                        let o = crate::failover::on_exit_excluding(&cfg_full, &run, &used);
                        // params and the move to `queued` are one transaction: a crash can
                        // never leave the next entry written on a run that is still `failed`
                        let params = serde_json::json!({
                            "priority": RELAUNCH_PRIORITY,
                            "runtime": o.runtime,
                            "model": o.model,
                        })
                        .to_string();
                        if !ctx
                            .store
                            .requeue_with_params(run.id, &params, now_s)
                            .await?
                        {
                            continue;
                        }
                        if let Some(rt) = &o.runtime {
                            let (cur_rt, cur_model, _) = crate::failover::current(&cfg_full, &run);
                            let from = crate::failover::label(&cur_rt, cur_model.as_deref());
                            let to = crate::failover::label(rt, o.model.as_deref());
                            ctx.hub
                                .emit(EventKind::Failover.new_event(
                                    Some(&run.project),
                                    Some(run.id),
                                    Some(&run.ticket),
                                    &format!(
                                        "{from} -> {to} ({})",
                                        run.prog_kind.as_deref().unwrap_or("")
                                    ),
                                ))
                                .await?;
                        }
                        report.relaunched.push(run.id);
                    } else if crate::link::exec::cap_linked(ctx, &run, n, window).await? {
                        report.capped.push(run.id);
                    } else {
                        raise_needs_owner(
                            &ctx.hub,
                            ctx.notifier.as_ref(),
                            &run,
                            crate::reviewq::Reason::RelaunchCap.as_str(),
                            &format!("{n} relaunches in {} min", window / 60),
                        )
                        .await?;
                        ctx.store
                            .set_fail_kind(run.id, Some("relaunch_cap"))
                            .await?;
                        report.capped.push(run.id);
                    }
                }
                _ => {}
            }
        }
        // a worker host has no queue pass: its linked runs are placed here
        if let Err(e) = crate::link::exec::relaunch_linked(ctx).await {
            tracing::warn!(error = %e, "relaunching linked runs failed");
        }
        self.holder_pass(ctx, &holders, &waiters, reset_at, now, &ps)
            .await?;
        Ok(report)
    }

    /// The network is back and the run said nothing during the outage: tell it to go on.
    /// Unless it was typed, the next pass tries again.
    async fn network_back_nudge(&self, ctx: &SpawnCtx, run: &RunRow) -> Nudged {
        let r = RunRef {
            project: run.project.clone(),
            ticket: run.ticket.clone(),
            kind: run.kind,
        };
        match crate::ops::say_retry(ctx, &r, crate::ops::CONTINUE).await {
            Ok(s) if s.outcome == crate::ops::SayOutcome::Inboxed => return Nudged::Kept,
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, ticket = %run.ticket, "continue after the network came back failed");
                return Nudged::Failed;
            }
        }
        if let Err(e) = ctx
            .hub
            .emit(EventKind::Nudge.new_event(
                Some(&run.project),
                Some(run.id),
                Some(&run.ticket),
                "network back: continue",
            ))
            .await
        {
            tracing::warn!(error = %e, "network back event failed");
        }
        Nudged::Typed
    }

    /// A run that waits on a build slot whose holder is quiet and idle on the CPU gets an
    /// event; the holder gets a review item, once per stall window. A holder whose process is
    /// gone never reaches here (`live_holder_dirs` drops it): the build lock heals itself.
    async fn holder_pass(
        &self,
        ctx: &SpawnCtx,
        holders: &[(RunRow, LaunchRow, Observed, bool)],
        waiters: &[RunRow],
        reset_at: Option<Timestamp>,
        now: Timestamp,
        ps: &tokio::sync::OnceCell<Option<String>>,
    ) -> Result<()> {
        let now_s = now.as_second();
        for (run, launch, obs, _hooks) in holders {
            let cfg = (ctx.cfg_for)(&run.project).liveness;
            let mut obs = *obs;
            let cheap = reset_at.map_or(obs.at, |r| obs.at.max(r));
            if waiters.is_empty() || now_s - cheap.as_second() <= cfg.stale_after.as_secs() as i64 {
                self.holders.end(run.id);
                continue;
            }
            self.deepen(ctx, run, launch, &cfg, now, ps, &mut obs).await;
            let at = reset_at.map_or(obs.at, |r| obs.at.max(r));
            let quiet = now_s - at.as_second();
            if obs.cpu_busy || quiet <= cfg.stale_after.as_secs() as i64 {
                self.holders.end(run.id);
                continue;
            }
            let mut first_for_holder = false;
            for w in waiters.iter().filter(|w| w.id != run.id) {
                if !self.holders.first(w, run) {
                    continue;
                }
                first_for_holder = true;
                ctx.hub
                    .emit(EventKind::HolderStalled.new_event(
                        Some(&w.project),
                        Some(w.id),
                        Some(&w.ticket),
                        &format!(
                            "waiting on the build slot of {}, quiet for {} min",
                            run.ticket,
                            quiet / 60
                        ),
                    ))
                    .await?;
            }
            if first_for_holder {
                let reason = crate::reviewq::Reason::HolderStalled.as_str();
                let text = format!(
                    "{} holds a build slot and has been quiet for {} min while other runs wait",
                    run.ticket,
                    quiet / 60
                );
                let key = format!("{reason}/{}/{now_s}", launch.id);
                if worker::hub_notice(&*ctx.store, run.id, &key, reason, &text)
                    .await?
                    .is_none()
                    && let Err(e) = crate::reviewq::daemon_item(
                        &ctx.hub,
                        Some(run),
                        &run.project,
                        &run.ticket,
                        reason,
                        &text,
                        None,
                    )
                    .await
                {
                    tracing::warn!(error = %e, "filing the holder_stalled item failed");
                }
            }
        }
        Ok(())
    }

    /// A quiet run: nudge it, flag it stalled when the nudge went unanswered, or stop nudging
    /// a worker that answers without changing anything.
    #[allow(clippy::too_many_arguments)]
    async fn stalled_flow(
        &self,
        ctx: &SpawnCtx,
        run: &RunRow,
        launch: &LaunchRow,
        cfg: &crate::config::LivenessCfg,
        real: Timestamp,
        quiet: i64,
        now_s: i64,
        report: &mut PassReport,
    ) -> Result<()> {
        if cfg.max_nudges == 0 {
            return flag_stalled(
                ctx,
                run,
                now_s,
                report,
                format!("no activity for {} min", quiet / 60),
            )
            .await;
        }
        let dir = Path::new(&run.run_dir);
        // `git status` can be slow: off the runtime thread, and a timeout keeps the last count
        let sig = {
            let (r, d, prev) = (run.clone(), dir.to_path_buf(), launch.nudge_sig.clone());
            tokio::task::spawn_blocking(move || nudge::signature_keeping(&r, &d, prev.as_deref()))
                .await
                .map_err(|e| crate::Error::Other(format!("nudge signature: {e}")))?
        };
        match nudge::decide(launch, real.as_second(), &sig, cfg.max_nudges) {
            nudge::Step::Nudge { n, reset } => {
                let why = format!("{n} of {}", cfg.max_nudges);
                let r = RunRef {
                    project: run.project.clone(),
                    ticket: run.ticket.clone(),
                    kind: run.kind,
                };
                let sent = crate::ops::say_retry(ctx, &r, &nudge::text(quiet / 60, &why)).await;
                if let Err(e) = &sent {
                    tracing::warn!(error = %e, ticket = %run.ticket, "nudge failed");
                }
                // a nudge nobody got still counts, so a worker that hangs while busy or behind
                // a draft ends as stalled; it is not told as one
                let typed = sent
                    .as_ref()
                    .is_ok_and(|s| s.outcome != crate::ops::SayOutcome::Inboxed);
                // the first nudge of a count records the signature later nudges compare to
                let keep = if n == 1 || reset {
                    Some(sig.as_str())
                } else {
                    launch.nudge_sig.as_deref()
                };
                ctx.store
                    .set_launch_nudge(&launch.id, n, now_s, keep.or(Some(&sig)))
                    .await?;
                if typed {
                    ctx.hub
                        .emit(EventKind::Nudge.new_event(
                            Some(&run.project),
                            Some(run.id),
                            Some(&run.ticket),
                            &format!("quiet for {} min, nudge {why}", quiet / 60),
                        ))
                        .await?;
                }
            }
            nudge::Step::Stalled => {
                flag_stalled(
                    ctx,
                    run,
                    now_s,
                    report,
                    format!("no activity for {} min after a nudge", quiet / 60),
                )
                .await?;
            }
            nudge::Step::Cap => {
                let text = format!(
                    "{} nudges with no change to the status, report or worktree",
                    launch.nudges
                );
                let reason = crate::reviewq::Reason::NudgeCap.as_str();
                let key = format!("{reason}/{}", launch.id);
                let linked = worker::hub_notice(&*ctx.store, run.id, &key, reason, &text).await?;
                let fresh = match linked {
                    Some(queued) => queued,
                    None => {
                        ctx.store
                            .notify_once(run.id, &format!("nudge_cap:{}", launch.id))
                            .await?
                    }
                };
                if fresh {
                    ctx.hub
                        .emit(EventKind::NudgeCap.new_event(
                            Some(&run.project),
                            Some(run.id),
                            Some(&run.ticket),
                            &text,
                        ))
                        .await?;
                    if linked.is_some() {
                        return Ok(());
                    }
                    if let Err(e) = ctx
                        .notifier
                        .notify("fleet", &format!("{} ignores nudges", run.ticket))
                    {
                        tracing::warn!(error = %e, "nudge cap notification failed");
                    }
                    if let Err(e) = crate::reviewq::daemon_item(
                        &ctx.hub,
                        Some(run),
                        &run.project,
                        &run.ticket,
                        crate::reviewq::Reason::NudgeCap.as_str(),
                        &text,
                        None,
                    )
                    .await
                    {
                        tracing::warn!(error = %e, "filing the nudge_cap item failed");
                    }
                }
            }
        }
        Ok(())
    }
}

async fn unflag_stalled(ctx: &SpawnCtx, run: &RunRow, report: &mut PassReport) -> Result<()> {
    ctx.store.set_stalled(run.id, None).await?;
    clear_needs_owner(
        ctx.notifier.as_ref(),
        run,
        crate::reviewq::Reason::Stalled.as_str(),
    );
    report.cleared.push(run.id);
    Ok(())
}

async fn flag_stalled(
    ctx: &SpawnCtx,
    run: &RunRow,
    now_s: i64,
    report: &mut PassReport,
    why: String,
) -> Result<()> {
    ctx.store.set_stalled(run.id, Some(now_s)).await?;
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        run,
        crate::reviewq::Reason::Stalled.as_str(),
        &why,
    )
    .await?;
    report.stalled.push(run.id);
    Ok(())
}
