//! Runs hub calls on a worker host: spawn, stop, say, peek and focus on local runs.
//!
//! Everything in a call is remote data: names and ids are validated before they reach a path or
//! an argv, and git and gh get each value as its own argument, never through a shell.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use tokio::io::AsyncReadExt;

use crate::accounts::Pick;
use crate::config::{self, HubCfg};
use crate::events::raise_needs_owner;
use crate::guard::GuardSpec;
use crate::link::wire::{
    HeldLaunch, HostCall, HostReply, LaunchRef, SignalBody, SpawnSpec, Spawned,
};
use crate::link::worker::{self, known, last_known, links_of, newest, own_key};
use crate::notify::Quiet;
use crate::opencode::launch::unstarted;
use crate::ops;
use crate::paths::{Paths, RunKind};
use crate::placed::is_repo;
use crate::project::{self, Project};
use crate::protocol::{RunRef, SpawnOverrides, WorktreeReq};
use crate::remote::doctor::{LocalBins, local_checks};
use crate::spawn::{self, Mode, RunLocks, SpawnCtx, SpawnFile};
use crate::state::{Cause, RunState};
use crate::store::{
    LaunchRow, LinkLaunch, NewRun, OutboxEntry, RunId, RunParams, RunRow, Tokens, Verdict,
};
use crate::{Error, Result, worktree};

pub(crate) const STALE: &str = "stale launch";
/// Longest a spawn waits for its clone, the wait for another one included.
const CLONE_TIMEOUT: Duration = Duration::from_secs(450);
/// Longest the remote may take to say whether it has a branch.
const REMOTE_WAIT: Duration = Duration::from_secs(30);
// the hub must still wait when this host gives up, or it never hears why and asks again;
// the last minute is for the launch itself, which waits for opencode's first message
const LAUNCH_TIME: Duration = Duration::from_secs(60);
const _: () = assert!(
    CLONE_TIMEOUT.as_secs()
        + REMOTE_WAIT.as_secs()
        + worktree::FETCH_WAIT.as_secs()
        + LAUNCH_TIME.as_secs()
        <= super::coordinator::SPAWN_TIMEOUT.as_secs()
        && crate::opencode::launch::LONGEST_WAIT.as_secs() < LAUNCH_TIME.as_secs()
);
const MAX_TITLE: usize = 200;
/// Reads of the held launches before giving up on a quiet moment.
const HELD_TRIES: usize = 3;

/// Keyed by the hub's run id: the executor and the liveness pass of one process never launch
/// the same hub run at once. Always taken before the run's own lock.
static HUB_RUNS: LazyLock<RunLocks> = LazyLock::new(RunLocks::default);

fn err(m: impl Into<String>) -> Error {
    Error::Other(m.into())
}

pub struct Executor {
    ctx: Arc<SpawnCtx>,
    hub: HubCfg,
    gh: PathBuf,
    gh_timeout: Duration,
    /// The host of the clone URLs `gh` writes.
    gh_host: String,
    /// Two runs of one project must not clone into the same directory at once.
    clone_lock: tokio::sync::Mutex<()>,
}

impl Executor {
    pub fn new(ctx: Arc<SpawnCtx>, hub: HubCfg) -> Self {
        let gh = std::env::var_os("FLEET_GH_BIN").map_or_else(|| "gh".into(), PathBuf::from);
        Executor {
            ctx,
            hub,
            gh,
            gh_timeout: CLONE_TIMEOUT,
            gh_host: std::env::var("GH_HOST").unwrap_or_else(|_| "github.com".into()),
            clone_lock: Default::default(),
        }
    }

    /// Use `gh` as the GitHub CLI.
    pub fn with_gh(mut self, gh: PathBuf) -> Self {
        self.gh = gh;
        self
    }

    /// Longest a spawn waits for its clone.
    pub fn with_gh_timeout(mut self, limit: Duration) -> Self {
        self.gh_timeout = limit;
        self
    }

    pub async fn handle(&self, call: HostCall) -> Result<HostReply> {
        self.dispatch(call).await.map_err(|e| self.scrub(e))
    }

    /// The hub gets the error text as is: this host's paths stay here.
    fn scrub(&self, e: Error) -> Error {
        let text = e.to_string();
        let home = &self.ctx.paths.home;
        let mut clean = text.clone();
        for (dir, name) in [
            (hub_root(&self.hub, home), "<root>"),
            (self.ctx.paths.state_dir.clone(), "<state>"),
            (home.clone(), "~"),
        ] {
            let real = dir.canonicalize().unwrap_or_else(|_| dir.clone());
            for d in [real, dir] {
                if d.components().count() > 1 {
                    clean = clean.replace(&*d.to_string_lossy(), name);
                }
            }
        }
        if clean == text { e } else { err(clean) }
    }

    async fn dispatch(&self, call: HostCall) -> Result<HostReply> {
        match call {
            HostCall::Spawn(spec) => Ok(HostReply::Spawned(self.spawn(*spec).await?)),
            HostCall::Stop { at, close, note } => Ok(HostReply::Stopped {
                tokens: self.stop(&at, close, note.as_deref()).await?,
            }),
            HostCall::Say { at, text } => {
                let lock = HUB_RUNS.lock_for(at.run);
                let _g = match lock.try_lock() {
                    Ok(guard) => guard,
                    // the host's own relaunch holds it for longer than the hub waits for a say
                    Err(_) => {
                        let (_, run) = self.current(&at).await?;
                        self.latest_attempt(&run).await?;
                        match ops::keep_while_launching(&self.ctx, run.id, &text).await? {
                            Some(said) => return Ok(HostReply::Said(said)),
                            None => lock.lock().await,
                        }
                    }
                };
                let (_, run) = self.current(&at).await?;
                self.latest_attempt(&run).await?;
                let accepted = || self.accepted(&run.project);
                Ok(HostReply::Said(
                    ops::say_guarded(&self.ctx, &run_ref(&run), &text, &accepted).await?,
                ))
            }
            HostCall::Peek { at, lines } => {
                let (_, run) = self.current(&at).await?;
                self.latest_attempt(&run).await?;
                Ok(HostReply::Screen {
                    text: ops::peek(&self.ctx, &run_ref(&run), lines).await?,
                })
            }
            HostCall::Focus { at } => self.focus(&at).await,
            HostCall::Relaunch { from, spec } => {
                Ok(HostReply::Spawned(self.relaunch(&from, *spec).await?))
            }
            HostCall::Doctor => self.doctor().await,
        }
    }

    /// What this host can reach. The commands block, so they run beside the other calls.
    async fn doctor(&self) -> Result<HostReply> {
        // no project: the global config
        let min_disk_gb = (self.ctx.cfg_for)("").capacity.min_disk_gb;
        tokio::task::spawn_blocking(move || local_checks(&LocalBins::from_env(), min_disk_gb))
            .await
            .map(HostReply::Checks)
            .map_err(|_| err("the host checks failed"))
    }

    /// The hub launches this host still holds: not stopped, and the latest of their local run or
    /// not opened yet (`alive` is false then, and `spawned` empty).
    /// Fails as a whole when Rex does not answer: a launch is never reported dead on a guess.
    /// So does a list this host changes all the time while it is read.
    pub async fn held(&self) -> Result<Vec<HeldLaunch>> {
        for _ in 0..HELD_TRIES {
            let links = self.ctx.store.link_launches().await?;
            let ids: Vec<_> = links.iter().map(|l| l.launch_id.clone()).collect();
            let held = self.held_of(links).await?;
            // a relaunch in between is not in `links`, and the launch it replaced not in `held`:
            // the hub would take the run as lost
            let now = self.ctx.store.link_launches().await?;
            if now.iter().map(|l| &l.launch_id).eq(&ids) {
                return Ok(held);
            }
        }
        Err(err("launches keep changing on this host"))
    }

    async fn held_of(&self, links: Vec<LinkLaunch>) -> Result<Vec<HeldLaunch>> {
        let mut held = Vec::new();
        for l in links {
            if l.stopped_at.is_some() {
                continue;
            }
            // read first: one that opens in between is then seen as the latest
            let unopened =
                l.spawned.is_none() && self.ctx.store.launch_run(&l.launch_id).await?.is_none();
            let latest = self.ctx.store.latest_launch(l.local_run).await?;
            let run = self.ctx.store.get_run(l.local_run).await?;
            let alive = if latest.is_some_and(|x| x.id == l.launch_id) {
                self.live(&run).await?.is_some()
            } else if unopened && run.state != RunState::Closed {
                false
            } else {
                continue;
            };
            held.push(HeldLaunch {
                spawned: stored(&l),
                at: LaunchRef {
                    run: l.hub_run,
                    launch_id: l.launch_id,
                    launch_n: l.hub_n,
                },
                alive,
            });
        }
        Ok(held)
    }

    /// The latest launch of the run when its process runs. An unreachable Rex is an error.
    async fn live(&self, run: &RunRow) -> Result<Option<LaunchRow>> {
        let Some((session, l)) = ops::target(&self.ctx, run).await? else {
            return Ok(None);
        };
        let open = l.ended_at.is_none() && l.window_id.is_some();
        let block = l.block_id.as_deref().unwrap_or("");
        Ok((open && ops::alive(&self.ctx, &session, block).await?).then_some(l))
    }

    /// The link row and local run of `at`, when it opened and no later launch the hub knows took
    /// over. One this host started itself does not make the hub's one stale.
    async fn current(&self, at: &LaunchRef) -> Result<(LinkLaunch, RunRow)> {
        let (link, opened) = self.linked(at).await?;
        if !opened || self.taken_over(at).await? {
            return Err(err(STALE));
        }
        let latest = self.ctx.store.latest_launch(link.local_run).await?;
        let mut later = links_of(&*self.ctx.store, link.local_run)
            .await?
            .into_iter()
            .skip_while(|l| l.launch_id != link.launch_id);
        if latest.is_none_or(|l| !later.any(|o| o.launch_id == l.id)) {
            return Err(err(STALE));
        }
        let run = self.ctx.store.get_run(link.local_run).await?;
        Ok((link, run))
    }

    /// The link row of `at`, and whether the launch opened: a held one, or one whose worktree
    /// failed, did not.
    async fn linked(&self, at: &LaunchRef) -> Result<(LinkLaunch, bool)> {
        let link = self.ctx.store.link_launch(&at.launch_id).await?;
        let Some(link) = link.filter(|l| l.hub_run == at.run && l.hub_n == at.launch_n) else {
            return Err(err(STALE));
        };
        let opened = self.ctx.store.launch_run(&link.launch_id).await?.is_some();
        let opened = opened || link.spawned.is_some();
        Ok((link, opened))
    }

    /// A newer launch the hub knows took over. Only one that opened does: the tabs of older
    /// launches are closed before a launch gets its row in `launches`, so without that row an
    /// older worker may still run, and the hub must be able to reach it. This makes `stale` a
    /// final answer: nothing older is left to stop. (A stop and a spawn of one run hold the same
    /// lock, so no launch is seen half opened.)
    async fn taken_over(&self, at: &LaunchRef) -> Result<bool> {
        let store = &self.ctx.store;
        for l in store.link_launches().await? {
            if l.hub_run == at.run
                && l.hub_n > at.launch_n
                && store.launch_run(&l.launch_id).await?.is_some()
                && known(&**store, &l).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Another launch that opened a tab in the local run of `link` and was not stopped.
    async fn holds_another(&self, link: &LinkLaunch) -> Result<bool> {
        let launches = self.ctx.store.list_launches(link.local_run).await?;
        let links = self.ctx.store.link_launches().await?;
        Ok(links.iter().any(|x| {
            x.local_run == link.local_run
                && x.launch_id != link.launch_id
                && x.stopped_at.is_none()
                && launches
                    .iter()
                    .any(|l| l.id == x.launch_id && l.window_id.is_some())
        }))
    }

    /// The run waits only for `link`, which the hub gives up or sees refused: no pass may start
    /// it now under a launch the hub never asked for. Failed and not closed, it can still get
    /// the hub's next launch, or a stop of the one before. It may have waited to replace a dead
    /// worker, which nothing starts now: the hub is told first, so that an error leaves the run
    /// queued and the hub asks again. The caller holds the run's lock.
    async fn unqueue(&self, link: &LinkLaunch) -> Result<()> {
        let store = &self.ctx.store;
        let links = links_of(&**store, link.local_run).await?;
        let newest = newest(&**store, &links).await?;
        if newest.is_none_or(|l| l.launch_id != link.launch_id)
            || store.get_run(link.local_run).await?.state != RunState::Queued
        {
            return Ok(());
        }
        self.retired(link).await?;
        let why = "the hub gave up a launch that was held here".to_string();
        // a queued run fails only as a claimed one; a crash in between queues it again, and the
        // hub asks again
        store
            .transition(link.local_run, RunState::Spawning, Cause::Scheduler, None)
            .await?;
        store
            .transition(
                link.local_run,
                RunState::Failed,
                Cause::SpawnFailed,
                Some(why),
            )
            .await?;
        store.set_fail_kind(link.local_run, None).await
    }

    /// Another launch the hub knows has this one's number, or a newer one: the hub's resend
    /// of `at` came too late.
    async fn superseded(&self, at: &LaunchRef) -> Result<bool> {
        for l in self.ctx.store.link_launches().await? {
            if l.hub_run == at.run
                && l.hub_n >= at.launch_n
                && l.launch_id != at.launch_id
                && known(&*self.ctx.store, &l).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `ops` finds a run by ticket, so it must be the ticket's latest attempt.
    async fn latest_attempt(&self, run: &RunRow) -> Result<()> {
        if ops::find(&self.ctx, &run_ref(run)).await?.id != run.id {
            return Err(err(STALE));
        }
        Ok(())
    }

    async fn stop(
        &self,
        at: &LaunchRef,
        close: Option<Verdict>,
        note: Option<&str>,
    ) -> Result<Option<Tokens>> {
        let lock = HUB_RUNS.lock_for(at.run);
        let _g = lock.lock().await;
        let (link, opened) = self.linked(at).await?;
        let run = self.ctx.store.get_run(link.local_run).await?;
        // A launch that never opened is always marked stopped, so that it never opens later. The
        // run is closed with it only when no other launch has it: a tab in it is not this one's.
        let spare = if opened {
            self.current(at).await?;
            false
        } else {
            run.state == RunState::Closed
                || self.taken_over(at).await?
                || self.holds_another(&link).await?
        };
        if spare && link.stopped_at.is_none() {
            let lock = self.ctx.run_locks.lock_for(link.local_run);
            let _r = lock.lock().await;
            self.unqueue(&link).await?;
        }
        // superseded by a later attempt on this ticket: nothing left to stop
        if !spare && ops::find(&self.ctx, &run_ref(&run)).await?.id == run.id {
            let r = run_ref(&run);
            match (close, run.state) {
                (Some(_), RunState::Closed) => {
                    if let Some((session, l)) = ops::target(&self.ctx, &run).await?
                        && let Some(window) = l.window_id
                        && let Err(e) = self.ctx.term.close_window(&session, &window).await
                    {
                        tracing::debug!(error = %e, "closing the tab of a closed run");
                    }
                }
                // a tab left open is this host's own: `close` has logged it
                (Some(v), state) => {
                    // a refused launch leaves the hub's run open: it may go on with an older
                    // worker, which this close ends
                    if v == Verdict::Abandoned
                        && matches!(state, RunState::Queued | RunState::Failed)
                    {
                        self.retired(&link).await?;
                    }
                    ops::close(&self.ctx, &r, v, note).await?;
                }
                (None, RunState::Queued | RunState::Failed) => {
                    self.retired(&link).await?;
                    ops::close(&self.ctx, &r, Verdict::Stopped, note).await?;
                }
                (None, RunState::Closed) => {}
                (None, _) => ops::stop(&self.ctx, &r).await?,
            }
        }
        // and the launches after it the hub never heard of: none of them is to start again.
        // One the hub knows gets a stop of its own
        let now = self.ctx.clock.now().as_second();
        let links = links_of(&*self.ctx.store, run.id).await?;
        for mut l in links
            .into_iter()
            .skip_while(|l| l.launch_id != link.launch_id)
            .filter(|l| l.stopped_at.is_none())
        {
            if l.launch_id != link.launch_id && (spare || known(&*self.ctx.store, &l).await?) {
                continue;
            }
            l.stopped_at = Some(now);
            self.ctx.store.insert_link_launch(&l).await?;
        }
        // after a stop `ops` skipped too: an error here makes the hub ask again
        spawn::close_left_tabs(&self.ctx, &self.ctx.store.get_run(run.id).await?).await?;
        let launches = self.ctx.store.list_launches(run.id).await?;
        let Some(launch) = launches.iter().find(|l| l.id == link.launch_id) else {
            return Ok(None);
        };
        let run = self.ctx.store.get_run(run.id).await?;
        Ok(spawn::launch_tokens(&self.ctx, &run, launch).await)
    }

    async fn focus(&self, at: &LaunchRef) -> Result<HostReply> {
        let (link, run) = self.current(at).await?;
        let Some((session, launch)) = ops::target(&self.ctx, &run).await? else {
            return Err(err(format!("{} has no tab", run.ticket)));
        };
        let Some(window) = launch.window_id else {
            return Err(err(format!("{} has no tab", run.ticket)));
        };
        // best effort: the hub still gets the label to look for
        if let Err(e) = self.ctx.term.focus(&session, &window).await {
            tracing::warn!(error = %e, "selecting the tab failed");
        }
        let live = self.ctx.term.list_blocks(Some(&session)).await.ok();
        let label = live
            .and_then(|b| {
                b.into_iter()
                    .find(|b| b.window_id.as_deref() == Some(window.as_str()))
            })
            .map(|b| b.label)
            .or_else(|| stored(&link).map(|s| s.label))
            .unwrap_or_default();
        Ok(HostReply::Focused { session, label })
    }

    async fn spawn(&self, spec: SpawnSpec) -> Result<Spawned> {
        // first: a stop that arrives after this spawn waits until the launch is known
        let lock = HUB_RUNS.lock_for(spec.at.run);
        let _g = lock.lock().await;
        self.accepted(&spec.project)?;
        validate(&spec).await?;
        self.spawn_locked(spec).await
    }

    /// `spawn` of a checked spec, with the hub run's lock held by the caller.
    async fn spawn_locked(&self, spec: SpawnSpec) -> Result<Spawned> {
        let at = &spec.at;
        let known = self.ctx.store.link_launch(&at.launch_id).await?;
        if let Some(link) = &known
            && let Some(s) = self.repeated(link, &spec, false).await?
        {
            return Ok(s);
        }
        if self.superseded(at).await? {
            return Err(err(STALE));
        }

        let root = self.clone_repo(&spec).await?;
        self.ctx
            .store
            .upsert_project(&Project {
                name: spec.project.clone(),
                root: root.clone(),
            })
            .await?;
        self.catch_up(&spec, &root).await?;
        let run = self.local_run(&spec, &root).await?;
        // recorded before anything can fail, so that a stop reaches the run
        let link = LinkLaunch {
            launch_id: at.launch_id.clone(),
            local_run: run.id,
            hub_run: at.run,
            hub_n: at.launch_n,
            spawned: None,
            stopped_at: None,
        };
        self.ctx.store.insert_link_launch(&link).await?;
        if !spec.inbox.is_empty() {
            append_inbox(Path::new(&run.run_dir), &spec.inbox)?;
        }
        let run = match self.launch(&spec, run.id).await {
            Ok(run) => run,
            Err(e) => {
                self.tell_if_retired(&link).await;
                return Err(e);
            }
        };
        self.record(link, &spec, &run).await
    }

    /// A run that comes back to this host starts from what was pushed since, not from the copy
    /// its last launch left here. Unpushed work in that copy is never dropped.
    async fn catch_up(&self, spec: &SpawnSpec, root: &Path) -> Result<()> {
        let Some(w) = spec.worktree.clone().filter(|_| spec.kind == RunKind::Work) else {
            return Ok(());
        };
        let links = self.ctx.store.link_launches().await?;
        if !links
            .iter()
            .any(|l| l.hub_run == spec.at.run && l.launch_id != spec.at.launch_id)
        {
            return Ok(());
        }
        match worktree::remote_has(root, &w.branch, REMOTE_WAIT).await {
            Ok(true) => {
                let root = root.to_path_buf();
                tokio::task::spawn_blocking(move || {
                    worktree::catch_up(&root, &w.branch, worktree::FETCH_WAIT)
                })
                .await
                .map_err(|e| err(e.to_string()))?
            }
            Ok(false) => Ok(()),
            Err(e) => {
                tracing::warn!(ticket = %spec.ticket, error = %e, "the branch was not updated");
                Ok(())
            }
        }
    }

    /// The launch `failed` did not start. The hub keeps the run on the worker before it, so tell
    /// it when that one's tab was closed for this launch.
    async fn tell_if_retired(&self, failed: &LinkLaunch) {
        if let Err(e) = self.retired(failed).await {
            tracing::warn!(error = %e, run = failed.hub_run, "telling the hub of a closed worker failed");
        }
    }

    async fn retired(&self, failed: &LinkLaunch) -> Result<()> {
        let store = &*self.ctx.store;
        let links = links_of(store, failed.local_run).await?;
        let before = links
            .iter()
            .filter(|l| l.launch_id != failed.launch_id && l.stopped_at.is_none());
        let Some((old, tab)) = before.filter_map(|l| Some((l, stored(l)?))).next_back() else {
            return Ok(());
        };
        let block = tab.block_id.as_deref().unwrap_or("");
        // a silent Rex is an error: nothing is told on a guess
        if ops::alive(&self.ctx, &tab.session, block).await? {
            return Ok(());
        }
        let body = SignalBody::NeedsOwner {
            reason: "spawn_failed".into(),
            text: "the launch failed on this host after its last worker was closed".into(),
        };
        let once = format!("link_retired/{}", old.launch_id);
        worker::push_signal_once(store, old, &once, body).await?;
        Ok(())
    }

    /// The answer to a request whose launch id is already known: `None` when nothing was
    /// opened for it yet. `locked`: the caller holds the run's lock.
    async fn repeated(
        &self,
        link: &LinkLaunch,
        spec: &SpawnSpec,
        locked: bool,
    ) -> Result<Option<Spawned>> {
        if link.hub_run != spec.at.run || link.hub_n != spec.at.launch_n {
            return Err(err("launch id is already used by another launch"));
        }
        if link.stopped_at.is_some() {
            return Err(err("refused: launch was stopped"));
        }
        if let Some(s) = stored(link) {
            return Ok(Some(s));
        }
        let launches = self.ctx.store.list_launches(link.local_run).await?;
        if !launches.iter().any(|l| l.id == link.launch_id) {
            return Ok(None);
        }
        // a tab was opened (or tried) for this id: never open a second one
        let run = self.ctx.store.get_run(link.local_run).await?;
        let mut live = self.live(&run).await?;
        if !locked && live.as_ref().is_some_and(unstarted) {
            // this host's own relaunch may still wait for opencode: its end decides
            let lock = self.ctx.run_locks.lock_for(run.id);
            let _g = lock.lock().await;
            live = self.live(&run).await?;
        }
        match live.filter(|l| l.id == link.launch_id) {
            None => return Err(err("this launch has no live tab on this host")),
            // fleetd died before the first message: an empty composer is no worker
            Some(l) if unstarted(&l) => return Err(err("this launch never got its first message")),
            Some(_) => {}
        }
        self.record(link.clone(), spec, &run).await.map(Some)
    }

    /// Refuse a project `[hub] accept` does not name.
    fn accepted(&self, project: &str) -> Result<()> {
        accepted(&self.ctx.paths, &self.hub.accept, project)
    }

    /// End the launch `from` and start `spec.at` for the same run, in the worktree and run_dir
    /// this host already has.
    async fn relaunch(&self, from: &LaunchRef, spec: SpawnSpec) -> Result<Spawned> {
        let lock = HUB_RUNS.lock_for(spec.at.run);
        let _g = lock.lock().await;
        validate(&spec).await?;
        self.accepted(&spec.project)?;
        if from.run != spec.at.run || spec.at.launch_n <= from.launch_n {
            return Err(err("refused: not a later launch of the same run"));
        }
        let at = &spec.at;
        let known = self.ctx.store.link_launch(&at.launch_id).await?;
        let link = match known {
            Some(link) => {
                if let Some(s) = self.repeated(&link, &spec, false).await? {
                    return Ok(s);
                }
                // a late resend of a launch that never opened replaces nothing newer, also not the
                // host's own relaunch of `from`, which may have a lower number
                if self.superseded(at).await? || self.taken_over(from).await? {
                    return Err(err(STALE));
                }
                link
            }
            None => {
                let (old, opened) = self.linked(from).await?;
                if opened {
                    self.current(from).await?;
                }
                if self.superseded(at).await? {
                    return Err(err(STALE));
                }
                LinkLaunch {
                    launch_id: at.launch_id.clone(),
                    local_run: old.local_run,
                    hub_run: at.run,
                    hub_n: at.launch_n,
                    spawned: None,
                    stopped_at: None,
                }
            }
        };
        // nothing of the run changes under another launch of it
        let run_lock = self.ctx.run_locks.lock_for(link.local_run);
        let run_guard = run_lock.lock().await;
        // A relaunch made on this host holds only the run's lock: it may have opened while this
        // one waited, under this launch's own id or, known to the hub, in place of `from`.
        if let Some(s) = self.repeated(&link, &spec, true).await? {
            return Ok(s);
        }
        if self.superseded(at).await? || self.taken_over(from).await? {
            return Err(err(STALE));
        }
        let run = self.ctx.store.get_run(link.local_run).await?;
        if run.project != spec.project || run.ticket != spec.ticket || run.kind != spec.kind {
            return Err(err("the hub run changed its project, ticket or kind"));
        }
        // the hub took its run away from this host and brings it back: a new attempt
        if run.state == RunState::Closed {
            drop(run_guard);
            return Box::pin(self.spawn_locked(spec)).await;
        }
        self.latest_attempt(&run).await?;
        if spec.kind == RunKind::Review
            && let Some(parent) = run.parent_run
        {
            let work = self.ctx.store.get_run(parent).await?;
            let sha = spec.review_sha.as_deref();
            self.check_reviewed(&work, Some(&run), sha).await?;
        }
        let cfg = (self.ctx.cfg_for)(&spec.project);
        check_runtime(&spec, &cfg)?;
        let guard = guard(&spec, &cfg);
        let sf = SpawnFile {
            title: title(&spec.title),
            goal: spec.goal.clone(),
            ..spawn_file(&run)?
        };
        // a held account must not cost the live worker its tab
        if spawn::live_launch(&self.ctx, &run).await?.is_some() {
            let runtime = spec.runtime.as_deref().or(run.runtime.as_deref());
            let runtime = runtime.unwrap_or(&cfg.defaults.runtime);
            let requested = spec
                .account
                .as_deref()
                .or_else(|| spawn::sticky_account(&cfg, runtime, run.account.as_deref()));
            let picked =
                spawn::pick_account(&self.ctx, &cfg, &run.project, runtime, requested).await?;
            if let Pick::Hold(reason) = picked {
                return Err(err(format!("not relaunched: {reason}")));
            }
        }
        spawn::write_run_dir(&self.ctx, Path::new(&run.run_dir), &spec.brief, &guard, &sf)?;
        self.apply(&spec, run.id, &guard, spec.model.clone())
            .await?;
        // a relaunch by the hub retires a stale failure kind, as a manual one does
        self.ctx.store.set_fail_kind(run.id, None).await?;
        self.ctx.store.insert_link_launch(&link).await?;
        if !spec.inbox.is_empty() {
            append_inbox(Path::new(&run.run_dir), &spec.inbox)?;
        }
        let run = match self.launch_held(&spec, run.id).await {
            Ok(run) => run,
            Err(e) => {
                self.tell_if_retired(&link).await;
                // a held one is refused for good; a run that never opened still waits here
                if self.holds_another(&link).await? {
                    Box::pin(self.unqueue(&link)).await?;
                }
                return Err(e);
            }
        };
        self.record(link, &spec, &run).await
    }

    /// The settings of the spec on the local run; `None` keeps the run's own.
    async fn apply(
        &self,
        spec: &SpawnSpec,
        id: RunId,
        guard: &GuardSpec,
        model: Option<String>,
    ) -> Result<RunRow> {
        let params = RunParams {
            exec: Some(guard.exec),
            exec_host: guard.host.clone(),
            runtime: spec.runtime.clone(),
            persona: spec.persona.clone(),
            model,
            effort: spec.effort.clone(),
            rounds: spec.rounds,
            ..Default::default()
        };
        let run = self.ctx.store.update_run_params(id, params).await?;
        if spec.account.is_some() {
            self.ctx
                .store
                .set_run_account(id, spec.account.as_deref())
                .await?;
        }
        // the host's own relaunch compares the head with this
        if spec.kind == RunKind::Review {
            let sha = spec.review_sha.as_deref();
            self.ctx.store.set_review_sha(id, sha).await?;
        }
        Ok(run)
    }

    /// Store what was launched so a repeated spawn answers the same.
    async fn record(
        &self,
        mut link: LinkLaunch,
        spec: &SpawnSpec,
        run: &RunRow,
    ) -> Result<Spawned> {
        let launches = self.ctx.store.list_launches(run.id).await?;
        let launch = launches
            .into_iter()
            .find(|l| l.id == link.launch_id)
            .ok_or_else(|| err("the launch opened no tab"))?;
        let branch = spec.worktree.as_ref().map(|w| w.branch.clone());
        let spawned = opened(&self.ctx, run, launch, branch, &title(&spec.title)).await?;
        link.spawned = Some(serde_json::to_string(&spawned).map_err(|e| err(e.to_string()))?);
        self.ctx.store.insert_link_launch(&link).await?;
        Ok(spawned)
    }

    /// The checkout of the spec's repository under the hub root, cloned when missing.
    async fn clone_repo(&self, spec: &SpawnSpec) -> Result<PathBuf> {
        let root = hub_root(&self.hub, &self.ctx.paths.home);
        let dir = root.join(&spec.project);
        let until = tokio::time::Instant::now() + self.gh_timeout;
        // a finished clone is renamed into place: a run of it waits for no other project's clone
        let _g = if dir.exists() {
            None
        } else {
            let wait = tokio::time::timeout_at(until, self.clone_lock.lock());
            Some(wait.await.map_err(|_| {
                err(format!(
                    "clone of {} not started: another clone still ran after {}s",
                    spec.project,
                    self.gh_timeout.as_secs()
                ))
            })?)
        };
        if dir.exists() {
            let origin = if dir.join(".git").exists() {
                git(&dir, &["config", "--get", "remote.origin.url"])
                    .await
                    .ok()
            } else {
                None
            };
            if !origin.is_some_and(|o| same_repo(&o, &spec.repo, &self.gh_host)) {
                return Err(err(format!(
                    "refused: the clone of {} exists and its origin is not {}/{}",
                    spec.project, self.gh_host, spec.repo
                )));
            }
        } else {
            std::fs::create_dir_all(&root).map_err(|e| Error::Io {
                path: root.clone(),
                source: e,
            })?;
            // cloned aside, so that a failed or killed clone never looks like the project
            let tmp = root.join(format!(".clone-{}", spec.project));
            let _ = std::fs::remove_dir_all(&tmp);
            let cloned = match self.gh_clone(&spec.repo, &tmp, until).await {
                Ok(()) => std::fs::rename(&tmp, &dir).map_err(|e| Error::Io {
                    path: dir.clone(),
                    source: e,
                }),
                Err(e) => Err(e),
            };
            if let Err(e) = cloned {
                let _ = std::fs::remove_dir_all(&tmp);
                return Err(e);
            }
        }
        dir.canonicalize().map_err(|e| Error::Io {
            path: dir,
            source: e,
        })
    }

    /// `gh repo clone`, its process group killed at `until`.
    async fn gh_clone(&self, repo: &str, dest: &Path, until: tokio::time::Instant) -> Result<()> {
        let mut child = tokio::process::Command::new(&self.gh)
            .args(["repo", "clone", repo])
            .arg(dest)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| err(format!("gh repo clone: {e}")))?;
        let pid = child.id();
        let mut pipe = child.stderr.take();
        let done = tokio::time::timeout_at(until, async {
            let mut stderr = Vec::new();
            if let Some(p) = pipe.as_mut() {
                p.read_to_end(&mut stderr).await?;
            }
            Ok::<_, std::io::Error>((child.wait().await?, stderr))
        })
        .await;
        let Ok(done) = done else {
            // git runs under gh: take the whole group down
            if let Some(pid) = pid.and_then(|p| i32::try_from(p).ok()) {
                // SAFETY: signal to the process group we created for this child.
                unsafe { libc::kill(-pid, libc::SIGKILL) };
            }
            let _ = child.kill().await;
            return Err(err(format!(
                "gh repo clone timed out after {}s",
                self.gh_timeout.as_secs()
            )));
        };
        let (status, stderr) = done.map_err(|e| err(format!("gh repo clone: {e}")))?;
        if !status.success() {
            tracing::warn!(stderr = %String::from_utf8_lossy(&stderr).trim(), "gh repo clone failed");
            return Err(err(format!(
                "gh repo clone failed ({status}): see the host's log"
            )));
        }
        Ok(())
    }

    /// The local run of the hub run: the open one is reused with the new brief and settings,
    /// else a new attempt is queued.
    async fn local_run(&self, spec: &SpawnSpec, root: &Path) -> Result<RunRow> {
        let ctx = &self.ctx;
        let links = ctx.store.link_launches().await?;
        let cfg = (ctx.cfg_for)(&spec.project);
        check_runtime(spec, &cfg)?;
        let mine = match links.iter().rev().find(|l| l.hub_run == spec.at.run) {
            Some(l) => Some(ctx.store.get_run(l.local_run).await?),
            None => None,
        };
        let reused = match spec.reuse_run {
            Some(hub_run) => {
                let link = links
                    .iter()
                    .rev()
                    .find(|l| l.hub_run == hub_run)
                    .ok_or_else(|| err("the run to reuse is not on this host"))?;
                let work = ctx.store.get_run(link.local_run).await?;
                if work.project != spec.project || work.kind != RunKind::Work || work.cwd.is_none()
                {
                    return Err(err("the run to reuse has no worktree of this project"));
                }
                if spec.kind == RunKind::Review {
                    let sha = spec.review_sha.as_deref();
                    self.check_reviewed(&work, mine.as_ref(), sha).await?;
                }
                Some(work)
            }
            None => None,
        };
        // the reviewed commit is checked before any run exists
        if spec.kind == RunKind::Review
            && reused.is_none()
            && let (Some(w), Some(sha)) = (&spec.worktree, &spec.review_sha)
        {
            check_head(root, w, sha).await?;
        }
        let guard = guard(spec, &cfg);
        let sf = SpawnFile {
            title: title(&spec.title),
            goal: spec.goal.clone(),
            project_root: root.display().to_string(),
            worktree: if reused.is_some() {
                None
            } else {
                spec.worktree.clone()
            },
            session_unresolved: false,
        };
        // without a worktree the run starts in the clone, as a local spawn does
        let cwd = match &reused {
            Some(r) => r.cwd.clone(),
            None if spec.worktree.is_none() => Some(root.display().to_string()),
            None => None,
        };
        let model = spec.model.clone().or_else(|| cfg.defaults.model.clone());
        let exec_host = guard.host.clone();

        // text the last local run still had unread goes along to the new attempt
        let mut unread = String::new();
        if let Some(r) = mine.as_ref().filter(|r| r.state == RunState::Closed) {
            match std::fs::read_to_string(Path::new(&r.run_dir).join("inbox.md")) {
                Ok(text) => unread = text,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!(ticket = %r.ticket, error = %e, "unread messages not carried over");
                }
            }
        }
        match mine.filter(|r| r.state != RunState::Closed) {
            Some(run) => {
                if run.project != spec.project || run.ticket != spec.ticket || run.kind != spec.kind
                {
                    return Err(err("the hub run changed its project, ticket or kind"));
                }
                if let Some(s) = run.rex_session.as_deref()
                    && !s.starts_with("session:")
                {
                    let all = ctx.term.sessions().await;
                    let all = all.map_err(|e| Error::Terminal(e.to_string()))?;
                    // a label an earlier version stored is never created again
                    if !all.iter().any(|x| x.id == s) {
                        let id = own_session(ctx, &host_label(ctx, &spec.project)?).await?;
                        ctx.store.set_run_rex_session(run.id, &id).await?;
                    }
                }
                spawn::write_run_dir(ctx, Path::new(&run.run_dir), &spec.brief, &guard, &sf)?;
                if let Some(cwd) = &cwd {
                    ctx.store.set_run_cwd(run.id, cwd).await?;
                }
                self.apply(spec, run.id, &guard, model).await
            }
            None => {
                let prev = ctx
                    .store
                    .find_run(&spec.project, &spec.ticket, spec.kind)
                    .await?;
                if prev.as_ref().is_some_and(|r| r.state != RunState::Closed) {
                    return Err(err(format!(
                        "{} already has an open run on this host",
                        spec.ticket
                    )));
                }
                let attempt = prev.map_or(1, |r| r.attempt + 1);
                let new = NewRun {
                    requires: Vec::new(),
                    project: spec.project.clone(),
                    ticket: spec.ticket.clone(),
                    kind: spec.kind,
                    parent_run: reused.as_ref().map(|r| r.id),
                    exec: guard.exec,
                    exec_host,
                    runtime: spec.runtime.clone(),
                    persona: spec.persona.clone(),
                    model,
                    effort: spec.effort.clone(),
                    cwd: cwd.map(PathBuf::from),
                    rex_session: Some(own_session(ctx, &host_label(ctx, &spec.project)?).await?),
                    run_dir: ctx
                        .paths
                        .run_dir(&spec.project, &spec.ticket, spec.kind, attempt),
                    priority: 0,
                    review_sha: spec.review_sha.clone(),
                    rounds: spec.rounds,
                    oc_session: None,
                };
                let link = LinkLaunch {
                    launch_id: spec.at.launch_id.clone(),
                    local_run: 0,
                    hub_run: spec.at.run,
                    hub_n: spec.at.launch_n,
                    spawned: None,
                    stopped_at: None,
                };
                let run = spawn::enqueue_run(ctx, new, None, Some(&link), &spec.brief, &guard, &sf)
                    .await?;
                append_inbox(Path::new(&run.run_dir), &unread)?;
                if spec.account.is_some() {
                    ctx.store
                        .set_run_account(run.id, spec.account.as_deref())
                        .await?;
                }
                Ok(run)
            }
        }
    }

    /// [`crate::review::check_reuse`] for the hub: a refusal for a rebase also says when the
    /// reviewer it has here, `mine`, is still alive. A silent Rex counts as alive.
    async fn check_reviewed(
        &self,
        work: &RunRow,
        mine: Option<&RunRow>,
        sha: Option<&str>,
    ) -> Result<()> {
        let Err(e) = crate::review::check_reuse(&*self.ctx.store, work, sha).await else {
            return Ok(());
        };
        if let Some(run) = mine
            && crate::review::rebase_refusal(&e.to_string()).is_some()
            && self.may_live(run).await?
        {
            return Err(err(format!("{e}{}", crate::review::STILL_RUNS)));
        }
        Err(e)
    }

    /// Whether the run's worker may still run. Unlike [`spawn::live_launch`], a Rex that
    /// cannot answer is not a dead worker.
    async fn may_live(&self, run: &RunRow) -> Result<bool> {
        let cfg = (self.ctx.cfg_for)(&run.project);
        let Some(session) = run.rex_session.clone().or(cfg.rex_session) else {
            return Ok(false);
        };
        let launches = self.ctx.store.list_launches(run.id).await?;
        let Some(prev) = crate::link::apply::current_launch(&launches) else {
            return Ok(false);
        };
        let open = prev.on_hub() && prev.ended_at.is_none() && prev.window_id.is_some();
        let Some(block) = prev.block_id.as_deref().filter(|_| open) else {
            return Ok(false);
        };
        let alive = crate::ops::alive(&self.ctx, &session, block).await;
        Ok(!matches!(alive, Ok(false)))
    }

    /// Open the tab of the local run with the hub's launch id.
    async fn launch(&self, spec: &SpawnSpec, id: RunId) -> Result<RunRow> {
        let lock = self.ctx.run_locks.lock_for(id);
        let _g = lock.lock().await;
        self.launch_held(spec, id).await
    }

    /// `launch` with the run's lock held by the caller.
    async fn launch_held(&self, spec: &SpawnSpec, id: RunId) -> Result<RunRow> {
        let ctx = &self.ctx;
        let run = ctx.store.get_run(id).await?;
        let cause = match run.state {
            RunState::Queued | RunState::Spawning => Cause::Scheduler,
            RunState::Failed => Cause::Relaunch,
            RunState::Running | RunState::Blocked => Cause::RelaunchReplace,
            RunState::Review => {
                ops::resume_from_review(ctx, &run).await?;
                Cause::RelaunchReplace
            }
            RunState::Closing | RunState::Closed => {
                return Err(err(format!("{} is {}", run.ticket, run.state.as_str())));
            }
        };
        let overrides = SpawnOverrides {
            launch_id: Some(spec.at.launch_id.clone()),
            account: spec.account.clone(),
            ..Default::default()
        };
        // the trust watcher runs on its own once the tab is open
        spawn::launch_locked(ctx, id, cause, false, &overrides).await?;
        let run = ctx.store.get_run(id).await?;
        if run.state != RunState::Running {
            let status =
                std::fs::read_to_string(Path::new(&run.run_dir).join("status")).unwrap_or_default();
            let why = run
                .waiting_reason
                .clone()
                .unwrap_or_else(|| status.trim().replace('\n', ": "));
            return Err(err(format!("{} did not start: {why}", run.ticket)));
        }
        Ok(run)
    }
}

/// One create-and-resolve at a time on this host: two would leave two sessions with one label.
static OWN_SESSION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// This host's session for a hub's run, `label`, as this Rex's id. A missing one is created; a
/// label that still names no single session is refused, and an unreachable Rex is retried later.
async fn own_session(ctx: &SpawnCtx, label: &str) -> Result<String> {
    let _one = OWN_SESSION.lock().await;
    if let Err(e) = ctx.term.ensure_session(label).await {
        // the resolution below says whether the launch can go on
        tracing::warn!(error = %e, session = %label, "creating the Rex session failed");
    }
    crate::rex::resolve_session(&*ctx.term, label)
        .await
        .map_err(|e| match e {
            Error::Other(m) => err(format!("refused: {m}")),
            e => e,
        })
}

/// The label of the session a hub's runs open in: from this host's global config only, never
/// from a file that came with the clone. A config.toml that no longer loads keeps the label last
/// read from it, else the one the daemon started with.
fn host_label(ctx: &SpawnCtx, project: &str) -> Result<String> {
    static TOLD: LazyLock<std::sync::Mutex<HashSet<String>>> = LazyLock::new(Default::default);
    static LAST: LazyLock<std::sync::Mutex<HashMap<PathBuf, String>>> =
        LazyLock::new(Default::default);
    let file = ctx.paths.config_dir.join("config.toml");
    let own = match config::load(&ctx.paths, None, &toml::Table::new()) {
        Ok((global, _)) => {
            let own = global.rex_session.unwrap_or_else(|| "fleet".into());
            LAST.lock().expect("last lock").insert(file, own.clone());
            own
        }
        Err(e) => {
            let last = LAST.lock().expect("last lock").get(&file).cloned();
            let own = last
                .or_else(|| (ctx.cfg_for)("").rex_session)
                .unwrap_or_else(|| "fleet".into());
            let text = format!("{}: {e}", file.display());
            if TOLD.lock().expect("told lock").insert(text.clone()) {
                tracing::warn!(error = %text, "config invalid, keeping the last rex_session");
            }
            own
        }
    };
    if let Some(theirs) = (ctx.cfg_for)(project).rex_session
        && theirs != own
        && TOLD.lock().expect("told lock").insert(project.to_owned())
    {
        // the host's per-project file, else the one that came with the clone
        let named = ctx
            .paths
            .config_dir
            .join(format!("projects/{project}.toml"));
        let sets_it = std::fs::read_to_string(&named)
            .ok()
            .and_then(|t| t.parse::<toml::Table>().ok())
            .is_some_and(|t| t.contains_key("rex_session"));
        let ignored_file = if sets_it {
            named.display().to_string()
        } else {
            "the project's .fleet.toml".into()
        };
        tracing::warn!(project, ignored = %theirs, file = %ignored_file, "a worker host takes rex_session from its own config.toml");
    }
    Ok(own)
}

/// The session a launch of a hub's run opens its tab in: `stored` while Rex lists it, else the
/// host's own one, stored on the run. When Rex cannot list, opening the tab reports it.
pub(crate) async fn host_session(ctx: &SpawnCtx, run: &RunRow, stored: String) -> Result<String> {
    match ctx.term.sessions().await {
        Ok(all) if !all.iter().any(|s| s.id == stored) => {}
        _ => return Ok(stored),
    }
    let id = own_session(ctx, &host_label(ctx, &run.project)?).await?;
    ctx.store.set_run_rex_session(run.id, &id).await?;
    Ok(id)
}

/// Where a worker host keeps the clones of the hub's projects.
pub(crate) fn hub_root(hub: &HubCfg, home: &Path) -> PathBuf {
    let root = hub.root.as_deref().unwrap_or("~/work");
    match root.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None => PathBuf::from(root),
    }
}

fn run_ref(run: &RunRow) -> RunRef {
    RunRef {
        project: run.project.clone(),
        ticket: run.ticket.clone(),
        kind: run.kind,
    }
}

fn stored(l: &LinkLaunch) -> Option<Spawned> {
    serde_json::from_str(l.spawned.as_deref()?).ok()
}

/// The hub's guard rules; this host's config may only add `block` entries.
fn guard(spec: &SpawnSpec, cfg: &config::Config) -> GuardSpec {
    let mut g = spec.guard.clone();
    if let Some(own) = cfg.guards.exec.get(&g.exec) {
        for b in &own.block {
            if !g.block.contains(b) {
                g.block.push(b.clone());
            }
        }
    }
    g
}

fn title(t: &str) -> String {
    t.chars()
        .filter(|c| !c.is_control())
        .take(MAX_TITLE)
        .collect()
}

/// `[A-Za-z0-9]` first, then those or one of `extra`.
fn word(s: &str, extra: &str, max: usize) -> bool {
    s.len() <= max
        && s.starts_with(|c: char| c.is_ascii_alphanumeric())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || extra.contains(c))
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// A branch or base name, checked as `worktree::ensure` will use it: without `origin/`.
async fn is_branch(b: &str) -> bool {
    let b = b.trim_start_matches("origin/");
    if b.split('/').any(|part| part.starts_with('-')) || b == "HEAD" {
        return false;
    }
    let mut cmd = Command::new("git");
    cmd.args(["check-ref-format", &format!("refs/heads/{b}")]);
    run(cmd, "git check-ref-format").await.is_ok()
}

async fn validate(s: &SpawnSpec) -> Result<()> {
    let bad = |what: &str| Err(err(format!("refused: bad {what}")));
    // the launch this host starts next takes the number after it
    if s.at.launch_n == u32::MAX {
        return bad("launch number");
    }
    if !is_uuid(&s.at.launch_id) {
        return bad("launch id");
    }
    if !word(&s.project, "._-", 100) {
        return bad("project name");
    }
    project::validate_ticket(&s.ticket)?;
    if s.repo.len() > 200 || !is_repo(&s.repo) {
        return bad("repository");
    }
    if let Some(w) = &s.worktree {
        if !is_branch(&w.branch).await {
            return bad("branch");
        }
        if let Some(b) = &w.base
            && !is_branch(b).await
        {
            return bad("base branch");
        }
    }
    if !s.guard.secrets_closed {
        return bad("guard: secrets must be closed");
    }
    if let Some(h) = &s.guard.host
        && !(word(h, "-", 63) && !h.chars().any(|c| c.is_ascii_uppercase()))
    {
        return bad("exec host");
    }
    if let Some(sha) = &s.review_sha
        && !(matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return bad("review sha");
    }
    for (what, v) in [
        ("runtime", &s.runtime),
        ("persona", &s.persona),
        ("effort", &s.effort),
        ("account", &s.account),
    ] {
        if v.as_deref().is_some_and(|v| !word(v, "._-", 64)) {
            return bad(what);
        }
    }
    if s.model
        .as_deref()
        .is_some_and(|m| !word(m, "._-:/@[]", 128))
    {
        return bad("model");
    }
    if s.reuse_run.is_some() && s.kind != RunKind::Review {
        return bad("reuse of a run outside a review");
    }
    if s.kind == RunKind::Review
        && s.reuse_run.is_none()
        && (s.worktree.is_none() || s.review_sha.is_none())
    {
        return bad("review: it needs a worktree and a commit");
    }
    Ok(())
}

/// Whether the clone URL names `repo` (`owner/name`) on `host`.
fn same_repo(url: &str, repo: &str, host: &str) -> bool {
    let url = url.trim_end_matches('/');
    let url = url.strip_suffix(".git").unwrap_or(url);
    let (authority, path) = match url.split_once("://") {
        Some((_, rest)) => match rest.split_once('/') {
            Some(parts) => parts,
            None => return false,
        },
        // `[user@]host:owner/name`; a slash before the colon makes it a local path
        None => match url.split_once(':') {
            Some((a, p)) if !a.contains('/') => (a, p),
            _ => return false,
        },
    };
    let at = authority.rsplit('@').next().unwrap_or(authority);
    let at = at.split(':').next().unwrap_or(at);
    at.eq_ignore_ascii_case(host) && path.eq_ignore_ascii_case(repo)
}

async fn run(mut cmd: Command, what: &'static str) -> Result<String> {
    let out = tokio::task::spawn_blocking(move || cmd.output())
        .await
        .map_err(|e| err(e.to_string()))?
        .map_err(|e| err(format!("{what}: {e}")))?;
    if !out.status.success() {
        return Err(err(format!(
            "{what} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

async fn git(dir: &Path, args: &[&str]) -> Result<String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(dir).args(args);
    run(cmd, "git").await
}

/// The review worktree must sit on the reviewed commit. When it does not, what this call
/// created goes again, so that a retry after the push checks out the branch anew.
async fn check_head(root: &Path, w: &WorktreeReq, sha: &str) -> Result<()> {
    let local = format!("refs/heads/{}", w.branch);
    let had_dir = worktree::sibling(root, &w.branch).exists();
    let had_branch = git(root, &["show-ref", "--verify", "--quiet", &local])
        .await
        .is_ok();
    let (clone, branch, base) = (root.to_owned(), w.branch.clone(), w.base.clone());
    let dir =
        tokio::task::spawn_blocking(move || worktree::ensure(&clone, &branch, base.as_deref()))
            .await
            .map_err(|e| err(e.to_string()))??;
    let head = git(&dir, &["rev-parse", "HEAD"]).await?;
    if head.eq_ignore_ascii_case(sha) {
        return Ok(());
    }
    if !had_dir {
        let dir = dir.to_string_lossy();
        let args = ["worktree", "remove", "--force", "--end-of-options", &dir];
        if let Err(e) = git(root, &args).await {
            tracing::warn!(error = %e, "removing the review worktree failed");
        }
    }
    if !had_branch {
        let args = ["branch", "-q", "-D", "--end-of-options", &w.branch];
        if let Err(e) = git(root, &args).await {
            tracing::warn!(error = %e, "removing the review branch failed");
        }
    }
    Err(err(format!("HEAD of {} is {head}, not {sha}", w.branch)))
}

/// Whether `text` starts with the header of an inbox message, `## <time> manager`. Other
/// `## ` lines are headings inside a message.
fn is_header(text: &str) -> bool {
    text.lines()
        .next()
        .and_then(|l| l.strip_prefix("## "))
        .is_some_and(|l| l.starts_with(|c: char| c.is_ascii_digit()) && l.ends_with(" manager"))
}

/// The inbox entries of `text`: one per message header, else the whole text.
fn entries(text: &str) -> impl Iterator<Item = &str> {
    let mut starts = vec![0];
    starts.extend(
        text.match_indices('\n')
            .map(|(i, _)| i + 1)
            .filter(|&i| is_header(&text[i..])),
    );
    starts.push(text.len());
    let parts: Vec<&str> = starts
        .windows(2)
        .map(|w| text[w[0]..w[1]].trim_matches('\n'))
        .filter(|e| !e.is_empty())
        .collect();
    parts.into_iter()
}

/// Whether `entry` is in `all` as a whole entry, not only as part of a longer one.
fn holds(all: &str, entry: &str) -> bool {
    all.match_indices(entry).any(|(i, _)| {
        let (before, after) = (&all[..i], &all[i + entry.len()..]);
        let starts = before.is_empty()
            || before.ends_with("\n\n")
            || (is_header(entry) && before.ends_with('\n'));
        let ends = after.trim_start_matches('\n').is_empty()
            || after.strip_prefix('\n').is_some_and(is_header)
            || after.strip_prefix("\n\n").is_some_and(is_header);
        starts && ends
    })
}

/// Add the entries of `text` the inbox does not hold yet.
fn append_inbox(run_dir: &Path, text: &str) -> Result<()> {
    let path = run_dir.join("inbox.md");
    let mut all = std::fs::read_to_string(&path).unwrap_or_default();
    let mut changed = false;
    for entry in entries(text) {
        if holds(&all, entry) {
            continue;
        }
        if !all.is_empty() && !all.ends_with('\n') {
            all.push('\n');
        }
        // a blank line before every entry, as `say` writes them
        if !all.is_empty() || is_header(entry) {
            all.push('\n');
        }
        all.push_str(entry);
        all.push('\n');
        changed = true;
    }
    if !changed {
        return Ok(());
    }
    std::fs::write(&path, all).map_err(|e| Error::Io { path, source: e })
}

fn check_runtime(spec: &SpawnSpec, cfg: &config::Config) -> Result<()> {
    match &spec.runtime {
        Some(r) if !cfg.runtimes.contains_key(r) => Err(err(format!("unknown runtime {r:?}"))),
        _ => Ok(()),
    }
}

pub(crate) fn spawn_file(run: &RunRow) -> Result<SpawnFile> {
    let path = Path::new(&run.run_dir).join("spawn.json");
    let text = std::fs::read_to_string(&path).map_err(|e| Error::Io { path, source: e })?;
    serde_json::from_str(&text).map_err(|e| err(format!("spawn.json: {e}")))
}

/// What was opened for `launch`; `branch` is read from the checkout when not given.
async fn opened(
    ctx: &SpawnCtx,
    run: &RunRow,
    launch: LaunchRow,
    branch: Option<String>,
    title: &str,
) -> Result<Spawned> {
    let cfg = (ctx.cfg_for)(&run.project);
    let cwd = run.cwd.clone().unwrap_or_else(|| ".".into());
    let branch = match branch {
        Some(b) => Some(b),
        None => git(Path::new(&cwd), &["rev-parse", "--abbrev-ref", "HEAD"])
            .await
            .ok(),
    };
    Ok(Spawned {
        cwd,
        branch,
        session: run
            .rex_session
            .clone()
            .or(cfg.rex_session)
            .unwrap_or_default(),
        window_id: launch
            .window_id
            .ok_or_else(|| err("the launch opened no tab"))?,
        block_id: launch.block_id,
        label: spawn::label(&run.ticket, "running", title),
        account: launch.account,
        model: launch.model,
    })
}

pub(crate) async fn is_linked(ctx: &SpawnCtx, run: RunId) -> Result<bool> {
    Ok(!links_of(&*ctx.store, run).await?.is_empty())
}

/// The refusal of a project `accept` does not name.
pub(crate) fn accepted(paths: &Paths, accept: &[String], project: &str) -> Result<()> {
    if !crate::placement::accepts(accept, project) {
        let name = config::load(paths, None, &toml::Table::new())
            .map_or_else(|_| "local".into(), |(c, _)| c.machine_name());
        let m = format!("refused: {name} does not accept {}", project.escape_debug());
        tracing::warn!("{m}");
        return Err(err(m));
    }
    Ok(())
}

/// The launch id of the next launch of `run` this host starts itself, its link row written:
/// `None` for a run no hub placed. A row that never got a launch keeps its id if it is this
/// host's own or no launch of the run ever opened a tab; any other launch replaces the last one
/// the hub knows and takes the number after it.
pub(crate) async fn next_launch(ctx: &SpawnCtx, run: RunId) -> Result<Option<String>> {
    let links = links_of(&*ctx.store, run).await?;
    let Some(last) = newest(&*ctx.store, &links).await? else {
        return Ok(None);
    };
    if last.stopped_at.is_some() {
        return Ok(None);
    }
    let launches = ctx.store.list_launches(run).await?;
    // an id the hub gave may be one it saw refused here, once another launch had opened
    let tab = launches
        .iter()
        .any(|l| l.window_id.is_some() || l.block_id.is_some());
    let free = !tab || !known(&*ctx.store, &last).await?;
    if last.spawned.is_none() && free && launches.iter().all(|l| l.id != last.launch_id) {
        return Ok(Some(last.launch_id.clone()));
    }
    let hub = last_known(&*ctx.store, &links).await?;
    let hub_n = hub.as_ref().unwrap_or(&last).hub_n;
    let hub_n = hub_n
        .checked_add(1)
        .ok_or_else(|| err("refused: the launch number is at its limit"))?;
    let launch_id = spawn::new_uuid()?;
    ctx.store.meta_set(&own_key(&launch_id), "1").await?;
    ctx.store
        .insert_link_launch(&LinkLaunch {
            launch_id: launch_id.clone(),
            hub_n,
            spawned: None,
            ..last.clone()
        })
        .await?;
    Ok(Some(launch_id))
}

fn signal(ctx: &SpawnCtx, link: &LinkLaunch, body: SignalBody) -> Result<OutboxEntry> {
    let now = ctx.clock.now().as_millisecond();
    worker::signal_row(spawn::new_uuid()?, link, &body, now)
}

/// Record the tab of the newest launch of `run` when nothing is stored for it yet, and queue
/// `Launched` when the hub knows an earlier launch it replaces. The caller holds the run's lock.
pub(crate) async fn announce(ctx: &SpawnCtx, run: RunId) -> Result<()> {
    let mut links = links_of(&*ctx.store, run).await?;
    let Some(mut link) = newest(&*ctx.store, &links).await? else {
        return Ok(());
    };
    links.retain(|l| l.launch_id != link.launch_id);
    if link.spawned.is_some() || link.stopped_at.is_some() {
        return Ok(());
    }
    let launches = ctx.store.list_launches(run).await?;
    let Some(launch) = launches.into_iter().find(|l| {
        l.id == link.launch_id
            && l.window_id.is_some()
            && l.verdict != Some(Verdict::Abandoned)
            && !unstarted(l)
    }) else {
        return Ok(());
    };
    let run = ctx.store.get_run(run).await?;
    let title = spawn_file(&run)?.title;
    let title = if title.is_empty() {
        &run.ticket
    } else {
        &title
    };
    let spawned = opened(ctx, &run, launch, None, title).await?;
    link.spawned = Some(serde_json::to_string(&spawned).map_err(|e| err(e.to_string()))?);
    match last_known(&*ctx.store, &links).await? {
        Some(old) => {
            let body = SignalBody::Launched {
                replaces: old.launch_id,
                spawned,
            };
            let out = signal(ctx, &link, body)?;
            ctx.store.record_link_launch(&link, &out).await
        }
        None => ctx.store.insert_link_launch(&link).await,
    }
}

/// The relaunch cap of a linked run: the hub is told once, nobody on this host. `false` for a
/// run no hub placed.
pub(crate) async fn cap_linked(
    ctx: &SpawnCtx,
    run: &RunRow,
    n: u32,
    window_secs: i64,
) -> Result<bool> {
    let links = links_of(&*ctx.store, run.id).await?;
    let Some(link) = last_known(&*ctx.store, &links).await? else {
        return Ok(false);
    };
    let reason = crate::reviewq::Reason::RelaunchCap.as_str();
    let text = format!("{n} relaunches in {} min", window_secs / 60);
    // recorded here as any owner notice; the hub is who tells the owner
    raise_needs_owner(&ctx.hub, &Quiet, run, reason, &text).await?;
    let body = SignalBody::NeedsOwner {
        reason: reason.into(),
        text,
    };
    let out = signal(ctx, &link, body)?;
    ctx.store.cap_link_run(run.id, &out).await?;
    Ok(true)
}

/// A worker host has no queue pass: every queued linked run is launched here, and a tab whose
/// launch was not recorded (a crash) is recorded. It waits for no lock and for no opencode: what
/// is busy is looked at next time, and a launch goes on in its own task.
pub(crate) async fn relaunch_linked(ctx: &SpawnCtx) -> Result<()> {
    let mut runs = std::collections::BTreeMap::<RunId, Vec<LinkLaunch>>::new();
    for l in ctx.store.link_launches().await? {
        runs.entry(l.local_run).or_default().push(l);
    }
    for (id, links) in runs {
        // shutting down: the next daemon takes what is left
        if ctx.run_locks.launches.is_closed() {
            break;
        }
        let Some(link) = newest(&*ctx.store, &links).await? else {
            continue;
        };
        if link.stopped_at.is_some() {
            continue;
        }
        let queued = match ctx.store.get_run(id).await {
            Ok(run) => run.state == RunState::Queued,
            Err(e) => {
                tracing::warn!(error = %e, run = id, "reading a linked run failed");
                continue;
            }
        };
        if !queued && link.spawned.is_some() {
            continue;
        }
        let Ok(hub) = HUB_RUNS.lock_for(link.hub_run).try_lock_owned() else {
            tracing::debug!(run = id, "busy: the linked run waits");
            continue;
        };
        if let Err(e) = relaunch_one(ctx, id, hub).await {
            tracing::warn!(error = %e, run = id, "relaunching a linked run failed");
        }
    }
    Ok(())
}

/// The run's retry is not due yet.
async fn backing_off(ctx: &SpawnCtx, id: RunId) -> Result<bool> {
    let now = ctx.clock.now().as_second();
    for key in [
        ops::relaunch_retry_key(id),
        crate::spawn::login_retry_key(id),
    ] {
        let retry = ctx.store.meta_get(&key).await?;
        let next_at = retry.as_deref().and_then(ops::parse_relaunch_retry);
        if next_at.is_some_and(|(_, at)| at > now) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `hub` is the hub run's lock, taken by the caller: a launch keeps it, with the run's own.
async fn relaunch_one(
    ctx: &SpawnCtx,
    id: RunId,
    hub: tokio::sync::OwnedMutexGuard<()>,
) -> Result<()> {
    let run = ctx.store.get_run(id).await?;
    let lock = ctx.run_locks.lock_for(id);
    if run.state != RunState::Queued {
        let Ok(_g) = lock.try_lock() else {
            tracing::debug!(run = id, "busy: the linked run waits");
            return Ok(());
        };
        return announce(ctx, id).await;
    }
    if backing_off(ctx, id).await? {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
    if !crate::placement::accepts(&cfg.hub.accept, &run.project) {
        return refuse(ctx, &run).await;
    }
    // no reviewer in a stopped rebase: no launch is tried, so none is counted
    if run.kind == RunKind::Review
        && let Some(parent) = run.parent_run
    {
        let work = ctx.store.get_run(parent).await?;
        let sha = run.review_sha.as_deref();
        if let Err(e) = crate::review::check_reuse(&*ctx.store, &work, sha).await {
            let told = match crate::review::rebase_refusal(&e.to_string()) {
                Some(crate::review::RebaseRefusal::Stopped) => "link_rebase",
                Some(crate::review::RebaseRefusal::Moved(_)) => "link_moved",
                None => return Err(e),
            };
            return wait_here(ctx, &run, told, format!("waiting: {e}")).await;
        }
    }
    // asked first, so that a held run is not claimed and put back on every pass
    if let Err(e) = ctx.term.list_blocks(None).await {
        return ctx.store.set_waiting_reason(id, Some(e.to_string())).await;
    }
    let runtime = run.runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
    let sticky = spawn::sticky_account(&cfg, runtime, run.account.as_deref());
    if let Pick::Hold(reason) =
        spawn::pick_account(ctx, &cfg, &run.project, runtime, sticky).await?
    {
        return ctx.store.set_waiting_reason(id, Some(reason)).await;
    }
    let Ok(guard) = lock.clone().try_lock_owned() else {
        tracing::debug!(run = id, "busy: the linked run waits");
        return Ok(());
    };
    // what was read before the lock may be over
    if ctx.store.get_run(id).await?.state != RunState::Queued || backing_off(ctx, id).await? {
        return Ok(());
    }
    let work = move |ctx: SpawnCtx, opened| async move {
        // deferring: a transient failure holds the run for the next pass
        let mode = Mode {
            asked: None,
            defer: true,
            opened: Some(opened),
            claimed: None,
            force: false,
        };
        let o = SpawnOverrides::default();
        // the detached trust watcher needs nothing here
        spawn::launch_held(&ctx, id, Cause::Scheduler, mode, &o)
            .await
            .map(drop)
    };
    // nothing starts once shutdown began, and the task logs its own failure
    let _ = spawn::detach(
        ctx,
        id,
        (guard, hub),
        "relaunching a linked run failed",
        work,
    )
    .await;
    Ok(())
}

/// The host no longer accepts the run's project.
async fn refuse(ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
    let text = format!("this host does not accept {}", run.project);
    wait_here(ctx, run, "link_refused", text).await
}

/// A linked run that is not launched waits with `text`, and the hub is told once per launch.
async fn wait_here(ctx: &SpawnCtx, run: &RunRow, told: &str, text: String) -> Result<()> {
    ctx.store
        .set_waiting_reason(run.id, Some(text.clone()))
        .await?;
    let links = links_of(&*ctx.store, run.id).await?;
    let Some(link) = last_known(&*ctx.store, &links).await? else {
        return Ok(());
    };
    let key = format!("{told}:{}", link.launch_id);
    if ctx.store.meta_get(&key).await?.is_some() {
        return Ok(());
    }
    let body = SignalBody::NeedsOwner {
        reason: worker::WAITS_REASON.into(),
        text,
    };
    worker::push_signal(&*ctx.store, &link, body).await?;
    ctx.store.meta_set(&key, "1").await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_compares_whole_entries() {
        let dir = tempfile::TempDir::new().unwrap();
        let read = || std::fs::read_to_string(dir.path().join("inbox.md")).unwrap();
        let older = "\n## 2026-12-23 10:00:00 manager\nplease do not wait\n";
        let newer = "\n## 2026-12-23 10:05:00 manager\nwait\n";
        append_inbox(dir.path(), older).unwrap();
        append_inbox(dir.path(), newer).unwrap();
        assert!(read().contains("10:05:00 manager\nwait"), "{}", read());
        // a resend, also of both at once, adds nothing
        let all = read();
        for again in [
            older.to_owned(),
            newer.to_owned(),
            format!("{older}{newer}"),
        ] {
            append_inbox(dir.path(), &again).unwrap();
            assert_eq!(read(), all);
        }
        // text without a header is compared whole too
        append_inbox(dir.path(), "not").unwrap();
        assert!(read().ends_with("\n\nnot\n"), "{}", read());
        let all = read();
        append_inbox(dir.path(), "not").unwrap();
        assert_eq!(read(), all);
    }

    #[test]
    fn inbox_keeps_sections_inside_a_message() {
        let dir = tempfile::TempDir::new().unwrap();
        let read = || std::fs::read_to_string(dir.path().join("inbox.md")).unwrap();
        append_inbox(
            dir.path(),
            "\n## 2026-12-23 10:00:00 manager\nother\n\n## Scope\nall\n",
        )
        .unwrap();
        let newer = "\n## 2026-12-23 10:05:00 manager\nplan\n\n## Scope\nall\n";
        append_inbox(dir.path(), newer).unwrap();
        assert!(read().ends_with(newer), "{}", read());
    }

    #[test]
    fn same_repo_needs_the_host() {
        for url in [
            "https://github.com/acme/work-app.git",
            "https://user@GitHub.com/acme/Work-App/",
            "ssh://git@github.com:22/acme/work-app",
            "git@github.com:acme/work-app.git",
        ] {
            assert!(same_repo(url, "acme/work-app", "github.com"), "{url}");
        }
        for url in [
            "https://example.com/acme/work-app.git",
            "git@example.com:acme/work-app.git",
            "https://github.com.example.com/acme/work-app",
            "https://example.com/github.com/acme/work-app",
            "https://github.com/x/acme/work-app",
            "/srv/remotes/acme/work-app.git",
            "file:///srv/acme/work-app.git",
        ] {
            assert!(!same_repo(url, "acme/work-app", "github.com"), "{url}");
        }
    }
}
