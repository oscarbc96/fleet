//! Runs hub calls on a worker host: spawn, stop, say, peek and focus on local runs.
//!
//! Everything in a call is remote data: names and ids are validated before they reach a path or
//! an argv, and git and gh get each value as its own argument, never through a shell.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use crate::config::{self, HubCfg};
use crate::guard::GuardSpec;
use crate::link::wire::{HeldLaunch, HostCall, HostReply, LaunchRef, SpawnSpec, Spawned};
use crate::ops;
use crate::paths::RunKind;
use crate::project::{self, Project};
use crate::protocol::{RunRef, SpawnOverrides, WorktreeReq};
use crate::spawn::{self, RunLocks, SpawnCtx, SpawnFile};
use crate::state::{Cause, RunState};
use crate::store::{LinkLaunch, NewRun, RunId, RunParams, RunRow, Tokens, Verdict};
use crate::{Error, Result};

const STALE: &str = "stale launch";
const MAX_TITLE: usize = 200;

fn err(m: impl Into<String>) -> Error {
    Error::Other(m.into())
}

pub struct Executor {
    ctx: Arc<SpawnCtx>,
    hub: HubCfg,
    gh: PathBuf,
    /// Keyed by the hub's run id.
    spawn_locks: RunLocks,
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
            spawn_locks: RunLocks::default(),
            clone_lock: Default::default(),
        }
    }

    /// Use `gh` as the GitHub CLI.
    pub fn with_gh(mut self, gh: PathBuf) -> Self {
        self.gh = gh;
        self
    }

    pub async fn handle(&self, call: HostCall) -> Result<HostReply> {
        match call {
            HostCall::Spawn(spec) => Ok(HostReply::Spawned(self.spawn(*spec).await?)),
            HostCall::Stop { at, close, note } => Ok(HostReply::Stopped {
                tokens: self.stop(&at, close, note.as_deref()).await?,
            }),
            HostCall::Say { at, text } => {
                let lock = self.spawn_locks.lock_for(at.run);
                let _g = lock.lock().await;
                let (_, run) = self.current(&at).await?;
                self.latest_attempt(&run).await?;
                Ok(HostReply::Said(
                    ops::say(&self.ctx, &run_ref(&run), &text).await?,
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
            HostCall::Relaunch { .. } | HostCall::Doctor => {
                Err(err("this host does not support that call yet"))
            }
        }
    }

    /// The hub launches this host still holds: not stopped, and the latest of their local run.
    pub async fn held(&self) -> Result<Vec<HeldLaunch>> {
        let mut held = Vec::new();
        for l in self.ctx.store.link_launches().await? {
            if l.stopped_at.is_some() {
                continue;
            }
            let latest = self.ctx.store.latest_launch(l.local_run).await?;
            if latest.is_none_or(|x| x.id != l.launch_id) {
                continue;
            }
            let run = self.ctx.store.get_run(l.local_run).await?;
            let alive = spawn::live_launch(&self.ctx, &run).await?.is_some();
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

    /// The link row and local run of `at`, when it is the newest launch of its hub run and of
    /// its local run.
    async fn current(&self, at: &LaunchRef) -> Result<(LinkLaunch, RunRow)> {
        let link = self.ctx.store.link_launch(&at.launch_id).await?;
        let Some(link) = link.filter(|l| l.hub_run == at.run && l.hub_n == at.launch_n) else {
            return Err(err(STALE));
        };
        if self.newer_known(at).await? {
            return Err(err(STALE));
        }
        let latest = self.ctx.store.latest_launch(link.local_run).await?;
        if latest.is_none_or(|l| l.id != link.launch_id) {
            return Err(err(STALE));
        }
        let run = self.ctx.store.get_run(link.local_run).await?;
        Ok((link, run))
    }

    async fn newer_known(&self, at: &LaunchRef) -> Result<bool> {
        Ok(self
            .ctx
            .store
            .link_launches()
            .await?
            .iter()
            .any(|l| l.hub_run == at.run && l.hub_n > at.launch_n))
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
        let lock = self.spawn_locks.lock_for(at.run);
        let _g = lock.lock().await;
        let (mut link, run) = self.current(at).await?;
        // superseded by a later attempt on this ticket: nothing left to stop
        if ops::find(&self.ctx, &run_ref(&run)).await?.id == run.id {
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
                (Some(v), _) => ops::close(&self.ctx, &r, v, note).await?,
                (None, RunState::Queued | RunState::Failed) => {
                    ops::close(&self.ctx, &r, Verdict::Stopped, note).await?
                }
                (None, RunState::Closed) => {}
                (None, _) => ops::stop(&self.ctx, &r).await?,
            }
        }
        if link.stopped_at.is_none() {
            link.stopped_at = Some(self.ctx.clock.now().as_second());
            self.ctx.store.insert_link_launch(&link).await?;
        }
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
        if !crate::placement::accepts(&self.hub.accept, &spec.project) {
            let name = config::load(&self.ctx.paths, None, &toml::Table::new())
                .map_or_else(|_| "local".into(), |(c, _)| c.machine_name());
            let m = format!(
                "refused: {name} does not accept {}",
                spec.project.escape_debug()
            );
            tracing::warn!("{m}");
            return Err(err(m));
        }
        validate(&spec).await?;
        let lock = self.spawn_locks.lock_for(spec.at.run);
        let _g = lock.lock().await;
        let at = &spec.at;
        let known = self.ctx.store.link_launch(&at.launch_id).await?;
        if let Some(link) = &known {
            if link.hub_run != at.run || link.hub_n != at.launch_n {
                return Err(err("launch id is already used by another launch"));
            }
            if let Some(s) = stored(link) {
                return Ok(s);
            }
            let launches = self.ctx.store.list_launches(link.local_run).await?;
            if launches.iter().any(|l| l.id == link.launch_id) {
                // a tab was opened (or tried) for this id: never open a second one
                let run = self.ctx.store.get_run(link.local_run).await?;
                if spawn::live_launch(&self.ctx, &run)
                    .await?
                    .is_none_or(|l| l.id != link.launch_id)
                {
                    return Err(err("this launch has no live tab on this host"));
                }
                return self.record(link.clone(), &spec, &run).await;
            }
        }
        if self.newer_known(at).await? {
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
        let run = self.local_run(&spec, &root).await?;
        if !spec.inbox.is_empty() {
            append_inbox(Path::new(&run.run_dir), &spec.inbox)?;
        }
        let link = LinkLaunch {
            launch_id: at.launch_id.clone(),
            local_run: run.id,
            hub_run: at.run,
            hub_n: at.launch_n,
            spawned: None,
            stopped_at: None,
        };
        self.ctx.store.insert_link_launch(&link).await?;
        let run = self.launch(&spec, run.id).await?;
        self.record(link, &spec, &run).await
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
        let cfg = (self.ctx.cfg_for)(&run.project);
        let cwd = run.cwd.clone().unwrap_or_else(|| ".".into());
        let branch = match &spec.worktree {
            Some(w) => Some(w.branch.clone()),
            None => git(Path::new(&cwd), &["rev-parse", "--abbrev-ref", "HEAD"])
                .await
                .ok(),
        };
        let spawned = Spawned {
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
            label: spawn::label(&spec.ticket, "running", &title(&spec.title)),
            account: launch.account,
            model: launch.model,
        };
        link.spawned = Some(serde_json::to_string(&spawned).map_err(|e| err(e.to_string()))?);
        self.ctx.store.insert_link_launch(&link).await?;
        Ok(spawned)
    }

    /// The checkout of the spec's repository under the hub root, cloned when missing.
    async fn clone_repo(&self, spec: &SpawnSpec) -> Result<PathBuf> {
        let root = hub_root(&self.hub, &self.ctx.paths.home);
        let dir = root.join(&spec.project);
        let _g = self.clone_lock.lock().await;
        if dir.exists() {
            let origin = if dir.join(".git").exists() {
                git(&dir, &["config", "--get", "remote.origin.url"])
                    .await
                    .ok()
            } else {
                None
            };
            if !origin.is_some_and(|o| same_repo(&o, &spec.repo)) {
                return Err(err(format!(
                    "refused: {} exists and its origin is not {}",
                    dir.display(),
                    spec.repo
                )));
            }
        } else {
            std::fs::create_dir_all(&root).map_err(|e| Error::Io {
                path: root.clone(),
                source: e,
            })?;
            let mut cmd = Command::new(&self.gh);
            cmd.args(["repo", "clone", &spec.repo]).arg(&dir);
            run(cmd, "gh repo clone").await?;
        }
        dir.canonicalize().map_err(|e| Error::Io {
            path: dir,
            source: e,
        })
    }

    /// The local run of the hub run: the open one is reused with the new brief and settings,
    /// else a new attempt is queued.
    async fn local_run(&self, spec: &SpawnSpec, root: &Path) -> Result<RunRow> {
        let ctx = &self.ctx;
        let links = ctx.store.link_launches().await?;
        let cfg = (ctx.cfg_for)(&spec.project);
        if let Some(r) = &spec.runtime
            && !cfg.runtimes.contains_key(r)
        {
            return Err(err(format!("unknown runtime {r:?}")));
        }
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
        };
        let model = spec.model.clone().or_else(|| cfg.defaults.model.clone());
        let exec_host = guard.host.clone();

        let mine = match links.iter().rev().find(|l| l.hub_run == spec.at.run) {
            Some(l) => Some(ctx.store.get_run(l.local_run).await?),
            None => None,
        };
        let run = match mine.filter(|r| r.state != RunState::Closed) {
            Some(run) => {
                if run.project != spec.project || run.ticket != spec.ticket || run.kind != spec.kind
                {
                    return Err(err("the hub run changed its project, ticket or kind"));
                }
                spawn::write_run_dir(ctx, Path::new(&run.run_dir), &spec.brief, &guard, &sf)?;
                ctx.store
                    .update_run_params(
                        run.id,
                        RunParams {
                            exec: Some(guard.exec),
                            exec_host,
                            runtime: spec.runtime.clone(),
                            persona: spec.persona.clone(),
                            model,
                            effort: spec.effort.clone(),
                            rounds: spec.rounds,
                            ..Default::default()
                        },
                    )
                    .await?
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
                    cwd: reused
                        .as_ref()
                        .and_then(|r| r.cwd.as_ref())
                        .map(PathBuf::from),
                    rex_session: Some(cfg.rex_session.clone().unwrap_or_else(|| "fleet".into())),
                    run_dir: ctx
                        .paths
                        .run_dir(&spec.project, &spec.ticket, spec.kind, attempt),
                    priority: 0,
                    review_sha: spec.review_sha.clone(),
                    rounds: spec.rounds,
                    oc_session: None,
                };
                spawn::enqueue_run(ctx, new, &spec.brief, &guard, &sf).await?
            }
        };
        if spec.account.is_some() {
            ctx.store
                .set_run_account(run.id, spec.account.as_deref())
                .await?;
        }
        Ok(run)
    }

    /// Open the tab of the local run with the hub's launch id.
    async fn launch(&self, spec: &SpawnSpec, id: RunId) -> Result<RunRow> {
        let ctx = &self.ctx;
        let lock = ctx.run_locks.lock_for(id);
        let _g = lock.lock().await;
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

fn is_repo(s: &str) -> bool {
    let Some((owner, name)) = s.split_once('/') else {
        return false;
    };
    s.len() <= 200
        && !owner.is_empty()
        && !owner.starts_with('-')
        && owner.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        && !matches!(name, "" | "." | "..")
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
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
    if !is_uuid(&s.at.launch_id) {
        return bad("launch id");
    }
    if !word(&s.project, "._-", 100) {
        return bad("project name");
    }
    project::validate_ticket(&s.ticket)?;
    if !is_repo(&s.repo) {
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

/// Whether the clone URL names `repo` (`owner/name`).
fn same_repo(url: &str, repo: &str) -> bool {
    let url = url.trim_end_matches('/');
    let url = url.strip_suffix(".git").unwrap_or(url);
    let mut parts = url.rsplit(['/', ':']);
    let (Some(name), Some(owner)) = (parts.next(), parts.next()) else {
        return false;
    };
    repo.eq_ignore_ascii_case(&format!("{owner}/{name}"))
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

async fn check_head(root: &Path, w: &WorktreeReq, sha: &str) -> Result<()> {
    let (root, branch, base) = (root.to_owned(), w.branch.clone(), w.base.clone());
    let dir = tokio::task::spawn_blocking(move || {
        crate::worktree::ensure(&root, &branch, base.as_deref())
    })
    .await
    .map_err(|e| err(e.to_string()))??;
    let head = git(&dir, &["rev-parse", "HEAD"]).await?;
    if !head.eq_ignore_ascii_case(sha) {
        return Err(err(format!("HEAD of {} is {head}, not {sha}", w.branch)));
    }
    Ok(())
}

fn append_inbox(run_dir: &Path, text: &str) -> Result<()> {
    let path = run_dir.join("inbox.md");
    let mut all = std::fs::read_to_string(&path).unwrap_or_default();
    if all.contains(text) {
        return Ok(());
    }
    if !all.is_empty() && !all.ends_with('\n') {
        all.push('\n');
    }
    all.push_str(text);
    std::fs::write(&path, all).map_err(|e| Error::Io { path, source: e })
}
