//! Parking: while queued work waits for memory, the agent process of one idle worker in `review`
//! ends and its session is kept. The next launch of the run resumes that session, whatever asks
//! for it (`say`, a failed check, a PR finding, `relaunch`).
//!
//! A parked run stays in `review`. The mark is the meta key `parked:<run>`; it counts only while
//! the launch it names is the run's last real one, so a launch by any path makes it stale.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::accounts;
use crate::config::Config;
use crate::daemon::run_view;
use crate::events::EventKind;
use crate::ops;
use crate::paths::RunKind;
use crate::protocol::{HookStatusParams, RunView};
use crate::rex::{ProcState, ProgStatus, RexError};
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{LaunchRow, RunId, RunRow, Store};
use crate::supervise::{holder, signals};
use crate::switch::source;
use crate::{Error, Result};

/// The looking stops after this long: the machine is loaded and the queue pass waits for it.
const PARK_BUDGET: Duration = Duration::from_secs(5);

/// What `fleet peek` says of a parked run: it has no tab.
pub const PEEK: &str = "parked: its process ended to free memory, `fleet say` wakes it";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Mark {
    /// The launch whose session waits.
    launch: String,
    /// The Claude launch that resumed the session, until it reports its first hook.
    #[serde(default)]
    woke: Option<String>,
}

fn key(run: RunId) -> String {
    format!("parked:{run}")
}

async fn mark<S: Store + ?Sized>(store: &S, run: RunId) -> Result<Option<Mark>> {
    Ok(store
        .meta_get(&key(run))
        .await?
        .and_then(|v| serde_json::from_str(&v).ok()))
}

async fn set_mark(store: &dyn Store, run: RunId, m: &Mark) -> Result<()> {
    let v = serde_json::to_string(m).map_err(|e| Error::Other(e.to_string()))?;
    store.meta_set(&key(run), &v).await
}

/// Forget that the run is parked.
pub(crate) async fn clear(store: &dyn Store, run: RunId) -> Result<()> {
    store.meta_delete(&key(run)).await
}

/// Is `launch` the one the run was parked with?
pub(crate) async fn holds_launch<S: Store + ?Sized>(store: &S, launch: &LaunchRow) -> Result<bool> {
    Ok(mark(store, launch.run_id)
        .await?
        .is_some_and(|m| m.launch == launch.id))
}

/// Whether the parked session is still the last one that ran, whatever the state of the run: a
/// queued wake goes on with it, on this machine.
pub(crate) async fn holds_last<S: Store + ?Sized>(
    store: &S,
    run: RunId,
    launches: &[LaunchRow],
) -> Result<bool> {
    let Some(m) = mark(store, run).await? else {
        return Ok(false);
    };
    Ok(source(launches).is_some_and(|l| l.id == m.launch))
}

/// Whether the run is parked now: in review, its last launch ended by [`park_one`].
pub async fn is_parked<S: Store + ?Sized>(
    store: &S,
    run: &RunRow,
    latest: Option<&LaunchRow>,
) -> bool {
    let Some(l) = latest.filter(|_| run.state == RunState::Review) else {
        return false;
    };
    // only shown: a store that does not answer reads as not parked
    holds_launch(store, l).await.unwrap_or(false)
}

/// [`run_view`] of the run's latest launch, with the parked mark.
pub async fn view<S: Store + ?Sized>(store: &S, run: RunRow) -> Result<RunView> {
    let launch = store.latest_launch(run.id).await?;
    let parked = is_parked(store, &run, launch.as_ref()).await;
    Ok(RunView {
        parked,
        ..run_view(run, launch)
    })
}

/// The session a parked run goes on with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Wake {
    launch: String,
    pub session: String,
    /// The account that ran it, while the config still has it for this runtime.
    pub account: Option<String>,
}

/// What the next launch of the run resumes. The state is not asked: a caller moves the run back
/// to work first, and an account hold may have queued it since.
pub(crate) async fn wake(
    store: &dyn Store,
    cfg: &Config,
    run: &RunRow,
    runtime: &str,
) -> Result<Option<Wake>> {
    let Some(m) = mark(store, run.id).await? else {
        return Ok(None);
    };
    let launches = store.list_launches(run.id).await?;
    let same_runtime = |l: &&LaunchRow| l.runtime.as_deref().is_none_or(|r| r == runtime);
    Ok(source(&launches)
        .filter(|l| l.id == m.launch)
        .filter(same_runtime)
        .map(|l| Wake {
            launch: l.id.clone(),
            session: accounts::launch_session(l).to_owned(),
            account: l
                .account
                .clone()
                .filter(|a| cfg.accounts.get(a).is_some_and(|c| c.runtime == runtime)),
        }))
}

/// `launch` resumes the parked session: remember it until it reports.
pub(crate) async fn woke(store: &dyn Store, run: RunId, w: &Wake, launch: &str) -> Result<()> {
    let m = Mark {
        launch: w.launch.clone(),
        woke: Some(launch.to_owned()),
    };
    set_mark(store, run, &m).await
}

/// The run's last launch before `new`, when it was to resume a parked session and ended without
/// one report: the resume failed and nobody read its messages.
pub(crate) async fn failed_wake(
    store: &dyn Store,
    run: RunId,
    new: &str,
) -> Result<Option<LaunchRow>> {
    let Some(woke) = mark(store, run).await?.and_then(|m| m.woke) else {
        return Ok(None);
    };
    let mut launches = store.list_launches(run).await?;
    launches.retain(|l| l.id != new);
    Ok(source(&launches).filter(|l| l.id == woke).cloned())
}

/// A report of a launch after the parked one: the session is awake and the mark is done.
pub async fn after_status(ctx: &SpawnCtx, p: &HookStatusParams) {
    // a process that ends reports that too: no proof that it ever ran a turn
    if p.kind.as_deref() == Some("session_end") {
        return;
    }
    let r = async {
        let Some(run) = ctx.store.run_by_dir(&p.run_dir).await? else {
            return Ok(());
        };
        let Some(m) = mark(&*ctx.store, run.id).await? else {
            return Ok(());
        };
        // a late report of an older launch says nothing about this one
        let latest = ctx.store.latest_launch(run.id).await?;
        if m.launch != p.launch_id && latest.is_some_and(|l| l.id == p.launch_id) {
            clear(&*ctx.store, run.id).await?;
        }
        Ok(())
    };
    if let Err::<(), Error>(e) = r.await {
        tracing::warn!(error = %e, "clearing the parked mark failed");
    }
}

/// End the process of the longest idle worker in review that can be resumed. `ps` is the binary
/// that lists the processes. Returns the parked run.
pub async fn park_one(ctx: &SpawnCtx, open: &[RunRow], ps: &Path) -> Result<Option<RunId>> {
    let mut runs: Vec<&RunRow> = open
        .iter()
        // a placed run uses the memory of its host
        .filter(|r| r.host.is_none())
        .filter(|r| r.state == RunState::Review && !crate::queue::is_review(r))
        .collect();
    runs.sort_by_key(|r| {
        let idle = r.prog_state.as_deref() == Some("idle");
        (r.prog_at.filter(|_| idle).or(r.updated_at), r.id)
    });
    let began = std::time::Instant::now();
    for r in runs {
        if began.elapsed() > PARK_BUDGET {
            break;
        }
        // a held lock is a launch, a message or a report in progress: not idle
        let lock = ctx.run_locks.lock_for(r.id);
        let Ok(_guard) = lock.try_lock() else {
            continue;
        };
        match park(ctx, r.id, ps).await {
            Ok(Ok(())) => return Ok(Some(r.id)),
            Ok(Err(why)) => tracing::debug!(ticket = %r.ticket, why, "not parked"),
            Err(e) => tracing::warn!(ticket = %r.ticket, error = %e, "not parked"),
        }
    }
    Ok(None)
}

/// Park one run, its lock held by the caller. `Err(why)` inside: it stays as it is.
async fn park(
    ctx: &SpawnCtx,
    id: RunId,
    ps: &Path,
) -> Result<std::result::Result<(), &'static str>> {
    let store = &*ctx.store;
    let run = store.get_run(id).await?;
    if run.state != RunState::Review || run.kind != RunKind::Work {
        return Ok(Err("not in review"));
    }
    if run.host.is_some() {
        return Ok(Err("it is placed on a host"));
    }
    if crate::link::exec::is_linked(ctx, id).await? {
        return Ok(Err("it belongs to the hub"));
    }
    if run.switch_to.is_some()
        || store
            .meta_get(&ops::relaunch_retry_key(id))
            .await?
            .is_some()
    {
        return Ok(Err("a relaunch is pending"));
    }
    let Some((session, launch)) = ops::target(ctx, &run).await? else {
        return Ok(Err("no tab"));
    };
    let (Some(window), Some(block)) = (&launch.window_id, &launch.block_id) else {
        return Ok(Err("no tab"));
    };
    if launch.ended_at.is_some() {
        return Ok(Err("its launch ended"));
    }
    let root = match ctx.term.process(&session, block).await {
        Ok(ProcState::Running { pid }) => pid,
        Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. }) => {
            return Ok(Err("no process"));
        }
        Err(e) => return Err(rex(e)),
    };
    let is_oc = match launch.runtime.as_deref().or(run.runtime.as_deref()) {
        Some("claude") => false,
        Some("opencode") => true,
        _ => return Ok(Err("runtime cannot resume")),
    };
    let resumable = if is_oc {
        run.oc_session.is_some() && !crate::opencode::launch::unstarted(&launch)
    } else {
        has_transcript(
            accounts::launch_home(&ctx.paths.claude_home, &launch),
            accounts::launch_session(&launch),
        )
    };
    if !resumable {
        return Ok(Err("no session to resume"));
    }
    let dir = Path::new(&run.run_dir);
    if std::fs::read_to_string(dir.join("inbox.md")).is_ok_and(|t| !t.trim().is_empty()) {
        return Ok(Err("a message waits in its inbox"));
    }
    if holder::tool_marker(dir).is_some() {
        return Ok(Err("a tool runs"));
    }
    // the tab closes with the process: never one the owner split
    let blocks = ctx.term.list_blocks(Some(&session)).await.map_err(rex)?;
    let in_tab = |b: &&crate::rex::BlockInfo| b.window_id.as_ref() == Some(window);
    if blocks.iter().filter(in_tab).count() > 1 {
        return Ok(Err("its tab has another pane"));
    }
    let wait_re = Regex::new(&(ctx.cfg_for)(&run.project).liveness.wait_re)
        .map_err(|e| Error::Other(e.to_string()))?;
    let Some(procs) = signals::snapshot(ps).await else {
        return Ok(Err("processes cannot be listed"));
    };
    let procs = signals::commands(&procs);
    if !procs.contains_key(&root) {
        return Ok(Err("processes cannot be listed"));
    }
    if background_command(&procs, root, &wait_re) {
        return Ok(Err("a background command runs"));
    }
    let mut reported = false;
    if !is_oc {
        let status = ctx.term.program_status(&session, block).await;
        for s in status.map_err(rex)?.iter().filter(|s| !s.is_fleet_badge()) {
            if !matches!(s.state, ProgStatus::Idle | ProgStatus::Done) {
                return Ok(Err("busy"));
            }
            reported = true;
        }
    }
    // opencode: all rows, since the cursor's row counts from the top
    let rows = if is_oc { u32::MAX } else { 60 };
    let screen = ctx.term.capture(&session, block, rows).await;
    let screen = screen.map_err(rex)?;
    let empty = if is_oc {
        // after the screen: a dialog that opens in between has the cursor by now
        let cursor = ctx.term.cursor(&session, block).await.map_err(rex)?;
        crate::opencode::launch::at_empty_composer(&screen, cursor)
    } else {
        ops::no_draft(&screen)
    };
    if !empty {
        return Ok(Err("the input box is not empty"));
    }
    // last: whatever moved while the terminal was asked
    let now = store.get_run(id).await?;
    if now.state != RunState::Review || now.switch_to.is_some() {
        return Ok(Err("it left review"));
    }
    match now.prog_state.as_deref() {
        Some("idle" | "done") => {}
        // no `idle` follows an opencode turn that ended in an error
        Some("error") if is_oc => {}
        None if reported => {}
        _ => return Ok(Err("not known to be idle")),
    }
    let parked = Mark {
        launch: launch.id.clone(),
        woke: None,
    };
    set_mark(store, id, &parked).await?;
    if let Err(e) = ctx.term.close_window(&session, window).await {
        let gone = matches!(e, RexError::NotFound { .. })
            || matches!(
                ctx.term.process(&session, block).await,
                Ok(ProcState::Exited { .. }) | Err(RexError::NotFound { .. })
            );
        if !gone {
            // without an answer the tab may still close: the mark keeps the session for then,
            // and a worker that lives on is reached as before
            if !matches!(e, RexError::Unreachable(_)) {
                clear(store, id).await?;
            }
            return Err(rex(e));
        }
    }
    tracing::info!(ticket = %run.ticket, "parked an idle worker in review");
    let event = EventKind::Parked.new_event(
        Some(&run.project),
        Some(id),
        Some(&run.ticket),
        "idle in review, ended to free memory; its session is kept",
    );
    // the worker is parked by now: a lost event changes nothing
    if let Err(e) = ctx.hub.emit(event).await {
        tracing::warn!(error = %e, "event failed");
    }
    Ok(Ok(()))
}

fn rex(e: RexError) -> Error {
    Error::Terminal(e.to_string())
}

fn has_transcript(home: &Path, session: &str) -> bool {
    let file = format!("{session}.jsonl");
    crate::tokens::safe_session_id(session)
        && std::fs::read_dir(home.join("projects"))
            .is_ok_and(|d| d.flatten().any(|d| d.path().join(&file).is_file()))
}

fn base(word: &str) -> &str {
    let name = word.rsplit('/').next().unwrap_or(word);
    name.strip_prefix('-').unwrap_or(name)
}

fn is_agent(cmd: &str) -> bool {
    cmd.split_whitespace()
        .take(2)
        .any(|w| matches!(base(w), "claude" | "opencode"))
}

/// Programs that only start or keep a helper: package runners of MCP servers, and the
/// `caffeinate` of the agent itself.
fn is_helper(cmd: &str) -> bool {
    let mut words = cmd.split_whitespace();
    let first = words.next().map(base).unwrap_or_default();
    match first {
        "npx" | "bunx" | "uvx" | "caffeinate" => true,
        "npm" => words.next() == Some("exec"),
        "node" => words.next().is_some_and(|w| base(w) == "npx"),
        // Claude runs git under a watching shell that may stay for the whole session
        _ => cmd.contains("watcher=$!"),
    }
}

/// `zsh -c ...`, `bash -lc ...`: how both agents run a command of the model.
fn is_shell_command(cmd: &str) -> bool {
    let mut words = cmd.split_whitespace();
    let shell = words.next().map(base).unwrap_or_default();
    matches!(shell, "sh" | "bash" | "zsh" | "dash" | "fish")
        && words
            .take_while(|w| w.starts_with('-'))
            .any(|w| !w.starts_with("--") && w.contains('c'))
}

/// Does the agent under `root` still run a command it started? `procs`: pid to parent and
/// command line. The servers that live beside an agent do not count.
fn background_command(procs: &HashMap<u32, (u32, String)>, root: u32, wait_re: &Regex) -> bool {
    let mut kids: HashMap<u32, Vec<u32>> = HashMap::new();
    for (pid, (ppid, _)) in procs {
        kids.entry(*ppid).or_default().push(*pid);
    }
    let cmd = |pid: u32| procs.get(&pid).map_or("", |(_, c)| c.as_str());
    let kids_of = |pid: u32| kids.get(&pid).into_iter().flatten().copied();
    // a wrapper may start the agent: only what is below the agent is its own
    let mut seen = HashSet::new();
    let mut level = vec![root];
    let mut agent = root;
    'find: while !level.is_empty() {
        for pid in &level {
            if is_agent(cmd(*pid)) {
                agent = *pid;
                break 'find;
            }
        }
        level = level
            .into_iter()
            .flat_map(kids_of)
            .filter(|p| seen.insert(*p))
            .collect();
    }
    let mut seen = HashSet::from([agent]);
    let mut stack: Vec<u32> = kids_of(agent).collect();
    while let Some(pid) = stack.pop() {
        let c = cmd(pid);
        if !seen.insert(pid) || is_helper(c) {
            continue;
        }
        // an agent's command line holds its goal, which may name anything
        if is_shell_command(c) || (!is_agent(c) && wait_re.is_match(c)) {
            return true;
        }
        stack.extend(kids_of(pid));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy(procs: &[(u32, u32, &str)]) -> bool {
        let procs = procs
            .iter()
            .map(|(pid, ppid, c)| (*pid, (*ppid, (*c).to_owned())))
            .collect();
        background_command(&procs, 10, &Regex::new(r"gh run watch|sleep").unwrap())
    }

    #[test]
    fn a_background_shell_of_the_agent_counts() {
        let agent = (10, 1, "claude --session-id x /goal watch it: gh run watch");
        assert!(!busy(&[agent]));
        assert!(busy(&[
            agent,
            (
                11,
                10,
                "/bin/zsh -c source /h/snapshot.sh && eval 'until ok; do :; done'"
            ),
        ]));
        assert!(busy(&[agent, (11, 10, "bash -lc cargo test")]));
        assert!(busy(&[agent, (11, 10, "node x.js"), (12, 11, "sleep 60")]));
        // another worker's
        assert!(!busy(&[
            agent,
            (20, 1, "claude"),
            (21, 20, "/bin/zsh -c x")
        ]));
    }

    #[test]
    fn helpers_beside_the_agent_do_not_count() {
        assert!(!busy(&[
            (10, 1, "/bin/sh -c exec claude"),
            (11, 10, "/opt/bin/claude --agent coder"),
            (12, 11, "npm exec some-mcp"),
            (13, 12, "sh -c some-mcp"),
            (14, 11, "node /x/npx some-mcp"),
            (15, 14, "sh -c some-mcp"),
            (16, 11, "/bin/sh -c exec 3<&0; \"$@\" & watcher=$!; wait"),
            (17, 11, "python3 server.py"),
            (18, 11, "caffeinate -i -t 300"),
        ]));
    }
}
