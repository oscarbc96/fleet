//! `fleet relaunch RUN --host NAME`: the checks before a run moves to another machine, and the
//! move itself. The run's lock is held by the caller.
use super::*;

use std::time::Duration;

use crate::config::{Config, HostRole, Requires, host_allowed};
use crate::placement::{self, Ask, LocalRoom, Place, WorkerHost};
use crate::protocol::WorktreeReq;
use crate::review::ReviewSource;
use crate::store::RunGate;

/// How long the remote may take to say whether it has a branch.
const REMOTE_WAIT: Duration = Duration::from_secs(30);

/// What `--host` asks of a run, with every check passed.
pub(super) struct Plan {
    /// `None` when the run is on the machine already.
    pub(super) go: Option<Move>,
    pub(super) stay: Stay,
}

/// Where a run goes.
pub(super) struct Move {
    /// `None` is the hub.
    to: Option<String>,
    /// The name the operator gave.
    name: String,
    /// The branch the run goes on with.
    worktree: Option<WorktreeReq>,
}

impl Move {
    pub(super) fn to_hub(&self) -> bool {
        self.to.is_none()
    }
}

/// What keeps the run on the named machine, as `spawn --host` does: the queue never takes it
/// elsewhere.
pub(super) struct Stay {
    gates: Vec<RunGate>,
    /// The caller's Rex session, for a run that comes to the hub without one.
    session: Option<String>,
}

impl Stay {
    pub(super) async fn save(&self, ctx: &SpawnCtx, run: &RunRow) -> Result<()> {
        if let Some(s) = &self.session {
            ctx.store.set_run_rex_session(run.id, s).await?;
        }
        ctx.store.set_run_gates(run.id, &self.gates).await
    }
}

/// Host text on one line for a terminal and the owner: no control characters, and none of the
/// format characters that reorder or hide text.
fn tidy(s: &str) -> String {
    let shown: String = s
        .chars()
        .filter(|c| {
            !matches!(c, '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
                | '\u{2060}'..='\u{206f}' | '\u{feff}')
        })
        .collect();
    crate::link::apply::clean(&shown, 1024, false)
}

fn hub_name(cfg: &Config) -> &str {
    cfg.machine.name.as_deref().unwrap_or("local")
}

/// The layer of an earlier `--host`: the choice of this command replaces it.
fn earlier_choice(g: &RunGate) -> bool {
    let only = Requires {
        hosts: g.requires.hosts.clone().filter(|l| l.len() == 1),
        ..Default::default()
    };
    g.source == "cli" && only.hosts.is_some() && g.requires == only
}

/// Whether `r` allows this machine, called `to` in the refusal.
fn hub_allowed(r: &Requires, machine: Option<&str>, to: &str) -> std::result::Result<(), String> {
    if placement::lists_hub(&r.not_hosts, machine) {
        return Err(format!("{to} is excluded by requires.not_hosts"));
    }
    if r.hosts
        .as_ref()
        .is_some_and(|l| !placement::lists_hub(l, machine))
    {
        return Err(format!("{to} is not in requires.hosts"));
    }
    Ok(())
}

/// Whether the rules of the project and of `run` let it move to this machine.
pub(crate) fn may_run_here(cfg: &Config, run: &RunRow) -> bool {
    let machine = cfg.machine.name.as_deref();
    let rules = run.requires.iter().filter(|g| !earlier_choice(g));
    placement::narrow_to(cfg, "local").is_ok()
        && rules
            .map(|g| &g.requires)
            .all(|r| hub_allowed(r, machine, "local").is_ok())
}

/// The launch whose worker had the run last.
fn last_opened(launches: &[LaunchRow]) -> Option<&LaunchRow> {
    launches
        .iter()
        .rev()
        .find(|l| l.block_id.is_some() || l.window_id.is_some())
}

/// Without a [`Move`] the run is on `to` already: then this is a plain relaunch that pins it
/// there. An error changed nothing.
pub(super) async fn plan(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    to: &str,
    o: &SpawnOverrides,
) -> Result<Plan> {
    let refuse = |why: String| err(format!("{} not moved: {why}", run.ticket));
    let machine = cfg.machine.name.as_deref();
    let hub = to == "local" || Some(to) == machine;
    let worker = cfg.host(to).filter(|h| h.role == HostRole::Worker);
    if !hub && worker.is_none() {
        return Err(refuse(format!("{} is not a worker host", tidy(to))));
    }
    let pin = placement::narrow_to(cfg, to).map_err(refuse)?;
    let gates: Vec<RunGate> = run
        .requires
        .iter()
        .filter(|g| !earlier_choice(g))
        .cloned()
        .collect();
    for r in gates.iter().map(|g| &g.requires) {
        match worker {
            Some(h) if !hub => host_allowed(r, h).map_err(refuse)?,
            _ => hub_allowed(r, machine, to).map_err(refuse)?,
        }
    }
    let target = (!hub).then(|| to.to_owned());
    // a run spawned for a worker host has no session of this machine
    let session = match &o.rex_session {
        _ if !hub || run.rex_session.is_some() || cfg.rex_session.is_some() => None,
        Some(s) => Some(crate::rex::resolve_session(&*ctx.term, s).await?),
        None => {
            return Err(refuse(
                "no Rex session to open its tab in: run this in a Rex tab, or set rex_session"
                    .into(),
            ));
        }
    };
    let mut stay = Stay {
        gates: gates.clone(),
        session,
    };
    stay.gates.push(RunGate {
        source: "cli".into(),
        requires: pin,
    });
    if run.host == target && !(hub && queued_for_elsewhere(ctx, run)) {
        return Ok(Plan { go: None, stay });
    }

    let runtime = o.runtime.as_deref().or(run.runtime.as_deref());
    let runtime = runtime.unwrap_or(&cfg.defaults.runtime);
    let account = o
        .account
        .as_deref()
        .or_else(|| spawn::sticky_account(cfg, runtime, run.account.as_deref()));
    let moved = RunRow {
        host: target.clone(),
        cwd: None,
        ..run.clone()
    };
    if hub {
        if let Pick::Hold(why) =
            spawn::pick_account(ctx, cfg, &run.project, runtime, account).await?
        {
            return Err(Error::Held(why));
        }
    } else {
        has_room(ctx, cfg, run, to, &gates, runtime, account)
            .await?
            .map_err(refuse)?;
        ready(ctx, run, to).await?;
        spawn::placed_spec(ctx, cfg, &moved, o).await?;
    }

    let file = crate::link::exec::spawn_file(run)?;
    let root = PathBuf::from(&file.project_root);
    let mut worktree = file.worktree.clone();
    if run.kind == RunKind::Review {
        if let ReviewSource::Worktree(w) = crate::review::source(ctx, &moved).await?
            && let Some(base) = &w.base
        {
            pushed(&root, base, "where the work run lives")
                .await
                .map_err(refuse)?;
        }
    } else if let Some(last) = last_opened(&ctx.store.list_launches(run.id).await?) {
        let place = place_of(ctx, cfg, run, last, &file.project_root).await?;
        let branch = branch_of(ctx, run, last, &file).await?;
        let Some(branch) = branch.filter(|b| !matches!(b.as_str(), "" | "HEAD")) else {
            return Err(refuse(format!(
                "the branch of its work is not known, the work is only {}",
                place.text()
            )));
        };
        pushed(&root, &branch, &place.text())
            .await
            .map_err(refuse)?;
        if worktree.is_some() || !crate::worktree::is_default(&root, &branch) {
            worktree = Some(WorktreeReq {
                base: worktree.and_then(|w| w.base),
                branch: branch.clone(),
            });
            if hub {
                tokio::task::spawn_blocking(move || {
                    crate::worktree::catch_up(&root, &branch, crate::worktree::FETCH_WAIT)
                })
                .await
                .map_err(|e| err(e.to_string()))?
                .map_err(|e| refuse(e.to_string()))?;
            }
        }
    }
    let go = Some(Move {
        to: target,
        name: to.to_owned(),
        worktree,
    });
    Ok(Plan { go, stay })
}

/// Whether worker host `to` takes the run now: the checks of a queue pass.
async fn has_room(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    to: &str,
    gates: &[RunGate],
    runtime: &str,
    account: Option<&str>,
) -> Result<std::result::Result<(), String>> {
    let hosts = ctx.link.get().map(|l| l.hosts()).unwrap_or_default();
    let hosts: Vec<WorkerHost> = crate::hosts::loaded(&*ctx.store, hosts)
        .await
        .into_iter()
        .filter(|w| w.cfg.name == to)
        .collect();
    let mut layers = vec![&cfg.requires];
    layers.extend(gates.iter().map(|g| &g.requires));
    let ask = Ask {
        project: &run.project,
        layers,
        runtime,
        account,
        needs_op: run.kind == RunKind::Work || !cfg.guards.secrets_allow.is_empty(),
        light: run.kind == RunKind::Review
            || crate::queue::slot_class(run.exec) != crate::queue::SlotClass::Local,
        prefer: Some(to),
    };
    let room = LocalRoom {
        name: cfg.machine.name.as_deref(),
        free: 0,
    };
    let open = RunFilter {
        project: Some(run.project.clone()),
        open_only: true,
        ..Default::default()
    };
    let live = ctx.store.list_runs(open).await?;
    let live = live
        .iter()
        .filter(|r| r.id != run.id && crate::queue::holds_slot(r))
        .count() as u32;
    let probes = crate::probe::all();
    let zoned = ctx
        .clock
        .now()
        .to_zoned_datetime(jiff::tz::TimeZone::system());
    let gate = |w: &WorkerHost| crate::queue::placed_gate(gates, cfg, &probes, w, &zoned, live);
    Ok(
        match placement::place_gated(&ask, &hosts, &room, &cfg.capacity, &gate) {
            Place::On(_) => Ok(()),
            Place::Wait(why) => Err(why.strip_prefix("waiting: ").unwrap_or(&why).to_owned()),
            Place::Local => Err(format!("{to} is not available")),
        },
    )
}

/// Refused unless the remote itself has the branch: a ref of this clone proves nothing.
async fn pushed(root: &Path, branch: &str, place: &str) -> std::result::Result<(), String> {
    let shown = tidy(branch);
    match crate::worktree::remote_has(root, branch, REMOTE_WAIT).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "branch {shown} was never pushed, the work is only {place}"
        )),
        Err(e) => Err(format!(
            "cannot check that branch {shown} was pushed: {}",
            tidy(&e.to_string())
        )),
    }
}

/// The branch `last` worked on. The run itself may be bound to a machine where nothing opened.
async fn branch_of(
    ctx: &SpawnCtx,
    run: &RunRow,
    last: &LaunchRow,
    file: &spawn::SpawnFile,
) -> Result<Option<String>> {
    let asked = file.worktree.as_ref().map(|w| w.branch.clone());
    let seen = match (&last.host, &run.cwd) {
        (Some(host), _) => {
            let row = ctx.store.placed(run.id).await?;
            row.filter(|p| p.host == *host).and_then(|p| p.branch)
        }
        (None, Some(cwd)) => spawn::git(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]).await,
        // it left the hub, and a move records every branch but the default one
        (None, None) if asked.is_none() => {
            let root = PathBuf::from(&file.project_root);
            let base = tokio::task::spawn_blocking(move || crate::worktree::default_base(&root));
            Some(base.await.map_err(|e| err(e.to_string()))?)
        }
        (None, None) => None,
    };
    Ok(seen.or(asked))
}

/// Where a launch worked, safe to show.
struct Lived {
    host: String,
    cwd: Option<String>,
}

impl Lived {
    fn text(&self) -> String {
        match &self.cwd {
            Some(cwd) => format!("on {} in {cwd}", self.host),
            None => format!("on {}", self.host),
        }
    }
}

async fn place_of(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    last: &LaunchRow,
    root: &str,
) -> Result<Lived> {
    let Some(host) = &last.host else {
        let cwd = run.cwd.clone().unwrap_or_else(|| root.to_owned());
        return Ok(Lived {
            host: hub_name(cfg).to_owned(),
            cwd: Some(tidy(&cwd)),
        });
    };
    let row = ctx.store.placed(run.id).await?;
    let cwd = row.filter(|p| p.host == *host).and_then(|p| p.host_cwd);
    Ok(Lived {
        host: tidy(host),
        cwd: cwd.map(|c| tidy(&c)).filter(|c| !c.is_empty()),
    })
}

/// Stop and book the launches of the run, then bind it to its new machine. What the operator
/// has to know goes to `notes`, also when this fails half way.
pub(super) async fn apply(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    m: &Move,
    stay: &Stay,
    notes: &mut Vec<String>,
) -> Result<()> {
    let run_dir = Path::new(&run.run_dir);
    let mut file = crate::link::exec::spawn_file(run)?;
    let launches = ctx.store.list_launches(run.id).await?;
    let last = last_opened(&launches);
    if let Some(l) = last.filter(|l| l.host != m.to) {
        let place = place_of(ctx, cfg, run, l, &file.project_root).await?;
        let cwd = place.cwd.as_deref().unwrap_or("directory not known");
        notes.push(format!(
            "unpushed work on {} stays there: {cwd}",
            place.host
        ));
    }
    // its own tabs first: the run may not leave with a launch still open here
    if m.to.is_some() {
        spawn::retire_hub_tabs(ctx, cfg, run, &launches).await?;
    }
    for (host, l) in open_on_hosts(ctx, run).await? {
        stop_old(ctx, run, &host, &l, notes).await?;
    }
    let carried = run_dir.join("inbox.carried.md");
    if last.is_some_and(|l| l.host.is_some())
        && std::fs::metadata(&carried).is_ok_and(|f| f.len() > 0)
    {
        notes.push(format!(
            "messages already sent there may be unread and are not sent again: {}",
            carried.display()
        ));
    }

    file.worktree = m.worktree.clone();
    let text = serde_json::to_string_pretty(&file).map_err(|e| err(e.to_string()))?;
    let path = run_dir.join("spawn.json");
    std::fs::write(&path, text).map_err(|e| io(&path, e))?;
    if !ctx.store.place_run(run.id, m.to.as_deref()).await? {
        return Err(err(format!(
            "{} not moved: a launch of it is still open",
            run.ticket
        )));
    }
    stay.save(ctx, run).await
}

/// Ask the host to stop the launch and end it here whatever the answer: a stop that is not
/// confirmed stays owed to the host.
async fn stop_old(
    ctx: &SpawnCtx,
    run: &RunRow,
    host: &str,
    l: &LaunchRow,
    notes: &mut Vec<String>,
) -> Result<()> {
    let owed = OwedStop::new(host, &launch_ref(run, l), Verdict::Relaunched);
    owe_stop(ctx, &owed).await?;
    // one still in its call is stopped when its reply comes
    let lost = match ctx.run_locks.call_open(&l.id) {
        true => None,
        false => settle_owed(ctx, run, &owed, None).await,
    };
    // read again: the stop brought its tokens
    let launches = ctx.store.list_launches(run.id).await?;
    let l = launches.iter().find(|x| x.id == l.id).unwrap_or(l);
    spawn::book_relaunched(ctx, run, l).await?;
    let Some(why) = lost else {
        return Ok(());
    };
    let why = format!("{}; the old worker may still run", tidy(&why));
    if let Err(e) = ctx.store.append_outcome_note(&l.id, &why).await {
        tracing::warn!(ticket = %run.ticket, error = %e, "outcome note not written");
    }
    // also for a host that is away: a notice about the host does not name a run that left it
    tell_owner(ctx, run, &why, &[&l.id]).await;
    notes.push(why);
    Ok(())
}

/// [`apply`] failed. When it had ended the old launch already, nothing runs the run now.
pub(super) async fn broken(ctx: &SpawnCtx, id: i64, notes: &[String], e: Error) -> Error {
    let text = e.to_string();
    match ctx.store.list_launches(id).await {
        Ok(l) if l.iter().all(|l| l.ended_at.is_some()) => fail(ctx, id, notes, text).await,
        _ => told(notes, text),
    }
}

/// The run has left its old machine and its launch on the new one failed before it began.
pub(super) async fn stranded(
    ctx: &SpawnCtx,
    id: i64,
    m: &Move,
    notes: &[String],
    e: Error,
) -> Error {
    let text = format!("moved to {}, but the launch failed: {e}", m.name);
    fail(ctx, id, notes, text).await
}

/// Nothing runs the run, so it must not look live.
async fn fail(ctx: &SpawnCtx, id: i64, notes: &[String], text: String) -> Error {
    if let Ok(run) = ctx.store.get_run(id).await
        && matches!(
            run.state,
            RunState::Running | RunState::Blocked | RunState::Review
        )
        && let Err(e) = ctx
            .store
            .transition(id, RunState::Failed, Cause::Daemon, Some(text.clone()))
            .await
    {
        tracing::warn!(ticket = %run.ticket, error = %e, "the failed move was not recorded");
    }
    told(notes, text)
}

fn told(notes: &[String], text: String) -> Error {
    let mut all = vec![text];
    all.extend_from_slice(notes);
    err(all.join("\n"))
}

/// At hub start: the runs whose move ended their launch and wrote the new machine, and never got
/// to the next launch. They fail, so that the owner relaunches them; their text waits in the inbox.
pub async fn repair_moves(ctx: &SpawnCtx) -> Result<()> {
    let open = RunFilter {
        open_only: true,
        ..Default::default()
    };
    for run in ctx.store.list_runs(open).await? {
        if let Err(e) = repair_move(ctx, run.id).await {
            tracing::warn!(run = run.id, error = %e, "a move cut short was not repaired");
        }
    }
    Ok(())
}

async fn repair_move(ctx: &SpawnCtx, id: i64) -> Result<()> {
    let lock = ctx.run_locks.lock_for(id);
    let _guard = lock.lock().await;
    let run = ctx.store.get_run(id).await?;
    let live = matches!(
        run.state,
        RunState::Running | RunState::Blocked | RunState::Review
    );
    let launches = ctx.store.list_launches(id).await?;
    if !live || !cut_short(&run, &launches) {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let name = run.host.as_deref().unwrap_or_else(|| hub_name(&cfg));
    // cut short before the new machine was written: nothing says which one it was
    let unplaced = launches.last().is_some_and(|l| l.host == run.host);
    let (to, name) = if unplaced {
        ("another machine", "NAME")
    } else {
        (name, name)
    };
    let text = format!(
        "{} (run {id}): its move to {to} was cut short when fleetd stopped, and it has no \
         worker; start it with `fleet relaunch {} --host {name}`",
        run.ticket, run.ticket
    );
    let status = Path::new(&run.run_dir).join("status");
    if let Err(e) = std::fs::write(&status, format!("failed\n{text}\n")) {
        tracing::warn!(run = id, error = %e, "status not written");
    }
    // told first: a crash between the two tells it again, and never hides it
    raise_needs_owner(
        &ctx.hub,
        ctx.notifier.as_ref(),
        &run,
        "move_cut_short",
        &text,
    )
    .await?;
    ctx.store
        .transition(id, RunState::Failed, Cause::Daemon, Some(text))
        .await?;
    Ok(())
}

/// Every launch ended, on a machine the run no longer belongs to.
fn cut_short(run: &RunRow, launches: &[LaunchRow]) -> bool {
    let Some(last) = launches.last() else {
        return false;
    };
    if launches.iter().any(|l| l.ended_at.is_none()) {
        return false;
    }
    if last.host != run.host {
        return true;
    }
    // reconcile looks after a run of this machine, and the next hello after a launch its host
    // lost or still holds
    run.host.is_some()
        && !crate::link::apply::current_launch(launches).is_some_and(|l| {
            l.host == run.host && l.block_id.is_some() && l.verdict == Some(Verdict::Abandoned)
        })
}
