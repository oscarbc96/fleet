use std::io::Read;
use std::path::PathBuf;

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use fleet_orchestrator::adopt::AdoptReport;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config;
use fleet_orchestrator::manager::{self, Scope};
use fleet_orchestrator::ops::SayResult;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::{self, Project};
use fleet_orchestrator::protocol::{
    AdoptParams, CloseParams, FocusParams, FocusReply, HelloResult, ListParams, NotifyTestParams,
    PeekParams, RelaunchParams, RunRef, RunView, SayParams, ShutdownParams, SpawnOverrides,
};
use fleet_orchestrator::rpc::client::{Client, ClientError, ConnectError, connect_upgrading};
use fleet_orchestrator::state::WorkerState;
use fleet_orchestrator::stdout_pipe;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunFilter, Store, Verdict};
use fleet_orchestrator::worker::{self, Sent, WorkerEnv};

#[derive(Parser)]
#[command(
    name = "fleet",
    version,
    about = "Fleet CLI",
    arg_required_else_help = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Cmd>,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Cmd {
    /// List runs (asks fleetd; read-only database view when it is down).
    Ls {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        view: Mine,
    },
    /// Inspect configuration.
    #[command(args_conflicts_with_subcommands = true)]
    Config {
        #[command(subcommand)]
        cmd: Option<ConfigCmd>,
        /// Print the personal layer file of this project.
        #[arg(long)]
        path: bool,
        /// Print the name of this project.
        #[arg(long)]
        project: bool,
    },
    /// Print a shell completion script.
    Completions { shell: Sh },
    /// Print the opencode seed db (migrated, with the owner's credentials); built when missing.
    Seed {
        /// Rebuild the credential tables from the owner's opencode db.
        #[arg(long)]
        rebuild: bool,
    },
    /// Print the state of a run.
    State { ticket: String },
    /// Print the run directory of a run.
    Dir { ticket: String },
    /// Print a run as JSON.
    Get { ticket: String },
    /// Message a worker: typed in when idle, else saved to its inbox.
    Say {
        /// The manager you act for.
        #[arg(long, value_name = "NAME")]
        manager: Option<String>,
        ticket: String,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        text: Vec<String>,
    },
    /// Notification channels.
    Notify {
        #[command(subcommand)]
        cmd: NotifyCmd,
    },
    /// Last lines of a worker's tab, secrets masked.
    Peek {
        ticket: String,
        #[arg(default_value_t = 40)]
        lines: u32,
    },
    /// Select a run's tab; for a run on a worker host, print where it is.
    Focus { ticket: String },
    /// Interrupt a worker (one ctrl+c), book it stopped and close the run; the tab stays.
    Stop { ticket: String },
    /// Open a failed run again (or, with --replace, a running one).
    Relaunch {
        ticket: String,
        /// Close the running tab and start a new launch.
        #[arg(long)]
        replace: bool,
        /// Exit 0 silently when the run is closed.
        #[arg(long)]
        if_open: bool,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        persona: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        effort: Option<String>,
        /// Exec level: local, light, ci or remote:<host> (levels only tighten).
        #[arg(long)]
        exec: Option<String>,
        /// Shorthand for `--exec light`.
        #[arg(long, conflicts_with = "exec")]
        light: bool,
        /// Start now, over the worker limit and the battery pause. A run that only another
        /// machine may start stays queued, ahead of the others.
        #[arg(long)]
        force: bool,
        /// Move the run to this machine and start it there from its pushed branch: a worker
        /// host the project allows, or `local` for the hub. Needs no --replace.
        #[arg(long)]
        host: Option<String>,
        /// The manager you act for.
        #[arg(long, value_name = "NAME")]
        manager: Option<String>,
    },
    /// Close a run: book its launches, redact its logs, close the tab.
    Close {
        ticket: String,
        /// pass, fail, abandoned or unverified.
        #[arg(long, default_value = "unverified")]
        verdict: String,
        #[arg(long)]
        note: Option<String>,
        /// The manager you act for.
        #[arg(long, value_name = "NAME")]
        manager: Option<String>,
    },
    /// Hand a ticket's open runs to another manager.
    Handover {
        ticket: String,
        /// Manager name; `default` is the manager without a name.
        #[arg(long, value_name = "NAME")]
        to: String,
    },
    /// Run one palette action (the Rex palette and the dashboard call this).
    Palette {
        /// Action id (see `fleet_orchestrator::palette::ACTIONS`).
        action: String,
        /// A ticket, or `#n` for a review item.
        target: Option<String>,
        /// Project of the ticket (default: the project of the current directory).
        #[arg(long)]
        project: Option<String>,
        /// Which run of the ticket: `work` (default) or `review`.
        #[arg(long, default_value = "work", value_parser = ["work", "review"])]
        kind: String,
        /// Text for `say`, note for `review-changes`.
        #[arg(long)]
        text: Option<String>,
        /// pass, fail, abandoned or unverified (for `close`).
        #[arg(long)]
        verdict: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Manage the fleetd daemon.
    Daemon {
        #[command(subcommand)]
        action: DaemonCmd,
    },
    /// Print the event stream (judgment events by default).
    Events {
        #[arg(long)]
        project: Option<String>,
        /// Consumer name (default manager:<project>).
        #[arg(long)]
        consumer: Option<String>,
        /// Include internal events too.
        #[arg(long)]
        all: bool,
        #[arg(long)]
        follow: bool,
        /// Without --follow: how many recent events to show.
        #[arg(long, default_value_t = 20)]
        last: usize,
        /// Only the events of this named manager, or of `default` (needs a project).
        /// `FLEET_MANAGER=default` alone is no name and shows every manager's.
        #[arg(long, value_name = "NAME", conflicts_with = "consumer")]
        manager: Option<String>,
    },
    /// Queue a worker for a ticket and open its tab when a slot is free.
    Spawn {
        ticket: String,
        /// Brief file (default: the ticket in .fleet/tickets).
        #[arg(long)]
        brief: Option<PathBuf>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        persona: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        effort: Option<String>,
        /// Exec level: local, light, ci or remote:<host> (levels only tighten).
        #[arg(long)]
        exec: Option<String>,
        /// Shorthand for `--exec light`.
        #[arg(long, conflicts_with = "exec")]
        light: bool,
        /// Shorthand for `--exec local`.
        #[arg(long, conflicts_with_all = ["exec", "light"])]
        heavy: bool,
        /// opencode prompt rounds (opencode runs only).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        rounds: Option<u32>,
        /// Run only on this host of `requires.hosts`.
        #[arg(long)]
        host: Option<String>,
        /// Hold the run until the host meets these, e.g. `cpu<60,mem>=8G,ac`.
        #[arg(long)]
        requires: Option<String>,
        /// Goal condition (the text after `/goal `); the standard sentences stay.
        #[arg(long)]
        goal: Option<String>,
        #[arg(long)]
        cwd: Option<PathBuf>,
        /// Run in a worktree of this branch (created next to the clone when missing).
        #[arg(long)]
        worktree: Option<String>,
        /// Base branch for a new worktree branch.
        #[arg(long, requires = "worktree")]
        base: Option<String>,
        /// Rex session to open the tab in.
        #[arg(long)]
        session: Option<String>,
        /// Start now, over the worker limit. It also skips the project's other `requires` gates
        /// (schedule, disk, max_workers). A run that only another machine may start goes to the
        /// front of the queue.
        #[arg(long)]
        force: bool,
        /// Run on this account only.
        #[arg(long)]
        account: Option<String>,
        /// The manager the run belongs to.
        #[arg(long, value_name = "NAME")]
        manager: Option<String>,
    },
    /// Accounts: one login of a runtime each.
    Account {
        #[command(subcommand)]
        cmd: AccountCmd,
    },
    /// Move a live run to another account, when it is next idle.
    Switch {
        run: String,
        name: String,
        /// Do not wait for the worker to be idle.
        #[arg(long)]
        now: bool,
    },
    /// Create or reuse the worktree `<clone>-wt-<slug>` for a branch and print its path.
    Worktree {
        /// Print the path only; create nothing.
        #[arg(long)]
        print_path: bool,
        clone: PathBuf,
        branch: String,
        base: Option<String>,
    },
    /// Claude hooks (read the hook JSON on stdin).
    Hook {
        #[command(subcommand)]
        hook: Hook,
    },
    /// Machine capacity: free worker slots and what limits them.
    Capacity {
        #[arg(long)]
        json: bool,
    },
    /// One view of runs, queue, capacity, owner queue and managers.
    Top {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
        /// Only your manager's runs and line; the review counts stay those of the whole machine.
        #[arg(long)]
        mine: bool,
        /// The manager you act for (with --mine).
        #[arg(long, value_name = "NAME")]
        manager: Option<String>,
    },
    /// How quiet each open run is.
    Health {
        #[arg(long)]
        json: bool,
    },
    /// How launches ended, by runtime, persona and model.
    Stats {
        /// Every project, not just the current one.
        #[arg(long)]
        all_projects: bool,
        /// Only outcomes closed on or after this date (YYYY-MM-DD).
        #[arg(long)]
        since: Option<String>,
        /// What a row groups on.
        #[arg(long, value_enum, default_value_t = StatsBy::Model)]
        by: StatsBy,
        #[arg(long)]
        json: bool,
    },
    /// Open the manager tab of a project (or of every project that needs one).
    Manage {
        /// Project directory (default: the current one).
        dir: Option<PathBuf>,
        /// Rex session to open the tab in (default: the project's `rex_session`).
        session: Option<String>,
        /// Every project with open or queued runs and no attached manager.
        #[arg(long, conflicts_with_all = ["dir", "session"])]
        all: bool,
        /// Open the tab of this named manager.
        #[arg(long, conflicts_with = "all")]
        name: Option<String>,
    },
    /// Run one queue pass now and print what started and what still waits.
    Drain {
        #[arg(long)]
        project: Option<String>,
    },
    /// Archive closed runs older than N days and trim the drain logs.
    Prune {
        /// Default: `[prune] days`.
        #[arg(long)]
        days: Option<u32>,
        /// Print what would be archived; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Auto start: take ready tickets now.
    AutoStart {
        #[command(subcommand)]
        cmd: AutoStartCmd,
    },
    /// Free disk space: remove what is safe to delete (see the docs for what that means).
    Janitor {
        /// List what would be removed; delete nothing.
        #[arg(long)]
        dry_run: bool,
        /// Run although the disk is above the threshold and the interval has not passed.
        #[arg(long)]
        force: bool,
    },
    /// Run a command holding one of the two machine-wide build slots. Waiters get them
    /// oldest first.
    Lock {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        argv: Vec<String>,
    },
    /// Work on a remote host: run, get, put, sync, doctor.
    Vm {
        #[command(subcommand)]
        cmd: VmCmd,
    },
    /// Take over the current project from the bash fleet watcher.
    Adopt,
    /// Import the bash fleet's runs, outcomes, review queue and config (idempotent; the bash
    /// home is only read).
    Import {
        /// Print what would be imported; write nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Pick this project's tracker backend from the `[orgs]` rules and write it to the personal
    /// layer (never the repository), then adopt the project.
    Init {
        /// Choose from the org rules (the default; accepted for clarity).
        #[arg(long)]
        auto: bool,
        /// Use this backend instead of the rules.
        #[arg(long, value_parser = ["local", "github", "jira", "linear"])]
        backend: Option<String>,
        /// Print the choice; write and adopt nothing.
        #[arg(long)]
        dry_run: bool,
        /// Keys to write to the personal layer: backend team project_key repo base_url
        /// email_ref token_ref dir prefix max_workers runtime persona model auto_start
        /// auto_start_max auto_start_every secrets_allow.
        #[arg(value_name = "KEY=VALUE")]
        kvs: Vec<String>,
    },
    /// Worker: set the run state (working, blocked, review, done, failed).
    Set {
        #[arg(value_parser = parse_state)]
        state: WorkerState,
        note: Vec<String>,
        #[arg(long, value_parser = parse_verdict)]
        verdict: Option<Verdict>,
    },
    /// Worker: block on a question for the owner.
    Ask { question: Vec<String> },
    /// Worker: store report.md (from FILE or stdin) and register it.
    Report { file: Option<String> },
    /// Read-only dashboard.
    Dash {
        #[command(flatten)]
        view: Mine,
    },
    /// Install integrations.
    Setup {
        #[command(subcommand)]
        cmd: SetupCmd,
    },
    /// Check that fleetd runs and the Rex palette actions are installed and current.
    Doctor,
    /// Remote hosts: list, check, drain, set up and upgrade.
    Hosts {
        #[command(subcommand)]
        cmd: HostsCmd,
    },
    /// Tickets of the current project's tracker (any backend).
    Ticket {
        #[command(subcommand)]
        cmd: TicketCmd,
    },
    /// Tracker sync state of the adopted projects.
    Tracker {
        #[command(subcommand)]
        cmd: TrackerCmd,
    },
    /// The owner review queue.
    Review {
        #[command(subcommand)]
        cmd: ReviewCmd,
    },
    /// PR review loop: comments waiting for the owner.
    Pr {
        #[command(subcommand)]
        cmd: PrCmd,
    },
}

/// Which manager's rows a view shows.
#[derive(clap::Args)]
struct Mine {
    /// Only the rows of your manager.
    #[arg(long)]
    mine: bool,
    /// The manager you act for (with --mine).
    #[arg(long, value_name = "NAME")]
    manager: Option<String>,
}

impl Mine {
    fn scope(&self) -> Scope {
        scope(self.mine, self.manager.as_deref())
    }
}

fn scope(mine: bool, flag: Option<&str>) -> Scope {
    // resolved either way: a bad name is refused
    let own = acting_manager(flag);
    if mine { Scope::Only(own) } else { Scope::All }
}

/// The manager this command acts for; a bad name ends it with status 2.
fn acting_manager(flag: Option<&str>) -> Option<String> {
    let name = manager::resolve(flag, |k| std::env::var(k).ok());
    checked_name(name.map_err(|e| match flag {
        Some(_) => e,
        None => fleet_orchestrator::Error::Other(format!("{}: {e}", manager::ENV)),
    }))
}

fn checked_name(name: fleet_orchestrator::Result<Option<String>>) -> Option<String> {
    name.unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    })
}

/// End the command when the running fleetd would not know this manager name.
fn require_names(c: &Client, name: Option<&str>) {
    if let Err(e) = c.require_names(name) {
        fail(&e)
    }
}

/// [`require_names`] for a view, which narrows by name only with `--mine`.
fn require_scope(c: &Client, scope: &Scope) {
    if let Scope::Only(name) = scope {
        require_names(c, name.as_deref());
    }
}

/// Say on stderr that the run is another manager's. A failed `get` is left to the command.
fn note_foreign(c: &mut Client, run: &RunRef, own: Option<&str>) {
    if let Ok(v) = c.call::<_, RunView>("get", run)
        && v.manager.as_deref() != own
    {
        let owner = manager::label(v.manager.as_deref());
        eprintln!("note: {} belongs to {owner}", run.ticket);
    }
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum StatsBy {
    Model,
    Account,
}

#[derive(Subcommand)]
enum AccountCmd {
    /// Add an account to the config and open its login tab; again: only the login.
    Add {
        name: String,
        #[arg(long, value_parser = ["claude", "opencode"])]
        runtime: String,
        /// Claude home (default: ~/.claude-accounts/NAME).
        #[arg(long)]
        config_dir: Option<String>,
        /// Claude only: run on this cswap account (number or email); no login here.
        #[arg(long)]
        cswap: Option<String>,
        /// opencode only.
        #[arg(long)]
        integration: Option<String>,
        /// opencode only: credential id or label.
        #[arg(long)]
        credential: Option<String>,
        /// Lower goes first.
        #[arg(long)]
        priority: Option<i64>,
        /// Only for this project (repeatable).
        #[arg(long = "project")]
        projects: Vec<String>,
        #[arg(long)]
        no_login: bool,
    },
    /// Add an account for every one the multi-account tool lists; disabled ones paused.
    Import {
        #[arg(value_parser = ["cswap"])]
        source: String,
    },
    /// State, limits and token use (read-only database view when fleetd is down).
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Pin an account, or clear the pin.
    Use {
        #[arg(required_unless_present = "clear", conflicts_with = "clear")]
        name: Option<String>,
        #[arg(long)]
        clear: bool,
        #[arg(long)]
        project: Option<String>,
    },
    /// Take no new launches on an account.
    Pause { name: String },
    /// Clear paused and limited.
    Resume { name: String },
}

#[derive(Subcommand)]
enum PrCmd {
    /// PR state and pending comments of a run (all open runs with a PR without RUN).
    Ls {
        run: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Hand a comment to the worker as a fix round.
    Follow { run: String, comment_id: String },
    /// Drop a comment: it no longer holds the merge.
    Dismiss { run: String, comment_id: String },
}

#[derive(Subcommand)]
enum TicketCmd {
    /// Create a ticket; prints `<ID> <url>`.
    New {
        title: String,
        /// Body from FILE, or `-` for stdin.
        #[arg(long)]
        body: Option<String>,
        #[arg(long = "type", value_parser = ["bug", "feature", "chore"])]
        kind: Option<String>,
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=4))]
        priority: Option<u8>,
    },
    /// Print `# <url>` and the ticket body.
    Get { id: String },
    /// List tickets: id, state, title.
    List {
        #[arg(long)]
        status: Option<String>,
    },
    /// Comment on a ticket (`-` reads stdin).
    Comment { id: String, text: String },
    /// Set a ticket's status.
    Status { id: String, status: String },
    /// Tickets that may start: `ID<TAB>TITLE<TAB>URL`.
    Ready,
}

#[derive(Subcommand)]
enum TrackerCmd {
    /// One line per project: backend, last sync, outbox depth.
    Status {
        #[arg(long)]
        project: Option<String>,
    },
    /// Sync now.
    Sync {
        #[arg(long)]
        project: Option<String>,
        /// Forget the cursor first so everything is listed again.
        #[arg(long)]
        full: bool,
    },
}

#[derive(Subcommand)]
enum ReviewCmd {
    /// Queue an item for the owner.
    Add(ReviewAddArgs),
    /// Record work the fleet finished on its own (read, then mark seen).
    Fyi(ReviewAddArgs),
    /// List the queue (read-only database view when fleetd is down).
    #[command(mut_arg("mine", |a| a.help(
        "Only the items of your manager; the `bash queue` line counts the whole machine"
    )))]
    Ls {
        /// Include finished items.
        #[arg(long)]
        all: bool,
        /// Only the project of the current directory.
        #[arg(long)]
        here: bool,
        #[command(flatten)]
        view: Mine,
    },
    /// Mark an item reviewed.
    Done {
        /// `#n`, a URL or a ticket.
        reference: String,
        note: Option<String>,
    },
    /// Ask for changes on an item.
    Changes { reference: String, note: String },
    /// Follow the PR comment an item stands for (fix round).
    Yes { reference: String },
    /// Dismiss the PR comment an item stands for.
    No { reference: String },
    /// Mark an FYI item seen.
    Seen {
        reference: Option<String>,
        /// Every FYI item.
        #[arg(
            long,
            conflicts_with = "reference",
            required_unless_present = "reference"
        )]
        all: bool,
    },
    /// Put an item back to pending.
    Reopen {
        reference: String,
        note: Option<String>,
    },
    /// Move PR items to merged or closed from the forge now.
    Sync,
    /// Write REVIEW.md and print its path (works with fleetd down).
    Render,
    /// Write REVIEW.md and open it.
    Open,
}

#[derive(clap::Args)]
struct ReviewAddArgs {
    ticket: String,
    #[arg(long)]
    url: String,
    /// pr, ticket, decision or doc (default pr).
    #[arg(long)]
    kind: Option<String>,
    #[arg(long)]
    title: Option<String>,
    #[arg(long)]
    note: Option<String>,
}

#[derive(Subcommand)]
enum VmCmd {
    /// Run a command on the host under a host build slot.
    Run {
        #[arg(long)]
        host: Option<String>,
        /// Directory on the host.
        #[arg(short = 'C')]
        dir: Option<String>,
        #[arg(last = true, required = true)]
        argv: Vec<String>,
    },
    /// Copy a file from the host.
    Get {
        #[arg(long)]
        host: Option<String>,
        remote: String,
        local: PathBuf,
    },
    /// Copy a file to the host.
    Put {
        #[arg(long)]
        host: Option<String>,
        local: PathBuf,
        remote: String,
    },
    /// Mirror a local worktree onto the host.
    Sync {
        #[arg(long)]
        host: Option<String>,
        #[arg(short = 'C')]
        dir: Option<PathBuf>,
    },
    /// Check the host: rex, mise, tools, gh, disk.
    Doctor {
        #[arg(long)]
        host: Option<String>,
    },
}

#[derive(Subcommand)]
enum HostsCmd {
    /// Worker hosts (from fleetd) and exec hosts.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Check a host over Rex and, when linked, as its fleetd sees it.
    Doctor { name: String },
    /// Place no new runs on a worker host.
    Drain { name: String },
    /// Place runs on a worker host again.
    Undrain { name: String },
    /// Install fleet on a worker host and point it at this hub.
    Bootstrap {
        name: String,
        /// Write the files without asking.
        #[arg(long)]
        yes: bool,
        /// Allow a version older than the host's. An older build refuses a newer database.
        #[arg(long)]
        allow_downgrade: bool,
    },
    /// Upgrade worker hosts one at a time (default: all).
    Upgrade {
        names: Vec<String>,
        /// Version to install (default: this CLI's).
        #[arg(long, value_name = "VERSION")]
        to: Option<String>,
        /// Allow a version older than the host's. An older build refuses a newer database.
        #[arg(long)]
        allow_downgrade: bool,
    },
}

#[derive(Subcommand)]
enum SetupCmd {
    /// Install the Rex palette actions (`fleet.lua` and a block in init.lua).
    Rex {
        /// Remove them again.
        #[arg(long)]
        remove: bool,
    },
    /// Write the personas of the config as Claude and opencode agent files.
    Personas {
        /// Take over files fleet did not write: their text moves into the fleet config dir.
        #[arg(long)]
        adopt: bool,
        /// Replace hand-edited and unmanaged files (kept as `<file>.pre-fleet`).
        #[arg(long)]
        force: bool,
        /// Only print what would happen.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum NotifyCmd {
    /// Send a test notification on every channel.
    Test {
        /// Only the ntfy channel.
        #[arg(long)]
        ntfy: bool,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    /// Print the merged configuration.
    Show {
        #[arg(long)]
        project: Option<String>,
        /// Add the layer read from this ticket's `fleet:` labels.
        #[arg(long)]
        ticket: Option<String>,
        /// Show where this key is set, layer by layer, and which value wins.
        #[arg(long, requires = "ticket", value_name = "KEY")]
        explain: Option<String>,
    },
    /// Validate the configuration layers.
    Check {
        #[arg(long)]
        project: Option<String>,
    },
    /// Print the configuration file locations.
    Path {
        #[arg(long)]
        project: Option<String>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Sh {
    Zsh,
    Bash,
    Fish,
}

const DOWN_NOTICE: &str = "fleetd down: read-only view";
use fleet_orchestrator::hints::NOT_RUNNING;

#[derive(Subcommand)]
enum DaemonCmd {
    /// Show socket, pid and version of the running fleetd.
    Status,
    /// Ask fleetd to exit so the service manager restarts it.
    Restart,
}

fn parse_state(s: &str) -> Result<WorkerState, String> {
    match s {
        "working" => Ok(WorkerState::Working),
        "blocked" => Ok(WorkerState::Blocked),
        "review" => Ok(WorkerState::Review),
        "done" => Ok(WorkerState::Done),
        "failed" => Ok(WorkerState::Failed),
        _ => Err("state must be one of: working blocked review done failed".into()),
    }
}

fn parse_verdict(s: &str) -> Result<Verdict, String> {
    serde_json::from_value(serde_json::Value::String(s.into()))
        .map_err(|_| format!("unknown verdict {s}"))
}

fn worker_exit(r: Result<Sent, String>) -> ! {
    match r {
        Ok(Sent::Live) => std::process::exit(0),
        Ok(Sent::Spooled) => {
            println!("fleetd down: saved to spool");
            std::process::exit(0);
        }
        Err(msg) => {
            eprintln!("fleet: {msg}");
            std::process::exit(1);
        }
    }
}

#[derive(Subcommand)]
enum Hook {
    /// PreToolUse guard: blocks 1Password browsing and local builds for workers.
    Guard {
        #[arg(long)]
        run: PathBuf,
    },
    /// Heartbeat (PreToolUse with --pre, PostToolUse without). Always exits 0.
    Beat {
        #[arg(long)]
        run: PathBuf,
        #[arg(long)]
        pre: bool,
    },
    /// Program status from session hooks. Always exits 0.
    Status {
        #[arg(long)]
        run: PathBuf,
    },
    /// opencode plugin events (one JSON on stdin). Always exits 0.
    Opencode {
        #[arg(long)]
        run: PathBuf,
    },
}

/// The paths from the env; a relative override that cannot be resolved ends the command.
fn paths_from_env() -> Paths {
    Paths::from_env().unwrap_or_else(|e| {
        eprintln!("{}: {e}", fleet_orchestrator::BIN_NAME);
        std::process::exit(2)
    })
}

fn main() -> anyhow::Result<()> {
    stdout_pipe::guard(run)
}

fn run() -> anyhow::Result<()> {
    // The `op` guard shim: reached as argv0 `op` or through the guardbin script's `op-shim`.
    let raw: Vec<std::ffi::OsString> = std::env::args_os().collect();
    let argv0 = raw
        .first()
        .and_then(|a| std::path::Path::new(a).file_name())
        .and_then(|n| n.to_str())
        .unwrap_or("");
    let is_shim = argv0 == "op" || raw.get(1).is_some_and(|a| a == "op-shim");
    if is_shim {
        let skip = if argv0 == "op" { 1 } else { 2 };
        let mut argv = vec!["op".to_string()];
        for a in raw.into_iter().skip(skip) {
            match a.into_string() {
                Ok(a) => argv.push(a),
                Err(_) => {
                    eprintln!("fleet: op arguments must be UTF-8");
                    std::process::exit(126);
                }
            }
        }
        std::process::exit(fleet_orchestrator::guard::shim::main(argv));
    }
    let cli = Cli::parse();
    let paths = paths_from_env();
    match cli.command {
        Some(Cmd::Hook {
            hook: Hook::Guard { run },
        }) => {
            let mut input = String::new();
            let code = match std::io::stdin().read_to_string(&mut input) {
                Ok(_) => fleet_orchestrator::guard::hook(&run, &input),
                Err(_) => fleet_orchestrator::guard::unreadable("the hook input could not be read"),
            };
            if code != 0 {
                std::process::exit(code);
            }
        }
        Some(Cmd::Hook {
            hook: Hook::Beat { run, pre },
        }) => {
            let mut input = String::new();
            if pre {
                let _ = std::io::stdin().read_to_string(&mut input);
            }
            let cmd = fleet_orchestrator::hooks::tool_command(&input);
            let _ = fleet_orchestrator::hooks::beat(
                &run,
                pre.then_some(cmd.as_str()),
                std::time::SystemTime::now(),
            );
            let env = |k: &str| std::env::var(k).unwrap_or_default();
            print!(
                "{}",
                fleet_orchestrator::hooks::resume_working(
                    &paths,
                    &run,
                    &env("FLEET_LAUNCH"),
                    &env("FLEET_TICKET")
                )
            );
        }
        Some(Cmd::Hook {
            hook: Hook::Status { run },
        }) => {
            let mut input = String::new();
            let _ = std::io::stdin().read_to_string(&mut input);
            let env = |k: &str| std::env::var(k).unwrap_or_default();
            let out = fleet_orchestrator::hooks::run_status(
                &paths,
                &run,
                &env("FLEET_LAUNCH"),
                &env("FLEET_TICKET"),
                &input,
            );
            print!("{out}");
        }
        Some(Cmd::Hook {
            hook: Hook::Opencode { run },
        }) => {
            let mut input = String::new();
            let _ = std::io::stdin().read_to_string(&mut input);
            let env = |k: &str| std::env::var(k).unwrap_or_default();
            fleet_orchestrator::opencode::events::run_hook(
                &paths,
                &run,
                &env("FLEET_LAUNCH"),
                &env("FLEET_TICKET"),
                &input,
            );
        }
        Some(Cmd::Ls {
            project,
            all,
            json,
            view,
        }) => ls(&paths, project, all, json, view.scope())?,
        Some(Cmd::Review { cmd }) => review(&paths, cmd),
        Some(Cmd::Pr { cmd }) => pr_cmd(&paths, cmd),
        Some(Cmd::Palette {
            action,
            target,
            project,
            kind,
            text,
            verdict,
            json,
        }) => palette(&paths, &action, target, project, &kind, text, verdict, json),
        Some(Cmd::Completions { shell }) => {
            let shell = match shell {
                Sh::Zsh => clap_complete::Shell::Zsh,
                Sh::Bash => clap_complete::Shell::Bash,
                Sh::Fish => clap_complete::Shell::Fish,
            };
            clap_complete::generate(
                shell,
                &mut Cli::command(),
                fleet_orchestrator::BIN_NAME,
                &mut stdout_pipe::Stdout,
            );
        }
        Some(Cmd::State { ticket }) => {
            let v = get_run(&paths, &ticket);
            println!("{}", v.state.as_str());
        }
        Some(Cmd::Dir { ticket }) => println!("{}", get_run(&paths, &ticket).run_dir),
        Some(Cmd::Get { ticket }) => {
            let v = get_run(&paths, &ticket);
            println!("{}", serde_json::to_string(&v)?);
        }
        Some(Cmd::Say {
            manager,
            ticket,
            text,
        }) => {
            let own = acting_manager(manager.as_deref());
            let mut c = connect_long(&paths);
            require_names(&c, own.as_deref());
            let run = run_ref(&ticket);
            note_foreign(&mut c, &run, own.as_deref());
            let out: SayResult = call_or_exit(
                &mut c,
                "say",
                &SayParams {
                    run,
                    text: text.join(" "),
                },
            );
            println!("{}", out.message);
        }
        Some(Cmd::Notify {
            cmd: NotifyCmd::Test { ntfy },
        }) => {
            let mut c = connect_long(&paths);
            let out: Vec<(String, String)> =
                call_or_exit(&mut c, "notify.test", &NotifyTestParams { ntfy_only: ntfy });
            for (channel, result) in out {
                println!("{channel}: {result}");
            }
        }
        Some(Cmd::Peek { ticket, lines }) => {
            let mut c = connect_long(&paths);
            let v: serde_json::Value = call_or_exit(
                &mut c,
                "peek",
                &PeekParams {
                    run: run_ref(&ticket),
                    lines,
                },
            );
            let text = v["text"].as_str().unwrap_or("");
            println!("{}", text.trim_end());
        }
        Some(Cmd::Focus { ticket }) => palette_focus(&paths, run_ref(&ticket), false),
        Some(Cmd::Stop { ticket }) => {
            let mut c = connect_long(&paths);
            let _: serde_json::Value = call_or_exit(&mut c, "stop", &run_ref(&ticket));
            println!("interrupted {ticket} (tab kept)");
        }
        Some(Cmd::Relaunch {
            ticket,
            replace,
            if_open,
            runtime,
            persona,
            model,
            effort,
            exec,
            light,
            force,
            host,
            manager,
        }) => {
            let own = acting_manager(manager.as_deref());
            let mut c = connect_long(&paths);
            require_names(&c, own.as_deref());
            note_foreign(&mut c, &run_ref(&ticket), own.as_deref());
            let rex_session = host.as_deref().and_then(|h| hub_session(&paths, h));
            let out: serde_json::Value = call_or_exit(
                &mut c,
                "relaunch",
                &RelaunchParams {
                    run: run_ref(&ticket),
                    replace,
                    if_open,
                    overrides: SpawnOverrides {
                        account: None,
                        unpinned: false,
                        resume_session: None,
                        rex_session,
                        launch_id: None,
                        runtime,
                        persona,
                        model,
                        effort,
                        exec: if light { Some("light".into()) } else { exec },
                    },
                    force,
                    host,
                },
            );
            if let Some(w) = out["warning"].as_str() {
                eprintln!("warning: {w}");
            }
            match out["queued"].as_str() {
                Some(why) => println!(
                    "queued {ticket}: waiting: {}",
                    printable(why.strip_prefix("waiting: ").unwrap_or(why))
                ),
                None if out["launching"] == true => {
                    println!("launching {ticket}, see fleet peek/ls")
                }
                None => println!("relaunched {ticket}"),
            }
            for note in out["notes"].as_array().into_iter().flatten() {
                println!("{}", printable(note.as_str().unwrap_or_default()));
            }
        }
        Some(Cmd::Close {
            ticket,
            verdict,
            note,
            manager,
        }) => {
            let Some(verdict) = Verdict::parse(&verdict).filter(|v| {
                matches!(
                    v,
                    Verdict::Pass | Verdict::Fail | Verdict::Abandoned | Verdict::Unverified
                )
            }) else {
                fail("verdict must be pass, fail, abandoned or unverified");
            };
            let own = acting_manager(manager.as_deref());
            let mut c = connect_long(&paths);
            require_names(&c, own.as_deref());
            note_foreign(&mut c, &run_ref(&ticket), own.as_deref());
            let v: serde_json::Value = call_or_exit(
                &mut c,
                "close",
                &CloseParams {
                    run: run_ref(&ticket),
                    verdict,
                    note,
                },
            );
            tab_still_open(&v, &ticket);
            if v["already_closed"] == true {
                println!("already closed: outcome not recorded again");
            } else {
                println!("closed {ticket}");
            }
        }
        Some(Cmd::Handover { ticket, to }) => handover(&paths, &ticket, &to),
        // Config commands read files only: they never talk to fleetd.
        Some(Cmd::Config { cmd, path, project }) => config_cmd(&paths, cmd, path, project)?,
        Some(Cmd::Ticket { cmd }) => ticket_cmd(&paths, cmd)?,
        Some(Cmd::Tracker { cmd }) => tracker_cmd(&paths, cmd)?,
        Some(Cmd::Daemon {
            action: DaemonCmd::Status,
        }) => {
            let mut c = connect_raw_or_exit(&paths);
            match c.call::<_, HelloResult>("status", &serde_json::json!({})) {
                Ok(h) => {
                    println!("socket: {}", h.socket);
                    println!("pid: {}", h.pid);
                    println!("version: {}", h.daemon_version);
                }
                Err(e) => fail(&e.to_string()),
            }
        }
        Some(Cmd::Daemon {
            action: DaemonCmd::Restart,
        }) => {
            let mut c = connect_raw_or_exit(&paths);
            match c.call::<_, serde_json::Value>("shutdown", &ShutdownParams { restart: true }) {
                Ok(v) => println!("fleetd restarting (pid {})", v["pid"]),
                Err(e) => fail(&e.to_string()),
            }
        }
        Some(Cmd::Capacity { json }) => capacity(json)?,
        Some(Cmd::Top {
            all,
            json,
            mine,
            manager,
        }) => top(&paths, all, json, scope(mine, manager.as_deref()))?,
        Some(Cmd::Health { json }) => health(&paths, json)?,
        Some(Cmd::Stats {
            all_projects,
            since,
            by,
            json,
        }) => stats(&paths, all_projects, since, by, json)?,
        Some(Cmd::Account { cmd }) => account(&paths, cmd)?,
        Some(Cmd::Switch { run, name, now }) => switch(&paths, run, name, now),
        Some(Cmd::Manage {
            dir,
            session,
            all,
            name,
        }) => {
            let name = name.and_then(|n| checked_name(manager::parse(&n)));
            manage(&paths, dir, session, all, name)?
        }
        Some(Cmd::Drain { project }) => drain(&paths, project)?,
        Some(Cmd::Prune { days, dry_run }) => prune(&paths, days, dry_run)?,
        Some(Cmd::Janitor { dry_run, force }) => janitor(dry_run, force)?,
        Some(Cmd::AutoStart {
            cmd: AutoStartCmd::Run { project, dry_run },
        }) => auto_start_run(project, dry_run)?,
        Some(Cmd::Lock { argv }) => {
            let paths = paths_from_env();
            match fleet_orchestrator::buildlock::run_locked(&paths, &argv, &SystemClock) {
                Ok(code) => std::process::exit(code),
                Err(e) => {
                    eprintln!("fleet lock: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some(Cmd::Vm { cmd }) => {
            let paths = paths_from_env();
            let code = match cmd {
                VmCmd::Run { host, dir, argv } => {
                    fleet_orchestrator::vm::run(&paths, host.as_deref(), dir.as_deref(), &argv)
                }
                VmCmd::Get {
                    host,
                    remote,
                    local,
                } => fleet_orchestrator::vm::get(&paths, host.as_deref(), &remote, &local),
                VmCmd::Put {
                    host,
                    local,
                    remote,
                } => fleet_orchestrator::vm::put(&paths, host.as_deref(), &local, &remote),
                VmCmd::Sync { host, dir } => {
                    fleet_orchestrator::vm::sync(&paths, host.as_deref(), dir.as_deref())
                }
                VmCmd::Doctor { host } => fleet_orchestrator::vm::doctor(&paths, host.as_deref()),
            };
            std::process::exit(code);
        }
        Some(Cmd::Import { dry_run }) => {
            let mut c = connect_long(&paths);
            let res: fleet_orchestrator::protocol::ImportResult = call_or_exit(
                &mut c,
                "import",
                &fleet_orchestrator::protocol::ImportParams {
                    dry_run,
                    bash_home: Some(paths.bash_home.display().to_string()),
                },
            );
            for l in &res.lines {
                println!("{l}");
            }
            if !res.dry_run {
                if res.config + res.review + res.outcomes + res.runs == 0 {
                    if res.updated == 0 {
                        println!("nothing new");
                    } else {
                        println!("updated: {} existing review items", res.updated);
                    }
                } else {
                    println!(
                        "imported: {} config, {} review, {} outcomes, {} runs",
                        res.config, res.review, res.outcomes, res.runs
                    );
                }
                if res.global_written {
                    println!(
                        "global config changed: restart fleetd to apply: {} daemon restart",
                        fleet_orchestrator::BIN_NAME
                    );
                }
            }
        }
        Some(Cmd::Adopt) => {
            let cwd = std::env::current_dir()?;
            let project = fleet_orchestrator::project::resolve(&cwd, &[])?;
            match adopt_project(&paths, &project)? {
                Some(report) => print_adopted(&report),
                None => fail(NOT_RUNNING),
            }
        }
        Some(Cmd::Init {
            auto: _,
            backend,
            dry_run,
            kvs,
        }) => init_cmd(&paths, backend, kvs, dry_run)?,
        Some(Cmd::Events {
            project,
            consumer,
            all,
            follow,
            last,
            manager: flag,
        }) => {
            let mut name = acting_manager(flag.as_deref());
            let mut project = project;
            // a manager is one of a project's; an explicit consumer says whose itself
            if (flag.is_some() || name.is_some()) && consumer.is_none() && project.is_none() {
                project = cwd_project();
                if project.is_none() {
                    if flag.is_some() {
                        eprintln!(
                            "events --manager needs a project: pass --project or run it inside one"
                        );
                        std::process::exit(2);
                    }
                    eprintln!(
                        "note: {} is ignored: events needs a project (pass --project)",
                        manager::ENV
                    );
                    name = None;
                }
            }
            let paths = paths_from_env();
            let opts = fleet_orchestrator::events::FollowOpts {
                project,
                consumer,
                // `--manager default` asks for the default manager's events, not for all
                manager: name.or_else(|| flag.map(|_| manager::DEFAULT.to_owned())),
                all,
                follow,
                last,
            };
            if let Err(e) =
                fleet_orchestrator::events::run_events(&paths, &opts, &mut stdout_pipe::Stdout)
            {
                eprintln!("{e}");
                let mismatch = e.is::<fleet_orchestrator::events::MajorMismatch>();
                std::process::exit(if mismatch { 2 } else { 1 });
            }
        }
        Some(Cmd::Worktree {
            print_path,
            clone,
            branch,
            base,
        }) => {
            let dir = if print_path {
                fleet_orchestrator::worktree::sibling(&clone.canonicalize()?, &branch)
            } else {
                fleet_orchestrator::worktree::ensure(&clone, &branch, base.as_deref())?
            };
            println!("{}", dir.display());
        }
        Some(Cmd::Spawn {
            ticket,
            brief,
            runtime,
            persona,
            model,
            effort,
            exec,
            light,
            heavy,
            rounds,
            requires,
            goal,
            cwd,
            worktree,
            base,
            session,
            force,
            account,
            host,
            manager,
        }) => {
            use fleet_orchestrator::protocol::{SpawnParams, WorktreeReq};
            let manager = acting_manager(manager.as_deref());
            if let Some(r) = &requires
                && let Err(e) = fleet_orchestrator::ticket_cfg::parse_requires_flag(r)
            {
                eprintln!("error: --requires: {e}");
                std::process::exit(2);
            }
            if rounds.is_some() {
                let here = std::env::current_dir()?;
                let project = fleet_orchestrator::project::resolve(&here, &[])?;
                let (cfg, _) = fleet_orchestrator::config::load(
                    &paths_from_env(),
                    Some(&project),
                    &toml::Table::new(),
                )?;
                let rt = runtime.as_deref().unwrap_or(&cfg.defaults.runtime);
                if rt != "opencode" {
                    eprintln!("--rounds is for opencode runs");
                    std::process::exit(2);
                }
            }
            // Fail fast when fleetd is down, before resolving anything else.
            let mut client = match connect_upgrading(&paths) {
                Ok(c) => c,
                Err(ConnectError::Down) => fail(NOT_RUNNING),
                Err(e) => fail(&e.to_string()),
            };
            require_names(&client, manager.as_deref());
            let here = std::env::current_dir()?;
            let project = fleet_orchestrator::project::resolve(&here, &[])?;
            let abs = |p: PathBuf| std::path::absolute(p);
            let params = SpawnParams {
                manager,
                host,
                account,
                requires,
                project_root: project.root.display().to_string(),
                ticket,
                runtime,
                persona,
                model,
                effort,
                exec: if light {
                    Some("light".into())
                } else if heavy {
                    Some("local".into())
                } else {
                    exec
                },
                rounds,
                brief_path: brief.map(abs).transpose()?.map(|p| p.display().to_string()),
                goal,
                worktree: worktree.map(|branch| WorktreeReq { branch, base }),
                cwd: Some(abs(cwd.unwrap_or(here))?.display().to_string()),
                rex_session: session,
                force,
            };
            let paths = paths_from_env();
            // the caller resolves the Rex session; fleetd never runs `whoami`
            let mut params = params;
            // a worker host uses its own session, so none of this machine's is looked up
            if params.rex_session.is_none() || params.host.is_some() {
                let (cfg, _) =
                    fleet_orchestrator::config::load(&paths, Some(&project), &toml::Table::new())?;
                let worker = params.host.as_deref().filter(|h| {
                    cfg.host(h)
                        .is_some_and(|h| h.role == fleet_orchestrator::config::HostRole::Worker)
                });
                match (worker, &params.rex_session) {
                    (Some(h), Some(_)) => {
                        fail(&format!("host {h} uses its own session: drop --session"))
                    }
                    // fleetd takes the project's own when the run stays here, so a label
                    // corrected later is followed
                    (None, None)
                        if cfg.rex_session.is_some()
                            && fleet_orchestrator::placement::may_leave(&cfg, &[]) => {}
                    (None, None) => {
                        params.rex_session =
                            Some(rex_session(&paths, cfg.rex_session, "pass --session NAME")?);
                    }
                    _ => {}
                }
            }
            let run: serde_json::Value = client
                .call("spawn", &params)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            println!("{run}");
            for w in run["warnings"].as_array().into_iter().flatten() {
                eprintln!("warning: {}", w.as_str().unwrap_or_default());
            }
        }
        Some(Cmd::Set {
            state,
            note,
            verdict,
        }) => {
            let env = worker_env();
            let r = worker::cmd_set(
                &paths_from_env(),
                &env,
                state,
                &note.join(" "),
                verdict,
                jiff::Timestamp::now(),
            );
            if r.is_ok() {
                // Bash prints this after writing the status file.
                println!("status={}", worker::worker_word(state));
            }
            worker_exit(r);
        }
        Some(Cmd::Ask { question }) => {
            let env = worker_env();
            worker_exit(worker::cmd_ask(
                &paths_from_env(),
                &env,
                &question.join(" "),
                jiff::Timestamp::now(),
            ));
        }
        Some(Cmd::Report { file }) => {
            let env = worker_env();
            let content = match file.as_deref() {
                None => None,
                Some("-") => {
                    let mut buf = Vec::new();
                    std::io::stdin().read_to_end(&mut buf)?;
                    Some(buf)
                }
                Some(f) => Some(std::fs::read(f)?),
            };
            worker_exit(worker::cmd_report(
                &paths_from_env(),
                &env,
                content.as_deref(),
                jiff::Timestamp::now(),
            ));
        }
        Some(Cmd::Setup {
            cmd: SetupCmd::Rex { remove },
        }) => setup_rex(&paths, remove),
        Some(Cmd::Setup {
            cmd:
                SetupCmd::Personas {
                    adopt,
                    force,
                    dry_run,
                },
        }) => setup_personas(
            &paths,
            fleet_orchestrator::persona::SetupOpts {
                adopt,
                force,
                dry_run,
            },
        )?,
        Some(Cmd::Doctor) => doctor(&paths),
        Some(Cmd::Hosts { cmd }) => hosts(&paths, cmd)?,
        Some(Cmd::Seed { rebuild }) => seed(&paths, rebuild)?,
        Some(Cmd::Dash { view }) => {
            let scope = view.scope();
            let paths = paths_from_env();
            // with fleetd down the dash opens and waits, with a name as without one
            if let Scope::Only(Some(_)) = &scope
                && let Ok(c) = connect_upgrading(&paths)
            {
                require_scope(&c, &scope);
            }
            let term = fleet_orchestrator::rex::RexCli::new(paths.rex_bin.clone());
            fleet_orchestrator::dash::run(&paths, std::sync::Arc::new(term), scope)?;
        }
        None => {}
    }
    Ok(())
}

/// The run closed but Rex would not close its tab: say which, and exit 1.
fn tab_still_open(reply: &serde_json::Value, ticket: &str) {
    if let Some(tab) = reply["tab_open"].as_str() {
        fail(&format!(
            "closed {ticket}, but its tab could not be closed: {tab}"
        ));
    }
}

/// The caller's Rex session for a run that `relaunch --host` brings to the hub, when the
/// project has none. `None` when there is none here either: fleetd refuses the move if the run
/// needs one.
fn hub_session(paths: &Paths, host: &str) -> Option<String> {
    let here = std::env::current_dir().ok()?;
    let project = fleet_orchestrator::project::resolve(&here, &[]).ok()?;
    let none = toml::Table::new();
    let (cfg, _) = fleet_orchestrator::config::load(paths, Some(&project), &none).ok()?;
    let hub = host == "local" || Some(host) == cfg.machine.name.as_deref();
    if !hub || cfg.rex_session.is_some() {
        return None;
    }
    rex_session(paths, None, "").ok()
}

/// The Rex session to open a tab in: the config's, else this one. `advice` says what the
/// caller's command accepts when there is neither.
fn rex_session(paths: &Paths, configured: Option<String>, advice: &str) -> anyhow::Result<String> {
    use fleet_orchestrator::rex::Terminal;
    if let Some(s) =
        configured.or_else(|| std::env::var("REX_SESSION").ok().filter(|s| !s.is_empty()))
    {
        return Ok(s);
    }
    let rex = fleet_orchestrator::rex::RexCli::new(paths.rex_bin.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    use fleet_orchestrator::rex::RexError;
    rt.block_on(rex.whoami()).map_err(|e| match e {
        // no fallback: the project's session is not the caller's
        RexError::Call { msg, .. } if msg == "no session_id" => {
            anyhow::anyhow!("no Rex session here: {advice}")
        }
        e => anyhow::anyhow!("rex whoami: {e}"),
    })
}

fn account(paths: &Paths, cmd: AccountCmd) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{AccountNameParams, AccountUseParams};
    let named = |method: &str, name: String| {
        let _: serde_json::Value = call_or_exit(
            &mut connect_or_exit(paths),
            method,
            &AccountNameParams { name },
        );
    };
    match cmd {
        AccountCmd::Add {
            name,
            runtime,
            config_dir,
            cswap,
            integration,
            credential,
            priority,
            projects,
            no_login,
        } => {
            let config_dir = config_dir.or_else(|| {
                (runtime == "claude" && cswap.is_none()).then(|| {
                    let dir = paths.home.join(".claude-accounts").join(&name);
                    dir.display().to_string()
                })
            });
            let new = fleet_orchestrator::accounts::NewAccount {
                runtime,
                config_dir,
                cswap,
                integration,
                credential,
                priority,
                projects,
            };
            account_add(paths, &name, &new, no_login)?;
        }
        AccountCmd::Import { source: _ } => account_import_cswap(paths)?,
        AccountCmd::Ls { json } => account_ls(paths, json)?,
        AccountCmd::Use {
            name,
            clear: _,
            project,
        } => {
            let _: serde_json::Value = call_or_exit(
                &mut connect_or_exit(paths),
                "account.use",
                &AccountUseParams { name, project },
            );
        }
        AccountCmd::Pause { name } => named("account.pause", name),
        AccountCmd::Resume { name } => named("account.resume", name),
    }
    Ok(())
}

fn account_add(
    paths: &Paths,
    name: &str,
    new: &fleet_orchestrator::accounts::NewAccount,
    no_login: bool,
) -> anyhow::Result<()> {
    use std::io::Write as _;
    let (account, written) = fleet_orchestrator::accounts::add_to_config(paths, name, new)?;
    let file = paths.config_dir.join("config.toml");
    // the home and the login are still to come: these lines must not stop the command
    let mut out = stdout_pipe::Discard(std::io::stdout());
    if written {
        writeln!(out, "added account {name} to {}", file.display())?;
    } else {
        writeln!(
            out,
            "account {name} exists: {} left as it is",
            file.display()
        )?;
    }
    if account.runtime == "opencode" {
        println!(
            "the credential must be in the opencode seed: run `opencode auth login`, then \
             `fleet seed --rebuild`"
        );
        return Ok(());
    }
    if written {
        note_default_login(paths, &mut out)?;
    }
    let own = account.claude_home(paths);
    if let Some(dir) = &own {
        std::fs::create_dir_all(dir).map_err(|e| anyhow::anyhow!("{}: {e}", dir.display()))?;
    }
    // cswap owns the login of its accounts, which run in the default home as it is set up
    if let Some(sel) = &account.cswap {
        cswap_plugin_hint(&format!("`cswap run {sel}`"));
        return Ok(());
    }
    if !no_login {
        open_login(paths, name, own.as_deref())?;
    }
    let home = own.as_deref().unwrap_or(&paths.claude_home);
    let env = fleet_orchestrator::doctor::claude_env_prefix(home, paths);
    println!("install the fleet plugin for this account:");
    for cmd in fleet_orchestrator::hints::PLUGIN_INSTALL {
        println!("  {env}{cmd}");
    }
    println!(
        "start claude once in this home and accept the bypass permissions prompt, so unattended \
         workers do not stop there:"
    );
    println!("  {env}claude --permission-mode bypassPermissions");
    Ok(())
}

/// `run` is the command that starts claude on the account.
fn cswap_plugin_hint(run: &str) {
    println!(
        "install the fleet plugin once per cswap account: {run}, then {}",
        fleet_orchestrator::hints::CSWAP_PLUGIN_INSTALL
    );
}

/// The cswap reading of this process, taken once when an account of `cfg` uses cswap.
fn read_cswap(cfg: &config::Config) -> anyhow::Result<fleet_orchestrator::cswap::CommandSource> {
    let source = fleet_orchestrator::cswap::CommandSource::new(std::sync::Arc::new(
        fleet_orchestrator::clock::SystemClock,
    ));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(source.poll(cfg));
    Ok(source)
}

/// The opencode Go usage of this process, taken once for the accounts that have it.
fn read_opencode(
    cfg: &config::Config,
    paths: &Paths,
) -> anyhow::Result<fleet_orchestrator::opencode::GoSource> {
    let source = fleet_orchestrator::opencode::GoSource::new(
        std::sync::Arc::new(fleet_orchestrator::clock::SystemClock),
        paths.clone(),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(source.read(cfg));
    Ok(source)
}

fn account_import_cswap(paths: &Paths) -> anyhow::Result<()> {
    use fleet_orchestrator::cswap::{CommandSource, CswapSource, CswapState};
    use fleet_orchestrator::protocol::AccountNameParams;
    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let source = CommandSource::new(std::sync::Arc::new(fleet_orchestrator::clock::SystemClock));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(source.refresh(&cfg.cswap.bin));
    let accts = match source.snapshot() {
        CswapState::Ok(list) | CswapState::Stale(list) => list,
        CswapState::NotRead => fail("cswap list did not finish"),
        CswapState::Unavailable(why) => fail(&why),
    };
    let (api_keys, accts): (Vec<_>, Vec<_>) = accts.into_iter().partition(|a| a.api_key);
    // pausing needs fleetd: reach it before anything is written
    let mut daemon = accts
        .iter()
        .any(|a| a.disabled)
        .then(|| connect_or_exit(paths));
    let imported = fleet_orchestrator::accounts::import_cswap(paths, &accts)?;
    for (a, (name, added)) in accts.iter().zip(&imported) {
        if let Some(daemon) = daemon.as_mut()
            && a.disabled
            && *added
        {
            let params = AccountNameParams { name: name.clone() };
            let _: serde_json::Value = call_or_exit(daemon, "account.pause", &params);
        }
    }
    for (label, want) in [("added", true), ("exists", false)] {
        let names: Vec<&str> = imported
            .iter()
            .filter(|(_, added)| *added == want)
            .map(|(name, _)| name.as_str())
            .collect();
        if !names.is_empty() {
            println!("{label}: {}", names.join(", "));
        }
    }
    for a in &api_keys {
        println!("skipped API key account {}", a.number);
    }
    if imported.iter().any(|(_, added)| *added) {
        cswap_plugin_hint("`cswap run <account>`");
    }
    Ok(())
}

/// Once a Claude account is configured, launches leave the default login unless one uses it.
fn note_default_login(paths: &Paths, out: &mut dyn std::io::Write) -> anyhow::Result<()> {
    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let kept = cfg
        .accounts
        .values()
        .any(|a| a.runtime == "claude" && a.cswap.is_none() && a.claude_home(paths).is_none());
    if !kept {
        let dir = if paths.claude_home == paths.home.join(".claude") {
            "~/.claude".to_owned()
        } else {
            paths.claude_home.display().to_string()
        };
        writeln!(
            out,
            "note: claude launches now pick among configured accounts; to keep the default login \
             in rotation: fleet account add <name> --runtime claude --config-dir {dir} --no-login"
        )?;
    }
    Ok(())
}

/// A tab running `claude /login` for the account's home (`None`: the default one).
fn open_login(paths: &Paths, name: &str, home: Option<&std::path::Path>) -> anyhow::Result<()> {
    use fleet_orchestrator::rex::{OpenWindow, Terminal};
    let project = project::resolve(&std::env::current_dir()?, &[]).ok();
    let (cfg, _) = config::load(paths, project.as_ref(), &toml::Table::new())?;
    let mut argv = Vec::new();
    if let Some(home) = home {
        argv.push("env".to_owned());
        argv.push(format!("CLAUDE_CONFIG_DIR={}", home.display()));
    }
    argv.extend(["claude", "/login"].map(str::to_owned));
    let window = OpenWindow {
        session: rex_session(
            paths,
            cfg.rex_session,
            "run it in a Rex tab, or set REX_SESSION to a session id",
        )?,
        label: format!("login {name}"),
        cwd: paths.home.display().to_string(),
        env: Vec::new(),
        keep_open: true,
        argv,
    };
    let rex = fleet_orchestrator::rex::RexCli::new(paths.rex_bin.clone());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(rex.open_window(window))
        .map_err(|e| anyhow::anyhow!("login tab: {e} (run `account add` again)"))?;
    println!("opened the tab `login {name}`: log in there");
    Ok(())
}

fn account_ls(paths: &Paths, json: bool) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::AccountView;
    let rows: Vec<AccountView> = match connect_upgrading(paths) {
        Ok(mut c) => call_or_exit(&mut c, "account.ls", &serde_json::json!({})),
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            eprintln!("{DOWN_NOTICE}");
            let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
            let cswap = read_cswap(&cfg)?;
            let opencode = read_opencode(&cfg, paths)?;
            let read = |store: Option<&dyn Store>, rt: &tokio::runtime::Runtime| {
                rt.block_on(fleet_orchestrator::accounts::ls_rows(
                    store,
                    &cfg,
                    paths,
                    Some(&cswap),
                    Some(&opencode),
                    now_s(),
                ))
            };
            match open_ro(paths) {
                Some((rt, s)) => {
                    read(Some(&s), &rt).unwrap_or_else(|_| fail("fleetd is starting, retry"))
                }
                None => read(
                    None,
                    &tokio::runtime::Builder::new_current_thread().build()?,
                )?,
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    };
    if json {
        println!("{}", serde_json::to_string(&rows)?);
    } else {
        print!(
            "{}",
            fleet_orchestrator::accounts::render_ls(&rows, now_s())
        );
    }
    Ok(())
}

fn switch(paths: &Paths, run: String, account: String, now: bool) {
    use fleet_orchestrator::protocol::{SwitchParams, SwitchView};
    // `--now` relaunches, which opens a tab
    let v: SwitchView = call_or_exit(
        &mut connect_long(paths),
        "switch",
        &SwitchParams {
            run,
            account,
            now,
            project: cwd_project(),
        },
    );
    if v.pending {
        println!("switch pending: {} -> {} (waits for idle)", v.run, v.to);
    } else {
        println!("switched: {} -> {} ({})", v.run, v.to, v.mode);
    }
}

fn setup_rex(paths: &Paths, remove: bool) {
    use fleet_orchestrator::palette::rex;
    let dir = &paths.rex_config_dir;
    if remove {
        match rex::uninstall(dir) {
            Ok(true) => println!(
                "removed fleet actions from {} (init.lua was empty, deleted)",
                dir.display()
            ),
            Ok(false) => println!("removed fleet actions from {}", dir.display()),
            Err(e) => fail(&format!("cannot update {}: {e}", dir.display())),
        }
        return;
    }
    let lua = rex::render_current(&paths.fleet_bin, env!("CARGO_PKG_VERSION"));
    match rex::install(dir, &lua) {
        Ok(r) if !r.fleet_lua_written && !r.init_lua_changed => {
            println!("fleet actions already current in {}", dir.display())
        }
        Ok(_) => println!(
            "installed fleet actions in {} (run `rex config reload`)",
            dir.display()
        ),
        Err(e) => fail(&format!("cannot write {}: {e}", dir.display())),
    }
}

/// Exit 1 when any file is refused.
fn setup_personas(
    paths: &Paths,
    opts: fleet_orchestrator::persona::SetupOpts,
) -> anyhow::Result<()> {
    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let mut refused = false;
    for l in fleet_orchestrator::persona::setup(&cfg, paths, opts)? {
        println!(
            "{} {}: {} {}",
            l.runtime.as_str(),
            l.name,
            l.action.as_str(),
            l.path.display()
        );
        if let Some(toml) = &l.config {
            println!(
                "add to {}:\n{toml}",
                paths.config_dir.join("config.toml").display()
            );
        }
        refused |= l.action.is_refused();
    }
    if refused {
        std::process::exit(1);
    }
    Ok(())
}

/// Exit 1 when any check fails.
fn seed(paths: &Paths, rebuild: bool) -> anyhow::Result<()> {
    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let paths = paths.clone().with_oc_kit(&cfg.opencode.kit_dir);
    let db = fleet_orchestrator::opencode::seed_db_path(&paths);
    if !rebuild && db.is_file() {
        println!("{}", db.display());
        return Ok(());
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let oc_bin =
        fleet_orchestrator::opencode::resolve_opencode(&paths.opencode_bin, &paths.home, &|k| {
            std::env::var_os(k)
        })?;
    let made = rt.block_on(fleet_orchestrator::opencode::rebuild_seed(
        &paths,
        &oc_bin,
        cfg.opencode.seed_timeout,
    ))?;
    println!("{}", made.display());
    Ok(())
}

fn doctor(paths: &Paths) {
    let list = fleet_orchestrator::doctor::run_checks(paths, &|k| std::env::var(k).ok());
    for c in &list {
        println!("{c}");
    }
    if fleet_orchestrator::doctor::any_miss(&list) {
        std::process::exit(1);
    }
}

fn hosts(paths: &Paths, cmd: HostsCmd) -> anyhow::Result<()> {
    use fleet_orchestrator::config::{self, HostCfg, HostRole, HubRole};
    use fleet_orchestrator::hosts::{HostName, HostView};
    use fleet_orchestrator::remote::{self, RemoteHost, bootstrap};

    let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
    let coordinator = cfg.link_role() == Some(HubRole::Coordinator);
    let workers: Vec<&HostCfg> = cfg
        .hosts
        .iter()
        .filter(|h| h.role == HostRole::Worker)
        .collect();
    let remote = |h: &HostCfg| RemoteHost::new(h, &paths.rex_bin);
    let worker = |name: &str| -> &HostCfg {
        workers
            .iter()
            .copied()
            .find(|h| h.name == name)
            .unwrap_or_else(|| fail(&unknown_host(name, "worker host", &workers)))
    };
    let need_hub = || {
        if !coordinator {
            fail("this needs machine.mode = \"hub\" and hub.role = \"coordinator\"");
        }
    };
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    };
    match cmd {
        HostsCmd::Ls { json } => {
            let mut views: Vec<HostView> = if coordinator {
                call_or_exit(
                    &mut connect_or_exit(paths),
                    "hosts.ls",
                    &serde_json::json!({}),
                )
            } else {
                Vec::new()
            };
            views.extend(
                cfg.hosts
                    .iter()
                    .filter(|h| h.role == HostRole::Exec)
                    .map(exec_view),
            );
            if json {
                println!("{}", serde_json::to_string(&views)?);
            } else {
                print_hosts(&views);
            }
        }
        HostsCmd::Drain { ref name } | HostsCmd::Undrain { ref name } => {
            need_hub();
            let name = worker(name).name.clone();
            let method = match cmd {
                HostsCmd::Drain { .. } => "hosts.drain",
                _ => "hosts.undrain",
            };
            let _: serde_json::Value = call_or_exit(
                &mut connect_or_exit(paths),
                method,
                &HostName { name: name.clone() },
            );
            println!("{name}: {}", &method["hosts.".len()..]);
        }
        HostsCmd::Doctor { name } => {
            let all: Vec<&HostCfg> = cfg.hosts.iter().collect();
            let h = cfg
                .host(&name)
                .unwrap_or_else(|| fail(&unknown_host(&name, "host", &all)));
            let repo = fleet_orchestrator::vm::current_project().map(|p| p.root);
            let worker_of_this_hub = coordinator && h.role == HostRole::Worker;
            // doctor changes nothing: it names the command that opens a missing session
            let fix = if worker_of_this_hub {
                format!("run `fleet hosts bootstrap {name}`")
            } else {
                format!(
                    "run `fleet vm doctor --host {name}` outside a project whose `requires` \
                     excludes {name}"
                )
            };
            let host = remote(h).reporting_only(fix).within(doctor_limit());
            let checks =
                remote::doctor::doctor(&host, h, repo.as_deref(), cfg.capacity.min_disk_gb);
            let mut bad = false;
            for c in &checks {
                // text from the host
                println!("{}", printable(&c.to_string()));
                bad |= !c.ok;
            }
            if worker_of_this_hub {
                println!("as fleetd on {name} sees it:");
                let reply = connect_long(paths).call::<_, Vec<remote::doctor::Check>>(
                    "hosts.doctor",
                    &HostName { name: name.clone() },
                );
                match reply {
                    Ok(checks) => {
                        for c in &checks {
                            // text from the host
                            println!("{}", printable(&c.to_string()));
                            bad |= !c.ok;
                        }
                    }
                    Err(e) => {
                        println!("FAIL link {}", printable(&e.to_string()));
                        bad = true;
                    }
                }
            }
            if bad {
                std::process::exit(1);
            }
        }
        HostsCmd::Bootstrap {
            name,
            yes,
            allow_downgrade,
        } => {
            need_hub();
            let h = worker(&name);
            let host = remote(h);
            // works without a running fleetd: the version pinned on the host counts then
            let reported = Client::connect(paths)
                .ok()
                .and_then(|mut c| {
                    c.call::<_, Vec<HostView>>("hosts.ls", &serde_json::json!({}))
                        .ok()
                })
                .and_then(|views| views.into_iter().find(|v| v.name == name))
                .and_then(|v| v.version);
            runtime()?.block_on(async {
                let addr =
                    bootstrap::hub_addr(&cfg, &fleet_orchestrator::link::tailnet::TailscaleCli)
                        .await?;
                let limits = bootstrap::Limits::current();
                let version = env!("CARGO_PKG_VERSION");
                let plan = bootstrap::plan(
                    &host,
                    h,
                    &addr,
                    version,
                    reported,
                    allow_downgrade,
                    &limits,
                )
                .await?;
                let diff = plan.diff();
                if diff.is_empty() {
                    println!("{name}: no changes to the config files");
                } else {
                    print!("{diff}");
                }
                for note in plan.notes() {
                    println!("{}", printable(note));
                }
                println!(
                    "{name}: this runs `mise install` for fleet, applies the fleetd service and will \
                     restart fleetd"
                );
                if !yes && !confirmed(&name)? {
                    fail("nothing done");
                }
                // a closed stdout must not stop it half way, or skip the rollback
                let mut out = stdout_pipe::Discard(std::io::stdout());
                bootstrap::apply(&host, &plan, &limits, &mut out).await?;
                anyhow::Ok(())
            })?;
            println!(
                "{name}: make the 1Password item {} readable by `op` on that host",
                h.key_ref.as_deref().unwrap_or_default()
            );
        }
        HostsCmd::Upgrade {
            names,
            to,
            allow_downgrade,
        } => {
            let version = to.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
            bootstrap::check_version(&version)?;
            need_hub();
            let chosen: Vec<RemoteHost> = if names.is_empty() {
                workers.iter().map(|h| remote(h)).collect()
            } else {
                names.iter().map(|n| remote(worker(n))).collect()
            };
            let mut client = connect_or_exit(paths);
            let view = |name: &str| {
                let views: Vec<HostView> = client
                    .call("hosts.ls", &serde_json::json!({}))
                    .map_err(|e| fleet_orchestrator::Error::Other(e.to_string()))?;
                Ok(views.into_iter().find(|v| v.name == name))
            };
            runtime()?.block_on(bootstrap::upgrade(
                &chosen,
                &version,
                allow_downgrade,
                &bootstrap::Limits::current(),
                view,
                &mut stdout_pipe::Discard(std::io::stdout()),
            ))?;
        }
    }
    Ok(())
}

fn unknown_host(name: &str, what: &str, known: &[&fleet_orchestrator::config::HostCfg]) -> String {
    let names: Vec<&str> = known.iter().map(|h| h.name.as_str()).collect();
    let names = if names.is_empty() {
        "none".to_owned()
    } else {
        names.join(", ")
    };
    format!("unknown {what} {name} (known: {names})")
}

/// Ask on the terminal; without one, refuse.
fn confirmed(name: &str) -> anyhow::Result<bool> {
    use std::io::{IsTerminal, Write};
    if !std::io::stdin().is_terminal() {
        fail("not a terminal: nothing done; pass --yes to go ahead");
    }
    print!("go ahead on {name}? [y/N] ");
    stdout_pipe::Stdout.flush()?;
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    Ok(matches!(line.trim(), "y" | "Y" | "yes"))
}

fn exec_view(h: &fleet_orchestrator::config::HostCfg) -> fleet_orchestrator::hosts::HostView {
    fleet_orchestrator::hosts::HostView {
        name: h.name.clone(),
        role: "exec".into(),
        state: "-".into(),
        draining: false,
        detail: None,
        runs: 0,
        open_runs: 0,
        max_runs: h.max_runs.unwrap_or(h.slots),
        free_gb: None,
        disk_free_gb: None,
        op: None,
        accounts: Vec::new(),
        runtimes: Vec::new(),
        version: None,
        link: None,
        strand_notified_at: None,
        last_beat_age_s: None,
    }
}

/// The time `hosts doctor` gives all the Rex checks of one host.
fn doctor_limit() -> std::time::Duration {
    #[cfg(feature = "test-hooks")]
    if let Some(ms) = std::env::var("FLEET_TEST_DOCTOR_LIMIT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return std::time::Duration::from_millis(ms);
    }
    std::time::Duration::from_secs(30)
}

/// Text a host sent, safe to print.
fn printable(s: &str) -> String {
    s.chars().filter(|c| !c.is_control()).collect()
}

fn print_hosts(views: &[fleet_orchestrator::hosts::HostView]) {
    let dash = || "-".to_owned();
    let mut rows = vec![
        [
            "NAME", "ROLE", "STATE", "RUNS", "FREE", "OP", "VERSION", "BEAT",
        ]
        .map(str::to_owned),
    ];
    for v in views {
        let draining = if v.draining { " (draining)" } else { "" };
        rows.push([
            v.name.clone(),
            v.role.clone(),
            format!("{}{draining}", v.state),
            format!("{}/{}", v.runs, v.max_runs),
            v.free_gb.map_or_else(dash, |g| format!("{g:.1}G")),
            v.op.clone().unwrap_or_else(dash),
            v.version.as_deref().map_or_else(dash, printable),
            v.last_beat_age_s.map_or_else(dash, |s| format!("{s}s")),
        ]);
    }
    let width = |i: usize| rows.iter().map(|r| r[i].chars().count()).max().unwrap_or(0);
    let widths: Vec<usize> = (0..8).map(width).collect();
    for r in &rows {
        let line: String = r
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}  "))
            .collect();
        println!("{}", line.trim_end());
    }
}

/// The run of `ticket` in the project of the current directory.
fn run_ref(ticket: &str) -> RunRef {
    let project = std::env::current_dir()
        .map_err(|e| e.to_string())
        .and_then(|d| fleet_orchestrator::project::resolve(&d, &[]).map_err(|e| e.to_string()))
        .unwrap_or_else(|e| fail(&e));
    RunRef {
        project: project.name,
        ticket: ticket.to_owned(),
        kind: RunKind::Work,
    }
}

/// Operator commands may open tabs: allow far longer than the default 2 s.
fn connect_long(paths: &Paths) -> Client {
    connect_or_exit(paths).with_timeout(std::time::Duration::from_secs(60))
}

fn call_or_exit<P: serde::Serialize, R: serde::de::DeserializeOwned>(
    c: &mut Client,
    method: &str,
    params: &P,
) -> R {
    match c.call(method, params) {
        Ok(v) => v,
        Err(ClientError::Rpc(e)) => fail(&e.message),
        Err(e) => fail(&e.to_string()),
    }
}

/// `get` through fleetd; with fleetd down, read the database directly (read-only commands
/// never need the daemon).
fn get_run(paths: &Paths, ticket: &str) -> RunView {
    get_run_by_ref(paths, run_ref(ticket))
}

fn get_run_by_ref(paths: &Paths, r: RunRef) -> RunView {
    match connect_upgrading(paths) {
        Ok(mut c) => call_or_exit(&mut c, "get", &r),
        Err(ConnectError::Down | ConnectError::Other(_)) => get_run_offline(paths, &r),
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    }
}

fn get_run_offline(paths: &Paths, r: &RunRef) -> RunView {
    if !paths.db_path.exists() {
        fail(&format!("no run {}", r.ticket));
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    let found = rt.block_on(async {
        let store = TursoStore::open_read_only(&paths.db_path).await?;
        let Some(run) = store.find_run(&r.project, &r.ticket, r.kind).await? else {
            return Ok(None);
        };
        fleet_orchestrator::park::view(&store, run).await.map(Some)
    });
    match found {
        Ok(Some(v)) => v,
        Ok(None) => fail(&format!("no run {}", r.ticket)),
        Err(_) => fail("fleetd is starting, retry"),
    }
}

/// Adopt through the daemon; `None` when fleetd is not running.
fn adopt_project(paths: &Paths, project: &Project) -> anyhow::Result<Option<AdoptReport>> {
    let mut client = match connect_upgrading(paths) {
        Ok(c) => c,
        Err(ConnectError::Down) => return Ok(None),
        Err(e) => fail(&e.to_string()),
    };
    let report: AdoptReport = client.call(
        "adopt",
        &AdoptParams {
            project_root: project.root.to_string_lossy().into_owned(),
            bash_home: Some(paths.bash_home.display().to_string()),
        },
    )?;
    Ok(Some(report))
}

fn print_adopted(report: &AdoptReport) {
    match report.bash_watch_stopped {
        Some(pid) => println!("adopted {} (stopped bash watch {pid})", report.project),
        None => println!("adopted {}", report.project),
    }
}

fn personal_layer(paths: &Paths, project: &str) -> PathBuf {
    paths
        .config_dir
        .join("projects")
        .join(format!("{project}.toml"))
}

/// `init k=v ...`: fold the keys into the personal layer and print its path and content.
fn init_keys_cmd(
    paths: &Paths,
    backend: Option<String>,
    kvs: Vec<String>,
    dry_run: bool,
) -> anyhow::Result<()> {
    use fleet_orchestrator::init;
    let mut pairs = Vec::new();
    if let Some(b) = backend {
        pairs.push(("backend".to_string(), b));
    }
    for kv in &kvs {
        let Some((k, v)) = kv.split_once('=') else {
            eprintln!("init arguments are key=value, got {kv:?}");
            std::process::exit(2);
        };
        pairs.push((k.to_string(), v.to_string()));
    }
    // validate before anything is read or written
    if let Err(e) = init::keys_to_table(&pairs) {
        eprintln!("{e}");
        std::process::exit(2);
    }
    let cwd = std::env::current_dir()?;
    let project = project::resolve(&cwd, &[])?;
    let in_repo = project.root.join(".fleet.toml");
    if in_repo.exists() {
        fail(&format!(
            "{} exists, so the personal layer would be ignored: not written",
            in_repo.display()
        ));
    }
    let file = personal_layer(paths, &project.name);
    let text = match std::fs::read_to_string(&file) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(anyhow::anyhow!("{}: {e}", file.display())),
    };
    let mut doc = init::parse_doc(&text).map_err(|e| anyhow::anyhow!("{}: {e}", file.display()))?;
    if let Some(old) = init::personal_backend(&doc)
        && let Some((_, new)) = pairs.iter().rev().find(|(k, _)| k == "backend")
        && *new != old
    {
        fail(&format!(
            "fleet: personal tracker already set to {old}; edit {} or run init without keys",
            file.display()
        ));
    }
    let (oc_model, default_rt) = config::load(paths, Some(&project), &toml::Table::new())
        .map(|(c, _)| (c.opencode.default_model, c.defaults.runtime))
        .unwrap_or_default();
    if let Err(e) = init::apply_keys(&mut doc, &pairs, &oc_model, &default_rt) {
        eprintln!("{e}");
        std::process::exit(2);
    }
    if !dry_run {
        init::write_doc(&file, &doc)?;
    }
    println!("{}", file.display());
    print!("{doc}");
    Ok(())
}

fn init_cmd(
    paths: &Paths,
    backend: Option<String>,
    kvs: Vec<String>,
    dry_run: bool,
) -> anyhow::Result<()> {
    use std::io::Write as _;
    if !kvs.is_empty() {
        return init_keys_cmd(paths, backend, kvs, dry_run);
    }
    use fleet_orchestrator::config::TrackerBackend;
    use fleet_orchestrator::init;
    let cwd = std::env::current_dir()?;
    let project = project::resolve(&cwd, &[])?;
    let in_repo = project.root.join(".fleet.toml");
    let personal = paths
        .config_dir
        .join("projects")
        .join(format!("{}.toml", project.name));
    if let Some(f) = init::existing_tracker(&[&in_repo, &personal])? {
        fail(&format!("tracker already configured in {f}"));
    }
    let (cfg, _) = config::load(paths, Some(&project), &toml::Table::new())?;
    let rt = tokio::runtime::Runtime::new()?;
    let plan = rt.block_on(async {
        if let Some(b) = backend {
            let b = match b.as_str() {
                "local" => TrackerBackend::Local,
                "github" => TrackerBackend::Github,
                "jira" => TrackerBackend::Jira,
                _ => TrackerBackend::Linear,
            };
            return Ok::<_, anyhow::Error>(init::InitPlan {
                backend: b,
                rule: None,
                keys: init::keys_for(b, None),
                reason: "--backend".into(),
            });
        }
        let needs_forge = cfg.orgs.values().any(|r| r.if_public.is_some());
        let forge = if needs_forge {
            let src = fleet_orchestrator::secrets::OpCli::from_env();
            let api = std::env::var("FLEET_GITHUB_API").ok();
            fleet_orchestrator::secrets::github_token(&src, cfg.github.token.as_deref())
                .ok()
                .and_then(|t| fleet_orchestrator::forge::GithubForge::new(api.as_deref(), &t).ok())
        } else {
            None
        };
        let f = forge
            .as_ref()
            .map(|f| f as &dyn fleet_orchestrator::forge::Forge);
        Ok(init::resolve(&cfg, &project.root, f).await?)
    })?;
    // the write is still to come: these lines must not stop the command
    let mut out = stdout_pipe::Discard(std::io::stdout());
    let rule = plan.rule.as_deref().unwrap_or("default");
    writeln!(
        out,
        "tracker {} (rule {rule}) -> {}",
        plan.backend.as_str(),
        if in_repo.exists() {
            &in_repo
        } else {
            &personal
        }
        .display()
    )?;
    writeln!(out, "{}", plan.reason)?;
    if in_repo.exists() {
        // the personal layer is ignored when .fleet.toml exists, and init never writes the repo
        let mut wrap = toml::Table::new();
        wrap.insert("tracker".into(), toml::Value::Table(plan.keys.clone()));
        writeln!(
            out,
            "add this to {}:\n{}",
            in_repo.display(),
            toml::to_string(&wrap)?
        )?;
        if dry_run {
            return Ok(());
        }
        fail(&format!(
            "{} exists, so the personal layer would be ignored: not written",
            in_repo.display()
        ));
    }
    if dry_run {
        return Ok(());
    }
    init::write_personal(&personal, &plan.keys)?;
    match adopt_project(paths, &project)? {
        Some(report) => print_adopted(&report),
        None => println!("fleetd is not running: run `fleet adopt` once it is"),
    }
    Ok(())
}

fn fail(msg: &str) -> ! {
    eprintln!("{msg}");
    std::process::exit(1);
}

fn connect_or_exit(paths: &Paths) -> Client {
    match connect_upgrading(paths) {
        Ok(c) => c,
        Err(ConnectError::Down) => fail(NOT_RUNNING),
        Err(ConnectError::VersionMismatch { .. }) => {
            fail(&fleet_orchestrator::hints::restart_fleetd())
        }
        Err(e) => fail(&e.to_string()),
    }
}

fn connect_raw_or_exit(paths: &Paths) -> Client {
    match Client::connect_raw(paths) {
        Ok(c) => c,
        Err(ConnectError::Down) => fail(NOT_RUNNING),
        Err(e) => fail(&e.to_string()),
    }
}

fn capacity(json: bool) -> anyhow::Result<()> {
    println!("{}", capacity_render(json, false)?);
    Ok(())
}

/// What `capacity` prints: the JSON object (with `hosts`, null when fleetd is down) or the text.
///
/// `lenient` treats a broken socket like a stopped fleetd (read the file) instead of exiting.
fn capacity_render(json: bool, lenient: bool) -> anyhow::Result<String> {
    use fleet_orchestrator::probe::LastNetSampler;
    let paths = paths_from_env();
    let (cfg, _) = fleet_orchestrator::config::load(&paths, None, &toml::Table::new())?;
    let disk = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    // Only fleetd opens the database while it runs: ask it first, read the file only when it is down.
    let mut hosts = None;
    // only fleetd can tell: it asks Rex which review workers are still alive
    let mut idle_review = 0;
    // and only fleetd's reply says why it holds all spawns
    let mut hold = None;
    let live = match connect_upgrading(&paths) {
        Ok(mut c) => {
            let reply: fleet_orchestrator::protocol::CapacityReply =
                c.call("capacity", &serde_json::json!({}))?;
            hosts = Some(reply.hosts);
            idle_review = reply.capacity.idle_review;
            hold = reply.capacity.hold;
            (
                (reply.capacity.live, reply.capacity.light_live),
                reply.capacity.remote_live,
            )
        }
        Err(ConnectError::Down) => capacity_live_offline(&paths)?,
        Err(ConnectError::Other(_)) if lenient => capacity_live_offline(&paths)?,
        Err(e @ (ConnectError::VersionMismatch { .. } | ConnectError::Other(_))) => {
            fail(&e.to_string())
        }
    };
    let out = fleet_orchestrator::capacity::cli_output_power(
        // the capacity view shows no network state: never wait for `route` here
        &LastNetSampler,
        &cfg.capacity,
        Some(&cfg.power),
        &disk,
        live.0,
        live.1,
        idle_review,
        hold.as_deref(),
        json,
    )?;
    if json {
        // `hosts` is null when fleetd is down: a consumer can tell that from no hosts
        let mut v: serde_json::Value = serde_json::from_str(&out)?;
        v["hosts"] = serde_json::to_value(&hosts)?;
        return Ok(v.to_string());
    }
    let mut text = out;
    match &hosts {
        Some(hs) => {
            for h in hs {
                text.push('\n');
                text.push_str(&fleet_orchestrator::capacity::render_host(h));
            }
        }
        None => text.push_str("\nhosts: fleetd not running"),
    }
    Ok(text)
}

fn now_s() -> i64 {
    jiff::Timestamp::now().as_second()
}

fn open_ro(paths: &Paths) -> Option<(tokio::runtime::Runtime, TursoStore)> {
    if !paths.db_path.exists() {
        return None;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    match rt.block_on(TursoStore::open_read_only(&paths.db_path)) {
        Ok(s) => Some((rt, s)),
        Err(_) => fail("fleetd is starting, retry"),
    }
}

fn top(paths: &Paths, all: bool, json: bool, scope: Scope) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{TopParams, TopReply};
    let reply: TopReply = match connect_upgrading(paths) {
        Ok(mut c) => {
            require_scope(&c, &scope);
            call_or_exit(&mut c, "top", &TopParams { all })
        }
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            eprintln!("{DOWN_NOTICE}");
            match open_ro(paths) {
                Some((rt, s)) => rt
                    .block_on(fleet_orchestrator::top::build(&s, &|_| false, now_s(), all))
                    .unwrap_or_else(|_| fail("fleetd is starting, retry")),
                None => TopReply::default(),
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    };
    let reply = fleet_orchestrator::top::scoped(reply, &scope);
    let now = now_s();
    if json {
        let cap: serde_json::Value = serde_json::from_str(&capacity_render(true, true)?)?;
        println!("{}", fleet_orchestrator::top::to_json(&reply, cap, now));
    } else {
        let text = capacity_render(false, true)?;
        let line = text.lines().next().unwrap_or("");
        print!("{}", fleet_orchestrator::top::render(&reply, line, now));
    }
    Ok(())
}

fn health(paths: &Paths, json: bool) -> anyhow::Result<()> {
    let mut c = match connect_upgrading(paths) {
        Ok(c) => c,
        Err(ConnectError::Down) => fail(NOT_RUNNING),
        Err(e) => fail(&e.to_string()),
    };
    let reply: fleet_orchestrator::protocol::HealthReply =
        call_or_exit(&mut c, "health", &serde_json::json!({}));
    if json {
        println!("{}", serde_json::to_string(&reply)?);
    } else {
        print!("{}", fleet_orchestrator::health::render(&reply));
    }
    Ok(())
}

fn stats(
    paths: &Paths,
    all_projects: bool,
    since: Option<String>,
    by: StatsBy,
    json: bool,
) -> anyhow::Result<()> {
    use fleet_orchestrator::stats::{By, StatsGroup, compute_by, render_by};
    let by_account = by == StatsBy::Account;
    let by = By::from_account_flag(by_account);
    let project = if all_projects {
        None
    } else {
        let cwd = std::env::current_dir()?;
        match project::resolve(&cwd, &[]) {
            Ok(p) => Some(p.name),
            Err(_) => fail("not in a project; use --all-projects"),
        }
    };
    let since = since.map(|d| {
        d.parse::<jiff::civil::Date>()
            .ok()
            .and_then(|d| {
                d.at(0, 0, 0, 0)
                    .to_zoned_datetime(jiff::tz::TimeZone::system())
                    .ok()
            })
            .map(|z| z.timestamp().as_second())
            .unwrap_or_else(|| fail("--since takes a date like 2026-01-31"))
    });
    let params = fleet_orchestrator::protocol::StatsParams {
        project,
        since,
        by_account,
    };
    let groups: Vec<StatsGroup> = match connect_upgrading(paths) {
        Ok(mut c) => call_or_exit(&mut c, "stats", &params),
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            eprintln!("{DOWN_NOTICE}");
            match open_ro(paths) {
                Some((rt, s)) => {
                    let outs = rt
                        .block_on(s.list_outcomes_since(params.project.as_deref(), params.since))
                        .unwrap_or_else(|_| fail("fleetd is starting, retry"));
                    let mut groups = compute_by(&outs, by);
                    if by_account {
                        let (cfg, _) = config::load(paths, None, &toml::Table::new())?;
                        let source = read_cswap(&cfg)?;
                        let pcts = fleet_orchestrator::accounts::cswap_pcts(&cfg, &source);
                        fleet_orchestrator::stats::add_cswap_pct(&mut groups, &pcts);
                    }
                    groups
                }
                None => Vec::new(),
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    };
    if json {
        println!("{}", serde_json::to_string(&groups)?);
    } else {
        print!("{}", render_by(&groups, by));
    }
    Ok(())
}

#[derive(Subcommand)]
enum AutoStartCmd {
    /// Run one pass now (every adopted project, or one).
    Run {
        #[arg(long)]
        project: Option<String>,
        /// Print what would start; start nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

fn auto_start_run(project: Option<String>, dry_run: bool) -> anyhow::Result<()> {
    use fleet_orchestrator::autostart::AutoReport;
    use fleet_orchestrator::protocol::AutoStartRunParams;
    let paths = paths_from_env();
    let mut c = match connect_upgrading(&paths) {
        Ok(c) => c,
        Err(ConnectError::Down) => fail(NOT_RUNNING),
        Err(e) => fail(&e.to_string()),
    };
    // a pass opens the tracker and may wait on 1Password: fleetd answers when it is done
    c.clear_read_timeout();
    let rep: AutoReport = c.call("auto_start.run", &AutoStartRunParams { project, dry_run })?;
    for w in &rep.would {
        println!("would start {w}");
    }
    // report lines are `AUTO-<KIND> <id> :: <title>`
    let id = |l: &str| l.split_whitespace().nth(1).unwrap_or("").to_string();
    for l in &rep.started {
        println!("started {}", id(l));
    }
    for l in &rep.queued {
        println!("queued {}", id(l));
    }
    for (t, e) in &rep.failed {
        println!("failed {t}: {e}");
    }
    if let Some(why) = &rep.skipped_reason {
        println!("skipped: {why}");
    }
    Ok(())
}

fn manage(
    paths: &Paths,
    dir: Option<PathBuf>,
    session: Option<String>,
    all: bool,
    name: Option<String>,
) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{LinesReply, ManageParams};
    let project_root = if all {
        None
    } else {
        let dir = match dir {
            Some(d) => d,
            None => std::env::current_dir()?,
        };
        Some(std::path::absolute(dir)?.display().to_string())
    };
    let mut c = connect_or_exit(paths);
    require_names(&c, name.as_deref());
    // the daemon asks Rex for a window: it answers when that is done
    c.clear_read_timeout();
    let reply: LinesReply = call_or_exit(
        &mut c,
        "manage",
        &ManageParams {
            project_root,
            session,
            all,
            name,
        },
    );
    for l in reply.lines {
        println!("{l}");
    }
    Ok(())
}

fn handover(paths: &Paths, ticket: &str, to: &str) {
    use fleet_orchestrator::protocol::{HandoverParams, HandoverReply};
    let to = checked_name(manager::parse(to));
    let mut c = connect_long(paths);
    require_names(&c, to.as_deref());
    let params = HandoverParams {
        run: run_ref(ticket),
        to: to.clone(),
    };
    let r: HandoverReply = call_or_exit(&mut c, "handover", &params);
    let to = manager::label(to.as_deref());
    if r.moved == 0 {
        println!("{ticket} already belongs to {to}");
    } else {
        let from = manager::label(r.from.as_deref());
        println!("{ticket} moved from {from} to {to}");
    }
}

fn drain(paths: &Paths, project: Option<String>) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{DrainParams, DrainReply};
    let mut c = connect_or_exit(paths);
    // a pass starts runs: fleetd answers when it is done
    c.clear_read_timeout();
    let r: DrainReply = call_or_exit(&mut c, "drain", &DrainParams { project });
    for t in &r.started {
        println!("started {t}");
    }
    for t in &r.failed {
        println!("failed {t}");
    }
    for t in &r.queued {
        println!("queued {t}");
    }
    if r.started.is_empty() && r.failed.is_empty() && r.queued.is_empty() {
        println!("nothing queued");
    }
    Ok(())
}

fn prune(paths: &Paths, days: Option<u32>, dry_run: bool) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{LinesReply, PruneParams};
    let mut c = connect_or_exit(paths);
    c.clear_read_timeout();
    let r: LinesReply = call_or_exit(&mut c, "prune", &PruneParams { days, dry_run });
    for l in &r.lines {
        println!("{l}");
    }
    if r.lines.is_empty() {
        println!("nothing to archive");
    }
    Ok(())
}

fn janitor(dry_run: bool, force: bool) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{JanitorParams, JanitorReply};
    let paths = paths_from_env();
    let reply: JanitorReply = match connect_upgrading(&paths) {
        Ok(mut c) => {
            // A run walks and deletes gigabytes; fleetd answers when it is done.
            c.clear_read_timeout();
            c.call("janitor", &JanitorParams { dry_run, force })?
        }
        Err(ConnectError::Down | ConnectError::Other(_)) if dry_run => {
            janitor_offline(&paths, force)?
        }
        Err(ConnectError::Down) => fail(NOT_RUNNING),
        Err(e) => fail(&e.to_string()),
    };
    let verb = if dry_run { "would remove" } else { "removed" };
    for a in &reply.actions {
        println!("{verb} {a}");
    }
    for f in &reply.failed {
        println!("failed {f}");
    }
    for s in &reply.skipped {
        println!("skipped {s}");
    }
    if !reply.note.is_empty() {
        println!("{}", reply.note);
    }
    println!(
        "freed {:.1} GB, free now {:.1} GB",
        reply.freed_gb, reply.free_gb_after
    );
    Ok(())
}

/// A dry run with fleetd down: plan against a read-only view of the database.
fn janitor_offline(
    paths: &Paths,
    force: bool,
) -> anyhow::Result<fleet_orchestrator::protocol::JanitorReply> {
    let (cfg, _) = fleet_orchestrator::config::load(paths, None, &toml::Table::new())?;
    let free = fleet_orchestrator::probe::disk_free_gb(&paths.state_dir).unwrap_or(f64::MAX);
    if !force && free >= cfg.janitor.free_gb_min {
        return Ok(fleet_orchestrator::protocol::JanitorReply {
            free_gb_after: free,
            note: "disk above threshold, use --force to run anyway".into(),
            ..Default::default()
        });
    }
    if !paths.db_path.exists() {
        eprintln!("{DOWN_NOTICE}");
        return Ok(fleet_orchestrator::protocol::JanitorReply {
            free_gb_after: free,
            ..Default::default()
        });
    }
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    let store = match rt.block_on(TursoStore::open_read_only(&paths.db_path)) {
        Ok(s) => s,
        Err(_) => fail("fleetd is starting, retry"),
    };
    Ok(rt.block_on(fleet_orchestrator::janitor::preview(
        &store,
        &cfg.janitor,
        paths,
        free,
    ))?)
}

/// Live workers from the database file, read-only; only used with fleetd down.
fn capacity_live_offline(paths: &Paths) -> anyhow::Result<((u32, u32), u32)> {
    if !paths.db_path.exists() {
        return Ok(((0, 0), 0));
    }
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    let open = rt.block_on(async {
        TursoStore::open_read_only(&paths.db_path)
            .await?
            .list_runs(RunFilter {
                open_only: true,
                ..Default::default()
            })
            .await
    });
    match open {
        Ok(open) => Ok((
            fleet_orchestrator::queue::live_counts(&open),
            fleet_orchestrator::queue::remote_live(&open),
        )),
        Err(_) => fail("fleetd is starting, retry"),
    }
}

fn worker_env() -> WorkerEnv {
    WorkerEnv::from_lookup(|k| std::env::var(k).ok()).unwrap_or_else(|msg| {
        eprintln!("fleet: {msg}");
        std::process::exit(1);
    })
}

/// The text of `ops::format_ls`, so the exec tag (`remote:vm`) and `stalled` show, with the host
/// of a placed run.
fn print_rows(views: &[RunView]) {
    let mut views = views.to_vec();
    fleet_orchestrator::hosts::mark_hosts(&mut views);
    print!(
        "{}",
        fleet_orchestrator::ops::format_ls(&views, jiff::Timestamp::now().as_second())
    );
}

fn ls(
    paths: &Paths,
    project: Option<String>,
    all: bool,
    json: bool,
    scope: Scope,
) -> anyhow::Result<()> {
    match connect_upgrading(paths) {
        Ok(mut c) => {
            require_scope(&c, &scope);
            let mut rows: Vec<RunView> = c.call("ls", &ListParams { project, all })?;
            rows.retain(|r| scope.admits(r.manager.as_deref()));
            if json {
                println!("{}", serde_json::to_string(&rows)?);
                return Ok(());
            }
            print_rows(&rows);
            return Ok(());
        }
        Err(ConnectError::Down | ConnectError::Other(_)) => eprintln!("{DOWN_NOTICE}"),
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    }
    // A database that does not exist yet is an empty fleet; any other open failure means fleetd
    // is mid-start (migrating or recovering), so the caller should retry.
    if !paths.db_path.exists() {
        return Ok(());
    }
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    let rows = rt.block_on(async {
        let store = TursoStore::open_read_only(&paths.db_path).await?;
        let runs = store
            .list_runs(RunFilter {
                project,
                open_only: !all,
                ..Default::default()
            })
            .await?;
        let mut views = Vec::with_capacity(runs.len());
        for r in runs {
            views.push(fleet_orchestrator::park::view(&store, r).await?);
        }
        Ok::<_, fleet_orchestrator::Error>(views)
    });
    match rows {
        Ok(mut views) => {
            views.retain(|r| scope.admits(r.manager.as_deref()));
            print_rows(&views);
            Ok(())
        }
        Err(_) => fail("fleetd is starting, retry"),
    }
}

/// `--project` is a directory or a project name. A name without a checkout resolves to a project
/// whose in-repo file does not exist, so only the personal file can apply.
const NO_ROOT: &str = "/nonexistent-fleet-root";

fn resolve_project(arg: Option<String>) -> anyhow::Result<Option<Project>> {
    let cwd = std::env::current_dir()?;
    match arg {
        Some(p) if std::path::Path::new(&p).is_dir() => {
            Ok(Some(project::resolve(std::path::Path::new(&p), &[])?))
        }
        Some(name) => {
            let root = project::resolve(&cwd, &[])
                .ok()
                .filter(|p| p.name == name)
                .map(|p| p.root)
                .unwrap_or_else(|| PathBuf::from(NO_ROOT));
            Ok(Some(Project { name, root }))
        }
        None => Ok(project::resolve(&cwd, &[]).ok()),
    }
}

fn config_cmd(
    paths: &Paths,
    cmd: Option<ConfigCmd>,
    path: bool,
    project: bool,
) -> anyhow::Result<()> {
    let flags = toml::Table::new();
    let Some(cmd) = cmd else {
        if !path && !project {
            eprintln!("usage: config <show|check|path> or config --path or config --project");
            std::process::exit(2);
        }
        let Some(p) = resolve_project(None)? else {
            fail("not inside a project");
        };
        if project {
            println!("{}", p.name);
        }
        if path {
            if p.root.join(".fleet.toml").exists() {
                eprintln!("note: .fleet.toml exists, so the personal layer is ignored");
            }
            println!("{}", personal_layer(paths, &p.name).display());
        }
        return Ok(());
    };
    match cmd {
        ConfigCmd::Show {
            project,
            ticket,
            explain,
        } => {
            let proj = resolve_project(project)?;
            match config::merged_table(paths, proj.as_ref(), &flags) {
                Ok((mut table, warnings)) => {
                    for w in warnings {
                        eprintln!("warning: {w}");
                    }
                    if let Some(id) = &ticket {
                        let Some(proj) = proj.as_ref() else {
                            fail("not inside a project");
                        };
                        let layer = ticket_layer(paths, proj, id);
                        for w in &layer.warnings {
                            eprintln!("warning: {w}");
                        }
                        if let Some(key) = &explain {
                            let lower = config::layers(paths, Some(proj), &flags)
                                .unwrap_or_else(|e| fail(&e.to_string()));
                            let (cfg, _) = config::load(paths, Some(proj), &flags)
                                .unwrap_or_else(|e| fail(&e.to_string()));
                            // run the same `apply` as spawn, then report each layer
                            let applied = fleet_orchestrator::ticket_cfg::apply(
                                &cfg,
                                cfg.exec.level,
                                &layer,
                                id,
                            );
                            let mut lines = fleet_orchestrator::ticket_cfg::explain(
                                &lower,
                                &layer,
                                &toml::Table::new(),
                                key,
                            );
                            let refusal = applied.as_ref().err().map(|e| e.to_string());
                            if let Err(e) = &applied {
                                let refused_key = match e {
                                    fleet_orchestrator::ticket_cfg::TicketCfgError::WidenSecrets {
                                        ..
                                    } => "guards.secrets_allow",
                                    _ => "exec",
                                };
                                if key == refused_key {
                                    mark_refused(&mut lines, e.to_string());
                                }
                            } else if let Ok(a) = &applied {
                                merged_blocks(&mut lines, key, a);
                            }
                            print!("{}", explain_text(key, &lines, refusal.as_deref()));
                            return Ok(());
                        }
                        table.insert("ticket".into(), ticket_table(&layer));
                    }
                    print!("{}", toml::to_string(&mask_secrets(table))?);
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1);
                }
            }
        }
        ConfigCmd::Check { project } => {
            let proj = resolve_project(project)?;
            match config::check(paths, proj.as_ref(), &flags) {
                Ok(warnings) => {
                    for w in warnings {
                        eprintln!("warning: {w}");
                    }
                    println!("ok");
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1);
                }
            }
        }
        ConfigCmd::Path { project } => {
            println!("{}", paths.config_dir.join("config.toml").display());
            if let Some(p) = resolve_project(project)? {
                if p.root != std::path::Path::new(NO_ROOT) {
                    println!("{}", p.root.join(".fleet.toml").display());
                }
                println!(
                    "{}",
                    paths
                        .config_dir
                        .join(format!("projects/{}.toml", p.name))
                        .display()
                );
            }
        }
    }
    Ok(())
}

/// The `fleet:` labels of `id` as a config layer. Exits 1 when they cannot be read.
fn ticket_layer(
    paths: &Paths,
    project: &Project,
    id: &str,
) -> fleet_orchestrator::ticket_cfg::TicketLayer {
    use fleet_orchestrator::protocol::{TicketParams, TicketReply};
    let labels: Vec<String> = match connect_upgrading(paths) {
        Ok(mut c) => {
            let p = TicketParams {
                project_root: project.root.display().to_string(),
                id: Some(id.to_string()),
                ..Default::default()
            };
            match c.call::<_, TicketReply>("ticket.get", &p) {
                Ok(reply) => reply
                    .tickets
                    .into_iter()
                    .next()
                    .map(|t| t.labels)
                    .unwrap_or_default(),
                // like spawn: a ticket missing from the remote tracker may live in the folder
                Err(ClientError::Rpc(e))
                    if e.code == fleet_orchestrator::protocol::ERR_NOT_FOUND =>
                {
                    local_labels(paths, project, id)
                }
                Err(ClientError::Rpc(e)) => fail(&e.message),
                Err(e) => fail(&e.to_string()),
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
        Err(_) => {
            let (cfg, _) = config::load(paths, Some(project), &toml::Table::new())
                .unwrap_or_else(|e| fail(&e.to_string()));
            if cfg.tracker.backend != config::TrackerBackend::Local {
                fail("fleetd is not running; start it to read ticket labels");
            }
            local_labels(paths, project, id)
        }
    };
    fleet_orchestrator::ticket_cfg::parse_labels(id, &labels)
        .unwrap_or_else(|e| fail(&e.to_string()))
}

/// Labels of the ticket file in the project's local ticket folder.
fn local_labels(paths: &Paths, project: &Project, id: &str) -> Vec<String> {
    use fleet_orchestrator::tracker::Tracker;
    let (cfg, _) = config::load(paths, Some(project), &toml::Table::new())
        .unwrap_or_else(|e| fail(&e.to_string()));
    let tracker =
        fleet_orchestrator::tracker::local::LocalTracker::new(project.root.join(&cfg.tracker.dir))
            .with_prefix(&cfg.tracker.prefix);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    match rt.block_on(tracker.get(id)) {
        Ok(t) => t.labels,
        Err(e) => fail(&e.to_string()),
    }
}

/// The ticket layer as a table: the accepted labels by config key.
fn ticket_table(layer: &fleet_orchestrator::ticket_cfg::TicketLayer) -> toml::Value {
    let mut t = toml::Table::new();
    t.insert("id".into(), toml::Value::String(layer.ticket.clone()));
    for (k, v) in &layer.labels {
        t.insert(k.clone(), toml::Value::String(v.clone()));
    }
    toml::Value::Table(t)
}

/// A ticket line that `apply` refuses never wins; the highest layer below it does.
fn mark_refused(lines: &mut [fleet_orchestrator::ticket_cfg::ExplainLine], why: String) {
    for l in lines.iter_mut() {
        if l.layer.starts_with("ticket ") {
            l.wins = false;
            l.note = Some(format!("(refused: {why})"));
        }
    }
    if let Some(i) = lines.iter().rposition(|l| !l.layer.starts_with("ticket ")) {
        for (n, l) in lines.iter_mut().enumerate() {
            l.wins = n == i;
        }
    }
}

/// A block label is added to the project list: show the list `apply` produces.
fn merged_blocks(
    lines: &mut [fleet_orchestrator::ticket_cfg::ExplainLine],
    key: &str,
    applied: &fleet_orchestrator::ticket_cfg::Applied,
) {
    let level = key
        .strip_prefix("guards.exec.")
        .and_then(|r| r.strip_suffix(".block"))
        .and_then(|l| {
            use config::ExecLevel::{Ci, Light, Local, Remote};
            [Local, Remote, Light, Ci]
                .into_iter()
                .find(|x| x.as_str() == l)
        });
    let Some(merged) = level.and_then(|l| applied.guard_block.get(&l)) else {
        return;
    };
    let value = toml::Value::Array(merged.iter().cloned().map(toml::Value::String).collect());
    for l in lines.iter_mut().filter(|l| l.layer.starts_with("ticket ")) {
        l.value = value.to_string();
        l.note = Some("(added to the project list)".into());
    }
}

fn explain_text(
    key: &str,
    lines: &[fleet_orchestrator::ticket_cfg::ExplainLine],
    refusal: Option<&str>,
) -> String {
    if lines.is_empty() {
        return format!("{key} is not set (built-in default none)\n");
    }
    let mut out = String::new();
    for l in lines {
        let mark = if l.wins { "* " } else { "  " };
        out.push_str(&format!("{mark}{}: {}", l.layer, l.value));
        if let Some(n) = &l.note {
            out.push(' ');
            out.push_str(n);
        }
        out.push('\n');
    }
    if let Some(r) = refusal {
        out.push_str(&format!("spawn would be refused: {r}\n"));
    }
    out
}

/// Config validation already rejects a plaintext token; this keeps `show` safe if that changes.
fn mask_secrets(mut table: toml::Table) -> toml::Table {
    if let Some(toml::Value::Table(gh)) = table.get_mut("github")
        && let Some(toml::Value::String(tok)) = gh.get_mut("token")
        && !tok.starts_with("op://")
    {
        *tok = "[redacted]".into();
    }
    table
}

fn read_stdin() -> anyhow::Result<String> {
    let mut s = String::new();
    std::io::stdin().read_to_string(&mut s)?;
    Ok(s)
}

fn ticket_cmd(paths: &Paths, cmd: TicketCmd) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{TicketParams, TicketReply};
    use fleet_orchestrator::ticket_cli as fmt;
    // Read any stdin or file input before connecting, so a bad path fails first.
    let mut p = TicketParams::default();
    let method = match cmd {
        TicketCmd::New {
            title,
            body,
            kind,
            priority,
        } => {
            p.title = Some(title);
            p.body = Some(match body.as_deref() {
                Some("-") => read_stdin()?,
                Some(f) => std::fs::read_to_string(f)
                    .map_err(|e| anyhow::anyhow!("cannot read {f}: {e}"))?,
                None => String::new(),
            });
            p.kind = kind;
            p.priority = priority;
            "ticket.new"
        }
        TicketCmd::Get { id } => {
            p.id = Some(id);
            "ticket.get"
        }
        TicketCmd::List { status } => {
            p.status = status;
            "ticket.list"
        }
        TicketCmd::Comment { id, text } => {
            p.text = Some(if text == "-" { read_stdin()? } else { text });
            p.id = Some(id);
            "ticket.comment"
        }
        TicketCmd::Status { id, status } => {
            p.id = Some(id);
            p.status = Some(status);
            "ticket.status"
        }
        TicketCmd::Ready => "ticket.ready",
    };
    // a tracker write may take seconds; the client bounds each call at 60 s (connect_long)
    let mut client = connect_long(paths);
    let here = std::env::current_dir()?;
    let project = project::resolve(&here, &[])?;
    p.project_root = project.root.display().to_string();
    let reply: TicketReply = call_or_exit(&mut client, method, &p);
    match method {
        "ticket.new" => reply
            .tickets
            .iter()
            .for_each(|t| println!("{}", fmt::new_line(t))),
        "ticket.get" => reply.tickets.iter().for_each(|t| {
            print!("{}", fmt::get_text(t));
            if !t.body.ends_with('\n') {
                println!();
            }
        }),
        "ticket.list" => reply
            .tickets
            .iter()
            .for_each(|t| println!("{}", fmt::list_line(t))),
        "ticket.ready" => reply
            .tickets
            .iter()
            .for_each(|t| println!("{}", fmt::ready_line(t))),
        _ => {
            if let Some(t) = reply.text {
                println!("{t}");
            }
        }
    }
    Ok(())
}

fn tracker_cmd(paths: &Paths, cmd: TrackerCmd) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{
        TrackerStatusParams, TrackerStatusView, TrackerSyncParams, TrackerSyncReply,
    };
    let mut client = connect_long(paths);
    match cmd {
        TrackerCmd::Status { project } => {
            let views: Vec<TrackerStatusView> = call_or_exit(
                &mut client,
                "tracker.status",
                &TrackerStatusParams { project },
            );
            let now = jiff::Timestamp::now().as_second();
            for v in &views {
                println!("{}", fleet_orchestrator::ticket_cli::status_line(v, now));
            }
        }
        TrackerCmd::Sync { project, full } => {
            let r: TrackerSyncReply = call_or_exit(
                &mut client,
                "tracker.sync",
                &TrackerSyncParams { project, full },
            );
            for p in &r.synced {
                println!("synced {p}");
            }
            for (p, why) in &r.skipped {
                println!("skipped {p}: {why}");
            }
        }
    }
    Ok(())
}

// ---- PR review loop ----

/// The project of the current directory, `None` outside one.
fn cwd_project() -> Option<String> {
    std::env::current_dir()
        .ok()
        .and_then(|d| project::resolve(&d, &[]).ok())
        .map(|p| p.name)
}

fn pr_cmd(paths: &Paths, cmd: PrCmd) {
    use fleet_orchestrator::protocol::{PrCommentParams, PrRunParams, PrView};
    let mut c = connect_long(paths);
    match cmd {
        PrCmd::Ls { run, json } => {
            let full = run.is_some();
            let views: Vec<PrView> = call_or_exit(
                &mut c,
                "pr.ls",
                &PrRunParams {
                    run: run.unwrap_or_default(),
                    project: cwd_project(),
                },
            );
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&views).unwrap_or_else(|e| fail(&e.to_string()))
                );
                return;
            }
            for v in &views {
                // one run asked for: its comments in full
                let lines = if full {
                    fleet_orchestrator::prloop::ls_full_lines(v)
                } else {
                    fleet_orchestrator::prloop::ls_lines(v)
                };
                for l in lines {
                    println!("{l}");
                }
            }
        }
        PrCmd::Follow { run, comment_id } => {
            let _: serde_json::Value = call_or_exit(
                &mut c,
                "pr.follow",
                &PrCommentParams {
                    run: run.clone(),
                    comment_id: comment_id.clone(),
                    project: cwd_project(),
                },
            );
            println!("following {comment_id} on {run}");
        }
        PrCmd::Dismiss { run, comment_id } => {
            let _: serde_json::Value = call_or_exit(
                &mut c,
                "pr.dismiss",
                &PrCommentParams {
                    run: run.clone(),
                    comment_id: comment_id.clone(),
                    project: cwd_project(),
                },
            );
            println!("dismissed {comment_id} on {run}");
        }
    }
}

// ---- review queue ----

fn review(paths: &Paths, cmd: ReviewCmd) {
    use fleet_orchestrator::protocol::{ReviewAddParams, ReviewSetParams};
    match cmd {
        ReviewCmd::Add(a) => review_add(paths, a, false),
        ReviewCmd::Fyi(a) => review_add(paths, a, true),
        ReviewCmd::Ls { all, here, view } => review_ls(paths, all, here, view.scope()),
        ReviewCmd::Done { reference, note } => review_set(paths, Some(reference), "done", note),
        ReviewCmd::Yes { reference } => review_set(paths, Some(reference), "yes", None),
        ReviewCmd::No { reference } => review_set(paths, Some(reference), "no", None),
        ReviewCmd::Changes { reference, note } => {
            review_set(paths, Some(reference), "changes", Some(note))
        }
        ReviewCmd::Seen { reference, all } => {
            if all {
                review_set(paths, None, "seen_all", None);
                println!("all FYI marked seen");
            } else {
                review_set(paths, reference, "seen", None);
            }
        }
        ReviewCmd::Reopen { reference, note } => review_set(paths, Some(reference), "reopen", note),
        ReviewCmd::Sync => {
            let mut c = connect_long(paths);
            let r: fleet_orchestrator::protocol::ReviewSyncReply =
                call_or_exit(&mut c, "review.sync", &serde_json::json!({}));
            println!("synced: {} moved", r.moved);
        }
        ReviewCmd::Render => println!("{}", review_render(paths)),
        ReviewCmd::Open => {
            let path = review_render(paths);
            review_open(paths, &path);
        }
    }

    fn review_add(paths: &Paths, a: ReviewAddArgs, fyi: bool) {
        let root = std::env::current_dir()
            .ok()
            .and_then(|d| fleet_orchestrator::project::resolve(&d, &[]).ok())
            .map(|p| p.root.to_string_lossy().into_owned());
        let mut c = connect_long(paths);
        let r: fleet_orchestrator::protocol::ReviewAddReply = call_or_exit(
            &mut c,
            "review.add",
            &ReviewAddParams {
                project_root: root,
                ticket: a.ticket,
                url: a.url,
                kind: a.kind,
                title: a.title,
                note: a.note,
                fyi,
            },
        );
        let i = &r.item;
        match r.outcome.as_str() {
            "added" => println!("#{} {}: {} {}", i.id, i.state, i.ticket, i.url),
            "changes" => println!(
                "item #{} is in changes: use {} review reopen '#{}'",
                i.id,
                fleet_orchestrator::BIN_NAME,
                i.id
            ),
            _ => println!("already {}: {}", i.state, i.url),
        }
    }

    fn review_set(paths: &Paths, reference: Option<String>, op: &str, note: Option<String>) {
        let mut c = connect_or_exit(paths);
        let items: Vec<fleet_orchestrator::protocol::ReviewItemView> = call_or_exit(
            &mut c,
            "review.set",
            &ReviewSetParams {
                reference,
                op: op.into(),
                note,
            },
        );
        if op == "seen_all" {
            return;
        }
        for i in items {
            println!("#{} {} -> {}", i.id, i.ticket, i.state);
        }
    }
}

/// The read-only store, `None` when the database file does not exist yet.
fn review_store_ro(paths: &Paths) -> Option<TursoStore> {
    if !paths.db_path.exists() {
        return None;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    match rt.block_on(TursoStore::open_read_only(&paths.db_path)) {
        Ok(s) => Some(s),
        Err(_) => fail("fleetd is starting, retry"),
    }
}

fn review_ls(paths: &Paths, all: bool, here: bool, scope: Scope) {
    use fleet_orchestrator::protocol::{ReviewLsParams, ReviewLsReply};
    let project = here.then(|| {
        std::env::current_dir()
            .map_err(|e| e.to_string())
            .and_then(|d| project::resolve(&d, &[]).map_err(|e| e.to_string()))
            .map(|p| p.name)
            .unwrap_or_else(|e| fail(&e))
    });
    let p = ReviewLsParams { all, project };
    let mut reply: ReviewLsReply = match connect_upgrading(paths) {
        Ok(mut c) => {
            require_scope(&c, &scope);
            call_or_exit(&mut c, "review.ls", &p)
        }
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            eprintln!("{DOWN_NOTICE}");
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            match review_store_ro(paths) {
                Some(s) => rt
                    .block_on(fleet_orchestrator::reviewq::rpc::ls(
                        &s,
                        &paths.bash_home,
                        &p,
                    ))
                    .unwrap_or_else(|e| fail(&e.to_string())),
                None => ReviewLsReply {
                    items: Vec::new(),
                    bash_pending: fleet_orchestrator::reviewq::bash_pending_count(&paths.bash_home),
                },
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    };
    reply.items.retain(|i| scope.admits(i.manager.as_deref()));
    print!("{}", format_review_ls(&reply.items));
    if let Some(n) = reply.bash_pending.filter(|n| *n > 0) {
        println!("bash queue: {n} pending (read-only)");
    }
}

/// Columns `#n state project ticket kind url title [review_note]`, two spaces apart. A project
/// with a named manager among its rows has the manager after the ticket, `-` for the default.
fn format_review_ls(items: &[fleet_orchestrator::protocol::ReviewItemView]) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|i| {
            let mut r = vec![
                format!("#{}", i.id),
                i.state.clone(),
                i.project.clone(),
                i.ticket.clone(),
                i.kind.clone(),
                i.url.clone(),
                i.title.clone(),
            ];
            if !i.review_note.is_empty() {
                r.push(i.review_note.clone());
            }
            r
        })
        .collect();
    let mut width = [0usize; 7];
    for r in &rows {
        for (w, c) in width.iter_mut().zip(r) {
            *w = (*w).max(c.chars().count());
        }
    }
    let named: std::collections::HashSet<&str> = items
        .iter()
        .filter(|i| i.manager.is_some())
        .map(|i| i.project.as_str())
        .collect();
    let managers: Vec<Option<&str>> = items
        .iter()
        .map(|i| {
            named
                .contains(i.project.as_str())
                .then(|| i.manager.as_deref().unwrap_or("-"))
        })
        .collect();
    let manager_width = managers
        .iter()
        .flatten()
        .map(|m| m.chars().count())
        .max()
        .unwrap_or(0);
    let mut out = String::new();
    for (r, manager) in rows.into_iter().zip(managers) {
        let last = r.len() - 1;
        let mut line: Vec<String> = r
            .iter()
            .enumerate()
            .map(|(n, c)| {
                if n == last || n == 7 {
                    c.clone()
                } else {
                    format!("{c:<w$}", w = width[n])
                }
            })
            .collect();
        if let Some(m) = manager {
            line.insert(4, format!("{m:<manager_width$}"));
        }
        out.push_str(line.join("  ").trim_end());
        out.push('\n');
    }
    out
}

/// Write REVIEW.md through fleetd, or from the read-only database when it is down.
fn review_render(paths: &Paths) -> String {
    match connect_upgrading(paths) {
        Ok(mut c) => {
            let r: fleet_orchestrator::protocol::ReviewRenderReply =
                call_or_exit(&mut c, "review.render", &serde_json::json!({}));
            r.path
        }
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            let items = match review_store_ro(paths) {
                Some(s) => rt
                    .block_on(s.list_review_items(Default::default()))
                    .unwrap_or_else(|e| fail(&e.to_string())),
                None => Vec::new(),
            };
            if let Err(e) = std::fs::create_dir_all(&paths.state_dir) {
                fail(&format!("{}: {e}", paths.state_dir.display()));
            }
            match fleet_orchestrator::reviewq::write(paths, &items, jiff::Timestamp::now()) {
                Ok(p) => p.to_string_lossy().into_owned(),
                Err(e) => fail(&format!("{}: {e}", paths.review_md.display())),
            }
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    }
}

/// `rex open <path>`, else `$FLEET_OPEN_BIN` (default `open`), else just print the path.
fn review_open(paths: &Paths, path: &str) {
    let ok = |mut c: std::process::Command| {
        c.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    let mut rex = std::process::Command::new(&paths.rex_bin);
    rex.arg("open").arg(path);
    if ok(rex) {
        return;
    }
    let open = std::env::var_os("FLEET_OPEN_BIN").unwrap_or_else(|| "open".into());
    let mut o = std::process::Command::new(open);
    o.arg(path);
    if !ok(o) {
        println!("{path}");
    }
}

// ---- palette ----

/// Usage error: exit 2.
fn usage(msg: &str) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

/// `fleet palette <action>`: arguments are checked before anything talks to fleetd.
#[allow(clippy::too_many_arguments)]
fn palette(
    paths: &Paths,
    action: &str,
    target: Option<String>,
    project: Option<String>,
    kind: &str,
    text: Option<String>,
    verdict: Option<String>,
    json: bool,
) {
    use fleet_orchestrator::palette::{self, Target};
    let Some(act) = palette::find(action) else {
        usage(&format!("unknown palette action: {action}"));
    };
    let target = target.filter(|t| !t.is_empty());
    if act.target != Target::None && target.is_none() {
        usage(&format!("{action} needs a target"));
    }
    let target = target.unwrap_or_default();
    let run_kind = if kind == "review" {
        RunKind::Review
    } else {
        RunKind::Work
    };
    let run = || match &project {
        Some(p) => RunRef {
            project: p.clone(),
            ticket: target.clone(),
            kind: run_kind,
        },
        None => RunRef {
            kind: run_kind,
            ..run_ref(&target)
        },
    };
    match act.id {
        "focus" => palette_focus(paths, run(), json),
        "peek" => {
            let mut c = connect_long(paths);
            let v: serde_json::Value = call_or_exit(
                &mut c,
                "peek",
                &PeekParams {
                    run: run(),
                    lines: 40,
                },
            );
            println!("{}", v["text"].as_str().unwrap_or("").trim_end());
        }
        "say" => {
            let Some(text) = text.filter(|t| !t.is_empty()) else {
                usage("say needs --text");
            };
            let mut c = connect_long(paths);
            let out: SayResult = call_or_exit(&mut c, "say", &SayParams { run: run(), text });
            println!("{}", out.message);
        }
        "relaunch" => {
            let mut c = connect_long(paths);
            let out: serde_json::Value = call_or_exit(
                &mut c,
                "relaunch",
                &RelaunchParams {
                    run: run(),
                    replace: false,
                    if_open: false,
                    overrides: SpawnOverrides::default(),
                    force: false,
                    host: None,
                },
            );
            match out["queued"].as_str() {
                Some(why) => println!("queued {target}: waiting: {}", printable(why)),
                None if out["launching"] == true => {
                    println!("launching {target}, see fleet peek/ls")
                }
                None => println!("relaunched {target}"),
            }
        }
        "close" => {
            let Some(v) = verdict else {
                usage("close needs --verdict (pass, fail, abandoned or unverified)");
            };
            let Some(verdict) = Verdict::parse(&v).filter(|v| {
                matches!(
                    v,
                    Verdict::Pass | Verdict::Fail | Verdict::Abandoned | Verdict::Unverified
                )
            }) else {
                usage("verdict must be pass, fail, abandoned or unverified");
            };
            let mut c = connect_long(paths);
            let v: serde_json::Value = call_or_exit(
                &mut c,
                "close",
                &CloseParams {
                    run: run(),
                    verdict,
                    note: text,
                },
            );
            tab_still_open(&v, &target);
            println!("closed {target}");
        }
        "review-done" => palette_review_set(paths, &target, "done", None),
        "review-changes" => {
            let Some(note) = text.filter(|t| !t.is_empty()) else {
                usage("review-changes needs --text");
            };
            palette_review_set(paths, &target, "changes", Some(note));
        }
        "review-open" => {
            let item = palette_review_items(paths, true)
                .into_iter()
                .rev()
                .find(|i| target == format!("#{}", i.id) || target == i.url || target == i.ticket)
                .unwrap_or_else(|| fail(&format!("no review item {target}")));
            review_open(paths, &item.url);
        }
        "needs-you" => {
            let now = jiff::Timestamp::now().as_second();
            let list = palette::needs_you(
                &palette_runs(paths),
                &palette_review_items(paths, false),
                now,
            );
            if json {
                println!("{list}");
            } else {
                for e in list.as_array().into_iter().flatten() {
                    println!(
                        "{}  {}  {}  {}",
                        e["ref"].as_str().unwrap_or(""),
                        e["project"].as_str().unwrap_or(""),
                        e["title"].as_str().unwrap_or(""),
                        e["reason"].as_str().unwrap_or("")
                    );
                }
            }
        }
        "dashboard" => {
            let bin = paths.fleet_bin.to_string_lossy().into_owned();
            if json {
                println!("{}", serde_json::json!({"argv": [bin, "dash"]}));
            } else {
                println!("'{}' dash", bin.replace('\'', "'\\''"));
            }
        }
        "review-queue" => review_ls(paths, false, false, Scope::All),
        _ => usage(&format!("unknown palette action: {action}")),
    }
}

fn palette_focus(paths: &Paths, r: RunRef, json: bool) {
    use fleet_orchestrator::rex::{RexCli, Terminal};
    let v = get_run_by_ref(paths, r.clone());
    if v.placed_on.is_some() {
        let reply: FocusReply =
            call_or_exit(&mut connect_long(paths), "focus", &FocusParams { run: r });
        let line = reply
            .line()
            .unwrap_or_else(|| fail(&format!("{} is no longer placed", v.ticket)));
        // there is no local tab for the Rex palette to jump to: it shows the line as its warning
        if json {
            fail(&line);
        }
        println!("{line}");
        return;
    }
    let Some(window) = v.window_id.clone() else {
        fail(&format!("{} has no open tab", v.ticket));
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    let rex = RexCli::new(paths.rex_bin.clone());
    let session = match v.rex_session.clone() {
        Some(s) => s,
        None => rt
            .block_on(rex.list_blocks(None))
            .ok()
            .and_then(|bs| {
                bs.into_iter()
                    .find(|b| b.window_id.as_deref() == Some(window.as_str()))
                    .map(|b| b.session)
            })
            .unwrap_or_else(|| fail(&format!("no Rex session for {}", v.ticket))),
    };
    if json {
        // The Lua side jumps to the window itself.
        println!(
            "{}",
            serde_json::json!({"session": session, "window_id": window})
        );
        return;
    }
    if let Err(e) = rt.block_on(rex.focus(&session, &window)) {
        fail(&e.to_string());
    }
}

fn palette_review_set(paths: &Paths, reference: &str, op: &str, note: Option<String>) {
    let mut c = connect_or_exit(paths);
    let items: Vec<fleet_orchestrator::protocol::ReviewItemView> = call_or_exit(
        &mut c,
        "review.set",
        &fleet_orchestrator::protocol::ReviewSetParams {
            reference: Some(reference.to_owned()),
            op: op.into(),
            note,
        },
    );
    for i in items {
        println!("#{} {} -> {}", i.id, i.ticket, i.state);
    }
}

/// Open runs through fleetd, or from the read-only database when it is down.
fn palette_runs(paths: &Paths) -> Vec<RunView> {
    match connect_upgrading(paths) {
        Ok(mut c) => call_or_exit(
            &mut c,
            "ls",
            &ListParams {
                project: None,
                all: false,
            },
        ),
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            if !paths.db_path.exists() {
                return Vec::new();
            }
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            rt.block_on(async {
                let store = TursoStore::open_read_only(&paths.db_path).await?;
                let runs = store
                    .list_runs(RunFilter {
                        open_only: true,
                        ..Default::default()
                    })
                    .await?;
                let mut views = Vec::new();
                for r in runs {
                    views.push(fleet_orchestrator::park::view(&store, r).await?);
                }
                Ok::<_, fleet_orchestrator::Error>(views)
            })
            .unwrap_or_else(|_| fail("fleetd is starting, retry"))
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    }
}

/// Review items (`all`: finished ones too) through fleetd, or the read-only database.
fn palette_review_items(
    paths: &Paths,
    all: bool,
) -> Vec<fleet_orchestrator::protocol::ReviewItemView> {
    use fleet_orchestrator::protocol::{ReviewLsParams, ReviewLsReply};
    let p = ReviewLsParams { all, project: None };
    match connect_upgrading(paths) {
        Ok(mut c) => call_or_exit::<_, ReviewLsReply>(&mut c, "review.ls", &p).items,
        Err(ConnectError::Down | ConnectError::Other(_)) => {
            let Some(s) = review_store_ro(paths) else {
                return Vec::new();
            };
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|e| fail(&e.to_string()));
            rt.block_on(fleet_orchestrator::reviewq::rpc::ls(
                &s,
                &paths.bash_home,
                &p,
            ))
            .unwrap_or_else(|e| fail(&e.to_string()))
            .items
        }
        Err(e @ ConnectError::VersionMismatch { .. }) => fail(&e.to_string()),
    }
}
