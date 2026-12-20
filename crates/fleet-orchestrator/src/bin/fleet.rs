use std::io::Read;
use std::path::PathBuf;

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use fleet_orchestrator::adopt::AdoptReport;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config;
use fleet_orchestrator::ops::SayResult;
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::{self, Project};
use fleet_orchestrator::protocol::{
    AdoptParams, CloseParams, HelloResult, ListParams, PeekParams, RelaunchParams, RunRef, RunView,
    SayParams, ShutdownParams, SpawnOverrides,
};
use fleet_orchestrator::rpc::client::{Client, ClientError, ConnectError, connect_upgrading};
use fleet_orchestrator::state::WorkerState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunFilter, Store, Verdict};
use fleet_orchestrator::worker::{self, Sent, WorkerEnv};

#[derive(Parser)]
#[command(
    name = "fleet-next",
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
    },
    /// Inspect configuration.
    Config {
        #[command(subcommand)]
        cmd: ConfigCmd,
    },
    /// Print a shell completion script.
    Completions { shell: Sh },
    /// Print the state of a run.
    State { ticket: String },
    /// Print the run directory of a run.
    Dir { ticket: String },
    /// Print a run as JSON.
    Get { ticket: String },
    /// Message a worker: typed in when idle, else saved to its inbox.
    Say {
        ticket: String,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        text: Vec<String>,
    },
    /// Last lines of a worker's tab, secrets masked.
    Peek {
        ticket: String,
        #[arg(default_value_t = 40)]
        lines: u32,
    },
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
    },
    /// Close a run: book its launches, redact its logs, close the tab.
    Close {
        ticket: String,
        /// pass, fail, abandoned or unverified.
        #[arg(long, default_value = "unverified")]
        verdict: String,
        #[arg(long)]
        note: Option<String>,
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
        #[arg(long)]
        force: bool,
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
    /// Free disk space: remove what is safe to delete (see the docs for what that means).
    Janitor {
        /// List what would be removed; delete nothing.
        #[arg(long)]
        dry_run: bool,
        /// Run although the disk is above the threshold and the interval has not passed.
        #[arg(long)]
        force: bool,
    },
    /// Run a command holding one of the two machine-wide build slots.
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
    /// Worker: set the run state (working, blocked, review, done).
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
    Dash,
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
enum ConfigCmd {
    /// Print the merged configuration.
    Show {
        #[arg(long)]
        project: Option<String>,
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
        _ => Err("state must be one of: working blocked review done".into()),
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
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let paths = Paths::from_env();
    match cli.command {
        Some(Cmd::Hook {
            hook: Hook::Guard { run },
        }) => {
            let mut input = String::new();
            // Unreadable stdin is treated like unparsable input: allow.
            if std::io::stdin().read_to_string(&mut input).is_err() {
                return Ok(());
            }
            let code = fleet_orchestrator::guard::hook(&run, &input);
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
        Some(Cmd::Ls { project, all, json }) => ls(&paths, project, all, json)?,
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
                &mut std::io::stdout(),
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
        Some(Cmd::Say { ticket, text }) => {
            let mut c = connect_long(&paths);
            let out: SayResult = call_or_exit(
                &mut c,
                "say",
                &SayParams {
                    run: run_ref(&ticket),
                    text: text.join(" "),
                },
            );
            println!("{}", out.message);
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
        }) => {
            let mut c = connect_long(&paths);
            let _: serde_json::Value = call_or_exit(
                &mut c,
                "relaunch",
                &RelaunchParams {
                    run: run_ref(&ticket),
                    replace,
                    if_open,
                    overrides: SpawnOverrides {
                        runtime,
                        persona,
                        model,
                        effort,
                        exec: if light { Some("light".into()) } else { exec },
                    },
                },
            );
            println!("relaunched {ticket}");
        }
        Some(Cmd::Close {
            ticket,
            verdict,
            note,
        }) => {
            let Some(verdict) = Verdict::parse(&verdict).filter(|v| {
                matches!(
                    v,
                    Verdict::Pass | Verdict::Fail | Verdict::Abandoned | Verdict::Unverified
                )
            }) else {
                fail("verdict must be pass, fail, abandoned or unverified");
            };
            let mut c = connect_long(&paths);
            let _: serde_json::Value = call_or_exit(
                &mut c,
                "close",
                &CloseParams {
                    run: run_ref(&ticket),
                    verdict,
                    note,
                },
            );
            println!("closed {ticket}");
        }
        // Config commands read files only: they never talk to fleetd.
        Some(Cmd::Config { cmd }) => config_cmd(&paths, cmd)?,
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
        Some(Cmd::Janitor { dry_run, force }) => janitor(dry_run, force)?,
        Some(Cmd::Lock { argv }) => {
            let paths = Paths::from_env();
            match fleet_orchestrator::buildlock::run_locked(&paths, &argv, &SystemClock) {
                Ok(code) => std::process::exit(code),
                Err(e) => {
                    eprintln!("fleet lock: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some(Cmd::Vm { cmd }) => {
            let paths = Paths::from_env();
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
        Some(Cmd::Adopt) => {
            let paths = Paths::from_env();
            let cwd = std::env::current_dir()?;
            let project = fleet_orchestrator::project::resolve(&cwd, &[])?;
            let mut client = match connect_upgrading(&paths) {
                Ok(c) => c,
                Err(ConnectError::Down) => fail(NOT_RUNNING),
                Err(e) => fail(&e.to_string()),
            };
            let report: AdoptReport = client.call(
                "adopt",
                &AdoptParams {
                    project_root: project.root.to_string_lossy().into_owned(),
                },
            )?;
            match report.bash_watch_stopped {
                Some(pid) => println!("adopted {} (stopped bash watch {pid})", report.project),
                None => println!("adopted {}", report.project),
            }
        }
        Some(Cmd::Events {
            project,
            consumer,
            all,
            follow,
            last,
        }) => {
            let paths = fleet_orchestrator::paths::Paths::from_env();
            let opts = fleet_orchestrator::events::FollowOpts {
                project,
                consumer,
                all,
                follow,
                last,
            };
            if let Err(e) =
                fleet_orchestrator::events::run_events(&paths, &opts, &mut std::io::stdout())
            {
                eprintln!("{e}");
                std::process::exit(1);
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
            goal,
            cwd,
            worktree,
            base,
            session,
            force,
        }) => {
            use fleet_orchestrator::protocol::{SpawnParams, WorktreeReq};
            // Fail fast when fleetd is down, before resolving anything else.
            let mut client = match connect_upgrading(&paths) {
                Ok(c) => c,
                Err(ConnectError::Down) => fail(NOT_RUNNING),
                Err(e) => fail(&e.to_string()),
            };
            let here = std::env::current_dir()?;
            let project = fleet_orchestrator::project::resolve(&here, &[])?;
            let abs = |p: PathBuf| std::path::absolute(p);
            let params = SpawnParams {
                project_root: project.root.display().to_string(),
                ticket,
                runtime,
                persona,
                model,
                effort,
                exec: if light { Some("light".into()) } else { exec },
                brief_path: brief.map(abs).transpose()?.map(|p| p.display().to_string()),
                goal,
                worktree: worktree.map(|branch| WorktreeReq { branch, base }),
                cwd: Some(abs(cwd.unwrap_or(here))?.display().to_string()),
                rex_session: session,
                force,
            };
            let paths = fleet_orchestrator::paths::Paths::from_env();
            // the caller resolves the Rex session; fleetd never runs `whoami`
            let mut params = params;
            if params.rex_session.is_none() {
                let (cfg, _) =
                    fleet_orchestrator::config::load(&paths, Some(&project), &toml::Table::new())?;
                params.rex_session = cfg
                    .rex_session
                    .or_else(|| std::env::var("REX_SESSION").ok().filter(|s| !s.is_empty()));
            }
            if params.rex_session.is_none() {
                use fleet_orchestrator::rex::Terminal;
                let rex = fleet_orchestrator::rex::RexCli::new(paths.rex_bin.clone());
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                params.rex_session = Some(
                    rt.block_on(rex.whoami())
                        .map_err(|e| anyhow::anyhow!("rex whoami: {e}"))?,
                );
            }
            let run: serde_json::Value = client
                .call("spawn", &params)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            println!("{run}");
        }
        Some(Cmd::Set {
            state,
            note,
            verdict,
        }) => {
            let env = worker_env();
            worker_exit(worker::cmd_set(
                &Paths::from_env(),
                &env,
                state,
                &note.join(" "),
                verdict,
                jiff::Timestamp::now(),
            ));
        }
        Some(Cmd::Ask { question }) => {
            let env = worker_env();
            worker_exit(worker::cmd_ask(
                &Paths::from_env(),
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
                &Paths::from_env(),
                &env,
                content.as_deref(),
                jiff::Timestamp::now(),
            ));
        }
        Some(Cmd::Dash) => {
            let paths = fleet_orchestrator::paths::Paths::from_env();
            let term = fleet_orchestrator::rex::RexCli::new(paths.rex_bin.clone());
            fleet_orchestrator::dash::run(&paths, &term)?;
        }
        None => {}
    }
    Ok(())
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
    let r = run_ref(ticket);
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
        let launch = store.latest_launch(run.id).await?;
        Ok::<_, fleet_orchestrator::Error>(Some(fleet_orchestrator::daemon::run_view(run, launch)))
    });
    match found {
        Ok(Some(v)) => v,
        Ok(None) => fail(&format!("no run {}", r.ticket)),
        Err(_) => fail("fleetd is starting, retry"),
    }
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
    use fleet_orchestrator::probe::MacSampler;
    let paths = fleet_orchestrator::paths::Paths::from_env();
    let (cfg, _) = fleet_orchestrator::config::load(&paths, None, &toml::Table::new())?;
    let disk = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    // Only fleetd opens the database while it runs: ask it first, read the file only when it is down.
    let mut hosts = None;
    let live = match connect_upgrading(&paths) {
        Ok(mut c) => {
            let reply: fleet_orchestrator::protocol::CapacityReply =
                c.call("capacity", &serde_json::json!({}))?;
            hosts = Some(reply.hosts);
            (reply.capacity.live, reply.capacity.light_live)
        }
        Err(ConnectError::Down) => capacity_live_offline(&paths)?,
        Err(e @ (ConnectError::VersionMismatch { .. } | ConnectError::Other(_))) => {
            fail(&e.to_string())
        }
    };
    let out = fleet_orchestrator::capacity::cli_output_power(
        &MacSampler,
        &cfg.capacity,
        Some(&cfg.power),
        &disk,
        live,
        json,
    )?;
    if json {
        // `hosts` is null when fleetd is down: a consumer can tell that from no hosts
        let mut v: serde_json::Value = serde_json::from_str(&out)?;
        v["hosts"] = serde_json::to_value(&hosts)?;
        println!("{v}");
        return Ok(());
    }
    println!("{out}");
    match &hosts {
        Some(hs) => {
            for h in hs {
                println!("{}", fleet_orchestrator::capacity::render_host(h));
            }
        }
        None => println!("hosts: fleetd not running"),
    }
    Ok(())
}

fn janitor(dry_run: bool, force: bool) -> anyhow::Result<()> {
    use fleet_orchestrator::protocol::{JanitorParams, JanitorReply};
    let paths = Paths::from_env();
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
fn capacity_live_offline(paths: &Paths) -> anyhow::Result<(u32, u32)> {
    if !paths.db_path.exists() {
        return Ok((0, 0));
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
        Ok(open) => Ok(fleet_orchestrator::queue::live_counts(&open)),
        Err(_) => fail("fleetd is starting, retry"),
    }
}

fn worker_env() -> WorkerEnv {
    WorkerEnv::from_lookup(|k| std::env::var(k).ok()).unwrap_or_else(|msg| {
        eprintln!("fleet: {msg}");
        std::process::exit(1);
    })
}

/// The same text `ops::format_ls` renders, so the exec tag (`remote:vm`) and `stalled` show.
fn print_rows(views: &[RunView]) {
    print!(
        "{}",
        fleet_orchestrator::ops::format_ls(views, jiff::Timestamp::now().as_second())
    );
}

fn ls(paths: &Paths, project: Option<String>, all: bool, json: bool) -> anyhow::Result<()> {
    match connect_upgrading(paths) {
        Ok(mut c) => {
            let rows: Vec<RunView> = c.call("ls", &ListParams { project, all })?;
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
        store
            .list_runs(RunFilter {
                project,
                open_only: !all,
                ..Default::default()
            })
            .await
    });
    match rows {
        Ok(rows) => {
            let views: Vec<RunView> = rows
                .into_iter()
                .map(|r| fleet_orchestrator::daemon::run_view(r, None))
                .collect();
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

fn config_cmd(paths: &Paths, cmd: ConfigCmd) -> anyhow::Result<()> {
    let flags = toml::Table::new();
    match cmd {
        ConfigCmd::Show { project } => {
            let proj = resolve_project(project)?;
            match config::merged_table(paths, proj.as_ref(), &flags) {
                Ok((table, warnings)) => {
                    for w in warnings {
                        eprintln!("warning: {w}");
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
