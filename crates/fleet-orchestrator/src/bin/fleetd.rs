use clap::Parser;
use fleet_orchestrator::paths::Paths;

#[derive(Parser)]
#[command(name = "fleetd", version, about = "Fleet daemon")]
struct Cli {}

fn main() -> anyhow::Result<()> {
    let _cli = Cli::parse();
    let paths = Paths::from_env().unwrap_or_else(|e| {
        eprintln!("fleetd: {e}");
        std::process::exit(2)
    });
    fleet_orchestrator::daemon::init_logging(&paths)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let code = rt.block_on(fleet_orchestrator::daemon::run(paths))?;
    // An in-flight janitor run (blocking filesystem work) must not hold up a stop or restart:
    // give blocking tasks a moment, then leave them behind. The next run empties the trash dir.
    let macos = cfg!(target_os = "macos");
    rt.shutdown_timeout(fleet_orchestrator::daemon::blocking_grace(code, macos));
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}
