//! `vm run|get|put|sync|doctor`: work on a configured remote host through Rex.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::buildlock::{host_slot_dirs, release, try_take};
use crate::clock::SystemClock;
use crate::config::{self, Config, HostCfg, host_allowed};
use crate::paths::Paths;
use crate::project::{self, Project};
use crate::remote::RemoteHost;

/// Flag, then `FLEET_HOST`, then the project's `exec` host, then the only configured host.
pub fn resolve_host(
    cfg: &Config,
    flag: Option<&str>,
    env_host: Option<&str>,
) -> Result<HostCfg, String> {
    let named = |n: &str| {
        cfg.host(n).cloned().ok_or_else(|| {
            format!(
                "unknown host {n} (configured: {})",
                cfg.hosts
                    .iter()
                    .map(|h| h.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
    };
    if let Some(n) = flag.filter(|n| !n.is_empty()) {
        return named(n);
    }
    if let Some(n) = env_host.filter(|n| !n.is_empty()) {
        return named(n);
    }
    if let Some(n) = &cfg.exec.host {
        return named(n);
    }
    if let [only] = cfg.hosts.as_slice() {
        return Ok(only.clone());
    }
    let names: Vec<&str> = cfg.hosts.iter().map(|h| h.name.as_str()).collect();
    Err(format!(
        "no host: pass --host (configured: {})",
        if names.is_empty() {
            "none".into()
        } else {
            names.join(", ")
        }
    ))
}

/// The project of the current run (`FLEET_RUN`'s `spawn.json`) or of the working directory.
pub fn current_project() -> Option<Project> {
    if let Some(run) = std::env::var_os("FLEET_RUN").filter(|r| !r.is_empty())
        && let Ok(t) = std::fs::read_to_string(Path::new(&run).join("spawn.json"))
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
        && let Some(root) = v["project_root"].as_str().filter(|r| !r.is_empty())
        && let Ok(p) = project::resolve(Path::new(root), &[])
    {
        return Some(p);
    }
    project::resolve(&std::env::current_dir().ok()?, &[]).ok()
}

/// Refuses a host the project's `requires` excludes; outside any project nothing is checked.
pub fn check_allowed(cfg: &Config, host: &HostCfg) -> Result<(), String> {
    let Some(p) = current_project() else {
        return Ok(());
    };
    host_allowed(&cfg.requires, host).map_err(|why| {
        format!(
            "vm: project {} may not run on host {}: {why}",
            p.name, host.name
        )
    })
}

/// Working directory on the host: the worker's sync mirror (`vm sync`), the project clone, or the host root.
pub fn default_dir(host: &HostCfg, project: Option<&str>, branch: Option<&str>) -> String {
    let root = host.root.trim_end_matches('/');
    match (project, branch) {
        (Some(p), Some(b)) => format!("{root}/{p}-sync-{}", crate::worktree::sync_slug(b)),
        (Some(p), None) => format!("{root}/{p}"),
        _ => root.to_string(),
    }
}

fn current_branch() -> Option<String> {
    let out = std::process::Command::new("git")
        .args(["symbolic-ref", "--short", "-q", "HEAD"])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .ok()?;
    let b = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (out.status.success() && !b.is_empty()).then_some(b)
}

struct Ctx {
    cfg: Config,
    host: HostCfg,
    remote: RemoteHost,
}

/// Loads the config for the current project and picks the host; failures are exit code 2.
fn setup(paths: &Paths, flag: Option<&str>) -> Result<Ctx, i32> {
    let project = current_project();
    let (cfg, _) = config::load(paths, project.as_ref(), &toml::Table::new()).map_err(|e| {
        eprintln!("vm: {e}");
        2
    })?;
    let env_host = std::env::var("FLEET_HOST").ok();
    let host = resolve_host(&cfg, flag, env_host.as_deref()).map_err(|e| {
        eprintln!("vm: {e}");
        2
    })?;
    check_allowed(&cfg, &host).map_err(|e| {
        eprintln!("{e}");
        2
    })?;
    let remote = RemoteHost::new(&host, &paths.rex_bin);
    Ok(Ctx { cfg, host, remote })
}

static SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_signal(sig: libc::c_int) {
    SIGNAL.store(sig, Ordering::SeqCst);
}

struct Watch {
    done: AtomicBool,
    held: Mutex<Option<PathBuf>>,
}

pub fn run(paths: &Paths, flag: Option<&str>, dir: Option<&str>, argv: &[String]) -> i32 {
    if argv.is_empty() {
        eprintln!("vm run: no command");
        return 2;
    }
    // Light and ci runs may not build anywhere; `vm run` is how a build would escape the guard.
    if let Some(level) = crate::buildlock::refusal().filter(|l| {
        matches!(
            l,
            crate::config::ExecLevel::Light | crate::config::ExecLevel::Ci
        )
    }) {
        eprintln!("vm run: {}", crate::guard::exec_deny_reason(level));
        return 3;
    }
    let ctx = match setup(paths, flag) {
        Ok(c) => c,
        Err(code) => return code,
    };
    let dir = dir.map(String::from).unwrap_or_else(|| {
        let in_worker = std::env::var_os("FLEET_RUN").is_some_and(|r| !r.is_empty());
        let branch = if in_worker { current_branch() } else { None };
        default_dir(
            &ctx.host,
            current_project().as_ref().map(|p| p.name.as_str()),
            branch.as_deref(),
        )
    });

    let pid = std::process::id();
    let cmd = format!("vm {}", argv.join(" "));
    let slots = host_slot_dirs(paths, &ctx.host.name, ctx.host.slots.max(1));
    let watch = Arc::new(Watch {
        done: AtomicBool::new(false),
        held: Mutex::new(None),
    });
    SIGNAL.store(0, Ordering::SeqCst);
    // SAFETY: the handler only stores into an atomic; the watcher thread does the rest.
    unsafe {
        libc::signal(libc::SIGINT, on_signal as *const () as usize);
        libc::signal(libc::SIGTERM, on_signal as *const () as usize);
    }
    let run_dir = std::env::var_os("FLEET_RUN")
        .filter(|r| !r.is_empty())
        .map(PathBuf::from);
    let watcher = {
        let w = Arc::clone(&watch);
        std::thread::spawn(move || {
            let mut last: Option<Instant> = None;
            while !w.done.load(Ordering::SeqCst) {
                let sig = SIGNAL.load(Ordering::SeqCst);
                if sig != 0 {
                    if let Some(d) = w.held.lock().unwrap().take() {
                        release(&d, pid);
                    }
                    std::process::exit(128 + sig);
                }
                if let Some(f) = &run_dir
                    && last.is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
                {
                    let _ = crate::hooks::beat(f, Some("vm run"), std::time::SystemTime::now());
                    last = Some(Instant::now());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };

    let mut told = false;
    let held = 'wait: loop {
        for d in &slots {
            if let Some(parent) = d.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            match try_take(d, &cmd, pid, &SystemClock) {
                Ok(true) => break 'wait d.clone(),
                Ok(false) => {}
                Err(e) => {
                    eprintln!("vm: {e}");
                    watch.done.store(true, Ordering::SeqCst);
                    return 2;
                }
            }
        }
        if !told {
            eprintln!("vm: waiting for a build slot on {}", ctx.host.name);
            told = true;
        }
        std::thread::sleep(Duration::from_secs(2));
    };
    *watch.held.lock().unwrap() = Some(held.clone());

    // a closed stdout drops the output and keeps the remote exit code
    let mut out = crate::stdout_pipe::Discard(std::io::stdout().lock());
    let res = ctx.remote.run(&dir, argv, &mut out);
    drop(out);
    if let Some(d) = watch.held.lock().unwrap().take() {
        release(&d, pid);
    }
    watch.done.store(true, Ordering::SeqCst);
    let _ = watcher.join();
    match res {
        Ok(code) => code,
        Err(e) => {
            eprintln!("vm: {e}");
            e.exit_code()
        }
    }
}

pub fn get(paths: &Paths, flag: Option<&str>, remote: &str, local: &Path) -> i32 {
    let ctx = match setup(paths, flag) {
        Ok(c) => c,
        Err(code) => return code,
    };
    match ctx.remote.get(remote, local) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("vm: {e}");
            e.exit_code()
        }
    }
}

pub fn put(paths: &Paths, flag: Option<&str>, local: &Path, remote: &str) -> i32 {
    let ctx = match setup(paths, flag) {
        Ok(c) => c,
        Err(code) => return code,
    };
    match ctx.remote.put(local, remote) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("vm: {e}");
            e.exit_code()
        }
    }
}

pub fn sync(paths: &Paths, flag: Option<&str>, local: Option<&Path>) -> i32 {
    let ctx = match setup(paths, flag) {
        Ok(c) => c,
        Err(code) => return code,
    };
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let local = local.unwrap_or(&cwd);
    match crate::remote::sync::sync(&ctx.remote, &ctx.host, local) {
        Ok(r) => {
            println!("synced {} {} files {}", r.slug, r.sha, r.files);
            println!(
                "use: {} vm run -C {} -- <cmd>",
                paths.fleet_bin.display(),
                r.dir
            );
            0
        }
        Err(e) => {
            eprintln!("{e}");
            e.exit_code()
        }
    }
}

pub fn doctor(paths: &Paths, flag: Option<&str>) -> i32 {
    let ctx = match setup(paths, flag) {
        Ok(c) => c,
        Err(code) => return code,
    };
    let repo = current_project().map(|p| p.root);
    let checks = crate::remote::doctor::doctor(
        &ctx.remote,
        &ctx.host,
        repo.as_deref(),
        ctx.cfg.capacity.min_disk_gb,
    );
    let mut bad = false;
    for c in &checks {
        println!("{c}");
        bad |= !c.ok;
    }
    i32::from(bad)
}
