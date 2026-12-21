//! `fleet adopt`: stop the bash `fleet watch` of a project and register it with fleetd.
//! Writes nothing under the bash home.

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::project::Project;
use crate::store::Store;
use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptReport {
    pub project: String,
    pub bash_watch_stopped: Option<u32>,
}

pub(crate) fn alive(pid: u32) -> bool {
    let Ok(p) = i32::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 only probes existence.
    let rc = unsafe { libc::kill(p, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

pub(crate) fn is_fleet_watch(pid: u32) -> bool {
    Command::new("ps")
        .args(["-o", "command=", "-p", &pid.to_string()])
        .output()
        .map(|o| {
            let c = String::from_utf8_lossy(&o.stdout);
            c.contains("fleet") && c.contains("watch")
        })
        .unwrap_or(false)
}

/// SIGTERM the bash watcher recorded in `<bash_home>/runs/<project>/.watch/pid` when that pid is
/// a live `fleet watch`; waits up to 5 s. Returns the pid stopped. If the watcher survives the
/// 5 s this is an error: adoption is aborted so two watchers never run on one project.
pub fn stop_bash_watch(bash_home: &Path, project: &str) -> Result<Option<u32>> {
    let file = bash_home.join("runs").join(project).join(".watch/pid");
    let Ok(text) = std::fs::read_to_string(&file) else {
        return Ok(None);
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return Ok(None);
    };
    if pid == 0 || !alive(pid) || !is_fleet_watch(pid) {
        return Ok(None);
    }
    // SAFETY: plain SIGTERM to a verified process.
    unsafe { libc::kill(pid as i32, libc::SIGTERM) };
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if !alive(pid) || is_zombie(pid) {
            return Ok(Some(pid));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(Error::Other(format!(
        "bash watcher {pid} did not exit within 5 s"
    )))
}

fn is_zombie(pid: u32) -> bool {
    Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().starts_with('Z'))
        .unwrap_or(false)
}

/// Daemon side of the `adopt` RPC. The blocking wait runs off the async workers.
pub async fn handle(store: &dyn Store, bash_home: &Path, project: &Project) -> Result<AdoptReport> {
    let (home, name) = (bash_home.to_path_buf(), project.name.clone());
    let stopped = tokio::task::spawn_blocking(move || stop_bash_watch(&home, &name))
        .await
        .map_err(|e| Error::Other(e.to_string()))??;
    store.upsert_project(project).await?;
    store.mark_adopted(&project.name).await?;
    Ok(AdoptReport {
        project: project.name.clone(),
        bash_watch_stopped: stopped,
    })
}
