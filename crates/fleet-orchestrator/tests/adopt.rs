use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use fleet_orchestrator::adopt::{AdoptReport, handle, stop_bash_watch};
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::turso::TursoStore;

async fn real_store(dir: &Path) -> TursoStore {
    let clock = Arc::new(SystemClock);
    TursoStore::open(&dir.join("fleet.db"), clock)
        .await
        .unwrap()
}

fn write_pid(home: &Path, pid: u32) {
    let d = home.join("runs/side/.watch");
    fs::create_dir_all(&d).unwrap();
    fs::write(d.join("pid"), pid.to_string()).unwrap();
}

fn fake_watch() -> Child {
    let c = Command::new("bash")
        .args(["-c", r#"exec -a "fleet watch" sleep 60"#])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    c
}

#[tokio::test]
async fn adopt_stops_bash_watch() {
    let home = tempfile::tempdir().unwrap();
    let mut child = fake_watch();
    write_pid(home.path(), child.id());
    let db = tempfile::tempdir().unwrap();
    let store = real_store(db.path()).await;
    let project = Project {
        name: "side".into(),
        root: "/tmp/side".into(),
    };
    let report = handle(&store, home.path(), &project).await.unwrap();
    assert_eq!(
        report,
        AdoptReport {
            project: "side".into(),
            bash_watch_stopped: Some(child.id())
        }
    );
    assert!(
        child.wait().unwrap().code().is_none(),
        "child killed by signal"
    );
    let projects = store.list_projects().await.unwrap();
    assert_eq!(projects.len(), 1);
    assert_eq!(projects[0].name, "side");
    assert!(projects[0].adopted_at.is_some());
    // nothing written under bash home beyond the pid file
    assert!(home.path().join("runs/side/.watch/pid").exists());
}

#[test]
fn non_watch_pid_left_alone() {
    let home = tempfile::tempdir().unwrap();
    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    write_pid(home.path(), child.id());
    assert_eq!(stop_bash_watch(home.path(), "side").unwrap(), None);
    assert!(child.try_wait().unwrap().is_none());
    child.kill().unwrap();
    child.wait().unwrap();
}
