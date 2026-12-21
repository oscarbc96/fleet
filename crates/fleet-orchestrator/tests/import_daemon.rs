//! `fleet import` through a real fleetd: the daemon's own `cfg_for` must see the imported
//! personal config, so a launch without a model in bash books the project default.

mod support;

use std::fs;
use std::path::Path;
use std::sync::Arc;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{RunFilter, Store};
use support::TestEnv;

fn copy_tree(from: &Path, to: &Path, subst: &[(&str, String)]) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &dst, subst);
        } else {
            let mut s = fs::read_to_string(e.path()).unwrap_or_default();
            if s.is_empty() {
                fs::write(&dst, fs::read(e.path()).unwrap()).unwrap();
                continue;
            }
            for (k, v) in subst {
                s = s.replace(k, v);
            }
            fs::write(&dst, s).unwrap();
        }
    }
}

#[tokio::test]
async fn import_rpc_loads_imported_config_for_launch_model() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let repo = t.join("repo");
    let subst = [
        ("@REPO@", repo.display().to_string()),
        ("@HOME@", t.join("bash").display().to_string()),
    ];
    copy_tree(&fixtures.join("bash-home"), &t.join("bash"), &subst);
    copy_tree(&fixtures.join("bash-repo"), &repo, &subst);
    // keep the daemon's tracker sync local
    let fj = repo.join(".fleet.json");
    let text = fs::read_to_string(&fj)
        .unwrap()
        .replace("\"github\"", "\"local\"");
    fs::write(&fj, text).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    let mut d = env.start_fleetd();
    let out = env.fleet(&["import"]).output().expect("import");
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    d.stop();
    let store = TursoStore::open(&t.join("state/fleet.db"), Arc::new(SystemClock))
        .await
        .unwrap();
    let runs = store.list_runs(RunFilter::default()).await.unwrap();
    let oc = runs.iter().find(|r| r.ticket == "DEMO-12").expect("run");
    let l = store.latest_launch(oc.id).await.unwrap().unwrap();
    // the bash meta has no model: it comes from the imported side.toml, through cfg_for
    assert_eq!(l.model.as_deref(), Some("fake/model-b"));
    assert_eq!(oc.model.as_deref(), Some("fake/model-b"));
}

/// `FLEET_BASH_HOME` of the CLI wins over the daemon's, and a changed global config says that
/// a running fleetd must be restarted.
#[tokio::test]
async fn import_uses_cli_bash_home_and_says_restart_for_global_config() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let repo = t.join("repo");
    let other = t.join("other-bash");
    let subst = [
        ("@REPO@", repo.display().to_string()),
        ("@HOME@", other.display().to_string()),
    ];
    copy_tree(&fixtures.join("bash-home"), &other, &subst);
    copy_tree(&fixtures.join("bash-repo"), &repo, &subst);
    let fj = repo.join(".fleet.json");
    let text = fs::read_to_string(&fj)
        .unwrap()
        .replace("\"github\"", "\"local\"");
    fs::write(&fj, text).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    // the daemon's own bash home (t/bash) does not exist; only the CLI's points at the fixture
    assert!(!t.join("bash").exists());
    let mut d = env.start_fleetd();
    let out = env
        .fleet(&["import"])
        .env("FLEET_BASH_HOME", &other)
        .output()
        .expect("import");
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    d.stop();
    assert!(out.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("config global"), "{stdout}");
    assert!(stdout.contains("restart fleetd to apply"), "{stdout}");
}

/// The hint stays quiet when the global config is unchanged (a second import writes nothing).
#[tokio::test]
async fn import_restart_hint_silent_when_global_config_unchanged() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let repo = t.join("repo");
    let subst = [
        ("@REPO@", repo.display().to_string()),
        ("@HOME@", t.join("bash").display().to_string()),
    ];
    copy_tree(&fixtures.join("bash-home"), &t.join("bash"), &subst);
    copy_tree(&fixtures.join("bash-repo"), &repo, &subst);
    let fj = repo.join(".fleet.json");
    let text = fs::read_to_string(&fj)
        .unwrap()
        .replace("\"github\"", "\"local\"");
    fs::write(&fj, text).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    let mut d = env.start_fleetd();
    let first = env.fleet(&["import"]).output().expect("import");
    let second = env.fleet(&["import"]).output().expect("import");
    d.stop();
    let first = String::from_utf8_lossy(&first.stdout).to_string();
    let second = String::from_utf8_lossy(&second.stdout).to_string();
    assert!(first.contains("restart fleetd to apply"), "{first}");
    assert_eq!(second.lines().last(), Some("nothing new"), "{second}");
    assert!(!second.contains("imported:"), "{second}");
    assert!(!second.contains("restart fleetd"), "{second}");
}

/// `fleet adopt` stops the bash watch under the CLI's (relative) `FLEET_BASH_HOME`, not the
/// daemon's own.
#[test]
fn adopt_uses_cli_bash_home() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let repo = t.join("demo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("f"), "x").unwrap();
    let git = |args: &[&str]| {
        let st = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .env("HOME", t.join("home"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "init"]);
    fs::create_dir_all(t.join("home")).unwrap();
    fs::create_dir_all(t.join("bash")).unwrap();
    let watch = t.join("other-bash/runs/demo/.watch");
    fs::create_dir_all(&watch).unwrap();
    let mut child = std::process::Command::new("bash")
        .args(["-c", r#"exec -a "fleet watch" sleep 60"#])
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    fs::write(watch.join("pid"), child.id().to_string()).unwrap();
    let mut d = env.start_fleetd();
    let out = env
        .fleet(&["adopt"])
        .current_dir(&repo)
        .env("FLEET_BASH_HOME", "../other-bash")
        .output()
        .expect("adopt");
    d.stop();
    child.kill().ok();
    child.wait().ok();
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(
        out.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("stopped bash watch"), "{stdout}");
}
