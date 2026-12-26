//! #50: hooks written while the CLI was called `fleet-next` move to the current CLI path.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard::migrate_hook_alias;
use fleet_orchestrator::hooks::settings_hooks;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewRun, Store};
use serde_json::{Value, json};

mod support;

fn settings(run_dir: &Path, bin: &str) -> Value {
    json!({
        "env": {"NOTE": "/old/shims/fleet-next"},
        "permissions": {"deny": ["Bash(/old/shims/fleet-next:*)"]},
        "hooks": settings_hooks(Path::new(bin), run_dir),
    })
}

fn read(dir: &Path) -> Value {
    serde_json::from_str(&fs::read_to_string(dir.join("settings.json")).unwrap()).unwrap()
}

#[test]
fn alias_paths_in_hook_commands_are_rewritten_and_nothing_else() {
    let t = tempfile::tempdir().unwrap();
    let dir = t.path();
    let new = Path::new("/new o'pt/fleet");
    let mut v = settings(dir, "/old o'ld/shims/fleet-next");
    let custom = json!({"type": "command", "command": "echo fleet-next \"see /x/fleet-next\""});
    v["hooks"]["Stop"][0]["hooks"]
        .as_array_mut()
        .unwrap()
        .push(custom.clone());
    fs::write(
        dir.join("settings.json"),
        serde_json::to_string(&v).unwrap(),
    )
    .unwrap();

    assert!(migrate_hook_alias(dir, new).unwrap());

    let mut want = settings(dir, "/new o'pt/fleet");
    want["hooks"]["Stop"][0]["hooks"]
        .as_array_mut()
        .unwrap()
        .push(custom);
    assert_eq!(read(dir), want);
    // idempotent
    let text = fs::read_to_string(dir.join("settings.json")).unwrap();
    assert!(!migrate_hook_alias(dir, new).unwrap());
    assert_eq!(fs::read_to_string(dir.join("settings.json")).unwrap(), text);
}

#[test]
fn current_bad_and_missing_files_are_left_alone() {
    let t = tempfile::tempdir().unwrap();
    let dir = t.path();
    let new = Path::new("/new/fleet");
    assert!(!migrate_hook_alias(dir, new).unwrap());
    let path = dir.join("settings.json");
    // compact on purpose: a rewrite would reformat it
    let current = serde_json::to_string(&settings(dir, "/new/fleet")).unwrap();
    fs::write(&path, &current).unwrap();
    assert!(!migrate_hook_alias(dir, new).unwrap());
    assert_eq!(fs::read_to_string(&path).unwrap(), current);
    let bad = "{ '/old/fleet-next' hook";
    fs::write(&path, bad).unwrap();
    assert!(migrate_hook_alias(dir, new).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), bad);
}

#[test]
fn fleetd_startup_rewrites_open_runs_and_skips_bad_files() {
    let env = support::TestEnv::new();
    let paths = env.paths();
    let good = paths.run_dir("demo", "T-1", RunKind::Work, 1);
    let bad = paths.run_dir("demo", "T-2", RunKind::Work, 1);
    fs::create_dir_all(&good).unwrap();
    fs::create_dir_all(&bad).unwrap();
    fs::create_dir_all(paths.state_dir()).unwrap();
    let v = settings(&good, "/old/shims/fleet-next");
    fs::write(
        good.join("settings.json"),
        serde_json::to_string(&v).unwrap(),
    )
    .unwrap();
    fs::write(bad.join("settings.json"), "not json").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = TursoStore::open(&paths.db_path, Arc::new(SystemClock))
            .await
            .unwrap();
        for (ticket, run_dir) in [("T-1", &good), ("T-2", &bad)] {
            store
                .insert_run(NewRun {
                    project: "demo".into(),
                    ticket: ticket.into(),
                    kind: RunKind::Work,
                    parent_run: None,
                    exec: ExecLevel::Local,
                    exec_host: None,
                    runtime: None,
                    persona: None,
                    model: None,
                    effort: None,
                    cwd: None,
                    run_dir: run_dir.clone(),
                    rex_session: None,
                    priority: 0,
                    review_sha: None,
                    rounds: None,
                    oc_session: None,
                    requires: Vec::new(),
                })
                .await
                .unwrap();
        }
    });

    let mut d = env.start_fleetd();

    // fleetd resolves the CLI next to itself
    let cli = Path::new(env!("CARGO_BIN_EXE_fleetd")).with_file_name("fleet");
    let want = settings(&good, &cli.display().to_string());
    let deadline = Instant::now() + Duration::from_secs(10);
    while read(&good) != want {
        assert!(Instant::now() < deadline, "not rewritten: {}", read(&good));
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        fs::read_to_string(bad.join("settings.json")).unwrap(),
        "not json"
    );
    assert_eq!(
        d.stop().code(),
        Some(fleet_orchestrator::daemon::EXIT_SIGTERM)
    );
}
