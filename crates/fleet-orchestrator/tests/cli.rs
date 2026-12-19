mod support;

use predicates::prelude::*;
use support::TestEnv;

fn git_repo(env: &TestEnv, name: &str) -> std::path::PathBuf {
    let root = env.temp.path().join(name);
    std::fs::create_dir_all(&root).unwrap();
    let ok = std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
    root
}

/// Seed `<state>/fleet.db` through the real store: T-1 running, T-2 closed.
fn seed(env: &TestEnv) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::project::Project;
    use fleet_orchestrator::state::{Cause, RunState};
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{NewLaunch, NewRun, Store};
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: "/tmp/demo".into(),
        })
        .await
        .unwrap();
        for (ticket, closed) in [("T-1", false), ("T-2", true)] {
            let run = s
                .insert_run(NewRun {
                    project: "demo".into(),
                    ticket: ticket.into(),
                    kind: RunKind::Work,
                    parent_run: None,
                    exec: ExecLevel::Local,
                    runtime: None,
                    persona: None,
                    model: None,
                    effort: None,
                    cwd: None,
                    run_dir: format!("/r/{ticket}").into(),
                    rex_session: None,
                    priority: 0,
                    review_sha: None,
                })
                .await
                .unwrap();
            assert!(s.claim_queued(run.id).await.unwrap());
            s.insert_launch(NewLaunch {
                id: format!("L-{ticket}"),
                run_id: run.id,
                account: None,
            })
            .await
            .unwrap();
            s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
                .await
                .unwrap();
            if closed {
                for to in [RunState::Closing, RunState::Closed] {
                    s.transition(run.id, to, Cause::Close, None).await.unwrap();
                }
            }
        }
    });
}

#[test]
fn ls_works_with_fleetd_down() {
    let env = TestEnv::new();
    seed(&env);
    env.fleet(&["ls", "--all"])
        .assert()
        .success()
        .stdout(predicate::str::contains("T-1").and(predicate::str::contains("T-2")))
        .stderr(predicate::str::starts_with("fleetd down: read-only view\n"));
    env.fleet(&["ls"])
        .assert()
        .success()
        .stdout(predicate::str::contains("T-2").not());
}

#[test]
fn state_dir_get_work_with_fleetd_down() {
    let env = TestEnv::new();
    seed(&env);
    let repo = git_repo(&env, "demo");
    env.fleet(&["state", "T-1"])
        .current_dir(&repo)
        .assert()
        .success()
        .stdout("running\n");
    env.fleet(&["dir", "T-1"])
        .current_dir(&repo)
        .assert()
        .success()
        .stdout("/r/T-1\n");
    env.fleet(&["get", "T-1"])
        .current_dir(&repo)
        .assert()
        .success()
        .stdout(predicate::str::contains("\"ticket\":\"T-1\""));
    env.fleet(&["state", "T-9"])
        .current_dir(&repo)
        .assert()
        .code(1);
}

#[test]
fn spawn_needs_fleetd() {
    let env = TestEnv::new();
    env.fleet(&["spawn", "T-1"])
        .assert()
        .code(1)
        .stderr("fleetd is not running: run `mise bootstrap services apply` (or start fleetd)\n");
}

#[test]
fn follow_needs_fleetd() {
    let env = TestEnv::new();
    env.fleet(&["events", "--follow"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("fleetd is not running"));
}

#[test]
fn config_show_merges() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo");
    std::fs::write(root.join(".fleet.toml"), "exec = \"ci\"\n").unwrap();
    env.fleet(&["config", "show"])
        .current_dir(&root)
        .assert()
        .success()
        .stdout(predicate::str::contains("exec = \"ci\""));
    env.fleet(&["config", "show", "--project", root.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("exec = \"ci\""));
}

#[test]
fn config_check_reports_unknown_key() {
    let env = TestEnv::new();
    let cfg = env.temp.path().join("config");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(cfg.join("config.toml"), "bogus_key = 1\n").unwrap();
    env.fleet(&["config", "check"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("bogus_key"));
}

#[test]
fn config_check_ok_and_path() {
    let env = TestEnv::new();
    env.fleet(&["config", "check"])
        .assert()
        .success()
        .stdout("ok\n");
    env.fleet(&["config", "path"])
        .assert()
        .success()
        .stdout(predicate::str::contains("config/config.toml"));
}

#[test]
fn completions_zsh() {
    let env = TestEnv::new();
    env.fleet(&["completions", "zsh"])
        .assert()
        .success()
        .stdout(predicate::str::starts_with("#compdef fleet-next"));
    env.fleet(&["completions", "bash"]).assert().success();
    env.fleet(&["completions", "fish"]).assert().success();
}

#[test]
fn ls_missing_db_is_empty_with_notice() {
    let env = TestEnv::new();
    env.fleet(&["ls"])
        .assert()
        .success()
        .stdout("")
        .stderr("fleetd down: read-only view\n");
}

#[test]
fn ls_unopenable_db_says_starting() {
    let env = TestEnv::new();
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join("fleet.db"), "not a database").unwrap();
    env.fleet(&["ls"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("fleetd is starting, retry"));
}

#[test]
fn config_show_never_prints_plaintext_token() {
    let env = TestEnv::new();
    let cfg = env.temp.path().join("config");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(
        cfg.join("config.toml"),
        "[github]\ntoken = \"ghp_FAKEPLAINTEXTTOKEN123\"\n",
    )
    .unwrap();
    env.fleet(&["config", "show"])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("ghp_FAKE").not())
        .stderr(predicate::str::contains("op://").and(predicate::str::contains("ghp_FAKE").not()));
}

#[test]
fn config_path_unknown_project_omits_repo_file() {
    let env = TestEnv::new();
    env.fleet(&["config", "path", "--project", "nosuch"])
        .current_dir(env.temp.path())
        .assert()
        .success()
        .stdout(
            predicate::str::contains("projects/nosuch.toml")
                .and(predicate::str::contains(".fleet.toml").not()),
        );
}

#[test]
fn capacity_reads_the_file_when_fleetd_is_down() {
    let env = TestEnv::new();
    seed(&env);
    env.fleet(&["capacity", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"live\":1"));
}

#[test]
fn capacity_asks_fleetd_when_it_runs() {
    use std::os::unix::fs::PermissionsExt;
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    // Only fleetd opens the database while it runs: with the file unreadable, the CLI
    // must still answer, so it went through the daemon.
    let db = env.temp.path().join("state/fleet.db");
    assert!(db.exists());
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o000)).unwrap();
    let out = env.fleet(&["capacity", "--json"]).assert().success();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    out.stdout(predicate::str::contains("\"live\":0"));
}
