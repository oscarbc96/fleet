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
            root: env.temp.path().join("demo"),
        })
        .await
        .unwrap();
        for (ticket, closed) in [("T-1", false), ("T-2", true)] {
            let run = s
                .insert_run(NewRun {
                    requires: Vec::new(),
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
                    run_dir: format!("/r/{ticket}").into(),
                    rex_session: None,
                    priority: 0,
                    review_sha: None,
                    rounds: None,
                    oc_session: None,
                })
                .await
                .unwrap();
            assert!(s.claim_queued(run.id).await.unwrap());
            s.insert_launch(NewLaunch {
                claude_home: None,
                id: format!("L-{ticket}"),
                run_id: run.id,
                account: None,
                runtime: None,
                model: None,
                host: None,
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
        .stdout(predicate::str::starts_with("#compdef fleet"));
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
        .stdout(predicate::str::contains("\"live\":1"))
        .stdout(predicate::str::contains("\"hosts\":null"));
}

#[test]
fn capacity_text_says_hosts_unknown_when_fleetd_is_down() {
    let env = TestEnv::new();
    seed(&env);
    env.fleet(&["capacity"])
        .assert()
        .success()
        .stdout(predicate::str::contains("hosts: fleetd not running"));
}

#[test]
fn capacity_reports_a_socket_error_instead_of_saying_fleetd_is_down() {
    use std::os::unix::fs::PermissionsExt;
    let env = TestEnv::new();
    seed(&env);
    let state = env.temp.path().join("state");
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o000)).unwrap();
    let out = env.fleet(&["capacity"]).output().unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "{text}");
    assert!(!text.contains("fleetd not running"), "{text}");
}

#[test]
fn capacity_asks_fleetd_when_it_runs() {
    use std::os::unix::fs::PermissionsExt;
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    // Only fleetd opens the database while it runs: with the file unreadable, the CLI
    // must still answer, so it went through the daemon.
    let db = env.temp.path().join("state/fleet.db");
    // fleetd is ready once an `ls` round trip no longer reports it down
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let out = env.fleet(&["ls"]).output().unwrap();
        if out.status.success() && !String::from_utf8_lossy(&out.stderr).contains("fleetd down") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "fleetd never came up");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(db.exists());
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o000)).unwrap();
    let out = env.fleet(&["capacity", "--json"]).assert().success();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    out.stdout(
        predicate::str::contains("\"live\":0").and(predicate::str::contains("\"hosts\":[]")),
    );
}

#[test]
fn janitor_dry_run_lists_actions() {
    let env = TestEnv::new();
    seed(&env);
    let junk = env.temp.path().join("junk");
    std::fs::create_dir_all(&junk).unwrap();
    std::fs::write(junk.join("blob"), vec![0u8; 4096]).unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(10 * 86_400);
    for p in [junk.join("blob"), junk.clone()] {
        std::fs::File::open(&p).unwrap().set_modified(old).unwrap();
    }
    let cfg = env.temp.path().join("config");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(
        cfg.join("config.toml"),
        format!(
            "[janitor]\nfree_gb_min = 100000000\nextra_paths = [\"{}\"]\n",
            junk.display()
        ),
    )
    .unwrap();
    let lsof = env.temp.path().join("lsof");
    std::fs::write(&lsof, "#!/bin/sh\nprintf 'p1\\nfcwd\\nn/zz-live\\n'\n").unwrap();
    std::fs::set_permissions(&lsof, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    env.fleet(&["janitor", "--dry-run"])
        .env("FLEET_LSOF_BIN", &lsof)
        .env("TMPDIR", env.temp.path().join("tmp"))
        .assert()
        .success()
        .stdout(predicate::str::contains("would remove extra"))
        .stdout(predicate::str::contains("junk"))
        .stdout(predicate::str::contains("free now"));
    assert!(junk.exists(), "dry run removed it");
}

#[test]
fn janitor_without_fleetd_refuses_real_run() {
    let env = TestEnv::new();
    env.fleet(&["janitor", "--force"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("fleetd is not running"));
}

#[test]
fn janitor_asks_fleetd_when_it_runs() {
    let env = TestEnv::new();
    let _d = env.start_fleetd();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let out = env.fleet(&["ls"]).output().unwrap();
        if out.status.success() && !String::from_utf8_lossy(&out.stderr).contains("fleetd down") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "fleetd never came up");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    env.fleet(&["janitor", "--dry-run", "--force"])
        .env("TMPDIR", env.temp.path().join("tmp"))
        .assert()
        .success()
        .stdout(predicate::str::contains("freed 0.0 GB, free now"));
}

/// One running remote run on host `vm`, flagged stalled, through the real store.
fn seed_remote_stalled(env: &TestEnv) {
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
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Remote,
                exec_host: Some("vm".into()),
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: "/r/T-1".into(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        assert!(s.claim_queued(run.id).await.unwrap());
        s.insert_launch(NewLaunch {
            claude_home: None,
            id: "L-T-1".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
        s.set_stalled(run.id, Some(1_000)).await.unwrap();
    });
}

#[test]
fn ls_shows_remote_host_and_stalled_with_fleetd_down() {
    let env = TestEnv::new();
    seed_remote_stalled(&env);
    env.fleet(&["ls"])
        .assert()
        .success()
        .stdout(predicate::str::contains("remote:vm").and(predicate::str::contains("stalled")));
}

fn tree_len(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |d| d.count())
}

/// `janitor` and `vm` reject an unknown flag or stray argument at parse time (exit 2): no janitor
/// pass, no log, no state and no host call happens first.
#[test]
fn janitor_and_vm_reject_unknown_flags_before_any_side_effect() {
    let env = TestEnv::new();
    let cases: [&[&str]; 5] = [
        &["janitor", "--bogus"],
        &["janitor", "extra"],
        &["janitor", "--dry-run", "--bogus"],
        &["vm", "sync", "extra"],
        &["vm", "run", "--bogus", "--", "ls"],
    ];
    for args in cases {
        env.fleet(args)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("error:"));
    }
    for d in ["state", "logs", "config"] {
        assert_eq!(
            tree_len(&env.temp.path().join(d)),
            0,
            "{d} was written by a rejected command"
        );
    }
    assert!(!env.temp.path().join("host-calls.log").exists());
}

#[test]
fn spawn_outside_a_rex_pane_says_to_pass_a_session() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let rex = env.temp.path().join("fakerex");
    std::fs::create_dir_all(&rex).unwrap();
    std::fs::write(rex.join("no_pane"), "").unwrap();
    let _d = env.start_fleetd();
    env.fleet(&["spawn", "T-1"])
        .current_dir(&repo)
        .env(
            "FLEET_REX_BIN",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", &rex)
        .assert()
        .code(1)
        .stderr(predicate::str::contains(
            "no Rex session here: pass --session NAME",
        ));
}

/// The session of a worker host is its own: none of the hub's is looked up or accepted.
#[test]
fn spawn_on_a_worker_host_takes_no_session_of_the_hub() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    std::fs::write(repo.join("brief.md"), "# b\n").unwrap();
    std::fs::create_dir_all(env.temp.path().join("config")).unwrap();
    std::fs::write(
        env.temp.path().join("config/config.toml"),
        "[machine]\nname = \"mac\"\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n\
         [[hosts]]\nname = \"vm\"\nrex = \"vm\"\nrole = \"worker\"\n\
         key_ref = \"op://vault/vm/key\"\ntailnet = \"vm.example.ts.net\"\naccept = [\"demo\"]\n[requires]\nhosts = [\"vm\"]\n",
    )
    .unwrap();
    let rex = env.temp.path().join("fakerex");
    std::fs::create_dir_all(&rex).unwrap();
    std::fs::write(rex.join("no_pane"), "").unwrap();
    let _d = env.start_fleetd();
    let spawn = |args: &[&str]| {
        let mut c = env.fleet(&["spawn", "T-1", "--host", "vm", "--brief", "brief.md"]);
        c.args(args)
            .current_dir(&repo)
            .env(
                "FLEET_REX_BIN",
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
            )
            .env("FAKE_REX_DIR", &rex);
        c.assert()
    };
    spawn(&["--session", "work"])
        .code(1)
        .stderr(predicate::str::contains(
            "host vm uses its own session: drop --session",
        ));
    spawn(&[])
        .success()
        .stdout(predicate::str::contains("\"rex_session\":null"));
}

/// A project that may use a worker host: the CLI leaves its configured label to fleetd, so the
/// run follows the config; a session given by hand is sent.
#[test]
fn spawn_leaves_the_configured_session_out_when_a_host_may_take_the_run() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    std::fs::write(repo.join("brief.md"), "# b\n").unwrap();
    std::fs::create_dir_all(env.temp.path().join("config")).unwrap();
    std::fs::write(
        env.temp.path().join("config/config.toml"),
        "rex_session = \"hub-only\"\n[machine]\nname = \"mac\"\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n\
         [[hosts]]\nname = \"vm\"\nrex = \"vm\"\nrole = \"worker\"\n\
         key_ref = \"op://vault/vm/key\"\ntailnet = \"vm.example.ts.net\"\naccept = [\"demo\"]\n[requires]\nhosts = [\"vm\"]\n",
    )
    .unwrap();
    let rex = env.temp.path().join("fakerex");
    std::fs::create_dir_all(&rex).unwrap();
    let _d = env.start_fleetd();
    for (ticket, args, want) in [
        ("T-1", &[][..], "\"rex_session\":null"),
        ("T-2", &["--session", "work"], "\"rex_session\":\"work\""),
    ] {
        env.fleet(&["spawn", ticket, "--brief", "brief.md"])
            .args(args)
            .current_dir(&repo)
            .env(
                "FLEET_REX_BIN",
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
            )
            .env("FAKE_REX_DIR", &rex)
            .assert()
            .success()
            .stdout(predicate::str::contains(want));
    }
}

#[test]
fn account_add_outside_a_rex_pane_gives_advice_it_accepts() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let rex = env.temp.path().join("fakerex");
    std::fs::create_dir_all(&rex).unwrap();
    std::fs::write(rex.join("no_pane"), "").unwrap();
    env.fleet(&["account", "add", "work", "--runtime", "claude"])
        .current_dir(&repo)
        .env(
            "FLEET_REX_BIN",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", &rex)
        .assert()
        .code(1)
        .stderr(predicate::str::contains(
            "no Rex session here: run it in a Rex tab, or set REX_SESSION to a session id",
        ))
        .stderr(predicate::str::contains("--session").not());
}

/// `spawn --host vm` stored no session: `relaunch --host local` sends the caller's, as spawn
/// does, and without one the run stays as it is.
#[test]
fn relaunch_to_the_hub_takes_the_callers_session() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    std::fs::write(repo.join("brief.md"), "# b\n").unwrap();
    std::fs::create_dir_all(env.temp.path().join("config")).unwrap();
    std::fs::write(
        env.temp.path().join("config/config.toml"),
        "[machine]\nname = \"mac\"\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n\
         [[hosts]]\nname = \"vm\"\nrex = \"vm\"\nrole = \"worker\"\n\
         key_ref = \"op://vault/vm/key\"\ntailnet = \"vm.example.ts.net\"\naccept = [\"demo\"]\n\
         [requires]\nhosts = [\"vm\", \"local\"]\n",
    )
    .unwrap();
    let rex = env.temp.path().join("fakerex");
    std::fs::create_dir_all(&rex).unwrap();
    std::fs::write(rex.join("no_pane"), "").unwrap();
    let fake = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex");
    let mut daemon = env.fleetd_command();
    daemon.env("FLEET_REX_BIN", fake).env("FAKE_REX_DIR", &rex);
    let _d = support::start_daemon(daemon, env.socket_path(), support::WAIT);
    let fleet = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&repo)
            .env("FLEET_REX_BIN", fake)
            .env("FAKE_REX_DIR", &rex);
        c
    };
    fleet(&["spawn", "T-1", "--host", "vm", "--brief", "brief.md"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"rex_session\":null"));

    fleet(&["relaunch", "T-1", "--host", "local", "--force"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("not moved").and(predicate::str::contains("Rex session")));
    fleet(&["get", "T-1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("queued"));

    fleet(&["relaunch", "T-1", "--host", "local", "--force"])
        .env("REX_SESSION", "session:S-cli")
        .assert()
        .success();
    fleet(&["get", "T-1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("session:S-cli"));
}

fn add_event(env: &TestEnv) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::events::EventKind;
    use fleet_orchestrator::store::{Store, turso::TursoStore};
    let db = env.temp.path().join("state/fleet.db");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&db, std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        let event = EventKind::TrackerSync.new_event(Some("demo"), None, None, "synced");
        s.append_event(event).await.unwrap();
    });
}

/// Run `fleet` with a stdout nobody reads any more, as after `fleet ls | head`.
fn closed_stdout(env: &TestEnv, args: &[&str]) -> std::process::Output {
    closed_stdout_in(env, env.temp.path(), args)
}

fn closed_stdout_in(env: &TestEnv, cwd: &std::path::Path, args: &[&str]) -> std::process::Output {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    std::process::Command::new(env!("CARGO_BIN_EXE_fleet"))
        .env_clear()
        .envs(env.env_vars())
        .args(args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(writer)
        .stderr(std::process::Stdio::piped())
        .output()
        .unwrap()
}

#[test]
fn a_closed_stdout_does_not_stop_init_half_way() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let out = closed_stdout_in(&env, &repo, &["init", "--auto"]);
    let err = String::from_utf8_lossy(&out.stderr);
    let personal = env.temp.path().join("config/projects/demo.toml");
    assert!(personal.is_file(), "{err}");
    assert!(
        !err.contains("panic") && !err.contains("Broken pipe"),
        "{err}"
    );
}

#[test]
fn a_closed_stdout_does_not_stop_account_add_half_way() {
    let env = TestEnv::new();
    let args = [
        "account",
        "add",
        "work",
        "--runtime",
        "claude",
        "--no-login",
    ];
    let out = closed_stdout_in(&env, env.temp.path(), &args);
    let err = String::from_utf8_lossy(&out.stderr);
    let home = env.paths().home.join(".claude-accounts/work");
    assert!(home.is_dir(), "{home:?}: {err}");
    assert!(
        !err.contains("panic") && !err.contains("Broken pipe"),
        "{err}"
    );
}

#[test]
fn dash_on_a_closed_stdout_ends_quietly() {
    let env = TestEnv::new();
    let out = closed_stdout(&env, &["dash"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!((out.status.code(), &*err), (Some(141), ""));
}

#[test]
fn a_closed_stdout_ends_the_command_quietly() {
    let env = TestEnv::new();
    seed(&env);
    // `events` reads from the daemon, and prints only when there is one
    add_event(&env);
    let _fleetd = env.start_fleetd();
    let cases: [&[&str]; 4] = [
        &["ls", "--all", "--json"],
        &["ls", "--all"],
        &["completions", "zsh"],
        &["events", "--all"],
    ];
    for args in cases {
        let out = closed_stdout(&env, args);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !err.contains("panic") && !err.contains("Broken pipe"),
            "{args:?}: {err}"
        );
        assert_eq!(out.status.code(), Some(141), "{args:?}: {err}");
    }
}

#[test]
fn capacity_shows_the_battery_hold_of_fleetd() {
    use std::os::unix::fs::PermissionsExt;
    let env = TestEnv::new();
    let pmset = env.temp.path().join("pmset-low");
    std::fs::write(
        &pmset,
        "#!/bin/sh\nprintf \"Now drawing from 'Battery Power'\\n -InternalBattery-0 (id=1)\\t19%%; discharging; 1:00 remaining\\n\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&pmset, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut cmd = env.fleetd_command();
    cmd.env("FLEET_PMSET_BIN", &pmset);
    let _d = support::start_daemon(cmd, env.socket_path(), std::time::Duration::from_secs(60));
    let hold = "battery 19% (no spawn until AC or 25%)";
    // the first daemon tick after start records the hold
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let v = loop {
        let out = env.fleet(&["capacity", "--json"]).output().unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        if v["limit"] == hold || std::time::Instant::now() > deadline {
            break v;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    };
    assert_eq!(v["slots"], 0, "{v}");
    assert_eq!(v["light_slots"], 0, "{v}");
    assert_eq!(v["limit"], hold, "{v}");
    assert_eq!(v["light_limit"], hold, "{v}");
    env.fleet(&["capacity"])
        .assert()
        .success()
        .stdout(predicate::str::starts_with(format!(
            "slots 0 (limited by {hold})"
        )))
        .stdout(predicate::str::contains("light slots 0"));
}
