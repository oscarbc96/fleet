//! M4 CLI surface. Sections: `top`, `health`, `stats`; CLI gaps (config, spawn); doctor; manage, drain, prune, events --follow.
mod cli_seed;
mod doctor_rig;
mod manage_rig;
mod support;

use support::TestEnv;

#[allow(dead_code)]
mod top_health_stats {
    use super::*;
    use std::sync::Arc;

    use fleet_orchestrator::clock::FakeClock;

    use fleet_orchestrator::paths::RunKind;

    use fleet_orchestrator::protocol::{ManagerRow, ReviewCounts, RunView, TopReply};
    use fleet_orchestrator::state::RunState;

    use fleet_orchestrator::store::Verdict;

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

    use crate::cli_seed::*;

    #[test]
    fn top_text_golden() {
        let now = 10_000;
        let view = |ticket: &str| RunView {
            id: 1,
            project: "demo".into(),
            ticket: ticket.into(),
            kind: RunKind::Work,
            attempt: 1,
            state: RunState::Running,
            exec: "local".into(),
            runtime: "claude".into(),
            persona: Some("coder".into()),
            model: Some("fake/model-a".into()),
            launch_n: 1,
            window_id: None,
            block_id: None,
            waiting_reason: None,
            question: None,
            verdict: None,
            tokens: None,
            rex_session: None,
            checks: None,
            pr: None,
            merged: false,
            run_dir: "/r".into(),
            updated_at: now - 125,
            stalled: false,
            parked: false,
            host: None,
            placed_on: None,
            host_state: None,
            review_auto: true,
            badge: None,
            fail_kind: None,
        };
        let t = TopReply {
            runs: vec![view("T-1")],
            queued: [("side".to_owned(), 2)].into(),
            review: ReviewCounts {
                pending: 3,
                changes: 1,
                fyi: 4,
            },
            managers: vec![
                ManagerRow {
                    project: "demo".into(),
                    state: "up".into(),
                    last_seen_s: Some(5),
                    open: 1,
                    queued: 0,
                },
                ManagerRow {
                    project: "side".into(),
                    state: "down".into(),
                    last_seen_s: None,
                    open: 0,
                    queued: 2,
                },
            ],
        };
        let out = fleet_orchestrator::top::render(&t, "capacity: 2 of 4 slots free", now);
        let golden = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/top.txt");
        if std::env::var("FLEET_UPDATE_GOLDEN").is_ok() {
            std::fs::write(golden, &out).unwrap();
        }
        assert_eq!(out, std::fs::read_to_string(golden).unwrap());
    }

    fn quiet_of(fresh: Option<&str>) -> i64 {
        let env = TestEnv::new();
        let now = now_s();
        let run_dir = env.temp.path().join("runs/T-1");
        std::fs::create_dir_all(&run_dir).unwrap();
        let beat = run_dir.join("beat");
        std::fs::write(&beat, "x").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&beat)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(1200))
            .unwrap();
        if let Some(rel) = fresh {
            let f = env
                .temp
                .path()
                .join(rel.replace("<run>", run_dir.to_str().unwrap()));
            let f = if rel.starts_with("<run>") {
                std::path::PathBuf::from(rel.replace("<run>", run_dir.to_str().unwrap()))
            } else {
                f
            };
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
            std::fs::write(&f, "x").unwrap();
        }
        rt().block_on(async {
            let clock = Arc::new(FakeClock::new(
                jiff::Timestamp::from_second(now - 3600).unwrap(),
            ));
            let s = open(&env, clock).await;
            running(&s, "demo", "T-1", run_dir.to_str().unwrap()).await;
        });
        let _d = env.start_fleetd();
        let v = json_out(env.fleet(&["health", "--json"]));
        v["rows"][0]["quiet"].as_i64().unwrap()
    }

    #[test]
    fn health_old_beat_is_quiet() {
        let q = quiet_of(None);
        assert!((20..=21).contains(&q), "quiet {q}");
    }

    #[test]
    fn health_fresh_transcript_is_not_quiet() {
        let q = quiet_of(Some("claude/projects/proj/L-T-1.jsonl"));
        assert_eq!(q, 0);
    }

    #[test]
    fn health_fresh_opencode_log_is_not_quiet() {
        let q = quiet_of(Some("<run>/data/opencode/log/a.log"));
        assert_eq!(q, 0);
    }

    #[test]
    fn stats_since_and_project_filter() {
        let env = TestEnv::new();
        let day = |m: u32| {
            jiff::civil::date(2026, m as i8, 10)
                .at(12, 0, 0, 0)
                .to_zoned_datetime(jiff::tz::TimeZone::system())
                .unwrap()
                .timestamp()
                .as_second()
        };
        use Verdict::*;
        seed_outcomes(
            &env,
            vec![
                outcome(
                    1,
                    "demo",
                    "claude",
                    "coder",
                    "fake/model-a",
                    Pass,
                    60,
                    1,
                    0,
                    day(1),
                    None,
                ),
                outcome(
                    2,
                    "demo",
                    "claude",
                    "coder",
                    "fake/model-a",
                    Pass,
                    60,
                    1,
                    0,
                    day(3),
                    None,
                ),
                outcome(
                    3,
                    "side",
                    "claude",
                    "coder",
                    "fake/model-a",
                    Fail,
                    60,
                    1,
                    0,
                    day(3),
                    None,
                ),
            ],
        );
        let repo = git_repo(&env, "demo");
        let n = |args: &[&str], cwd: Option<&std::path::Path>| {
            let mut c = env.fleet(args);
            if let Some(d) = cwd {
                c.current_dir(d);
            }
            let v = json_out(c);
            v.as_array()
                .unwrap()
                .iter()
                .map(|g| g["n"].as_i64().unwrap())
                .sum::<i64>()
        };
        assert_eq!(n(&["stats", "--json"], Some(&repo)), 2);
        assert_eq!(
            n(&["stats", "--json", "--since", "2026-02-01"], Some(&repo)),
            1
        );
        assert_eq!(n(&["stats", "--json", "--all-projects"], Some(&repo)), 3);
        assert_eq!(
            n(
                &["stats", "--json", "--all-projects", "--since", "2026-02-01"],
                Some(&repo)
            ),
            2
        );
    }

    #[test]
    fn stats_json_shape() {
        let env = TestEnv::new();
        seed_outcomes(
            &env,
            vec![outcome(
                1,
                "demo",
                "claude",
                "coder",
                "fake/model-a",
                Verdict::Pass,
                60,
                1,
                0,
                1_800_000_000,
                None,
            )],
        );
        let v = json_out(env.fleet(&["stats", "--json", "--all-projects"]));
        let g = &v[0];
        for k in [
            "runtime",
            "persona",
            "model",
            "n",
            "pass",
            "fail",
            "abandoned",
            "relaunched",
            "unverified",
            "stopped",
            "pass_rate",
            "median_min",
            "mean_launches",
            "mean_messages",
            "tokens",
        ] {
            assert!(g.get(k).is_some(), "missing {k} in {g}");
        }
    }

    #[test]
    fn stats_empty() {
        let env = TestEnv::new();
        env.fleet(&["stats", "--all-projects"])
            .assert()
            .success()
            .stdout("no outcomes yet\n");
    }
}

/// Section: `config --path/--project`, `spawn --rounds/--heavy` (M4 Task 7).
mod cli_gaps {
    use super::*;
    use std::fs;
    use std::time::{Duration, Instant};

    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::store::Store;
    use fleet_orchestrator::store::turso::TursoStore;

    fn git_project(env: &TestEnv) -> std::path::PathBuf {
        let root = env.temp.path().join("demo");
        fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
        fs::write(
            root.join(".fleet/tickets/T-1.md"),
            "---\nid: T-1\ntitle: Fix it\nstate: ready\n---\n\nDo it.\n",
        )
        .unwrap();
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

    #[test]
    fn config_path_and_project() {
        let env = TestEnv::new();
        let root = git_project(&env);
        env.fleet(&["config", "--project"])
            .current_dir(&root)
            .assert()
            .success()
            .stdout("demo\n");
        let expected = env.temp.path().join("config/projects/demo.toml");
        env.fleet(&["config", "--path"])
            .current_dir(&root)
            .assert()
            .success()
            .stdout(format!("{}\n", expected.display()));
        // the subcommands stay
        env.fleet(&["config", "path"])
            .current_dir(&root)
            .assert()
            .success();
    }

    #[test]
    fn heavy_conflicts_light() {
        let env = TestEnv::new();
        let root = git_project(&env);
        env.fleet(&["spawn", "T-1", "--heavy", "--light"])
            .current_dir(&root)
            .assert()
            .code(2);
    }

    #[test]
    fn spawn_rounds_rejected_for_claude() {
        let env = TestEnv::new();
        let root = git_project(&env);
        env.fleet(&["spawn", "T-1", "--rounds", "5"])
            .current_dir(&root)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("--rounds is for opencode runs"));
        env.fleet(&["spawn", "T-1", "--runtime", "claude", "--rounds", "5"])
            .current_dir(&root)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("--rounds is for opencode runs"));
    }

    #[test]
    fn spawn_rounds_stored() {
        let env = TestEnv::new();
        let rexdir = env.temp.path().join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        fs::create_dir_all(env.temp.path().join("config")).unwrap();
        // no slot: the run stays queued and no tab is opened
        fs::write(
            env.temp.path().join("config/config.toml"),
            "[capacity]\nhard_max = 0\n",
        )
        .unwrap();
        let root = git_project(&env);
        let mut d = env.start_fleetd();
        env.fleet(&[
            "spawn",
            "T-1",
            "--runtime",
            "opencode",
            "--rounds",
            "7",
            "--heavy",
            "--session",
            "session:S-test",
        ])
        .current_dir(&root)
        .env("PATH", std::env::var("PATH").unwrap())
        .assert()
        .success();
        d.stop();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let run = rt.block_on(async {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let s = TursoStore::open(
                    &env.temp.path().join("state/fleet.db"),
                    std::sync::Arc::new(SystemClock),
                )
                .await;
                if let Ok(s) = s
                    && let Some(r) = s.find_run("demo", "T-1", RunKind::Work).await.unwrap()
                {
                    return r;
                }
                assert!(Instant::now() < deadline, "run not found");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        assert_eq!(run.rounds, Some(7));
        assert_eq!(run.exec.as_str(), "local");
    }

    #[test]
    fn spawn_rounds_zero_rejected() {
        let env = TestEnv::new();
        let root = git_project(&env);
        env.fleet(&["spawn", "T-1", "--runtime", "opencode", "--rounds", "0"])
            .current_dir(&root)
            .assert()
            .code(2);
    }

    #[test]
    fn config_path_notes_an_ignoring_in_repo_file() {
        let env = TestEnv::new();
        let root = git_project(&env);
        fs::write(root.join(".fleet.toml"), "[tracker]\nbackend = \"local\"\n").unwrap();
        env.fleet(&["config", "--path"])
            .current_dir(&root)
            .assert()
            .success()
            .stderr(predicates::str::contains("personal layer is ignored"));
    }
}

mod doctor_cmd {
    use super::*;
    use std::fs;

    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::store::turso::TursoStore;

    use crate::cli_seed::rt;
    use crate::doctor_rig::{Rig, opencode_db, stub};

    #[test]
    fn doctor_missing_rex_is_miss_exit_1() {
        let rig = Rig::healthy();
        fs::remove_file(rig.stubs.join("rex")).unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 1, "{out}");
        assert!(out.contains("MISS rex "), "{out}");
    }

    #[test]
    fn doctor_op_locked_is_warn() {
        let rig = Rig::healthy();
        stub(&rig.stubs, "op", "exit 1");
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("warn op-session op not signed in"), "{out}");
    }

    #[test]
    fn doctor_opencode_only_required_when_used() {
        let rig = Rig::healthy();
        fs::remove_file(rig.stubs.join("opencode")).unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("warn opencode "), "{out}");
        rig.config("[defaults]\nruntime = \"opencode\"\n");
        let (code, out) = rig.run();
        assert_eq!(code, 1, "{out}");
        assert!(out.contains("MISS opencode "), "{out}");
        // the per-run plugin location is writable once opencode is used
        stub(&rig.stubs, "opencode", "echo 2.6.4");
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("ok   plugin "), "{out}");
    }

    #[test]
    fn doctor_seed_empty_warns() {
        let rig = Rig::healthy();
        let seed = rig
            .env
            .temp
            .path()
            .join("state/opencode-kit/seed/opencode/opencode.db");
        rt().block_on(async {
            let db = opencode_db::open(&seed).await;
            opencode_db::exec(&db, "DELETE FROM credential").await;
            db.finish().await;
        });
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(
            out.contains("warn seed ")
                && out.contains("credential")
                && out.contains("fleet seed --rebuild"),
            "{out}"
        );
        fs::remove_file(&seed).unwrap();
        let (_, out) = rig.run();
        assert!(
            out.contains("warn seed ") && out.contains("missing"),
            "{out}"
        );
    }

    #[test]
    fn doctor_bash_not_imported_warns() {
        let mut rig = Rig::healthy();
        let (_, out) = rig.run();
        assert!(!out.contains("bash-state"), "{out}");
        let bash = rig.env.temp.path().join("bash");
        fs::create_dir_all(&bash).unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(
            out.contains(&format!(
                "warn bash-state bash state at {} not imported: fleet import --dry-run",
                bash.display()
            )),
            "{out}"
        );
        // once something was imported the warning goes away (fleetd holds the write lock)
        drop(rig._d.take());
        let db = rig.env.temp.path().join("state/fleet.db");
        rt().block_on(async {
            use fleet_orchestrator::store::Store;
            let s = TursoStore::open(&db, std::sync::Arc::new(SystemClock))
                .await
                .unwrap();
            s.import_mark("bash", "k", "t", 1).await.unwrap();
        });
        let (_, out) = rig.run();
        assert!(!out.contains("bash-state"), "{out}");
    }

    #[test]
    fn doctor_config_error_does_not_hide_other_checks() {
        let rig = Rig::healthy();
        rig.config("[defaults\nbroken");
        let (code, out) = rig.run();
        assert_eq!(code, 1, "{out}");
        assert!(out.contains("MISS config "), "{out}");
        assert!(out.contains("ok   fleetd "), "{out}");
        assert!(out.contains("ok   rex-actions "), "{out}");
        assert!(out.contains("ok   claude "), "{out}");
    }

    #[test]
    fn doctor_config_warning_is_warn() {
        let rig = Rig::healthy();
        // an unknown personal layer key is a warning, never an error
        rig.config("[tracker]\nbackend = \"local\"\n");
        let (_, out) = rig.run();
        assert!(!out.contains("MISS config"), "{out}");
    }

    #[test]
    fn doctor_project_layer_selecting_opencode_is_required() {
        let mut rig = Rig::healthy();
        fs::remove_file(rig.stubs.join("opencode")).unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("warn opencode "), "{out}");
        // register a project whose own .fleet.toml selects opencode (fleetd holds the write lock)
        drop(rig._d.take());
        let root = rig.env.temp.path().join("proj");
        fs::create_dir_all(&root).unwrap();
        fs::write(
            root.join(".fleet.toml"),
            "[defaults]\nruntime = \"opencode\"\n",
        )
        .unwrap();
        let db = rig.env.temp.path().join("state/fleet.db");
        rt().block_on(async {
            use fleet_orchestrator::store::Store;
            let s = TursoStore::open(&db, std::sync::Arc::new(SystemClock))
                .await
                .unwrap();
            s.upsert_project(&fleet_orchestrator::project::Project {
                name: "proj".into(),
                root: root.clone(),
            })
            .await
            .unwrap();
        });
        let (_, out) = rig.run();
        assert!(out.contains("MISS opencode "), "{out}");
        assert!(out.contains("plugin "), "{out}");
    }

    #[test]
    fn doctor_plugin_write_failure_is_miss() {
        let rig = Rig::healthy();
        rig.config("[defaults]\nruntime = \"opencode\"\n");
        // the per-run plugin lands under the runs dir: a file where it must go
        let runs = rig.env.temp.path().join("state/runs");
        let _ = fs::remove_dir_all(&runs);
        fs::write(&runs, b"x").unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 1, "{out}");
        assert!(out.contains("MISS plugin cannot write "), "{out}");
    }

    #[test]
    fn doctor_unreadable_seed_warns() {
        let rig = Rig::healthy();
        let seed = rig
            .env
            .temp
            .path()
            .join("state/opencode-kit/seed/opencode/opencode.db");
        fs::write(&seed, vec![0x41u8; 4096]).unwrap();
        let (code, out) = rig.run();
        assert_eq!(code, 0, "{out}");
        assert!(
            out.contains("warn seed ") && out.contains("fleet seed --rebuild"),
            "{out}"
        );
    }

    #[test]
    fn doctor_fleetd_version_mismatch_is_miss() {
        use std::io::{BufRead, BufReader, Write};
        let mut rig = Rig::healthy();
        drop(rig._d.take());
        let sock = rig.env.socket_path();
        let _ = fs::remove_file(&sock);
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let t = std::thread::spawn(move || {
            if let Some(stream) =
                support::accept_timeout(&listener, std::time::Duration::from_secs(20))
            {
                let mut line = String::new();
                let mut r = BufReader::new(stream.try_clone().unwrap());
                if r.read_line(&mut line).is_ok() {
                    let id =
                        serde_json::from_str::<serde_json::Value>(&line).unwrap()["id"].clone();
                    let reply = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {"daemon_version": "0.0.1", "protocol": [1, 0], "pid": 1, "socket": "x"},
                    });
                    let mut w = stream;
                    let _ = writeln!(w, "{reply}");
                }
            }
        });
        let (code, out) = rig.run();
        t.join().unwrap();
        assert_eq!(code, 1, "{out}");
        assert!(
            out.contains("MISS fleetd version 0.0.1 differs from the CLI"),
            "{out}"
        );
    }

    #[test]
    fn doctor_bash_state_warns_without_a_db() {
        let env = TestEnv::new();
        fs::create_dir_all(env.temp.path().join("bash")).unwrap();
        let out = env.fleet(&["doctor"]).output().unwrap();
        let text = String::from_utf8_lossy(&out.stdout).into_owned();
        assert!(text.contains("warn bash-state bash state at "), "{text}");
    }
}

/// `manage`, `drain`, `prune` and `events --follow` across a fleetd restart.
mod manage_drain_prune {
    use super::*;

    use std::time::{Duration, Instant};

    use fleet_orchestrator::paths::RunKind;

    use crate::manage_rig::*;
    #[test]
    fn prune_dry_run_changes_nothing() {
        let rig = Rig::new("");
        let dir;
        {
            let s = old_store(&rig);
            dir = closed_run(&rig, &s, "T-1", RunKind::Work, &FOUR);
        }
        let _d = rig.start();
        let out = rig.ok(&rig.repo, &["prune", "--dry-run"]);
        let day = old_day();
        assert!(
            out.contains(&format!("would archive demo/T-1 -> archive/demo/T-1-{day}")),
            "{out}"
        );
        assert!(dir.join("transcript.log").exists());
        assert!(!rig.state().join("archive").exists());
        // newer than the cutoff: left alone
        let none = rig.ok(&rig.repo, &["prune", "--days", "100000", "--dry-run"]);
        assert!(none.contains("nothing to archive"), "{none}");
    }

    #[test]
    fn prune_suffixes_collisions() {
        let rig = Rig::new("");
        {
            let s = old_store(&rig);
            closed_run(&rig, &s, "T-1", RunKind::Work, &FOUR);
            closed_run(&rig, &s, "T-1", RunKind::Review, &FOUR);
        }
        let _d = rig.start();
        let out = rig.ok(&rig.repo, &["prune"]);
        let day = old_day();
        assert!(out.contains(&format!("archive/demo/T-1-{day}\n")), "{out}");
        assert!(
            out.contains(&format!("archive/demo/T-1-{day}.1\n")),
            "{out}"
        );
        assert!(
            rig.state()
                .join(format!("archive/demo/T-1-{day}.1/report.md"))
                .is_file()
        );
    }

    /// Run `fleet events --follow` and collect its stdout lines on a channel.
    fn follow(rig: &Rig) -> (support::ChildGuard, std::sync::mpsc::Receiver<String>) {
        use std::io::BufRead;
        let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_fleet"));
        c.args(["events", "--follow", "--all"])
            .env_clear()
            .envs(rig.env.env_vars())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit());
        let mut child = support::ChildGuard(c.spawn().unwrap());
        let out = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for l in std::io::BufReader::new(out).lines().map_while(Result::ok) {
                let _ = tx.send(l);
            }
        });
        (child, rx)
    }

    fn next_with(rx: &std::sync::mpsc::Receiver<String>, what: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let l = rx
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no line with {what:?}; saw {seen:?}"));
            seen.push(l.clone());
            if l.contains(what) {
                return l;
            }
        }
    }

    /// One JANITOR event: it goes through the hub, so live subscribers are woken.
    fn emit(rig: &Rig) {
        rig.ok(&rig.repo, &["janitor", "--force"]);
    }

    enum Restart {
        /// Stop fleetd, wait, start it again.
        Stop(Duration),
        /// The upgrade path: `shutdown {restart: true}` (exit 75), then the service manager
        /// (here the test) starts the new fleetd.
        Upgrade,
    }

    fn restart_and_check(rig: &Rig, how: Restart) {
        let mut d = rig.start();
        let (mut child, rx) = follow(rig);
        emit(rig);
        let first = next_with(&rx, "JANITOR");
        // fleetd goes away: the follower stays up and prints nothing
        match how {
            Restart::Stop(gap) => {
                d.stop();
                std::thread::sleep(gap);
            }
            Restart::Upgrade => {
                use fleet_orchestrator::protocol::ShutdownParams;
                let vars = rig.env.env_vars();
                let paths = fleet_orchestrator::paths::Paths::from_lookup(|k| {
                    vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone())
                });
                let mut c = fleet_orchestrator::rpc::client::Client::connect(&paths).unwrap();
                let _: serde_json::Value = c
                    .call("shutdown", &ShutdownParams { restart: true })
                    .unwrap();
                assert_eq!(d.wait_exit().code(), Some(75), "restart exit code");
                std::thread::sleep(Duration::from_secs(1));
            }
        }
        assert!(child.0.try_wait().unwrap().is_none(), "follower exited");
        let _d2 = rig.start();
        emit(rig);
        let second = next_with(&rx, "JANITOR");
        assert_ne!(first, second, "an event was printed twice");
        assert!(child.0.try_wait().unwrap().is_none(), "follower exited");
        // nothing printed twice
        let rest: Vec<String> =
            std::iter::from_fn(|| rx.recv_timeout(Duration::from_millis(500)).ok()).collect();
        assert!(
            !rest.iter().any(|l| *l == first || *l == second),
            "event repeated: {rest:?}"
        );
    }

    #[test]
    fn events_follow_reconnects_after_daemon_restart() {
        let rig = Rig::new("");
        restart_and_check(&rig, Restart::Stop(Duration::from_millis(100)));
    }

    #[test]
    fn events_follow_survives_upgrade_exec() {
        let rig = Rig::new("");
        restart_and_check(&rig, Restart::Upgrade);
    }
}
