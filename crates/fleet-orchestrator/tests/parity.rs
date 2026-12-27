//! Parity suite: one test per bash parity bullet (docs/parity.md). Each drives the built `fleet`
//! and `fleetd` with fakes only (fake Rex, fake opencode, host fakes) and asserts what bash showed.
//! Moved owner tests keep their owner's fixture module (F21: move, never copy).
mod autostart_fx;
mod cli_seed;
mod doctor_rig;
mod events_support;
mod fake_store;
mod guard_fx;
mod manage_rig;
use doctor_rig::opencode_db;
mod failover_fx;
mod import_fx;
mod liveness_fx;
mod opencode_fx;
mod power_fx;
mod queue_fx;
mod supervise_fx;
mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::{FakeClock, SystemClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard;
use fleet_orchestrator::ops::{self, SayOutcome};
use fleet_orchestrator::protocol::SpawnOverrides;
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::Verdict;
use fleet_orchestrator::worker::handle_rpc;
use support::TestEnv;
use support::fake_store::{FakeStore, set_params};

use cli_seed::{
    group, json_out, manager, new_run, now_s, open, outcome, rt, running, seed_outcomes, toks,
};
use doctor_rig::Rig as DoctorRig;
use fleet_orchestrator::opencode;
use fleet_orchestrator::paths::RunKind;
use guard_fx::{files, spec};
use manage_rig::{FOUR, Rig, closed_run, old_day, old_store};
use opencode_fx::{Fx, run_session, split_window};
use std::fs;

#[test]
fn p03_doctor_full() {
    let rig = DoctorRig::healthy();
    let (code, out) = rig.run();
    assert_eq!(code, 0, "{out}");
    for line in out.lines() {
        assert!(line.starts_with("ok  "), "{out}");
    }
    for name in ["fleetd", "rex", "claude", "git", "op", "gh", "opencode"] {
        assert!(out.contains(&format!("ok   {name} ")), "{name}: {out}");
    }
    assert!(out.contains("ok   opencode 2.6.4"), "{out}");
    assert!(out.contains("ok   seed "), "{out}");
    assert!(out.contains("ok   config clean"), "{out}");
}

#[test]
fn p04_health_quiet_time() {
    let env = TestEnv::new();
    let now = now_s();
    let run_dir = env.temp.path().join("runs/T-1");
    std::fs::create_dir_all(&run_dir).unwrap();
    let beat = run_dir.join("beat");
    std::fs::write(&beat, "x").unwrap();
    let f = std::fs::File::options().write(true).open(&beat).unwrap();
    f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(600))
        .unwrap();
    rt().block_on(async {
        // everything else in the store happened an hour ago
        let clock = Arc::new(FakeClock::new(
            jiff::Timestamp::from_second(now - 3600).unwrap(),
        ));
        let s = open(&env, clock).await;
        let id = running(&s, "demo", "T-1", run_dir.to_str().unwrap()).await;
        s.set_launch_nudge("L-T-1", 2, now - 1800, None)
            .await
            .unwrap();
        s.set_limited_until(id, Some(now + 3600)).await.unwrap();
    });
    let _d = env.start_fleetd();
    let v = json_out(env.fleet(&["health", "--json"]));
    assert!(v["uptime_s"].as_i64().unwrap() >= 0);
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{v}");
    let r = &rows[0];
    assert_eq!(r["ticket"], "T-1");
    assert_eq!(r["runtime"], "claude");
    assert_eq!(r["state"], "running");
    assert_eq!(r["nudges"], 2);
    let q = r["quiet"].as_i64().unwrap();
    assert!((10..=11).contains(&q), "quiet {q}");
    assert!(r["limited_until"].as_i64().unwrap() > now);
    let out = env
        .fleet(&["health"])
        .assert()
        .success()
        .get_output()
        .clone();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.starts_with("fleetd up "), "{text}");
    assert!(
        text.lines().next().unwrap().contains(", last tick "),
        "{text}"
    );
    assert!(text.contains("T-1") && text.contains("running"), "{text}");
}

#[test]
fn p06_manage_dir_and_all() {
    let rig = Rig::new("");
    let _d = rig.start();
    let out = rig.ok(&rig.repo, &["manage"]);
    assert!(out.contains("opened demo"), "{out}");
    let w = rig.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    for want in [
        "demo-manager",
        "-s S-test",
        "-c ",
        "--keep-open",
        "-- claude --model opus --permission-mode bypassPermissions -n demo-manager",
        "fleet-manager skill",
    ] {
        assert!(w[0].contains(want), "missing {want:?} in {}", w[0]);
    }
    // an explicit directory and session
    let other = rig.ok(
        rig.env.temp.path(),
        &["manage", rig.repo.to_str().unwrap(), "S-other"],
    );
    assert!(other.contains("opened demo"), "{other}");
    assert!(rig.windows()[1].contains("-s S-other"));

    // `--all`: a manager for every project with open runs, skipped again while a recent one stands
    let idle = rig.ok(&rig.repo, &["manage", "--all"]);
    assert!(idle.contains("no project needs a manager"), "{idle}");
    rig.brief("T-1");
    rig.ok(&rig.repo, &["spawn", "T-1"]);
    wait_for("T-1 running", 20, || state_of(&rig, "T-1") == "running");
    let all = rig.ok(&rig.repo, &["manage", "--all"]);
    assert!(all.contains("skip demo: manager opened"), "{all}");
    let again = rig.ok(&rig.repo, &["manage", "--all"]);
    assert!(again.contains("skip demo: manager opened"), "{again}");
}

#[test]
fn p14_prune_archives() {
    let rig = Rig::new("");
    let dir;
    {
        let s = old_store(&rig);
        dir = closed_run(&rig, &s, "T-1", RunKind::Work, &FOUR);
    }
    let _d = rig.start();
    let out = rig.ok(&rig.repo, &["prune", "--days", "14"]);
    let day = old_day();
    assert!(
        out.contains(&format!("archived demo/T-1 -> archive/demo/T-1-{day}")),
        "{out}"
    );
    let dest = rig.state().join(format!("archive/demo/T-1-{day}"));
    let mut names: Vec<String> = std::fs::read_dir(&dest)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["brief.md", "meta.json", "report.md", "status"]);
    assert!(!dir.exists(), "run dir left behind");
}

#[test]
fn p15_drain_cli() {
    let rig = Rig::new("[requires]\nmax_workers = 0\n");
    let _d = rig.start();
    rig.brief("T-1");
    rig.ok(&rig.repo, &["spawn", "T-1"]);
    let first = rig.ok(&rig.repo, &["drain", "--project", "demo"]);
    assert!(first.contains("queued demo/T-1: project cap 0"), "{first}");
    assert!(rig.windows().is_empty());
    std::fs::write(rig.repo.join(".fleet.toml"), "").unwrap();
    let second = rig.ok(&rig.repo, &["drain", "--project", "demo"]);
    assert!(second.contains("started demo/T-1"), "{second}");
    assert_eq!(rig.windows().len(), 1);
    let log = std::fs::read_to_string(rig.state().join("runs/demo/drain.log")).unwrap();
    assert!(log.contains(" STARTED T-1 "), "{log}");
    assert!(log.contains(" WAITING T-1 "), "{log}");
    // another project's filter prints nothing about demo
    let none = rig.ok(&rig.repo, &["drain", "--project", "side"]);
    assert!(none.contains("nothing queued"), "{none}");
}

#[test]
fn p17_top_json_managers() {
    let env = TestEnv::new();
    let now = now_s();
    // no slot: the queue pass never starts the queued run, whatever the machine load is
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[capacity]\nhard_max = 0\n",
    )
    .unwrap();
    rt().block_on(async {
        let s = open(&env, Arc::new(SystemClock)).await;
        running(&s, "demo", "T-1", "/r/T-1").await;
        // a queued run for `side`: nothing attached, seen 100 s ago
        s.insert_run(new_run("side", "GH-7", "/r/GH-7"))
            .await
            .unwrap();
        s.touch_consumer("manager:side", now - 100).await.unwrap();
        // a project with only a long-gone consumer
        s.touch_consumer("manager:old", now - 100_000)
            .await
            .unwrap();
        // a closed run: only `top --all` lists it
        let done = new_run("demo", "T-0", "/r/T-0");
        let done = s.insert_run(done).await.unwrap();
        s.transition(done.id, RunState::Closed, Cause::Cancel, None)
            .await
            .unwrap();
    });
    let _d = env.start_fleetd();
    let _follow = support::ChildGuard(
        std::process::Command::new(env!("CARGO_BIN_EXE_fleet"))
            .args(["events", "--follow", "--project", "demo"])
            .env_clear()
            .envs(env.env_vars())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = std::time::Instant::now() + support::WAIT;
    let v = loop {
        let v = json_out(env.fleet(&["top", "--json"]));
        if manager(&v, "demo")["state"] == "up" {
            break v;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "demo never attached: {v}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    for k in ["runs", "queued", "capacity", "review", "managers"] {
        assert!(v.get(k).is_some(), "missing {k} in {v}");
    }
    let run = &v["runs"][0];
    for k in [
        "project", "ticket", "state", "worker", "age", "proc", "last",
    ] {
        assert!(run.get(k).is_some(), "missing {k} in {run}");
    }
    assert_eq!(run["ticket"], "T-1");
    assert_eq!(v["queued"]["side"], 1);
    assert_eq!(v["review"]["pending"], 0);
    assert!(v["capacity"].get("slots").is_some(), "{v}");
    let tickets = |v: &serde_json::Value| -> Vec<String> {
        v["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["ticket"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(tickets(&v), ["T-1"], "closed runs are hidden: {v}");
    let all = json_out(env.fleet(&["top", "--all", "--json"]));
    let mut got = tickets(&all);
    got.sort();
    assert_eq!(got, ["T-0", "T-1"], "{all}");
    assert_eq!(manager(&v, "demo")["open"], 1);
    assert_eq!(manager(&v, "side")["state"], "stale");
    assert_eq!(manager(&v, "side")["queued"], 1);
    assert_eq!(manager(&v, "old")["state"], "down");
    assert!(manager(&v, "side")["last_seen_s"].as_i64().unwrap() >= 100);

    // text mode: the run rows, the queue line, capacity, the review queue and the managers
    let out = env.fleet(&["top"]).assert().success().get_output().clone();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("PROJECT") && text.contains("T-1") && text.contains("running"),
        "{text}"
    );
    assert!(!text.contains("T-0"), "{text}");
    assert!(text.contains("side: 1 queued"), "{text}");
    assert!(text.contains("review queue: 0 pending"), "{text}");
    assert!(text.contains("MANAGERS"), "{text}");
    for (project, state) in [("demo", "up"), ("side", "stale"), ("old", "down")] {
        let row = text
            .lines()
            .find(|l| l.starts_with(project) && l.contains(state))
            .unwrap_or_else(|| panic!("no {project} {state} row: {text}"));
        assert!(!row.is_empty());
    }
}

#[tokio::test]
async fn p18_set_failed() {
    for from in [RunState::Running, RunState::Blocked, RunState::Review] {
        let store = FakeStore::with_run("/r", from, "l1").await;
        let mut p = set_params("l1", WorkerState::Failed);
        p.note = Some("gave up".into());
        handle_rpc(&store.s, "set", serde_json::to_value(p).unwrap())
            .await
            .unwrap();
        assert_eq!(store.state("/r").await, RunState::Failed, "from {from:?}");
    }
    set_failed_cli_skips_the_report_gate();
}

fn set_failed_cli_skips_the_report_gate() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    env.fleet(&["set", "failed", "cannot", "build"])
        .env("FLEET_RUN", &run)
        .env("FLEET_LAUNCH", "l1")
        .assert()
        .success()
        .stdout("status=failed\nfleetd down: saved to spool\n");
    let status = fs::read_to_string(run.join("status")).unwrap();
    assert!(status.starts_with("failed\n"), "{status}");
    assert!(status.contains("cannot build"), "{status}");
}

#[test]
fn p21_guard_hook_and_shim_agree() {
    let allow = vec!["op://dev/".to_string()];
    let s = spec(ExecLevel::Local, &["op://dev/"]);
    let rows: &[(&str, bool)] = &[
        ("op read op://dev/x/y", true),
        ("op read op://prod/x/y", false),
        ("op read", false),
        ("op read op://dev/a/b op://prod/a/b", false),
        ("op whoami", true),
        ("op --version", true),
        ("op help", true),
        ("op item list", false),
        ("op vault ls", false),
        ("op document get x", false),
        ("op account list", false),
        ("op signin", false),
        ("op user list", false),
        ("op connect server list", false),
        ("op run --env-file=E -- cmd", false),
        ("op run --env-file E -- cmd", false),
        ("op run -- cmd", true),
        ("op inject -i T", true),
        ("op inject --in-file=E", false),
        ("op inject -i=T", true),
        ("op inject -iE", false),
        ("op inject -fi E", false),
        ("op inject -fiE", false),
        ("op inject -fi=E", false),
        ("op inject -oi", true),
        ("op inject -oinject.out", true),
        ("op inject -f -oi", true),
        ("op inject -o -iE", true),
        ("op inject --out-file -iE", true),
        ("op run -- sh -c op://prod/a/b", false),
        ("op inject -i T -i E", false),
        ("op inject --in-file T --in-file=E", false),
        ("op inject -iT -fiE", false),
        ("op inject --cache -i E", false),
        ("op inject --weird-flag", false),
        ("op inject -i T -i T", true),
        ("op inject --cache -i T", true),
        ("op inject --format json -i T", true),
        ("op inject -i - -i E", false),
        ("op inject -i E -i -", false),
        ("op inject -i -", true),
    ];
    // `-o -iE`, `--out-file -iE`: the -iE is the out-file value; no in-file, stdin is what counts
    // (covered with a bad stdin in guard_shim).
    for &(cmd, want) in rows {
        let argv: Vec<String> = cmd.split_whitespace().map(String::from).collect();
        let hook = guard::check(cmd, &s, &files);
        let shim = guard::check_op_argv(&argv, &[], None, &allow, &files);
        assert_eq!(hook.is_ok(), want, "hook {cmd:?} -> {hook:?}");
        assert_eq!(shim.is_ok(), want, "shim {cmd:?} -> {shim:?}");
    }
}

#[tokio::test]
async fn p23_opencode_isolated_rounds() {
    let fx = Fx::new().await;
    let gh = fx.ctx.paths.home.join("owner-gh");
    fs::create_dir_all(&gh).unwrap();
    // SAFETY: one process per test under nextest
    unsafe {
        std::env::set_var("GH_CONFIG_DIR", &gh);
        std::env::set_var("GH_TOKEN", "hunter2");
    }
    let run = fx.spawn(None).await;
    assert_eq!(run.state, RunState::Running);
    let win = fs::read_to_string(fx.rex().join("win.w1")).unwrap();
    assert!(win.starts_with("/usr/bin/env -i "), "{win}");
    let (env, rest) = split_window(&win);
    let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let rd = fx.run_dir();
    assert_eq!(
        get("XDG_DATA_HOME"),
        Some(rd.join("data").display().to_string())
    );
    assert_eq!(
        get("XDG_CONFIG_HOME"),
        Some(rd.join("config").display().to_string())
    );
    assert_eq!(get("OPENCODE_DISABLE_MODELS_FETCH").as_deref(), Some("1"));
    let path = get("PATH").unwrap();
    assert!(
        path.starts_with(&rd.join("guardbin").display().to_string()),
        "guardbin first: {path}"
    );
    // the owner's home (fleet, git and ssh need it), but none of the owner's agent or config
    assert_eq!(get("HOME"), Some(fx.ctx.paths.home.display().to_string()));
    assert_eq!(get("GH_CONFIG_DIR"), Some(gh.display().to_string()));
    for k in [
        "SSH_AUTH_SOCK",
        "OPENCODE_CONFIG",
        "CARGO_MANIFEST_DIR",
        "GH_TOKEN",
    ] {
        assert_eq!(get(k), None, "{k}");
    }
    let session = run_session(&fx, &run).await;
    assert!(session.starts_with("ses_fleett1"), "{session}");
    for want in [
        "opencode-tui --standalone --auto",
        &format!("--session {session}"),
    ] {
        assert!(rest.contains(want), "{want}: {rest}");
    }
    assert!(!rest.contains("--prompt"), "{rest}");
    let typed = fx.pastes();
    assert_eq!(typed.len(), 1, "{typed:?}");
    assert!(
        typed[0].contains("Do the task in the brief at"),
        "{typed:?}"
    );
    assert!(
        !rest.contains("--agent ") && !rest.contains("--model "),
        "{rest}"
    );
    let content: serde_json::Value =
        serde_json::from_str(&get("OPENCODE_CONFIG_CONTENT").unwrap()).unwrap();
    assert_eq!(content["model"], "fake/model-a", "{content}");
    assert_eq!(content["default_agent"], "coder", "{content}");
    // the seed was copied: the accounts are there, and only this run's session
    let db = opencode::driver::run_db(&rd);
    assert_eq!(opencode_db::count(&db, "account").await, 1);
    assert_eq!(opencode_db::count(&db, "session_v2").await, 1);
    assert!(
        rd.join("config/opencode/plugins/fleet-opencode.ts")
            .is_file()
    );
    assert!(rd.join("guardbin").is_dir());
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.round, 1);
    drop(fx);
    idle_types_continue_until_rounds().await;
}

async fn idle_types_continue_until_rounds() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    let p = fx.idle(&run, &l.id);
    let typed = |fx: &Fx| fx.sent().matches("Continue ticket T-1").count();

    opencode::driver::on_idle(&fx.ctx, &p).await;
    assert_eq!(typed(&fx), 1, "{}", fx.sent());
    assert!(fx.sent().contains("round 2 of 3"), "{}", fx.sent());
    opencode::driver::on_idle(&fx.ctx, &p).await;
    assert_eq!(typed(&fx), 2);
    assert!(fx.sent().contains("round 3 of 3"));
    assert_eq!(fx.state(&run).await, RunState::Running);
    // rounds used up: the run fails instead of typing again
    opencode::driver::on_idle(&fx.ctx, &p).await;
    assert_eq!(typed(&fx), 2);
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert!(
        fs::read_to_string(fx.run_dir().join("status"))
            .unwrap()
            .starts_with("failed")
    );
}

#[tokio::test]
async fn p08_relaunch_overrides_default_model() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let session = run_session(&fx, &run).await;
    // opencode -> claude with no model: the persona default, no oc model
    let o = SpawnOverrides {
        runtime: Some("claude".into()),
        ..Default::default()
    };
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
        .await
        .unwrap();
    let r = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(r.runtime.as_deref(), Some("claude"));
    assert_ne!(r.model.as_deref(), Some("fake/model-a"), "{:?}", r.model);
    // and back: opencode default model, same session kept
    let o = SpawnOverrides {
        runtime: Some("opencode".into()),
        ..Default::default()
    };
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
        .await
        .unwrap();
    let r = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(r.runtime.as_deref(), Some("opencode"));
    assert_eq!(r.model.as_deref(), Some("fake/model-a"));
    assert_eq!(r.oc_session.as_deref(), Some(session.as_str()));
}

#[tokio::test]
async fn p13_close_drops_oc_data() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let session = run_session(&fx, &run).await;
    let rd = fx.run_dir();
    let db = opencode_db::open(&opencode::driver::run_db(&rd)).await;
    opencode_db::exec(
        &db,
        &format!(
            "UPDATE session_v2 SET tokens_input = 120, tokens_output = 30 WHERE id = '{session}'"
        ),
    )
    .await;
    db.finish().await;
    ops::close(&fx.ctx, &fx.r(), Verdict::Pass, None)
        .await
        .unwrap();
    assert!(!rd.join("data").exists());
    assert!(!rd.join("guardbin").exists());
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let t = l.tokens.expect("tokens booked");
    assert_eq!((t.input, t.output), (120, 30));
}

#[tokio::test]
async fn p10_say_all_routes() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let session = run_session(&fx, &run).await;

    // working turn: saved to the inbox
    fx.store
        .set_program_status(run.id, Some("working"), None, None)
        .await
        .unwrap();
    let out = ops::say(&fx.ctx, &fx.r(), "later please").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::Inboxed);
    assert_eq!(
        fx.pastes().len(),
        1,
        "only the first message: {}",
        fx.sent()
    );
    assert!(
        fs::read_to_string(fx.run_dir().join("inbox.md"))
            .unwrap()
            .contains("later please")
    );

    // idle: typed in, no screen check
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    let out = ops::say(&fx.ctx, &fx.r(), "rebase now").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::Typed);
    assert!(fx.sent().contains("rebase now"), "{}", fx.sent());

    // dead tab: inbox append and a relaunch on the same session
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    let out = ops::say(&fx.ctx, &fx.r(), "you were dead").await.unwrap();
    assert_eq!(out.outcome, SayOutcome::InboxedRelaunched);
    assert_eq!(fx.windows(), 2);
    let win = fs::read_to_string(fx.rex().join("win.w2")).unwrap();
    assert!(win.contains(&format!("--session {session}")), "{win}");
    let typed = fx.pastes();
    let first = typed.last().unwrap();
    assert!(first.contains("Continue ticket T-1"), "{first}");
    assert!(first.contains("you were dead"), "{first}");
    assert_eq!(run_session(&fx, &run).await, session);
    drop(fx);

    // claude workers through the CLI: queued, closed, live and dead routes
    let queued = Rig::new("[requires]\nmax_workers = 0\n");
    let _qd = queued.start();
    queued.brief("T-1");
    queued.ok(&queued.repo, &["spawn", "T-1"]);
    let out = queued.ok(&queued.repo, &["say", "T-1", "later"]);
    assert_eq!(out, "queued: message saved to inbox\n");

    let (rig, _d) = running_rig("");
    let out = rig.ok(&rig.repo, &["say", "T-1", "rebase", "now"]);
    assert_eq!(out.trim(), "sent to T-1", "{out}");
    let sent = fs::read_to_string(rig.rex.join("sent.log")).unwrap();
    assert!(sent.contains("rebase now"), "{sent}");
    fs::remove_file(rig.rex.join("alive/b1")).unwrap();
    let out = rig.ok(&rig.repo, &["say", "T-1", "you", "were", "dead"]);
    assert!(out.contains("worker not running: relaunched T-1"), "{out}");
    rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    rig.cli(&rig.repo, &["say", "T-1", "hello"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("T-1 is closed"));
    rig.cli(&rig.repo, &["say", "T-9", "hello"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("no run T-9"));
}

fn wait_for(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while !f() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn state_of(rig: &Rig, t: &str) -> String {
    let o = rig.cli(&rig.repo, &["state", t]).output().unwrap();
    String::from_utf8_lossy(&o.stdout).trim().to_owned()
}

/// A demo repo, fake Rex and fleetd, with `T-1` spawned and running.
fn running_rig(project_toml: &str) -> (Rig, support::Fleetd) {
    let rig = Rig::new(project_toml);
    let d = rig.start();
    rig.brief("T-1");
    rig.ok(&rig.repo, &["spawn", "T-1"]);
    wait_for("T-1 running", 20, || state_of(&rig, "T-1") == "running");
    (rig, d)
}

/// The `--env K=V` pairs of the n-th `window new` call: the worker's environment.
fn worker_env(rig: &Rig, n: usize) -> Vec<(String, String)> {
    let call = rig.windows()[n].clone();
    let toks: Vec<&str> = call.split_whitespace().collect();
    let mut out = Vec::new();
    for i in 0..toks.len().saturating_sub(1) {
        if toks[i] == "--env"
            && let Some((k, v)) = toks[i + 1].split_once('=')
        {
            out.push((k.to_owned(), v.to_owned()));
        }
    }
    out
}

fn as_worker(rig: &Rig, args: &[&str]) -> assert_cmd::Command {
    let mut c = rig.cli(&rig.repo, args);
    for k in ["FLEET_RUN", "FLEET_LAUNCH", "FLEET_BIN"] {
        let (_, v) = worker_env(rig, 0)
            .into_iter()
            .find(|(n, _)| n == k)
            .unwrap_or_else(|| panic!("{k} missing in the worker env"));
        c.env(k, v);
    }
    c
}

fn run_dir_of(rig: &Rig, t: &str) -> PathBuf {
    PathBuf::from(rig.ok(&rig.repo, &["dir", t]).trim())
}

fn personal(env: &TestEnv, project: &str) -> PathBuf {
    env.temp
        .path()
        .join("config/projects")
        .join(format!("{project}.toml"))
}

fn init_repo(env: &TestEnv, name: &str, origin: Option<&str>) -> PathBuf {
    let root = env.temp.path().join(name);
    fs::create_dir_all(&root).unwrap();
    let git = |args: &[&str]| {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    if let Some(o) = origin {
        git(&["remote", "add", "origin", o]);
    }
    root
}

#[test]
fn p01_init_auto_and_keys() {
    let env = support::parity_env();
    // the bash seed's org rules (orgs.json) are carried by the Rust config as [orgs.*]
    fs::write(
        env.temp.path().join("config/config.toml"),
        "[janitor]\nfree_gb_min = 0.0001\n[orgs.example-org]\nbackend = \"linear\"\nteam = \"ENG\"\n",
    )
    .unwrap();
    let root = init_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    let out = env
        .fleet(&["init", "--auto"])
        .current_dir(&root)
        .assert()
        .success()
        .get_output()
        .clone();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        text.contains("tracker linear (rule example-org) -> "),
        "{text}"
    );
    let t: toml::Table = fs::read_to_string(personal(&env, "demo"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(t["tracker"]["backend"].as_str(), Some("linear"));
    assert_eq!(t["tracker"]["team"].as_str(), Some("ENG"));
    // the repo itself is never written
    assert!(!root.join(".fleet.toml").exists());

    // `init k=v` on a repo with no tracker config yet
    let side = init_repo(&env, "side", None);
    env.fleet(&["init", "max_workers=3", "runtime=claude", "persona=coder"])
        .current_dir(&side)
        .assert()
        .success();
    let t: toml::Table = fs::read_to_string(personal(&env, "side"))
        .unwrap()
        .parse()
        .unwrap();
    let text = t.to_string();
    assert!(text.contains("max_workers = 3"), "{text}");
    assert!(text.contains("runtime = \"claude\""), "{text}");
    // an unknown key is a usage error (intended divergence from bash, docs/parity.md: bash
    // stored any key at the top level)
    env.fleet(&["init", "bogus_key=1"])
        .current_dir(&side)
        .assert()
        .code(2);
}

#[test]
fn p02_config_show_path_project() {
    let env = support::parity_env();
    let root = init_repo(&env, "demo", None);
    fs::write(root.join(".fleet.toml"), "exec = \"ci\"\n").unwrap();
    env.fleet(&["config", "show"])
        .current_dir(&root)
        .assert()
        .success()
        .stdout(predicates::str::contains("exec = \"ci\""));
    env.fleet(&["config", "--project"])
        .current_dir(&root)
        .assert()
        .success()
        .stdout("demo\n");
    let want = personal(&env, "demo");
    env.fleet(&["config", "--path"])
        .current_dir(&root)
        .assert()
        .success()
        .stdout(format!("{}\n", want.display()));
}

#[test]
fn p05_project_naming() {
    let env = support::parity_env();
    let base = env.temp.path().canonicalize().unwrap();
    let main = init_repo(&env, "demo", None);
    let git = |dir: &Path, args: &[&str]| {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    };
    git(&main, &["commit", "-q", "--allow-empty", "-m", "x"]);
    // a worktree of the clone is the same project
    let wt = base.join("demo-wt");
    git(
        &main,
        &["worktree", "add", "-q", "-b", "feat", wt.to_str().unwrap()],
    );
    for dir in [&main, &wt] {
        env.fleet(&["config", "--project"])
            .current_dir(dir)
            .assert()
            .success()
            .stdout("demo\n");
    }
    // a second clone with the same basename gets `<name>-<6 hex of the root>`
    let other = base.join("b/demo");
    fs::create_dir_all(&other).unwrap();
    git(&other, &["init", "-q", "-b", "main"]);
    let known = [fleet_orchestrator::project::Project {
        name: "demo".into(),
        root: main.clone(),
    }];
    let got = fleet_orchestrator::project::resolve(&other, &known).unwrap();
    assert!(
        got.name.starts_with("demo-") && got.name.len() == "demo-".len() + 6,
        "{}",
        got.name
    );
    assert_eq!(got.root, other);
    // a ticket id becomes a directory name: slashes and leading dots or dashes are refused
    for bad in ["", "-x", ".x", "a/b"] {
        assert!(
            fleet_orchestrator::project::validate_ticket(bad).is_err(),
            "{bad:?}"
        );
    }
}

#[test]
fn p07_spawn_rounds_heavy_light() {
    // flag conflicts are usage errors before anything is started
    let env = support::parity_env();
    let root = init_repo(&env, "demo", None);
    env.fleet(&["spawn", "T-1", "--heavy", "--light"])
        .current_dir(&root)
        .assert()
        .code(2);
    env.fleet(&["spawn", "T-1", "--runtime", "claude", "--rounds", "5"])
        .current_dir(&root)
        .assert()
        .code(2)
        .stderr(predicates::str::contains("--rounds is for opencode runs"));
    env.fleet(&["spawn", "T-1", "--runtime", "opencode", "--rounds", "0"])
        .current_dir(&root)
        .assert()
        .code(2);

    // --light starts a light worker, --heavy a normal one
    let rig = Rig::new("");
    let _d = rig.start();
    rig.brief("T-1");
    rig.brief("T-2");
    rig.ok(&rig.repo, &["spawn", "T-1", "--light"]);
    rig.ok(&rig.repo, &["spawn", "T-2", "--heavy"]);
    wait_for("both tabs", 20, || rig.windows().len() == 2);
    let light = worker_env(&rig, 0);
    let heavy = worker_env(&rig, 1);
    let exec = |e: &[(String, String)]| {
        e.iter()
            .find(|(k, _)| k == "FLEET_EXEC")
            .map(|(_, v)| v.clone())
    };
    assert_eq!(exec(&light).as_deref(), Some("light"), "{light:?}");
    assert_ne!(exec(&heavy).as_deref(), Some("light"), "{heavy:?}");
}

#[test]
fn p09_stop_one_ctrl_c() {
    let (rig, _d) = running_rig("");
    let out = rig.ok(&rig.repo, &["stop", "T-1"]);
    assert!(out.contains("interrupted T-1 (tab kept)"), "{out}");
    let sent = fs::read_to_string(rig.rex.join("sent.log")).unwrap_or_default();
    assert_eq!(sent.matches("ctrl+c").count(), 1, "{sent}");
    // the tab stays open
    assert!(rig.rex.join("alive/b1").exists());
    // intended divergence from bash (docs/parity.md): the Rust run closes as stopped
    assert_eq!(state_of(&rig, "T-1"), "closed");
    let status = fs::read_to_string(run_dir_of(&rig, "T-1").join("status")).unwrap();
    assert_eq!(status, "closed\nstopped\n");
    // a ticket with no run is an error
    rig.cli(&rig.repo, &["stop", "T-9"]).assert().code(1);
}

#[test]
fn p11_inbox_delivery() {
    // a queued run keeps the message; the spawn that finally starts it delivers it
    let rig = Rig::new("[requires]\nmax_workers = 0\n");
    let _d = rig.start();
    rig.brief("T-1");
    rig.ok(&rig.repo, &["spawn", "T-1"]);
    let out = rig.ok(&rig.repo, &["say", "T-1", "use", "the", "new", "schema"]);
    assert!(out.contains("queued: message saved to inbox"), "{out}");
    let dir = run_dir_of(&rig, "T-1");
    let inbox = fs::read_to_string(dir.join("inbox.md")).unwrap();
    assert!(
        inbox.contains("use the new schema") && inbox.contains("manager"),
        "{inbox}"
    );
    fs::write(rig.repo.join(".fleet.toml"), "").unwrap();
    rig.ok(&rig.repo, &["drain", "--project", "demo"]);
    wait_for("T-1 running", 20, || state_of(&rig, "T-1") == "running");
    let delivered = fs::read_to_string(dir.join("inbox.delivered.md")).unwrap();
    assert!(delivered.contains("use the new schema"), "{delivered}");
    assert!(
        fs::read_to_string(dir.join("inbox.md"))
            .map(|t| t.trim().is_empty())
            .unwrap_or(true),
        "inbox not emptied"
    );
}

#[test]
fn p12_state_dir_peek() {
    let (rig, _d) = running_rig("");
    assert_eq!(rig.ok(&rig.repo, &["state", "T-1"]).trim(), "running");
    let dir = run_dir_of(&rig, "T-1");
    assert!(dir.is_dir() && dir.ends_with("work-1"), "{dir:?}");
    assert!(
        dir.starts_with(rig.state().join("runs/demo/T-1")),
        "{dir:?}"
    );
    fs::write(rig.rex.join("screen.b1"), "one\n\n\ntwo\n\nthree\n").unwrap();
    let peek = rig.ok(&rig.repo, &["peek", "T-1", "2"]);
    assert_eq!(peek.trim_end(), "two\nthree", "{peek:?}");
    // state, dir and peek work without fleetd
    let mut d = _d;
    d.stop();
    assert_eq!(rig.ok(&rig.repo, &["state", "T-1"]).trim(), "running");
    assert_eq!(run_dir_of(&rig, "T-1"), dir);
    rig.cli(&rig.repo, &["state", "T-9"]).assert().code(1);
}

#[test]
fn p16_ls() {
    let (rig, _d) = running_rig("");
    let out = rig.ok(&rig.repo, &["ls"]);
    let line = out
        .lines()
        .find(|l| l.contains("T-1"))
        .unwrap_or_else(|| panic!("{out}"));
    assert!(line.contains("running"), "{line}");
    rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    // closed runs are hidden unless --all
    let out = rig.ok(&rig.repo, &["ls"]);
    assert!(!out.contains("T-1"), "{out}");
    let all = rig.ok(&rig.repo, &["ls", "--all"]);
    assert!(all.contains("T-1") && all.contains("closed"), "{all}");
    let v: serde_json::Value =
        serde_json::from_str(&rig.ok(&rig.repo, &["ls", "--all", "--json"])).unwrap();
    assert_eq!(v[0]["ticket"], "T-1");
    assert_eq!(v[0]["state"], "closed");
}

#[test]
fn p19_report_gate() {
    let (rig, _d) = running_rig("");
    let dir = run_dir_of(&rig, "T-1");
    // no report: refused, exit 1, nothing moved
    let o = as_worker(&rig, &["set", "review"]).output().unwrap();
    assert_eq!(o.status.code(), Some(1), "{o:?}");
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("report"),
        "{o:?}"
    );
    // a report without a command in backticks is refused too
    fs::write(dir.join("report.md"), "all done\n").unwrap();
    let o = as_worker(&rig, &["set", "review"]).output().unwrap();
    assert_eq!(o.status.code(), Some(1), "{o:?}");
    assert_eq!(state_of(&rig, "T-1"), "running");
    // `failed` and `blocked` skip the gate; `review` passes once the report names a command
    fs::write(
        dir.join("report.md"),
        "# Result\nDone.\n\n- `cargo nextest run` -> ok\n",
    )
    .unwrap();
    as_worker(&rig, &["set", "review"]).assert().success();
    wait_for("review", 20, || state_of(&rig, "T-1") == "review");
}

#[test]
fn p20_ask_alias() {
    let (rig, _d) = running_rig("");
    as_worker(&rig, &["ask", "which", "database", "should", "I", "use?"])
        .assert()
        .success();
    wait_for("blocked", 20, || state_of(&rig, "T-1") == "blocked");
    let status = fs::read_to_string(run_dir_of(&rig, "T-1").join("status")).unwrap();
    assert!(status.starts_with("blocked\n"), "{status}");
    assert!(status.contains("which database should I use?"), "{status}");
    // `ask` is `set blocked` with the question as the note: the same state through `set`
    as_worker(&rig, &["set", "working", "answered"])
        .assert()
        .success();
    wait_for("running", 20, || state_of(&rig, "T-1") == "running");
}

#[test]
fn p22_redaction_on_close() {
    let (rig, _d) = running_rig("");
    let dir = run_dir_of(&rig, "T-1");
    let secret = format!("ghp_{}", "c".repeat(24));
    fs::write(
        dir.join("round.log"),
        format!("start\nauth {secret}\nend\n"),
    )
    .unwrap();
    fs::write(dir.join("notes.txt"), format!("keep {secret}")).unwrap();
    rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    let log = fs::read_to_string(dir.join("round.log")).unwrap();
    assert!(log.contains("[redacted]") && !log.contains("ghp_"), "{log}");
    assert!(log.contains("start") && log.contains("end"), "{log}");
    // only *.log files are scrubbed
    assert!(
        fs::read_to_string(dir.join("notes.txt"))
            .unwrap()
            .contains("ghp_")
    );
    // peek masks secrets on the live screen as well
    let (rig, _d) = running_rig("");
    fs::write(rig.rex.join("screen.b1"), format!("token {secret}\n")).unwrap();
    let peek = rig.ok(&rig.repo, &["peek", "T-1"]);
    assert!(
        peek.contains("[redacted]") && !peek.contains("ghp_"),
        "{peek}"
    );
}

#[test]
fn p24_capacity() {
    let (rig, _d) = running_rig("");
    let v: serde_json::Value =
        serde_json::from_str(&rig.ok(&rig.repo, &["capacity", "--json"])).unwrap();
    for k in [
        "slots",
        "light_slots",
        "light_live",
        "light_limit",
        "live",
        "limit",
        "free_gb",
        "load",
        "ncpu",
        "disk_gb",
    ] {
        assert!(v.get(k).is_some(), "missing {k} in {v}");
    }
    assert!(v["free_gb"].as_f64().unwrap() > 0.0, "{v}");
    assert!(v["ncpu"].as_u64().unwrap() >= 1, "{v}");
    assert!(
        v["load"].is_f64() && v["disk_gb"].as_f64().unwrap() > 0.0,
        "{v}"
    );
    assert_eq!(v["live"], 1, "{v}");
    // the one-line text names the slots and the live workers
    let text = rig.ok(&rig.repo, &["capacity"]);
    assert!(
        text.contains("slots") && text.contains("live workers 1"),
        "{text}"
    );
    // bash formatting: free_gb with one decimal, disk_gb a whole number
    let free = text
        .split("free ")
        .nth(1)
        .and_then(|t| t.split(" GB").next())
        .unwrap();
    assert!(
        free.split_once('.').is_some_and(|(_, d)| d.len() == 1),
        "{text}"
    );
    let disk = text
        .split("disk ")
        .nth(1)
        .and_then(|t| t.split(" GB").next())
        .unwrap();
    assert!(disk.chars().all(|c| c.is_ascii_digit()), "{text}");
    // hard_max binds: 4 in the rig, one live, so at most 3 slots
    assert!(v["slots"].as_i64().unwrap() <= 3, "{v}");
}

/// Bash `capacity --json` carries `recent_spawns` (heavy starts in the last 3 minutes). The
/// count lives in fleetd's memory (`queue::RecentSpawns`), and the CLI computes capacity without
/// the daemon, so there is nothing for it to read.
#[test]
#[ignore = "gap: `capacity --json` has no recent_spawns (the count is fleetd memory only)"]
fn p24_capacity_recent_spawns_gap() {
    let (rig, _d) = running_rig("");
    let v: serde_json::Value =
        serde_json::from_str(&rig.ok(&rig.repo, &["capacity", "--json"])).unwrap();
    assert!(v.get("recent_spawns").is_some(), "{v}");
}

#[test]
fn p43_stats() {
    let env = TestEnv::new();
    let ts = 1_800_000_000;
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
                600,
                1,
                2,
                ts,
                toks(100, 50),
            ),
            outcome(
                2,
                "demo",
                "claude",
                "coder",
                "fake/model-a",
                Pass,
                1200,
                1,
                4,
                ts + 1,
                toks(200, 50),
            ),
            outcome(
                3,
                "demo",
                "claude",
                "coder",
                "fake/model-a",
                Fail,
                1800,
                2,
                6,
                ts + 2,
                None,
            ),
            outcome(
                4,
                "demo",
                "claude",
                "coder",
                "fake/model-a",
                Unverified,
                300,
                2,
                8,
                ts + 3,
                None,
            ),
            outcome(
                5,
                "demo",
                "opencode",
                "coder",
                "fake/model-b",
                Abandoned,
                60,
                1,
                1,
                ts + 4,
                None,
            ),
            outcome(
                6,
                "demo",
                "opencode",
                "coder",
                "fake/model-b",
                Stopped,
                120,
                1,
                1,
                ts + 5,
                None,
            ),
            outcome(
                7,
                "demo",
                "opencode",
                "coder",
                "fake/model-b",
                Relaunched,
                180,
                1,
                1,
                ts + 6,
                None,
            ),
            outcome(
                8,
                "demo",
                "claude",
                "reviewer",
                "",
                Pass,
                240,
                1,
                0,
                ts + 7,
                None,
            ),
            outcome(
                9,
                "demo",
                "claude",
                "reviewer",
                "",
                Pass,
                360,
                1,
                0,
                ts + 8,
                None,
            ),
            outcome(
                10,
                "demo",
                "codex",
                "coder",
                "",
                Relaunched,
                90,
                3,
                0,
                ts + 9,
                None,
            ),
        ],
    );
    let repo = init_repo(&env, "demo", None);
    let mut c = env.fleet(&["stats", "--json"]);
    c.current_dir(&repo);
    let v = json_out(c);
    assert_eq!(v.as_array().unwrap().len(), 4, "{v}");
    let a = group(&v, "claude", "coder", "fake/model-a");
    assert_eq!(a["n"], 4);
    assert_eq!((a["pass"].as_i64(), a["fail"].as_i64()), (Some(2), Some(1)));
    assert_eq!(a["unverified"], 1);
    assert_eq!(a["pass_rate"], 67);
    assert_eq!(a["median_min"].as_f64(), Some(15.0));
    assert_eq!(a["mean_launches"].as_f64(), Some(1.5));
    assert_eq!(a["mean_messages"].as_f64(), Some(5.0));
    assert_eq!(a["tokens"], 100 + 50 + 15 + 200 + 50 + 15);
    let b = group(&v, "opencode", "coder", "fake/model-b");
    assert_eq!(
        (
            b["abandoned"].as_i64(),
            b["stopped"].as_i64(),
            b["relaunched"].as_i64()
        ),
        (Some(1), Some(1), Some(1))
    );
    assert_eq!(b["pass_rate"], 0);
    assert_eq!(b["median_min"].as_f64(), Some(2.0));
    assert_eq!(group(&v, "claude", "reviewer", "")["pass_rate"], 100);
    assert!(group(&v, "codex", "coder", "")["pass_rate"].is_null());
    let mut c = env.fleet(&["stats"]);
    c.current_dir(&repo);
    let out = c.assert().success().get_output().clone();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("(persona default)"), "{text}");
    assert!(text.contains("67%") && text.contains("100%"), "{text}");
    assert!(
        text.ends_with(
            "pass% = pass / (pass + fail + abandoned); unverified, relaunched and stopped launches are not graded\n"
        ),
        "{text}"
    );
    let golden = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/stats.txt");
    if std::env::var("FLEET_UPDATE_GOLDEN").is_ok() {
        std::fs::write(golden, &text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(golden).unwrap());
    let row = text.lines().find(|l| l.starts_with("codex")).unwrap();
    assert!(row.contains(" - "), "{row}");
}
/// P29: a CLI still named `fleet-next` and older than fleetd (hooks written by v0.3.0 call it)
/// connects to the new fleetd without restarting it.
#[test]
fn p29_live_upgrade_across_rename() {
    use fleet_orchestrator::rpc::client::{UpgradeOpts, connect_upgrading_with};
    let env = TestEnv::new();
    let d = env.start_fleetd();
    let c = connect_upgrading_with(
        &env.paths(),
        &UpgradeOpts {
            client_version: "0.3.0".into(),
            enabled: true,
            wait: support::WAIT,
        },
    )
    .expect("older client connects");
    assert_eq!(c.hello.daemon_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(c.hello.pid, d.child.id());
    drop(c);

    // the alias binary itself talks to the new fleetd through the same path
    let dir = tempfile::tempdir().unwrap();
    let alias = dir.path().join("fleet-next");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_fleet"), &alias).unwrap();
    let mut cmd = std::process::Command::new(&alias);
    cmd.env_clear().args(["daemon", "status"]);
    for (k, v) in env.env_vars() {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains(&format!("pid: {}", d.child.id())), "{text}");
}

#[test]
fn p25_queue_fair_share() {
    // part of the queue pass: a and b each have queued tickets and a roomy machine; the
    // projects alternate, so b's one ticket is not starved behind a's two
    rt().block_on(qu::fair_share_order());
}

#[test]
fn p27_build_lock() {
    use fleet_orchestrator::buildlock::{release, try_take};
    let t = tempfile::tempdir().unwrap();
    let me = std::process::id();
    let c = SystemClock;
    // two machine-wide slots: the third holder waits
    assert!(try_take(&t.path().join("buildlock.d"), "a", me, &c).unwrap());
    assert!(!try_take(&t.path().join("buildlock.d"), "b", me + 1, &c).unwrap());
    assert!(try_take(&t.path().join("buildlock.d.2"), "b", me, &c).unwrap());
    release(&t.path().join("buildlock.d"), me);
    assert!(!t.path().join("buildlock.d").exists());
    // the CLI runs the command under a slot and passes its exit status through
    let env = support::parity_env();
    env.fleet(&["lock", "sh", "-c", "exit 7"]).assert().code(7);
    // a light worker never builds locally: exit 3
    let run = env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    fs::write(run.join("guard.json"), r#"{"exec":"light"}"#).unwrap();
    env.fleet(&["lock", "true"])
        .env("FLEET_RUN", &run)
        .assert()
        .code(3)
        .stderr(predicates::str::contains("light worker"));
}

#[test]
fn p28_worktree() {
    use fleet_orchestrator::worktree;
    let t = tempfile::tempdir().unwrap();
    let git = |dir: &Path, args: &[&str]| manage_rig::git(dir, args);
    let origin = t.path().join("origin");
    fs::create_dir_all(&origin).unwrap();
    git(&origin, &["init", "-q", "-b", "main"]);
    fs::write(origin.join("a.txt"), "a").unwrap();
    git(&origin, &["add", "."]);
    git(&origin, &["commit", "-q", "-m", "init"]);
    git(t.path(), &["clone", "-q", origin.to_str().unwrap(), "proj"]);
    let clone = t.path().join("proj").canonicalize().unwrap();
    let dir = worktree::ensure(&clone, "feat/x-1", None).unwrap();
    assert_eq!(dir, clone.with_file_name("proj-wt-x-1"));
    assert!(dir.join("a.txt").exists());
    // a second call reuses it; the slug drops the branch prefix
    assert_eq!(worktree::ensure(&clone, "feat/x-1", None).unwrap(), dir);
    assert_eq!(worktree::slug("feat/x-1"), "x-1");
    assert!(worktree::ensure(&clone, "--detach", None).is_err());
}

fn stats(rig: &Rig) -> serde_json::Value {
    serde_json::from_str(&rig.ok(&rig.repo, &["stats", "--json"])).unwrap()
}

fn total(v: &serde_json::Value, k: &str) -> i64 {
    v.as_array()
        .unwrap()
        .iter()
        .map(|g| g[k].as_i64().unwrap_or(0))
        .sum()
}

#[test]
fn p40_close_booking_once() {
    let (rig, _d) = running_rig("");
    rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    let v = stats(&rig);
    assert_eq!((total(&v, "n"), total(&v, "pass")), (1, 1), "{v}");
    // bash: a second close is a no-op that says so (exit 0) and books nothing more
    let again = rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    assert_eq!(again, "already closed: outcome not recorded again\n");
    let v = stats(&rig);
    assert_eq!(total(&v, "n"), 1, "{v}");
}

#[test]
fn p41_verdicts() {
    let (rig, _d) = running_rig("");
    // no verdict given: unverified
    rig.ok(&rig.repo, &["close", "T-1"]);
    let v = stats(&rig);
    assert_eq!(total(&v, "unverified"), 1, "{v}");
    // a relaunch books the launch it replaces as relaunched
    rig.brief("T-2");
    rig.ok(&rig.repo, &["spawn", "T-2"]);
    wait_for("T-2 running", 20, || state_of(&rig, "T-2") == "running");
    rig.ok(&rig.repo, &["relaunch", "T-2", "--replace"]);
    wait_for("T-2 running again", 20, || {
        state_of(&rig, "T-2") == "running"
    });
    let v = stats(&rig);
    assert_eq!(total(&v, "relaunched"), 1, "{v}");
    // an unknown verdict is refused
    rig.cli(&rig.repo, &["close", "T-2", "--verdict", "maybe"])
        .assert()
        .failure();
}

fn usage_line(id: &str, i: u64, o: u64) -> String {
    format!(
        r#"{{"type":"assistant","message":{{"id":"{id}","usage":{{"input_tokens":{i},"output_tokens":{o},"cache_read_input_tokens":3,"cache_creation_input_tokens":4}}}}}}"#
    )
}

/// A Claude launch is booked at close: its transcript and its subagents' transcripts, each
/// message once with its last usage, land on the outcome (`stats` tokens).
fn claude_launch_tokens_booked_at_close() {
    let (rig, _d) = running_rig("");
    let launch = worker_env(&rig, 0)
        .into_iter()
        .find(|(k, _)| k == "FLEET_LAUNCH")
        .map(|(_, v)| v)
        .expect("FLEET_LAUNCH in the worker env");
    let claude = rig
        .env
        .env_vars()
        .into_iter()
        .find(|(k, _)| k == "FLEET_CLAUDE_HOME")
        .map(|(_, v)| PathBuf::from(v))
        .unwrap();
    let proj = claude.join("projects/-demo");
    let subs = proj.join(&launch).join("subagents");
    fs::create_dir_all(&subs).unwrap();
    fs::write(
        proj.join(format!("{launch}.jsonl")),
        [usage_line("m1", 1, 2), usage_line("m1", 10, 20)].join("\n"),
    )
    .unwrap();
    fs::write(subs.join("agent-a.jsonl"), usage_line("s1", 100, 200)).unwrap();
    assert_eq!(total(&stats(&rig), "n"), 0);
    rig.ok(&rig.repo, &["close", "T-1", "--verdict", "pass"]);
    // main: 10 + 20 + 3 + 4; subagent: 100 + 200 + 3 + 4
    let v = stats(&rig);
    assert_eq!(total(&v, "tokens"), 37 + 307, "{v}");
}

#[test]
fn p42_tokens_both_runtimes() {
    claude_launch_tokens_booked_at_close();
    // Claude: the transcript's message.usage, deduplicated per message id
    let home = tempfile::tempdir().unwrap();
    let proj = home.path().join("projects/-demo");
    fs::create_dir_all(&proj).unwrap();
    fs::write(
        proj.join("sess-1.jsonl"),
        [
            usage_line("m1", 1, 2),
            usage_line("m1", 10, 20),
            usage_line("m2", 100, 200),
        ]
        .join("\n"),
    )
    .unwrap();
    let t = fleet_orchestrator::tokens::claude(home.path(), "sess-1")
        .unwrap()
        .unwrap();
    assert_eq!(
        (t.input, t.output, t.cache_read, t.cache_write),
        (110, 220, 6, 8)
    );
    assert!(
        fleet_orchestrator::tokens::claude(home.path(), "nope")
            .unwrap()
            .is_none()
    );
    // opencode: the session total of the isolated database
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("opencode.db");
    rt().block_on(async {
        let c = opencode_db::create(&db).await;
        opencode_db::exec(
            &c,
            "INSERT INTO session_v2 (id, tokens_input, tokens_output, tokens_reasoning, tokens_cache_read, tokens_cache_write) VALUES ('s1', 500, 60, 7, 30, 4)",
        )
        .await;
        c.finish().await;
        let t = fleet_orchestrator::opencode::opencode_tokens(&db, "s1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (t.input, t.output, t.cache_read, t.cache_write),
            (500, 60, 30, 4)
        );
    });
}

#[test]
fn p44_review_queue() {
    let rig = Rig::new("");
    let _d = rig.start();
    let url = "https://github.com/example-org/demo/pull/7";
    let review = |args: &[&str]| {
        let mut a = vec!["review"];
        a.extend_from_slice(args);
        rig.ok(&rig.repo, &a)
    };
    let out = review(&[
        "add", "T-1", "--url", url, "--title", "Fix it", "--note", "see PR",
    ]);
    assert!(out.contains("#1") && out.contains("T-1"), "{out}");
    let ls = review(&["ls"]);
    assert!(ls.contains("T-1") && ls.contains("Fix it"), "{ls}");
    assert_eq!(review(&["done", "T-1", "lgtm"]), "#1 T-1 -> reviewed\n");
    assert_eq!(review(&["reopen", url, "again"]), "#1 T-1 -> pending\n");
    review(&[
        "fyi",
        "T-2",
        "--url",
        "https://example.com/2",
        "--kind",
        "ticket",
    ]);
    assert_eq!(review(&["seen", "#2"]), "#2 T-2 -> seen\n");
    rig.cli(&rig.repo, &["review", "done", "#99"])
        .assert()
        .code(1);
}

#[test]
fn p45_ticket_cli() {
    let rig = Rig::new("");
    let _d = rig.start();
    let mut c = rig.cli(
        &rig.repo,
        &[
            "ticket",
            "new",
            "Fix the thing",
            "--body",
            "-",
            "--type",
            "bug",
        ],
    );
    let out = c
        .write_stdin("details here\n")
        .assert()
        .success()
        .get_output()
        .clone();
    let out = String::from_utf8(out.stdout).unwrap();
    assert!(out.starts_with("T-1 "), "{out}");
    let got = rig.ok(&rig.repo, &["ticket", "get", "T-1"]);
    assert!(
        got.contains("title: Fix the thing")
            && got.contains("details here")
            && got.contains("type: bug"),
        "{got}"
    );
    let list = rig.ok(&rig.repo, &["ticket", "list"]);
    assert!(list.contains("T-1"), "{list}");
    let mut c = rig.cli(&rig.repo, &["ticket", "comment", "T-1", "-"]);
    c.write_stdin("a note\n").assert().success();
    assert!(
        rig.ok(&rig.repo, &["ticket", "get", "T-1"])
            .contains("a note")
    );
    assert!(rig.ok(&rig.repo, &["ticket", "ready"]).contains("T-1"));
}

#[test]
fn p46_adopt() {
    let rig = Rig::new("");
    let _d = rig.start();
    // a bash watcher of the project: adopt stops it and says so
    let mut watch = support::ChildGuard(
        std::process::Command::new("bash")
            .args(["-c", r#"exec -a "fleet watch" sleep 60"#])
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    std::thread::sleep(std::time::Duration::from_millis(300));
    let d = rig.env.temp.path().join("bash/runs/demo/.watch");
    fs::create_dir_all(&d).unwrap();
    fs::write(d.join("pid"), watch.0.id().to_string()).unwrap();
    let out = rig.ok(&rig.repo, &["adopt"]);
    assert_eq!(
        out,
        format!("adopted demo (stopped bash watch {})\n", watch.0.id())
    );
    assert!(
        watch.0.wait().unwrap().code().is_none(),
        "killed by a signal"
    );
    // a second adopt has no watcher left to stop
    assert_eq!(rig.ok(&rig.repo, &["adopt"]), "adopted demo\n");
}

/// Bash `unseen_drain` ran the queue for a project with no watch. fleetd has no watch: its own
/// tick drains the queue whether or not a manager is attached.
fn unwatched_queue_drains_itself() {
    let rig = Rig::new("[requires]\nmax_workers = 0\n");
    let cfg = rig.env.temp.path().join("config/config.toml");
    let text = fs::read_to_string(&cfg).unwrap();
    fs::write(&cfg, text.replace("tick = \"1h\"", "tick = \"200ms\"")).unwrap();
    let _d = rig.start();
    rig.brief("T-1");
    rig.ok(&rig.repo, &["spawn", "T-1"]);
    assert_eq!(state_of(&rig, "T-1"), "queued");
    fs::write(rig.repo.join(".fleet.toml"), "").unwrap();
    wait_for("T-1 started by fleetd's own pass", 20, || {
        state_of(&rig, "T-1") == "running"
    });
    assert_eq!(rig.windows().len(), 1);
}

#[test]
fn p38_unseen_review_items() {
    rt().block_on(sup::unseen_review_items());
    unwatched_queue_drains_itself();
}

mod sup {

    use std::fs;

    use fleet_orchestrator::store::Store;

    use crate::supervise_fx::*;
    #[tokio::test]
    async fn p30_progress_signals() {
        cpu_is_progress().await;
        wait_child_after_nudge_is_not_stalled().await;
        wait_child_counts_until_wait_max_then_overdue_once().await;
        worktree_write_counts().await;
        hookless_run_can_stall().await;
        hookless_screen_output_is_activity().await;
    }

    async fn cpu_is_progress() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.set_ps("1 0 1.0 10:00 claude\n2 1 40.0 00:10 cargo build\n");
        fx.pass(&none()).await;
        let rs = fx.run_for(20 * 60, &none()).await;
        assert_eq!(flagged(&rs), 0);
        assert_eq!(fx.said(), 0);
        assert!(fx.events("NUDGE").await.is_empty());
        fx.set_ps(IDLE_TABLE);
        fx.run_for(10 * 60, &none()).await;
        assert_eq!(fx.said(), 1, "idle CPU: the quiet counts again");
        assert_eq!(fx.row(run.id).await.stalled_at, None);
    }

    #[tokio::test]
    async fn p32_nudge_and_cap() {
        one_nudge_per_quiet().await;
        nudge_cap_unchanged_sig_files_item_once().await;
        nudge_cap_resets_on_progress().await;
    }

    async fn one_nudge_per_quiet() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        let rs = fx.run_for(9 * 60, &none()).await;
        assert_eq!(flagged(&rs), 0);
        assert_eq!(fx.said(), 0);
        let rs = fx.run_for(2 * 60, &none()).await;
        assert_eq!(flagged(&rs), 0, "a nudge comes before a stall");
        assert_eq!(fx.said(), 1);
        let calls = fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap();
        assert!(calls.contains("fleet set blocked"), "{calls}");
        fx.run_for(5 * 60, &none()).await;
        assert_eq!(fx.said(), 1, "one nudge per quiet");
        let evs = fx.events("NUDGE").await;
        assert_eq!(evs.len(), 1);
        assert!(!evs[0].judgment);
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert_eq!(l.nudges, 1);
        assert!(l.nudge_sig.is_some());
        assert!(fx.row(run.id).await.stalled_at.is_none());
    }

    async fn wait_child_after_nudge_is_not_stalled() {
        let (fx, rs) = nudged_then("1 0 0.0 10:00 claude\n2 1 0.0 00:30 sleep 100\n", 11).await;
        assert_eq!(flagged(&rs), 0);
        assert!(fx.rec.raised.lock().unwrap().is_empty());
        assert!(fx.items("stalled").await.is_empty());
    }

    async fn wait_child_counts_until_wait_max_then_overdue_once() {
        let fx = Fx::new().await;
        fx.spawn("T-1").await;
        fx.set_ps("1 0 0.0 10:00 claude\n2 1 0.0 00:30:00 sleep 100\n");
        fx.pass(&none()).await;
        fx.run_for(15 * 60, &none()).await;
        assert_eq!(fx.said(), 0);
        assert!(fx.events("WAIT_OVERDUE").await.is_empty());
        fx.set_ps("1 0 0.0 10:00 claude\n2 1 0.0 01:10:00 sleep 100\n");
        fx.run_for(11 * 60, &none()).await;
        assert_eq!(fx.events("WAIT_OVERDUE").await.len(), 1);
        assert!(!fx.events("WAIT_OVERDUE").await[0].judgment);
        assert_eq!(fx.said(), 1, "over wait_max the child no longer counts");
    }

    async fn worktree_write_counts() {
        let fx = Fx::new().await;
        let wt = fx.dir.path().join("wt");
        fs::create_dir_all(&wt).unwrap();
        fs::write(wt.join("a.rs"), "x").unwrap();
        let run = fx.spawn_on("T-1", None, Some(&wt)).await;
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        for _ in 0..6 {
            fx.run_for(4 * 60, &none()).await;
            fs::OpenOptions::new()
                .write(true)
                .open(wt.join("a.rs"))
                .unwrap()
                .set_modified(st(fx.now()))
                .unwrap();
        }
        assert_eq!(fx.said(), 0, "24 min of writes");
        assert!(fx.row(run.id).await.stalled_at.is_none());
        fx.run_for(11 * 60, &none()).await;
        assert_eq!(fx.said(), 1);
    }

    async fn hookless_run_can_stall() {
        let fx = Fx::with(|c| {
            for r in c.runtimes.values_mut() {
                r.hooks = false;
            }
        })
        .await;
        let run = fx.spawn("T-1").await;
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        fx.run_for(9 * 60, &none()).await;
        assert_eq!(fx.said(), 0);
        fx.run_for(2 * 60, &none()).await;
        assert_eq!(fx.said(), 1, "a hookless run is nudged by its silence");
        let rs = fx.run_for(11 * 60, &none()).await;
        assert_eq!(flagged(&rs), 1);
        assert!(fx.row(run.id).await.stalled_at.is_some());
    }

    async fn hookless_screen_output_is_activity() {
        let fx = Fx::with(|c| {
            for r in c.runtimes.values_mut() {
                r.hooks = false;
            }
        })
        .await;
        fx.spawn("T-1").await;
        let block = fx
            .store
            .latest_launch(1)
            .await
            .unwrap()
            .unwrap()
            .block_id
            .unwrap();
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        for i in 0..8 {
            fs::write(
                fx.dir.path().join(format!("rex/screen.{block}")),
                format!("working {i}\n"),
            )
            .unwrap();
            fx.run_for(3 * 60, &none()).await;
        }
        assert_eq!(fx.said(), 0, "24 min of changing output");
    }

    async fn nudge_cap_unchanged_sig_files_item_once() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        for _ in 0..3 {
            cycle(&fx).await;
        }
        assert_eq!(fx.said(), 3);
        assert!(fx.events("NUDGE_CAP").await.is_empty());
        fx.run_for(11 * 60, &none()).await;
        let caps = fx.events("NUDGE_CAP").await;
        assert_eq!(caps.len(), 1);
        assert!(caps[0].judgment);
        assert_eq!(fx.said(), 3, "no more nudges");
        assert_eq!(
            *fx.rec.notes.lock().unwrap(),
            vec!["T-1 ignores nudges".to_string()]
        );
        assert_eq!(fx.items("nudge_cap").await.len(), 1);
        fx.answer("T-1").await;
        fx.run_for(30 * 60, &none()).await;
        assert_eq!(fx.events("NUDGE_CAP").await.len(), 1);
        assert_eq!(fx.items("nudge_cap").await.len(), 1);
        assert_eq!(fx.said(), 3);
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert_eq!(l.nudges, 3);
    }

    async fn nudge_cap_resets_on_progress() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.set_ps(IDLE_TABLE);
        fx.pass(&none()).await;
        cycle(&fx).await;
        cycle(&fx).await;
        assert_eq!(fx.said(), 2);
        // real progress: the status file changes
        fs::write(fx.run_dir("T-1").join("status"), "implementing the thing").unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(fx.run_dir("T-1").join("status"))
            .unwrap()
            .set_modified(st(fx.now()))
            .unwrap();
        fx.beat("T-1");
        for _ in 0..3 {
            cycle(&fx).await;
        }
        assert!(fx.events("NUDGE_CAP").await.is_empty());
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert_eq!(l.nudges, 3, "the count started over after the change");
        assert_eq!(fx.said(), 5);
    }

    #[tokio::test]
    async fn p31_holder_stalled() {
        let fx = Fx::new().await;
        let locks = holder_fx(&fx).await;
        fx.run_for(9 * 60, &locks).await;
        assert!(fx.events("HOLDER_STALLED").await.is_empty());
        fx.run_for(2 * 60, &locks).await;
        let evs = fx.events("HOLDER_STALLED").await;
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].ticket.as_deref(), Some("T-2"));
        assert!(evs[0].judgment);
        let items = fx.items("holder_stalled").await;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].ticket, "T-1");
        fx.run_for(20 * 60, &locks).await;
        assert_eq!(
            fx.events("HOLDER_STALLED").await.len(),
            1,
            "once per window"
        );
        assert_eq!(fx.items("holder_stalled").await.len(), 1);
        // the waiter is not flagged for waiting, and neither is the holder
        assert!(fx.row(2).await.stalled_at.is_none());
        assert!(fx.row(1).await.stalled_at.is_none());
    }

    pub async fn unseen_review_items() {
        use fleet_orchestrator::state::RunState;
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        let u = warm_unseen(&fx).await;
        // a running run is not reported
        assert_eq!(unseen_ticks(&fx, &u).await, 0);
        set_state(&fx, run.id, RunState::Blocked).await;
        assert_eq!(unseen_ticks(&fx, &u).await, 1);
        assert_eq!(unseen_ticks(&fx, &u).await, 0, "once");
        assert_eq!(fx.items("unseen-blocked").await.len(), 1);
        assert_eq!(fx.events("unseen").await.len(), 1);
        assert!(!fx.events("unseen").await[0].judgment);
        assert_eq!(
            fx.rec
                .notes
                .lock()
                .unwrap()
                .iter()
                .filter(|n| n.contains("no manager is attached"))
                .count(),
            1
        );
        // a new state is a new report
        set_state(&fx, run.id, RunState::Failed).await;
        assert_eq!(unseen_ticks(&fx, &u).await, 1);
        assert_eq!(fx.items("unseen-failed").await.len(), 1);
        let run2 = fx.spawn("T-2").await;
        set_state(&fx, run2.id, RunState::Review).await;
        assert_eq!(unseen_ticks(&fx, &u).await, 1);
        assert_eq!(fx.items("unseen-review").await.len(), 1);
    }
}

mod fo {

    use std::fs;
    use std::time::Duration;

    use std::path::Path;

    use fleet_orchestrator::failover::{self};
    use fleet_orchestrator::liveness::Liveness;
    use fleet_orchestrator::ops;
    use fleet_orchestrator::state::RunState;
    use fleet_orchestrator::store::Store;

    use crate::failover_fx::*;
    #[tokio::test]
    async fn p37_failover_retry() {
        retry_with_backoff().await;
        next_model_then_runtime();
        billing_error_relaunches_next_entry().await;
    }

    async fn retry_with_backoff() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        rex_down(&fx, true);
        let o = fleet_orchestrator::protocol::SpawnOverrides {
            model: Some("opus".into()),
            ..Default::default()
        };
        // the failover attempt: Rex is down, the run stays as it was and a retry is scheduled
        let r = ops::relaunch_or_fail(&fx.ctx, &fx.rref("T-1"), &o).await;
        assert!(matches!(r, Ok(None)), "{r:?}");
        let t0 = fx.now();
        assert_eq!(retry_of(&fx, run.id).await, Some(format!("1:{}", t0 + 60)));
        assert_eq!(fx.row(run.id).await.state, RunState::Running);
        // before the backoff ends nothing is tried
        let calls = || fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap_or_default();
        let before = calls();
        fx.clock.advance(Duration::from_secs(30));
        fx.pass(&none()).await;
        assert_eq!(calls(), before, "no attempt inside the backoff");
        // tick 1 (after 1 min) and tick 2 (after 2 more) fail again; the delay doubles
        fx.clock.advance(Duration::from_secs(31));
        fx.pass(&none()).await;
        assert_eq!(
            retry_of(&fx, run.id).await,
            Some(format!("2:{}", fx.now() + 120))
        );
        fx.clock.advance(Duration::from_secs(121));
        fx.pass(&none()).await;
        assert_eq!(
            retry_of(&fx, run.id).await,
            Some(format!("3:{}", fx.now() + 240))
        );
        assert_eq!(
            fx.row(run.id).await.state,
            RunState::Running,
            "never failed"
        );
        // Rex is back: tick 4 starts the run on the model the failover chose
        rex_down(&fx, false);
        fx.clock.advance(Duration::from_secs(241));
        fx.pass(&none()).await;
        let row = fx.row(run.id).await;
        assert_eq!(row.state, RunState::Running);
        assert_eq!(row.model.as_deref(), Some("opus"));
        assert_eq!(retry_of(&fx, run.id).await, None, "retry cleared");
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert!(
            l.ended_at.is_none() && l.block_id.is_some(),
            "a live launch"
        );
        assert!(fx.rec.raised.lock().unwrap().is_empty(), "no NEEDS_OWNER");
    }

    fn next_model_then_runtime() {
        let cfg = cfg_of("account,model,runtime", &CHAIN);
        assert_eq!(nx(&cfg, "claude", Some("sonnet")), pair("claude", "opus"));
        assert_eq!(nx(&cfg, "claude", Some("opus")), pair("opencode", "big"));
        assert_eq!(nx(&cfg, "opencode", Some("big")), None);
    }

    async fn billing_error_relaunches_next_entry() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        let row = error_status(&fx, &run, "billing_error").await;
        failover::on_status(&fx.ctx, &row, "error", Some("billing_error"))
            .await
            .unwrap();
        let ls = fx.store.list_launches(run.id).await.unwrap();
        assert_eq!(ls.len(), 2);
        assert_eq!(ls[1].runtime.as_deref(), Some("claude"));
        assert_eq!(ls[1].model.as_deref(), Some("opus"));
        let evs = fx
            .store
            .events_after(0, Default::default(), 1000)
            .await
            .unwrap();
        assert_eq!(events_of(evs.clone(), "FAILOVER"), 1);
        let line = evs.iter().find(|e| e.kind == "FAILOVER").unwrap();
        assert!(!line.judgment);
        assert!(
            fleet_orchestrator::events::format_line(line)
                .contains("claude:sonnet -> claude:opus (billing_error)")
        );
        assert_eq!(fx.row(run.id).await.model.as_deref(), Some("opus"));
    }

    #[tokio::test]
    async fn p36_refusal_no_switch() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        let row = error_status(&fx, &run, "refusal").await;
        failover::on_status(&fx.ctx, &row, "error", Some("refusal"))
            .await
            .unwrap();
        failover::on_status(&fx.ctx, &row, "error", Some("refusal"))
            .await
            .unwrap();
        let r = fx.row(run.id).await;
        assert_eq!(r.waiting_reason.as_deref(), Some("paused: refusal"));
        assert_eq!(r.limited_until, None);
        assert_eq!(
            fx.store.list_launches(run.id).await.unwrap().len(),
            1,
            "no switch"
        );
        let evs = fx.events("REFUSAL").await;
        assert_eq!(evs.len(), 1);
        assert!(evs[0].judgment);
        assert_eq!(
            fx.notes()
                .iter()
                .filter(|n| *n == "T-1: request refused by model safeguards")
                .count(),
            1
        );
        assert_eq!(fx.items("refusal").await, 1);
        // a paused run is not judged for its quiet
        let rs = fx.run_for(3600, &none()).await;
        assert_eq!(rs.iter().map(|r| r.stalled.len()).sum::<usize>(), 0);
        // the text alone also reads as a refusal
        let fx2 = Fx::new().await;
        let run2 = fx2.spawn("T-1").await;
        fx2.store
            .set_program_status(
                run2.id,
                Some("error"),
                Some("unknown"),
                Some("usage policy violation"),
            )
            .await
            .unwrap();
        let row2 = fx2.row(run2.id).await;
        failover::on_status(&fx2.ctx, &row2, "error", Some("unknown"))
            .await
            .unwrap();
        assert_eq!(fx2.events("REFUSAL").await.len(), 1);
        assert_eq!(fx2.store.list_launches(run2.id).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn p35_exit_classes() {
        claude_login().await;
        network_down_pauses_then_continue_nudge().await;
    }

    async fn network_down_pauses_then_continue_nudge() {
        let mut fx = Fx::new().await;
        let route = route_fake(&fx);
        fx.live = Liveness::with_ps_bin(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/host-fakes/ps"),
        )
        .with_route_bin(route);
        let run = fx.spawn("T-1").await;
        fx.pass(&none()).await;
        fs::write(fx.down_flag(), "").unwrap();
        // far past stale_after: nothing is flagged or nudged while the network is down
        let rs = fx.run_for(3 * 3600, &none()).await;
        assert_eq!(rs.iter().map(|r| r.stalled.len()).sum::<usize>(), 0);
        assert_eq!(fx.said("Supervisor: no output"), 0);
        assert_eq!(fx.said("continue"), 0);
        fs::remove_file(fx.down_flag()).unwrap();
        fx.run_for(10, &none()).await;
        assert_eq!(fx.said("continue"), 1);
        let evs = fx.events("NUDGE").await;
        assert_eq!(evs.len(), 1);
        assert!(
            fleet_orchestrator::events::format_line(&evs[0]).contains("network back: continue")
        );
        // timers restarted: the quiet of the outage is not held against the run
        assert!(fx.row(run.id).await.stalled_at.is_none());
        fx.run_for(60, &none()).await;
        assert_eq!(fx.said("continue"), 1, "once");
    }

    async fn claude_login() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        let msg = "Claude account problem (authentication_failed): run /login in a Claude tab";
        let row = error_status(&fx, &run, "authentication_failed").await;
        failover::on_status(&fx.ctx, &row, "error", Some("authentication_failed"))
            .await
            .unwrap();
        // besides the failover
        assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 2);
        assert_eq!(fx.notes().iter().filter(|n| *n == msg).count(), 1);
        assert_eq!(fx.items("claude-login").await, 1);
        let row = error_status(&fx, &run, "authentication_failed").await;
        failover::on_status(&fx.ctx, &row, "error", Some("authentication_failed"))
            .await
            .unwrap();
        assert_eq!(
            fx.notes().iter().filter(|n| *n == msg).count(),
            1,
            "within 6 h"
        );
        fx.clock.advance(Duration::from_secs(6 * 3600 + 1));
        // a fresh run still on the first entry (the first one is deeper in the chain by now)
        let run = fx.spawn("T-2").await;
        let row = error_status(&fx, &run, "authentication_failed").await;
        failover::on_status(&fx.ctx, &row, "error", Some("authentication_failed"))
            .await
            .unwrap();
        assert_eq!(fx.notes().iter().filter(|n| *n == msg).count(), 2);
    }
}

mod imp {

    use std::fs;

    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::state::RunState;
    use fleet_orchestrator::store::Store;

    use crate::import_fx::*;
    #[tokio::test]
    async fn p47_import_state() {
        let fx = Fx::new().await;
        fx.import().await;
        let run = fx.run("demo", "T-1", RunKind::Work).await.unwrap();
        assert_eq!(run.state, RunState::Running);
        assert_eq!(
            run.run_dir,
            fx.bash.join("runs/demo/T-1").display().to_string()
        );
        assert_eq!(run.runtime.as_deref(), Some("claude"));
        assert_eq!(run.rex_session.as_deref(), Some("session:demo-1"));
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert_eq!(l.id, "11111111-1111-4111-8111-111111111111");
        assert_eq!(l.block_id.as_deref(), Some("b1"));
        assert_eq!(l.window_id.as_deref(), Some("w1"));
        assert_eq!(l.model.as_deref(), Some("fake/model-a"));
        // messages minus the ones already recorded
        assert_eq!(l.messages, 2);
        // nothing was copied into the fleet state dir for an adopted run
        assert!(!fx.state.join("runs/demo/T-1").exists());

        // the review run of the same ticket, and the opencode run with the persona default model
        let rv = fx.run("demo", "T-1", RunKind::Review).await.unwrap();
        assert_eq!(rv.state, RunState::Running);
        let oc = fx.run("side", "DEMO-12", RunKind::Work).await.unwrap();
        assert_eq!(oc.state, RunState::Running);
        assert_eq!(oc.oc_session.as_deref(), Some("ses_fleetdemo12"));
        let l = fx.store.latest_launch(oc.id).await.unwrap().unwrap();
        assert_eq!(l.id, "55555555-5555-4555-8555-555555555555");
        assert_eq!(l.model.as_deref(), Some("fake/model-b"));
        assert_eq!(l.oc_base, Some(1200));
    }

    #[tokio::test]
    async fn p48_import_config() {
        let fx = Fx::new().await;
        fx.import().await;
        let got = fs::read_to_string(fx.personal("demo")).unwrap();
        let want = r#"[defaults]
model = "fake/model-a"
persona = "coder"
runtime = "claude"

[failover_chain]
coder = ["claude:fake/model-a", "opencode:fake/model-b"]

[requires]
max_workers = "auto"

[tracker]
backend = "local"
dir = "tickets"
prefix = "T"
"#;
        assert_eq!(got, want);
        // it loads as a config
        let text = fs::read_to_string(fx.personal("demo")).unwrap();
        assert!(text.parse::<toml::Table>().is_ok());
    }
}

mod ev {
    use std::sync::Arc;
    use std::time::Duration;

    use fleet_orchestrator::clock::FakeClock;
    use fleet_orchestrator::config::TrackerBackend;
    use fleet_orchestrator::events::{Hub, format_line};
    use fleet_orchestrator::protocol::SubscribeParams;
    use fleet_orchestrator::store::Store;

    use crate::autostart_fx::Fx;
    use crate::events_support::{Probe, idle_count, mem};

    pub async fn idle_repeats_every_idle_every() {
        let store = mem().await;
        let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
        let h = Hub::new(store.clone(), clock.clone());
        let (_rx, _acks) = h.subscribe(SubscribeParams {
            lanes: false,
            consumer: Some("manager:demo".into()),
            project: Some("demo".into()),
            judgment_only: true,
            tail: None,
            manager: None,
        });
        let probe = Probe(std::sync::Mutex::new((0, 3)));
        let every = Duration::from_secs(30 * 60);
        h.idle_tick(&probe, every).await.unwrap();
        assert_eq!(idle_count(&store).await, 1);
        let rows = store.events_after(0, Default::default(), 10).await.unwrap();
        assert_eq!(
            format_line(&rows[0]),
            "IDLE - 3 free slots, nothing queued (#1)"
        );
        clock.advance(Duration::from_secs(10 * 60));
        h.idle_tick(&probe, every).await.unwrap();
        assert_eq!(idle_count(&store).await, 1);
        clock.advance(Duration::from_secs(20 * 60));
        *probe.0.lock().unwrap() = (1, 3);
        h.idle_tick(&probe, every).await.unwrap();
        assert_eq!(idle_count(&store).await, 1, "a queued run stops IDLE");
        *probe.0.lock().unwrap() = (0, 3);
        h.idle_tick(&probe, every).await.unwrap();
        assert_eq!(idle_count(&store).await, 2);
    }

    pub async fn extra_candidates_beyond_free_slots_are_queued() {
        let fx = Fx::with(TrackerBackend::Github, |c| c.capacity.hard_max = 1).await;
        fx.mirror("A-1", "ready", 300).await;
        fx.mirror("B-2", "ready", 200).await;
        let rep = fx.go().await;
        assert_eq!(
            rep.started,
            vec!["AUTO-STARTED A-1 :: title A-1".to_string()]
        );
        assert_eq!(rep.queued, vec!["AUTO-QUEUED B-2 :: title B-2".to_string()]);
        assert_eq!(fx.events("AUTO-QUEUED").await.len(), 1);
    }
}

mod qu {

    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::state::RunState;

    use crate::support::mem_store::MemStore;

    use crate::queue_fx::*;
    #[tokio::test]
    async fn p26_idle_auto_and_drain_log() {
        drain_log().await;
        crate::ev::idle_repeats_every_idle_every().await;
        crate::ev::extra_candidates_beyond_free_slots_are_queued().await;
    }

    async fn drain_log() {
        use fleet_orchestrator::paths::Paths;
        let store = MemStore::new().await;
        store
            .add("p", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
            .await;
        store
            .add("p", "T-2", RunState::Queued, ExecLevel::Light, 0, 2)
            .await;
        let sp = FakeSpawner::default();
        // one local slot: T-1 starts, T-2 waits
        let rep = run_pass(&store, sample(4.5, 0.0), &sp).await;
        assert!(
            rep.decisions.iter().any(|d| d.kind == "STARTED"),
            "{:?}",
            rep.decisions
        );
        let t = tempfile::TempDir::new().unwrap();
        let state = t.path().join("state").display().to_string();
        let paths = Paths::from_lookup(|k| (k == "FLEET_STATE_DIR").then(|| state.clone()));
        fleet_orchestrator::queue::log_decisions(
            &paths,
            "2026-12-21T10:20:30Z".parse().unwrap(),
            &rep.decisions,
        );
        let log = std::fs::read_to_string(paths.runs_dir.join("p/drain.log")).unwrap();
        let re = |kind: &str, ticket: &str| {
            log.lines().any(|l| {
                let b = l.as_bytes();
                l.len() > 20
                    && b[4] == b'-'
                    && b[7] == b'-'
                    && b[10] == b' '
                    && b[13] == b':'
                    && b[16] == b':'
                    && l[20..].starts_with(&format!("{kind} {ticket} "))
            })
        };
        assert!(re("STARTED", "T-1"), "{log}");
        assert!(re("WAITING", "T-2"), "{log}");
        // prune keeps the last 500 lines
        let path = paths.runs_dir.join("p/drain.log");
        let mut big = String::new();
        for i in 0..600 {
            big.push_str(&format!("2026-12-21 10:00:00 STARTED T-{i} run {i}\n"));
        }
        std::fs::write(&path, big).unwrap();
        fleet_orchestrator::prune::trim_drain_logs(&paths.runs_dir).unwrap();
        let kept = std::fs::read_to_string(&path).unwrap();
        assert_eq!(kept.lines().count(), 500);
        assert!(kept.lines().next().unwrap().contains("T-100 "));
        assert!(kept.lines().last().unwrap().contains("T-599 "));
    }

    pub async fn fair_share_order() {
        let store = MemStore::new().await;
        let a1 = store
            .add("a", "T-1", RunState::Queued, ExecLevel::Local, 0, 1)
            .await;
        let a2 = store
            .add("a", "T-2", RunState::Queued, ExecLevel::Local, 0, 2)
            .await;
        let b1 = store
            .add("b", "T-1", RunState::Queued, ExecLevel::Local, 0, 3)
            .await;
        let sp = FakeSpawner::default();
        run_pass(&store, roomy(), &sp).await;
        assert_eq!(sp.started(), vec![a1, b1, a2]);
    }
}

mod pw {

    use fleet_orchestrator::capacity::no_spawn_next;

    use crate::power_fx::*;
    #[test]
    fn p39_battery_hysteresis() {
        let p = power();
        let mut st = false;
        let mut seen = Vec::new();
        for pct in [21.0, 19.0, 22.0, 24.0, 25.0] {
            st = no_spawn_next(st, Some(false), Some(pct), &p);
            seen.push(st);
        }
        assert_eq!(seen, vec![false, true, true, true, false]);
    }
}

mod live {

    use std::time::Duration;

    use fleet_orchestrator::store::Store;

    use crate::liveness_fx::*;
    #[tokio::test]
    async fn p33_sleep_boot_reset() {
        sleep_resets_timers().await;
        // Rust has no boot check: a fleetd restart is its boot, and its first pass resets the
        // timers (docs/parity.md, intended divergence; no `time_reset` event is emitted)
        first_pass_after_start_resets_timers().await;
    }

    async fn first_pass_after_start_resets_timers() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.clock.advance(Duration::from_secs(3 * 3600));
        let r = fx.pass(&none()).await;
        assert!(r.stalled.is_empty());
        assert!(fx.row(run.id).await.stalled_at.is_none());
    }

    async fn sleep_resets_timers() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        fx.pass(&none()).await;
        fx.run_for(TICK, &none()).await;
        fx.clock.sleep(Duration::from_secs(2 * 3600));
        let r = fx.pass(&none()).await;
        assert!(
            r.stalled.is_empty(),
            "the sleep is not the worker's silence"
        );
        let rs = fx.run_for(9 * 60, &none()).await;
        assert_eq!(flagged(&rs), 0);
        let rs = fx.run_for(2 * 60, &none()).await;
        assert_eq!(flagged(&rs), 1);
        assert!(fx.row(run.id).await.stalled_at.is_some());
    }

    #[tokio::test]
    async fn p34_dead_relaunch_cap() {
        let fx = Fx::new().await;
        let run = fx.spawn("T-1").await;
        for _ in 0..3 {
            kill(&fx, &run).await;
            fx.clock.advance(Duration::from_secs(60));
            let r = fx.pass(&none()).await;
            assert_eq!(r.relaunched, vec![run.id]);
            place(&fx, &run).await;
        }
        kill(&fx, &run).await;
        fx.clock.advance(Duration::from_secs(60));
        let r = fx.pass(&none()).await;
        assert!(r.relaunched.is_empty());
        assert_eq!(r.capped, vec![run.id]);
        assert_eq!(
            fx.row(run.id).await.fail_kind.as_deref(),
            Some("relaunch_cap")
        );
        assert_eq!(
            *fx.rec.raised.lock().unwrap(),
            vec!["relaunch_cap".to_string()]
        );
        let r = fx.pass(&none()).await;
        assert!(r.capped.is_empty() && r.relaunched.is_empty());
        assert_eq!(fx.store.list_launches(run.id).await.unwrap().len(), 4);
    }
}
