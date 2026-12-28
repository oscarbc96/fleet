mod fake_store;
mod opencode_db;
mod opencode_fx;
mod support;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use fleet_orchestrator::rex::{
    BlockInfo, OpenWindow, ProcState, ProgStatus, ProgramStatus, Result as RexResult, ResumeRecord,
    RexError, RexEvent, SessionInfo, Terminal, WindowRef,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::clock::Clock;
use fleet_orchestrator::config::CapacityCfg;
use fleet_orchestrator::events::EventKind;
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::opencode;
use fleet_orchestrator::ops::{self};
use fleet_orchestrator::probe::{Pressure, Sampler, SystemSample, Thermal};
use fleet_orchestrator::protocol::{SetParams, SpawnOverrides, SwitchParams};
use fleet_orchestrator::queue::{RecentSpawns, SlotGate, pass_with};
use fleet_orchestrator::reconcile;
use fleet_orchestrator::remote::hostcache::NoHosts;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState, WorkerState};
use fleet_orchestrator::store::{
    EventFilter, ReviewFilter, ReviewState, RunRow, SpoolOp, Store, Verdict,
};
use fleet_orchestrator::switch;
use uuid::Uuid;

use opencode_fx::{Fx, host_fake, split_window};
use support::TestEnv;

/// opencode 2.3+ has no `--agent` or `--model` on the TUI: both travel in the config content.
#[tokio::test]
async fn launch_carries_persona_and_model_with_effort_in_config_content() {
    let fx = Fx::new().await;
    let mut params = fx.params(None);
    params.persona = Some("reviewer".into());
    params.effort = Some("high".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }

    let win = fs::read_to_string(fx.rex().join("win.w1")).unwrap();
    let (env, rest) = split_window(&win);
    assert!(
        !rest.contains("--agent") && !rest.contains("--model"),
        "{rest}"
    );
    let content = env
        .iter()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| serde_json::from_str::<serde_json::Value>(v).unwrap())
        .unwrap();
    assert_eq!(
        content,
        serde_json::json!({
            "lsp": false,
            "formatter": false,
            "model": "fake/model-a#high",
            "default_agent": "reviewer",
            // the persona file may name its own model; the run's model must win
            // a project agent of the same name may make it a subagent, which cannot be default
            "agents": {"reviewer": {"model": "fake/model-a#high", "mode": "primary"}},
        })
    );
}

/// A mise install of fleet under `home`: `installs/fleet/<v>/fleet`, the `global` link and a shim
/// that is mise itself. Like the real one it looks for its data under `XDG_DATA_HOME` and refuses
/// a folder with an untrusted `mise.toml`. Returns the shim and the tool's install dir.
fn fake_mise(home: &Path) -> (PathBuf, PathBuf) {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let data = home.join(".local/share/mise");
    let tool = data.join("installs/fleet");
    fs::create_dir_all(tool.join("1.0.0")).unwrap();
    symlink(env!("CARGO_BIN_EXE_fleet"), tool.join("1.0.0/fleet")).unwrap();
    symlink("./1.0.0", tool.join("global")).unwrap();
    let mise = home.join(".local/bin/mise");
    fs::create_dir_all(mise.parent().unwrap()).unwrap();
    fs::write(
        &mise,
        format!(
            r#"#!/bin/sh
if [ -f mise.toml ]; then echo "mise ERROR mise.toml is not trusted" >&2; exit 1; fi
if [ "$1 $2" = "which fleet" ]; then echo "{0}/$(readlink "{0}/global" | cut -c3-)/fleet"; exit; fi
bin="${{XDG_DATA_HOME:-$HOME/.local/share}}/mise/installs/fleet/global/fleet"
if [ ! -x "$bin" ]; then echo "mise ERROR fleet is not a valid shim." >&2; exit 1; fi
exec "$bin" "$@"
"#,
            tool.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&mise, fs::Permissions::from_mode(0o755)).unwrap();
    let shim = data.join("shims/fleet");
    fs::create_dir_all(shim.parent().unwrap()).unwrap();
    symlink(&mise, &shim).unwrap();
    (shim, tool)
}

/// `$FLEET_BIN hook guard` as the plugin runs it, with exactly the env of a launch.
fn guard_call(env: &[(String, String)], cwd: &Path) -> std::process::Output {
    use std::io::Write;
    let get = |k: &str| &env.iter().find(|(n, _)| n == k).unwrap().1;
    let mut child = std::process::Command::new(get("FLEET_BIN"))
        .args(["hook", "guard", "--run", get("FLEET_RUN")])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)))
        .current_dir(cwd)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // a shim that fails does not read its input
    let _ = child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"tool_name":"Bash","tool_input":{"command":"pwd"}}"#);
    child.wait_with_output().unwrap()
}

/// The run's `XDG_*` and a project's `mise.toml` both break a mise shim, so a worker gets the
/// binary behind it, by a path that a later upgrade keeps.
#[tokio::test]
async fn guard_runs_in_the_launch_env_when_fleet_is_a_mise_shim() {
    let mut fx = Fx::new().await;
    let (shim, tool) = fake_mise(&fx.ctx.paths.home);
    fx.ctx.paths.fleet_bin = shim;
    fx.spawn(None).await;
    let win = fs::read_to_string(fx.rex().join("win.w1")).unwrap();
    let (env, _) = split_window(&win);

    let plain = fx.dir.path().join("plain");
    let with_config = fx.dir.path().join("with-config");
    fs::create_dir_all(&plain).unwrap();
    fs::create_dir_all(&with_config).unwrap();
    fs::write(with_config.join("mise.toml"), "[tools]\n").unwrap();
    let check = |when: &str| {
        for cwd in [&plain, &with_config] {
            let out = guard_call(&env, cwd);
            assert!(
                out.status.success(),
                "{when}, {}: {:?} {}",
                cwd.display(),
                out.status.code(),
                String::from_utf8_lossy(&out.stderr)
            );
        }
    };
    check("at launch");

    // the `op` shim and the protocol name the same binary
    let bin = tool.join("global/fleet").display().to_string();
    let op = fs::read_to_string(fx.run_dir().join("guardbin/op")).unwrap();
    assert!(op.contains(&bin), "{op}");
    assert!(fx.pastes()[0].contains(&bin), "{}", fx.pastes()[0]);

    // an upgrade during the run: the link moves and the old version is pruned
    fs::rename(tool.join("1.0.0"), tool.join("2.0.0")).unwrap();
    fs::remove_file(tool.join("global")).unwrap();
    std::os::unix::fs::symlink("./2.0.0", tool.join("global")).unwrap();
    check("after an upgrade");
}

/// opencode merges a project's agent over fleet's file, and a subagent cannot be the default.
#[tokio::test]
async fn persona_starts_when_the_project_defines_it_as_a_subagent() {
    let fx = short_wait().await;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let agents = std::path::Path::new(run.cwd.as_deref().unwrap()).join(".opencode/agents");
    fs::create_dir_all(&agents).unwrap();
    fs::write(agents.join("coder.md"), "---\nmode: subagent\n---\n").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap_or_default();
    assert_eq!(fx.state(&run).await, RunState::Running, "{status}");
}

/// `fut` driven until `done` says so; a launch that ends before that is a failure of the test.
async fn drive_until<F: std::future::Future + Unpin>(fut: &mut F, done: impl Fn() -> bool) {
    for _ in 0..support::polls(10) {
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut *fut)
                .await
                .is_err(),
            "the launch ended too early"
        );
        if done() {
            return;
        }
    }
    panic!("condition never met");
}

fn captures(fx: &Fx) -> usize {
    let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap_or_default();
    calls.lines().filter(|l| l.contains("capture ")).count()
}

fn enters(fx: &Fx) -> usize {
    let sent = fx.sent();
    sent.lines()
        .filter(|l| l.starts_with("send-key") && l.ends_with("enter"))
        .count()
}

/// opencode runs a `--prompt` before it has loaded its agents and models, as `build` on another
/// model. So the message is typed, and only into a composer that shows what was asked.
#[tokio::test]
async fn first_message_is_typed_once_and_only_when_the_composer_is_ready() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let mut params = fx.params(None);
    params.effort = Some("high".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    drive_until(&mut start, || captures(&fx) > 5).await;
    assert_eq!(fx.sent(), "", "typed before opencode was ready");
    assert_eq!(fx.state(&run).await, RunState::Spawning);
    let win = fs::read_to_string(fx.rex().join("win.w1")).unwrap();
    assert!(!win.contains("--prompt"), "{win}");

    fs::remove_file(&knob).unwrap();
    start.await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    let pastes = fx.pastes();
    assert_eq!(pastes.len(), 1, "{pastes:?}");
    let brief = fx.run_dir().join("brief.md").display().to_string();
    assert!(pastes[0].contains(&brief), "{pastes:?}");
    assert_eq!(enters(&fx), 1);
}

#[tokio::test]
async fn composer_that_never_gets_ready_fails_the_launch() {
    let fx = short_wait().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let status = failed_spawn(&fx, None).await;
    assert!(
        status.contains("was not ready") && status.contains("No provider selected"),
        "{status}"
    );
    assert_eq!(fx.sent(), "", "nothing may be sent");
    assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
}

async fn short_wait() -> Fx {
    Fx::with("opencode-tui", |c| {
        c.opencode.plugin_wait = Duration::from_millis(1500)
    })
    .await
}

/// Spawn a run whose launch must fail; returns its status file.
async fn failed_spawn(fx: &Fx, effort: Option<&str>) -> String {
    let mut params = fx.params(None);
    params.effort = effort.map(str::to_owned);
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    fs::read_to_string(fx.run_dir().join("status")).unwrap()
}

/// An account that does not cover the model: opencode picks another one and says so only in the
/// composer. The brief must not go there.
#[tokio::test]
async fn composer_with_other_values_fails_the_launch_before_anything_is_sent() {
    for (knob, text, effort, want) in [
        (
            "oc.shown",
            "coder|Name of other Fake|",
            None,
            "Name of other",
        ),
        (
            "oc.shown",
            "build|Name of fake/model-a Fake|",
            None,
            "Build",
        ),
        (
            "oc.shown",
            "coder|Name of fake/model-a Fake|",
            Some("high"),
            "effort `high`",
        ),
        ("oc.nomodel", "", None, "does not offer the model"),
    ] {
        let fx = short_wait().await;
        fs::write(fx.rex().join(knob), text).unwrap();
        let status = failed_spawn(&fx, effort).await;
        assert!(status.contains(want), "{text}: {status}");
        assert_eq!(fx.sent(), "", "{text}");
    }
}

#[tokio::test]
async fn model_not_offered_names_the_login() {
    let cases = [
        (short_wait().await, "login used: no active credential"),
        (
            Fx::with("opencode", |cfg| {
                cfg.opencode.plugin_wait = Duration::from_millis(1500);
                cfg.accounts.insert(
                    "oc".into(),
                    fleet_orchestrator::config::AccountCfg {
                        runtime: "opencode".into(),
                        integration: Some("anthropic".into()),
                        credential: Some("work".into()),
                        ..Default::default()
                    },
                );
            })
            .await,
            "login used: account `oc`",
        ),
    ];
    for (fx, want) in cases {
        fs::write(fx.rex().join("oc.nomodel"), "").unwrap();
        let status = failed_spawn(&fx, None).await;
        assert!(status.contains(want), "{status}");
    }
}

/// Rex reports the closed tab as an event, and its "window closed" must not become the reason.
#[tokio::test]
async fn failed_launch_is_recorded_before_its_tab_closes() {
    let fx = short_wait().await;
    fs::write(fx.rex().join("oc.nomodel"), "").unwrap();
    let status = fx.run_dir().join("status");
    fs::write(fx.rex().join("close.copies"), status.to_str().unwrap()).unwrap();
    failed_spawn(&fx, None).await;
    let at_close = fs::read_to_string(fx.rex().join("close.copy")).unwrap();
    assert!(at_close.contains("does not offer the model"), "{at_close}");
}

#[tokio::test]
async fn manager_message_waits_for_the_launch_that_starts() {
    let fx = short_wait().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    fs::remove_file(fx.rex().join("oc.notready")).unwrap();
    ops::relaunch(&fx.ctx, &fx.r(), false, false, &SpawnOverrides::default())
        .await
        .unwrap();
    let typed = fx.pastes();
    assert_eq!(typed.len(), 1);
    assert_eq!(typed[0].matches("use the old API").count(), 1, "{typed:?}");
}

/// The next launch starts, and carries the message that waited for the failed one.
async fn relaunch_after_failure(fx: &Fx) {
    fs::remove_file(fx.rex().join("oc.notready")).unwrap();
    ops::relaunch(&fx.ctx, &fx.r(), false, false, &SpawnOverrides::default())
        .await
        .unwrap();
    assert_message_typed_once(fx);
}

fn assert_message_typed_once(fx: &Fx) {
    let typed = fx.pastes();
    assert_eq!(typed.len(), 1, "{typed:?}");
    assert_eq!(typed[0].matches("use the old API").count(), 1, "{typed:?}");
}

/// Rex reports that the first tab is gone, while its launch still waits.
async fn tab_goes_away(fx: &Fx, run: &RunRow, ev: RexEvent) {
    reconcile::on_event(&fx.ctx.hub, &*fx.ctx.notifier, &*fx.ctx.term, ev)
        .await
        .unwrap();
    assert_eq!(fx.state(run).await, RunState::Failed);
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
}

fn window_closed() -> RexEvent {
    RexEvent::WindowClosed {
        session: Some("S-test".into()),
        window_id: "w1".into(),
    }
}

/// The event fails the run before the launch notices.
#[tokio::test]
async fn manager_message_survives_a_tab_that_goes_away_during_the_launch() {
    let exited = RexEvent::BlockClosed {
        session: Some("S-test".into()),
        block_id: "b1".into(),
    };
    for ev in [window_closed(), exited] {
        let fx = Fx::new().await;
        fs::write(fx.rex().join("oc.notready"), "").unwrap();
        let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
            .await
            .unwrap();
        ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
        let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
        drive_until(&mut start, || captures(&fx) > 0).await;
        tab_goes_away(&fx, &run, ev).await;
        start.await.unwrap();
        relaunch_after_failure(&fx).await;
    }
}

/// The session has the message already, so the relaunch that resumes it must not send it again.
#[tokio::test]
async fn manager_message_is_not_repeated_when_the_tab_goes_away_after_it_arrived() {
    let fx = Fx::new().await;
    // the label update sits between the stored message and `running`
    let hold = fx.rex().join("hold.session.set_window_label");
    fs::write(&hold, "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    let held = fx.rex().join("held.session.set_window_label");
    drive_until(&mut start, || held.exists()).await;
    assert_message_typed_once(&fx);
    tab_goes_away(&fx, &run, window_closed()).await;
    fs::remove_file(&hold).unwrap();
    start.await.unwrap();
    let session = opencode_fx::run_session(&fx, &run).await;

    ops::relaunch(&fx.ctx, &fx.r(), false, false, &SpawnOverrides::default())
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(opencode_fx::run_session(&fx, &run).await, session);
    let typed = fx.pastes();
    assert_eq!(typed.len(), 2, "{typed:?}");
    let all = typed.concat();
    assert_eq!(all.matches("use the old API").count(), 1, "{typed:?}");
}

/// Nobody waits for the launch any more, though opencode itself still runs.
#[tokio::test]
async fn launch_whose_run_failed_meanwhile_stops_waiting() {
    let fx = Fx::new().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    drive_until(&mut start, || captures(&fx) > 0).await;
    let (hub, notifier, term) = (&fx.ctx.hub, &*fx.ctx.notifier, &*fx.ctx.term);
    reconcile::on_event(hub, notifier, term, window_closed())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), start)
        .await
        .expect("the launch waits for a failed run")
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert_eq!(fx.sent(), "");
}

/// The event fails the run between the launch's look at the state and its own failure.
#[tokio::test]
async fn manager_message_survives_a_refused_failure_transition() {
    let fx = short_wait().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    fx.store.lose_next_failure_race();
    let e = spawn::start(&fx.ctx, run.id).await.unwrap_err();
    assert!(e.to_string().contains("Failed -> Failed"), "{e}");
    assert_eq!(fx.state(&run).await, RunState::Failed);
    relaunch_after_failure(&fx).await;
}

/// The run's lock keeps the second launch out until the first has put the message back.
#[tokio::test]
async fn relaunch_during_a_failing_launch_keeps_its_messages() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    drive_until(&mut start, || captures(&fx) > 0).await;
    tab_goes_away(&fx, &run, window_closed()).await;

    let (r, o) = (fx.r(), SpawnOverrides::default());
    let mut second = Box::pin(ops::relaunch(&fx.ctx, &r, false, false, &o));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut second).await;
    assert!(early.is_err(), "the second launch did not wait");
    assert_eq!(fx.windows(), 1, "two launches at once");
    let first = async {
        start.await.unwrap();
        fs::remove_file(&knob).unwrap();
    };
    let ((), second) = tokio::join!(first, second);
    second.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_message_typed_once(&fx);
    let now = fs::read_to_string(fx.run_dir().join("inbox.now.md")).unwrap();
    assert!(now.contains("use the old API"), "{now}");
}

#[tokio::test]
async fn opencode_that_exits_while_starting_fails_the_launch_at_once() {
    let fx = Fx::new().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    drive_until(&mut start, || captures(&fx) > 0).await;
    fs::remove_file(fx.rex().join("alive/b1")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), start)
        .await
        .expect("the launch waits for a dead process")
        .unwrap();
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(status.contains("opencode exited"), "{status}");
}

/// The composer looked right, but the session recorded something else.
#[tokio::test]
async fn session_stored_with_other_values_fails_the_launch() {
    let model =
        |id: &str, v: &str| format!(r#"{{"id":"{id}","providerID":"fake","variant":"{v}"}}"#);
    for (stored, want) in [
        (
            format!("build|{}", model("model-a", "high")),
            "persona `build`",
        ),
        (
            format!("coder|{}", model("model-b", "high")),
            "model `fake/model-b`",
        ),
        (format!("coder|{}", model("model-a", "low")), "effort `low`"),
        (
            r#"coder|{"id":"model-a","providerID":"fake"}"#.into(),
            "effort none",
        ),
    ] {
        let fx = Fx::new().await;
        fs::write(fx.rex().join("oc.stored"), &stored).unwrap();
        let status = failed_spawn(&fx, Some("high")).await;
        assert!(status.contains(want), "{stored}: {status}");
        assert!(status.contains("asked for"), "{status}");
        assert_eq!(fx.pastes().len(), 1);
        assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
    }
}

/// A resumed session already has rows: only a new message counts.
#[tokio::test]
async fn message_that_never_reaches_the_session_fails_the_launch() {
    let fx = short_wait().await;
    let run = fx.spawn(None).await;
    fs::write(fx.rex().join("oc.lost"), "").unwrap();
    let e = ops::relaunch(&fx.ctx, &fx.r(), true, false, &SpawnOverrides::default())
        .await
        .unwrap_err();
    assert!(e.to_string().contains("did not record"), "{e}");
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert_eq!(fx.pastes().len(), 2, "a message is never sent twice");
}

#[tokio::test]
async fn long_multi_line_first_message_is_sent_whole() {
    let fx = Fx::new().await;
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let notes: String = (0..400)
        .map(|i| format!("line {i}: \"quoted\" and a \\ and ünïcode\n"))
        .collect();
    fs::write(fx.run_dir().join("inbox.md"), &notes).unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    let pastes = fx.pastes();
    assert_eq!(pastes.len(), 1);
    assert!(pastes[0].ends_with(notes.trim_end()), "{}", pastes[0]);
    assert_eq!(enters(&fx), 1);
}

#[tokio::test]
async fn say_during_the_launch_never_overtakes_the_first_message() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    drive_until(&mut start, || captures(&fx) > 0).await;
    ops::say(&fx.ctx, &fx.r(), "use the helper").await.unwrap();
    // also when a status of the tab makes the worker look idle: then `say` waits for the launch
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    let r = fx.r();
    let mut say = Box::pin(ops::say(&fx.ctx, &r, "and the other one"));
    assert!(pending_after_grace(&mut say).await);
    assert_eq!(fx.sent(), "");
    fs::remove_file(&knob).unwrap();
    let (started, said) = tokio::join!(start, say);
    started.unwrap();
    said.unwrap();
    let pastes = fx.pastes();
    assert!(pastes[0].contains("Do the task in the brief"), "{pastes:?}");
    assert!(!pastes[0].contains("other one"), "{pastes:?}");
    // both messages are kept: typed after the first one, or waiting in the inbox
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap_or_default();
    let later = format!("{}{inbox}", pastes[1..].concat());
    assert!(
        later.contains("use the helper") && later.contains("and the other one"),
        "{later}"
    );
}

/// Runs opened before fleet recorded what a launch used: the session's own row decides.
#[tokio::test]
async fn relaunch_without_a_launch_record_compares_the_stored_session() {
    for (stored, model, new) in [
        // nothing changed: the conversation goes on
        (None, None, false),
        (None, Some("fake/model-b"), true),
        // the old launch silently ran as something else
        (Some("build"), None, true),
        // no row to compare with
        (Some(""), None, true),
    ] {
        let fx = Fx::new().await;
        let run = fx.spawn(None).await;
        let old = run.oc_session.clone().unwrap();
        fs::remove_file(fx.run_dir().join("oc_launch.json")).unwrap();
        let db = opencode_db::open(&opencode::driver::run_db(&fx.run_dir())).await;
        match stored {
            Some("") => opencode_db::exec(&db, "DELETE FROM session_v2").await,
            Some(a) => {
                opencode_db::exec(&db, &format!("UPDATE session_v2 SET agent = '{a}'")).await
            }
            None => {}
        }
        db.finish().await;
        let o = SpawnOverrides {
            model: model.map(str::to_owned),
            ..Default::default()
        };
        ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
            .await
            .unwrap();
        let now = opencode_fx::run_session(&fx, &run).await;
        assert_eq!(now != old, new, "{stored:?} {model:?}");
        assert_eq!(
            fx.pastes()[1].contains("new conversation"),
            new,
            "{stored:?} {model:?}"
        );
    }
}

/// opencode runs a persona it does not know as a plain agent of that name, so fleet refuses it.
#[tokio::test]
async fn persona_without_an_agent_file_fails_the_launch() {
    for (name, disable) in [("nosuch", false), ("coder", true)] {
        let fx = Fx::with("opencode-tui", |c| {
            c.persona.get_mut("coder").unwrap().opencode.disable = disable;
        })
        .await;
        let mut params = fx.params(None);
        params.persona = Some(name.into());
        let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
            .await
            .unwrap();
        spawn::start(&fx.ctx, run.id).await.unwrap();
        assert_eq!(fx.state(&run).await, RunState::Failed, "{name}");
        let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
        assert!(
            status.contains(&format!("persona `{name}` has no opencode agent file")),
            "{status}"
        );
        assert_eq!(fx.windows(), 0, "{name}: no tab may open");
    }
}

/// The agent file of the earlier launch is still in the run dir: the config decides.
#[tokio::test]
async fn relaunch_with_a_persona_disabled_or_removed_since_fails() {
    for remove in [false, true] {
        let mut fx = Fx::new().await;
        let run = fx.spawn(None).await;
        let mut cfg = fx.cfg.clone();
        if remove {
            cfg.persona.remove("coder");
        } else {
            cfg.persona.get_mut("coder").unwrap().opencode.disable = true;
        }
        fx.ctx.cfg_for = Arc::new(move |_| cfg.clone());
        let e = ops::relaunch(&fx.ctx, &fx.r(), true, false, &SpawnOverrides::default())
            .await
            .expect_err("the relaunch must fail");
        assert!(e.to_string().contains("persona `coder` has no"), "{e}");
        assert_eq!(fx.state(&run).await, RunState::Failed);
        assert_eq!(fx.windows(), 1, "no tab may open");
    }
}

/// A refused persona leaves the session alone: the relaunch without it goes on where it was.
#[tokio::test]
async fn relaunch_with_an_unknown_persona_keeps_the_session() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let old = run.oc_session.clone().unwrap();
    let o = SpawnOverrides {
        persona: Some("nosuch".into()),
        ..Default::default()
    };
    let _ = ops::relaunch(&fx.ctx, &fx.r(), true, false, &o).await;
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert_eq!(fx.pastes().len(), 1);
    let o = SpawnOverrides {
        persona: Some("coder".into()),
        ..Default::default()
    };
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
        .await
        .unwrap();
    assert_eq!(opencode_fx::run_session(&fx, &run).await, old);
    assert!(!fx.pastes()[1].contains("new conversation"));
}

/// The text of a launch whose session holds nothing yet.
fn assert_new_conversation(fx: &Fx, text: &str) {
    assert!(text.contains("new conversation"), "{text}");
    for f in ["brief.md", "report.md"] {
        let path = fx.run_dir().join(f).display().to_string();
        assert!(text.contains(&path), "{f}: {text}");
    }
}

/// The claude conversation is not in the opencode session, whoever switches the runtime.
#[tokio::test]
async fn switch_from_claude_says_the_conversation_is_new() {
    let fx = Fx::new().await;
    let mut params = fx.params(None);
    params.runtime = Some("claude".into());
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    if let Some(t) = spawn::start(&fx.ctx, run.id).await.unwrap() {
        t.await.unwrap();
    }
    let before = fx.pastes().len();
    let o = SpawnOverrides {
        runtime: Some("opencode".into()),
        ..Default::default()
    };
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    let pastes = fx.pastes();
    assert_eq!(pastes.len(), before + 1, "{pastes:?}");
    assert_new_conversation(&fx, &pastes[before]);

    // the session has content now
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &SpawnOverrides::default())
        .await
        .unwrap();
    assert!(!fx.pastes()[before + 1].contains("new conversation"));
}

/// A record that cannot be read must not count as "nothing changed".
#[tokio::test]
async fn relaunch_with_a_damaged_launch_record_never_ignores_an_override() {
    let not_utf8: &[u8] = &[0xff, 0xfe, 0x00, 0x80];
    let corrupt: &[u8] = b"{\"persona\":\"cod";
    for (bytes, model, new) in [
        // the session row still says that nothing changed
        (not_utf8, None, false),
        (not_utf8, Some("fake/model-b"), true),
        // text that is not what fleet wrote is not trusted
        (corrupt, None, true),
        (corrupt, Some("fake/model-b"), true),
    ] {
        let fx = Fx::new().await;
        let run = fx.spawn(None).await;
        let old = run.oc_session.clone().unwrap();
        let record = fx.run_dir().join("oc_launch.json");
        let good = fs::read(&record).unwrap();
        fs::write(&record, bytes).unwrap();
        let o = SpawnOverrides {
            model: model.map(str::to_owned),
            ..Default::default()
        };
        ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
            .await
            .unwrap();
        let case = format!("{bytes:?} {model:?}");
        let now = opencode_fx::run_session(&fx, &run).await;
        assert_eq!(now != old, new, "{case}");
        let text = fx.pastes().remove(1);
        if new {
            assert_new_conversation(&fx, &text);
        } else {
            assert!(!text.contains("new conversation"), "{case}: {text}");
        }
        // the launch wrote a good record again
        let written = fs::read(&record).unwrap();
        assert_eq!(written == good, model.is_none(), "{case}");
        serde_json::from_slice::<serde_json::Value>(&written).unwrap();
    }
}

/// The record of an earlier launch says nothing about the session a failed override started.
#[tokio::test]
async fn relaunch_after_a_failed_override_does_not_trust_the_older_record() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let knob = fx.rex().join("oc.stored");
    fs::write(&knob, "build|{\"id\":\"other\",\"providerID\":\"fake\"}").unwrap();
    let with = |model: &str| SpawnOverrides {
        model: Some(model.into()),
        ..Default::default()
    };
    let e = ops::relaunch(&fx.ctx, &fx.r(), true, false, &with("fake/model-b"))
        .await
        .expect_err("the override must fail");
    assert!(e.to_string().contains("opencode started with"), "{e}");
    let failed = opencode_fx::run_session(&fx, &run).await;

    fs::remove_file(&knob).unwrap();
    ops::relaunch(&fx.ctx, &fx.r(), false, false, &with("fake/model-a"))
        .await
        .unwrap();
    assert_ne!(opencode_fx::run_session(&fx, &run).await, failed);
    assert_new_conversation(&fx, &fx.pastes()[2]);
}

/// The override's session never got a message, so the next plain relaunch must introduce it.
#[tokio::test]
async fn plain_relaunch_after_an_override_whose_tab_failed_to_open() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let old = run.oc_session.clone().unwrap();
    let refused = fx.rex().join("window.refused");
    fs::write(&refused, "").unwrap();
    let o = SpawnOverrides {
        model: Some("fake/model-b".into()),
        ..Default::default()
    };
    let _ = ops::relaunch(&fx.ctx, &fx.r(), true, false, &o).await;
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert_eq!(fx.pastes().len(), 1, "nothing was sent");

    fs::remove_file(&refused).unwrap();
    ops::relaunch(&fx.ctx, &fx.r(), false, false, &SpawnOverrides::default())
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_ne!(opencode_fx::run_session(&fx, &run).await, old);
    let pastes = fx.pastes();
    assert_eq!(pastes.len(), 2, "{pastes:?}");
    assert_new_conversation(&fx, &pastes[1]);
    let win = fs::read_to_string(fx.rex().join("win.w2")).unwrap();
    assert!(win.contains("\"model\":\"fake/model-b\""), "{win}");
}

/// fleetd died between opening the tab and sending the first message: the worker sits at an
/// empty composer, so the run must not pass as running.
#[tokio::test]
async fn launch_cut_off_before_its_first_message_is_not_adopted() {
    let fx = Fx::new().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    {
        let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
        drive_until(&mut start, || captures(&fx) > 0).await;
    }
    // a Rex reconnect while the launch is under way leaves it alone, a restart does not
    let rep = fleet_orchestrator::reconcile::startup(
        &fx.ctx.hub,
        &*fx.ctx.notifier,
        &*fx.ctx.term,
        &*fx.clock,
    )
    .await
    .unwrap();
    assert!(rep.reattached.is_empty(), "{rep:?}");
    let r = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(r.state, RunState::Failed);
    // a relaunch replaces the idle tab
    fs::remove_file(fx.rex().join("oc.notready")).unwrap();
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &SpawnOverrides::default())
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    let typed = fx.pastes();
    assert_eq!(typed.len(), 1);
    assert!(typed[0].contains("use the old API"), "{typed:?}");
    assert!(!fx.rex().join("alive/b1").exists());
}

/// The same, when the queue finds the run instead of the startup reconcile.
#[tokio::test]
async fn queue_does_not_adopt_a_launch_without_its_first_message() {
    let fx = Fx::new().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    {
        let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
        drive_until(&mut start, || captures(&fx) > 0).await;
    }
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
    relaunch_after_failure(&fx).await;
}

/// Rex comes back while a launch waits for the composer: the launch goes on.
#[tokio::test]
async fn rex_reconnect_leaves_a_waiting_launch_alone() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &fx.params(None))
        .await
        .unwrap();
    let (hub, notifier) = (fx.ctx.hub.clone(), fx.ctx.notifier.clone());
    let (term, clock) = (fx.ctx.term.clone(), fx.clock.clone());
    let events =
        tokio::spawn(async move { reconcile::run_events(&hub, &*notifier, &*term, &*clock).await });
    let mut start = Box::pin(spawn::start(&fx.ctx, run.id));
    let pid = fx.rex().join("events.pid");
    drive_until(&mut start, || captures(&fx) > 0 && pid.exists()).await;
    let lists = || {
        let calls = fs::read_to_string(fx.rex().join("calls.log")).unwrap();
        calls.matches("session.list_blocks").count()
    };
    let before = lists();
    let id = fs::read_to_string(&pid).unwrap();
    std::process::Command::new("kill")
        .arg(id.trim())
        .status()
        .unwrap();
    drive_until(&mut start, || lists() > before).await;
    // the reconcile that listed the tabs gets time to finish
    let seen = captures(&fx);
    drive_until(&mut start, || captures(&fx) > seen + 10).await;
    assert_eq!(fx.state(&run).await, RunState::Spawning);
    fs::remove_file(&knob).unwrap();
    start.await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(fx.pastes().len(), 1);
    events.abort();
}

/// A resumed opencode session keeps its stored model and persona, so an override needs a new one.
#[tokio::test]
async fn relaunch_with_an_override_starts_a_new_session() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let mut session = run.oc_session.clone().unwrap();
    // each step: the override, the values the launch must then carry, a new session or not
    let steps = [
        (None, None, None, ("coder", "fake/model-a"), false),
        (
            Some("fake/model-b"),
            None,
            None,
            ("coder", "fake/model-b"),
            true,
        ),
        (None, Some("low"), None, ("coder", "fake/model-b#low"), true),
        (
            None,
            None,
            Some("reviewer"),
            ("reviewer", "fake/model-b#low"),
            true,
        ),
        (None, None, None, ("reviewer", "fake/model-b#low"), false),
    ];
    for (i, (model, effort, persona, want, new)) in steps.into_iter().enumerate() {
        let o = SpawnOverrides {
            model: model.map(str::to_owned),
            effort: effort.map(str::to_owned),
            persona: persona.map(str::to_owned),
            ..Default::default()
        };
        ops::relaunch(&fx.ctx, &fx.r(), true, false, &o)
            .await
            .unwrap();
        let r = fx.store.get_run(run.id).await.unwrap();
        let now = r.oc_session.clone().unwrap();
        assert_eq!(now != session, new, "step {i}: {session} -> {now}");

        let win = fs::read_to_string(fx.rex().join(format!("win.w{}", i + 2))).unwrap();
        let (env, rest) = split_window(&win);
        assert!(rest.ends_with(&format!("--session {now}")), "{rest}");
        assert!(!rest.contains("--prompt"), "{rest}");
        let first = fx.pastes().remove(i + 1);
        let content = env
            .iter()
            .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
            .map(|(_, v)| serde_json::from_str::<serde_json::Value>(v).unwrap())
            .unwrap();
        assert_eq!(content["default_agent"], want.0, "step {i}");
        assert_eq!(content["model"], want.1, "step {i}");
        assert!(first.contains("Continue ticket T-1"), "{first}");
        let brief = fx.run_dir().join("brief.md").display().to_string();
        let report = fx.run_dir().join("report.md").display().to_string();
        assert_eq!(
            first.contains("new conversation") && first.contains(&brief),
            new,
            "step {i}: {first}"
        );
        assert!(!new || first.contains(&report), "{first}");
        // the store records what the launch really used
        assert_eq!(r.persona.as_deref().unwrap_or("coder"), want.0);
        let effort = r.effort.as_deref().map(|e| format!("#{e}"));
        assert_eq!(
            format!(
                "{}{}",
                r.model.unwrap_or("fake/model-a".into()),
                effort.unwrap_or_default()
            ),
            want.1
        );
        session = now;
    }
}

#[tokio::test]
async fn interrupted_execution_gets_no_continue() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    let mut p = fx.idle(&run, &l.id);
    p.kind = Some("interrupted".into());
    opencode::driver::on_idle(&fx.ctx, &p).await;
    assert!(!fx.sent().contains("Continue ticket"), "{}", fx.sent());
    let l2 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l2.round, l.round, "an interrupt does not use a round");
}

/// True when `fut` is still pending after a grace period. The futures do real async work
/// (store, fake rex) before they reach the lock, so a single poll proves nothing; a slow machine
/// only makes this check weaker, never flaky.
async fn pending_after_grace<F: std::future::Future + Unpin>(fut: &mut F) -> bool {
    tokio::time::timeout(Duration::from_millis(400), fut)
        .await
        .is_err()
}

#[tokio::test]
async fn idle_waits_for_the_run_lock() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    let held = fx.ctx.run_locks.lock_for(run.id);
    let guard = held.lock().await;
    let p = fx.idle(&run, &l.id);
    let mut idle = Box::pin(opencode::driver::on_idle(&fx.ctx, &p));
    assert!(
        pending_after_grace(&mut idle).await,
        "on_idle ran while the run lock was held"
    );
    assert!(!fx.sent().contains("Continue ticket"));
    drop(guard);
    idle.await;
    assert!(fx.sent().contains("Continue ticket T-1"), "{}", fx.sent());
}

#[tokio::test]
async fn say_and_idle_are_serialized() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    let held = fx.ctx.run_locks.lock_for(run.id);
    let guard = held.lock().await;
    let p = fx.idle(&run, &l.id);
    let mut idle = Box::pin(opencode::driver::on_idle(&fx.ctx, &p));
    let say_run = fx.r();
    let mut say = Box::pin(ops::say(&fx.ctx, &say_run, "rebase now"));
    assert!(pending_after_grace(&mut idle).await);
    assert!(
        pending_after_grace(&mut say).await,
        "say pasted while the run lock was held"
    );
    assert_eq!(
        fx.pastes().len(),
        1,
        "only the first message: {}",
        fx.sent()
    );
    drop(guard);
    let (_, out) = tokio::join!(idle, say);
    out.unwrap();
    // each paste is followed by its own enter: the two never interleave
    let sent = fx.sent();
    assert!(
        sent.contains("rebase now") && sent.contains("Continue ticket T-1"),
        "{sent}"
    );
}

#[tokio::test]
async fn idle_after_terminal_status_types_nothing() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "review\nready\n").unwrap();
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert!(!fx.sent().contains("Continue ticket"), "{}", fx.sent());
}

async fn opencode_with_mail(state: RunState) -> (Fx, RunRow) {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    if state != RunState::Running {
        fx.store
            .transition(run.id, state, Cause::Worker, None)
            .await
            .unwrap();
    }
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    fs::write(fx.run_dir().join("inbox.md"), "kept words\n").unwrap();
    (fx, run)
}

/// Issue #147: a message kept while busy is delivered at idle also when that turn set review.
#[tokio::test]
async fn idle_in_review_delivers_the_kept_message() {
    for state in [RunState::Review, RunState::Blocked] {
        let (fx, run) = opencode_with_mail(state).await;
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        let sent = fx.sent();
        assert_eq!(sent.matches("kept words").count(), 1, "{state:?}: {sent}");
        let now = fx.store.get_run(run.id).await.unwrap();
        assert_eq!(now.state, RunState::Running, "{state:?}");
    }
}

/// Running is `on_idle`'s; an interrupted turn waits for the owner.
#[tokio::test]
async fn the_inbox_pass_leaves_running_and_interrupted_opencode_alone() {
    let (fx, _) = opencode_with_mail(RunState::Running).await;
    let before = fx.sent();
    fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
    assert_eq!(fx.sent(), before);

    let (fx, run) = opencode_with_mail(RunState::Blocked).await;
    fx.store
        .set_program_status(run.id, Some("idle"), Some("interrupted"), None)
        .await
        .unwrap();
    let before = fx.sent();
    fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
    assert_eq!(fx.sent(), before);
}

/// A turn that ended in an error is followed by no `idle`: the kept text must not wait for one.
#[tokio::test]
async fn an_errored_opencode_at_an_empty_composer_gets_its_mail() {
    for state in [RunState::Running, RunState::Blocked, RunState::Review] {
        let (fx, run) = opencode_with_mail(state).await;
        fx.store
            .set_program_status(run.id, Some("error"), None, None)
            .await
            .unwrap();
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        let sent = fx.sent();
        assert_eq!(sent.matches("kept words").count(), 1, "{state:?}: {sent}");
    }
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    fx.store
        .set_program_status(run.id, Some("error"), None, None)
        .await
        .unwrap();
    let out = ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(out.outcome, fleet_orchestrator::ops::SayOutcome::Typed);
    assert!(fx.sent().contains("use the old API"), "{}", fx.sent());
}

#[tokio::test]
async fn a_say_does_not_type_over_a_draft_of_an_errored_opencode() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    fx.store
        .set_program_status(run.id, Some("error"), None, None)
        .await
        .unwrap();
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let block = l.block_id.unwrap();
    fs::write(fx.rex().join(format!("cursor.{block}")), "2;9").unwrap();
    let out = ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(out.outcome, fleet_orchestrator::ops::SayOutcome::Inboxed);
    assert!(!fx.sent().contains("use the old API"), "{}", fx.sent());
}

#[tokio::test]
async fn an_opencode_draft_or_dialog_holds_the_mail() {
    // the cursor stands elsewhere for a draft, and a dialog hides it
    for cursor in ["2;9", "hidden 2;6"] {
        let (fx, run) = opencode_with_mail(RunState::Blocked).await;
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        let block = l.block_id.unwrap();
        fs::write(fx.rex().join(format!("cursor.{block}")), cursor).unwrap();
        let before = fx.sent();
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        assert!(
            !fx.sent()[before.len()..].contains("kept words"),
            "{cursor}"
        );
    }
}

#[tokio::test]
async fn an_opencode_still_working_in_review_or_blocked_keeps_its_mail() {
    for state in [RunState::Review, RunState::Blocked] {
        let (fx, run) = opencode_with_mail(state).await;
        fx.store
            .set_program_status(run.id, Some("working"), None, None)
            .await
            .unwrap();
        fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
        assert!(!fx.sent().contains("kept words"), "{state:?}");
    }
}

#[tokio::test]
async fn say_races_set_review_never_reverts() {
    // one fixture, one run per interleaving; 35 covers every pair of the two yield counts
    let fx = Arc::new(Fx::new().await);
    for i in 0..35 {
        let ticket = format!("T-{}", 100 + i);
        fs::write(
            fx.project.root.join(format!(".fleet/tickets/{ticket}.md")),
            format!("---\nid: {ticket}\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n"),
        )
        .unwrap();
        let mut params = fx.params(None);
        params.ticket = ticket.clone();
        let run = fleet_orchestrator::spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
            .await
            .unwrap();
        if let Some(t) = fleet_orchestrator::spawn::start(&fx.ctx, run.id)
            .await
            .unwrap()
        {
            t.await.unwrap();
        }
        let run_dir = std::path::PathBuf::from(&run.run_dir);
        let r = fleet_orchestrator::protocol::RunRef { ticket, ..fx.r() };
        fx.store
            .transition(run.id, RunState::Blocked, Cause::Worker, Some("q".into()))
            .await
            .unwrap();
        fx.store
            .set_program_status(run.id, Some("idle"), None, None)
            .await
            .unwrap();
        fs::write(run_dir.join("status"), "blocked\nq\n").unwrap();
        fs::write(
            run_dir.join("report.md"),
            "# Report\n\nChecked with `cargo test`.\n",
        )
        .unwrap();
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        let set = SpoolOp::Set(SetParams {
            run_dir: run.run_dir.clone(),
            launch_id: l.id.clone(),
            state: WorkerState::Review,
            note: Some("ready".into()),
            verdict: None,
            entry: Uuid::new_v4().to_string(),
        });
        let f1 = fx.clone();
        let say = tokio::spawn(async move {
            for _ in 0..(i % 5) {
                tokio::task::yield_now().await;
            }
            ops::say(&f1.ctx, &r, "use b").await.unwrap()
        });
        let f2 = fx.clone();
        let status = run_dir.join("status");
        let setter = tokio::spawn(async move {
            // the worker answers as soon as it sees the status word flip, like the real one
            for _ in 0..100_000 {
                if fs::read_to_string(&status).is_ok_and(|t| t.starts_with("working")) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            for _ in 0..(i % 7) {
                tokio::task::yield_now().await;
            }
            let gate: &dyn fleet_orchestrator::spool::ApplyGate = &f2.ctx;
            let res = fleet_orchestrator::spool::apply_op_gated(
                &*f2.store,
                &Uuid::new_v4().to_string(),
                set,
                None,
                None,
                Some(gate),
            )
            .await
            .unwrap();
            assert!(
                matches!(res, fleet_orchestrator::store::ApplyResult::Applied),
                "set review not applied: {res:?}"
            );
        });
        say.await.unwrap();
        setter.await.unwrap();
        assert_eq!(fx.state(&run).await, RunState::Review, "interleaving {i}");
    }
}

#[tokio::test]
async fn plugin_absent_falls_back_and_files_item() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let live = Liveness::with_ps_bin(host_fake("ps"));
    let locks = HashSet::new();
    let items = |fx: &Fx| {
        let s = fx.store.clone();
        let id = run.id;
        async move {
            s.list_review_items(ReviewFilter {
                run_id: Some(id),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|i| {
                i.title.contains("plugin sent no event") || i.note.contains("plugin sent no event")
            })
            .count()
        }
    };
    for _ in 0..5 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    assert_eq!(items(&fx).await, 0, "before plugin_wait");
    fx.clock.advance(Duration::from_secs(61));
    live.pass(&fx.ctx, &locks).await.unwrap();
    for _ in 0..3 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    assert_eq!(items(&fx).await, 1, "exactly one item");
    // the owner resolves it: later passes must not file it again
    let all = fx
        .store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            ..Default::default()
        })
        .await
        .unwrap();
    let item = all.iter().find(|i| i.reason == "opencode_plugin").unwrap();
    fx.store
        .update_review_item(
            item.id,
            fleet_orchestrator::store::ReviewUpdate {
                state: Some(fleet_orchestrator::store::ReviewState::Reviewed),
                note: None,
                review_note: None,
            },
        )
        .await
        .unwrap();
    for _ in 0..3 {
        fx.clock.advance(Duration::from_secs(5));
        live.pass(&fx.ctx, &locks).await.unwrap();
    }
    let pending = fx
        .store
        .list_review_items(ReviewFilter {
            run_id: Some(run.id),
            states: vec![fleet_orchestrator::store::ReviewState::Pending],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        pending.iter().all(|i| i.reason != "opencode_plugin"),
        "re-filed after resolve: {pending:?}"
    );
    let _ = fx.clock.now();
}

/// The fake Rex with `paste` made to fail on demand.
struct FailPaste {
    inner: Arc<dyn Terminal>,
    fail: Arc<AtomicBool>,
    /// A file that gets a note appended while the paste is in flight.
    append: Option<std::path::PathBuf>,
    /// Panic instead of failing.
    panic: bool,
    /// Panic on the next close of a window while set; a paste sets it.
    panic_close: Option<AtomicBool>,
    /// Panic on the next look at a tab's process.
    panic_process: AtomicBool,
    /// Holds one call until the test lets it go.
    gate: Option<Arc<Gate>>,
}

/// A stop in the call named `at`: it tells `reached` and waits for `go`.
struct Gate {
    at: &'static str,
    reached: tokio::sync::Notify,
    go: tokio::sync::Notify,
}

impl Gate {
    fn at(at: &'static str) -> Arc<Gate> {
        Arc::new(Gate {
            at,
            reached: Default::default(),
            go: Default::default(),
        })
    }

    async fn reached(&self) {
        tokio::time::timeout(support::WAIT, self.reached.notified())
            .await
            .expect("the call was never made");
    }
}

impl FailPaste {
    fn new(inner: Arc<dyn Terminal>) -> FailPaste {
        FailPaste {
            inner,
            fail: Arc::new(AtomicBool::new(false)),
            append: None,
            panic: false,
            panic_close: None,
            panic_process: AtomicBool::new(false),
            gate: None,
        }
    }

    async fn pass_gate(&self, at: &str) {
        if let Some(g) = self.gate.as_ref().filter(|g| g.at == at) {
            g.reached.notify_one();
            g.go.notified().await;
        }
    }
}

#[async_trait]
impl Terminal for FailPaste {
    async fn sessions(&self) -> RexResult<Vec<SessionInfo>> {
        self.inner.sessions().await
    }
    async fn whoami(&self) -> RexResult<String> {
        self.inner.whoami().await
    }
    async fn open_window(&self, w: OpenWindow) -> RexResult<WindowRef> {
        self.pass_gate("open").await;
        self.inner.open_window(w).await
    }
    async fn set_label(&self, s: &str, w: &str, l: &str) -> RexResult<()> {
        self.inner.set_label(s, w, l).await
    }
    async fn close_window(&self, s: &str, w: &str) -> RexResult<()> {
        let armed = self.panic_close.as_ref();
        assert!(
            !armed.is_some_and(|p| p.swap(false, Ordering::SeqCst)),
            "injected panic"
        );
        self.inner.close_window(s, w).await
    }
    async fn focus(&self, s: &str, w: &str) -> RexResult<()> {
        self.inner.focus(s, w).await
    }
    async fn list_blocks(&self, s: Option<&str>) -> RexResult<Vec<BlockInfo>> {
        self.inner.list_blocks(s).await
    }
    async fn process(&self, s: &str, b: &str) -> RexResult<ProcState> {
        assert!(
            !self.panic_process.swap(false, Ordering::SeqCst),
            "injected panic"
        );
        self.pass_gate("process").await;
        self.inner.process(s, b).await
    }
    async fn resume_records(&self, s: &str, b: &str) -> RexResult<Vec<ResumeRecord>> {
        self.inner.resume_records(s, b).await
    }
    async fn program_status(&self, s: &str, b: &str) -> RexResult<Vec<ProgramStatus>> {
        self.inner.program_status(s, b).await
    }
    async fn capture(&self, s: &str, b: &str, n: u32) -> RexResult<String> {
        self.inner.capture(s, b, n).await
    }
    async fn cursor(&self, s: &str, b: &str) -> RexResult<Option<(usize, usize)>> {
        self.inner.cursor(s, b).await
    }
    async fn paste(&self, s: &str, b: &str, t: &str) -> RexResult<()> {
        self.pass_gate("paste").await;
        assert!(!self.panic, "injected panic");
        if let Some(p) = &self.panic_close {
            p.store(true, Ordering::SeqCst);
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(RexError::Call {
                method: "block.paste".into(),
                msg: "injected".into(),
            });
        }
        if let Some(f) = &self.append {
            use std::io::Write;
            let mut h = fs::OpenOptions::new().append(true).open(f).unwrap();
            h.write_all(b"late note\n").unwrap();
        }
        self.inner.paste(s, b, t).await
    }
    async fn key(&self, s: &str, b: &str, k: &str) -> RexResult<()> {
        self.inner.key(s, b, k).await
    }
    async fn events(&self) -> RexResult<tokio::sync::mpsc::Receiver<RexEvent>> {
        self.inner.events().await
    }
}

#[tokio::test]
async fn failed_paste_keeps_inbox_and_round_then_retries() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let dir = fx.run_dir();
    fs::write(dir.join("status"), "working\n").unwrap();
    fs::write(dir.join("inbox.md"), "rebase on main\n").unwrap();
    let fail = Arc::new(AtomicBool::new(true));
    fx.ctx.term = Arc::new(FailPaste {
        fail: fail.clone(),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert_eq!(
        fs::read_to_string(dir.join("inbox.md")).unwrap(),
        "rebase on main\n"
    );
    assert!(!dir.join("inbox.delivered.md").exists());
    let l1 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l1.round, l.round, "a failed paste spends no round");
    fail.store(false, Ordering::SeqCst);
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert!(fx.sent().contains("rebase on main"), "{}", fx.sent());
    assert_eq!(fs::read_to_string(dir.join("inbox.md")).unwrap(), "");
    assert_eq!(
        fs::read_to_string(dir.join("inbox.delivered.md")).unwrap(),
        "rebase on main\n"
    );
    let l2 = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l2.round, l.round + 1);
}

#[tokio::test]
async fn note_appended_during_paste_survives_for_next_idle() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let dir = fx.run_dir();
    fs::write(dir.join("status"), "working\n").unwrap();
    fs::write(dir.join("inbox.md"), "first note\n").unwrap();
    fx.ctx.term = Arc::new(FailPaste {
        fail: Arc::new(AtomicBool::new(false)),
        append: Some(dir.join("inbox.md")),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert_eq!(
        fs::read_to_string(dir.join("inbox.md")).unwrap(),
        "late note\n"
    );
    assert_eq!(
        fs::read_to_string(dir.join("inbox.delivered.md")).unwrap(),
        "first note\n"
    );
}

#[tokio::test]
async fn persona_rendered_into_run_config() {
    let fx = Fx::new().await;
    fx.spawn(Some(1)).await;
    let text = fs::read_to_string(fx.run_dir().join("config/opencode/agent/coder.md")).unwrap();
    assert!(text.contains("mode: primary"), "{text}");
    assert_eq!(fleet_orchestrator::persona::hash_ok(&text), Some(true));
}

async fn auth_fx() -> Fx {
    Fx::with("opencode", |cfg| {
        cfg.accounts.insert(
            "oc".into(),
            fleet_orchestrator::config::AccountCfg {
                runtime: "opencode".into(),
                integration: Some("anthropic".into()),
                credential: Some("work".into()),
                ..Default::default()
            },
        );
    })
    .await
}

#[tokio::test]
async fn auth_switch_runs_in_isolated_env() {
    let fx = auth_fx().await;
    let run = fx.spawn(None).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    // the fake logs two dirs above XDG_DATA_HOME (`<run_dir>/data`)
    let ticket_dir = fx.run_dir().parent().unwrap().to_path_buf();
    let log = fs::read_to_string(ticket_dir.join("host.log")).unwrap();
    assert!(
        log.contains("opencode auth switch --standalone anthropic work "),
        "{log}"
    );
    let data = format!("XDG_DATA_HOME={}", fx.run_dir().join("data").display());
    assert!(log.contains(&data), "{log}");
    let env = fs::read_to_string(ticket_dir.join("auth-env.log")).unwrap();
    for line in env.lines().filter(|l| l.starts_with("HOME=")) {
        assert!(line.contains(&*fx.dir.path().to_string_lossy()), "{line}");
    }
}

/// Each launch of a pinned account takes the owner's current logins, then switches.
#[tokio::test]
async fn relaunch_refreshes_the_logins_before_the_switch() {
    let fx = auth_fx().await;
    let home = fx.dir.path().join("ochome");
    fs::create_dir_all(&home).unwrap();
    let owner = opencode_db::create(&home.join("opencode.db")).await;
    let row = "'anthropic', 'work', 'fake-old', NULL, NULL, 1, 1, 1)";
    let sql = format!("INSERT INTO credential VALUES ('c-old', {row}");
    opencode_db::exec(&owner, &sql).await;
    owner.finish().await;
    fx.spawn(None).await;

    // the owner signs in again
    let owner = opencode_db::open(&home.join("opencode.db")).await;
    let sql = "UPDATE credential SET id = 'c-new', value = 'fake-new', time_updated = 2";
    opencode_db::exec(&owner, sql).await;
    owner.finish().await;
    ops::relaunch(&fx.ctx, &fx.r(), true, false, &SpawnOverrides::default())
        .await
        .unwrap();

    let ticket_dir = fx.run_dir().parent().unwrap().to_path_buf();
    let found = opencode_db::open(&ticket_dir.join("at-switch/opencode.db")).await;
    let mut rows = found
        .c
        .query("SELECT id || '=' || value FROM credential", ())
        .await
        .unwrap();
    let mut got = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        got.push(r.get_value(0).unwrap());
    }
    assert_eq!(got, [turso::Value::Text("c-new=fake-new".into())]);
}

#[tokio::test]
async fn auth_switch_failure_fails_launch() {
    let fx = auth_fx().await;
    let params = fx.params(None);
    let run = fleet_orchestrator::spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    // the cleared env has no room for FAKE_OC_AUTH_EXIT: the fake also reads it from a file
    fs::write(fx.run_dir().join("fake-auth-exit"), "3").unwrap();
    fleet_orchestrator::spawn::start(&fx.ctx, run.id)
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Failed);
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(
        status.contains("opencode auth switch anthropic work failed: fake auth switch failed"),
        "{status}"
    );
    assert_eq!(fx.windows(), 0);
}

struct Roomy;

/// A pinned account whose switch is given `timeout`, and two tries in all.
async fn slow_switch_fx(timeout: Duration) -> Fx {
    login_fx(timeout, 2).await
}

async fn login_fx(timeout: Duration, tries: u32) -> Fx {
    Fx::with("opencode", move |cfg| {
        cfg.opencode.seed_timeout = timeout;
        cfg.liveness.relaunch_max = tries;
        cfg.accounts.insert(
            "oc".into(),
            fleet_orchestrator::config::AccountCfg {
                runtime: "opencode".into(),
                integration: Some("anthropic".into()),
                credential: Some("work".into()),
                ..Default::default()
            },
        );
    })
    .await
}

#[tokio::test]
async fn auth_switch_timeout_requeues_and_the_next_try_starts() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let params = fx.params(None);
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    let hang = fx.run_dir().join("fake-auth-hang");
    fs::write(&hang, "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();

    let row = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Queued);
    let why = row.waiting_reason.unwrap_or_default();
    assert!(why.contains("timed out"), "{why}");
    assert_eq!(fx.windows(), 0);
    // not due yet
    let recent = RecentSpawns::default();
    assert!(queue_pass(&fx, &recent).await.is_empty());
    assert_eq!(fx.state(&run).await, RunState::Queued);

    fs::remove_file(&hang).unwrap();
    fx.clock.advance(Duration::from_secs(61));
    queue_pass(&fx, &recent).await;
    // the pass returns once the tab is open: the first message is still on its way
    for _ in 0..500 {
        if fx.state(&run).await == RunState::Running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fx.state(&run).await, RunState::Running);
}

#[tokio::test]
async fn auth_switch_timeouts_fail_the_run_after_the_last_try() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let params = fx.params(None);
    let run = spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap();
    fs::write(fx.run_dir().join("fake-auth-hang"), "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Queued);

    fx.clock.advance(Duration::from_secs(61));
    queue_pass(&fx, &RecentSpawns::default()).await;
    assert_eq!(fx.state(&run).await, RunState::Failed);
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(
        status.contains("timed out") && status.contains("2 tries"),
        "{status}"
    );
    assert_eq!(fx.windows(), 0);
}

/// The daemon's own relaunch retries with the same backoff, and as often.
#[tokio::test]
async fn auth_switch_timeouts_end_the_daemons_relaunch_retries() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let run = fx.spawn(None).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    fs::write(fx.run_dir().join("fake-auth-hang"), "").unwrap();
    let (r, o) = (fx.r(), SpawnOverrides::default());
    // the tab is gone: nothing is left of the worker
    fs::remove_file(fx.rex().join("blocks.json")).ok();
    ops::relaunch_or_fail(&fx.ctx, &r, &o).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert!(ops::relaunch_or_fail(&fx.ctx, &r, &o).await.is_err());
    assert_eq!(fx.state(&run).await, RunState::Failed);
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(status.contains("timed out"), "{status}");
}

#[tokio::test]
async fn earlier_failures_of_another_kind_do_not_count_as_login_timeouts() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let run = fx.spawn(None).await;
    let key = ops::relaunch_retry_key(run.id);
    fx.store.meta_set(&key, "2:0").await.unwrap();
    fs::write(fx.run_dir().join("fake-auth-hang"), "").unwrap();
    fs::remove_file(fx.rex().join("blocks.json")).ok();
    ops::relaunch_or_fail(&fx.ctx, &fx.r(), &SpawnOverrides::default())
        .await
        .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
}

#[tokio::test]
async fn login_timeout_requeues_are_not_dead_worker_relaunches() {
    let fx = login_fx(Duration::from_secs(2), 5).await;
    let run = queue_run(&fx, "T-1", "opencode").await;
    let hang = Path::new(&run.run_dir).join("fake-auth-hang");
    fs::write(&hang, "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fs::remove_file(&hang).unwrap();
    fx.clock.advance(Duration::from_secs(61));
    queue_pass(&fx, &RecentSpawns::default()).await;
    settled(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    let launches = fx.store.list_launches(run.id).await.unwrap();
    assert_eq!(launches.len(), 2);
    let counted = fx
        .store
        .count_scheduler_relaunches(run.id, 0)
        .await
        .unwrap();
    assert_eq!(counted, 0);

    tab_dies(&fx, &run).await;
    fx.store
        .transition(run.id, RunState::Failed, Cause::Daemon, Some("died".into()))
        .await
        .unwrap();
    fx.store
        .set_fail_kind(run.id, Some("process_exited"))
        .await
        .unwrap();
    liveness_pass(&fx).await;
    queue_pass(&fx, &RecentSpawns::default()).await;
    settled(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    let counted = fx
        .store
        .count_scheduler_relaunches(run.id, 0)
        .await
        .unwrap();
    assert_eq!(counted, 1, "the dead-worker relaunch is counted");
}

#[tokio::test]
async fn a_forced_launch_does_not_keep_its_force_after_a_login_timeout() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let run = queue_run(&fx, "T-1", "opencode").await;
    let hang = Path::new(&run.run_dir).join("fake-auth-hang");
    fs::write(&hang, "").unwrap();
    ops::force_start(&fx.ctx, run.id).await.unwrap();
    for _ in 0..500 {
        let row = fx.store.get_run(run.id).await.unwrap();
        if row.waiting_reason.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let row = fx.store.get_run(run.id).await.unwrap();
    assert_eq!(row.state, RunState::Queued);
    let why = row.waiting_reason.unwrap_or_default();
    assert!(why.contains("force not kept"), "{why}");
    fs::remove_file(&hang).unwrap();
    fx.clock.advance(Duration::from_secs(61));
    // no slot at all: the retry is a normal queued run
    let mut machine = fx.cfg.capacity.clone();
    machine.hard_max = 0;
    machine.light_max = 0;
    pass_on(&fx, machine, &RecentSpawns::default()).await;
    settled(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Queued);
}

/// Every slot taken: the relaunch stays queued.
struct NoSlot;

#[async_trait]
impl SlotGate for NoSlot {
    async fn claim(&self, _: i64) -> fleet_orchestrator::Result<bool> {
        Ok(false)
    }
}

#[tokio::test]
async fn a_plain_relaunch_of_a_run_in_login_backoff_starts_it_now() {
    let fx = slow_switch_fx(Duration::from_secs(2)).await;
    let run = queue_run(&fx, "T-1", "opencode").await;
    let hang = Path::new(&run.run_dir).join("fake-auth-hang");
    fs::write(&hang, "").unwrap();
    spawn::start(&fx.ctx, run.id).await.unwrap();
    fs::remove_file(&hang).unwrap();
    let (r, o) = (fx.r(), SpawnOverrides::default());
    ops::relaunch_gated(&fx.ctx, &r, false, false, &o, false, None, Some(&NoSlot))
        .await
        .unwrap();
    // no time passed: only the backoff would hold it
    queue_pass(&fx, &RecentSpawns::default()).await;
    settled(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
}

/// Wait for a launch a queue pass left in its task.
async fn settled(fx: &Fx, run: &RunRow) {
    for _ in 0..500 {
        if fx.state(run).await != RunState::Spawning {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn at_most_two_launches_switch_their_login_at_once() {
    let fx = slow_switch_fx(Duration::from_secs(30)).await;
    let mut runs = Vec::new();
    for id in ["T-1", "T-2", "T-3"] {
        let run = queue_run(&fx, id, "opencode").await;
        fs::write(Path::new(&run.run_dir).join("fake-auth-slow"), "").unwrap();
        runs.push(run);
    }
    let (a, b, c) = tokio::join!(
        spawn::start(&fx.ctx, runs[0].id),
        spawn::start(&fx.ctx, runs[1].id),
        spawn::start(&fx.ctx, runs[2].id),
    );
    a.unwrap();
    b.unwrap();
    c.unwrap();
    let log = fx
        .run_dir()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("switching.log");
    let seen: Vec<u32> = fs::read_to_string(log)
        .unwrap()
        .lines()
        .map(|l| l.trim().parse().unwrap())
        .collect();
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(seen.iter().all(|n| *n <= 2), "{seen:?}");
}

impl Sampler for Roomy {
    fn sample(&self, _: &Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(SystemSample {
            free_gb: 100.0,
            ncpu: 8,
            disk_free_gb: 100.0,
            pressure: Pressure::Normal,
            thermal: Thermal::Nominal,
            ..Default::default()
        })
    }
}

/// One queue pass on a machine with two slots; returns the runs it started.
async fn queue_pass(fx: &Fx, recent: &RecentSpawns) -> Vec<i64> {
    let mut machine = fx.cfg.capacity.clone();
    machine.hard_max = 2;
    pass_on(fx, machine, recent).await
}

async fn pass_on(fx: &Fx, machine: CapacityCfg, recent: &RecentSpawns) -> Vec<i64> {
    let cfg = fx.cfg.clone();
    let report = pass_with(
        &*fx.store,
        &Roomy,
        &move |_| cfg.clone(),
        &*fx.clock,
        &fx.ctx,
        &machine,
        recent,
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert!(report.failed.is_empty(), "{:?}", report.failed);
    report.started
}

/// A queued run of ticket `id`.
async fn queue_run(fx: &Fx, id: &str, runtime: &str) -> RunRow {
    fs::write(
        fx.project.root.join(format!(".fleet/tickets/{id}.md")),
        format!("---\nid: {id}\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n"),
    )
    .unwrap();
    let mut params = fx.params(None);
    params.ticket = id.into();
    params.runtime = Some(runtime.into());
    spawn::prepare_run(&fx.ctx, &fx.project, &fx.cfg, &params)
        .await
        .unwrap()
}

/// Poll until `run` is in `want`.
async fn reaches(fx: &Fx, run: &RunRow, want: RunState) {
    for _ in 0..support::polls(10) {
        if fx.state(run).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("still {:?}, not {want:?}", fx.state(run).await);
}

/// The wait for the composer is not part of the queue pass: the runs behind an opencode that is
/// never ready start, and the waiting launch keeps its slot.
#[tokio::test]
async fn never_ready_opencode_does_not_hold_the_queue() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let stuck = queue_run(&fx, "T-1", "opencode").await;
    let next = queue_run(&fx, "T-2", "claude").await;
    let over = queue_run(&fx, "T-3", "claude").await;

    let recent = RecentSpawns::default();
    assert_eq!(queue_pass(&fx, &recent).await, [stuck.id, next.id]);
    assert_eq!(
        (fx.state(&stuck).await, fx.state(&next).await),
        (RunState::Spawning, RunState::Running),
        "the pass waited for the opencode launch to end"
    );

    assert!(queue_pass(&fx, &recent).await.is_empty());
    assert_eq!(fx.state(&over).await, RunState::Queued);
    assert_eq!(fx.windows(), 2, "the waiting launch lost its slot");

    fs::remove_file(&knob).unwrap();
    reaches(&fx, &stuck, RunState::Running).await;
    assert_eq!(fx.pastes().len(), 1, "{:?}", fx.pastes());
}

/// A launch that fails after the pass went on is recorded like any other failed launch.
#[tokio::test]
async fn failure_after_the_queue_pass_keeps_the_reason_and_the_messages() {
    let fx = short_wait().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    let run = queue_run(&fx, "T-1", "opencode").await;
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(queue_pass(&fx, &RecentSpawns::default()).await, [run.id]);
    reaches(&fx, &run, RunState::Failed).await;
    // the lock is free once the tab is closed and the messages are back
    drop(fx.ctx.run_locks.lock_for(run.id).lock_owned().await);
    let status = fs::read_to_string(fx.run_dir().join("status")).unwrap();
    assert!(status.contains("was not ready"), "{status}");
    assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
    let events = fake_store::events(&fx.store).await;
    let told = events.iter().filter(|e| e.kind == "NEEDS_OWNER").count();
    assert_eq!(told, 1, "{events:?}");
    relaunch_after_failure(&fx).await;
}

/// Close and stop take no lock: they end a launch the pass left behind.
#[tokio::test]
async fn close_or_stop_during_a_detached_launch_ends_it() {
    for stop in [false, true] {
        let fx = Fx::new().await;
        fs::write(fx.rex().join("oc.notready"), "").unwrap();
        let run = queue_run(&fx, "T-1", "opencode").await;
        assert_eq!(queue_pass(&fx, &RecentSpawns::default()).await, [run.id]);
        assert_eq!(fx.state(&run).await, RunState::Spawning);

        let t0 = std::time::Instant::now();
        if stop {
            ops::stop(&fx.ctx, &fx.r()).await.unwrap();
        } else {
            ops::close(&fx.ctx, &fx.r(), Verdict::Abandoned, None)
                .await
                .unwrap();
        }
        let lock = fx.ctx.run_locks.lock_for(run.id);
        tokio::time::timeout(support::WAIT, lock.lock_owned())
            .await
            .expect("the launch still holds the run's lock");
        // the launch gives up by itself after 45 s, which must not pass for the close
        let took = t0.elapsed();
        assert!(took < support::WAIT / 2, "stop: {stop}: {took:?}");
        assert_eq!(fx.state(&run).await, RunState::Closed, "stop: {stop}");
        assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
        assert_eq!(fx.sent().matches("enter").count(), 0, "stop: {stop}");
        let events = fake_store::events(&fx.store).await;
        assert!(
            events.iter().all(|e| e.kind != "NEEDS_OWNER"),
            "stop: {stop}: {events:?}"
        );
    }
}

#[tokio::test]
async fn relaunch_during_a_detached_launch_waits() {
    let fx = Fx::new().await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let run = queue_run(&fx, "T-1", "opencode").await;
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(queue_pass(&fx, &RecentSpawns::default()).await, [run.id]);
    assert_eq!(fx.state(&run).await, RunState::Spawning);
    tab_goes_away(&fx, &run, window_closed()).await;

    let (r, o) = (fx.r(), SpawnOverrides::default());
    let mut second = Box::pin(ops::relaunch(&fx.ctx, &r, false, false, &o));
    // the first launch may end and let the second in, but never beside it
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(fx.windows(), 1);
    fs::remove_file(&knob).unwrap();
    (&mut second).await.unwrap();
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(fx.windows(), 2);
    assert_message_typed_once(&fx);
}

/// A panic after the pass went on is a failed launch, not a run left `spawning`.
#[tokio::test]
async fn panic_in_a_detached_launch_fails_the_run() {
    let mut fx = Fx::new().await;
    fx.ctx.term = Arc::new(FailPaste {
        fail: Arc::new(AtomicBool::new(false)),
        panic: true,
        ..FailPaste::new(fx.ctx.term.clone())
    });
    let run = queue_run(&fx, "T-1", "opencode").await;
    ops::say(&fx.ctx, &fx.r(), "use the old API").await.unwrap();
    assert_eq!(queue_pass(&fx, &RecentSpawns::default()).await, [run.id]);
    reaches(&fx, &run, RunState::Failed).await;
    drop(fx.ctx.run_locks.lock_for(run.id).lock_owned().await);
    assert!(!fx.rex().join("alive/b1").exists(), "the tab stays open");
    let inbox = fs::read_to_string(fx.run_dir().join("inbox.md")).unwrap();
    assert!(inbox.contains("use the old API"), "{inbox}");
}

#[tokio::test]
async fn no_launch_starts_once_shutdown_began() {
    let fx = Fx::new().await;
    let run = queue_run(&fx, "T-1", "claude").await;
    fx.ctx.run_locks.stop_launches();
    assert!(queue_pass(&fx, &RecentSpawns::default()).await.is_empty());
    assert_eq!(fx.state(&run).await, RunState::Queued);
    assert_eq!(fx.windows(), 0);
}

/// A daemon whose opencode launch waits for its first message until the returned file is
/// removed. `grace` shortens the shutdown budget: `shared,launches` in milliseconds.
async fn daemon_with_a_launch_waiting(
    env: &TestEnv,
    grace: Option<&str>,
) -> (support::Fleetd, std::path::PathBuf) {
    let t = env.temp.path().to_path_buf();
    let rex = t.join("rexdir");
    for d in [&rex, &t.join("home"), &t.join("bash"), &t.join("config")] {
        fs::create_dir_all(d).unwrap();
    }
    // linked, not copied: the fixture's stable path is vetted once
    std::os::unix::fs::symlink(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"),
        t.join("rex"),
    )
    .unwrap();
    fs::write(
        t.join("config/config.toml"),
        "[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 1\nlight_min_free_gb = 0.1\n[timers]\ntick = \"100ms\"\nidle_every = \"1h\"\n[opencode]\ndefault_model = \"fake/model-a\"\n",
    )
    .unwrap();
    let kit = env.paths().with_oc_kit("");
    let seed = opencode::seed_db_path(&kit);
    fs::create_dir_all(seed.parent().unwrap()).unwrap();
    let db = opencode_db::create(&seed).await;
    opencode_db::exec(
        &db,
        "INSERT INTO account VALUES ('a1','me@example.test','https://x.test','tok','ref',1,1,1)",
    )
    .await;
    db.finish().await;
    let repo = t.join("side");
    fs::create_dir_all(repo.join(".fleet/tickets")).unwrap();
    fs::write(
        repo.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "-A"],
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "init",
        ],
    ] {
        let st = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .env("HOME", t.join("home"))
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    }

    let extra = [
        ("PATH", "/usr/bin:/bin".to_owned()),
        ("FAKE_REX_DIR", rex.display().to_string()),
        ("FLEET_OSASCRIPT", "/usr/bin/true".to_owned()),
        (
            "FLEET_OPENCODE_BIN",
            host_fake("opencode-tui").display().to_string(),
        ),
    ];
    let mut cmd = env.fleetd_command();
    cmd.envs(extra.iter().map(|(k, v)| (k, v)));
    if let Some(grace) = grace {
        cmd.env("FLEET_TEST_SHUTDOWN_GRACE_MS", grace);
    }
    let daemon = support::start_daemon(cmd, env.socket_path(), support::WAIT);
    let cli = |args: &[&str]| {
        let mut c = env.fleet(args);
        c.current_dir(&repo);
        for (k, v) in &extra {
            c.env(k, v);
        }
        c.assert().success();
    };
    let knob = rex.join("oc.notready");
    fs::write(&knob, "").unwrap();
    cli(&["adopt"]);
    cli(&["spawn", "T-1", "--runtime", "opencode"]);
    let calls = || fs::read_to_string(rex.join("calls.log")).unwrap_or_default();
    for n in 0.. {
        if calls().contains("capture ") {
            break;
        }
        assert!(
            n < support::polls(20),
            "the launch never waited: {}",
            calls()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    (daemon, knob)
}

/// SIGTERM the daemon, make opencode ready `after` if given, and read how the run ended.
async fn stopped(
    env: &TestEnv,
    mut daemon: support::Fleetd,
    ready: Option<(std::path::PathBuf, Duration)>,
) -> (RunState, i64) {
    let ready = std::thread::spawn(move || {
        if let Some((knob, after)) = ready {
            std::thread::sleep(after);
            fs::remove_file(knob).unwrap();
        }
    });
    daemon.stop();
    ready.join().unwrap();

    let db = env.temp.path().join("state/fleet.db");
    let store = fleet_orchestrator::store::turso::TursoStore::open_read_only(&db)
        .await
        .unwrap();
    let run = store.list_runs(Default::default()).await.unwrap().remove(0);
    let launch = store.latest_launch(run.id).await.unwrap().unwrap();
    (run.state, launch.round.into())
}

/// A daemon whose shutdown begins between the queue's claim and the launch.
struct StopsAtStart<'a>(&'a spawn::SpawnCtx);

#[async_trait]
impl fleet_orchestrator::queue::Spawner for StopsAtStart<'_> {
    async fn start(&self, run: i64) -> fleet_orchestrator::Result<()> {
        self.0.run_locks.stop_launches();
        fleet_orchestrator::queue::Spawner::start(self.0, run).await
    }

    fn stopping(&self) -> bool {
        fleet_orchestrator::queue::Spawner::stopping(self.0)
    }
}

#[tokio::test]
async fn a_run_queued_again_by_shutdown_is_not_reported_started() {
    let fx = Fx::new().await;
    let run = queue_run(&fx, "T-1", "claude").await;
    let cfg = fx.cfg.clone();
    let report = pass_with(
        &*fx.store,
        &Roomy,
        &move |_| cfg.clone(),
        &*fx.clock,
        &StopsAtStart(&fx.ctx),
        &fx.cfg.capacity,
        &RecentSpawns::default(),
        &NoHosts,
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(fx.state(&run).await, RunState::Queued);
    assert!(report.started.is_empty() && report.failed.is_empty());
    let kinds: Vec<_> = report.decisions.iter().map(|d| d.kind.as_str()).collect();
    assert!(!kinds.contains(&"STARTED"), "{kinds:?}");
}

/// The daemon waits for a launch it left behind before it exits.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_waits_for_a_detached_launch() {
    let env = TestEnv::new();
    let (daemon, knob) = daemon_with_a_launch_waiting(&env, None).await;
    let ready = Some((knob, Duration::from_millis(500)));
    assert_eq!(stopped(&env, daemon, ready).await, (RunState::Running, 1));
}

/// The launches have a grace of their own: what the passes use up is not taken from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_ready_after_the_shared_deadline_still_runs() {
    let env = TestEnv::new();
    let (daemon, knob) = daemon_with_a_launch_waiting(&env, Some("100,8000")).await;
    let ready = Some((knob, Duration::from_millis(600)));
    assert_eq!(stopped(&env, daemon, ready).await, (RunState::Running, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_leaves_a_launch_that_never_gets_ready() {
    let env = TestEnv::new();
    let (daemon, _knob) = daemon_with_a_launch_waiting(&env, Some("200,300")).await;
    let began = std::time::Instant::now();
    let (state, _) = stopped(&env, daemon, None).await;
    let took = began.elapsed();
    assert!(took < Duration::from_secs(4), "shutdown took {took:?}");
    assert_eq!(state, RunState::Spawning);
}

/// A tick already past its own look at shutdown starts nothing either.
#[tokio::test]
async fn a_liveness_retry_overtaken_by_shutdown_starts_nothing() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    let gate = Gate::at("process");
    fx.ctx.term = Arc::new(FailPaste {
        gate: Some(gate.clone()),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    let live = Liveness::with_ps_bin(host_fake("ps"));
    let locks = HashSet::new();
    let (passed, ()) = tokio::join!(live.pass(&fx.ctx, &locks), async {
        gate.reached().await;
        fx.ctx.run_locks.stop_launches();
        gate.go.notify_one();
    });
    passed.unwrap();
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.windows(), 1);
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(retry_key(&fx, &run).await.as_deref(), Some("1:0"));
}

/// The queue claimed the run and shutdown began before its launch: it is queued again.
#[tokio::test]
async fn a_claimed_run_overtaken_by_shutdown_is_queued_again() {
    let fx = Fx::new().await;
    let run = queue_run(&fx, "T-1", "claude").await;
    assert!(fx.store.claim_queued(run.id).await.unwrap());
    fx.ctx.run_locks.stop_launches();
    spawn::start_detached(&fx.ctx, run.id).await.unwrap();
    assert_eq!(fx.windows(), 0);
    assert_eq!(fx.state(&run).await, RunState::Queued);
}

/// A running run whose tab died and whose deferred relaunch is due.
async fn retry_due(fx: &Fx, run: &RunRow) {
    tab_dies(fx, run).await;
    let key = ops::relaunch_retry_key(run.id);
    fx.store.meta_set(&key, "1:0").await.unwrap();
}

async fn tab_dies(fx: &Fx, run: &RunRow) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::remove_file(fx.rex().join("alive").join(l.block_id.unwrap())).unwrap();
}

async fn retry_key(fx: &Fx, run: &RunRow) -> Option<String> {
    let key = ops::relaunch_retry_key(run.id);
    fx.store.meta_get(&key).await.unwrap()
}

/// One liveness pass, which must not wait for a launch.
async fn liveness_pass(fx: &Fx) {
    let live = Liveness::with_ps_bin(host_fake("ps"));
    let locks = HashSet::new();
    tokio::time::timeout(support::WAIT, live.pass(&fx.ctx, &locks))
        .await
        .expect("the pass waited for the relaunch")
        .unwrap();
}

/// The run's lock is free once a relaunch left behind is over.
async fn relaunch_over(fx: &Fx, run: &RunRow) {
    let lock = fx.ctx.run_locks.lock_for(run.id);
    tokio::time::timeout(support::WAIT, lock.lock_owned())
        .await
        .expect("the relaunch still holds the run's lock");
}

#[tokio::test]
async fn a_liveness_retry_does_not_hold_the_pass() {
    let fx = Fx::new().await;
    let one = fx.spawn(None).await;
    let two = queue_run(&fx, "T-2", "opencode").await;
    if let Some(t) = spawn::start(&fx.ctx, two.id).await.unwrap() {
        t.await.unwrap();
    }
    for run in [&one, &two] {
        retry_due(&fx, run).await;
    }
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();

    liveness_pass(&fx).await;
    assert_eq!(
        (fx.state(&one).await, fx.state(&two).await),
        (RunState::Spawning, RunState::Spawning)
    );

    fs::remove_file(&knob).unwrap();
    for run in [&one, &two] {
        reaches(&fx, run, RunState::Running).await;
        relaunch_over(&fx, run).await;
        assert_eq!(retry_key(&fx, run).await, None);
    }
}

#[tokio::test]
async fn a_liveness_retry_skips_a_run_that_is_busy() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();

    let busy = fx.ctx.run_locks.lock_for(run.id).lock_owned().await;
    liveness_pass(&fx).await;
    assert_eq!(fx.windows(), 1);
    drop(busy);

    liveness_pass(&fx).await;
    assert_eq!(fx.windows(), 2);
    // during the launch
    liveness_pass(&fx).await;
    assert_eq!(fx.windows(), 2);
    assert_eq!(retry_key(&fx, &run).await.as_deref(), Some("1:0"));

    fs::remove_file(&knob).unwrap();
    reaches(&fx, &run, RunState::Running).await;
}

#[tokio::test]
async fn a_paste_failure_after_the_pass_defers_the_retry_again() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    let down = fx.rex().join("down");
    fs::write(&down, "").unwrap();
    let o = SpawnOverrides::default();
    ops::relaunch_or_fail(&fx.ctx, &fx.r(), &o).await.unwrap();
    fs::remove_file(&down).unwrap();
    tab_dies(&fx, &run).await;
    fx.clock.advance(Duration::from_secs(61));
    fx.ctx.term = Arc::new(FailPaste {
        fail: Arc::new(AtomicBool::new(true)),
        ..FailPaste::new(fx.ctx.term.clone())
    });

    liveness_pass(&fx).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    let key = retry_key(&fx, &run).await.expect("retry scheduled");
    assert!(key.starts_with("2:"), "{key}");
    let items = fx
        .store
        .list_review_items(Default::default())
        .await
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
}

#[tokio::test]
async fn a_liveness_retry_that_never_gets_ready_fails_the_run_once() {
    let fx = short_wait().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();

    liveness_pass(&fx).await;
    reaches(&fx, &run, RunState::Failed).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(retry_key(&fx, &run).await, None);
    let events = fake_store::events(&fx.store).await;
    let told = events.iter().filter(|e| e.kind == "NEEDS_OWNER").count();
    assert_eq!(told, 1, "{events:?}");
}

#[tokio::test]
async fn close_during_a_liveness_retry_ends_it() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    liveness_pass(&fx).await;
    assert_eq!(fx.state(&run).await, RunState::Spawning);

    ops::close(&fx.ctx, &fx.r(), Verdict::Abandoned, None)
        .await
        .unwrap();
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Closed);
    assert!(!fx.rex().join("alive/b2").exists(), "the tab stays open");
    assert_eq!(retry_key(&fx, &run).await, None);
}

#[tokio::test]
async fn no_liveness_retry_starts_once_shutdown_began() {
    let fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    fx.ctx.run_locks.stop_launches();
    liveness_pass(&fx).await;
    assert_eq!(fx.windows(), 1);
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(retry_key(&fx, &run).await.as_deref(), Some("1:0"));
}

/// A panic outside the launch itself must not leave the run `spawning`.
#[tokio::test]
async fn a_panic_while_a_retry_is_undone_fails_the_run() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    fx.ctx.term = Arc::new(FailPaste {
        fail: Arc::new(AtomicBool::new(true)),
        panic_close: Some(AtomicBool::new(false)),
        ..FailPaste::new(fx.ctx.term.clone())
    });

    let inbox = fx.run_dir().join("inbox.md");
    fs::write(&inbox, "use the old API\n").unwrap();
    liveness_pass(&fx).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Failed);
    assert_eq!(retry_key(&fx, &run).await, None);
    let text = fs::read_to_string(&inbox).unwrap_or_default();
    assert!(text.contains("use the old API"), "{text:?}");
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(l.ended_at.is_some(), "the launch stays open");
    assert!(!fx.rex().join("alive/b2").exists(), "the tab stays open");
}

/// The retry of a run that was closed meanwhile must not touch the ticket's next run.
#[tokio::test]
async fn a_retry_of_a_closed_run_leaves_the_next_run_alone() {
    for permanent in [true, false] {
        let mut fx = Fx::new().await;
        let old = fx.spawn(None).await;
        retry_due(&fx, &old).await;
        let gate = Gate::at("paste");
        let term = fx.ctx.term.clone();
        // a panic in the launch is a permanent failure, a paste error a transient one
        fx.ctx.term = Arc::new(FailPaste {
            fail: Arc::new(AtomicBool::new(true)),
            panic: permanent,
            gate: Some(gate.clone()),
            ..FailPaste::new(term.clone())
        });
        liveness_pass(&fx).await;
        gate.reached().await;

        fx.ctx.term = term;
        ops::close(&fx.ctx, &fx.r(), Verdict::Abandoned, None)
            .await
            .unwrap();
        let next = fx.spawn(None).await;
        assert_ne!(next.id, old.id);
        gate.go.notify_one();
        relaunch_over(&fx, &old).await;

        assert_eq!(fx.state(&next).await, RunState::Running, "{permanent}");
        assert_eq!(retry_key(&fx, &next).await, None, "{permanent}");
        assert_eq!(retry_key(&fx, &old).await, None, "{permanent}");
        let events = fake_store::events(&fx.store).await;
        assert!(
            events.iter().all(|e| e.kind != "NEEDS_OWNER"),
            "{permanent}: {events:?}"
        );
        let items = fx
            .store
            .list_review_items(Default::default())
            .await
            .unwrap();
        // only the note of the close itself
        assert!(
            items.iter().all(|i| i.reason == "closed"),
            "{permanent}: {items:?}"
        );
    }
}

/// The pass lists the runs once: one that changed by the time its turn comes is read again.
#[tokio::test]
async fn a_liveness_retry_reads_the_run_again_under_its_lock() {
    let mut fx = Fx::new().await;
    let one = fx.spawn(None).await;
    let two = queue_run(&fx, "T-2", "opencode").await;
    if let Some(t) = spawn::start(&fx.ctx, two.id).await.unwrap() {
        t.await.unwrap();
    }
    for run in [&one, &two] {
        retry_due(&fx, run).await;
    }
    let gate = Gate::at("open");
    fx.ctx.term = Arc::new(FailPaste {
        gate: Some(gate.clone()),
        ..FailPaste::new(fx.ctx.term.clone())
    });

    tokio::join!(liveness_pass(&fx), async {
        gate.reached().await;
        fx.store
            .transition(two.id, RunState::Blocked, Cause::Worker, None)
            .await
            .unwrap();
        gate.go.notify_one();
    });
    relaunch_over(&fx, &one).await;
    relaunch_over(&fx, &two).await;
    assert_eq!(fx.windows(), 3);
    assert_eq!(fx.state(&two).await, RunState::Blocked);
    assert_eq!(retry_key(&fx, &two).await.as_deref(), Some("1:0"));
}

/// The adoption of a live tab panicked: the worker is there, so liveness adopts it.
#[tokio::test]
async fn a_panic_beside_a_live_tab_leaves_the_run_to_liveness() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    fx.store
        .transition(run.id, RunState::Spawning, Cause::RelaunchReplace, None)
        .await
        .unwrap();
    let term = FailPaste::new(fx.ctx.term.clone());
    term.panic_process.store(true, Ordering::SeqCst);
    fx.ctx.term = Arc::new(term);

    spawn::start_detached(&fx.ctx, run.id)
        .await
        .expect_err("the launch panicked");
    assert_eq!(fx.state(&run).await, RunState::Spawning);

    fx.clock.advance(Duration::from_secs(6 * 60));
    liveness_pass(&fx).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(fx.windows(), 1);
}

/// A panic before the run was claimed counts like any failed try, or it repeats every tick.
#[tokio::test]
async fn a_panic_before_the_claim_counts_as_an_attempt() {
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    fx.ctx.term = Arc::new(FailPaste {
        panic_close: Some(AtomicBool::new(true)),
        ..FailPaste::new(fx.ctx.term.clone())
    });

    liveness_pass(&fx).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    let key = retry_key(&fx, &run).await.expect("retry scheduled");
    assert!(key.starts_with("2:"), "{key}");
}

/// Two opencode accounts; `T-1` runs idle on `oc` and a switch to `oc2` is pending.
async fn switch_fx(wait: Option<Duration>) -> (Fx, RunRow) {
    let fx = Fx::with("opencode", |cfg| {
        for (name, priority) in [("oc", 1), ("oc2", 2)] {
            cfg.accounts.insert(
                name.into(),
                fleet_orchestrator::config::AccountCfg {
                    runtime: "opencode".into(),
                    integration: Some("anthropic".into()),
                    credential: Some("work".into()),
                    priority,
                    ..Default::default()
                },
            );
        }
        if let Some(wait) = wait {
            cfg.opencode.plugin_wait = wait;
        }
    })
    .await;
    let run = fx.spawn(None).await;
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    fx.store.set_switch_to(run.id, Some("oc2")).await.unwrap();
    (fx, run)
}

/// One switch tick, which must not wait for a launch or for anyone.
async fn switch_tick(fx: &Fx) {
    tokio::time::timeout(support::WAIT, switch::tick(&fx.ctx))
        .await
        .expect("the tick waited")
        .unwrap();
}

/// (run's account, pending switch, number of `SWITCHED` events)
async fn switched(fx: &Fx, run: &RunRow) -> (Option<String>, Option<String>, usize) {
    let row = fx.store.get_run(run.id).await.unwrap();
    let events = fake_store::all_events(&fx.store).await;
    let n = events.iter().filter(|e| e.kind == "SWITCHED").count();
    (row.account, row.switch_to, n)
}

fn account(name: &str) -> Option<String> {
    Some(name.to_owned())
}

#[tokio::test]
async fn a_switch_does_not_hold_the_tick() {
    let (fx, run) = switch_fx(None).await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();

    switch_tick(&fx).await;
    assert_eq!(fx.state(&run).await, RunState::Spawning);
    assert_eq!(
        switched(&fx, &run).await,
        (account("oc2"), account("oc2"), 0)
    );
    // during the launch
    switch_tick(&fx).await;
    assert_eq!(fx.windows(), 2);

    fs::remove_file(&knob).unwrap();
    reaches(&fx, &run, RunState::Running).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
}

/// The whole tick: a relaunch or a switch that is never ready holds neither it nor the queue.
#[tokio::test]
async fn a_never_ready_relaunch_or_switch_does_not_hold_the_next_queued_run() {
    for switching in [false, true] {
        let (fx, run) = switch_fx(None).await;
        if !switching {
            fx.store.set_switch_to(run.id, None).await.unwrap();
            retry_due(&fx, &run).await;
        }
        let next = queue_run(&fx, "T-2", "claude").await;
        let knob = fx.rex().join("oc.notready");
        fs::write(&knob, "").unwrap();

        switch_tick(&fx).await;
        liveness_pass(&fx).await;
        let started = queue_pass(&fx, &RecentSpawns::default()).await;
        assert_eq!(started, [next.id], "switching: {switching}");
        assert_eq!(
            (fx.state(&run).await, fx.state(&next).await),
            (RunState::Spawning, RunState::Running),
            "switching: {switching}"
        );

        fs::remove_file(&knob).unwrap();
        reaches(&fx, &run, RunState::Running).await;
        relaunch_over(&fx, &run).await;
    }
}

#[tokio::test]
async fn the_tick_does_not_wait_for_a_switch_now_request() {
    let (fx, run) = switch_fx(None).await;
    let knob = fx.rex().join("oc.notready");
    fs::write(&knob, "").unwrap();
    let p = SwitchParams {
        run: "T-1".into(),
        account: "oc2".into(),
        now: true,
        project: None,
    };
    let (view, ()) = tokio::join!(switch::request(&fx.ctx, p), async {
        reaches(&fx, &run, RunState::Spawning).await;
        switch_tick(&fx).await;
        fs::remove_file(&knob).unwrap();
    });
    assert!(!view.unwrap().pending);
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
    assert_eq!(fx.windows(), 2);
}

#[tokio::test]
async fn a_switch_skips_a_run_that_is_busy() {
    let (fx, run) = switch_fx(None).await;
    let busy = fx.ctx.run_locks.lock_for(run.id).lock_owned().await;
    switch_tick(&fx).await;
    assert_eq!(fx.windows(), 1);
    assert_eq!(switched(&fx, &run).await, (None, account("oc2"), 0));
    drop(busy);
    switch_tick(&fx).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
}

#[tokio::test]
async fn no_switch_starts_once_shutdown_began() {
    let (fx, run) = switch_fx(None).await;
    fx.ctx.run_locks.stop_launches();
    switch_tick(&fx).await;
    assert_eq!(fx.windows(), 1);
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(switched(&fx, &run).await, (None, account("oc2"), 0));
}

/// The pass lists the runs once: one that changed by the time its turn comes is read again.
#[tokio::test]
async fn a_switch_reads_the_run_again_under_its_lock() {
    let (mut fx, one) = switch_fx(None).await;
    let two = queue_run(&fx, "T-2", "opencode").await;
    if let Some(t) = spawn::start(&fx.ctx, two.id).await.unwrap() {
        t.await.unwrap();
    }
    fx.store
        .set_program_status(two.id, Some("idle"), None, None)
        .await
        .unwrap();
    fx.store.set_switch_to(two.id, Some("oc2")).await.unwrap();
    let gate = Gate::at("open");
    fx.ctx.term = Arc::new(FailPaste {
        gate: Some(gate.clone()),
        ..FailPaste::new(fx.ctx.term.clone())
    });

    tokio::join!(switch_tick(&fx), async {
        gate.reached().await;
        fx.store
            .transition(two.id, RunState::Blocked, Cause::Worker, None)
            .await
            .unwrap();
        gate.go.notify_one();
    });
    relaunch_over(&fx, &one).await;
    relaunch_over(&fx, &two).await;
    assert_eq!(fx.windows(), 3);
    assert_eq!(fx.state(&two).await, RunState::Blocked);
    let row = fx.store.get_run(two.id).await.unwrap();
    assert_eq!(row.switch_to, account("oc2"));
}

#[tokio::test]
async fn a_switch_deferred_after_the_tick_is_finished_by_the_liveness_retry() {
    let (mut fx, run) = switch_fx(None).await;
    let fail = Arc::new(AtomicBool::new(true));
    fx.ctx.term = Arc::new(FailPaste {
        fail: fail.clone(),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    switch_tick(&fx).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(
        switched(&fx, &run).await,
        (account("oc2"), account("oc2"), 0)
    );
    assert!(retry_key(&fx, &run).await.is_some());

    fail.store(false, Ordering::SeqCst);
    fx.clock.advance(Duration::from_secs(61));
    liveness_pass(&fx).await;
    relaunch_over(&fx, &run).await;
    switch_tick(&fx).await;
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
}

#[tokio::test]
async fn a_switch_that_never_gets_ready_fails_the_run() {
    let (fx, run) = switch_fx(Some(Duration::from_millis(1500))).await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    switch_tick(&fx).await;
    assert_eq!(fx.state(&run).await, RunState::Spawning);
    reaches(&fx, &run, RunState::Failed).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 0));
    let events = fake_store::events(&fx.store).await;
    assert_eq!(events.len(), 1, "{events:?}");
}

/// A request that arrives while the switch launches stays, whether that launch works or not.
#[tokio::test]
async fn a_newer_switch_request_survives_the_end_of_an_older_switch() {
    for ready in [true, false] {
        let (fx, run) = switch_fx(Some(Duration::from_secs(5))).await;
        let knob = fx.rex().join("oc.notready");
        fs::write(&knob, "").unwrap();
        tokio::join!(switch_tick(&fx), async {
            reaches(&fx, &run, RunState::Spawning).await;
            fx.store.set_switch_to(run.id, Some("oc3")).await.unwrap();
            if ready {
                fs::remove_file(&knob).unwrap();
            }
        });
        let end = if ready {
            RunState::Running
        } else {
            RunState::Failed
        };
        reaches(&fx, &run, end).await;
        relaunch_over(&fx, &run).await;
        let want = match ready {
            true => (account("oc2"), account("oc3"), 1),
            false => (account("oc2"), account("oc3"), 0),
        };
        assert_eq!(switched(&fx, &run).await, want, "{ready}");
    }
}

/// fleetd stopped between the confirmed first message and the end of the switch.
#[tokio::test]
async fn a_switch_cut_off_after_its_launch_is_finished_once() {
    let (fx, run) = switch_fx(None).await;
    let o = SpawnOverrides {
        account: account("oc2"),
        ..Default::default()
    };
    ops::relaunch_or_fail(&fx.ctx, &fx.r(), &o).await.unwrap();
    switch_tick(&fx).await;
    switch_tick(&fx).await;
    assert_eq!(fx.windows(), 2);
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
}

/// The launch failed for good and closing its tab panicked: the owner still hears of it, once.
#[tokio::test]
async fn a_panic_while_a_failed_launch_is_undone_still_tells_the_owner() {
    let mut fx = short_wait().await;
    fs::write(fx.rex().join("oc.notready"), "").unwrap();
    fx.ctx.term = Arc::new(FailPaste {
        panic_close: Some(AtomicBool::new(true)),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    let run = queue_run(&fx, "T-1", "opencode").await;
    spawn::start_detached(&fx.ctx, run.id).await.ok();
    reaches(&fx, &run, RunState::Failed).await;
    relaunch_over(&fx, &run).await;
    let events = fake_store::events(&fx.store).await;
    assert_eq!(events.len(), 1, "{events:?}");
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert!(l.ended_at.is_some(), "the launch stays open");
}

/// Once armed, panics at the first statement holding `at` that follows one holding `after`.
#[derive(Clone)]
struct PanicAt {
    after: &'static str,
    at: &'static str,
    armed: Arc<AtomicBool>,
    seen: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
}

impl PanicAt {
    fn new(after: &'static str, at: &'static str) -> PanicAt {
        PanicAt {
            after,
            at,
            armed: Default::default(),
            seen: Default::default(),
            fired: Default::default(),
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicAt {
    fn on_event(&self, e: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if !self.armed.load(Ordering::SeqCst) {
            return;
        }
        let mut text = Text(String::new());
        e.record(&mut text);
        if self.seen.load(Ordering::SeqCst) && text.0.contains(self.at) {
            self.armed.store(false, Ordering::SeqCst);
            self.fired.store(true, Ordering::SeqCst);
            panic!("injected panic");
        } else if text.0.contains(self.after) {
            self.seen.store(true, Ordering::SeqCst);
        }
    }
}

struct Text(String);

impl tracing::field::Visit for Text {
    fn record_debug(&mut self, _: &tracing::field::Field, v: &dyn std::fmt::Debug) {
        self.0 += &format!("{v:?}");
    }
}

/// A due retry whose launch panics where `panics` says, armed at the first message: the run is
/// left running and nobody is told of a failure.
async fn panic_after_a_started_retry(panics: PanicAt) {
    use tracing_subscriber::layer::SubscriberExt;
    let mut fx = Fx::new().await;
    let run = fx.spawn(None).await;
    retry_due(&fx, &run).await;
    let gate = Gate::at("paste");
    fx.ctx.term = Arc::new(FailPaste {
        gate: Some(gate.clone()),
        ..FailPaste::new(fx.ctx.term.clone())
    });
    let subscriber = tracing_subscriber::registry().with(panics.clone());
    let _on = tracing::subscriber::set_default(subscriber);

    liveness_pass(&fx).await;
    gate.reached().await;
    panics.armed.store(true, Ordering::SeqCst);
    gate.go.notify_one();
    relaunch_over(&fx, &run).await;

    assert!(panics.fired.load(Ordering::SeqCst), "nothing panicked");
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(retry_key(&fx, &run).await, None);
    let events = fake_store::events(&fx.store).await;
    assert!(events.is_empty(), "{events:?}");
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    assert_eq!(l.ended_at, None);
    assert!(fx.rex().join("alive/b2").exists(), "the tab was closed");
}

#[tokio::test]
async fn a_panic_after_a_started_retry_leaves_the_live_run_running() {
    panic_after_a_started_retry(PanicAt::new("DELETE FROM meta", "BEGIN IMMEDIATE")).await;
}

/// The same while the launch still has bookkeeping to do: telling the hub reads the link rows.
#[tokio::test]
async fn a_panic_in_the_bookkeeping_of_a_started_launch_leaves_it_running() {
    panic_after_a_started_retry(PanicAt::new("UPDATE runs SET state", "FROM link_launches")).await;
}

async fn round_of(fx: &Fx, run: &RunRow) -> u32 {
    fx.store.latest_launch(run.id).await.unwrap().unwrap().round
}

/// A worker that ended round 1 of 2, was continued, and then reported review.
async fn in_review_on_its_last_round() -> (Fx, RunRow) {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(2)).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    fs::write(fx.run_dir().join("status"), "working\n").unwrap();
    opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
    assert_eq!(round_of(&fx, &run).await, 2);
    fs::write(fx.run_dir().join("status"), "review\nready\n").unwrap();
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fx.store
        .set_program_status(run.id, Some("idle"), None, None)
        .await
        .unwrap();
    (fx, run)
}

/// The turn that did what was asked ends without `set review`: it gets fresh rounds, and a
/// worker that goes on never finishing still fails.
async fn resumed_has_fresh_rounds(fx: &Fx, run: &RunRow) {
    assert_eq!(fx.state(run).await, RunState::Running);
    assert_eq!(round_of(fx, run).await, 1);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    opencode::driver::on_idle(&fx.ctx, &fx.idle(run, &l.id)).await;
    assert_eq!(fx.state(run).await, RunState::Running);
    assert_eq!(round_of(fx, run).await, 2);
    opencode::driver::on_idle(&fx.ctx, &fx.idle(run, &l.id)).await;
    assert_eq!(fx.state(run).await, RunState::Failed);
}

/// Issue #161.
#[tokio::test]
async fn a_say_to_a_run_in_review_starts_its_rounds_again() {
    let (fx, run) = in_review_on_its_last_round().await;
    ops::say(&fx.ctx, &fx.r(), "one more thing").await.unwrap();
    resumed_has_fresh_rounds(&fx, &run).await;
}

#[tokio::test]
async fn kept_mail_delivered_to_a_run_in_review_starts_its_rounds_again() {
    let (fx, run) = in_review_on_its_last_round().await;
    fs::write(fx.run_dir().join("inbox.md"), "kept words\n").unwrap();
    fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
    resumed_has_fresh_rounds(&fx, &run).await;
}

/// Every message path moves the run with one of these causes (PR feedback and red CI too); a
/// worker that moves itself back got no new message.
#[tokio::test]
async fn only_a_message_starts_the_rounds_again() {
    for (from, cause, want) in [
        (RunState::Blocked, Cause::Answered, 1),
        (RunState::Review, Cause::ChangesAsked, 1),
        (RunState::Blocked, Cause::Worker, 2),
        (RunState::Review, Cause::Worker, 2),
    ] {
        let fx = Fx::new().await;
        let run = fx.spawn(Some(2)).await;
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        fx.store.set_launch_round(&l.id, 2).await.unwrap();
        fx.store
            .transition(run.id, from, Cause::Worker, None)
            .await
            .unwrap();
        fx.store
            .transition(run.id, RunState::Running, cause, None)
            .await
            .unwrap();
        assert_eq!(round_of(&fx, &run).await, want, "{from:?} {cause:?}");
    }
}

/// Issue #161: the alert of a failure the owner then judged a pass is settled.
#[tokio::test]
async fn closing_with_a_pass_clears_the_worker_failed_item() {
    for (verdict, pending) in [(Verdict::Pass, 0), (Verdict::Fail, 1)] {
        let fx = Fx::new().await;
        let run = fx.spawn(Some(1)).await;
        let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
        fs::write(fx.run_dir().join("status"), "working\n").unwrap();
        opencode::driver::on_idle(&fx.ctx, &fx.idle(&run, &l.id)).await;
        assert_eq!(fx.state(&run).await, RunState::Failed);
        ops::close(&fx.ctx, &fx.r(), verdict, None).await.unwrap();
        let items = fx
            .store
            .list_review_items(ReviewFilter {
                run_id: Some(run.id),
                ..Default::default()
            })
            .await
            .unwrap();
        let left = items
            .iter()
            .filter(|i| i.reason == "worker_failed" && i.state == ReviewState::Pending)
            .count();
        assert_eq!(left, pending, "{verdict:?}: {items:?}");
        // the cleared alert does not stand for the closing item
        let fyi = items.iter().any(|i| i.state == ReviewState::Fyi);
        assert_eq!(fyi, pending == 0, "{verdict:?}: {items:?}");
    }
}

fn tab_label(fx: &Fx) -> String {
    fs::read_to_string(fx.rex().join("labels/w1")).unwrap()
}

fn label_writes(fx: &Fx) -> usize {
    fs::read_to_string(fx.rex().join("calls.log"))
        .unwrap()
        .matches("session.set_window_label")
        .count()
}

/// Issue #14: the label follows the run state and, for opencode, the plugin status.
#[tokio::test]
async fn the_tab_label_follows_the_run() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    assert_eq!(tab_label(&fx), "T-1 running Fix the thing");
    let writes = label_writes(&fx);
    fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
    assert_eq!(label_writes(&fx), writes, "the text did not change");
    for (prog, kind, want) in [
        ("idle", None, "T-1 running (idle) Fix the thing"),
        (
            "idle",
            Some("interrupted"),
            "T-1 running (interrupted) Fix the thing",
        ),
        (
            "working",
            Some("retry"),
            "T-1 running (retry) Fix the thing",
        ),
        (
            "working",
            Some("network"),
            "T-1 running (network) Fix the thing",
        ),
        ("error", Some("other"), "T-1 running (error) Fix the thing"),
        ("working", None, "T-1 running Fix the thing"),
    ] {
        fx.store
            .set_program_status(run.id, Some(prog), kind, None)
            .await
            .unwrap();
        fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
        assert_eq!(tab_label(&fx), want);
    }
    for (to, cause, want) in [
        (
            RunState::Blocked,
            Cause::Worker,
            "T-1 blocked Fix the thing",
        ),
        (
            RunState::Running,
            Cause::Answered,
            "T-1 running Fix the thing",
        ),
        (RunState::Review, Cause::Worker, "T-1 review Fix the thing"),
        (RunState::Failed, Cause::Daemon, "T-1 failed Fix the thing"),
    ] {
        fx.store.transition(run.id, to, cause, None).await.unwrap();
        let writes = label_writes(&fx);
        fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
        fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
        assert_eq!(tab_label(&fx), want);
        assert_eq!(label_writes(&fx), writes + 1, "{want}: written once");
    }
}

/// A Rex that refuses is not asked again on the next tick, and the pass goes on.
#[tokio::test]
async fn a_failed_label_write_is_not_repeated_every_tick() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    fx.store
        .transition(run.id, RunState::Review, Cause::Worker, None)
        .await
        .unwrap();
    fs::write(fx.rex().join("fail"), "1").unwrap();
    let writes = label_writes(&fx);
    fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
    fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
    assert_eq!(label_writes(&fx), writes + 1);
    fs::remove_file(fx.rex().join("fail")).unwrap();
    fx.clock.advance(Duration::from_secs(120));
    fleet_orchestrator::labels::pass(&fx.ctx).await.unwrap();
    assert_eq!(tab_label(&fx), "T-1 review Fix the thing");
}

/// One plugin event as `hook opencode` applies it: mapped, then stored through `hook_status`.
async fn plugin_event(fx: &Fx, run: &RunRow, event: serde_json::Value) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    for action in opencode::events::map_event(&event) {
        if let opencode::events::OcAction::Status { state, kind, msg } = action {
            let mut p = fx.idle(run, &l.id);
            (p.state, p.kind, p.msg) = (state, kind, msg);
            let entry = p.entry.clone();
            let done = fx.store.apply_spool_once(&entry, SpoolOp::Status(p)).await;
            done.unwrap();
        }
    }
}

/// opencode's own root record as Rex sends it: only state, app and title, never a kind.
async fn rex_record(fx: &Fx, run: &RunRow, state: &str) {
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let ev = RexEvent::ProgramStatus {
        session: Some("S-test".into()),
        block_id: l.block_id.unwrap(),
        id: None,
        state: ProgStatus::parse(state),
        kind: None,
        app: Some("opencode".into()),
        msg: None,
    };
    reconcile::on_event(&fx.ctx.hub, &*fx.ctx.notifier, &*fx.ctx.term, ev)
        .await
        .unwrap();
}

async fn prog(fx: &Fx, run: &RunRow) -> (Option<String>, Option<String>) {
    let r = fx.store.get_run(run.id).await.unwrap();
    (r.prog_state, r.prog_kind)
}

/// Issue #167: opencode reports the end of a turn twice, through fleet's plugin (with a kind) and
/// to Rex (a plain `idle`), a few ms apart and in either order. The plugin's word must win.
#[tokio::test]
async fn a_plain_rex_record_keeps_what_the_plugin_said() {
    let interrupted =
        serde_json::json!({"type":"session.execution.interrupted","data":{"reason":"user"}});
    let failed = serde_json::json!({"type":"session.execution.failed","data":{"error":{
        "type":"provider.invalid-request","message":"invalid request foo"}}});
    let quota = serde_json::json!({"type":"session.execution.failed","data":{"error":{
        "type":"provider.quota","message":"QuotaExceeded: monthly token quota exhausted"}}});
    let retry = serde_json::json!({"type":"session.retry.scheduled","data":{"error":{
        "type":"provider.rate-limit","message":"slow down"}}});
    let mut lost = Vec::new();
    for (name, event, rex, state, kind) in [
        ("interrupted", interrupted, "idle", "idle", "interrupted"),
        ("error", failed, "idle", "error", "unknown"),
        ("quota", quota, "idle", "error", "billing_error"),
        // a new session title sends `working` again in the middle of a turn
        ("retry", retry, "working", "working", "retry"),
    ] {
        let want = (Some(state.to_owned()), Some(kind.to_owned()));
        for plugin_first in [false, true] {
            let fx = Fx::new().await;
            let run = fx.spawn(Some(3)).await;
            rex_record(&fx, &run, "working").await;
            if plugin_first {
                plugin_event(&fx, &run, event.clone()).await;
                rex_record(&fx, &run, rex).await;
            } else {
                rex_record(&fx, &run, rex).await;
                plugin_event(&fx, &run, event.clone()).await;
            }
            let got = prog(&fx, &run).await;
            if got != want {
                lost.push(format!("{name}, plugin first {plugin_first}: {got:?}"));
            }
            // the next turn clears it, and its plain end is a plain idle
            rex_record(&fx, &run, if rex == "idle" { "working" } else { "idle" }).await;
            assert_eq!(prog(&fx, &run).await.1, None, "{name} sticks");
            rex_record(&fx, &run, "idle").await;
            assert_eq!(prog(&fx, &run).await, (Some("idle".into()), None), "{name}");
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
}

/// A turn that ends in a network error is reported `working`, so Rex's `idle` differs in state
/// and replaces it when it comes last.
#[tokio::test]
async fn a_later_rex_idle_replaces_the_network_report() {
    let failed = serde_json::json!({"type":"session.execution.failed","data":{"error":{
        "type":"provider.transport","message":"fetch failed: ECONNRESET"}}});
    for (plugin_first, want) in [
        (true, (Some("idle".into()), None)),
        (false, (Some("working".into()), Some("network".into()))),
    ] {
        let fx = Fx::new().await;
        let run = fx.spawn(Some(3)).await;
        rex_record(&fx, &run, "working").await;
        if plugin_first {
            plugin_event(&fx, &run, failed.clone()).await;
            rex_record(&fx, &run, "idle").await;
        } else {
            rex_record(&fx, &run, "idle").await;
            plugin_event(&fx, &run, failed.clone()).await;
        }
        assert_eq!(prog(&fx, &run).await, want, "plugin first {plugin_first}");
    }
}

/// Issue #167: an errored turn has no `idle` after it, so the pending switch takes `error` as
/// at rest, whichever of the two reports came last.
#[tokio::test]
async fn a_pending_switch_runs_after_an_errored_turn() {
    let failed = serde_json::json!({"type":"session.execution.failed","data":{"error":{
        "type":"provider.invalid-request","message":"invalid request foo"}}});
    for plugin_first in [false, true] {
        let (fx, run) = switch_fx(None).await;
        rex_record(&fx, &run, "working").await;
        if plugin_first {
            plugin_event(&fx, &run, failed.clone()).await;
            rex_record(&fx, &run, "idle").await;
        } else {
            rex_record(&fx, &run, "idle").await;
            plugin_event(&fx, &run, failed.clone()).await;
        }
        switch_tick(&fx).await;
        reaches(&fx, &run, RunState::Running).await;
        relaunch_over(&fx, &run).await;
        switch_tick(&fx).await;
        assert_eq!(
            switched(&fx, &run).await,
            (account("oc2"), None, 1),
            "plugin first {plugin_first}"
        );
    }
}

/// An error that failover has still to answer is its business: the switch waits until the run
/// waits out the limit.
#[tokio::test]
async fn a_pending_switch_waits_for_the_failover_of_an_error() {
    let (fx, run) = switch_fx(None).await;
    fx.store
        .set_program_status(run.id, Some("error"), Some("rate_limit"), None)
        .await
        .unwrap();
    switch_tick(&fx).await;
    assert_eq!(fx.state(&run).await, RunState::Running);
    assert_eq!(switched(&fx, &run).await.2, 0);

    let until = fx.clock.now().as_second() + 600;
    fx.store
        .set_limited_until(run.id, Some(until))
        .await
        .unwrap();
    switch_tick(&fx).await;
    reaches(&fx, &run, RunState::Running).await;
    relaunch_over(&fx, &run).await;
    assert_eq!(switched(&fx, &run).await, (account("oc2"), None, 1));
}

/// Issue #167: the owner pressed Esc in a blocked run; the kept mail waits for the owner.
#[tokio::test]
async fn kept_mail_is_not_typed_over_an_interrupt_rex_reported_too() {
    let (fx, run) = opencode_with_mail(RunState::Blocked).await;
    let interrupted =
        serde_json::json!({"type":"session.execution.interrupted","data":{"reason":"user"}});
    rex_record(&fx, &run, "working").await;
    plugin_event(&fx, &run, interrupted).await;
    rex_record(&fx, &run, "idle").await;
    let before = fx.sent();
    fleet_orchestrator::inbox::pass(&fx.ctx).await.unwrap();
    assert_eq!(fx.sent(), before);
}

/// Issue #167: a kept record writes no event (a hub must not see `idle` over `error`), but a
/// repeated `working` still counts as activity.
#[tokio::test]
async fn a_kept_rex_record_is_silent_but_still_activity() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let events = async || {
        let all = fx.store.events_after(0, EventFilter::default(), 1000).await;
        let all = all.unwrap().into_iter();
        all.filter(|e| e.kind == EventKind::ProgramStatus.wire())
            .count()
    };
    let at = async || fx.store.get_run(run.id).await.unwrap().prog_at;
    let set = async |state, kind| {
        let done = fx.store.set_program_status(run.id, Some(state), kind, None);
        done.await.unwrap();
    };

    set("error", Some("unknown")).await;
    let (before, stamp) = (events().await, at().await);
    fx.clock.advance(Duration::from_secs(60));
    rex_record(&fx, &run, "idle").await;
    assert_eq!((events().await, at().await), (before, stamp));

    set("working", Some("retry")).await;
    let stamp = at().await;
    fx.clock.advance(Duration::from_secs(60));
    rex_record(&fx, &run, "working").await;
    assert_eq!(events().await, before);
    assert_eq!(at().await, stamp.map(|t| t + 60));
    assert_eq!(prog(&fx, &run).await.1.as_deref(), Some("retry"));
}

/// Issue #167: `fleet say` and a removed status clear a kind that Rex records would keep.
#[tokio::test]
async fn say_and_removal_clear_the_kind() {
    let fx = Fx::new().await;
    let run = fx.spawn(Some(3)).await;
    let set = async |state, kind| {
        let done = fx.store.set_program_status(run.id, Some(state), kind, None);
        done.await.unwrap();
    };
    set("idle", Some("interrupted")).await;
    ops::say(&fx.ctx, &fx.r(), "go on").await.unwrap();
    assert_eq!(prog(&fx, &run).await, (Some("working".into()), None));

    set("error", Some("unknown")).await;
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    let ev = RexEvent::ProgramStatusRemoved {
        session: Some("S-test".into()),
        block_id: l.block_id.unwrap(),
        id: None,
    };
    reconcile::on_event(&fx.ctx.hub, &*fx.ctx.notifier, &*fx.ctx.term, ev)
        .await
        .unwrap();
    assert_eq!(prog(&fx, &run).await, (None, None));
}
