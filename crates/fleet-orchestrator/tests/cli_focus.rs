//! Focus of a run placed on a worker host: the reply, `fleet focus` and the palette.
mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::daemon::focus_placed;
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::wire::{HostCall, HostReply, LaunchRef};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::placement::WorkerHost;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::FocusReply;
use fleet_orchestrator::rpc::client::Client;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, PlacedRow, Store};
use serde_json::{Value, json};
use support::TestEnv;

#[derive(Clone, Copy)]
enum Answer {
    Ok,
    Fail,
    Hang,
}

struct Fake(Answer, Mutex<Vec<(String, HostCall)>>);

#[async_trait]
impl HostLink for Fake {
    async fn call(&self, host: &str, call: HostCall) -> fleet_orchestrator::Result<HostReply> {
        self.1.lock().unwrap().push((host.into(), call));
        match self.0 {
            Answer::Ok => Ok(HostReply::Focused {
                session: "sess-live".into(),
                label: "T-1\u{1b}[31m".into(),
            }),
            Answer::Fail => Err(fleet_orchestrator::Error::Other("host vm down".into())),
            Answer::Hang => std::future::pending().await,
        }
    }
    async fn ready(&self, _: &str) -> fleet_orchestrator::Result<()> {
        Ok(())
    }
    fn hosts(&self) -> Vec<WorkerHost> {
        Vec::new()
    }
}

fn placed() -> PlacedRow {
    PlacedRow {
        run_id: 7,
        host: "vm".into(),
        repo: None,
        branch: None,
        head_sha: None,
        host_cwd: None,
        rex_session: Some("sess-9".into()),
        label: Some("T-1 work".into()),
        program_status: None,
        updated_at: 1,
    }
}

fn at() -> LaunchRef {
    LaunchRef {
        run: 7,
        launch_id: "l-1".into(),
        launch_n: 2,
    }
}

async fn ask(answer: Answer, at: Option<LaunchRef>) -> (FocusReply, usize) {
    let link = Arc::new(Fake(answer, Mutex::default()));
    let reply = focus_placed(
        Some(link.as_ref()),
        "vm",
        at,
        Some(&placed()),
        Duration::from_millis(100),
    )
    .await;
    let calls = link.1.lock().unwrap();
    for (host, call) in calls.iter() {
        assert_eq!(host, "vm");
        assert!(matches!(call, HostCall::Focus { at } if at.run == 7 && at.launch_n == 2));
    }
    (reply, calls.len())
}

#[tokio::test]
async fn focus_asks_the_host_and_reports_what_it_says() {
    let (r, n) = ask(Answer::Ok, Some(at())).await;
    assert_eq!(n, 1);
    assert!(r.selected);
    // text from the host loses its control characters
    assert_eq!(r.line().unwrap(), "on vm, session sess-live, tab T-1[31m");
}

#[tokio::test]
async fn a_failed_or_hung_call_still_names_the_stored_tab() {
    for answer in [Answer::Fail, Answer::Hang] {
        let (r, _) = tokio::time::timeout(Duration::from_secs(3), ask(answer, Some(at())))
            .await
            .expect("not bounded");
        assert!(!r.selected);
        assert_eq!(r.line().unwrap(), "on vm, session sess-9, tab T-1 work");
    }
}

#[tokio::test]
async fn a_run_never_launched_is_not_asked_about() {
    let (r, n) = ask(Answer::Ok, None).await;
    assert_eq!((r.selected, n), (false, 0));
    let r = focus_placed(None, "vm", Some(at()), None, Duration::from_secs(1)).await;
    assert!(!r.selected);
    assert_eq!(r.line().unwrap(), "on vm, session -, tab -");
}

/// `demo`: T-1 placed on `vm`, T-2 local with a tab in `win-7`.
fn seed(env: &TestEnv) {
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::create_dir_all(env.temp.path().join("demo")).unwrap();
    std::fs::create_dir_all(env.temp.path().join("config")).unwrap();
    std::fs::write(
        env.temp.path().join("config/config.toml"),
        "[machine]\nname = \"mac\"\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n\
         [[hosts]]\nname = \"vm\"\nrex = \"vm\"\nrole = \"worker\"\n\
         key_ref = \"op://vault/vm/key\"\ntailnet = \"vm.example.ts.net\"\naccept = [\"demo\"]\n",
    )
    .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: env.temp.path().join("demo"),
        })
        .await
        .unwrap();
        for (ticket, host) in [("T-1", Some("vm")), ("T-2", None)] {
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
                    run_dir: env.temp.path().join("runs").join(ticket),
                    rex_session: host.is_none().then(|| "sess-1".into()),
                    priority: 0,
                    review_sha: None,
                    rounds: None,
                    oc_session: None,
                })
                .await
                .unwrap();
            if host.is_some() {
                assert!(s.place_run(run.id, host).await.unwrap());
            }
            assert!(s.claim_queued(run.id).await.unwrap());
            s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
                .await
                .unwrap();
            let l = s
                .insert_launch(NewLaunch {
                    id: format!("launch-{ticket}"),
                    run_id: run.id,
                    account: None,
                    runtime: Some("claude".into()),
                    model: None,
                    claude_home: None,
                    host: host.map(Into::into),
                })
                .await
                .unwrap();
            if host.is_none() {
                s.set_launch_rex(&l.id, Some("win-7"), "b-7").await.unwrap();
            } else {
                s.upsert_placed(&PlacedRow {
                    run_id: run.id,
                    ..placed()
                })
                .await
                .unwrap();
            }
        }
    });
}

fn run(env: &TestEnv, args: &[&str]) -> (bool, String, String) {
    let out = env
        .fleet(args)
        .current_dir(env.temp.path().join("demo"))
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn cli_focus_prints_host_and_label() {
    let env = TestEnv::new();
    seed(&env);
    // `fleet focus` takes the project from the repo it runs in
    let repo = env.temp.path().join("demo");
    std::fs::create_dir_all(&repo).unwrap();
    let init = std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&repo)
        .status()
        .unwrap();
    assert!(init.success());
    let _d = env.start_fleetd();
    // the host never connected: the stored tab is named
    let line = "on vm, session sess-9, tab T-1 work";
    for args in [
        &["focus", "T-1"][..],
        &["palette", "focus", "T-1", "--project", "demo"],
    ] {
        let (ok, out, err) = run(&env, args);
        assert!(ok, "{args:?}: {err}");
        assert_eq!(out, format!("{line}\n"), "{args:?}");
        assert!(!out.contains("jumped") && !out.contains("focused"));
    }
    // the Rex palette cannot jump there: its warning carries the line
    let (ok, out, err) = run(
        &env,
        &["palette", "focus", "T-1", "--project", "demo", "--json"],
    );
    assert!(!ok && out.is_empty(), "{out}");
    assert!(err.contains(line), "{err}");

    let (ok, out, err) = run(&env, &["ls", "--json"]);
    assert!(ok, "{err}");
    let runs: Value = serde_json::from_str(&out).unwrap();
    let of = |t: &str| {
        runs.as_array()
            .unwrap()
            .iter()
            .find(|r| r["ticket"] == t)
            .unwrap()
            .clone()
    };
    assert_eq!(of("T-1")["host_state"], "never");
    assert!(of("T-2")["host_state"].is_null());

    let (ok, out, err) = run(&env, &["ls"]);
    assert!(ok, "{err}");
    let line = |t: &str| {
        let l = out.lines().find(|l| l.split_whitespace().next() == Some(t));
        l.unwrap_or_else(|| panic!("{out}")).to_string()
    };
    assert!(line("T-1").contains("@vm host vm never"), "{out}");
    assert!(!line("T-2").contains('@'), "{out}");
}

#[test]
fn a_placed_run_without_a_link_has_an_unknown_host() {
    let env = TestEnv::new();
    seed(&env);
    // no longer a hub: the link does not start
    std::fs::write(env.temp.path().join("config/config.toml"), "").unwrap();
    let _d = env.start_fleetd();
    let (ok, out, err) = run(&env, &["ls", "--json"]);
    assert!(ok, "{err}");
    let runs: Value = serde_json::from_str(&out).unwrap();
    let states: Vec<_> = runs
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r["ticket"].clone(), r["host_state"].clone()))
        .collect();
    assert!(states.contains(&("T-1".into(), "unknown".into())), "{out}");
    assert!(states.contains(&("T-2".into(), Value::Null)), "{out}");
}

/// `focus` of a run of this machine selects its tab in the local Rex.
#[test]
fn focus_rpc_selects_a_local_tab() {
    let env = TestEnv::new();
    seed(&env);
    let rex = env.temp.path().join("fake-rex");
    let mut child = env
        .fleetd_command()
        .env(
            "FLEET_REX_BIN",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex"),
        )
        .env("FAKE_REX_DIR", &rex)
        .env("PATH", std::env::var("PATH").unwrap())
        .spawn()
        .map(support::ChildGuard)
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::os::unix::net::UnixStream::connect(env.socket_path()).is_err() {
        assert!(std::time::Instant::now() < deadline, "fleetd did not start");
        std::thread::sleep(Duration::from_millis(25));
    }
    let mut client = Client::connect(&env.paths()).unwrap();
    let focus =
        |ticket: &str| json!({"run": {"project": "demo", "ticket": ticket, "kind": "work"}});
    let reply: FocusReply = client.call("focus", &focus("T-2")).unwrap();
    assert_eq!(
        reply,
        FocusReply {
            selected: true,
            host: None,
            session: "sess-1".into(),
            label: "T-2".into(),
        }
    );
    let sent = std::fs::read_to_string(rex.join("sent.log")).unwrap();
    assert!(
        sent.contains("session.focus_window") && sent.contains("win-7"),
        "{sent}"
    );
    let _ = child.kill();
}
