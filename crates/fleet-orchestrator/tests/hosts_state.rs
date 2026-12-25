//! Host states, the counts placement reads, the `hosts.ls` view and the Rex probe.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use fleet_orchestrator::config::{ExecLevel, HostCfg, MemoryPressure, Thermal};
use fleet_orchestrator::hosts::{self, next_state};
use fleet_orchestrator::link::wire::{Beat, LaunchRef, OpState};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::placement::{HostState, WorkerHost};
use fleet_orchestrator::probe::SystemSample;
use fleet_orchestrator::remote::RemoteHost;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::{HostRow, NewRun, RunRow, Store};
use support::mem_store::MemStore;

const T0: i64 = 1_800_000_000;

fn row(last_beat: Option<i64>, op: Option<&str>) -> HostRow {
    HostRow {
        name: "vm".into(),
        state: "never".into(),
        detail: None,
        version: None,
        link_major: Some(1),
        link_minor: Some(0),
        last_beat,
        op_state: op.map(str::to_owned),
        beat: None,
        drain: false,
        down_since: None,
        strand_notified_at: None,
        updated_at: 0,
    }
}

#[test]
fn state_table() {
    use HostState::{Down, Locked, Never, Skewed, Stale, Up};
    let at = |age: i64, probe| next_state(T0 + age, &row(Some(T0), None), true, probe);
    for (age, none, ok, failed) in [
        (0, Up, Up, Up),
        (44, Up, Up, Up),
        (45, Stale, Stale, Stale),
        (119, Stale, Stale, Stale),
        (120, Stale, Stale, Down),
    ] {
        assert_eq!(at(age, None), none, "age {age}");
        assert_eq!(at(age, Some(true)), ok, "age {age}");
        assert_eq!(at(age, Some(false)), failed, "age {age}");
    }
    assert_eq!(next_state(T0, &row(None, None), true, None), Never);
    let locked = row(Some(T0), Some("locked"));
    assert_eq!(next_state(T0 + 44, &locked, true, None), Locked);
    assert_eq!(next_state(T0 + 45, &locked, true, None), Stale);
    // skew wins over everything, also over "no beat yet"
    let mut skewed = row(None, Some("locked"));
    (skewed.link_major, skewed.link_minor) = (Some(0), Some(9));
    assert_eq!(next_state(T0, &skewed, true, None), Skewed);
    skewed.last_beat = Some(T0);
    assert_eq!(next_state(T0 + 500, &skewed, false, Some(false)), Skewed);
}

fn worker(beat_live: &[i64]) -> WorkerHost {
    let cfg: HostCfg = toml::from_str("name='vm'\nrex='vm'\nrole='worker'\naccept=['*']").unwrap();
    WorkerHost {
        cfg,
        state: HostState::Up,
        draining: false,
        beat: Some(Beat {
            sample: SystemSample {
                free_gb: 64.0,
                load1: 0.0,
                ncpu: 16,
                disk_free_gb: 100.0,
                swap_used_gb: 0.0,
                pressure: MemoryPressure::Normal,
                thermal: Thermal::Nominal,
                on_ac: None,
                battery_pct: None,
                network_up: None,
            },
            live: beat_live
                .iter()
                .map(|r| LaunchRef {
                    run: *r,
                    launch_id: format!("l{r}"),
                    launch_n: 1,
                })
                .collect(),
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

async fn placed_run(
    store: &MemStore,
    ticket: &str,
    kind: RunKind,
    exec: ExecLevel,
    state: RunState,
    host: Option<&str>,
) -> RunRow {
    let id = store
        .s
        .insert_run(NewRun {
            project: "side-app".into(),
            ticket: ticket.into(),
            kind,
            exec,
            parent_run: None,
            exec_host: None,
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            cwd: None,
            run_dir: format!("/runs/{ticket}").into(),
            rex_session: None,
            priority: 0,
            review_sha: None,
            rounds: None,
            oc_session: None,
            requires: Vec::new(),
        })
        .await
        .unwrap()
        .id;
    if let Some(h) = host {
        assert!(store.s.place_run(id, Some(h)).await.unwrap());
    }
    let mut row = store.s.get_run(id).await.unwrap();
    row.state = state;
    row
}

#[tokio::test]
async fn load_counts_slot_holders_of_the_host() {
    use ExecLevel::{Light, Local};
    use RunKind::{Review, Work};
    let s = MemStore::new().await;
    let vm = Some("vm");
    let runs = vec![
        placed_run(&s, "A-1", Work, Local, RunState::Running, vm).await,
        placed_run(&s, "A-2", Work, Local, RunState::Spawning, vm).await,
        placed_run(&s, "A-3", Work, Light, RunState::Running, vm).await,
        placed_run(&s, "A-4", Review, Local, RunState::Review, vm).await,
        // hold no slot: waiting in review, queued, elsewhere
        placed_run(&s, "A-5", Work, Local, RunState::Review, vm).await,
        placed_run(&s, "A-6", Work, Local, RunState::Queued, vm).await,
        placed_run(&s, "A-7", Work, Local, RunState::Running, None).await,
    ];
    let mut workers = vec![worker(&[runs[0].id])];
    let mut drained = row(Some(T0), None);
    drained.drain = true;
    hosts::fill(&mut workers, &[drained], &runs, &HashMap::new());
    let w = &workers[0];
    assert_eq!((w.live, w.light_live), (2, 2));
    // the beat named one of them as live: the others are not in its sample yet
    assert_eq!(w.placed_since_beat, 3);
    assert!(w.draining);
    // a second pass reads the same numbers
    hosts::fill(&mut workers, &[], &runs, &HashMap::new());
    assert_eq!(workers[0].placed_since_beat, 3);
    assert_eq!((workers[0].live, workers[0].light_live), (2, 2));
}

#[tokio::test]
async fn a_remote_run_placed_on_a_worker_takes_its_light_slot() {
    let s = MemStore::new().await;
    let remote = ExecLevel::Remote;
    let vm = Some("vm");
    let runs = vec![placed_run(&s, "A-1", RunKind::Work, remote, RunState::Running, vm).await];
    let mut workers = vec![worker(&[])];
    hosts::fill(&mut workers, &[], &runs, &HashMap::new());
    assert_eq!((workers[0].live, workers[0].light_live), (0, 1));
}

#[tokio::test]
async fn a_run_started_before_the_last_beat_and_not_listed_is_not_newly_placed() {
    let s = MemStore::new().await;
    let (vm, local, running) = (Some("vm"), ExecLevel::Local, RunState::Running);
    let mut runs = Vec::new();
    for ticket in ["B-1", "B-2", "B-3", "B-4"] {
        runs.push(placed_run(&s, ticket, RunKind::Work, local, running, vm).await);
    }
    // ended on the worker, started with the beat, started after it, not started yet
    let started = HashMap::from([
        (runs[0].id, T0 - 60),
        (runs[1].id, T0),
        (runs[2].id, T0 + 5),
    ]);
    let mut workers = vec![worker(&[])];
    hosts::fill(&mut workers, &[row(Some(T0), None)], &runs, &started);
    assert_eq!(workers[0].live, 4);
    assert_eq!(workers[0].placed_since_beat, 3);
}

#[tokio::test]
async fn a_spawning_run_launched_before_the_last_beat_is_still_newly_placed() {
    let s = MemStore::new().await;
    let run = placed_run(
        &s,
        "C-1",
        RunKind::Work,
        ExecLevel::Local,
        RunState::Spawning,
        Some("vm"),
    )
    .await;
    // the spawn call is still running, so no beat can list it yet
    let started = HashMap::from([(run.id, T0 - 10)]);
    let mut workers = vec![worker(&[])];
    hosts::fill(&mut workers, &[row(Some(T0), None)], &[run], &started);
    assert_eq!((workers[0].live, workers[0].placed_since_beat), (1, 1));
}

#[test]
fn without_a_coordinator_every_configured_worker_has_never_connected() {
    let cfgs: Vec<HostCfg> = [
        "name='vm'\nrex='vm'\nrole='worker'",
        "name='builder'\nrex='builder'",
    ]
    .iter()
    .map(|t| toml::from_str(t).unwrap())
    .collect();
    let workers = hosts::unlinked(&cfgs);
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].cfg.name, "vm");
    assert_eq!(workers[0].state, HostState::Never);
    assert_eq!(workers[0].beat, None);
}

#[tokio::test]
async fn view_lists_every_worker_host() {
    let cfgs: Vec<HostCfg> = [
        "name='vm'\nrex='vm'\nrole='worker'\nmax_runs=3",
        "name='box'\nrex='box'\nrole='worker'",
        "name='builder'\nrex='builder'",
    ]
    .iter()
    .map(|t| toml::from_str(t).unwrap())
    .collect();
    let mut r = row(Some(T0), Some("unlocked"));
    r.state = "up".into();
    r.version = Some("0.6.0".into());
    r.beat = Some(serde_json::to_string(&worker(&[]).beat.unwrap()).unwrap());
    let mut claimed = r.clone();
    claimed.strand_notified_at = Some(T0);
    let seen = hosts::views(&cfgs, &[claimed], &[], T0 + 7);
    assert_eq!(seen[0].strand_notified_at, Some(T0));
    let views = hosts::views(&cfgs, &[r], &[], T0 + 7);
    assert_eq!(views.len(), 2);
    let vm = &views[0];
    assert_eq!((vm.name.as_str(), vm.state.as_str()), ("vm", "up"));
    assert_eq!((vm.runs, vm.max_runs, vm.last_beat_age_s), (0, 3, Some(7)));
    assert_eq!(vm.free_gb, Some(64.0));
    assert_eq!(vm.disk_free_gb, Some(100.0));
    assert_eq!(vm.op.as_deref(), Some("unlocked"));
    assert_eq!(vm.runtimes, ["claude"]);
    assert_eq!(vm.link, Some((1, 0)));
    let never = &views[1];
    assert_eq!((vm.open_runs, never.open_runs), (0, 0));
    assert_eq!(
        (never.name.as_str(), never.state.as_str()),
        ("box", "never")
    );
    assert_eq!(never.last_beat_age_s, None);
}

fn rex_host(dir: &std::path::Path) -> RemoteHost {
    let cfg: HostCfg = toml::from_str(&format!(
        "name='vm'\nrex='vm'\ntmp='{}'",
        dir.to_str().unwrap()
    ))
    .unwrap();
    let rex = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
    // SAFETY: nextest runs each test in its own process, before any other thread reads env.
    unsafe { std::env::set_var("FAKE_REX_DIR", dir.join("rex")) };
    // the machine running the tests may set it itself
    // SAFETY: as above.
    unsafe { std::env::remove_var("MISE_DISABLE_TOOLS") };
    RemoteHost::new(&cfg, &rex)
}

#[tokio::test]
async fn control_returns_the_exit_code_and_output_and_keeps_the_fleet_tool() {
    let dir = tempfile::tempdir().unwrap();
    let host = rex_host(dir.path());
    let (code, out) = host
        .control(
            &["sh", "-c", "echo \"d=${MISE_DISABLE_TOOLS:-none}\"; exit 3"],
            Duration::from_secs(20),
        )
        .await
        .unwrap();
    assert_eq!(code, 3);
    assert!(out.contains("d=none"), "{out}");
    // an unreachable host is an error
    std::fs::write(dir.path().join("rex/hosts/vm/down"), "").unwrap();
    assert!(
        host.control(&["true"], Duration::from_secs(20))
            .await
            .is_err()
    );
}

#[test]
fn only_a_placed_run_on_a_host_that_is_not_up_has_a_host_state() {
    let run = |placed: Option<&str>| {
        serde_json::from_value::<fleet_orchestrator::protocol::RunView>(serde_json::json!({
            "id": 1, "project": "p", "ticket": "T", "kind": "work", "attempt": 1,
            "state": "running", "exec": "local", "runtime": "claude", "launch_n": 1,
            "run_dir": "/r", "updated_at": 1, "placed_on": placed,
        }))
        .unwrap()
    };
    let mut vm = worker(&[]);
    vm.state = HostState::Down;
    let mut vm2 = worker(&[]);
    vm2.cfg.name = "vm2".into();
    vm2.state = HostState::Up;
    let name = vm.cfg.name.clone();
    let mut views = vec![
        run(Some(&name)),
        run(Some("vm2")),
        run(None),
        run(Some("gone")),
    ];
    fleet_orchestrator::hosts::fill_host_state(&mut views, &[vm, vm2]);
    let got: Vec<_> = views.iter().map(|v| v.host_state.as_deref()).collect();
    // "gone" is not in the config
    assert_eq!(got, [Some("down"), None, None, Some("unknown")]);
}

#[tokio::test]
async fn view_counts_the_open_runs_of_a_host_whatever_their_state() {
    let cfg: HostCfg = toml::from_str("name='vm'\nrex='vm'\nrole='worker'").unwrap();
    let store = MemStore::new().await;
    let mut open = Vec::new();
    for (ticket, host, state) in [
        ("A-1", "vm", RunState::Running),
        ("A-2", "vm", RunState::Blocked),
        ("A-3", "vm", RunState::Review),
        ("A-4", "box", RunState::Running),
    ] {
        let (kind, exec) = (RunKind::Work, ExecLevel::Local);
        open.push(placed_run(&store, ticket, kind, exec, state, Some(host)).await);
    }
    let views = hosts::views(&[cfg], &[], &open, T0);
    assert_eq!(views[0].open_runs, 3);
}

#[test]
fn ls_text_names_the_host_of_a_placed_run_as_clean_text() {
    let view = |placed: Option<&str>, state: Option<&str>, question: Option<&str>| {
        serde_json::from_value::<fleet_orchestrator::protocol::RunView>(serde_json::json!({
            "id": 1, "project": "demo", "ticket": "T-1", "kind": "work", "attempt": 1,
            "state": "running", "exec": "local", "runtime": "claude", "launch_n": 1,
            "run_dir": "/r", "updated_at": 1, "placed_on": placed, "host_state": state,
            "question": question,
        }))
        .unwrap()
    };
    let mut views = [
        view(Some("vm"), Some("down"), Some("which port?")),
        view(Some("v\u{1b}m"), None, None),
        view(None, None, Some("why?")),
    ];
    hosts::mark_hosts(&mut views);
    assert_eq!(
        views[0].waiting_reason.as_deref(),
        Some("@vm host vm down which port?")
    );
    assert_eq!(views[1].waiting_reason.as_deref(), Some("@vm"));
    assert_eq!(views[2].waiting_reason, None);
}
