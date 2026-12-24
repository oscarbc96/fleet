//! Two real `fleetd` processes, hub and worker host, over a loopback link (M6a Task 14).

mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::rpc::client::Client;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{EventFilter, ImportedLaunch, NewRun, RunFilter, Store, Verdict};
use serde_json::{Value, json};

use support::test_pair::{KEY_A, KEY_B, KEY_WRONG, TestPair, read, wait_for};

/// Both daemons up and the host `up`.
fn linked() -> TestPair {
    let mut pair = TestPair::new();
    pair.start_hub();
    pair.start_vm();
    pair.wait_vm("up");
    pair
}

/// Kill the vm and wait until the hub says `down`: from then on nothing about it changes.
fn vm_gone(pair: &mut TestPair) {
    pair.kill_vm();
    pair.wait_vm("down");
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

/// The hub's store, opened by this process. The hub daemon must be stopped.
async fn hub_store(pair: &TestPair) -> TursoStore {
    TursoStore::open(&pair.hub.paths().db_path, Arc::new(SystemClock))
        .await
        .expect("open the hub db")
}

/// `runs`, `launches`, `hosts` and `events` of the stopped hub.
fn dump(pair: &TestPair) -> [Vec<String>; 4] {
    rt().block_on(async {
        let s = hub_store(pair).await;
        let runs = s.list_runs(RunFilter::default()).await.expect("runs");
        let mut launches = Vec::new();
        for r in &runs {
            for l in s.list_launches(r.id).await.expect("launches") {
                launches.push(format!("{l:?}"));
            }
        }
        let hosts = s.list_hosts().await.expect("hosts");
        let events = s
            .events_after(0, EventFilter::default(), 10_000)
            .await
            .expect("events");
        [
            runs.iter().map(|r| format!("{r:?}")).collect(),
            launches,
            hosts.iter().map(|h| format!("{h:?}")).collect(),
            events.iter().map(|e| format!("{e:?}")).collect(),
        ]
    })
}

/// A closed run with a launch in the stopped hub's store, so that a dump has all four tables.
fn seed_closed_run(pair: &TestPair) {
    seed_run(pair, RunState::Closed);
}

/// A run with one launch, `seeded-launch`.
fn seed_run(pair: &TestPair, state: RunState) {
    let dir = pair.hub.temp.path().join("state/runs/side-app/T-1/work-1");
    std::fs::create_dir_all(&dir).expect("run dir");
    rt().block_on(async {
        let s = hub_store(pair).await;
        s.insert_imported_run(
            NewRun {
                requires: Vec::new(),
                project: "side-app".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: Some("claude".into()),
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: dir,
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            },
            state,
            None,
            Some(ImportedLaunch {
                id: "seeded-launch".into(),
                window_id: None,
                block_id: None,
                started_at: Some(1),
                messages: 0,
                oc_base: None,
                runtime: None,
                model: None,
            }),
        )
        .await
        .expect("seed run");
    });
}

#[test]
fn pair_links_up() {
    let mut pair = linked();
    let row = pair.vm_row();
    assert_eq!(row["version"], env!("CARGO_PKG_VERSION"), "{row}");

    pair.kill_vm();
    pair.wait_vm("stale");
    pair.wait_vm("down");

    pair.start_vm();
    pair.wait_vm("up");
}

/// The hub died inside a move to `vm`: the launch here had ended, the next one was not made yet.
#[test]
fn a_move_cut_short_fails_when_the_hub_starts() {
    let mut pair = TestPair::new();
    seed_run(&pair, RunState::Running);
    rt().block_on(async {
        let s = hub_store(&pair).await;
        let run = s.list_runs(RunFilter::default()).await.expect("runs")[0].id;
        s.end_launch("seeded-launch", Verdict::Relaunched, None)
            .await
            .expect("end the launch");
        assert!(s.place_run(run, Some("vm")).await.expect("place"));
    });
    // vm stays down; the second start has nothing more to say
    for start in 1..=2 {
        pair.start_hub();
        pair.stop_hub();
        let [runs, launches, _, events] = dump(&pair);
        assert!(runs[0].contains("state: Failed"), "start {start}: {runs:?}");
        assert_eq!(launches.len(), 1, "start {start}: {launches:?}");
        let told: Vec<_> = events
            .iter()
            .filter(|e| e.contains("NEEDS_OWNER") || e.contains("NeedsOwner"))
            .collect();
        assert_eq!(told.len(), 1, "start {start}: {told:?}");
        assert!(told[0].contains("fleet relaunch T-1 --host vm"), "{told:?}");
    }
}

#[test]
fn bad_peers_change_nothing() {
    let mut pair = linked();
    vm_gone(&mut pair);
    // a bad peer's fleetd runs, and an answered probe would say so: that is not what is tested
    std::fs::write(pair.hub.temp.path().join("probe-off"), "").expect("probe off");
    pair.stop_hub();
    seed_closed_run(&pair);
    let before = dump(&pair);
    assert!(before.iter().all(|t| !t.is_empty()), "{before:?}");
    pair.start_hub();

    pair.vm_key(KEY_WRONG);
    pair.start_vm();
    // twice: the peer retries and is refused each time
    wait_for("the wrong key refused", || pair.refusals("") >= 2);
    pair.kill_vm();
    assert_eq!(pair.refusals("wrong tailnet peer"), 0, "{}", pair.hub_log());

    pair.vm_key(KEY_A);
    pair.peer_is("other.example.ts.net.");
    pair.start_vm();
    wait_for("the wrong node refused", || {
        pair.refusals("wrong tailnet peer") >= 2
    });
    pair.kill_vm();

    assert_eq!(pair.vm_row()["state"], "down");
    pair.stop_hub();
    assert_eq!(dump(&pair), before);
}

/// When the hub last heard the vm, in the hub's seconds.
fn heard_at(pair: &TestPair) -> Option<u64> {
    let now = std::time::UNIX_EPOCH.elapsed().expect("clock").as_secs();
    pair.vm_row()["last_beat_age_s"]
        .as_u64()
        .map(|age| now - age)
}

/// Wait until the host has beaten for a while longer.
fn more_beats(pair: &TestPair) {
    let mut first = None;
    wait_for("more beats", || {
        let at = heard_at(pair);
        first = first.or(at);
        matches!((first, at), (Some(first), Some(at)) if at >= first + 4)
    });
}

fn skew_notices(pair: &TestPair) -> usize {
    read(&pair.hub.temp.path().join("host-calls.log"))
        .lines()
        .filter(|l| l.starts_with("osascript") && l.contains("host_skewed"))
        .count()
}

#[test]
fn skewed_then_upgraded() {
    let mut pair = TestPair::new();
    pair.start_hub();
    pair.start_vm_with(&[("FLEET_TEST_LINK_VERSION", "0.9")]);
    pair.wait_vm("skewed");
    let row = pair.vm_row();
    let detail = row["detail"].as_str().unwrap_or_default();
    assert!(detail.contains("0.9"), "{row}");
    more_beats(&pair);
    // a second hello of the same old version says nothing new
    pair.kill_vm();
    pair.start_vm_with(&[("FLEET_TEST_LINK_VERSION", "0.9")]);
    more_beats(&pair);
    assert_eq!(pair.vm_row()["state"], "skewed");
    assert_eq!(skew_notices(&pair), 1);

    pair.kill_vm();
    pair.start_vm();
    pair.wait_vm("up");
    assert_eq!(skew_notices(&pair), 1);

    pair.stop_hub();
    let [_, _, _, events] = dump(&pair);
    let told = events
        .iter()
        .filter(|e| e.contains("NEEDS_OWNER") && e.contains("host_skewed"))
        .count();
    assert_eq!(told, 1, "{events:#?}");
}

#[test]
fn key_rotation_links_again() {
    let mut pair = linked();

    // the hub has the old and the next key: the vm moves to the next one
    vm_gone(&mut pair);
    pair.vm_key(KEY_B);
    pair.start_vm();
    pair.wait_vm("up");
    assert_eq!(pair.refusals(""), 0, "{}", pair.hub_log());

    // promotion is a config change, read when the hub starts
    vm_gone(&mut pair);
    pair.stop_hub();
    pair.promote_next_key();
    pair.start_hub();
    pair.start_vm();
    pair.wait_vm("up");

    vm_gone(&mut pair);
    pair.vm_key(KEY_A);
    pair.start_vm();
    wait_for("the old key refused", || pair.refusals("") >= 2);
    // fleetd answers the probe and has no link: stale, never up
    wait_for("the probe's answer", || {
        pair.vm_row()["detail"] == "fleetd answers, link is down"
    });
    assert_eq!(pair.vm_row()["state"], "stale");
}

/// Files under `dirs` that hold one of `keys`. The fake vaults (`op/items`) are left out.
fn holding(dirs: &[&Path], keys: &[&str]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut todo: Vec<PathBuf> = dirs.iter().map(|d| d.to_path_buf()).collect();
    while let Some(path) = todo.pop() {
        let kind = std::fs::symlink_metadata(&path)
            .expect("metadata")
            .file_type();
        if kind.is_dir() {
            if path.ends_with("op/items") {
                continue;
            }
            for entry in std::fs::read_dir(&path).expect("read dir") {
                todo.push(entry.expect("entry").path());
            }
        } else if kind.is_file() {
            let bytes = std::fs::read(&path).expect("read file");
            if keys
                .iter()
                .any(|k| bytes.windows(k.len()).any(|w| w == k.as_bytes()))
            {
                found.push(path);
            }
        }
    }
    found
}

#[test]
fn no_secret_on_disk() {
    // every way a key can meet the daemons: linked, refused, skewed, rotated
    let mut pair = linked();
    pair.hub_cli(&["hosts", "doctor", "vm"]);
    vm_gone(&mut pair);
    pair.vm_key(KEY_WRONG);
    pair.start_vm();
    wait_for("the wrong key refused", || pair.refusals("") >= 1);
    pair.kill_vm();
    pair.vm_key(KEY_A);
    pair.peer_is("other.example.ts.net.");
    pair.start_vm();
    wait_for("the wrong node refused", || {
        pair.refusals("wrong tailnet peer") >= 1
    });
    pair.kill_vm();
    pair.peer_is("vm.example.ts.net.");
    pair.start_vm_with(&[("FLEET_TEST_LINK_VERSION", "0.9")]);
    pair.wait_vm("skewed");
    pair.kill_vm();
    pair.vm_key(KEY_B);
    pair.start_vm();
    pair.wait_vm("up");
    pair.kill_vm();
    pair.stop_hub();

    let dirs = [pair.hub.temp.path(), pair.vm.temp.path()];
    let keys = [KEY_A, KEY_B, KEY_WRONG];
    for db in [pair.hub.paths().db_path, pair.vm.paths().db_path] {
        assert!(db.is_file(), "{db:?}");
    }
    for log in ["state/fleetd.log", "op/calls.log"] {
        for dir in dirs {
            assert!(!read(&dir.join(log)).is_empty(), "{log}");
        }
    }
    assert_eq!(holding(&dirs, &keys), Vec::<PathBuf>::new());

    // the search finds a key that is there, in a binary file below both kinds of dir
    for (dir, key) in [(dirs[0], KEY_A), (dirs[1], KEY_B)] {
        let planted = dir.join("state/planted/deep.bin");
        std::fs::create_dir_all(planted.parent().expect("parent")).expect("planted dir");
        std::fs::write(&planted, [&[0, 0xff], key.as_bytes(), &[0]].concat()).expect("plant");
        assert_eq!(holding(&dirs, &keys), vec![planted.clone()]);
        std::fs::remove_file(planted).expect("unplant");
    }
}

/// The hub's daemon samples every configured host over Rex when it starts, worker hosts too, and
/// that opens a session there. Wait for that first round to end.
fn first_sample(pair: &TestPair) {
    wait_for("the hub's first host sample", || {
        // a new connection each time: one that missed its 2 s deadline is not reusable
        Client::connect(&pair.hub.paths())
            .ok()
            .and_then(|mut c| c.call::<_, Value>("capacity", &json!({})).ok())
            .and_then(|r| r["hosts"][0]["state"].as_str().map(|s| s != "unknown"))
            .unwrap_or(false)
    });
}

#[test]
fn hosts_doctor_over_two_daemons() {
    let pair = linked();
    first_sample(&pair);
    let calls = pair.hub.temp.path().join("rexdir/calls.log");
    let opened = || read(&calls).matches("-S vmrex new").count();
    assert_eq!(opened(), 1, "{}", read(&calls));
    // without the sampler's session: does the doctor open one?
    let session = pair
        .hub
        .temp
        .path()
        .join("rexdir/hosts/vmrex/sessions/fleet");
    std::fs::remove_file(session).expect("session");
    // only the vm's `op` is signed in, so an `ok op` line can only be the vm's
    std::fs::write(pair.vm.temp.path().join("op/items/whoami"), "vm").expect("signed in");

    let out = pair.hub_cli(&["hosts", "doctor", "vm"]);
    let text = String::from_utf8_lossy(&out.stdout);
    let (over_rex, by_rpc) = text
        .split_once("as fleetd on vm sees it:\n")
        .unwrap_or_else(|| panic!("no daemon part: {text}"));
    for line in [
        "ok op signed in",
        "ok tailscale connected",
        "ok git installed",
    ] {
        assert!(by_rpc.lines().any(|l| l == line), "{line}: {text}");
    }
    assert!(by_rpc.contains("FAIL gh not authenticated"), "{text}");

    // the CLI's own checks still go over Rex, and only look: they fail without a session
    assert!(!out.status.success(), "{text}");
    assert!(over_rex.contains("no session fleet on vmrex"), "{text}");
    assert_eq!(opened(), 1, "{}", read(&calls));

    let vm_op = read(&pair.vm.temp.path().join("op/calls.log"));
    assert!(vm_op.lines().any(|l| l == "whoami"), "{vm_op}");
    let hub_op = read(&pair.hub.temp.path().join("op/calls.log"));
    assert!(!hub_op.lines().any(|l| l == "whoami"), "{hub_op}");
}

#[test]
fn drain_reaches_placement() {
    let mut pair = linked();
    assert_eq!(pair.vm_row()["draining"], false);
    pair.hub_ok(&["hosts", "drain", "vm"]);
    assert_eq!(pair.vm_row()["draining"], true);

    pair.stop_hub();
    pair.start_hub();
    assert_eq!(pair.vm_row()["draining"], true);
    // beats of the reconnected host keep it
    pair.wait_vm("up");
    more_beats(&pair);
    assert_eq!(pair.vm_row()["draining"], true);

    pair.hub_ok(&["hosts", "undrain", "vm"]);
    assert_eq!(pair.vm_row()["draining"], false);
}
