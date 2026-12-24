//! Two real `fleetd` processes, hub and worker host, over a loopback link (M6a Task 14).

mod support;

use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::auth::{LinkKey, Role};
use fleet_orchestrator::link::conn::{
    Caps, HostKeys, Inbound, KnownHost, accept, listen, run_conn,
};
use fleet_orchestrator::link::tailnet::Tailnet;
use fleet_orchestrator::link::wire::{LaunchRef, SpawnSpec};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::rpc::client::Client;
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    EventFilter, ImportedLaunch, LaunchRow, NewRun, Outcome, RunFilter, Store, Tokens, Verdict,
};
use serde_json::{Value, json};

use support::TestEnv;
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

/// The launches and outcomes of the stopped hub, by run.
fn booked(pair: &TestPair) -> (Vec<LaunchRow>, Vec<Outcome>) {
    rt().block_on(async {
        let s = hub_store(pair).await;
        let mut runs = s.list_runs(RunFilter::default()).await.expect("runs");
        runs.sort_by_key(|r| r.id);
        let (mut launches, mut outcomes) = (Vec::new(), Vec::new());
        for r in &runs {
            launches.extend(s.list_launches(r.id).await.expect("launches"));
            outcomes.extend(s.list_outcomes(r.id).await.expect("outcomes"));
        }
        (launches, outcomes)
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
    wait_for("the wrong key refused", || pair.refusals("wrong key") >= 2);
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
    let before = pair.refusals("wrong key");
    pair.start_vm();
    wait_for("the old key refused", || {
        pair.refusals("wrong key") > before
    });
    // fleetd answers the probe and has no link: stale, never up
    let mut row = Value::Null;
    wait_for("the probe's answer", || {
        row = pair.vm_row();
        row["detail"] == "fleetd answers, link is down"
    });
    assert_eq!(row["state"], "stale", "{row}");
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
    let project = side_project(&pair);
    let worker = placed_worker(&pair, &project);
    let run_dirs = [hub_run_dir(&pair, &project), worker.run_dir.clone()];
    for dir in &run_dirs {
        assert!(dir.join("brief.md").is_file(), "{dir:?}");
    }
    vm_gone(&mut pair);
    pair.vm_key(KEY_WRONG);
    pair.start_vm();
    wait_for("the wrong key refused", || pair.refusals("wrong key") >= 1);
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
    for (planted, key) in [
        (dirs[0].join("state/planted/deep.bin"), KEY_A),
        (dirs[1].join("state/planted/deep.bin"), KEY_B),
        (run_dirs[0].join("deep.bin"), KEY_A),
        (run_dirs[1].join("deep.bin"), KEY_B),
    ] {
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

// Placed runs: a hub project that requires the vm, a worker driven by hand in the vm's tab.

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("git");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "git {args:?}: {err}");
}

/// A project on the hub with a ticket `T-1`, whose origin on the fake GitHub the vm can clone.
fn project(pair: &TestPair, name: &str, requires: &str) -> PathBuf {
    let dir = pair.hub.temp.path().join(name);
    std::fs::create_dir_all(dir.join(".fleet/tickets")).expect("project");
    std::fs::write(
        dir.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n",
    )
    .expect("ticket");
    std::fs::write(dir.join(".fleet.toml"), format!("[requires]\n{requires}\n")).expect("toml");
    git(&dir, &["init", "-q"]);
    git(&dir, &["add", "-A"]);
    git(&dir, &["commit", "-qm", "start"]);
    let bare = pair.vm.temp.path().join(format!("remotes/acme/{name}.git"));
    std::fs::create_dir_all(&bare).expect("bare");
    git(&bare, &["init", "-q", "--bare"]);
    git(&dir, &["push", "-q", bare.to_str().expect("utf8"), "main"]);
    let url = format!("https://github.com/acme/{name}.git");
    git(&dir, &["remote", "add", "origin", &url]);
    // a host offers the runtimes it finds on its PATH
    support::script(&pair.vm.temp.path().join("bin/claude"), "exit 0\n");
    // the vm's `gh` clones from those repositories and does nothing else
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    support::script(
        &pair.vm.temp.path().join("bin/gh"),
        &format!(
            "[ \"$1 $2\" = \"repo clone\" ] && exec '{fixtures}/host-fakes/gh' \"$@\"\nexit 1\n"
        ),
    );
    dir
}

fn side_project(pair: &TestPair) -> PathBuf {
    project(pair, "side-app", "hosts = [\"vm\"]")
}

fn spawn(pair: &TestPair, project: &Path) {
    let args = ["spawn", "T-1", "--worktree", "fleet/T-1", "--base", "main"];
    let out = pair.hub_cli_in(project, &args);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "spawn: {err}\n{}", pair.hub_log());
}

/// The `window new` calls of one side's own Rex.
fn windows(env: &TestEnv) -> Vec<String> {
    read(&env.temp.path().join("rexdir/calls.log"))
        .lines()
        .filter(|l| l.contains("window new") && !l.starts_with("-S "))
        .map(str::to_owned)
        .collect()
}

/// The names of the tabs that are still open on one side.
fn tabs(env: &TestEnv) -> Vec<String> {
    let Ok(dir) = std::fs::read_dir(env.temp.path().join("rexdir/alive")) else {
        return Vec::new();
    };
    let mut names: Vec<String> = dir
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The agent in a tab of the vm: what its environment gives it.
struct Worker {
    env: Vec<(String, String)>,
    session: String,
    run_dir: PathBuf,
}

/// Wait for the `n`th tab of the vm and be the agent in it.
fn worker(pair: &TestPair, n: usize) -> Worker {
    wait_for(&format!("tab {n} on the vm"), || {
        windows(&pair.vm).len() >= n
    });
    let call = windows(&pair.vm)[n - 1].clone();
    let toks: Vec<&str> = call.split_whitespace().collect();
    let env: Vec<(String, String)> = toks
        .windows(2)
        .filter(|w| w[0] == "--env")
        .filter_map(|w| w[1].split_once('='))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let session = toks
        .windows(2)
        .find(|w| w[0] == "--session-id")
        .map(|w| w[1].to_owned())
        .unwrap_or_else(|| panic!("no session id: {call}"));
    let run_dir = env
        .iter()
        .find(|(k, _)| k == "FLEET_RUN")
        .map(|(_, v)| PathBuf::from(v))
        .unwrap_or_else(|| panic!("no FLEET_RUN: {call}"));
    Worker {
        env,
        session,
        run_dir,
    }
}

impl Worker {
    /// `fleet args` as typed in the tab; tried until it succeeds (see [`TestPair::hub_ok`]).
    fn fleet(&self, pair: &TestPair, args: &[&str]) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let mut c = pair.vm.fleet(args);
            c.current_dir(pair.vm.temp.path());
            c.envs(TestPair::extra(&pair.vm));
            c.envs(self.env.iter().cloned());
            let o = c.output().expect("run fleet");
            if o.status.success() {
                return;
            }
            let err = String::from_utf8_lossy(&o.stderr);
            assert!(Instant::now() < deadline, "fleet {args:?} failed: {err}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The agent's transcript, which the tokens are read from.
    fn used(&self, pair: &TestPair, input: u64, output: u64) {
        let dir = pair.vm.temp.path().join("claude/projects/-demo");
        std::fs::create_dir_all(&dir).expect("transcripts");
        let line = json!({"message": {"id": "m1", "usage": {
            "input_tokens": input, "output_tokens": output}}});
        std::fs::write(
            dir.join(format!("{}.jsonl", self.session)),
            format!("{line}\n"),
        )
        .expect("transcript");
    }
}

/// Wait until the hub knows the vm can run a worker. The hub places by the last beat: a run
/// queued before it goes elsewhere or waits for the next queue tick.
fn wait_offered(pair: &TestPair) {
    wait_for("a beat that offers claude with op unlocked", || {
        let row = pair.vm_row();
        row["runtimes"] == json!(["claude"]) && row["op"] == "unlocked"
    });
}

/// Spawn `T-1` of `project` and wait until it runs in a tab of the vm.
fn placed_worker(pair: &TestPair, project: &Path) -> Worker {
    wait_offered(pair);
    spawn(pair, project);
    worker(pair, 1)
}

/// The hub's run dir of `T-1`.
fn hub_run_dir(pair: &TestPair, project: &Path) -> PathBuf {
    let out = pair.hub_cli_in(project, &["dir", "T-1"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "dir: {err}");
    PathBuf::from(String::from_utf8_lossy(&out.stdout).trim())
}

/// How many of the hub's events hold `text`.
fn told(events: &[String], text: &str) -> usize {
    events.iter().filter(|e| e.contains(text)).count()
}

/// Wait until the hub's event feed holds `text`.
fn wait_event(pair: &TestPair, project: &Path, text: &str) {
    wait_for(&format!("the event {text}"), || {
        let out = pair.hub_cli_in(project, &["events", "--all", "--last", "500"]);
        String::from_utf8_lossy(&out.stdout).contains(text)
    });
}

#[test]
fn side_ticket_end_to_end() {
    let mut pair = linked();
    let project = side_project(&pair);
    let work = placed_worker(&pair, &project);
    work.used(&pair, 1234, 567);
    let report = "the thing is fixed: marker-7f3a\n\n- `cargo test`: 3 passed\n";
    std::fs::write(work.run_dir.join("report.md"), report).expect("report");
    work.fleet(&pair, &["set", "review", "ready for review"]);

    // the tick is an hour here: `fleet drain` is the queue pass it would make
    wait_for("the reviewer's tab", || {
        pair.hub_cli_in(&project, &["drain"]);
        windows(&pair.vm).len() >= 2
    });
    let reviewer = worker(&pair, 2);
    assert_ne!(reviewer.run_dir, work.run_dir);
    reviewer.used(&pair, 4321, 765);
    let verdict = "# Review\n\n- `cargo test`: 3 passed\n";
    std::fs::write(reviewer.run_dir.join("report.md"), verdict).expect("review report");
    reviewer.fleet(&pair, &["set", "done", "--verdict", "pass", "looks right"]);
    wait_event(&pair, &project, "looks right");

    let run_dir = hub_run_dir(&pair, &project);
    assert!(run_dir.starts_with(pair.hub.temp.path()), "{run_dir:?}");
    assert_eq!(read(&run_dir.join("report.md")), report);

    let out = pair.hub_cli_in(&project, &["close", "T-1", "--verdict", "pass"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "close: {err}");
    wait_for("the vm's tabs to close", || tabs(&pair.vm).is_empty());
    // the vm closes the reviewer's tab before it answers with the tokens
    wait_for("the reviewer's tokens on the hub", || {
        let out = pair.hub_cli_in(&project, &["stats", "--json"]);
        let rows: Value = serde_json::from_slice(&out.stdout).unwrap_or_default();
        rows.as_array()
            .is_some_and(|a| a.iter().any(|g| g["tokens"] == 4321 + 765))
    });

    let out = pair.hub_cli_in(&project, &["review", "ls", "--all"]);
    let queue = String::from_utf8_lossy(&out.stdout);
    let items = queue.lines().filter(|l| l.contains("side-app")).count();
    assert_eq!(items, 1, "{queue}");

    vm_gone(&mut pair);
    pair.stop_hub();
    let (launches, outcomes) = booked(&pair);
    assert_eq!(launches.len(), 2, "{launches:#?}");
    for l in &launches {
        assert!(l.ended_at.is_some(), "open: {launches:#?}");
    }
    // the work run first, then its reviewer
    let used = |input, output| {
        Some(Tokens {
            input,
            output,
            ..Tokens::default()
        })
    };
    let want = [used(1234, 567), used(4321, 765)];
    let got: Vec<_> = launches.iter().map(|l| l.tokens).collect();
    assert_eq!(got, want, "{launches:#?}");
    let got: Vec<_> = outcomes.iter().map(|o| o.tokens).collect();
    assert_eq!(got, want, "{outcomes:#?}");
    assert!(windows(&pair.hub).is_empty(), "{:?}", windows(&pair.hub));
}

#[test]
fn work_project_never_lands() {
    let mut pair = linked();
    let project = project(
        &pair,
        "work-app",
        "hosts = [\"vm\", \"mac\"]\nnot_hosts = [\"vm\"]",
    );
    // only `not_hosts` keeps the run off a vm the hub would pick
    wait_offered(&pair);
    spawn(&pair, &project);
    wait_for("the hub's own tab", || windows(&pair.hub).len() == 1);
    assert!(windows(&pair.vm).is_empty(), "{:?}", windows(&pair.vm));
    let dir = hub_run_dir(&pair, &project);
    assert!(dir.starts_with(pair.hub.temp.path()), "{dir:?}");

    // a hub that asks anyway, with the right key: the vm refuses by itself
    pair.stop_hub();
    let answer = spawn_as_hub(&pair, "work-app");
    let why = answer.expect_err("the vm refuses").to_string();
    assert!(
        why.contains("refused: vm does not accept work-app"),
        "{why}"
    );

    pair.kill_vm();
    let vm = pair.vm.temp.path();
    assert!(windows(&pair.vm).is_empty(), "{:?}", windows(&pair.vm));
    assert!(tabs(&pair.vm).is_empty(), "{:?}", tabs(&pair.vm));
    assert!(!vm.join("work").exists(), "nothing is cloned");
    let runs = std::fs::read_dir(pair.vm.paths().state_dir.join("runs"))
        .map(|d| d.count())
        .unwrap_or(0);
    assert_eq!(runs, 0);
    rt().block_on(async {
        let store = TursoStore::open(&pair.vm.paths().db_path, Arc::new(SystemClock))
            .await
            .expect("vm store");
        let runs = store.list_runs(RunFilter::default()).await.expect("runs");
        assert!(runs.is_empty(), "{runs:?}");
    });
}

/// The tailnet the test hub sees: whoever connects is the vm.
struct FakeNet;

#[async_trait]
impl Tailnet for FakeNet {
    async fn ips(&self) -> fleet_orchestrator::Result<Vec<IpAddr>> {
        Ok(vec!["100.64.0.1".parse().expect("ip")])
    }
    async fn whois(&self, _peer: SocketAddr) -> fleet_orchestrator::Result<String> {
        Ok("vm.example.ts.net.".into())
    }
}

struct VmKeys;

#[async_trait]
impl HostKeys for VmKeys {
    async fn get(&self, host: &str) -> fleet_orchestrator::Result<Option<KnownHost>> {
        Ok((host == "vm").then(|| KnownHost {
            name: "vm".into(),
            tailnet: "vm.example.ts.net".into(),
            keys: vec![LinkKey::from_secret(KEY_A).expect("key")],
        }))
    }
}

/// Welcomes the vm and takes whatever else it says.
struct Welcome;

#[async_trait]
impl Inbound for Welcome {
    async fn on(
        &self,
        _host: &str,
        method: &str,
        _params: Value,
    ) -> fleet_orchestrator::Result<Value> {
        Ok(match method {
            "host.hello" => json!({"skewed": false, "stop": []}),
            _ => Value::Null,
        })
    }
}

/// Be the hub for the running vm and ask it to spawn a run of `project`.
fn spawn_as_hub(pair: &TestPair, project: &str) -> fleet_orchestrator::Result<Value> {
    // SAFETY: nextest runs each test in its own process, and no other thread reads env here.
    unsafe { std::env::set_var("FLEET_TEST_LINK_LOOPBACK", "1") };
    let spec = SpawnSpec {
        at: LaunchRef {
            run: 1,
            launch_id: "00000000-0000-4000-8000-000000000101".into(),
            launch_n: 1,
        },
        project: project.into(),
        ticket: "T-1".into(),
        title: "Fix the thing".into(),
        kind: RunKind::Work,
        repo: format!("acme/{project}"),
        worktree: Some(WorktreeReq {
            branch: "fleet/T-1".into(),
            base: Some("main".into()),
        }),
        reuse_run: None,
        review_sha: None,
        brief: "do it".into(),
        inbox: String::new(),
        goal: None,
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        account: None,
        rounds: None,
        guard: GuardSpec::default(),
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let wait = Duration::from_secs(60);
        let listener = listen(Some("127.0.0.1"), pair.port, &FakeNet)
            .await
            .expect("listen on the hub's port");
        let (sock, _) = tokio::time::timeout(wait, listener.accept())
            .await
            .expect("the vm dials")
            .expect("accept");
        let (host, framed) = accept(sock, &VmKeys, &FakeNet).await.expect("handshake");
        let vm = run_conn(
            framed,
            host,
            Role::Coordinator,
            Arc::new(Welcome),
            Caps::default(),
        );
        let params = serde_json::to_value(&spec).expect("spec");
        vm.request("host.spawn", params, wait).await
    })
}

#[test]
fn hub_restart_replays_once_in_order() {
    let mut pair = linked();
    let project = side_project(&pair);
    let work = placed_worker(&pair, &project);
    work.fleet(&pair, &["ask", "signal-before-end"]);
    wait_event(&pair, &project, "signal-before-end");

    pair.kill_hub();
    let texts: Vec<String> = (0..10).map(|i| format!("signal-{i}-end")).collect();
    for text in &texts {
        work.fleet(&pair, &["ask", text]);
    }
    pair.start_hub();
    pair.wait_vm("up");
    wait_event(&pair, &project, &texts[9]);
    more_beats(&pair);

    vm_gone(&mut pair);
    pair.stop_hub();
    let [_, _, _, events] = dump(&pair);
    assert_once_in_order(&events, &texts);
}

/// Every one of `texts` is in exactly one event, and the events are in the order of `texts`.
fn assert_once_in_order(events: &[String], texts: &[String]) {
    let at: Vec<usize> = texts
        .iter()
        .map(|t| {
            assert_eq!(told(events, t), 1, "{t}: {events:#?}");
            events
                .iter()
                .position(|e| e.contains(t.as_str()))
                .expect("told")
        })
        .collect();
    assert!(at.is_sorted(), "{at:?}: {events:#?}");
}

#[test]
fn placed_worker_survives_a_skewed_host() {
    let mut pair = linked();
    let project = side_project(&pair);
    let work = placed_worker(&pair, &project);
    work.fleet(&pair, &["ask", "signal-before-end"]);
    wait_event(&pair, &project, "signal-before-end");
    let tab = tabs(&pair.vm);
    assert_eq!(tab.len(), 1, "{tab:?}");
    let window = window_id(&pair, &project);

    pair.kill_vm();
    pair.start_vm_with(&[("FLEET_TEST_LINK_VERSION", "0.9")]);
    pair.wait_vm("skewed");
    let texts: Vec<String> = (0..3).map(|i| format!("signal-skewed-{i}-end")).collect();
    for text in &texts {
        work.fleet(&pair, &["ask", text]);
    }
    more_beats(&pair);
    assert_eq!(tabs(&pair.vm), tab);
    // held on the vm until it speaks the hub's version again
    let out = pair.hub_cli_in(&project, &["events", "--all", "--last", "500"]);
    let feed = String::from_utf8_lossy(&out.stdout);
    assert!(feed.contains("signal-before-end"), "{feed}");
    assert!(!feed.contains("signal-skewed-"), "{feed}");

    pair.kill_vm();
    pair.start_vm();
    pair.wait_vm("up");
    wait_event(&pair, &project, &texts[2]);
    more_beats(&pair);
    assert_eq!(window_id(&pair, &project), window);
    assert_eq!(tabs(&pair.vm), tab);
    assert_eq!(windows(&pair.vm).len(), 1, "{:?}", windows(&pair.vm));

    vm_gone(&mut pair);
    pair.stop_hub();
    let [_, _, _, events] = dump(&pair);
    assert_once_in_order(&events, &texts);
}

/// The host dies with a worker on it, the run moves to the hub, and the host comes back: its
/// worker is stopped and the one on the hub goes on.
#[test]
fn host_killed_then_moved_then_back() {
    let mut pair = linked();
    let project = project(&pair, "side-app", "hosts = [\"vm\", \"mac\"]");
    support::script(&pair.hub.temp.path().join("bin/claude"), "exit 0\n");
    wait_offered(&pair);
    let args = ["spawn", "T-1", "--worktree", "fleet/T-1", "--base", "main"];
    let args = [&args[..], &["--host", "vm"]].concat();
    let out = pair.hub_cli_in(&project, &args);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "spawn: {err}\n{}", pair.hub_log());
    let work = worker(&pair, 1);
    work.fleet(&pair, &["ask", "signal-before-end"]);
    wait_event(&pair, &project, "signal-before-end");
    let old = tabs(&pair.vm);
    assert_eq!(old.len(), 1, "{old:?}");

    // the worker pushed its branch; from here on the hub's git reads that remote from disk
    let bare = pair.vm.temp.path().join("remotes/acme/side-app.git");
    let bare = bare.to_str().expect("utf8");
    git(&project, &["push", "-q", bare, "main:refs/heads/fleet/T-1"]);
    let url = "https://github.com/acme/side-app.git";
    git(&project, &["config", &format!("url.{bare}.insteadOf"), url]);

    vm_gone(&mut pair);
    let args = ["relaunch", "T-1", "--host", "mac", "--replace"];
    let out = pair.hub_cli_in(&project, &args);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "relaunch: {err}\n{}", pair.hub_log());
    wait_for("the tab on the hub", || tabs(&pair.hub).len() == 1);
    let new = tabs(&pair.hub);
    assert_eq!(tabs(&pair.vm), old, "nothing can stop it yet");
    wait_event(&pair, &project, "not confirmed stopped");

    pair.start_vm();
    pair.wait_vm("up");
    wait_for("the old worker to stop", || tabs(&pair.vm).is_empty());
    more_beats(&pair);
    assert_eq!(tabs(&pair.hub), new);
    assert_eq!(windows(&pair.hub).len(), 1, "{:?}", windows(&pair.hub));
    assert_eq!(windows(&pair.vm).len(), 1, "{:?}", windows(&pair.vm));

    vm_gone(&mut pair);
    pair.stop_hub();
    let (launches, _) = booked(&pair);
    let open: Vec<_> = launches.iter().filter(|l| l.ended_at.is_none()).collect();
    assert_eq!((launches.len(), open.len()), (2, 1), "{launches:#?}");
    assert_eq!(open[0].host, None, "{launches:#?}");
}

/// The window of `T-1`'s run as the hub lists it.
fn window_id(pair: &TestPair, project: &Path) -> String {
    let out = pair.hub_cli_in(project, &["ls", "--json"]);
    let text = String::from_utf8_lossy(&out.stdout);
    let rows: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"));
    let row = rows
        .as_array()
        .and_then(|a| a.iter().find(|r| r["ticket"] == "T-1"));
    let id = row.and_then(|r| r["window_id"].as_str());
    id.unwrap_or_else(|| panic!("no window: {text}")).to_owned()
}
