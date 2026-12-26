//! Standalone parity with v0.5.3 and the upgrade of a v8 database (M6a Task 14).
//!
//! `standalone_parity` compares `tests/golden/standalone_parity.txt` with what this build does.
//! The golden was recorded from a real v0.5.3 build (commit 4d1e1eb) with this same file. Never
//! record it from newer code. An intended change of behaviour is edited into the golden by hand, in
//! the same commit that causes it, with the reason in the commit message. To record it again from
//! 4d1e1eb, run from the repo root (`$VM` is the script that runs a command on a copy of a worktree):
//!
//! ```sh
//! git worktree add --detach ../fleet-parity-4d1e1eb 4d1e1eb
//! cp crates/fleet-orchestrator/tests/parity_standalone.rs \
//!    ../fleet-parity-4d1e1eb/crates/fleet-orchestrator/tests/
//! mkdir -p ../fleet-parity-4d1e1eb/crates/fleet-orchestrator/tests/fixtures
//! cp crates/fleet-orchestrator/tests/fixtures/v8.sql \
//!    ../fleet-parity-4d1e1eb/crates/fleet-orchestrator/tests/fixtures/
//! $VM ../fleet-parity-4d1e1eb 'FLEET_RECORD_GOLDEN=1 cargo test -p fleet-orchestrator \
//!    --test parity_standalone standalone_parity -- --nocapture' > record.log
//! sed -n '/^-----BEGIN GOLDEN-----$/,/^-----END GOLDEN-----$/p' record.log | sed '1d;$d' \
//!    > crates/fleet-orchestrator/tests/golden/standalone_parity.txt
//! git worktree remove --force ../fleet-parity-4d1e1eb
//! ```
//!
//! The `events` part is the daemon's `events` table (`kind`, `ticket`, `judgment`, `payload`, in
//! id order), read after fleetd stopped: `fleet events` ends on a 300 ms silence, so its output
//! depends on timing.
//!
//! Only what differs between runs or builds is normalized, in the whole golden:
//! - the crate version: `$VERSION`
//! - uuids and 40 digit shas: `$IDn`, numbered by first appearance
//! - instants, dates and unix times (also the `ms` of a `state_changed` payload): `$TIME`
//! - the test's temp dir: `$TMP`; the build dir: `$BIN`; the source dir: `$SRC`

mod manage_rig;
mod support;

use std::path::Path;
use std::time::{Duration, Instant};

use manage_rig::{Rig, git, rt};
use serde_json::Value;

const GOLDEN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/golden/standalone_parity.txt"
);

/// `manage_rig`'s environment, but with the logging fake `osascript`, so notifications show.
fn extra(rig: &Rig) -> Vec<(String, String)> {
    rig.extra()
        .into_iter()
        .filter(|(k, _)| k != "FLEET_OSASCRIPT")
        .collect()
}

fn start(rig: &Rig) -> support::Fleetd {
    let mut cmd = rig.env.fleetd_command();
    cmd.envs(extra(rig));
    let child = cmd.spawn().expect("spawn fleetd");
    let socket = rig.env.socket_path();
    // the guard first: a fleetd that never answers is still killed
    let mut d = support::Fleetd { child, socket };
    support::wait_ready(&mut d.child, &d.socket, std::time::Duration::from_secs(20));
    d
}

/// `fleet args` in the repo with `env` on top; stdout. Fails on a non-zero exit.
fn fleet(rig: &Rig, env: &[(String, String)], args: &[&str]) -> String {
    let mut c = rig.env.fleet(args);
    c.current_dir(&rig.repo);
    for (k, v) in extra(rig).iter().chain(env) {
        c.env(k, v);
    }
    let o = c.output().expect("run fleet");
    assert!(
        o.status.success(),
        "fleet {args:?} failed: {}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn rex_calls(rig: &Rig) -> String {
    read(&rig.rex.join("calls.log"))
}

/// Waits for the trust watcher of tab `block` to read the screen. The screen already shows the
/// started goal, so this is the watcher's only capture.
fn wait_capture(rig: &Rig, block: &str) {
    wait_for(&format!("the capture of {block}"), || {
        rex_calls(rig).contains(&format!("-b {block} --trim"))
    });
}

fn ls(rig: &Rig) -> Value {
    serde_json::from_str(&fleet(rig, &[], &["ls", "--all", "--json"])).expect("ls json")
}

/// The `ls --json` row of `ticket` with `kind`.
fn row(v: &Value, ticket: &str, kind: &str) -> Value {
    v.as_array()
        .or_else(|| v["runs"].as_array())
        .into_iter()
        .flatten()
        .find(|r| r["ticket"] == ticket && r["kind"] == kind)
        .cloned()
        .unwrap_or(Value::Null)
}

fn wait_state(rig: &Rig, kind: &str, state: &str) {
    wait_for(&format!("T-1 {kind} {state}"), || {
        row(&ls(rig), "T-1", kind)["state"] == state
    });
}

/// The environment fleetd gave the tab of the `n`th `window new` call.
fn worker_env(rig: &Rig, n: usize) -> Vec<(String, String)> {
    let line = rig.windows()[n].clone();
    let mut words = line.split_whitespace();
    let mut env = Vec::new();
    while let Some(w) = words.next() {
        if w == "--" {
            break;
        }
        if w == "--env"
            && let Some((k, v)) = words.next().and_then(|kv| kv.split_once('='))
        {
            env.push((k.to_owned(), v.to_owned()));
        }
    }
    assert!(env.iter().any(|(k, _)| k == "FLEET_LAUNCH"), "{line}");
    env
}

/// The `osascript` calls of the host tool log (a body may span several lines).
fn notifications(rig: &Rig) -> String {
    let log = read(&rig.env.temp.path().join("host-calls.log"));
    let tools = ["mise", "lsof", "pmset", "route", "caffeinate", "open"];
    let mut on = false;
    let mut out = String::new();
    for line in log.lines() {
        let first = line.split(' ').next().unwrap_or("");
        if first == "osascript" {
            on = true;
        } else if tools.contains(&first) {
            on = false;
        }
        if on {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// Length of a `8-4-4-4-12` uuid or a 40 digit sha at the start of `s`.
fn id_len(s: &[u8]) -> Option<usize> {
    let hex = |r: std::ops::Range<usize>| {
        s.get(r)
            .is_some_and(|x| x.iter().all(u8::is_ascii_hexdigit))
    };
    let dashed = [(0..8), (9..13), (14..18), (19..23), (24..36)]
        .into_iter()
        .all(hex)
        && [8, 13, 18, 23].iter().all(|i| s.get(*i) == Some(&b'-'));
    if dashed {
        Some(36)
    } else {
        (hex(0..40) && !s.get(40).is_some_and(u8::is_ascii_hexdigit)).then_some(40)
    }
}

/// Length of an ISO 8601 instant or a unix time (10 or 13 digits) at the start of `s`.
fn time_len(s: &[u8]) -> Option<usize> {
    let shape = |p: &str| {
        p.bytes().enumerate().all(|(i, c)| {
            s.get(i).is_some_and(|&x| {
                if c == b'd' {
                    x.is_ascii_digit()
                } else {
                    x == c
                }
            })
        })
    };
    if shape("dddd-dd-ddTdd:dd") || shape("dddd-dd-dd dd:dd") {
        let n = s[16..]
            .iter()
            .take_while(|c| c.is_ascii_digit() || b":.Z+".contains(c))
            .count();
        return Some(16 + n);
    }
    if shape("dddd-dd-dd") {
        return Some(10);
    }
    let digits = s.iter().take_while(|c| c.is_ascii_digit()).count();
    ((digits == 10 || digits == 13) && s[0] == b'1').then_some(digits)
}

fn normalize(rig: &Rig, text: &str) -> String {
    let temp = rig.env.temp.path();
    let canonical = temp.canonicalize().expect("temp path");
    let bin = Path::new(env!("CARGO_BIN_EXE_fleet"))
        .parent()
        .expect("bin dir");
    let mut text = text.to_owned();
    for (from, to) in [
        (canonical.as_path(), "$TMP"),
        (temp, "$TMP"),
        (bin, "$BIN"),
        (Path::new(env!("CARGO_MANIFEST_DIR")), "$SRC"),
    ] {
        text = text.replace(&from.display().to_string(), to);
    }
    text = text.replace(env!("CARGO_PKG_VERSION"), "$VERSION");

    let s = text.as_bytes();
    let mut ids: Vec<&[u8]> = Vec::new();
    let mut out = Vec::new();
    let mut i = 0;
    while i < s.len() {
        let start = i == 0 || !s[i - 1].is_ascii_alphanumeric();
        if start && let Some(n) = id_len(&s[i..]) {
            let id = &s[i..i + n];
            let k = ids.iter().position(|x| *x == id).unwrap_or_else(|| {
                ids.push(id);
                ids.len() - 1
            });
            out.extend_from_slice(format!("$ID{}", k + 1).as_bytes());
            i += n;
        } else if start && let Some(n) = time_len(&s[i..]) {
            out.extend_from_slice(b"$TIME");
            i += n;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    String::from_utf8(out).expect("utf8")
}

/// Pids of `lsof` rows: the TCP listeners of `pid` only.
fn tcp_listeners(pid: u32) -> String {
    let o = std::process::Command::new("/usr/sbin/lsof")
        .args(["-nP", "-a", "-p", &pid.to_string(), "-iTCP", "-sTCP:LISTEN"])
        .output()
        .expect("lsof");
    String::from_utf8_lossy(&o.stdout).into_owned()
}

/// Spawn, set, ask, report, review and close one ticket; returns the three observables.
fn scenario(rig: &Rig) -> String {
    let mut shots = String::new();
    let mut shot = |name: &str| {
        let v = serde_json::to_string_pretty(&ls(rig)).expect("json");
        shots.push_str(&format!("== ls --all --json: {name}\n{v}\n"));
    };

    // the log order below must not depend on timing: every tab shows a started goal, so each
    // trust watcher captures once, and each step waits for the Rex line it causes
    for tab in ["b1", "b2", "b3"] {
        std::fs::write(rig.rex.join(format!("screen.{tab}")), "Goal set\n").expect("screen");
    }
    wait_for("the Rex event stream", || {
        rex_calls(rig).contains("events --all --json")
    });

    rig.brief("T-1");
    git(&rig.repo, &["add", "-A"]);
    git(&rig.repo, &["commit", "-q", "-m", "brief"]);
    fleet(rig, &[], &["spawn", "T-1"]);
    wait_state(rig, "work", "running");
    wait_capture(rig, "b1");
    shot("spawned");

    let work = worker_env(rig, 0);
    fleet(rig, &work, &["set", "working", "started"]);
    fleet(rig, &work, &["ask", "which port?"]);
    wait_state(rig, "work", "blocked");
    shot("asked");

    fleet(rig, &work, &["set", "working", "answered"]);
    wait_state(rig, "work", "running");
    let report = rig.env.temp.path().join("tmp/report.md");
    std::fs::write(&report, "`true` passed\n").expect("report");
    fleet(rig, &work, &["report", report.to_str().expect("utf8")]);
    fleet(rig, &work, &["set", "review", "ready"]);
    // no timer runs in this test (tick = 1h): the owner's own queue pass starts the reviewer
    wait_state(rig, "review", "queued");
    fleet(rig, &[], &["drain"]);
    wait_for("the reviewer tab", || rig.windows().len() == 2);
    wait_state(rig, "review", "running");
    wait_capture(rig, "b2");
    shot("in review");

    let reviewer = worker_env(rig, 1);
    std::fs::write(&report, "`true` passed again\n").expect("report");
    fleet(rig, &reviewer, &["report", report.to_str().expect("utf8")]);
    fleet(rig, &reviewer, &["set", "done", "ok", "--verdict", "pass"]);
    wait_state(rig, "review", "closed");
    shot("reviewed");

    let url = "https://example.com/side-app/pull/1";
    fleet(
        rig,
        &[],
        &["review", "add", "T-1", "--url", url, "--title", "a change"],
    );
    let queued = fleet(rig, &[], &["review", "ls"]);
    fleet(rig, &[], &["review", "done", "T-1", "looks good"]);
    fleet(rig, &[], &["close", "T-1", "--verdict", "pass"]);
    wait_state(rig, "work", "closed");
    shot("closed");

    // the one step that alerts the owner: a second worker gives up
    rig.brief("T-2");
    git(&rig.repo, &["add", "-A"]);
    git(&rig.repo, &["commit", "-q", "-m", "second brief"]);
    fleet(rig, &[], &["spawn", "T-2"]);
    wait_for("the second tab", || rig.windows().len() == 3);
    wait_for("T-2 running", || {
        row(&ls(rig), "T-2", "work")["state"] == "running"
    });
    wait_capture(rig, "b3");
    fleet(rig, &worker_env(rig, 2), &["set", "failed", "cannot build"]);
    wait_for("the notification", || !notifications(rig).is_empty());
    shot("gave up");
    fleet(rig, &[], &["close", "T-2", "--verdict", "abandoned"]);
    wait_for("T-2 closed", || {
        row(&ls(rig), "T-2", "work")["state"] == "closed"
    });
    shot("end");

    format!(
        "== rex calls\n{}== notifications\n{}== op calls\n{}== review ls\n{queued}{shots}",
        rex_calls(rig),
        notifications(rig),
        read(&rig.env.temp.path().join("op/calls.log")),
    )
}

#[test]
fn standalone_parity() {
    let rig = Rig::new("");
    rig.no_tick_sync();
    let mut d = start(&rig);

    // positive control: the probe does see a listener of the process it is asked about
    let own = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    assert!(tcp_listeners(std::process::id()).contains("(LISTEN)"));
    drop(own);
    assert_eq!(tcp_listeners(d.child.id()), "");

    let mut got = scenario(&rig);
    assert_eq!(tcp_listeners(d.child.id()), "");
    d.stop();
    let table = rt().block_on(events(&rig.state().join("fleet.db")));
    got.push_str("== events table\n");
    got.push_str(&table);
    let got = normalize(&rig, &got);
    assert_eq!(read(&rig.env.temp.path().join("tailscale/calls.log")), "");

    if std::env::var_os("FLEET_RECORD_GOLDEN").is_some() {
        println!("-----BEGIN GOLDEN-----\n{got}-----END GOLDEN-----");
        return;
    }
    let want = read(Path::new(GOLDEN));
    let (g, w): (Vec<&str>, Vec<&str>) = (got.lines().collect(), want.lines().collect());
    if let Some(i) = (0..g.len().max(w.len())).find(|&i| g.get(i) != w.get(i)) {
        panic!(
            "differs from v0.5.3 at line {}:\n v0.5.3: {:?}\n now:    {:?}\n--- all of now ---\n{got}",
            i + 1,
            w.get(i),
            g.get(i)
        );
    }
}

const LAUNCH: &str = "11111111-1111-4111-8111-111111111111";

async fn sql(db: &Path, script: &str) {
    let db = turso::Builder::new_local(db.to_str().expect("utf8"))
        .build()
        .await
        .expect("open db");
    db.connect()
        .expect("connect")
        .execute_batch(script)
        .await
        .expect("sql");
}

async fn number(db: &Path, query: &str) -> i64 {
    let db = turso::Builder::new_local(db.to_str().expect("utf8"))
        .build()
        .await
        .expect("open db");
    let c = db.connect().expect("connect");
    let mut rows = c.query(query, ()).await.expect("query");
    let row = rows.next().await.expect("row").expect("one row");
    *row.get_value(0)
        .expect("value")
        .as_integer()
        .expect("integer")
}

/// The `events` table, one `kind ticket judgment payload` line per row in id order. Only for a
/// stopped fleetd.
async fn events(db: &Path) -> String {
    let db = turso::Builder::new_local(db.to_str().expect("utf8"))
        .build()
        .await
        .expect("open db");
    let c = db.connect().expect("connect");
    let query = "SELECT kind, ticket, judgment, payload FROM events ORDER BY id";
    let mut rows = c.query(query, ()).await.expect("query");
    let mut out = String::new();
    while let Some(row) = rows.next().await.expect("row") {
        let cell = |i: usize| match row.get_value(i).expect("value") {
            turso::Value::Null => "-".to_owned(),
            turso::Value::Integer(n) => n.to_string(),
            turso::Value::Text(t) => t,
            other => panic!("unexpected value in events: {other:?}"),
        };
        out.push_str(&format!(
            "{} {} {} {}\n",
            cell(0),
            cell(1),
            cell(2),
            cell(3)
        ));
    }
    out
}

/// How often fleetd asked Rex about the process of the run's tab.
fn probes(rig: &Rig) -> usize {
    rex_calls(rig)
        .lines()
        .filter(|l| l.contains("block.method") && l.contains("\"process\"") && l.contains("b1"))
        .count()
}

#[test]
fn live_v8_db_upgrade_with_running_worker() {
    let rig = Rig::new("");
    let state = rig.state();
    let run_dir = state.join("runs/side-app/T-1/work-1");
    std::fs::create_dir_all(&run_dir).expect("run dir");
    std::fs::write(run_dir.join("brief.md"), "# brief\n").expect("brief");
    std::fs::write(run_dir.join("status"), "working\n").expect("status");
    for (dir, file, body) in [("alive", "b1", ""), ("labels", "w1", "T-1")] {
        std::fs::create_dir_all(rig.rex.join(dir)).expect("rex dir");
        std::fs::write(rig.rex.join(dir).join(file), body).expect("rex tab");
    }

    let db = state.join("fleet.db");
    let now = jiff::Timestamp::now().as_second() - 5;
    let script = include_str!("fixtures/v8.sql")
        .replace("@ROOT@", &rig.repo.display().to_string())
        .replace("@RUN_DIR@", &run_dir.display().to_string())
        .replace("@NOW@", &now.to_string());
    rt().block_on(sql(&db, &script));

    // a worker signalled while fleetd was down
    let spool = state.join("spool.jsonl");
    let uuid = "22222222-2222-4222-8222-222222222222";
    let entry = serde_json::json!({
        "uuid": uuid,
        "ts": jiff::Timestamp::now().to_string(),
        "op": "set",
        "params": {
            "run_dir": run_dir,
            "launch_id": LAUNCH,
            "state": "blocked",
            "note": "needs a decision",
            "verdict": null,
            "entry": uuid,
        },
    });
    let write_spool = || std::fs::write(&spool, format!("{entry}\n")).expect("spool");
    write_spool();

    let check = |rig: &Rig| {
        let r = row(&ls(rig), "T-1", "work");
        assert_eq!(r["state"], "blocked", "{r}");
        assert!(rig.windows().is_empty(), "{}", rex_calls(rig));
        assert!(
            !rex_calls(rig).contains("close_window"),
            "{}",
            rex_calls(rig)
        );
    };

    let mut d = start(&rig);
    wait_for("the spool file to apply", || {
        !spool.exists() && row(&ls(&rig), "T-1", "work")["state"] == "blocked"
    });
    // startup reconcile asks Rex about the tab before anything may act on the run
    wait_for("the tab to be probed", || probes(&rig) >= 1);
    check(&rig);
    d.stop();
    // the events that carry the worker's note, read from the stopped daemon's database
    let noted = || {
        let all = rt().block_on(events(&db));
        all.lines()
            .filter(|l| l.contains("needs a decision"))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let first = noted();
    let blocked = first.iter().filter(|l| l.starts_with("BLOCKED ")).count();
    assert_eq!(blocked, 1, "{first:?}");

    // a second start that finds the same entry again does not apply it again
    write_spool();
    let seen = probes(&rig);
    let mut d = start(&rig);
    wait_for("the spool file to be consumed again", || !spool.exists());
    wait_for("the tab to be probed again", || probes(&rig) > seen);
    check(&rig);
    d.stop();
    assert_eq!(noted(), first);

    rt().block_on(async {
        assert!(number(&db, "PRAGMA user_version").await > 8);
        let bak = state.join("fleet.db.v8.bak");
        assert_eq!(number(&bak, "PRAGMA user_version").await, 8);
        assert_eq!(number(&db, "SELECT count(*) FROM spool_applied").await, 1);
        let tab = "SELECT count(*) FROM launches WHERE run_id = 1 AND window_id = 'w1' \
                   AND block_id = 'b1' AND ended_at IS NULL";
        assert_eq!(number(&db, tab).await, 1);
        assert_eq!(number(&db, "SELECT count(*) FROM launches").await, 1);
        // the backup holds the database as it was: run 1 running in its tab
        let run = "SELECT count(*) FROM runs WHERE id = 1 AND state = 'running'";
        assert_eq!(number(&bak, run).await, 1);
        assert_eq!(number(&bak, tab).await, 1);
    });
}
