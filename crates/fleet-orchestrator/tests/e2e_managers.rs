//! Named managers end to end: a real `fleetd`, a fake Rex and real follower processes.
mod manage_rig;
mod managers_rig;
mod support;

use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use manage_rig::Rig;
use managers_rig::*;
use serde_json::Value;

struct Follower {
    _child: support::ChildGuard,
    lines: Receiver<String>,
    seen: Vec<String>,
}

impl Follower {
    fn new(rig: &Rig, name: &str) -> Follower {
        Follower::with(rig, &["--manager", name])
    }

    fn with(rig: &Rig, args: &[&str]) -> Follower {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
        c.args(["events", "--follow"])
            .args(args)
            .current_dir(&rig.repo)
            .env_clear()
            .envs(rig.env.env_vars())
            .envs(rig.extra())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = support::ChildGuard(c.spawn().unwrap());
        let out = child.stdout.take().unwrap();
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for l in BufReader::new(out).lines().map_while(Result::ok) {
                let _ = tx.send(l);
            }
        });
        Follower {
            _child: child,
            lines,
            seen: Vec::new(),
        }
    }

    fn wait_line(&mut self, what: &str) {
        let seen = &mut self.seen;
        let lines = &self.lines;
        wait_for(what, || {
            seen.extend(lines.try_iter());
            seen.iter().any(|l| l.contains(what))
        });
    }

    /// Every line, after time for a repeat to show up.
    fn all(&mut self) -> &[String] {
        while let Ok(l) = self.lines.recv_timeout(Duration::from_millis(700)) {
            self.seen.push(l);
        }
        &self.seen
    }
}

#[test]
fn two_managers_one_repository() {
    let rig = Rig::new(PROJECT_TOML);
    let mut d = rig.start();
    let mut alpha = Follower::new(&rig, "alpha");
    let mut beta = Follower::new(&rig, "beta");
    spawn(&rig, "T-1", Some("alpha"));
    spawn(&rig, "T-2", Some("beta"));
    as_worker(&rig, "T-1", &["set", "blocked", "first-one"]);
    as_worker(&rig, "T-2", &["set", "blocked", "first-two"]);
    alpha.wait_line("first-one");
    beta.wait_line("first-two");

    d.stop();
    let _d = rig.start();
    for (t, note) in [("T-1", "second-one"), ("T-2", "second-two")] {
        as_worker(&rig, t, &["set", "working"]);
        as_worker(&rig, t, &["set", "blocked", note]);
    }
    alpha.wait_line("second-one");
    beta.wait_line("second-two");

    for (f, own, other) in [(&mut alpha, "T-1", "T-2"), (&mut beta, "T-2", "T-1")] {
        let lines = f.all();
        assert!(!lines.iter().any(|l| l.contains(other)), "{lines:?}");
        let blocked = lines
            .iter()
            .filter(|l| l.starts_with(&format!("BLOCKED {own} ")))
            .count();
        assert_eq!(blocked, 2, "{lines:?}");
        let mut unique = lines.to_vec();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), lines.len(), "{lines:?}");
    }
}

/// A default follower next to an attached named one: each BLOCKED reaches one of them.
fn default_next_to_alpha(args: &[&str]) {
    let rig = Rig::new(PROJECT_TOML);
    let _d = rig.start();
    let mut alpha = Follower::new(&rig, "alpha");
    spawn(&rig, "T-1", Some("alpha"));
    spawn(&rig, "T-2", None);
    // alpha is attached before the default follower looks at its lane
    as_worker(&rig, "T-1", &["set", "blocked", "first-one"]);
    alpha.wait_line("first-one");
    let mut default = Follower::with(&rig, args);
    as_worker(&rig, "T-2", &["set", "blocked", "first-two"]);
    default.wait_line("first-two");
    as_worker(&rig, "T-1", &["set", "working"]);
    as_worker(&rig, "T-1", &["set", "blocked", "second-one"]);
    alpha.wait_line("second-one");

    let lines = default.all();
    assert!(!lines.iter().any(|l| l.contains("T-1")), "{lines:?}");
    let lines = alpha.all();
    assert!(!lines.iter().any(|l| l.contains("T-2")), "{lines:?}");
}

#[test]
fn default_follower_leaves_an_attached_managers_events() {
    default_next_to_alpha(&["--project", "demo"]);
}

#[test]
fn default_by_name_follows_the_project_it_runs_in() {
    default_next_to_alpha(&["--manager", "default"]);
}

fn assert_no_name_keys(v: &Value) {
    match v {
        Value::Object(o) => {
            for (k, v) in o {
                assert!(k != "manager" && k != "name", "key {k} in {o:?}");
                assert_no_name_keys(v);
            }
        }
        Value::Array(a) => a.iter().for_each(assert_no_name_keys),
        _ => {}
    }
}

#[test]
fn no_name_is_v060() {
    let rig = Rig::new(PROJECT_TOML);
    let _d = rig.start();
    spawn(&rig, "T-1", None);
    as_worker(&rig, "T-1", &["set", "blocked", "why"]);
    wait_for("blocked", || state_of(&rig, "T-1") == "blocked");

    // tests/golden/top.txt is the v0.6.0 text; only what this scenario holds differently is put in
    let golden: Vec<&str> = include_str!("golden/top.txt").lines().collect();
    let [
        project,
        row,
        _queued,
        _capacity,
        review,
        managers,
        header,
        up,
        _side,
    ] = golden[..]
    else {
        panic!("{golden:?}")
    };
    let swap = |line: &str, from: &str, to: &str| {
        assert!(line.contains(from), "{from:?} in {line:?}");
        line.replacen(from, &format!("{to:<w$}", w = from.len()), 1)
    };
    // state, model (none is named here) and age; no manager column
    let row = swap(row, "running", "blocked");
    let row = swap(&row, "claude/coder/fake/model-a", "claude/coder/-");
    let row = row.strip_suffix("2m").expect("age").to_owned() + "AGE";
    let without_age = |line: &str| {
        let (rest, age) = line.rsplit_once(' ').unwrap();
        assert!(age.ends_with('s'), "{line:?}");
        format!("{rest} AGE")
    };

    let ls = ok(&rig, &[], &["ls"]);
    let ls: Vec<String> = ls.lines().map(str::to_owned).collect();
    assert_eq!(ls.len(), 2, "{ls:?}");
    assert_eq!([ls[0].as_str(), &without_age(&ls[1])], [project, &row]);

    let review = review.replace("3 pending, 1 changes, 4 fyi", "0 pending, 0 changes, 0 fyi");
    let manager = swap(&swap(up, "5s", "-"), "up  ", "down");
    let top = ok(&rig, &[], &["top"]);
    let mut top: Vec<String> = top.lines().map(str::to_owned).collect();
    top[1] = without_age(&top[1]);
    // the capacity line is the machine's
    assert!(top[2].starts_with("slots "), "{top:?}");
    top.remove(2);
    assert_eq!(top, [project, &row, &review, managers, header, &manager]);

    let events = ok(&rig, &[], &["events", "--project", "demo"]);
    let (line, id) = events.rsplit_once("(#").unwrap();
    assert_eq!(line, "BLOCKED T-1 why ");
    let id = id
        .strip_suffix(")\n")
        .unwrap_or_else(|| panic!("{events:?}"));
    assert!(id.parse::<u64>().is_ok(), "{events:?}");

    assert_no_name_keys(&json(&rig, &[], &["ls", "--json"]));
    assert_no_name_keys(&json(&rig, &[], &["get", "T-1"]));
    assert_no_name_keys(&json(&rig, &[], &["top", "--json"]));
}

/// The first tick can be late enough for its tracker drain to find the write the spawn queued.
/// The rig's brief takes that write, so no review item is filed.
#[test]
fn late_first_tick_files_nothing() {
    let rig = Rig::new(PROJECT_TOML);
    let gate = rig.env.temp.path().join("gate");
    let asked = rig.env.temp.path().join("gate.asked");
    // A fake `route` whose first call, the first tick's, answers only once the gate is open.
    // Later calls answer at once, and the loop ends if the temp dir is gone.
    let route = rig.env.temp.path().join("route-fake");
    let script = format!(
        "#!/bin/sh\nmkdir '{gate}.first' 2>/dev/null || exit 0\ntouch '{asked}'\n\
         while [ ! -e '{gate}' ] && [ -e '{asked}' ]; do sleep 0.05; done\n",
        gate = gate.display(),
        asked = asked.display(),
    );
    std::fs::write(&route, script).unwrap();
    std::fs::set_permissions(&route, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut cmd = rig.env.fleetd_command();
    cmd.envs(rig.extra()).env("FLEET_ROUTE_BIN", &route);
    let _d = support::start_daemon(cmd, rig.env.socket_path(), support::WAIT);

    wait_for("the first tick", || asked.exists());
    spawn(&rig, "T-1", None);
    let ticket = rig.repo.join(".fleet/tickets/T-1.md");
    let brief = std::fs::read_to_string(&ticket).unwrap();
    as_worker(&rig, "T-1", &["set", "blocked", "why"]);
    wait_for("blocked", || state_of(&rig, "T-1") == "blocked");
    std::fs::write(&gate, "").unwrap();

    // the drain ends in one of two ways: the ticket is written, or an item is filed
    let mut top = String::new();
    wait_for("the tracker drain", || {
        top = ok(&rig, &[], &["top"]);
        !top.contains("review queue: 0 pending")
            || std::fs::read_to_string(&ticket).unwrap() != brief
    });
    let top = ok(&rig, &[], &["top"]);
    assert!(top.contains("review queue: 0 pending"), "{top}");
}
