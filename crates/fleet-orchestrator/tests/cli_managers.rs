//! Named managers on the command line.
mod manage_rig;
mod managers_rig;
mod support;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::events::EventKind;
use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::turso::TursoStore;
use manage_rig::{Rig, rt};
use managers_rig::*;
use serde_json::Value;

fn started() -> (Rig, support::Fleetd) {
    let rig = Rig::new(PROJECT_TOML);
    let d = rig.start();
    (rig, d)
}

fn manager_of(rig: &Rig, ticket: &str) -> Option<String> {
    json(rig, &[], &["get", ticket])["manager"]
        .as_str()
        .map(str::to_owned)
}

const ALPHA: (&str, &str) = ("FLEET_MANAGER", "alpha");
const BETA: (&str, &str) = ("FLEET_MANAGER", "beta");

#[test]
fn flag_beats_the_variable() {
    let (rig, _d) = started();
    for t in ["T-1", "T-2", "T-3"] {
        rig.brief(t);
    }
    ok(&rig, &[ALPHA], &["spawn", "T-1"]);
    ok(&rig, &[ALPHA], &["spawn", "T-2", "--manager", "beta"]);
    ok(&rig, &[ALPHA], &["spawn", "T-3", "--manager", "default"]);
    assert_eq!(manager_of(&rig, "T-1").as_deref(), Some("alpha"));
    assert_eq!(manager_of(&rig, "T-2").as_deref(), Some("beta"));
    assert_eq!(manager_of(&rig, "T-3"), None);
}

#[test]
fn worker_ignores_the_variable() {
    let (rig, _d) = started();
    rig.brief("T-1");
    ok(
        &rig,
        &[ALPHA, ("FLEET_RUN", "/nonexistent/run")],
        &["spawn", "T-1"],
    );
    assert_eq!(manager_of(&rig, "T-1"), None);
}

#[test]
fn bad_variable_exits_2() {
    let rig = Rig::new(PROJECT_TOML);
    let bad = [("FLEET_MANAGER", "Alpha")];
    for args in [
        &["spawn", "T-1"][..],
        &["ls"],
        &["top"],
        &["review", "ls"],
        &["say", "T-1", "hi"],
        &["close", "T-1"],
        &["relaunch", "T-1"],
        &["events"],
        &["dash"],
    ] {
        let o = run(&rig, &bad, args);
        assert_eq!(o.status.code(), Some(2), "{args:?}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains("invalid manager name \"Alpha\""),
            "{args:?}: {}",
            text(&o.stderr)
        );
        assert!(
            text(&o.stderr).starts_with("FLEET_MANAGER: "),
            "{args:?}: {}",
            text(&o.stderr)
        );
    }
    // a bad flag is the flag's fault
    let o = run(&rig, &[ALPHA], &["ls", "--manager", "a/b"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(!text(&o.stderr).contains("FLEET_MANAGER"));
}

#[test]
fn bad_variable_does_not_break_other_commands() {
    let rig = Rig::new(PROJECT_TOML);
    ok(&rig, &[("FLEET_MANAGER", "Alpha")], &["capacity"]);
}

/// The note lines of a command that must succeed.
fn notes(rig: &Rig, env: &[(&str, &str)], args: &[&str]) -> Vec<String> {
    let o = run(rig, env, args);
    assert!(o.status.success(), "{args:?}: {}", text(&o.stderr));
    text(&o.stderr)
        .lines()
        .filter(|l| l.starts_with("note:"))
        .map(str::to_owned)
        .collect()
}

#[test]
fn foreign_run_prints_one_note() {
    let (rig, _d) = started();
    spawn(&rig, "T-1", Some("alpha"));
    let foreign = ["note: T-1 belongs to manager alpha".to_owned()];
    let none: [String; 0] = [];

    let say = ["say", "T-1", "hello"];
    assert_eq!(notes(&rig, &[BETA], &say), foreign);
    assert_eq!(notes(&rig, &[], &say), foreign);
    assert_eq!(notes(&rig, &[ALPHA], &say), none);
    assert_eq!(
        notes(&rig, &[BETA], &["say", "--manager", "alpha", "T-1", "hi"]),
        none
    );

    assert_eq!(
        notes(&rig, &[BETA], &["relaunch", "T-1", "--replace"]),
        foreign
    );
    wait_for("T-1 running", || state_of(&rig, "T-1") == "running");
    assert_eq!(
        notes(
            &rig,
            &[],
            &["relaunch", "T-1", "--replace", "--manager", "alpha"]
        ),
        none
    );
    wait_for("T-1 running", || state_of(&rig, "T-1") == "running");
    assert_eq!(notes(&rig, &[BETA], &["close", "T-1"]), foreign);

    spawn(&rig, "T-2", Some("alpha"));
    assert_eq!(notes(&rig, &[ALPHA], &["close", "T-2"]), none);

    // no name anywhere
    spawn(&rig, "T-3", None);
    assert_eq!(notes(&rig, &[], &["say", "T-3", "hi"]), none);
    assert_eq!(notes(&rig, &[], &["relaunch", "T-3", "--replace"]), none);
    wait_for("T-3 running", || state_of(&rig, "T-3") == "running");
    assert_eq!(notes(&rig, &[], &["close", "T-3"]), none);

    // the command reports a missing run itself
    let o = run(&rig, &[ALPHA], &["say", "T-9", "hi"]);
    assert_eq!(o.status.code(), Some(1));
    assert_eq!(text(&o.stderr).trim(), "no run T-9");
}

fn tickets(v: &Value) -> Vec<&str> {
    let mut t: Vec<&str> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["ticket"].as_str().unwrap())
        .collect();
    t.sort();
    t
}

fn add_item(rig: &Rig, ticket: &str) {
    let url = format!("https://example.com/{ticket}");
    ok(
        rig,
        &[],
        &[
            "review", "add", ticket, "--url", &url, "--kind", "doc", "--title", "look",
        ],
    );
}

#[test]
fn mine_filters() {
    let (rig, mut d) = started();
    spawn(&rig, "T-1", Some("alpha"));
    spawn(&rig, "T-2", None);
    spawn(&rig, "T-3", Some("beta"));
    for t in ["T-1", "T-2"] {
        add_item(&rig, t);
    }

    for (env, args, want) in [
        (&[][..], &["ls", "--json"][..], &["T-1", "T-2", "T-3"][..]),
        // the name alone does not filter
        (
            &[],
            &["ls", "--json", "--manager", "alpha"],
            &["T-1", "T-2", "T-3"],
        ),
        (&[ALPHA], &["ls", "--json"], &["T-1", "T-2", "T-3"]),
        (&[], &["ls", "--json", "--mine"], &["T-2"]),
        (&[ALPHA], &["ls", "--json", "--mine"], &["T-1"]),
        (
            &[ALPHA],
            &["ls", "--json", "--mine", "--manager", "beta"],
            &["T-3"],
        ),
    ] {
        assert_eq!(tickets(&json(&rig, env, args)), want, "{env:?} {args:?}");
    }

    let top = json(
        &rig,
        &[],
        &["top", "--mine", "--manager", "alpha", "--json"],
    );
    assert_eq!(tickets(&top["runs"]), ["T-1"]);
    let names: Vec<_> = top["managers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str())
        .collect();
    assert_eq!(names, [Some("alpha")]);
    // the review counts stay those of the machine
    assert_eq!(top["review"]["pending"], 2);
    let top = json(&rig, &[], &["top", "--mine", "--json"]);
    assert_eq!(tickets(&top["runs"]), ["T-2"]);

    let all = ok(&rig, &[], &["review", "ls"]);
    let cells: Vec<Vec<&str>> = all
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    assert_eq!(
        cells[0][..6],
        ["#1", "pending", "demo", "T-1", "alpha", "doc"],
        "{all}"
    );
    assert_eq!(
        cells[1][..6],
        ["#2", "pending", "demo", "T-2", "-", "doc"],
        "{all}"
    );
    let mine = ok(&rig, &[ALPHA], &["review", "ls", "--mine"]);
    assert_eq!(mine.lines().count(), 1, "{mine}");
    assert!(mine.contains("T-1  alpha  doc"), "{mine}");
    // only default rows are shown: no manager column
    let mine = ok(&rig, &[], &["review", "ls", "--mine"]);
    assert_eq!(mine.lines().count(), 1, "{mine}");
    assert!(mine.contains("T-2  doc"), "{mine}");

    d.stop();
    let ls = ok(&rig, &[ALPHA], &["ls", "--mine"]);
    assert!(
        ls.contains("T-1") && !ls.contains("T-2") && !ls.contains("T-3"),
        "{ls}"
    );
    let mine = ok(&rig, &[ALPHA], &["review", "ls", "--mine"]);
    assert!(mine.contains("T-1") && !mine.contains("T-2"), "{mine}");
}

#[test]
fn handover_messages() {
    let (rig, _d) = started();
    spawn(&rig, "T-1", Some("alpha"));
    let to = |name: &str| ok(&rig, &[], &["handover", "T-1", "--to", name]);
    assert_eq!(to("beta"), "T-1 moved from manager alpha to manager beta\n");
    assert_eq!(to("beta"), "T-1 already belongs to manager beta\n");
    assert_eq!(
        to("default"),
        "T-1 moved from manager beta to the default manager\n"
    );
    assert_eq!(
        to("default"),
        "T-1 already belongs to the default manager\n"
    );
    let o = run(&rig, &[], &["handover", "T-1", "--to", "A/b"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    ok(&rig, &[], &["close", "T-1"]);
    let o = run(&rig, &[], &["handover", "T-1", "--to", "beta"]);
    assert_eq!(o.status.code(), Some(1));
    assert_eq!(text(&o.stderr).trim(), "T-1 has no open run");
}

#[test]
fn events_needs_a_project_for_a_name() {
    let rig = Rig::new(PROJECT_TOML);
    let outside = |env: &[(&str, &str)], args: &[&str]| {
        let mut c = rig.cli(rig.env.temp.path(), args);
        for (k, v) in env {
            c.env(k, v);
        }
        c.output().unwrap()
    };
    for name in ["alpha", "default"] {
        let o = outside(&[], &["events", "--manager", name]);
        assert_eq!(o.status.code(), Some(2), "{name}: {}", text(&o.stderr));
        assert!(
            text(&o.stderr).contains("needs a project"),
            "{name}: {}",
            text(&o.stderr)
        );
    }
    // a name from the variable only gets a note; fleetd is down here
    let o = outside(&[ALPHA], &["events"]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o.stderr));
    let err = text(&o.stderr);
    assert!(err.contains("note: FLEET_MANAGER is ignored"), "{err}");
    assert!(err.contains("fleetd"), "{err}");
}

#[test]
fn manage_names_the_manager() {
    let (rig, _d) = started();
    let out = ok(&rig, &[ALPHA], &["manage"]);
    assert!(out.starts_with("opened demo: manager tab "), "{out}");
    let out = ok(&rig, &[], &["manage", "--name", "alpha"]);
    assert!(out.starts_with("opened demo: manager alpha tab "), "{out}");
    let o = run(&rig, &[], &["manage", "--name", "alpha", "--all"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("cannot be used with"),
        "{}",
        text(&o.stderr)
    );
}

#[test]
fn events_manager_conflicts_with_consumer() {
    let (rig, _d) = started();
    let args = ["events", "--consumer", "mine", "--manager", "alpha"];
    let o = run(&rig, &[], &args);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o.stderr));
    assert!(
        text(&o.stderr).contains("cannot be used with"),
        "{}",
        text(&o.stderr)
    );
    ok(&rig, &[ALPHA], &["events", "--consumer", "mine"]);
}

#[test]
fn help_says_what_the_manager_flags_cover() {
    let rig = Rig::new(PROJECT_TOML);
    let help = |args: &[&str]| {
        let out = ok(&rig, &[], args);
        out.split_whitespace().collect::<Vec<_>>().join(" ")
    };
    let events = help(&["events", "--help"]);
    assert!(
        events.contains("Only the events of this named manager, or of `default`"),
        "{events}"
    );
    let review = help(&["review", "ls", "--help"]);
    assert!(
        review.contains("the `bash queue` line counts the whole machine"),
        "{review}"
    );
}

/// The `T-n` of each line of `events`.
fn event_tickets(rig: &Rig, env: &[(&str, &str)], args: &[&str]) -> Vec<String> {
    ok(rig, env, args)
        .lines()
        .map(|l| l.split(' ').nth(1).unwrap().to_owned())
        .collect()
}

#[test]
fn events_look_shows_one_managers_events() {
    let (rig, _d) = started();
    for (t, m) in [("T-1", Some("alpha")), ("T-2", None), ("T-3", Some("beta"))] {
        spawn(&rig, t, m);
        as_worker(&rig, t, &["set", "blocked", "why"]);
        wait_for("blocked", || state_of(&rig, t) == "blocked");
    }
    let look = ["events", "--project", "demo"];
    assert_eq!(event_tickets(&rig, &[], &look), ["T-1", "T-2", "T-3"]);
    let with = |m: &'static str| {
        let args = ["events", "--last", "1", "--manager", m];
        event_tickets(&rig, &[], &args)
    };
    // the last one of that manager, not what is left of the last one of all
    assert_eq!(with("alpha"), ["T-1"]);
    assert_eq!(with("default"), ["T-2"]);
    assert_eq!(with("beta"), ["T-3"]);
    assert_eq!(event_tickets(&rig, &[ALPHA], &look), ["T-1"]);
}

/// More events than the daemon reads at once, then a machine-wide one.
#[test]
fn long_look_is_in_id_order() {
    let (rig, mut d) = started();
    spawn(&rig, "T-1", Some("alpha"));
    d.stop();
    rt().block_on(async {
        let clock = std::sync::Arc::new(SystemClock);
        let s = TursoStore::open(&rig.state().join("fleet.db"), clock)
            .await
            .unwrap();
        let run = first_run_id(&s).await;
        for _ in 0..150 {
            let e = EventKind::Blocked.new_event(Some("demo"), Some(run), Some("T-1"), "x");
            s.append_event(e).await.unwrap();
        }
        let e = EventKind::NoSpawn.new_event(None, None, None, "battery");
        s.append_event(e).await.unwrap();
    });
    let _d = rig.start();
    let out = ok(
        &rig,
        &[],
        &["events", "--manager", "alpha", "--last", "150"],
    );
    let ids: Vec<i64> = out
        .lines()
        .map(|l| {
            l.rsplit_once("(#")
                .unwrap()
                .1
                .trim_end_matches(')')
                .parse()
                .unwrap()
        })
        .collect();
    assert_eq!(ids.len(), 150, "{out}");
    assert!(ids.is_sorted(), "{ids:?}");
    assert!(
        out.lines().last().unwrap().starts_with("NO_SPAWN "),
        "{out}"
    );
}

async fn first_run_id(s: &TursoStore) -> i64 {
    let e = s.events_after(0, Default::default(), 1000).await.unwrap();
    e.iter().find_map(|e| e.run_id).unwrap()
}
