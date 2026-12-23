//! The palette action list and `fleet palette`, with fleetd down (read-only database view).
mod support;

use fleet_orchestrator::palette::{ACTIONS, Target, valid_for};
use serde_json::Value;
use support::TestEnv;

fn ids(v: &[&fleet_orchestrator::palette::Action]) -> Vec<&'static str> {
    v.iter().map(|a| a.id).collect()
}

#[test]
fn action_ids_unique_and_ordered() {
    let got: Vec<&str> = ACTIONS.iter().map(|a| a.id).collect();
    assert_eq!(
        got,
        [
            "focus",
            "peek",
            "say",
            "relaunch",
            "close",
            "review-done",
            "review-changes",
            "review-open",
            "needs-you",
            "dashboard",
            "review-queue"
        ]
    );
    let mut sorted = got.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), got.len());
    let titles: Vec<&str> = ACTIONS.iter().map(|a| a.title).collect();
    assert_eq!(
        titles,
        [
            "focus",
            "peek",
            "say",
            "relaunch",
            "close with verdict",
            "review: done",
            "review: changes",
            "review: open",
            "needs you",
            "open dashboard",
            "review queue"
        ]
    );
    let rex: Vec<&str> = ACTIONS.iter().filter(|a| a.rex).map(|a| a.id).collect();
    assert_eq!(
        rex,
        [
            "focus",
            "peek",
            "say",
            "needs-you",
            "dashboard",
            "review-queue"
        ]
    );
}

#[test]
fn valid_for_run_row() {
    assert_eq!(
        ids(&valid_for(Target::Run)),
        [
            "focus",
            "peek",
            "say",
            "relaunch",
            "close",
            "needs-you",
            "dashboard",
            "review-queue"
        ]
    );
}

#[test]
fn valid_for_review_row() {
    assert_eq!(
        ids(&valid_for(Target::ReviewItem)),
        [
            "review-done",
            "review-changes",
            "review-open",
            "needs-you",
            "dashboard",
            "review-queue"
        ]
    );
}

/// Seed `demo`: T-1 blocked with a question in a Rex window, T-2 running, one pending review item.
fn seed(env: &TestEnv) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::project::Project;
    use fleet_orchestrator::state::{Cause, RunState};
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{
        NewLaunch, NewReviewItem, NewRun, ReviewKind, ReviewState, Store,
    };
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: env.temp.path().join("demo"),
        })
        .await
        .unwrap();
        for (ticket, kind, blocked, win) in [
            ("T-1", RunKind::Work, true, "win-7"),
            ("T-2", RunKind::Work, false, "win-7"),
            ("T-2", RunKind::Review, false, "win-9"),
        ] {
            let run = s
                .insert_run(NewRun {
                    requires: Vec::new(),
                    project: "demo".into(),
                    ticket: ticket.into(),
                    kind,
                    parent_run: None,
                    exec: ExecLevel::Local,
                    exec_host: None,
                    runtime: None,
                    persona: None,
                    model: None,
                    effort: None,
                    cwd: None,
                    run_dir: format!("/r/{ticket}-{}", kind.as_str()).into(),
                    rex_session: Some("sess-1".into()),
                    priority: 0,
                    review_sha: None,
                    rounds: None,
                    oc_session: None,
                })
                .await
                .unwrap();
            assert!(s.claim_queued(run.id).await.unwrap());
            s.insert_launch(NewLaunch {
                claude_home: None,
                id: format!("L-{ticket}-{}", kind.as_str()),
                run_id: run.id,
                account: None,
                runtime: None,
                model: None,
                host: None,
            })
            .await
            .unwrap();
            s.set_launch_rex(&format!("L-{ticket}-{}", kind.as_str()), Some(win), "blk-1")
                .await
                .unwrap();
            s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
                .await
                .unwrap();
            if blocked {
                s.transition(run.id, RunState::Blocked, Cause::Worker, None)
                    .await
                    .unwrap();
                s.set_waiting_reason(run.id, Some("which schema?".into()))
                    .await
                    .unwrap();
            }
        }
        s.add_review_item(NewReviewItem {
            project: "demo".into(),
            run_id: None,
            ticket: "T-9".into(),
            kind: ReviewKind::Pr,
            url: "https://github.com/example-org/demo/pull/9".into(),
            title: "Fix nine".into(),
            note: String::new(),
            state: ReviewState::Pending,
            reason: String::new(),
        })
        .await
        .unwrap();
    });
}

fn palette(env: &TestEnv, args: &[&str]) -> assert_cmd::Command {
    let mut a = vec!["palette"];
    a.extend_from_slice(args);
    env.fleet(&a)
}

#[test]
fn needs_you_json_shape() {
    let env = TestEnv::new();
    seed(&env);
    let out = palette(&env, &["needs-you", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    let a = v.as_array().unwrap();
    assert_eq!(a.len(), 2, "{v}");
    assert_eq!(a[0]["kind"], "run");
    assert_eq!(a[0]["ref"], "T-1");
    assert_eq!(a[0]["project"], "demo");
    assert_eq!(a[0]["reason"], "which schema?");
    assert_eq!(a[0]["session"], "sess-1");
    assert_eq!(a[0]["window_id"], "win-7");
    assert!(a[0]["age_s"].as_i64().unwrap() >= 0);
    assert!(a[0]["title"].is_string());
    assert_eq!(a[1]["kind"], "review");
    assert_eq!(a[1]["ref"], "#1");
    assert_eq!(a[1]["title"], "Fix nine");
    assert!(a[1]["session"].is_null());
    assert!(a[1]["age_s"].as_i64().unwrap() >= 0);
}

#[test]
fn focus_json_returns_window() {
    let env = TestEnv::new();
    seed(&env);
    let out = palette(&env, &["focus", "T-1", "--project", "demo", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        v,
        serde_json::json!({"session": "sess-1", "window_id": "win-7"})
    );
}

#[test]
fn needs_you_run_rows_carry_run_kind() {
    let env = TestEnv::new();
    seed(&env);
    let out = palette(&env, &["needs-you", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v[0]["run_kind"], "work");
}

/// A review row (a pending review item) is not a run: it is tagged `review`, carries no
/// `run_kind` and no window, so `--kind` cannot be misapplied to it (issue #26).
#[test]
fn palette_kind_review_row() {
    let env = TestEnv::new();
    seed(&env);
    let out = palette(&env, &["needs-you", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    let row = v
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "review")
        .expect("a review row");
    assert_eq!(row["ref"], "#1");
    assert!(row.get("run_kind").is_none_or(Value::is_null), "{row}");
    assert!(row["window_id"].is_null(), "{row}");
    // the work row next to it keeps its run kind
    assert_eq!(v[0]["run_kind"], "work");
}

#[test]
fn focus_kind_review_targets_the_review_run() {
    let env = TestEnv::new();
    seed(&env);
    let got = |extra: &[&str]| {
        let mut a = vec!["focus", "T-2", "--project", "demo", "--json"];
        a.extend_from_slice(extra);
        let out = palette(&env, &a)
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        serde_json::from_slice::<Value>(&out).unwrap()
    };
    assert_eq!(got(&[])["window_id"], "win-7");
    assert_eq!(got(&["--kind", "work"])["window_id"], "win-7");
    assert_eq!(got(&["--kind", "review"])["window_id"], "win-9");
}

#[test]
fn say_requires_text() {
    let env = TestEnv::new();
    palette(&env, &["say", "T-1", "--project", "demo"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("--text"));
}

#[test]
fn close_requires_verdict() {
    let env = TestEnv::new();
    palette(&env, &["close", "T-1", "--project", "demo"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("--verdict"));
}

#[test]
fn unknown_action_exit_2() {
    let env = TestEnv::new();
    palette(&env, &["frobnicate"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("frobnicate"));
}

#[test]
fn dashboard_prints_stable_bin() {
    let env = TestEnv::new();
    let bin = env.temp.path().join("my tools/fleet");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    std::fs::write(&bin, "").unwrap();
    let bin = bin.to_str().unwrap();
    let out = palette(&env, &["dashboard"])
        .env("FLEET_BIN", bin)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(String::from_utf8(out).unwrap(), format!("'{bin}' dash\n"));
    let out = palette(&env, &["dashboard", "--json"])
        .env("FLEET_BIN", bin)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v, serde_json::json!({"argv": [bin, "dash"]}));
}

#[test]
fn needs_you_excludes_changes_items() {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{NewReviewItem, ReviewKind, ReviewState, Store};
    let env = TestEnv::new();
    let state = env.temp.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
                .await
                .unwrap();
            s.add_review_item(NewReviewItem {
                project: "demo".into(),
                run_id: None,
                ticket: "T-5".into(),
                kind: ReviewKind::Pr,
                url: "https://github.com/example-org/demo/pull/5".into(),
                title: "Five".into(),
                note: String::new(),
                state: ReviewState::Changes,
                reason: String::new(),
            })
            .await
            .unwrap();
        });
    let out = palette(&env, &["needs-you", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v, serde_json::json!([]));
}

#[test]
fn needs_you_of_a_placed_run_carries_no_local_window() {
    let run = |ticket: &str, placed: Option<&str>| {
        let mut v = serde_json::json!({
            "id": 1, "project": "demo", "ticket": ticket, "kind": "work", "attempt": 1,
            "state": "blocked", "exec": "local", "runtime": "claude", "launch_n": 1,
            "run_dir": "/r", "updated_at": 1,
            "rex_session": "sess-x", "window_id": "win-x",
        });
        if let Some(h) = placed {
            v["placed_on"] = h.into();
        }
        serde_json::from_value::<fleet_orchestrator::protocol::RunView>(v).unwrap()
    };
    let out = fleet_orchestrator::palette::needs_you(
        &[run("T-1", Some("vm")), run("T-2", None)],
        &[],
        10,
    );
    let row = |t: &str| {
        out.as_array()
            .unwrap()
            .iter()
            .find(|r| r["ref"] == t)
            .unwrap()
            .clone()
    };
    let placed = row("T-1");
    assert!(
        placed["session"].is_null() && placed["window_id"].is_null(),
        "{out}"
    );
    assert_eq!(placed["placed_on"], "vm");
    let local = row("T-2");
    assert_eq!(local["window_id"], "win-x");
    assert!(local.get("placed_on").is_none(), "{out}");
}
