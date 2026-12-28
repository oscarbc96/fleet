mod support;

use fleet_orchestrator::opencode::events::{OcAction, map_event, usage_delta};
use fleet_orchestrator::store::Tokens;
use serde_json::{Value, json};
use support::TestEnv;

fn st(state: &str, kind: Option<&str>, msg: Option<&str>) -> OcAction {
    OcAction::Status {
        state: state.into(),
        kind: kind.map(String::from),
        msg: msg.map(String::from),
    }
}

fn ev(kind: &str, data: Value) -> Value {
    json!({"type": kind, "data": data})
}

#[test]
fn maps_quota_error_to_billing_failover() {
    let err = json!({"error": {"type": "provider.quota", "message": "QuotaExceeded: monthly token quota exhausted", "status": 403}});
    assert_eq!(
        map_event(&ev("session.execution.failed", err)),
        vec![st(
            "error",
            Some("billing_error"),
            Some("opencode quota/account error: failing over to the next chain step")
        )]
    );
}

#[test]
fn quota_on_a_failed_step_is_not_a_second_failover() {
    let err =
        json!({"error": {"type": "provider.quota", "message": "QuotaExceeded: x", "status": 403}});
    assert_eq!(map_event(&ev("session.step.failed", err)), vec![]);
}

#[test]
fn network_error_message_is_truncated() {
    let body = "ECONNRESET ".to_string() + &"x".repeat(2000);
    let err = json!({"error": {"type": "unknown", "message": "fetch failed", "response": {"body": body}}});
    let got = map_event(&ev("session.execution.failed", err));
    let OcAction::Status { msg: Some(m), .. } = &got[0] else {
        panic!("{got:?}")
    };
    assert_eq!(m.chars().count(), 500);
}

#[test]
fn maps_network_error_not_failed() {
    let err = json!({"error": {"type": "unknown", "message": "fetch failed: ECONNRESET"}});
    let got = map_event(&ev("session.execution.failed", err));
    assert_eq!(
        got,
        vec![st(
            "working",
            Some("network"),
            Some("unknown fetch failed: ECONNRESET")
        )]
    );
}

#[test]
fn other_error_is_classified() {
    let err = json!({"error": {"type": "unknown", "message": "something odd"}});
    let got = map_event(&ev("session.execution.failed", err.clone()));
    assert_eq!(
        got,
        vec![st("error", Some("unknown"), Some("unknown something odd"))]
    );
    // a failed step waits for the execution failure that follows it
    assert_eq!(map_event(&ev("session.step.failed", err)), vec![]);
}

#[test]
fn retry_is_beat_not_stall() {
    let got = map_event(&ev(
        "session.retry.scheduled",
        json!({"attempt": 2, "error": {"type": "provider.rate-limit", "message": "Rate limit reached"}}),
    ));
    assert_eq!(got.len(), 2);
    assert_eq!(got[0], OcAction::Beat);
    let OcAction::Status { state, kind, .. } = &got[1] else {
        panic!("{got:?}")
    };
    assert_eq!(
        (state.as_str(), kind.as_deref()),
        ("working", Some("retry"))
    );
}

#[test]
fn idle_maps_to_idle() {
    assert_eq!(
        map_event(&ev(
            "session.execution.succeeded",
            json!({"sessionID": "s"})
        )),
        vec![st("idle", None, None)]
    );
    // an interrupt is idle too, but marked so the driver never types over the owner's Esc
    assert_eq!(
        map_event(&ev(
            "session.execution.interrupted",
            json!({"sessionID": "s"})
        )),
        vec![st("idle", Some("interrupted"), None)]
    );
}

#[test]
fn busy_and_tool_events_beat() {
    assert_eq!(
        map_event(&ev("session.execution.started", json!({}))),
        vec![OcAction::Beat, st("working", None, None)]
    );
    for kind in [
        "session.step.started",
        "session.tool.called",
        "session.tool.progress",
        "session.step.ended",
    ] {
        assert_eq!(
            map_event(&ev(kind, json!({}))),
            vec![OcAction::Beat],
            "{kind}"
        );
    }
}

#[test]
fn created_and_inbox_events() {
    assert_eq!(
        map_event(&ev("session.created", json!({}))),
        vec![OcAction::PluginSeen]
    );
    assert_eq!(
        map_event(&ev("session.inbox.delivered", json!({}))),
        vec![OcAction::InboxDelivered]
    );
}

#[test]
fn usage_tokens_fields() {
    let got = map_event(&ev(
        "session.usage.updated",
        json!({"sessionID": "s", "cost": 0, "tokens": {"input": 280, "output": 120, "reasoning": 5, "cache": {"read": 200, "write": 7}}}),
    ));
    assert_eq!(
        got,
        vec![OcAction::Usage(Tokens {
            input: 280,
            output: 120,
            cache_read: 200,
            cache_write: 7
        })]
    );
}

#[test]
fn usage_delta_books_the_difference() {
    let t = |i, o| Tokens {
        input: i,
        output: o,
        cache_read: 0,
        cache_write: 0,
    };
    assert_eq!(
        usage_delta(t(280, 120), t(420, 180)),
        (t(140, 60), t(420, 180))
    );
    assert_eq!(usage_delta(t(0, 0), t(5, 5)), (t(5, 5), t(5, 5)));
}

#[test]
fn usage_delta_out_of_order_books_nothing() {
    let t = |i, o| Tokens {
        input: i,
        output: o,
        cache_read: 0,
        cache_write: 0,
    };
    // a lower total is a reordered event: nothing booked, the maximum is kept
    assert_eq!(usage_delta(t(100, 100), t(7, 8)), (t(0, 0), t(100, 100)));
    assert_eq!(usage_delta(t(100, 50), t(90, 80)), (t(0, 30), t(100, 80)));
}

#[test]
fn unknown_event_ignored() {
    assert_eq!(
        map_event(&ev("shell.created", json!({}))),
        vec![OcAction::Ignore]
    );
    assert_eq!(map_event(&json!({"nope": 1})), vec![OcAction::Ignore]);
    assert_eq!(map_event(&json!("x")), vec![OcAction::Ignore]);
}

#[test]
fn hook_spools_when_daemon_down() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    let r = run.to_str().unwrap();
    let usage = |i: u64| {
        ev(
            "session.usage.updated",
            json!({"sessionID": "ses_1", "tokens": {"input": i, "output": 1, "cache": {"read": 0, "write": 0}}}),
        )
        .to_string()
    };
    let hook = |input: String| {
        env.fleet(&["hook", "opencode", "--run", r])
            .env("FLEET_LAUNCH", "L-1")
            .write_stdin(input)
            .assert()
            .code(0);
    };
    hook(usage(100));
    hook(usage(130));
    hook(usage(110));
    hook(ev("session.execution.succeeded", json!({})).to_string());
    let spool = std::fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    let lines: Vec<Value> = spool
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let usage_in: Vec<u64> = lines
        .iter()
        .filter(|l| l["op"] == "opencode_event")
        .filter_map(|l| l["params"]["action"]["Usage"]["input"].as_u64())
        .collect();
    assert_eq!(
        usage_in,
        [100, 30],
        "running totals are booked as deltas, a lower total books nothing"
    );
    let seen = lines
        .iter()
        .filter(|l| l["params"]["action"] == "PluginSeen")
        .count();
    assert_eq!(
        seen, 1,
        "the first event of a launch marks the plugin seen once"
    );
    let status: Vec<&Value> = lines.iter().filter(|l| l["op"] == "status").collect();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0]["params"]["state"], "idle");
}

/// Issue #167: `retry` must not outlive the retry: a tool call or an ended step clears it, once.
/// `step.started` also fires right before each retry, so it clears nothing.
#[test]
fn progress_after_a_retry_clears_it() {
    for progress in ["session.tool.called", "session.step.ended"] {
        let env = TestEnv::new();
        let run = env.temp.path().join("run");
        std::fs::create_dir_all(&run).unwrap();
        let retry = json!({"error": {"type": "provider.rate-limit", "message": "slow down"}});
        for (kind, data) in [
            (progress, json!({})),
            ("session.retry.scheduled", retry),
            ("session.step.started", json!({})),
            (progress, json!({})),
            (progress, json!({})),
        ] {
            env.fleet(&["hook", "opencode", "--run", run.to_str().unwrap()])
                .env("FLEET_LAUNCH", "L-1")
                .write_stdin(ev(kind, data).to_string())
                .assert()
                .code(0);
        }
        let spool = std::fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
        let kinds: Vec<Value> = spool
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|l| l["params"]["state"] == "working")
            .map(|l| l["params"]["kind"].clone())
            .collect();
        assert_eq!(kinds, [json!("retry"), Value::Null], "{progress}");
    }
}

#[test]
fn hook_beat_touches_run_dir() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    env.fleet(&["hook", "opencode", "--run", run.to_str().unwrap()])
        .env("FLEET_LAUNCH", "L-1")
        .write_stdin(ev("session.tool.called", json!({})).to_string())
        .assert()
        .code(0);
    assert!(run.join("beat").exists());
}

#[test]
fn hook_always_exits_zero_on_garbage() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    for input in ["", "not json", "[1,2", "null", r#"{"type": 5}"#] {
        env.fleet(&["hook", "opencode", "--run", run.to_str().unwrap()])
            .write_stdin(input)
            .assert()
            .code(0);
    }
}

fn seed_running(env: &TestEnv, run_dir: &str) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::paths::RunKind;
    use fleet_orchestrator::project::Project;
    use fleet_orchestrator::state::{Cause, RunState};
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{NewLaunch, NewRun, Store};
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
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: run_dir.into(),
                rex_session: None,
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
            id: "L-1".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
}

#[test]
fn plugin_seen_and_usage_apply_live() {
    use fleet_orchestrator::store::Store;
    use fleet_orchestrator::store::turso::TursoStore;
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    let r = run.to_str().unwrap();
    seed_running(&env, r);
    let mut d = env.start_fleetd();
    for (kind, data) in [
        ("session.created", json!({})),
        (
            "session.usage.updated",
            json!({"tokens": {"input": 100, "output": 10, "cache": {"read": 5, "write": 1}}}),
        ),
        (
            "session.usage.updated",
            json!({"tokens": {"input": 130, "output": 12, "cache": {"read": 5, "write": 1}}}),
        ),
    ] {
        env.fleet(&["hook", "opencode", "--run", r])
            .env("FLEET_LAUNCH", "L-1")
            .write_stdin(ev(kind, data).to_string())
            .assert()
            .code(0);
    }
    assert!(
        !env.temp.path().join("state/spool.jsonl").exists(),
        "applied live"
    );
    d.stop();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let launch = rt.block_on(async {
        let s = TursoStore::open_read_only(&env.temp.path().join("state/fleet.db"))
            .await
            .unwrap();
        let run = s.run_by_dir(r).await.unwrap().unwrap();
        s.latest_launch(run.id).await.unwrap().unwrap()
    });
    assert!(launch.plugin_seen_at.is_some());
    assert_eq!(
        launch.tokens,
        Some(Tokens {
            input: 130,
            output: 12,
            cache_read: 5,
            cache_write: 1
        })
    );
}

#[test]
fn concurrent_hooks_book_each_token_once() {
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    let r = run.to_str().unwrap().to_string();
    let spawn = |i: u64| {
        let mut c = env.fleet(&["hook", "opencode", "--run", &r]);
        c.env("FLEET_LAUNCH", "L-1");
        let input = ev(
            "session.usage.updated",
            json!({"sessionID": "ses_1", "tokens": {"input": i, "output": 0, "cache": {"read": 0, "write": 0}}}),
        )
        .to_string();
        std::thread::spawn(move || {
            c.write_stdin(input).assert().code(0);
        })
    };
    let hs: Vec<_> = (1..=8).map(|i| spawn(i * 10)).collect();
    for h in hs {
        h.join().unwrap();
    }
    let spool = std::fs::read_to_string(env.temp.path().join("state/spool.jsonl")).unwrap();
    let total: u64 = spool
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter_map(|l| l["params"]["action"]["Usage"]["input"].as_u64())
        .sum();
    assert_eq!(total, 80, "deltas add up to the highest running total");
}

#[test]
fn opencode_event_refuses_actions_applied_in_the_hook() {
    use fleet_orchestrator::paths::Paths;
    use fleet_orchestrator::protocol::OpencodeEventParams;
    use fleet_orchestrator::spool::SpoolOp;
    use fleet_orchestrator::worker::{new_entry, submit_within};
    let env = TestEnv::new();
    let run = env.temp.path().join("run");
    std::fs::create_dir_all(&run).unwrap();
    let r = run.to_str().unwrap();
    seed_running(&env, r);
    let _d = env.start_fleetd();
    let vars = env.env_vars();
    let paths = Paths::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()));
    let send = |action: OcAction| {
        let mut e = new_entry(
            SpoolOp::OpencodeEvent(OpencodeEventParams {
                run_dir: r.into(),
                launch_id: "L-1".into(),
                action,
                entry: String::new(),
            }),
            jiff::Timestamp::now(),
        );
        if let SpoolOp::OpencodeEvent(p) = &mut e.op {
            p.entry = e.uuid.to_string();
        }
        submit_within(&paths, e, support::WAIT)
    };
    assert!(send(OcAction::Beat).is_err());
    assert!(send(OcAction::Ignore).is_err());
    assert!(send(OcAction::InboxDelivered).is_ok());
}

#[test]
fn quota_phrase_past_the_cap_still_fails_over() {
    let body = "x".repeat(900) + " QuotaExceeded: out";
    let err = json!({"error": {"type": "unknown", "message": "m", "response": {"body": body}}});
    assert_eq!(
        map_event(&ev("session.execution.failed", err)),
        vec![st(
            "error",
            Some("billing_error"),
            Some("opencode quota/account error: failing over to the next chain step")
        )]
    );
}

#[test]
fn error_text_is_redacted_before_it_is_kept() {
    let tok = format!("ghp_{}", "a".repeat(30));
    let err = json!({"error": {"type": "unknown", "message": format!("ECONNRESET token {tok}")}});
    let got = map_event(&ev("session.execution.failed", err));
    let OcAction::Status { msg: Some(m), .. } = &got[0] else {
        panic!("{got:?}")
    };
    assert!(!m.contains(&tok), "{m}");
    assert!(m.contains("[redacted]"), "{m}");
}
