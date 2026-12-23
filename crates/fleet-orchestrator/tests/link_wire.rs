use std::collections::BTreeSet;

use fleet_orchestrator::guard::GuardSpec;
use fleet_orchestrator::link::wire::{
    self, AccountSeen, Ack, Beat, Compat, GitFacts, HOST_TO_HUB, HUB_TO_HOST, HostCall, HostReply,
    LaunchRef, OpState, Signal, SignalBody, SignalEnvelope, SignalParams, SpawnSpec, Spawned,
};
use fleet_orchestrator::ops::{SayOutcome, SayResult};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::probe::{Pressure, SystemSample, Thermal};
use fleet_orchestrator::protocol::WorktreeReq;
use fleet_orchestrator::remote::doctor::Check;
use fleet_orchestrator::store::{SpoolOp, Tokens, Verdict};
use serde_json::{Value, json};

fn at() -> LaunchRef {
    LaunchRef {
        run: 7,
        launch_id: "l1".into(),
        launch_n: 2,
    }
}

fn spawned() -> Spawned {
    Spawned {
        cwd: "/w/side-app".into(),
        branch: Some("b".into()),
        session: "s".into(),
        window_id: "w".into(),
        block_id: None,
        label: "l".into(),
        account: None,
        model: Some("m".into()),
    }
}

fn spec() -> SpawnSpec {
    SpawnSpec {
        at: at(),
        project: "side-app".into(),
        ticket: "T-1".into(),
        title: "t".into(),
        kind: RunKind::Work,
        repo: "example/side-app".into(),
        worktree: Some(WorktreeReq {
            branch: "b".into(),
            base: None,
        }),
        reuse_run: Some(3),
        review_sha: None,
        brief: "brief".into(),
        inbox: "inbox".into(),
        goal: None,
        runtime: Some("claude".into()),
        persona: None,
        model: None,
        effort: None,
        account: None,
        rounds: Some(2),
        guard: GuardSpec::default(),
    }
}

fn envelope(uuid: &str, body: Value) -> SignalEnvelope {
    serde_json::from_value(json!({"uuid": uuid, "at": at(), "ts_ms": 5, "body": body})).unwrap()
}

#[test]
fn unknown_signal_kind_does_not_fail_the_batch() {
    let good = json!({"kind": "program", "data": {"status": "ok"}});
    let params: SignalParams = serde_json::from_value(json!({"signals": [
        envelope("u1", good.clone()),
        envelope("u2", json!({"kind": "teleport", "data": {"to": "secret-body"}})),
        envelope("u3", good),
    ]}))
    .unwrap();
    let out: Vec<_> = params
        .signals
        .into_iter()
        .map(SignalEnvelope::decode)
        .collect();
    assert_eq!(out[0].as_ref().unwrap().uuid, "u1");
    let (uuid, why) = out[1].as_ref().unwrap_err();
    assert_eq!(uuid, "u2");
    assert!(why.contains("teleport"), "{why}");
    assert!(!why.contains("secret-body"), "{why}");
    assert_eq!(out[2].as_ref().unwrap().uuid, "u3");
}

#[test]
fn unknown_spool_op_fails_only_its_signal() {
    let body =
        json!({"kind": "spool", "data": {"op": {"op": "teleport", "params": {}}, "git": null}});
    let (uuid, why) = envelope("u1", body).decode().unwrap_err();
    assert_eq!(uuid, "u1");
    assert!(why.contains("teleport"), "{why}");
}

#[test]
fn decode_error_is_short_and_never_quotes_the_body() {
    let long = "k".repeat(500);
    let (_, why) = envelope("u1", json!({"kind": long})).decode().unwrap_err();
    assert_eq!(why.chars().count(), 200);
    let body =
        json!({"kind": "launched", "data": {"replaces": "l0", "spawned": "secret \"q\" body"}});
    let (_, why) = envelope("u2", body).decode().unwrap_err();
    assert!(!why.contains("secret") && !why.contains("body"), "{why}");
    assert!(why.contains("expected"), "{why}");
}

#[test]
fn ack_is_an_empty_object() {
    assert_eq!(serde_json::to_string(&Ack {}).unwrap(), "{}");
}

#[test]
fn unknown_op_state_is_accepted() {
    for s in ["unknown", "sleeping"] {
        assert_eq!(
            serde_json::from_value::<OpState>(json!(s)).unwrap(),
            OpState::Unknown
        );
    }
}

#[test]
fn doctor_decodes_without_params() {
    for v in [
        json!({"method": "host.doctor"}),
        json!({"method": "host.doctor", "params": null}),
        json!({"method": "host.doctor", "params": {}}),
    ] {
        assert_eq!(
            serde_json::from_value::<HostCall>(v.clone()).unwrap_or_else(|e| panic!("{v}: {e}")),
            HostCall::Doctor
        );
    }
}

#[test]
fn host_calls_round_trip_and_cover_the_allow_list() {
    let calls = [
        HostCall::Spawn(Box::new(spec())),
        HostCall::Stop {
            at: at(),
            close: Some(Verdict::Stopped),
            note: Some("n".into()),
        },
        HostCall::Say {
            at: at(),
            text: "hi".into(),
        },
        HostCall::Peek {
            at: at(),
            lines: 10,
        },
        HostCall::Relaunch {
            from: at(),
            spec: Box::new(spec()),
        },
        HostCall::Focus { at: at() },
        HostCall::Doctor,
    ];
    let mut tags = BTreeSet::new();
    for call in calls {
        let v = serde_json::to_value(&call).unwrap();
        tags.insert(v["method"].as_str().unwrap().to_string());
        assert_eq!(serde_json::from_value::<HostCall>(v).unwrap(), call);
    }
    assert_eq!(tags, HUB_TO_HOST.iter().map(|s| s.to_string()).collect());
}

#[test]
fn host_replies_round_trip() {
    for reply in [
        HostReply::Spawned(spawned()),
        HostReply::Stopped {
            tokens: Some(Tokens::default()),
        },
        HostReply::Said(SayResult {
            outcome: SayOutcome::Typed,
            message: "m".into(),
        }),
        HostReply::Screen { text: "x".into() },
        HostReply::Focused {
            session: "s".into(),
            label: "l".into(),
        },
        HostReply::Checks(vec![Check {
            name: "rex".into(),
            ok: true,
            detail: "ok".into(),
        }]),
    ] {
        let v = serde_json::to_value(&reply).unwrap();
        assert_eq!(serde_json::from_value::<HostReply>(v).unwrap(), reply);
    }
}

#[test]
fn signal_bodies_round_trip_through_the_envelope() {
    let op: SpoolOp = serde_json::from_value(json!({
        "op": "report",
        "params": {"run_dir": "/r", "launch_id": "l1", "entry": "e"}
    }))
    .unwrap();
    for body in [
        SignalBody::Spool {
            op,
            git: Some(GitFacts {
                repo: Some("example/side-app".into()),
                branch: None,
                head: None,
            }),
        },
        SignalBody::Launched {
            replaces: "l0".into(),
            spawned: spawned(),
        },
        SignalBody::Exited { tokens: None },
        SignalBody::Program {
            status: "ok".into(),
        },
        SignalBody::NeedsOwner {
            reason: "r".into(),
            text: "t".into(),
        },
    ] {
        let want = serde_json::to_value(&body).unwrap();
        let signal = Signal {
            uuid: "u".into(),
            at: at(),
            ts_ms: 5,
            body,
        };
        let env = SignalEnvelope::try_from(signal).unwrap();
        let wire = serde_json::to_value(&env).unwrap();
        let back = serde_json::from_value::<SignalEnvelope>(wire)
            .unwrap()
            .decode()
            .unwrap();
        assert_eq!((back.uuid.as_str(), back.ts_ms), ("u", 5));
        assert_eq!(back.at, at());
        assert_eq!(serde_json::to_value(&back.body).unwrap(), want);
    }
}

#[test]
fn beat_round_trips() {
    let beat = Beat {
        sample: SystemSample {
            free_gb: 12.5,
            load1: 1.5,
            ncpu: 8,
            disk_free_gb: 100.0,
            swap_used_gb: 0.5,
            pressure: Pressure::Critical,
            thermal: Thermal::Serious,
            on_ac: Some(true),
            battery_pct: Some(80.0),
            network_up: Some(false),
        },
        live: vec![LaunchRef {
            run: 7,
            launch_id: "l1".into(),
            launch_n: 2,
        }],
        lock_used: 1,
        lock_total: 2,
        op: OpState::Locked,
        accounts: vec![AccountSeen {
            name: "work".into(),
            runtime: "claude".into(),
        }],
        runtimes: vec!["claude".into()],
        version: "0.6.0".into(),
        link: wire::LINK_VERSION,
    };
    let json = serde_json::to_value(&beat).unwrap();
    assert_eq!(json["sample"]["pressure"], "critical");
    assert_eq!(json["sample"]["thermal"], "serious");
    assert_eq!(serde_json::from_value::<Beat>(json).unwrap(), beat);
}

#[test]
fn compat_table() {
    for (peer, want) in [
        ((1, 0), Compat::Ok),
        ((1, 7), Compat::Ok),
        ((0, 9), Compat::Skewed),
        ((2, 0), Compat::Skewed),
    ] {
        assert_eq!(wire::compat(peer), want, "{peer:?}");
    }
}

#[test]
fn allow_lists_are_exact() {
    let set = |a: &[&'static str]| a.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(
        set(&HUB_TO_HOST),
        set(&[
            "host.spawn",
            "host.stop",
            "host.say",
            "host.peek",
            "host.relaunch",
            "host.focus",
            "host.doctor",
        ])
    );
    assert_eq!(
        set(&HOST_TO_HUB),
        set(&["host.hello", "host.beat", "host.signal", "host.report"])
    );
}
