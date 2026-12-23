use std::collections::BTreeSet;

use fleet_orchestrator::link::wire::{
    self, AccountSeen, Beat, Compat, HOST_TO_HUB, HUB_TO_HOST, LaunchRef, OpState,
};
use fleet_orchestrator::probe::{Pressure, SystemSample, Thermal};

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
