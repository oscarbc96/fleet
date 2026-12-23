//! Placement: the pure choice between the hub and its worker hosts.

use fleet_orchestrator::config::{CapacityCfg, HostCfg, HostRole, Requires, embedded_default};
use fleet_orchestrator::link::wire::{AccountSeen, Beat, OpState};
use fleet_orchestrator::placement::{Ask, HostState, LocalRoom, Place, WorkerHost, accepts, place};
use fleet_orchestrator::probe::SystemSample;

fn cap() -> CapacityCfg {
    embedded_default().unwrap().capacity
}

fn host(name: &str) -> WorkerHost {
    WorkerHost {
        cfg: HostCfg {
            name: name.into(),
            rex: format!("{name}.example.com"),
            root: "~".into(),
            slots: 2,
            max_runs: Some(6),
            tags: vec![],
            session: "fleet".into(),
            tmp: "/tmp".into(),
            run_gb: 4.0,
            role: HostRole::Worker,
            key_ref: None,
            key_ref_next: None,
            tailnet: None,
            accept: vec!["side-*".into()],
        },
        state: HostState::Up,
        draining: false,
        beat: Some(Beat {
            sample: SystemSample {
                free_gb: 64.0,
                ncpu: 16,
                disk_free_gb: 500.0,
                ..Default::default()
            },
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![AccountSeen {
                name: "main".into(),
                runtime: "claude".into(),
            }],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

fn listing(hosts: &[&str]) -> Requires {
    Requires {
        hosts: Some(hosts.iter().map(|h| h.to_string()).collect()),
        ..Default::default()
    }
}

fn ask<'a>(layers: Vec<&'a Requires>) -> Ask<'a> {
    Ask {
        project: "side-app",
        layers,
        runtime: "claude",
        account: None,
        needs_op: true,
        light: false,
        prefer: None,
    }
}

const FULL_HUB: LocalRoom<'static> = LocalRoom {
    name: Some("mac"),
    free: 0,
};

fn run(a: &Ask, hosts: &[WorkerHost]) -> Place {
    place(a, hosts, &FULL_HUB, &cap())
}

fn wait(r: &str) -> Place {
    Place::Wait(r.into())
}

fn on(h: &str) -> Place {
    Place::On(h.into())
}

/// The decision for one `vm` host changed by `f`, with only `vm` listed.
fn one(f: impl FnOnce(&mut WorkerHost), a: impl FnOnce(&mut Ask)) -> Place {
    let req = listing(&["vm"]);
    let mut h = host("vm");
    f(&mut h);
    let mut q = ask(vec![&req]);
    a(&mut q);
    run(&q, &[h])
}

#[test]
fn unset_hosts_is_local_only() {
    let req = Requires::default();
    assert_eq!(run(&ask(vec![&req]), &[host("vm")]), Place::Local);
}

#[test]
fn unmatched_list_is_local() {
    let req = listing(&["builder"]);
    assert_eq!(run(&ask(vec![&req]), &[host("vm")]), Place::Local);
}

#[test]
fn not_hosts_beats_hosts() {
    let req = listing(&["vm"]);
    let cli = Requires {
        not_hosts: vec!["vm".into()],
        ..Default::default()
    };
    assert_eq!(
        run(&ask(vec![&req, &cli]), &[host("vm")]),
        wait("waiting: vm is excluded by requires.not_hosts")
    );
}

#[test]
fn accept_empty_takes_nothing() {
    assert!(!accepts(&[], "side-app"));
    assert_eq!(
        one(|h| h.cfg.accept.clear(), |_| {}),
        wait("waiting: vm does not accept side-app")
    );
}

#[test]
fn accept_glob() {
    let g = vec!["side-*".to_string()];
    assert!(accepts(&g, "side-app"));
    assert!(!accepts(&g, "work-app"));
    assert!(!accepts(&g, "my-side-app"));
}

#[test]
fn an_eligible_host_takes_the_run() {
    assert_eq!(one(|_| {}, |_| {}), on("vm"));
}

#[test]
fn a_tag_lists_a_host() {
    let req = listing(&["linux"]);
    let mut h = host("vm");
    h.cfg.tags = vec!["linux".into()];
    assert_eq!(run(&ask(vec![&req]), &[h]), on("vm"));
}

#[test]
fn state_filters() {
    for (state, why) in [
        (HostState::Down, "waiting: vm down"),
        (HostState::Stale, "waiting: vm stale"),
        (HostState::Skewed, "waiting: vm skewed"),
        (HostState::Never, "waiting: vm never connected"),
    ] {
        assert_eq!(one(|h| h.state = state, |q| q.needs_op = false), wait(why));
    }
}

#[test]
fn draining_waits() {
    assert_eq!(
        one(|h| h.draining = true, |_| {}),
        wait("waiting: vm draining")
    );
}

#[test]
fn missing_runtime_waits() {
    assert_eq!(
        one(|_| {}, |q| q.runtime = "opencode"),
        wait("waiting: vm lacks opencode")
    );
}

#[test]
fn pinned_account_must_be_signed_in() {
    assert_eq!(one(|_| {}, |q| q.account = Some("main")), on("vm"));
    assert_eq!(
        one(|_| {}, |q| q.account = Some("spare")),
        wait("waiting: vm lacks account spare")
    );
    // unpinned: the runtime is enough
    assert_eq!(
        one(|h| h.beat.as_mut().unwrap().accounts.clear(), |_| {}),
        on("vm")
    );
}

#[test]
fn locked_op_blocks_only_needs_op() {
    let lock = |h: &mut WorkerHost| h.beat.as_mut().unwrap().op = OpState::Locked;
    assert_eq!(one(lock, |_| {}), wait("waiting: vm op locked"));
    assert_eq!(one(lock, |q| q.needs_op = false), on("vm"));
    for (op, why) in [
        (OpState::Missing, "waiting: vm op missing"),
        (OpState::Unknown, "waiting: vm op state unknown"),
    ] {
        let set = |h: &mut WorkerHost| h.beat.as_mut().unwrap().op = op;
        assert_eq!(one(set, |_| {}), wait(why));
        assert_eq!(one(set, |q| q.needs_op = false), on("vm"));
    }
    let locked = |h: &mut WorkerHost| h.state = HostState::Locked;
    assert_eq!(one(locked, |_| {}), wait("waiting: vm op locked"));
    assert_eq!(one(locked, |q| q.needs_op = false), on("vm"));
}

#[test]
fn full_host_waits() {
    assert_eq!(
        one(|h| h.live = 6, |_| {}),
        wait("waiting: vm full (6 of 6)")
    );
}

#[test]
fn a_short_host_names_the_limit() {
    let why = one(
        |h| h.beat.as_mut().unwrap().sample.disk_free_gb = 1.0,
        |_| {},
    );
    let Place::Wait(why) = why else {
        panic!("{why:?}")
    };
    assert!(why.starts_with("waiting: vm disk 1 GB free < "), "{why}");
}

#[test]
fn first_failed_filter_wins() {
    let p = one(
        |h| {
            h.state = HostState::Down;
            h.live = 6;
        },
        |_| {},
    );
    assert_eq!(p, wait("waiting: vm down"));
}

#[test]
fn review_takes_light_slot() {
    assert_eq!(one(|h| h.live = 6, |q| q.light = true), on("vm"));
}

#[test]
fn placed_since_beat_counts() {
    // one heavy slot left by hard_max is not enough memory for two runs
    let tight = |placed| {
        one(
            |h| {
                h.beat.as_mut().unwrap().sample.free_gb = cap().reserve_gb + cap().per_worker_gb;
                h.placed_since_beat = placed;
            },
            |_| {},
        )
    };
    assert_eq!(tight(0), on("vm"));
    assert!(matches!(tight(1), Place::Wait(w) if w.starts_with("waiting: vm memory ")));
}

#[test]
fn rank_order() {
    // each pair differs in one key: prefer, list order, free slots, name
    let req = listing(&["first", "pool"]);
    let pool = |name: &str, live: u32| {
        let mut h = host(name);
        h.cfg.tags = vec!["pool".into()];
        h.live = live;
        h
    };
    let hosts = [host("first"), pool("b", 2), pool("c", 1), pool("a", 2)];
    let mut q = ask(vec![&req]);
    q.prefer = Some("a");
    assert_eq!(run(&q, &hosts), on("a"), "prefer");
    q.prefer = None;
    assert_eq!(run(&q, &hosts), on("first"), "list order");
    assert_eq!(run(&q, &hosts[1..]), on("c"), "free slots");
    assert_eq!(run(&q, &[pool("b", 2), pool("a", 2)]), on("a"), "name");
}

#[test]
fn the_reason_is_the_best_ranked_hosts() {
    let req = listing(&["vm", "box"]);
    let (mut vm, mut other) = (host("vm"), host("box"));
    vm.live = 6;
    other.state = HostState::Down;
    let mut q = ask(vec![&req]);
    assert_eq!(
        run(&q, &[other.clone(), vm.clone()]),
        wait("waiting: vm full (6 of 6)")
    );
    q.prefer = Some("box");
    assert_eq!(run(&q, &[other, vm]), wait("waiting: box down"));
}

#[test]
fn the_hub_ranks_by_its_place_in_the_list() {
    let free = LocalRoom {
        name: Some("mac"),
        free: 1,
    };
    for entry in ["local", "mac"] {
        let (hub_first, hub_last) = (listing(&[entry, "vm"]), listing(&["vm", entry]));
        let a = ask(vec![&hub_first]);
        assert_eq!(place(&a, &[host("vm")], &free, &cap()), Place::Local);
        assert_eq!(run(&a, &[host("vm")]), on("vm"));
        let b = ask(vec![&hub_last]);
        assert_eq!(place(&b, &[host("vm")], &free, &cap()), on("vm"));
        let mut down = host("vm");
        down.state = HostState::Down;
        assert_eq!(place(&b, &[down.clone()], &free, &cap()), Place::Local);
        // nobody can: the best ranked one says why (the hub: the caller's local reason)
        assert_eq!(run(&a, &[down.clone()]), Place::Local);
        assert_eq!(run(&b, &[down]), wait("waiting: vm down"));
    }
}

#[test]
fn a_later_layer_narrows() {
    let project = listing(&["vm", "local"]);
    let cli = listing(&["local"]);
    let free = LocalRoom {
        name: Some("mac"),
        free: 1,
    };
    let a = ask(vec![&project, &cli]);
    assert_eq!(place(&a, &[host("vm")], &free, &cap()), Place::Local);
    assert_eq!(run(&a, &[host("vm")]), Place::Local);
}

#[test]
fn host_state_strings() {
    for s in ["up", "stale", "down", "skewed", "locked", "never"] {
        assert_eq!(HostState::parse(s).unwrap().as_str(), s);
    }
    assert_eq!(HostState::parse("Up"), None);
}
