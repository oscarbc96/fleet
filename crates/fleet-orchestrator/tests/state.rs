use fleet_orchestrator::state::{Cause::*, RunState, RunState::*, WorkerState, check};

const ALL: [RunState; 8] = [
    Queued, Spawning, Running, Blocked, Review, Closing, Closed, Failed,
];

fn ok(from: RunState, to: RunState, cause: fleet_orchestrator::state::Cause) {
    assert!(
        check(from, to, cause).is_ok(),
        "{from:?} -> {to:?} by {cause:?} should be allowed"
    );
}

#[test]
fn every_spec_transition_is_allowed() {
    ok(Queued, Spawning, Scheduler);
    ok(Queued, Closed, Cancel);
    ok(Spawning, Running, SpawnOk);
    ok(Spawning, Failed, SpawnFailed);
    ok(Spawning, Queued, SpawnAborted);
    for to in [Blocked, Review, Closing] {
        ok(Running, to, Worker);
    }
    ok(Running, Failed, Daemon);
    ok(Running, Closing, Close);
    ok(Blocked, Running, Answered);
    ok(Blocked, Running, Worker);
    ok(Blocked, Failed, Daemon);
    ok(Blocked, Closing, Worker);
    ok(Blocked, Closing, Close);
    ok(Review, Running, ChangesAsked);
    ok(Review, Running, Worker);
    ok(Review, Closing, Worker);
    ok(Review, Closing, Close);
    ok(Review, Failed, Daemon);
    ok(Failed, Spawning, Relaunch);
    ok(Failed, Queued, Relaunch);
    ok(Failed, Closing, Close);
    ok(Closing, Closed, Close);
    ok(Running, Spawning, RelaunchReplace);
    ok(Blocked, Spawning, RelaunchReplace);
    for from in [Spawning, Running, Blocked, Review, Closing] {
        ok(from, Closed, Stop);
    }
}

#[test]
fn closed_is_terminal() {
    use fleet_orchestrator::state::Cause::*;
    let causes = [
        Scheduler,
        SpawnOk,
        SpawnAborted,
        SpawnFailed,
        Worker,
        Answered,
        ChangesAsked,
        Relaunch,
        RelaunchReplace,
        Stop,
        Cancel,
        Close,
        Daemon,
    ];
    for to in ALL {
        for c in causes {
            assert!(check(Closed, to, c).is_err(), "Closed -> {to:?} by {c:?}");
        }
    }
}

#[test]
fn worker_cannot_set_failed() {
    assert!(check(Running, Failed, Worker).is_err());
    for w in [
        WorkerState::Working,
        WorkerState::Blocked,
        WorkerState::Review,
        WorkerState::Done,
    ] {
        assert_ne!(w.run_state(), Failed);
    }
}

#[test]
fn set_mapping() {
    assert_eq!(WorkerState::Working.run_state(), Running);
    assert_eq!(WorkerState::Blocked.run_state(), Blocked);
    assert_eq!(WorkerState::Review.run_state(), Review);
    assert_eq!(WorkerState::Done.run_state(), Closing);
}

#[test]
fn nothing_else_is_allowed() {
    use fleet_orchestrator::state::Cause::*;
    let causes = [
        Scheduler,
        SpawnOk,
        SpawnAborted,
        SpawnFailed,
        Worker,
        Answered,
        ChangesAsked,
        Relaunch,
        RelaunchReplace,
        Stop,
        Cancel,
        Close,
        Daemon,
    ];
    let mut allowed = 0;
    for f in ALL {
        for t in ALL {
            for c in causes {
                if check(f, t, c).is_ok() {
                    allowed += 1;
                }
            }
        }
    }
    // table rows expanded: 5 (queued, spawning) + 5 (running) + 5 (blocked) + 5 (review) + 3 (failed)
    // + 1 (closing) + 2 (relaunch replace) + 5 (stop)
    assert_eq!(allowed, 31);
}

#[test]
fn cause_as_str_matches_the_serde_name_of_every_variant() {
    use fleet_orchestrator::state::Cause;
    // the match has no wildcard: a new variant fails to compile until it is listed here
    fn listed(c: Cause) -> Cause {
        match c {
            Scheduler | SpawnOk | SpawnAborted | SpawnFailed | Worker | Answered | ChangesAsked
            | Relaunch | RelaunchReplace | Stop | Cancel | Close | Daemon => c,
        }
    }
    let all = [
        Scheduler,
        SpawnOk,
        SpawnAborted,
        SpawnFailed,
        Worker,
        Answered,
        ChangesAsked,
        Relaunch,
        RelaunchReplace,
        Stop,
        Cancel,
        Close,
        Daemon,
    ];
    for c in all {
        let json = serde_json::to_string(&listed(c)).unwrap();
        assert_eq!(json, format!("\"{}\"", c.as_str()), "{c:?}");
    }
}
