mod import_fx;
use import_fx::*;
mod fake_store;

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::clock::{Clock, SystemClock};
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::import::{self, ApplyOpts};
use fleet_orchestrator::liveness::Liveness;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::reconcile;
use fleet_orchestrator::spawn;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{ReviewState, Store};

#[tokio::test]
async fn dry_run_writes_nothing() {
    let fx = Fx::new().await;
    let before = tree_hash(&fx.bash);
    let plan = fx.plan().await;
    let lines = plan.render();
    assert!(lines.iter().any(|l| l.starts_with("run demo/T-1 open")));
    assert!(lines.iter().any(|l| l.contains("outcomes +11")));
    assert_eq!(tree_hash(&fx.bash), before);
    assert!(fx.runs().await.is_empty());
    assert!(fx.reviews().await.is_empty());
    assert!(fx.outcomes().await.is_empty());
    assert!(!fx.config_dir.join("projects").exists());
    assert!(!fx.config_dir.join("config.toml").exists());
    assert!(
        fx.store
            .import_seen("bash", "config:demo")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn queued_run_becomes_queued() {
    let fx = Fx::new().await;
    fx.import().await;
    let q = fx.run("side", "GH-7", RunKind::Work).await.unwrap();
    assert_eq!(q.state, RunState::Queued);
    assert_eq!(q.enqueued_at, Some(1797678000));
    assert_eq!(q.runtime.as_deref(), Some("opencode"));
    assert_eq!(q.model.as_deref(), Some("fake/model-b"));
    let dir = PathBuf::from(&q.run_dir);
    assert!(dir.starts_with(fx.state.join("runs/side/GH-7")));
    assert!(dir.join("brief.md").exists());
    assert!(dir.join("spawn.json").exists());
    assert!(fx.store.latest_launch(q.id).await.unwrap().is_none());
}

#[tokio::test]
async fn closed_runs_only_outcomes() {
    let fx = Fx::new().await;
    fx.import().await;
    for (p, t, k) in [
        ("demo", "T-2", RunKind::Work),
        ("demo", "T-2", RunKind::Review),
        ("demo", "T-0", RunKind::Work),
    ] {
        assert!(fx.run(p, t, k).await.is_none(), "{p}/{t} {k:?}");
    }
    assert_eq!(fx.runs().await.len(), 4);
    assert_eq!(fx.outcomes().await.len(), 11);
}

#[tokio::test]
async fn outcomes_all_lines_once_malformed_skipped() {
    let fx = Fx::new().await;
    let plan = fx.plan().await;
    assert_eq!(plan.outcomes, 11);
    assert_eq!(plan.malformed, 1);
    fx.import().await;
    let rows = fx.outcomes().await;
    assert_eq!(rows.len(), 11);
    assert!(rows.iter().all(|o| o.source.as_deref() == Some("bash")));
    assert!(rows.iter().all(|o| o.run_id.is_none()));
    assert!(rows.iter().all(|o| o.launch_id.starts_with("bash-")));
    let ids: HashSet<_> = rows.iter().map(|o| o.launch_id.clone()).collect();
    assert_eq!(ids.len(), 11);
    let t12 = rows.iter().find(|o| o.ticket == "T-12").unwrap();
    assert_eq!(t12.project, "side");
    assert_eq!(t12.runtime.as_deref(), Some("opencode"));
    assert_eq!(t12.model.as_deref(), Some("fake/model-b"));
    assert_eq!(t12.duration_s, (5.45f64 * 60.0).round() as i64);
    let t11 = rows.iter().find(|o| o.ticket == "T-11").unwrap();
    assert_eq!(t11.duration_s, (5.8f64 * 60.0).round() as i64);
    assert_eq!(t11.final_state, "review");
    let tok = t11.tokens.unwrap();
    assert_eq!((tok.input, tok.output), (10, 20));
}

#[tokio::test]
async fn review_numbers_kept_or_remapped() {
    let fx = Fx::new().await;
    fx.import().await;
    let items = fx.reviews().await;
    assert_eq!(items.len(), 6);
    let ids: Vec<i64> = items.iter().map(|i| i.id).collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5, 6]);
    // the duplicate n=3 keeps the line with the latest `updated`
    assert!(items[2].note.contains("latest note"));
    assert!(!items.iter().any(|i| i.note.contains("old note")));

    // a taken number gets a new id, reported as `review #n -> #m`
    let fx2 = Fx::new().await;
    for n in 0..2 {
        fx2.store
            .add_review_item_at(
                Some(n + 1),
                fleet_orchestrator::store::NewReviewItem {
                    project: "demo".into(),
                    run_id: None,
                    ticket: format!("X-{n}"),
                    kind: fleet_orchestrator::store::ReviewKind::Pr,
                    url: format!("https://example.com/{n}"),
                    title: "existing".into(),
                    note: String::new(),
                    state: ReviewState::Pending,
                    reason: String::new(),
                },
                1,
                1,
            )
            .await
            .unwrap();
    }
    let rep = fx2.import().await;
    assert!(
        rep.lines
            .iter()
            .any(|l| l.starts_with("review #1 ") && l.contains("-> #") && !l.contains("-> #1")),
        "{:?}",
        rep.lines
    );
    assert_eq!(fx2.reviews().await.len(), 8);
}

#[tokio::test]
async fn review_history_states() {
    let fx = Fx::new().await;
    fx.import().await;
    let items = fx.reviews().await;
    let by_ticket: BTreeMap<_, _> = items.iter().map(|i| (i.ticket.as_str(), i)).collect();
    assert_eq!(by_ticket["T-1"].state, ReviewState::Seen);
    assert_eq!(by_ticket["T-2"].state, ReviewState::Reviewed);
    assert_eq!(by_ticket["T-2"].review_note, "owner picked option b");
    assert_eq!(by_ticket["T-2"].note, "note 2");
    assert_eq!(by_ticket["T-4"].review_note, "please split the PR");
    let md = fleet_orchestrator::reviewq::render::render(&items, fx.clock.now());
    assert!(
        md.contains("**CHANGES ASKED:** please split the PR"),
        "{md}"
    );
    assert_eq!(by_ticket["T-3"].state, ReviewState::Pending);
    assert_eq!(by_ticket["T-4"].state, ReviewState::Changes);
    assert_eq!(by_ticket["T-5"].state, ReviewState::Merged);
    assert_eq!(by_ticket["T-6"].state, ReviewState::Seen);
    assert_eq!(by_ticket["T-1"].project, "demo");
    assert_eq!(by_ticket["T-6"].project, "side");
}

#[tokio::test]
async fn repo_fleet_json_imported() {
    let fx = Fx::new().await;
    fx.import().await;
    let got = fs::read_to_string(fx.personal("side")).unwrap();
    let t: toml::Table = got.parse().unwrap();
    // the repo's .fleet.json wins over projects/side.json
    assert_eq!(t["requires"]["max_workers"].as_integer(), Some(2));
    assert_eq!(t["defaults"]["runtime"].as_str(), Some("opencode"));
    assert_eq!(t["defaults"]["model"].as_str(), Some("fake/model-b"));
    assert_eq!(t["tracker"]["backend"].as_str(), Some("github"));
    assert_eq!(t["tracker"]["repo"].as_str(), Some("example-org/demo"));
    // the project root exists, so it is registered
    let ps = fx.store.list_projects().await.unwrap();
    let side = ps.iter().find(|p| p.name == "side").unwrap();
    assert_eq!(side.root, fx.repo);
    // demo's root does not exist: not registered
    assert!(!ps.iter().any(|p| p.name == "demo"));
}

#[tokio::test]
async fn failover_alias_resolved() {
    let fx = Fx::new().await;
    fx.import().await;
    let t: toml::Table = fs::read_to_string(fx.personal("demo"))
        .unwrap()
        .parse()
        .unwrap();
    let chain: Vec<&str> = t["failover_chain"]["coder"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(chain, ["claude:fake/model-a", "opencode:fake/model-b"]);
    assert!(t.get("supervise").is_none());
}

#[tokio::test]
async fn existing_personal_file_untouched() {
    let fx = Fx::new().await;
    fs::create_dir_all(fx.config_dir.join("projects")).unwrap();
    let mine = "max_workers = 9\n# mine\n";
    fs::write(fx.personal("demo"), mine).unwrap();
    let plan = fx.plan().await;
    let dry = plan.render();
    let line = dry
        .iter()
        .find(|l| l.starts_with("exists "))
        .unwrap_or_else(|| panic!("{dry:?}"));
    assert!(line.contains("projects/demo.toml: keys differ: "), "{line}");
    let rep = import::apply(&fx.ctx, &plan).await.unwrap();
    assert!(rep.lines.iter().any(|l| l == line), "{:?}", rep.lines);
    assert_eq!(fs::read_to_string(fx.personal("demo")).unwrap(), mine);
    assert!(
        fx.store
            .import_seen("bash", "config:demo")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn global_keys_only_when_unset() {
    let fx = Fx::new().await;
    fs::write(
        fx.config_dir.join("config.toml"),
        "# mine\n[liveness]\nmax_nudges = 7\n",
    )
    .unwrap();
    fx.import().await;
    let text = fs::read_to_string(fx.config_dir.join("config.toml")).unwrap();
    assert!(text.contains("# mine"));
    let t: toml::Table = text.parse().unwrap();
    assert_eq!(t["liveness"]["max_nudges"].as_integer(), Some(7));
    assert_eq!(t["liveness"]["stale_after"].as_str(), Some("20m"));
    assert_eq!(t["liveness"]["wait_max"].as_str(), Some("45m"));
    assert_eq!(
        t["liveness"]["cpu_busy"].as_float().map(|f| f as i64),
        Some(7)
    );
    assert!(t["capacity"].is_table());
    assert!(t["orgs"]["example-org"].is_table());
    // a second import never changes it
    let again = fs::read_to_string(fx.config_dir.join("config.toml")).unwrap();
    fx.import().await;
    assert_eq!(
        fs::read_to_string(fx.config_dir.join("config.toml")).unwrap(),
        again
    );
}

#[tokio::test]
async fn strays_skipped_and_listed() {
    let fx = Fx::new().await;
    let lines = fx.plan().await.render();
    let has = |needle: &str| {
        lines
            .iter()
            .any(|l| l.starts_with("skip ") && l.contains(needle))
    };
    assert!(has("projects/stray-handoff.md"), "{lines:?}");
    assert!(has("projects/side-kit"), "{lines:?}");
    assert!(has("managers"), "{lines:?}");
    assert!(has(".supervise"), "{lines:?}");
    assert!(has("kit"), "{lines:?}");
    assert!(has("runs/demo/--x"), "{lines:?}");
    // dot dirs and archive are silent
    assert!(
        !lines
            .iter()
            .any(|l| l.contains(".watch") || l.contains("archive"))
    );
    fx.import().await;
    assert!(!fx.personal("stray-handoff").exists());
    assert!(!fx.personal("side-kit").exists());
}

#[tokio::test]
async fn second_import_is_noop() {
    let fx = Fx::new().await;
    fx.import().await;
    let runs = fx.runs().await.len();
    let reviews = fx.reviews().await.len();
    let outcomes = fx.outcomes().await.len();
    let toml = fs::read_to_string(fx.personal("demo")).unwrap();
    let plan = fx.plan().await;
    assert!(plan.runs.is_empty());
    assert!(plan.review.is_empty());
    assert!(plan.outcome_rows.is_empty());
    assert!(plan.project_cfgs.is_empty());
    assert!(plan.global.is_none());
    let rep = import::apply(&fx.ctx, &plan).await.unwrap();
    assert_eq!(
        (rep.config, rep.review, rep.outcomes, rep.runs),
        (0, 0, 0, 0)
    );
    assert_eq!(fx.runs().await.len(), runs);
    assert_eq!(fx.reviews().await.len(), reviews);
    assert_eq!(fx.outcomes().await.len(), outcomes);
    assert_eq!(fs::read_to_string(fx.personal("demo")).unwrap(), toml);
}

#[tokio::test]
async fn interrupted_import_resumes() {
    // the clean result to compare with
    let clean = Fx::new().await;
    clean.import().await;
    let want = (
        clean.runs().await.len(),
        clean.reviews().await.len(),
        clean.outcomes().await.len(),
    );
    // stopped after a mark (a clean boundary) and before a mark (written, not marked)
    for (n, before) in [(3usize, false), (8, false), (15, false), (24, false)]
        .into_iter()
        .chain((0..24).map(|n| (n, true)))
    {
        let fx = Fx::new().await;
        let plan = fx.plan().await;
        let opts = if before {
            ApplyOpts {
                fail_before_mark: Some(n),
                ..Default::default()
            }
        } else {
            ApplyOpts {
                fail_after_marks: Some(n),
                ..Default::default()
            }
        };
        let err = import::apply_with(&fx.ctx, &plan, opts).await.unwrap_err();
        assert!(err.to_string().contains("interrupted"), "{err}");
        // resume: what was written is not redone, what was not marked is marked
        let rep = fx.import().await;
        let ctx = format!("stop at {n}, before mark: {before}: {:?}", rep.lines);
        assert_eq!(
            (
                fx.runs().await.len(),
                fx.reviews().await.len(),
                fx.outcomes().await.len()
            ),
            want,
            "{ctx}"
        );
        assert!(
            !rep.lines
                .iter()
                .any(|l| l.starts_with("run ") && l.contains("not imported")),
            "{ctx}"
        );
        let q = fx.run("side", "GH-7", RunKind::Work).await.unwrap();
        assert!(
            PathBuf::from(&q.run_dir).join("spawn.json").exists(),
            "{ctx}"
        );
        assert_eq!(q.attempt, 1, "{ctx}");
        let plan = fx.plan().await;
        assert!(
            plan.runs.is_empty()
                && plan.review.is_empty()
                && plan.outcome_rows.is_empty()
                && plan.project_cfgs.is_empty(),
            "{ctx}"
        );
    }
}

#[tokio::test]
async fn queued_dir_finished_after_stop_before_dir() {
    // stopped between the insert and the run dir: the rerun writes the dir
    let fx = Fx::new().await;
    fx.import().await;
    let q = fx.run("side", "GH-7", RunKind::Work).await.unwrap();
    let dir = PathBuf::from(&q.run_dir);
    fs::remove_dir_all(&dir).unwrap();
    // forget the mark by planning with none, as an interrupted import leaves it
    let plan = import::plan(&fx.bash, &fx.config_dir, &|s, k| {
        !(s == "bash" && k.starts_with("run:side/GH-7"))
    })
    .unwrap();
    assert_eq!(plan.runs.len(), 1);
    import::apply(&fx.ctx, &plan).await.unwrap();
    assert!(dir.join("spawn.json").exists());
    assert_eq!(fx.runs().await.len(), 4);
}

#[tokio::test]
async fn review_update_applies_changed_state() {
    let fx = Fx::new().await;
    fx.import().await;
    let before = fx.reviews().await;
    assert_eq!(before[2].state, ReviewState::Pending);
    // the bash queue moved on: T-3 was reviewed with a note
    let path = fx.bash.join("review.jsonl");
    let mut text = fs::read_to_string(&path).unwrap();
    text.push_str(r#"{"n":3,"project":"demo","ticket":"T-3","kind":"pr","url":"https://github.com/example-org/demo/pull/3","title":"","note":"latest note","added":"2026-12-19 09:00:00","updated":"2026-12-19 11:30:00","state":"reviewed","review_note":"looks good"}"#);
    text.push('\n');
    fs::write(&path, text).unwrap();
    let rep = fx.import().await;
    assert_eq!(rep.review, 0, "{:?}", rep.lines);
    let after = fx.reviews().await;
    assert_eq!(after.len(), 6);
    assert_eq!(after[2].id, 3);
    assert_eq!(after[2].state, ReviewState::Reviewed);
    assert_eq!(after[2].review_note, "looks good");
    // idempotent on rerun
    let plan = fx.plan().await;
    assert!(plan.review.is_empty());
    fx.import().await;
    assert_eq!(fx.reviews().await.len(), 6);
}

#[tokio::test]
async fn bash_tree_unchanged() {
    let fx = Fx::new().await;
    let before = tree_hash(&fx.bash);
    std::thread::sleep(Duration::from_millis(20));
    fx.import().await;
    fx.import().await;
    assert_eq!(tree_hash(&fx.bash), before);
}

#[tokio::test]
async fn imported_run_set_resolves_by_bash_dir() {
    let fx = Fx::new().await;
    fx.import().await;
    let dir = fx.bash.join("runs/demo/T-1").display().to_string();
    let run = fx.store.run_by_dir(&dir).await.unwrap().unwrap();
    assert_eq!(run.ticket, "T-1");
    assert_eq!(run.state, RunState::Running);
    let l = fx.store.latest_launch(run.id).await.unwrap().unwrap();
    // the live worker's `set` names the bash dir and its session id as the launch
    let params = serde_json::json!({
        "run_dir": dir,
        "launch_id": l.id,
        "state": "blocked",
        "note": "waiting on the owner",
        "verdict": null,
        "entry": uuid::Uuid::new_v4().to_string(),
    });
    let res = fleet_orchestrator::worker::handle_rpc(&*fx.store, "set", params).await;
    assert!(res.is_ok(), "{res:?}");
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().state,
        RunState::Blocked
    );
}

#[tokio::test]
async fn imported_run_reattached_by_block_id() {
    let fx = Fx::new().await;
    fx.import().await;
    rex_block(&fx.dir.path().join("rex"), 1, "T-1 running x");
    let run = fx.run("demo", "T-1", RunKind::Work).await.unwrap();
    let hub = Hub::new(fx.store.clone(), Arc::new(SystemClock));
    let rep = reconcile::startup(&hub, &Quiet, &*fx.ctx.term, &*fx.clock)
        .await
        .unwrap();
    assert!(rep.reattached.contains(&run.id), "{rep:?}");
    assert_eq!(
        fx.store.get_run(run.id).await.unwrap().state,
        RunState::Running
    );
    let calls = fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap_or_default();
    assert!(!calls.contains("window new"));
}

#[tokio::test]
async fn imported_run_not_stalled_first_tick() {
    let fx = Fx::new().await;
    // a daemon that has already ticked: its first pass (the wake reset) is behind it
    let live = Liveness::default();
    live.pass(&fx.ctx, &HashSet::new()).await.unwrap();
    // long enough that anything not freshly stamped is past stale_after
    fx.clock.advance(Duration::from_secs(7200));
    // the bash run's files are old
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    for d in ["demo/T-1", "demo/T-1-review", "side/DEMO-12"] {
        for f in ["status", "meta.json", "brief.md", "beat"] {
            let p = fx.bash.join("runs").join(d).join(f);
            if let Ok(h) = fs::OpenOptions::new().write(true).open(&p) {
                h.set_modified(old).unwrap();
            }
        }
    }
    fx.import().await;
    fx.clock.advance(Duration::from_secs(5));
    let rep = live.pass(&fx.ctx, &HashSet::new()).await.unwrap();
    assert!(rep.stalled.is_empty(), "{rep:?}");
    for t in ["T-1", "DEMO-12"] {
        let p = if t == "T-1" { "demo" } else { "side" };
        let run = fx.run(p, t, RunKind::Work).await.unwrap();
        assert!(fx.store.get_run(run.id).await.unwrap().stalled_at.is_none());
    }
}

#[tokio::test]
async fn live_bash_watch_refuses_runs() {
    let fx = Fx::new().await;
    let mut child = watch_alive_child();
    fs::write(fx.bash.join("runs/demo/.watch/pid"), child.id().to_string()).unwrap();
    let plan = fx.plan().await;
    assert!(plan.runs.iter().all(|r| r.project != "demo"));
    assert!(plan.runs.iter().any(|r| r.project == "side"));
    let lines = plan.render();
    let msg = "bash watch running for demo: run fleet adopt first";
    assert!(lines.iter().any(|l| l == msg), "{lines:?}");
    import::apply(&fx.ctx, &plan).await.unwrap();
    child.kill().ok();
    child.wait().ok();
    assert!(fx.run("demo", "T-1", RunKind::Work).await.is_none());
    // config and history still import
    assert!(fx.personal("demo").exists());
    assert_eq!(fx.outcomes().await.len(), 11);
    assert_eq!(fx.reviews().await.len(), 6);
}

#[tokio::test]
async fn queued_dir_failure_leaves_no_run_row() {
    // the dir is written before the row exists, so a dir that cannot be written never leaves a
    // claimable (or a closed ghost) run behind
    let fx = Fx::new().await;
    let blocked = fx.state.join("runs/side/GH-7");
    fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    fs::write(&blocked, "not a dir").unwrap();
    let plan = fx.plan().await;
    assert!(import::apply(&fx.ctx, &plan).await.is_err());
    assert!(fx.run("side", "GH-7", RunKind::Work).await.is_none());
}

#[tokio::test]
async fn auto_start_and_secrets_allow_imported() {
    let fx = Fx::new().await;
    let pj = fx.bash.join("projects/demo.json");
    let mut j: serde_json::Value = serde_json::from_str(&fs::read_to_string(&pj).unwrap()).unwrap();
    j["auto_start"] = serde_json::json!(true);
    j["auto_start_max"] = serde_json::json!(3);
    j["auto_start_every"] = serde_json::json!(120);
    j["secrets_allow"] = serde_json::json!(["op://dev/", "op://ci/"]);
    fs::write(&pj, j.to_string()).unwrap();
    fx.import().await;
    let t: toml::Table = fs::read_to_string(fx.personal("demo"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(t["auto_start"]["enabled"].as_bool(), Some(true));
    assert_eq!(t["auto_start"]["max"].as_integer(), Some(3));
    assert_eq!(t["auto_start"]["every"].as_str(), Some("120s"));
    let allow: Vec<&str> = t["guards"]["secrets_allow"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(allow, ["op://dev/", "op://ci/"]);
}

#[tokio::test]
async fn reimport_after_relaunch_and_close_inserts_nothing() {
    let fx = Fx::new().await;
    fx.import().await;
    let run = fx.run("demo", "T-1", RunKind::Work).await.unwrap();
    let before = fx.runs().await.len();
    // a fleet relaunch rewrites the bash dir's meta.json with its own launch id
    let mp = fx.bash.join("runs/demo/T-1/meta.json");
    let mut m: serde_json::Value = serde_json::from_str(&fs::read_to_string(&mp).unwrap()).unwrap();
    m["launch_id"] = serde_json::json!("22222222-2222-4222-8222-222222222222");
    m.as_object_mut().unwrap().remove("session_id");
    fs::write(&mp, m.to_string()).unwrap();
    for to in [RunState::Closing, RunState::Closed] {
        fx.store
            .transition(run.id, to, fleet_orchestrator::state::Cause::Close, None)
            .await
            .unwrap();
    }
    let rep = fx.import().await;
    assert_eq!(rep.runs, 0);
    assert_eq!(fx.runs().await.len(), before);
    let again = fx.run("demo", "T-1", RunKind::Work).await.unwrap();
    assert_eq!(again.state, RunState::Closed);
}

#[tokio::test]
async fn import_empty_secrets_allow_notes() {
    let fx = Fx::new().await;
    let lines = fx.plan().await.render();
    let note = |p: &str| {
        format!(
            "note: project {p} had an empty secrets_allow (allow all in the bash fleet); fleet 0.5 denies every op reference until [guards] secrets_allow lists prefixes, e.g. [\"op://\"]"
        )
    };
    assert!(lines.contains(&note("demo")), "{lines:?}");
    let rep = fx.import().await;
    assert!(rep.lines.contains(&note("demo")), "{:?}", rep.lines);
    // a listed secrets_allow draws no note
    let fx = Fx::new().await;
    let pj = fx.bash.join("projects/demo.json");
    let mut j: serde_json::Value = serde_json::from_str(&fs::read_to_string(&pj).unwrap()).unwrap();
    j["secrets_allow"] = serde_json::json!(["op://dev/"]);
    fs::write(&pj, j.to_string()).unwrap();
    let lines = fx.plan().await.render();
    assert!(!lines.contains(&note("demo")), "{lines:?}");
}

#[tokio::test]
async fn imported_queued_run_resolves_its_session_label_at_first_launch() {
    let fx = Fx::new().await;
    let queued = fx.bash.join("runs/side/GH-7/queued.json");
    let text = fs::read_to_string(&queued).unwrap();
    assert!(text.contains("session:side-1"));
    let mut q: serde_json::Value =
        serde_json::from_str(&text.replace("session:side-1", "side-label")).unwrap();
    // claude: the fixture has no opencode seed db
    q["args"] = serde_json::json!(["GH-7"]);
    fs::write(&queued, q.to_string()).unwrap();
    let rex = fx.dir.path().join("rex");
    fs::write(
        rex.join("sessions.json"),
        r#"{"sessions":[{"session_id":"S-side","label":"side-label"}]}"#,
    )
    .unwrap();
    fs::write(rex.join("strict_ids"), "").unwrap();
    fx.import().await;
    let q = fx.run("side", "GH-7", RunKind::Work).await.unwrap();
    assert_eq!(q.rex_session.as_deref(), Some("side-label"));
    spawn::launch(&fx.ctx, q.id, Cause::Scheduler)
        .await
        .unwrap();
    let run = fx.run("side", "GH-7", RunKind::Work).await.unwrap();
    assert_eq!(run.rex_session.as_deref(), Some("S-side"));
    let calls = fs::read_to_string(rex.join("calls.log")).unwrap();
    let opened = calls
        .lines()
        .any(|l| l.contains("window new") && l.contains("-s S-side"));
    let status = fs::read_to_string(PathBuf::from(&run.run_dir).join("status")).unwrap_or_default();
    assert!(opened, "{status}\n{calls}");
}
