//! `fleet health` fixes: shared output signal, project column, scan budget; stats MODEL width.
mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::clock::{Clock, SystemClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::health;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::{HealthReply, HealthRow};
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::stats::{StatsGroup, render};
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewLaunch, NewRun, Store};

async fn running(
    s: &TursoStore,
    dir: &std::path::Path,
    project: &str,
    ticket: &str,
    cwd: Option<&str>,
) {
    let run_dir = dir.join(format!("runs/{project}/{ticket}"));
    std::fs::create_dir_all(&run_dir).unwrap();
    let run = s
        .insert_run(NewRun {
            requires: Vec::new(),
            project: project.into(),
            ticket: ticket.into(),
            kind: RunKind::Work,
            parent_run: None,
            exec: ExecLevel::Local,
            exec_host: None,
            runtime: Some("claude".into()),
            persona: None,
            model: None,
            effort: None,
            cwd: cwd.map(Into::into),
            run_dir: run_dir.to_str().unwrap().into(),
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
        id: format!("L-{project}-{ticket}"),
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
}

async fn store(dir: &std::path::Path) -> TursoStore {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let s = TursoStore::open(&dir.join("fleet.db"), clock)
        .await
        .unwrap();
    for p in ["demo", "side"] {
        s.upsert_project(&Project {
            name: p.into(),
            root: dir.join(p),
        })
        .await
        .unwrap();
    }
    s
}

fn now() -> i64 {
    jiff::Timestamp::now().as_second()
}

#[tokio::test]
async fn rows_carry_project_and_render_shows_it() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    running(&s, t.path(), "demo", "T-1", None).await;
    running(&s, t.path(), "side", "T-1", None).await;
    let h = health::build(&s, &t.path().join("claude"), now(), 5, None)
        .await
        .unwrap();
    let mut ps: Vec<_> = h.rows.iter().map(|r| r.project.as_str()).collect();
    ps.sort();
    assert_eq!(ps, ["demo", "side"]);
    let text = health::render(&h);
    assert!(
        text.lines().nth(1).unwrap().starts_with("PROJECT"),
        "{text}"
    );
    assert!(text.contains("demo") && text.contains("side"), "{text}");
}

#[test]
fn render_widens_for_long_project_and_ticket() {
    let row = |p: &str, t: &str| HealthRow {
        project: p.into(),
        ticket: t.into(),
        runtime: "claude".into(),
        state: "running".into(),
        last_signal: 0,
        quiet: 0,
        nudges: 0,
        limited_until: None,
    };
    let h = HealthReply {
        now: 100,
        rows: vec![
            row("a-very-long-project", "DEMO-123456789012345"),
            row("demo", "T-1"),
        ],
        ..Default::default()
    };
    let text = health::render(&h);
    let cols: Vec<usize> = text
        .lines()
        .skip(1)
        .map(|l| l.find("claude").or_else(|| l.find("RUNTIME")).unwrap())
        .collect();
    assert!(cols.windows(2).all(|w| w[0] == w[1]), "{text}");
}

async fn old_beat(t: &std::path::Path) {
    let beat = t.join("runs/demo/T-1/beat");
    std::fs::write(&beat, "x").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&beat)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(3000))
        .unwrap();
}

/// `now` two hours ahead of the launch start; a transcript written ten minutes before it.
fn transcript_ten_min_before(home: &std::path::Path, n: i64) {
    let proj = home.join("projects/x");
    std::fs::create_dir_all(&proj).unwrap();
    let f = proj.join("L-demo-T-1.jsonl");
    std::fs::write(&f, "x").unwrap();
    let back = SystemTime::now() + Duration::from_secs(7200 - 600);
    let _ = n;
    std::fs::File::options()
        .write(true)
        .open(&f)
        .unwrap()
        .set_modified(back)
        .unwrap();
}

#[tokio::test]
async fn transcript_activity_counts() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    running(&s, t.path(), "demo", "T-1", None).await;
    let home = t.path().join("claude");
    old_beat(t.path()).await;
    let n = now() + 7200;
    // no transcript: quiet since the launch start, two hours
    let h = health::build(&s, &home, n, 0, None).await.unwrap();
    assert!(h.rows[0].quiet >= 119, "{}", h.rows[0].quiet);
    transcript_ten_min_before(&home, n);
    let h = health::build(&s, &home, n, 0, None).await.unwrap();
    assert!(
        (9..=11).contains(&h.rows[0].quiet),
        "transcript must answer: {}",
        h.rows[0].quiet
    );
}

#[tokio::test]
async fn overrun_scan_keeps_cheap_signals() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    let wt = t.path().join("wt");
    std::fs::create_dir_all(&wt).unwrap();
    running(&s, t.path(), "demo", "T-1", wt.to_str()).await;
    let home = t.path().join("claude");
    old_beat(t.path()).await;
    let n = now() + 7200;
    transcript_ten_min_before(&home, n);
    // zero budget: the worktree part is skipped, the transcript still answers
    let h = health::build_with_budget(&s, &home, n, 0, None, Duration::ZERO)
        .await
        .unwrap();
    assert!((9..=11).contains(&h.rows[0].quiet), "{}", h.rows[0].quiet);
    // a scan that never finishes in time: same answer
    let slow: health::Scan = Arc::new(|_, _| {
        std::thread::sleep(Duration::from_millis(800));
        None
    });
    let h = health::build_with_scan(&s, &home, n, 0, None, Duration::from_millis(100), slow)
        .await
        .unwrap();
    assert!((9..=11).contains(&h.rows[0].quiet), "{}", h.rows[0].quiet);
}

#[tokio::test]
async fn scans_share_one_total_budget() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    let wt = t.path().join("wt");
    std::fs::create_dir_all(&wt).unwrap();
    for i in 0..5 {
        running(&s, t.path(), "demo", &format!("T-{i}"), wt.to_str()).await;
    }
    let slow: health::Scan = Arc::new(|_, _| {
        std::thread::sleep(Duration::from_millis(300));
        None
    });
    let start = std::time::Instant::now();
    let h = health::build_with_scan(
        &s,
        &t.path().join("claude"),
        now(),
        0,
        None,
        Duration::from_millis(400),
        slow,
    )
    .await
    .unwrap();
    assert_eq!(h.rows.len(), 5);
    // five sequential 300 ms scans would take 1.5 s; concurrent ones share the 400 ms budget
    assert!(
        start.elapsed() < Duration::from_millis(1000),
        "{:?}",
        start.elapsed()
    );
}

async fn twelve_runs(s: &TursoStore, dir: &std::path::Path) {
    let wt = dir.join("wt");
    std::fs::create_dir_all(&wt).unwrap();
    for i in 0..12 {
        running(s, dir, "demo", &format!("T-{i}"), wt.to_str()).await;
    }
}

#[tokio::test]
async fn runs_past_the_cap_wait_for_a_slot_and_are_scanned() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    twelve_runs(&s, t.path()).await;
    // every scan reports a stamp an hour past anything the cheap signal sees
    let stamp = jiff::Timestamp::now().as_second() + 3600;
    let fast: health::Scan = Arc::new(move |_, _| {
        std::thread::sleep(Duration::from_millis(20));
        jiff::Timestamp::from_second(stamp).ok()
    });
    let h = health::build_with_scan(
        &s,
        &t.path().join("claude"),
        stamp + 3600,
        0,
        None,
        support::WAIT,
        fast,
    )
    .await
    .unwrap();
    assert_eq!(h.rows.len(), 12);
    assert!(
        h.rows.iter().all(|r| r.last_signal == stamp),
        "{:?}",
        h.rows
            .iter()
            .map(|r| r.last_signal - stamp)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn runs_past_the_deadline_fall_back_to_cheap_signals() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    twelve_runs(&s, t.path()).await;
    let stamp = jiff::Timestamp::now().as_second() + 3600;
    let slow: health::Scan = Arc::new(move |_, _| {
        std::thread::sleep(Duration::from_millis(400));
        jiff::Timestamp::from_second(stamp).ok()
    });
    let start = std::time::Instant::now();
    let h = health::build_with_scan(
        &s,
        &t.path().join("claude"),
        stamp + 3600,
        0,
        None,
        Duration::from_millis(600),
        slow,
    )
    .await
    .unwrap();
    assert!(
        start.elapsed() < Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
    let scanned = h.rows.iter().filter(|r| r.last_signal == stamp).count();
    // 8 slots, 400 ms per scan: only the first wave fits the 600 ms deadline
    assert!((1..12).contains(&scanned), "{scanned}");
    assert!(h.rows.iter().any(|r| r.last_signal != stamp));
}

#[tokio::test]
async fn cheap_signal_ignores_the_worktree() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    let wt = t.path().join("wt");
    std::fs::create_dir_all(&wt).unwrap();
    let f = wt.join("f.txt");
    std::fs::write(&f, "x").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&f)
        .unwrap()
        .set_modified(SystemTime::now() + Duration::from_secs(3600))
        .unwrap();
    running(&s, t.path(), "demo", "T-1", wt.to_str()).await;
    let run = s.list_runs(Default::default()).await.unwrap().remove(0);
    let launch = s.latest_launch(run.id).await.unwrap().unwrap();
    let home = t.path().join("claude");
    let n = now() + 7200;
    let cheap = health::last_output_cheap(&run, &launch, &home);
    let scan = health::worktree_output(&run, n).expect("file stamp");
    // the worktree write is an hour newer than anything the cheap signal can see
    assert!(
        scan.as_second() - cheap.as_second() >= 3000,
        "{cheap} {scan}"
    );
    assert_eq!(health::last_output(&run, &launch, &home, n), scan);
}

#[tokio::test]
async fn health_reads_launch_home() {
    let t = tempfile::tempdir().unwrap();
    let s = store(t.path()).await;
    running(&s, t.path(), "demo", "T-1", None).await;
    let run = s.list_runs(Default::default()).await.unwrap().remove(0);
    let mut launch = s.latest_launch(run.id).await.unwrap().unwrap();
    let account = t.path().join("claude-b");
    let projects = account.join("projects/-p");
    std::fs::create_dir_all(&projects).unwrap();
    let f = projects.join("sess-1.jsonl");
    std::fs::write(&f, "x").unwrap();
    let stamp = now() + 3600;
    std::fs::File::options()
        .write(true)
        .open(&f)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(stamp as u64))
        .unwrap();
    launch.claude_home = Some(account.display().to_string());
    launch.session_id = Some("sess-1".into());
    let default_home = t.path().join("claude");
    assert_eq!(
        health::last_output_cheap(&run, &launch, &default_home).as_second(),
        stamp
    );
}

#[test]
fn stats_model_column_grows_for_long_model_names() {
    let g = |m: &str| StatsGroup {
        runtime: "opencode".into(),
        persona: "coder".into(),
        model: m.into(),
        n: 1,
        pass: 1,
        fail: 0,
        abandoned: 0,
        relaunched: 0,
        unverified: 0,
        stopped: 0,
        pass_rate: Some(100),
        median_min: 1.0,
        mean_launches: 1.0,
        mean_messages: 1.0,
        tokens: 5,
        account: None,
        cswap_pct: None,
    };
    let text = render(&[g("fake/a-model-name-longer-than-18"), g("fake/model-a")]);
    let ends: Vec<usize> = text
        .lines()
        .take(3)
        // End of the right-aligned N column: header "N", rows "1".
        .map(|l| {
            l.find(" N PASS")
                .map(|i| i + 2)
                .or_else(|| l.find("  1    1").map(|i| i + 3))
                .unwrap()
        })
        .collect();
    assert!(ends.windows(2).all(|w| w[0] == w[1]), "{text}");
}
