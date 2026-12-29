//! fleetd against a mocked GitHub: it finds the PR of a work run's branch, reads its red
//! checks and tells the worker, authenticated with the token from the environment.
mod fake_store;
mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fake_store::RecordingNotifier;
use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config;
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::protocol::SpawnParams;
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::{self, SpawnCtx};
use fleet_orchestrator::store::Store;
use serde_json::{Value, json};
use support::TestEnv;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            files_under(&p, out);
        } else {
            out.push(p);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleetd_watches_pr_and_says_on_red() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let root = t.join("demo");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    fs::write(
        root.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    fs::write(root.join("f.txt"), "x\n").unwrap();
    git(&root, &["add", "f.txt"]);
    git(&root, &["commit", "-q", "-m", "init"]);
    git(&root, &["checkout", "-q", "-b", "fleet/T-1"]);
    git(
        &root,
        &["remote", "add", "origin", "git@github.com:demo/side.git"],
    );
    let sha = git(&root, &["rev-parse", "HEAD"]);

    let rexdir = t.join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    fs::create_dir_all(t.join("config")).unwrap();
    fs::write(
        t.join("config/config.toml"),
        "[timers]\ntick = \"1s\"\n\n[checks]\npoll = \"1s\"\n",
    )
    .unwrap();
    let fake_rex = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");

    // seed a running work run through the real spawn path, then let fleetd take over
    let vars = env.env_vars();
    // an inherited FLEET_BIN is only kept when it exists
    std::fs::create_dir_all(t.join("bin")).unwrap();
    std::fs::write(t.join("bin/fleet"), "").unwrap();
    let paths = Paths::from_lookup(|k| {
        vars.iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.clone())
            .or_else(|| (k == "FLEET_BIN").then(|| t.join("bin/fleet").display().to_string()))
    });
    fs::create_dir_all(&paths.state_dir).unwrap();
    let run_dir;
    {
        let clock = Arc::new(SystemClock);
        let store = fake_store::open(&paths.state_dir, clock.clone()).await;
        let cfg = config::embedded_default().unwrap();
        let cfg2 = cfg.clone();
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(RexCli::new(fake_rex.clone()).with_env("FAKE_REX_DIR", &rexdir)),
            notifier: Arc::new(RecordingNotifier::default()),
            clock: clock.clone(),
            paths: paths.clone(),
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: fleet_orchestrator::events::Hub::new(store.clone(), clock),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        let project = Project {
            name: "demo".into(),
            root: root.clone(),
        };
        let p = SpawnParams {
            manager: None,
            host: None,
            account: None,
            requires: None,
            project_root: root.display().to_string(),
            ticket: "T-1".into(),
            runtime: None,
            persona: None,
            model: None,
            effort: None,
            exec: None,
            brief_path: None,
            goal: None,
            worktree: None,
            cwd: Some(root.display().to_string()),
            rex_session: Some("S-test".into()),
            force: false,
            rounds: None,
        };
        let run = spawn::prepare_run(&ctx, &project, &cfg, &p).await.unwrap();
        if let Some(h) = spawn::start(&ctx, run.id).await.unwrap() {
            h.await.unwrap();
        }
        run_dir = store.get_run(run.id).await.unwrap().run_dir;
    }

    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/demo/side/pulls"))
        .and(query_param("head", "demo:fleet/T-1"))
        .and(query_param("state", "all"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
            "number": 7, "state": "open", "merged_at": null,
            "head": {"sha": sha, "ref": "fleet/T-1"},
            "base": {"ref": "main"},
        }])))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/repos/demo/side/commits/{sha}/check-runs")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_count": 1,
            "check_runs": [{
                "id": 12, "name": "test", "status": "completed", "conclusion": "failure",
                "details_url": "https://github.com/demo/side/actions/runs/500/job/12",
            }],
        })))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/repos/demo/side/commits/{sha}/status")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"statuses": []})))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/repos/demo/side/branches/main/protection/required_status_checks",
        ))
        .respond_with(
            ResponseTemplate::new(404).set_body_json(json!({"message": "Branch not protected"})),
        )
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/demo/side/actions/jobs/12/logs"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string("error[E0308]: mismatched types\n"),
        )
        .mount(&gh)
        .await;

    let mut cmd = env.fleetd_command();
    cmd.env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("FLEET_REX_BIN", &fake_rex)
        .env("FAKE_REX_DIR", &rexdir)
        .env("FLEET_GITHUB_API", gh.uri())
        .env("FLEET_GITHUB_TOKEN", "test-token");
    let daemon = support::ChildGuard(cmd.spawn().expect("spawn fleetd"));
    let deadline = Instant::now() + support::WAIT;
    let sent = rexdir.join("sent.log");
    loop {
        if fs::read_to_string(&sent).is_ok_and(|s| s.contains("ci-failure.md")) {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "no paste naming ci-failure.md within {:?}",
            support::WAIT
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let out = env
        .fleet(&["get", "T-1"])
        .current_dir(&root)
        .output()
        .unwrap();
    let v: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("get: {e}: {}", String::from_utf8_lossy(&out.stderr)));
    assert_eq!(v["checks"], "red", "{v}");
    assert_eq!(v["pr"], 7, "{v}");
    assert!(
        fs::read_to_string(Path::new(&run_dir).join("ci-failure.md"))
            .unwrap()
            .contains("error[E0308]: mismatched types")
    );
    drop(daemon);

    let reqs = gh.received_requests().await.unwrap();
    assert!(!reqs.is_empty());
    for r in &reqs {
        let auth = r
            .headers
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_string());
        assert_eq!(
            auth.as_deref(),
            Some("Bearer test-token"),
            "{} {}",
            r.method,
            r.url
        );
    }
    // the token is in no file under the state dir
    let mut files = Vec::new();
    files_under(&t.join("state"), &mut files);
    assert!(!files.is_empty());
    for f in files {
        if let Ok(bytes) = fs::read(&f) {
            assert!(
                !bytes.windows(10).any(|w| w == b"test-token"),
                "token found in {}",
                f.display()
            );
        }
    }
}

fn side() -> fleet_orchestrator::forge::RepoRef {
    fleet_orchestrator::forge::RepoRef::from_remote("git@github.com:demo/side.git").unwrap()
}

#[tokio::test]
async fn unreadable_branch_protection_counts_every_check() {
    use fleet_orchestrator::forge::{Forge, GithubForge};
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(
            "/repos/demo/side/branches/main/protection/required_status_checks",
        ))
        .respond_with(
            ResponseTemplate::new(403).set_body_json(json!({"message": "Resource not accessible"})),
        )
        .mount(&gh)
        .await;
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    // twice: the second call must not error either
    for _ in 0..2 {
        assert_eq!(forge.required(&side(), "main").await.unwrap(), None);
    }
}

#[tokio::test]
async fn rerun_of_a_running_workflow_is_told_apart() {
    use fleet_orchestrator::forge::{Forge, GithubForge, Rerun};
    let gh = MockServer::start().await;
    for (run, message) in [
        (1, "The workflow run containing this job is already running"),
        (2, "Resource not accessible by integration"),
    ] {
        Mock::given(method("POST"))
            .and(path(format!(
                "/repos/demo/side/actions/runs/{run}/rerun-failed-jobs"
            )))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({"message": message})))
            .mount(&gh)
            .await;
    }
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    let got = forge.rerun_failed(&side(), 1).await.unwrap();
    assert_eq!(got, Rerun::StillRunning);
    assert!(forge.rerun_failed(&side(), 2).await.is_err());
}

/// Only a log GitHub does not have is `NotFound`; anything else is a failed read.
#[tokio::test]
async fn a_job_without_a_log_is_not_found() {
    use fleet_orchestrator::Error;
    use fleet_orchestrator::forge::{Forge, GithubForge};
    let gh = MockServer::start().await;
    for (job, status) in [(1, 404), (2, 410), (3, 500)] {
        Mock::given(method("GET"))
            .and(path(format!("/repos/demo/side/actions/jobs/{job}/logs")))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({"message": "gone"})))
            .mount(&gh)
            .await;
    }
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    for job in [1, 2] {
        let e = forge.job_log_tail(&side(), job, 10).await.unwrap_err();
        assert!(matches!(e, Error::NotFound(_)), "{e:?}");
    }
    let e = forge.job_log_tail(&side(), 3, 10).await.unwrap_err();
    assert!(!matches!(e, Error::NotFound(_)), "{e:?}");
}

#[tokio::test]
async fn refused_merge_is_a_lasting_refusal() {
    use fleet_orchestrator::Error;
    use fleet_orchestrator::forge::{Forge, GithubForge};
    let gh = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path("/repos/demo/side/pulls/7/merge"))
        .respond_with(
            ResponseTemplate::new(405)
                .set_body_json(json!({"message": "Pull Request is not mergeable"})),
        )
        .mount(&gh)
        .await;
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    let e = forge.merge(&side(), 7, "abc").await.unwrap_err();
    assert!(
        matches!(e, Error::MergeRefused(ref m) if m.contains("not mergeable")),
        "{e:?}"
    );
}

#[tokio::test]
async fn pr_state_and_title_and_visibility() {
    use fleet_orchestrator::forge::{Forge, GithubForge, PrState};
    let gh = MockServer::start().await;
    let pull = |n: u64, state: &str, merged: Option<&str>| {
        Mock::given(method("GET"))
            .and(path(format!("/repos/demo/side/pulls/{n}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"number": n, "title": format!("title {n}"), "state": state, "merged_at": merged}),
            ))
    };
    pull(1, "open", None).mount(&gh).await;
    pull(2, "closed", Some("2026-12-19T10:00:00Z"))
        .mount(&gh)
        .await;
    pull(3, "closed", None).mount(&gh).await;
    Mock::given(method("GET"))
        .and(path("/repos/demo/side"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"private": false})))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/demo/hidden"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"private": true})))
        .mount(&gh)
        .await;
    let forge = GithubForge::new(Some(&gh.uri()), "t").unwrap();
    assert_eq!(forge.pr_state(&side(), 1).await.unwrap(), PrState::Open);
    assert_eq!(forge.pr_state(&side(), 2).await.unwrap(), PrState::Merged);
    assert_eq!(forge.pr_state(&side(), 3).await.unwrap(), PrState::Closed);
    assert_eq!(forge.pr_title(&side(), 2).await.unwrap(), "title 2");
    assert!(forge.repo_is_public(&side()).await.unwrap());
    let hidden =
        fleet_orchestrator::forge::RepoRef::from_remote("git@github.com:demo/hidden.git").unwrap();
    assert!(!forge.repo_is_public(&hidden).await.unwrap());
}

#[tokio::test]
async fn review_sync_runs_without_open_run_and_is_throttled() {
    use fleet_orchestrator::checks::Runner;
    use fleet_orchestrator::clock::FakeClock;
    use fleet_orchestrator::store::{NewReviewItem, ReviewKind, ReviewState};
    let env = TestEnv::new();
    let gh = MockServer::start().await;
    for n in [1u64, 2] {
        Mock::given(method("GET"))
            .and(path(format!("/repos/demo/side/pulls/{n}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"number": n, "title": "t", "state": "open", "merged_at": null}),
            ))
            .mount(&gh)
            .await;
    }
    // SAFETY: nextest runs each test in its own process, before the runner starts threads.
    unsafe {
        std::env::set_var("FLEET_GITHUB_TOKEN", "t");
        std::env::set_var("FLEET_GITHUB_API", gh.uri());
    }
    let t = env.temp.path().to_path_buf();
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(&t, clock.clone()).await;
    for n in [1u64, 2] {
        store
            .add_review_item(NewReviewItem {
                project: "demo".into(),
                run_id: None,
                ticket: format!("T-{n}"),
                kind: ReviewKind::Pr,
                url: format!("https://github.com/demo/side/pull/{n}"),
                title: "t".into(),
                note: String::new(),
                state: ReviewState::Pending,
                reason: String::new(),
            })
            .await
            .unwrap();
    }
    let vars = env.env_vars();
    let paths = Paths::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()));
    let cfg = config::embedded_default().unwrap();
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(RexCli::new(PathBuf::from("/nonexistent/rex"))),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(move |_| cfg.clone()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    let runner = Runner::new();
    async fn calls(gh: &MockServer) -> usize {
        gh.received_requests().await.unwrap().len()
    }
    // no open run, two queued PRs: the sync runs (C21), one call per item
    runner.run_once(&ctx).await;
    assert_eq!(calls(&gh).await, 2);
    // 5 s later: throttled, no new call
    clock.advance(Duration::from_secs(5));
    runner.run_once(&ctx).await;
    assert_eq!(calls(&gh).await, 2);
    // past 300 s: another pass
    clock.advance(Duration::from_secs(300));
    runner.run_once(&ctx).await;
    assert_eq!(calls(&gh).await, 4);
}

#[tokio::test]
async fn poll_calls_per_pr_pinned() {
    use fleet_orchestrator::checks::Checker;
    use fleet_orchestrator::forge::GithubForge;
    use wiremock::matchers::header_exists;

    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    let root = t.join("demo");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    fs::write(
        root.join(".fleet/tickets/T-1.md"),
        "---\nid: T-1\ntitle: Fix the thing\nstate: ready\n---\n\nDo it.\n",
    )
    .unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    fs::write(root.join("f.txt"), "x\n").unwrap();
    git(&root, &["add", "f.txt"]);
    git(&root, &["commit", "-q", "-m", "init"]);
    git(&root, &["checkout", "-q", "-b", "fleet/T-1"]);
    git(
        &root,
        &["remote", "add", "origin", "git@github.com:demo/side.git"],
    );
    let sha = git(&root, &["rev-parse", "HEAD"]);
    let rexdir = t.join("rex");
    fs::create_dir_all(&rexdir).unwrap();
    let fake_rex = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
    let vars = env.env_vars();
    // an inherited FLEET_BIN is only kept when it exists
    std::fs::create_dir_all(t.join("bin")).unwrap();
    std::fs::write(t.join("bin/fleet"), "").unwrap();
    let paths = Paths::from_lookup(|k| {
        vars.iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.clone())
            .or_else(|| (k == "FLEET_BIN").then(|| t.join("bin/fleet").display().to_string()))
    });
    fs::create_dir_all(&paths.state_dir).unwrap();
    let clock = Arc::new(fleet_orchestrator::clock::FakeClock::new(
        "2020-01-01T00:00:00Z".parse().unwrap(),
    ));
    let store = fake_store::open(&paths.state_dir, clock.clone()).await;
    let cfg = config::embedded_default().unwrap();
    let cfg2 = cfg.clone();
    let ctx = SpawnCtx {
        store: store.clone(),
        term: Arc::new(RexCli::new(fake_rex).with_env("FAKE_REX_DIR", &rexdir)),
        notifier: Arc::new(RecordingNotifier::default()),
        clock: clock.clone(),
        paths,
        cfg_for: Arc::new(move |_| cfg2.clone()),
        hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    let project = Project {
        name: "demo".into(),
        root: root.clone(),
    };
    let p = SpawnParams {
        manager: None,
        host: None,
        account: None,
        requires: None,
        project_root: root.display().to_string(),
        ticket: "T-1".into(),
        runtime: None,
        persona: None,
        model: None,
        effort: None,
        exec: None,
        brief_path: None,
        goal: None,
        worktree: None,
        cwd: Some(root.display().to_string()),
        rex_session: Some("S-test".into()),
        force: false,
        rounds: None,
    };
    let run = spawn::prepare_run(&ctx, &project, &cfg, &p).await.unwrap();
    if let Some(h) = spawn::start(&ctx, run.id).await.unwrap() {
        h.await.unwrap();
    }

    let gh = MockServer::start().await;
    // a repeat request with a validator is answered 304 (mounted first: it wins)
    Mock::given(method("GET"))
        .and(header_exists("if-none-match"))
        .respond_with(ResponseTemplate::new(304))
        .mount(&gh)
        .await;
    let ok = |body: Value| {
        ResponseTemplate::new(200)
            .insert_header("etag", "\"v1\"")
            .set_body_json(body)
    };
    Mock::given(method("GET"))
        .and(path("/user"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"login": "fleet-bot"})))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/demo/side/pulls"))
        .respond_with(ok(json!([{
            "number": 7, "state": "open", "merged_at": null,
            "head": {"sha": sha, "ref": "fleet/T-1"},
            "base": {"ref": "main"},
        }])))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/repos/demo/side/commits/{sha}/check-runs")))
        .respond_with(ok(json!({"total_count": 1, "check_runs": [{
            "id": 12, "name": "test", "status": "in_progress", "conclusion": null,
        }]})))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/repos/demo/side/commits/{sha}/status")))
        .respond_with(ok(json!({"statuses": []})))
        .mount(&gh)
        .await;
    Mock::given(method("GET"))
        .and(path(
            "/repos/demo/side/branches/main/protection/required_status_checks",
        ))
        .respond_with(ok(json!({"contexts": ["test"], "checks": []})))
        .mount(&gh)
        .await;
    for tail in ["pulls/7/reviews", "pulls/7/comments", "issues/7/comments"] {
        Mock::given(method("GET"))
            .and(path(format!("/repos/demo/side/{tail}")))
            .respond_with(ok(json!([])))
            .mount(&gh)
            .await;
    }

    let forge = GithubForge::new(Some(&gh.uri()), "t")
        .unwrap()
        .with_clock(clock.clone());
    let checker = Checker::new();
    let mut seen = 0usize;
    for n in 0..3 {
        if n > 0 {
            clock.advance(Duration::from_secs(61));
        }
        checker.tick(&ctx, &forge).await.unwrap();
        let reqs = gh.received_requests().await.unwrap();
        let tick: Vec<_> = reqs[seen..]
            .iter()
            .filter(|r| r.url.path() != "/user")
            .collect();
        seen = reqs.len();
        assert!(tick.len() <= 7, "tick {n}: {} requests", tick.len());
        assert!(tick.len() >= 6, "tick {n}: {} requests", tick.len());
        if n > 0 {
            for r in &tick {
                assert!(
                    r.headers.contains_key("if-none-match"),
                    "tick {n}: {} is not conditional",
                    r.url
                );
            }
        }
    }
    let users = gh
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == "/user")
        .count();
    assert_eq!(users, 1);
}
