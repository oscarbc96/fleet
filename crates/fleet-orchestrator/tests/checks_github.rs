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
    let paths = Paths::from_lookup(|k| {
        vars.iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.clone())
            .or_else(|| (k == "FLEET_BIN").then(|| t.join("bin/fleet-next").display().to_string()))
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
        };
        let project = Project {
            name: "demo".into(),
            root: root.clone(),
        };
        let p = SpawnParams {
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
    let mut child = cmd.spawn().expect("spawn fleetd");
    let deadline = Instant::now() + Duration::from_secs(10);
    let sent = rexdir.join("sent.log");
    loop {
        if fs::read_to_string(&sent).is_ok_and(|s| s.contains("ci-failure.md")) {
            break;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("no paste naming ci-failure.md within 10 s");
        }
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
    let _ = child.kill();
    let _ = child.wait();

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
