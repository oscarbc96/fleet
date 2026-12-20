//! `fleet review` on the store: add, list, move, sync, render and open, through fleetd and with
//! it down (read-only commands only).
mod support;

use std::path::{Path, PathBuf};
use std::process::Command;

use predicates::prelude::*;
use serde_json::json;
use support::{Fleetd, TestEnv};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn git_repo(env: &TestEnv, name: &str) -> PathBuf {
    let root = env.temp.path().join(name);
    std::fs::create_dir_all(&root).unwrap();
    let ok = Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
    root
}

/// Keep the janitor quiet: on a full disk it files its own decision item and shifts the ids.
fn quiet_janitor(env: &TestEnv) {
    let dir = env.temp.path().join("config");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("config.toml"), "[janitor]\nfree_gb_min = 0.0001\n").unwrap();
}

fn review(env: &TestEnv, cwd: &Path, args: &[&str]) -> assert_cmd::Command {
    let mut a = vec!["review"];
    a.extend_from_slice(args);
    let mut c = env.fleet(&a);
    c.current_dir(cwd);
    c
}

fn stdout(mut c: assert_cmd::Command) -> String {
    let o = c.assert().success().get_output().clone();
    String::from_utf8(o.stdout).unwrap()
}

const URL: &str = "https://github.com/example-org/demo/pull/7";

#[test]
fn add_then_ls() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    let out = stdout(review(
        &env,
        &repo,
        &[
            "add", "T-1", "--url", URL, "--title", "Fix it", "--note", "see PR",
        ],
    ));
    assert_eq!(out, format!("#1 pending: T-1 {URL}\n"));
    let out = stdout(review(&env, &repo, &["ls"]));
    assert_eq!(out, format!("#1  pending  demo  T-1  pr  {URL}  Fix it\n"));
    assert!(!out.contains("bash queue"));
}

#[tokio::test(flavor = "multi_thread")]
async fn add_pr_title_from_forge() {
    let gh = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/example-org/demo/pulls/7"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"title": "Add the thing", "state": "open"})),
        )
        .mount(&gh)
        .await;
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let mut cmd = env.fleetd_command();
    cmd.env("FLEET_GITHUB_API", gh.uri())
        .env("FLEET_GITHUB_TOKEN", "test-token");
    let child = cmd.spawn().expect("spawn fleetd");
    let socket = env.socket_path();
    let d = Fleetd { child, socket };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::os::unix::net::UnixStream::connect(&d.socket).is_err() {
        assert!(std::time::Instant::now() < deadline, "fleetd did not start");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (e, r) = (&env, &repo);
    tokio::task::block_in_place(|| {
        stdout(review(e, r, &["add", "T-1", "--url", URL]));
        // a URL the forge does not know leaves the title empty and still queues the item
        let out = stdout(review(
            e,
            r,
            &[
                "add",
                "T-2",
                "--url",
                "https://github.com/example-org/demo/pull/8",
            ],
        ));
        assert!(out.starts_with("#2 pending: T-2"), "{out}");
        let out = stdout(review(e, r, &["ls"]));
        assert!(out.contains("Add the thing"), "{out}");
        assert!(
            out.lines().nth(1).unwrap().trim_end().ends_with("pull/8"),
            "{out}"
        );
    });
    drop(d);
}

#[test]
fn duplicate_exit_0() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "t"],
    ));
    let out = stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "t"],
    ));
    assert_eq!(out, format!("already pending: {URL}\n"));
    review(&env, &repo, &["changes", "#1", "redo"])
        .assert()
        .success();
    let out = stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "t"],
    ));
    assert_eq!(
        out,
        format!(
            "item #1 is in changes: use {} review reopen '#1'\n",
            fleet_orchestrator::BIN_NAME
        )
    );
    let out = stdout(review(
        &env,
        &repo,
        &[
            "fyi",
            "T-9",
            "--url",
            "https://x/y",
            "--kind",
            "ticket",
            "--title",
            "t",
        ],
    ));
    assert_eq!(out, "#2 fyi: T-9 https://x/y\n");
    let out = stdout(review(
        &env,
        &repo,
        &["fyi", "T-9", "--url", "https://x/y", "--kind", "ticket"],
    ));
    assert_eq!(out, "already fyi: https://x/y\n");
}

#[test]
fn changes_emits_event_visible_to_manager() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "t"],
    ));
    let out = stdout(review(&env, &repo, &["changes", "#1", "rename the flag"]));
    assert_eq!(out, "#1 T-1 -> changes\n");
    let ev = stdout(env.fleet(&["events", "--last", "10"]));
    assert!(ev.contains("CHANGES T-1"), "{ev}");
    assert!(ev.contains("rename the flag"), "{ev}");
}

#[test]
fn done_seen_reopen_outputs() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "t"],
    ));
    assert_eq!(
        stdout(review(&env, &repo, &["done", "T-1", "lgtm"])),
        "#1 T-1 -> reviewed\n"
    );
    assert_eq!(
        stdout(review(&env, &repo, &["reopen", URL, "again"])),
        "#1 T-1 -> pending\n"
    );
    assert_eq!(
        stdout(review(&env, &repo, &["done", "#1"])),
        "#1 T-1 -> reviewed\n"
    );
    stdout(review(
        &env,
        &repo,
        &["fyi", "T-2", "--url", "https://x/2", "--kind", "ticket"],
    ));
    stdout(review(
        &env,
        &repo,
        &["fyi", "T-3", "--url", "https://x/3", "--kind", "ticket"],
    ));
    assert_eq!(
        stdout(review(&env, &repo, &["seen", "#2"])),
        "#2 T-2 -> seen\n"
    );
    assert_eq!(
        stdout(review(&env, &repo, &["seen", "--all"])),
        "all FYI marked seen\n"
    );
    let out = stdout(review(&env, &repo, &["ls", "--all"]));
    assert!(out.contains("seen") && !out.contains("fyi"), "{out}");
    review(&env, &repo, &["done", "#99"])
        .assert()
        .failure()
        .code(1);
    review(&env, &repo, &["changes", "#1"]).assert().failure();
}

#[test]
fn here_filters_project() {
    let env = TestEnv::new();
    let demo = git_repo(&env, "demo");
    let side = git_repo(&env, "side");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    stdout(review(
        &env,
        &demo,
        &["add", "T-1", "--url", "https://x/1", "--kind", "ticket"],
    ));
    stdout(review(
        &env,
        &side,
        &["add", "T-2", "--url", "https://x/2", "--kind", "ticket"],
    ));
    let all = stdout(review(&env, &demo, &["ls"]));
    assert!(all.contains("T-1") && all.contains("T-2"), "{all}");
    let here = stdout(review(&env, &demo, &["ls", "--here"]));
    assert!(here.contains("T-1") && !here.contains("T-2"), "{here}");
}

#[test]
fn ls_shows_bash_count() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let bash = env.temp.path().join("bash");
    std::fs::create_dir_all(&bash).unwrap();
    std::fs::write(
        bash.join("review.jsonl"),
        "{\"n\":1,\"state\":\"pending\"}\n{\"n\":2,\"state\":\"pending\"}\n{\"n\":3,\"state\":\"changes\"}\n{\"n\":4,\"state\":\"reviewed\"}\n",
    )
    .unwrap();
    let out = stdout(review(&env, &repo, &["ls"]));
    assert_eq!(out, "bash queue: 2 pending (read-only)\n");
}

#[test]
fn ls_works_with_fleetd_down() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    {
        quiet_janitor(&env);
        let _d = env.start_fleetd();
        stdout(review(
            &env,
            &repo,
            &["add", "T-1", "--url", URL, "--title", "t"],
        ));
    }
    // fleetd is gone: the database is read directly
    for _ in 0..100 {
        if !env.socket_path().exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    review(&env, &repo, &["ls"])
        .assert()
        .success()
        .stdout(predicate::str::contains("T-1"))
        .stderr(predicate::str::starts_with("fleetd down: read-only view\n"));
    review(&env, &repo, &["render"])
        .assert()
        .success()
        .stdout(predicate::str::ends_with("REVIEW.md\n"));
    assert!(
        std::fs::read_to_string(env.temp.path().join("state/REVIEW.md"))
            .unwrap()
            .contains("T-1")
    );
}

#[test]
fn add_with_fleetd_down_refuses() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    review(&env, &repo, &["add", "T-1", "--url", URL])
        .assert()
        .failure()
        .code(1)
        .stderr(predicate::str::contains(
            fleet_orchestrator::hints::NOT_RUNNING,
        ));
    review(&env, &repo, &["done", "#1"])
        .assert()
        .failure()
        .code(1);
    review(&env, &repo, &["sync"]).assert().failure().code(1);
}

#[test]
fn review_md_rewritten_on_change() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    let md = env.temp.path().join("state/REVIEW.md");
    stdout(review(
        &env,
        &repo,
        &["add", "T-1", "--url", URL, "--title", "first"],
    ));
    let text = std::fs::read_to_string(&md).unwrap();
    assert!(text.contains("- [ ] #1 **T-1**"), "{text}");
    stdout(review(&env, &repo, &["done", "#1", "ok"]));
    let text = std::fs::read_to_string(&md).unwrap();
    assert!(text.contains("- [x] #1 demo **T-1**"), "{text}");
    let out = stdout(review(&env, &repo, &["render"]));
    assert_eq!(out.trim(), md.to_string_lossy());
}

#[test]
fn open_calls_rex_open() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let log = env.temp.path().join("rex-calls.log");
    let rex = env.temp.path().join("rex-fake");
    std::fs::write(
        &rex,
        format!("#!/bin/sh\necho \"$*\" >> '{}'\n", log.display()),
    )
    .unwrap();
    std::fs::set_permissions(&rex, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    // fleetd down: rendered from the read-only store
    review(&env, &repo, &["open"])
        .env("FLEET_REX_BIN", &rex)
        .assert()
        .success()
        .stdout("");
    let calls = std::fs::read_to_string(&log).unwrap();
    let md = env.temp.path().join("state/REVIEW.md");
    assert_eq!(calls.trim(), format!("open {}", md.display()));
    assert!(md.exists());
    // rex missing: FLEET_OPEN_BIN is tried, and the path is printed only when that fails too
    let host_log = env.temp.path().join("host-calls.log");
    review(&env, &repo, &["open"]).assert().success().stdout("");
    assert!(
        std::fs::read_to_string(&host_log)
            .unwrap()
            .contains(&format!("open {}", md.display()))
    );
    review(&env, &repo, &["open"])
        .env("FLEET_OPEN_BIN", "/nonexistent/open")
        .assert()
        .success()
        .stdout(format!("{}\n", md.display()));
}

/// Two adds without --title share one GitHub client: 1Password is asked for the token once.
#[tokio::test(flavor = "multi_thread")]
async fn adds_without_title_read_the_token_once() {
    let gh = MockServer::start().await;
    for n in [7, 8] {
        Mock::given(method("GET"))
            .and(path(format!("/repos/example-org/demo/pulls/{n}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"title": format!("PR {n}"), "state": "open"})),
            )
            .mount(&gh)
            .await;
    }
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    let cfg = env.temp.path().join("config");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(
        cfg.join("config.toml"),
        "[janitor]\nfree_gb_min = 0.0001\n[github]\ntoken = \"op://vault/item/token\"\n",
    )
    .unwrap();
    std::fs::write(
        env.temp.path().join("op/items/op:__vault_item_token"),
        "from-op",
    )
    .unwrap();
    let mut cmd = env.fleetd_command();
    cmd.env("FLEET_GITHUB_API", gh.uri());
    let child = cmd.spawn().expect("spawn fleetd");
    let d = Fleetd {
        child,
        socket: env.socket_path(),
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::os::unix::net::UnixStream::connect(&d.socket).is_err() {
        assert!(std::time::Instant::now() < deadline, "fleetd did not start");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (e, r) = (&env, &repo);
    tokio::task::block_in_place(|| {
        for n in [7, 8] {
            let url = format!("https://github.com/example-org/demo/pull/{n}");
            stdout(review(e, r, &["add", &format!("T-{n}"), "--url", &url]));
        }
        let out = stdout(review(e, r, &["ls"]));
        assert!(out.contains("PR 7") && out.contains("PR 8"), "{out}");
    });
    let calls = std::fs::read_to_string(env.temp.path().join("op/calls.log")).unwrap();
    assert_eq!(
        calls.lines().filter(|l| l.contains("read")).count(),
        1,
        "{calls}"
    );
    drop(d);
}

/// A render that cannot write says so: the RPC fails and the CLI exits non-zero.
#[test]
fn render_failure_is_reported() {
    let env = TestEnv::new();
    let repo = git_repo(&env, "demo");
    quiet_janitor(&env);
    let _d = env.start_fleetd();
    let md = env.temp.path().join("state/REVIEW.md");
    let _ = std::fs::remove_file(&md);
    // a directory in the way: the rename of the temp file onto it fails
    std::fs::create_dir(&md).unwrap();
    review(&env, &repo, &["render"])
        .assert()
        .failure()
        .code(1)
        .stderr(predicate::str::contains("REVIEW.md"));
}
