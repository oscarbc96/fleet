//! `fleet init --auto`: backend choice from org rules, personal layer only.
mod support;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use fleet_orchestrator::config::{OrgRule, TrackerBackend};
use fleet_orchestrator::forge::fake::FakeForge;
use fleet_orchestrator::init::{pick_rule, resolve};
use support::TestEnv;

fn rule(backend: TrackerBackend) -> OrgRule {
    OrgRule {
        backend,
        if_public: None,
        repo: None,
        team: None,
        base_url: None,
        project_key: None,
    }
}

fn cfg_with(orgs: BTreeMap<String, OrgRule>) -> fleet_orchestrator::config::Config {
    let mut cfg = fleet_orchestrator::config::embedded_default().unwrap();
    cfg.orgs = orgs;
    cfg
}

fn git_repo(env: &TestEnv, name: &str, origin: Option<&str>) -> PathBuf {
    let root = env.temp.path().join(name);
    std::fs::create_dir_all(&root).unwrap();
    let git = |args: &[&str]| {
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(args)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .status()
                .unwrap()
                .success()
        )
    };
    git(&["init", "-q"]);
    if let Some(o) = origin {
        git(&["remote", "add", "origin", o]);
    }
    root
}

fn orgs(list: &[(&str, OrgRule)]) -> BTreeMap<String, OrgRule> {
    list.iter()
        .map(|(k, r)| (k.to_string(), r.clone()))
        .collect()
}

#[tokio::test]
async fn org_rule_picks_backend() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    let mut linear = rule(TrackerBackend::Linear);
    linear.team = Some("ENG".into());
    let cfg = cfg_with(orgs(&[
        ("example-org", linear),
        ("*", rule(TrackerBackend::Github)),
    ]));
    let plan = resolve(&cfg, &root, None).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Linear);
    assert_eq!(plan.rule.as_deref(), Some("example-org"));
    assert_eq!(plan.keys["backend"].as_str(), Some("linear"));
    assert_eq!(plan.keys["team"].as_str(), Some("ENG"));
}

#[tokio::test]
async fn star_fallback() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", Some("https://github.com/side-org/demo.git"));
    let cfg = cfg_with(orgs(&[
        ("example-org", rule(TrackerBackend::Linear)),
        ("*", rule(TrackerBackend::Github)),
    ]));
    let plan = resolve(&cfg, &root, None).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Github);
    assert_eq!(plan.rule.as_deref(), Some("*"));
    let map = orgs(&[("*", rule(TrackerBackend::Jira))]);
    assert_eq!(pick_rule(&map, None).unwrap().0, "*");
    assert_eq!(pick_rule(&map, Some("x")).unwrap().0, "*");
}

#[tokio::test]
async fn no_rule_is_local() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    let cfg = cfg_with(orgs(&[("side-org", rule(TrackerBackend::Linear))]));
    let plan = resolve(&cfg, &root, None).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Local);
    assert_eq!(plan.rule, None);
    assert!(pick_rule(&cfg.orgs, Some("example-org")).is_none());
}

fn public_rule() -> OrgRule {
    let mut r = rule(TrackerBackend::Github);
    r.if_public = Some(TrackerBackend::Local);
    r
}

#[tokio::test]
async fn public_repo_uses_if_public() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    let cfg = cfg_with(orgs(&[("example-org", public_rule())]));
    let forge = FakeForge::new();
    forge.set_public(true);
    let plan = resolve(&cfg, &root, Some(&forge)).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Local);
    forge.set_public(false);
    let plan = resolve(&cfg, &root, Some(&forge)).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Github);
    // a non-GitHub origin never asks and never applies if_public
    let gl = git_repo(&env, "side", Some("https://gitlab.com/example-org/q.git"));
    let cfg = cfg_with(orgs(&[("*", public_rule())]));
    forge.set_public(true);
    let plan = resolve(&cfg, &gl, Some(&forge)).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Github);
}

#[tokio::test]
async fn visibility_error_treated_public() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    let cfg = cfg_with(orgs(&[("example-org", public_rule())]));
    let forge = FakeForge::new();
    forge.set_failing(true);
    let plan = resolve(&cfg, &root, Some(&forge)).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Local);
    assert!(
        plan.reason
            .contains("visibility unknown: treated as public")
    );
    // no forge at all counts the same
    let plan = resolve(&cfg, &root, None).await.unwrap();
    assert_eq!(plan.backend, TrackerBackend::Local);
}

fn write_config(env: &TestEnv, body: &str) {
    let dir = env.temp.path().join("config");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.toml"),
        format!("[janitor]\nfree_gb_min = 0.0001\n{body}"),
    )
    .unwrap();
}

fn personal(env: &TestEnv, project: &str) -> PathBuf {
    env.temp
        .path()
        .join("config/projects")
        .join(format!("{project}.toml"))
}

fn init(env: &TestEnv, cwd: &Path, args: &[&str]) -> assert_cmd::Command {
    let mut a = vec!["init"];
    a.extend_from_slice(args);
    let mut c = env.fleet(&a);
    c.current_dir(cwd);
    c
}

const RULES: &str = "[orgs.example-org]\nbackend = \"linear\"\nteam = \"ENG\"\n";

#[test]
fn writes_personal_layer_only() {
    let env = TestEnv::new();
    write_config(&env, RULES);
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    // fleetd is down: the file is written and adopt is reported as skipped
    init(&env, &root, &["--auto"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "tracker linear (rule example-org) -> ",
        ));
    let text = std::fs::read_to_string(personal(&env, "demo")).unwrap();
    let t: toml::Table = text.parse().unwrap();
    assert_eq!(t["tracker"]["backend"].as_str(), Some("linear"));
    assert_eq!(t["tracker"]["team"].as_str(), Some("ENG"));
    assert!(!root.join(".fleet.toml").exists());
}

#[test]
fn refuses_existing_tracker_config() {
    let env = TestEnv::new();
    write_config(&env, RULES);
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    std::fs::write(root.join(".fleet.toml"), "[tracker]\nbackend = \"local\"\n").unwrap();
    init(&env, &root, &["--auto"])
        .assert()
        .failure()
        .code(1)
        .stderr(predicates::str::contains("tracker already configured in "));
    assert!(!personal(&env, "demo").exists());
    std::fs::remove_file(root.join(".fleet.toml")).unwrap();
    std::fs::create_dir_all(personal(&env, "demo").parent().unwrap()).unwrap();
    std::fs::write(personal(&env, "demo"), "[tracker]\nbackend = \"local\"\n").unwrap();
    init(&env, &root, &["--auto"])
        .assert()
        .failure()
        .code(1)
        .stderr(predicates::str::contains("tracker already configured in "));
}

#[test]
fn dry_run_writes_nothing() {
    let env = TestEnv::new();
    write_config(&env, RULES);
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    init(&env, &root, &["--auto", "--dry-run"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "tracker linear (rule example-org) -> ",
        ));
    assert!(!personal(&env, "demo").exists());
}

#[tokio::test]
async fn exact_rule_matches_any_host() {
    let env = TestEnv::new();
    let cfg = cfg_with(orgs(&[
        ("example-org", rule(TrackerBackend::Linear)),
        ("*", rule(TrackerBackend::Github)),
    ]));
    for (i, url) in [
        "https://gitlab.example.com/example-org/demo.git",
        "git@github.com-work:example-org/demo.git",
        "ssh://git@git.example.com:2222/example-org/demo",
    ]
    .iter()
    .enumerate()
    {
        let root = git_repo(&env, &format!("r{i}"), Some(url));
        let plan = resolve(&cfg, &root, None).await.unwrap();
        assert_eq!(plan.backend, TrackerBackend::Linear, "{url}");
    }
}

#[test]
fn existing_repo_config_refuses_and_prints_block() {
    let env = TestEnv::new();
    write_config(&env, RULES);
    let root = git_repo(&env, "demo", Some("git@github.com:example-org/demo.git"));
    std::fs::write(root.join(".fleet.toml"), "[requires]\n").unwrap();
    init(&env, &root, &["--auto"])
        .assert()
        .failure()
        .code(1)
        .stdout(predicates::str::contains("[tracker]"))
        .stdout(predicates::str::contains("backend = \"linear\""));
    assert!(!personal(&env, "demo").exists());
    assert_eq!(
        std::fs::read_to_string(root.join(".fleet.toml")).unwrap(),
        "[requires]\n"
    );
    init(&env, &root, &["--auto", "--dry-run"])
        .assert()
        .success()
        .stdout(predicates::str::contains("[tracker]"));
}
