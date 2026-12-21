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

fn init_ok(env: &TestEnv, cwd: &Path, args: &[&str]) -> String {
    let out = init(env, cwd, args).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn init_keys_map_to_layers() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    let out = init_ok(
        &env,
        &root,
        &[
            "backend=jira",
            "team=ENG",
            "project_key=DEMO",
            "repo=example-org/demo",
            "base_url=https://example.atlassian.net",
            "email_ref=op://vault/jira/email",
            "token_ref=op://vault/jira/token",
            "dir=.fleet/tickets",
            "prefix=T",
            "max_workers=3",
            "runtime=opencode",
            "persona=coder",
            "model=fake/model-a",
            "auto_start=true",
            "auto_start_max=4",
            "auto_start_every=120",
            "secrets_allow=A_KEY, B_KEY",
        ],
    );
    let expected = r#"[auto_start]
enabled = true
every = "120s"
max = 4

[defaults]
model = "fake/model-a"
persona = "coder"
runtime = "opencode"

[guards]
secrets_allow = ["A_KEY", "B_KEY"]

[requires]
max_workers = 3

[tracker]
backend = "jira"
base_url = "https://example.atlassian.net"
dir = ".fleet/tickets"
prefix = "T"
project_key = "DEMO"
repo = "example-org/demo"
team = "ENG"

[tracker.auth]
email = "op://vault/jira/email"
token = "op://vault/jira/token"
"#;
    let file = personal(&env, "demo");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), expected);
    assert_eq!(out, format!("{}\n{expected}", file.display()));
    // max_workers=auto stays the word
    let out = init_ok(&env, &root, &["max_workers=auto"]);
    assert!(out.contains("max_workers = \"auto\""), "{out}");
    // the written file still loads
    env.fleet(&["config", "check"])
        .current_dir(&root)
        .assert()
        .success();
}

#[test]
fn init_unknown_key_exits_2() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    init(&env, &root, &["backend=local", "colour=red"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("unknown init key colour"));
    assert!(!personal(&env, "demo").exists());
}

#[test]
fn init_runtime_switch_clears_model() {
    let env = TestEnv::new();
    write_config(&env, "[opencode]\ndefault_model = \"fake/model-b\"\n");
    let root = git_repo(&env, "demo", None);
    init_ok(&env, &root, &["runtime=opencode", "model=fake/model-a"]);
    let text = std::fs::read_to_string(personal(&env, "demo")).unwrap();
    assert!(text.contains("model = \"fake/model-a\""), "{text}");
    // claude without a model clears it
    init_ok(&env, &root, &["runtime=claude"]);
    let text = std::fs::read_to_string(personal(&env, "demo")).unwrap();
    assert!(text.contains("runtime = \"claude\""), "{text}");
    assert!(!text.contains("model"), "{text}");
    // opencode without a model takes opencode.default_model
    init_ok(&env, &root, &["runtime=opencode"]);
    let text = std::fs::read_to_string(personal(&env, "demo")).unwrap();
    assert!(text.contains("model = \"fake/model-b\""), "{text}");
}

#[test]
fn init_keys_refuse_a_backend_switch() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    let file = personal(&env, "demo");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let body = "[tracker]\nbackend = \"jira\"\nproject_key = \"DEMO\"\n";
    std::fs::write(&file, body).unwrap();
    init(&env, &root, &["backend=github"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains(format!(
            "fleet: personal tracker already set to jira; edit {} or run init without keys",
            file.display()
        )));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), body);
    // the same backend, and other keys, merge
    init_ok(&env, &root, &["backend=jira", "team=ENG"]);
    init_ok(&env, &root, &["max_workers=2"]);
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(text.contains("project_key = \"DEMO\""), "{text}");
    assert!(text.contains("team = \"ENG\""), "{text}");
    assert!(text.contains("max_workers = 2"), "{text}");
}

#[test]
fn init_same_runtime_keeps_model() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    init_ok(&env, &root, &["runtime=opencode", "model=fake/model-a"]);
    init_ok(&env, &root, &["runtime=opencode", "persona=coder"]);
    let text = std::fs::read_to_string(personal(&env, "demo")).unwrap();
    assert!(text.contains("model = \"fake/model-a\""), "{text}");
}

#[test]
fn init_keys_preserves_comments() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    let file = personal(&env, "demo");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(
        &file,
        "# my setup, keep\n[tracker]\nbackend = \"jira\" # the tracker\nproject_key = \"DEMO\"\n\n# local knobs\n[requires]\nmax_workers = 2\n",
    )
    .unwrap();
    init_ok(&env, &root, &["max_workers=5", "team=ENG"]);
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(text.contains("# my setup, keep"), "{text}");
    assert!(text.contains("backend = \"jira\" # the tracker"), "{text}");
    assert!(text.contains("# local knobs"), "{text}");
    assert!(text.contains("max_workers = 5"), "{text}");
    assert!(text.contains("team = \"ENG\""), "{text}");
    assert!(text.contains("project_key = \"DEMO\""), "{text}");
}

#[test]
fn init_keys_merge_into_inline_tables() {
    let env = TestEnv::new();
    let root = git_repo(&env, "demo", None);
    let file = personal(&env, "demo");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "tracker = { backend = \"jira\" }\n").unwrap();
    init_ok(&env, &root, &["team=ENG"]);
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(text.contains("backend = \"jira\""), "{text}");
    assert!(text.contains("team = \"ENG\""), "{text}");
    assert!(!text.contains("[tracker ]"), "{text}");
    // the backend-switch refusal holds for an inline tracker
    init(&env, &root, &["backend=github"])
        .assert()
        .code(1)
        .stderr(predicates::str::contains("already set to jira"));

    std::fs::write(
        &file,
        "defaults = { runtime = \"opencode\", model = \"fake/model-a\" }\n",
    )
    .unwrap();
    init_ok(&env, &root, &["persona=coder"]);
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(text.contains("runtime = \"opencode\""), "{text}");
    assert!(text.contains("model = \"fake/model-a\""), "{text}");
    assert!(text.contains("persona = \"coder\""), "{text}");
    // a runtime change still clears the model inside the inline table
    init_ok(&env, &root, &["runtime=claude"]);
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(!text.contains("model"), "{text}");
}
