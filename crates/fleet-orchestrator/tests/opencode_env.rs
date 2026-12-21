mod opencode_db;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::config::OpencodeCfg;
use fleet_orchestrator::opencode::{build_env, copy_seed_into, rebuild_seed};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::RunRow;

fn paths(root: &Path, extra: &[(&str, &str)]) -> Paths {
    let mut m: HashMap<String, String> = [
        ("HOME", root.join("home").display().to_string()),
        ("FLEET_STATE_DIR", root.join("state").display().to_string()),
        ("FLEET_BIN", "/opt/fleet/bin/fleet".to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    for (k, v) in extra {
        m.insert(k.to_string(), v.to_string());
    }
    Paths::from_lookup(move |k| m.get(k).cloned())
}

fn run(root: &Path, exec: ExecLevel) -> RunRow {
    RunRow {
        id: 1,
        project: "demo".into(),
        ticket: "T-1".into(),
        kind: RunKind::Work,
        attempt: 1,
        parent_run: None,
        state: RunState::Running,
        exec,
        exec_host: None,
        runtime: Some("opencode".into()),
        persona: None,
        model: Some("fake/model-a".into()),
        effort: None,
        cwd: Some(root.display().to_string()),
        run_dir: root.join("run").display().to_string(),
        rex_session: None,
        priority: 0,
        enqueued_at: None,
        waiting_reason: None,
        review_sha: None,
        verdict: None,
        created_at: None,
        updated_at: None,
        prog_state: None,
        prog_kind: None,
        prog_msg: None,
        prog_at: None,
        pr: None,
        checks: None,
        checks_sha: None,
        ci_reruns: 0,
        fix_rounds: 0,
        merged_at: None,
        stalled_at: None,
        limited_until: None,
        fail_kind: None,
        rounds: None,
        oc_session: None,
    }
}

fn get<'a>(env: &'a [(String, String)], k: &str) -> Option<&'a str> {
    env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str())
}

fn cfg(tools: &[&str]) -> OpencodeCfg {
    OpencodeCfg {
        tools: tools.iter().map(|s| s.to_string()).collect(),
        ..OpencodeCfg::default()
    }
}

fn which_map(m: &[(&str, &str)]) -> impl Fn(&str, &Path) -> Option<PathBuf> {
    let m: HashMap<String, PathBuf> = m
        .iter()
        .map(|(k, v)| (k.to_string(), PathBuf::from(v)))
        .collect();
    move |t: &str, _: &Path| m.get(t).cloned()
}

#[test]
fn env_drops_mise_shims() {
    let t = tempfile::tempdir().unwrap();
    let mut p = paths(t.path(), &[]);
    p.fleet_bin = PathBuf::from("/h/.local/share/mise/shims/fleet");
    let which = which_map(&[
        ("rg", "/h/.local/share/mise/shims/rg"),
        ("go", "/real/go/bin/go"),
        ("gh", "/real/go/bin/gh"),
        ("node", "/real/node/bin/node"),
    ]);
    let env = build_env(
        &p,
        &cfg(&["rg", "go", "gh", "node", "nope"]),
        &run(t.path(), ExecLevel::Local),
        None,
        &which,
    );
    let path = get(&env, "PATH").unwrap();
    assert!(!path.contains("shims"), "{path}");
    let home = t.path().join("home");
    assert_eq!(
        path,
        format!(
            "/real/go/bin:/real/node/bin:{}/.local/bin:/usr/local/bin:/usr/bin:/bin",
            home.display()
        )
    );
}

#[test]
fn env_guardbin_first() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let g = t.path().join("run/guardbin");
    let which = which_map(&[("go", "/real/go/bin/go")]);
    let env = build_env(
        &p,
        &cfg(&["go"]),
        &run(t.path(), ExecLevel::Local),
        Some(&g),
        &which,
    );
    let path = get(&env, "PATH").unwrap();
    assert!(
        path.starts_with(&format!("{}:/real/go/bin:/opt/fleet/bin:", g.display())),
        "{path}"
    );
}

#[test]
fn env_has_isolation_vars() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let r = run(t.path(), ExecLevel::Local);
    std::fs::create_dir_all(&r.run_dir).unwrap();
    std::fs::write(
        Path::new(&r.run_dir).join("meta.json"),
        r#"{"launch_id":"L-9"}"#,
    )
    .unwrap();
    let env = build_env(&p, &cfg(&[]), &r, None, &which_map(&[]));
    let kit = p.oc_kit_dir.clone();
    assert_eq!(
        get(&env, "ZDOTDIR"),
        Some(kit.join("zdot").to_str().unwrap())
    );
    assert!(kit.join("zdot").is_dir());
    for (k, v) in [
        ("SHELL", "/bin/bash"),
        ("MISE_DISABLED", "1"),
        ("GOTOOLCHAIN", "local"),
        ("HK", "0"),
        ("OPENCODE_DISABLE_AUTOUPDATE", "1"),
        ("OPENCODE_DISABLE_MODELS_FETCH", "1"),
        ("FLEET_TICKET", "T-1"),
        ("FLEET_EXEC", "local"),
        ("FLEET_LAUNCH", "L-9"),
        ("FLEET_BIN", "/opt/fleet/bin/fleet"),
        ("FLEET_RUN", r.run_dir.as_str()),
    ] {
        assert_eq!(get(&env, k), Some(v), "{k}");
    }
    assert_eq!(
        get(&env, "XDG_DATA_HOME"),
        Some(format!("{}/data", r.run_dir).as_str())
    );
    assert_eq!(
        get(&env, "XDG_CONFIG_HOME"),
        Some(format!("{}/config", r.run_dir).as_str())
    );
    assert_eq!(get(&env, "FLEET_LIGHT"), None);
    assert_eq!(get(&env, "FLEET_REAL_OP"), None);
}

#[test]
fn env_light_sets_fleet_light() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let env = build_env(
        &p,
        &cfg(&[]),
        &run(t.path(), ExecLevel::Light),
        None,
        &which_map(&[]),
    );
    assert_eq!(get(&env, "FLEET_LIGHT"), Some("1"));
}

#[test]
fn env_shim_vars_with_guardbin() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let g = t.path().join("guardbin");
    std::fs::create_dir_all(&g).unwrap();
    std::fs::write(g.join("op"), "#!/bin/sh\n").unwrap();
    let r = run(t.path(), ExecLevel::Local);
    let env = build_env(
        &p,
        &cfg(&["op"]),
        &r,
        Some(&g),
        &which_map(&[("op", "/real/bin/op")]),
    );
    assert_eq!(get(&env, "FLEET_REAL_OP"), Some("/real/bin/op"));
    assert_eq!(
        get(&env, "FLEET_SECRETS_ALLOW"),
        Some(format!("{}/secrets_allow", r.run_dir).as_str())
    );
}

#[test]
fn config_content_disables_lsp_and_formatter() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let env = build_env(
        &p,
        &cfg(&[]),
        &run(t.path(), ExecLevel::Local),
        None,
        &which_map(&[]),
    );
    let v: serde_json::Value =
        serde_json::from_str(get(&env, "OPENCODE_CONFIG_CONTENT").unwrap()).unwrap();
    assert_eq!(v["lsp"], false);
    assert_eq!(v["formatter"], false);
    assert!(v.get("plugin").is_none());
}

#[test]
fn relative_state_dir_override_made_absolute() {
    let p = Paths::from_lookup(|k| match k {
        "HOME" => Some("/h".into()),
        "FLEET_STATE_DIR" => Some("rel/state".into()),
        "FLEET_CONFIG_DIR" => Some("./cfg".into()),
        _ => None,
    });
    let cwd = std::env::current_dir().unwrap();
    let env = p.worker_env();
    assert_eq!(
        get(&env, "FLEET_STATE_DIR"),
        Some(cwd.join("rel/state").to_str().unwrap())
    );
    assert!(Path::new(get(&env, "FLEET_CONFIG_DIR").unwrap()).is_absolute());
}

#[test]
fn buildlock_dir_override_reaches_worker() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[("FLEET_BUILDLOCK_DIR", "/locks/x")]);
    assert_eq!(
        get(&p.worker_env(), "FLEET_BUILDLOCK_DIR"),
        Some("/locks/x")
    );
    let env = build_env(
        &p,
        &cfg(&[]),
        &run(t.path(), ExecLevel::Local),
        None,
        &which_map(&[]),
    );
    assert_eq!(get(&env, "FLEET_BUILDLOCK_DIR"), Some("/locks/x"));
    // not set: not passed
    let q = paths(t.path(), &[]);
    assert_eq!(get(&q.worker_env(), "FLEET_BUILDLOCK_DIR"), None);
}

// seed

fn fake_oc() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/host-fakes/opencode"
    ))
}

/// A template (what a freshly migrated opencode leaves) and a source db with credentials.
async fn dbs(root: &Path) -> (PathBuf, PathBuf) {
    let template = root.join("template.db");
    opencode_db::create(&template).await.finish().await;
    let home = root.join("home/.local/share/opencode");
    std::fs::create_dir_all(&home).unwrap();
    let main = home.join("opencode.db");
    let c = opencode_db::create(&main).await;
    for sql in [
        "INSERT INTO account VALUES ('a1', 'owner@example.org', 'https://example.org', 'tok-a', 'ref-a', NULL, 1, 2)",
        "INSERT INTO account_state VALUES (1, 'a1', NULL)",
        "INSERT INTO control_account VALUES ('owner@example.org', 'https://example.org', 'tok-c', 'ref-c', NULL, 1, 1, 2)",
        "INSERT INTO credential VALUES ('c1', NULL, 'label', 'secret-value', NULL, NULL, 1, 1, 2)",
        "INSERT INTO session VALUES ('s1', 'a private session')",
        "INSERT INTO session_message VALUES ('m1', 's1', 'user', '{}')",
    ] {
        opencode_db::exec(&c, sql).await;
    }
    c.finish().await;
    (template, main)
}

fn with_fake_env(template: &Path, root: &Path) {
    // SAFETY: tests in this binary run one process each under nextest; set before the call
    unsafe {
        std::env::set_var("FAKE_OC_TEMPLATE", template);
        std::env::set_var("FLEET_TEST_HOST_LOG", root.join("host.log"));
    }
}

#[tokio::test]
async fn seed_rebuild_uses_fake_opencode() {
    let t = tempfile::tempdir().unwrap();
    let (template, _main) = dbs(t.path()).await;
    with_fake_env(&template, t.path());
    let p = paths(
        t.path(),
        &[(
            "FLEET_OPENCODE_HOME",
            &t.path()
                .join("home/.local/share/opencode")
                .display()
                .to_string(),
        )],
    );
    let seed = rebuild_seed(&p, &fake_oc()).await.unwrap();
    assert_eq!(seed, p.oc_kit_dir.join("seed/opencode/opencode.db"));
    let log = std::fs::read_to_string(t.path().join("host.log")).unwrap();
    assert!(log.contains("run --standalone -m fleet/none x"), "{log}");
    assert!(log.contains("DISABLE_AUTOUPDATE=1"), "{log}");
    // a second rebuild reuses the db: the fake is not run again
    rebuild_seed(&p, &fake_oc()).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(t.path().join("host.log"))
            .unwrap()
            .lines()
            .count(),
        1
    );
}

#[tokio::test]
async fn seed_copies_only_credential_tables() {
    let t = tempfile::tempdir().unwrap();
    let (template, main) = dbs(t.path()).await;
    with_fake_env(&template, t.path());
    let p = paths(
        t.path(),
        &[(
            "FLEET_OPENCODE_HOME",
            main.parent().unwrap().to_str().unwrap(),
        )],
    );
    let seed = rebuild_seed(&p, &fake_oc()).await.unwrap();
    for (table, n) in [
        ("account", 1),
        ("account_state", 1),
        ("control_account", 1),
        ("credential", 1),
        ("session", 0),
        ("session_message", 0),
        ("message", 0),
    ] {
        assert_eq!(opencode_db::count(&seed, table).await, n, "{table}");
    }
    // refreshed credentials replace, not append
    rebuild_seed(&p, &fake_oc()).await.unwrap();
    assert_eq!(opencode_db::count(&seed, "credential").await, 1);
}

#[tokio::test]
async fn copy_seed_into_run() {
    let t = tempfile::tempdir().unwrap();
    let (template, main) = dbs(t.path()).await;
    with_fake_env(&template, t.path());
    let p = paths(
        t.path(),
        &[(
            "FLEET_OPENCODE_HOME",
            main.parent().unwrap().to_str().unwrap(),
        )],
    );
    let seed = rebuild_seed(&p, &fake_oc()).await.unwrap();
    let run_dir = t.path().join("run");
    copy_seed_into(&run_dir, &seed).unwrap();
    let dst = run_dir.join("data/opencode/opencode.db");
    assert_eq!(opencode_db::count(&dst, "credential").await, 1);
    // a relaunch keeps the run's own db
    std::fs::write(&dst, b"mine").unwrap();
    copy_seed_into(&run_dir, &seed).unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), b"mine");
}

#[test]
fn relative_state_dir_gives_absolute_run_env() {
    let t = tempfile::tempdir().unwrap();
    // relative overrides resolve against the cwd: keep it out of the source tree
    std::env::set_current_dir(t.path()).unwrap();
    let p = Paths::from_lookup(|k| match k {
        "HOME" => Some(t.path().join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some("rel/state".into()),
        "FLEET_BIN" => Some("/opt/fleet/bin/fleet".into()),
        _ => None,
    });
    let run_dir = p.run_dir("demo", "T-1", RunKind::Work, 1);
    let mut r = run(t.path(), ExecLevel::Local);
    r.run_dir = run_dir.display().to_string();
    let mut c = cfg(&[]);
    c.kit_dir = "rel/kit".into();
    let env = build_env(&p, &c, &r, None, &which_map(&[]));
    for k in [
        "FLEET_RUN",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "ZDOTDIR",
        "FLEET_STATE_DIR",
    ] {
        assert!(Path::new(get(&env, k).unwrap()).is_absolute(), "{k}");
    }
    assert!(get(&env, "ZDOTDIR").unwrap().ends_with("rel/kit/zdot"));
}
