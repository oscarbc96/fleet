mod support;

use std::fs;
use std::path::{Path, PathBuf};

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::config::{self, AccountCfg, Config};
use fleet_orchestrator::doctor::{self, Check, Status};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::persona::{self, SetupOpts};
use fleet_orchestrator::store::Store;
use fleet_orchestrator::store::turso::TursoStore;
use support::TestEnv;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const SECRET: &str = "sekret-value-123";

fn rig() -> (TestEnv, Paths, Config) {
    let env = TestEnv::new();
    let paths = env.paths();
    (env, paths, config::embedded_default().unwrap())
}

fn put(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn put_plugin(home: &Path, version: &str) {
    put(
        &home.join("plugins/installed_plugins.json"),
        &format!(
            r#"{{"version":2,"plugins":{{"fleet@fleet":[{{"scope":"user","version":"{version}"}}]}}}}"#
        ),
    );
}

fn add_account(env: &TestEnv, cfg: &mut Config, name: &str) -> PathBuf {
    let dir = env.temp.path().join(format!("acct-{name}"));
    cfg.accounts.insert(
        name.into(),
        AccountCfg {
            runtime: "claude".into(),
            config_dir: Some(dir.to_string_lossy().into_owned()),
            ..Default::default()
        },
    );
    dir
}

fn details(checks: &[Check]) -> Vec<(Status, &str, &str)> {
    checks
        .iter()
        .map(|c| (c.status, c.name.as_str(), c.detail.as_str()))
        .collect()
}

fn coder_file(paths: &Paths) -> PathBuf {
    paths.claude_home.join("agents/coder.md")
}

#[test]
fn doctor_personas_ok() {
    let (_env, paths, cfg) = rig();
    persona::setup(&cfg, &paths, SetupOpts::default()).unwrap();
    let got = doctor::persona_checks(&cfg, &paths);
    assert_eq!(details(&got), [(Status::Ok, "personas", "all current")]);
}

#[test]
fn doctor_flags_hand_edit() {
    let (_env, paths, cfg) = rig();
    persona::setup(&cfg, &paths, SetupOpts::default()).unwrap();
    let file = coder_file(&paths);
    let text = fs::read_to_string(&file).unwrap();
    put(&file, &format!("{text}\nmy line\n"));
    let got = doctor::persona_checks(&cfg, &paths);
    assert_eq!(
        details(&got),
        [(
            Status::Warn,
            "personas",
            "persona coder (claude): hand edited; move the change into the fleet config, then $FLEET_BIN setup personas --force"
        )]
    );
}

#[test]
fn doctor_flags_unmanaged() {
    let (_env, paths, cfg) = rig();
    persona::setup(&cfg, &paths, SetupOpts::default()).unwrap();
    put(&coder_file(&paths), "my own coder\n");
    fs::remove_file(paths.claude_home.join("agents/writer.md")).unwrap();
    let got = doctor::persona_checks(&cfg, &paths);
    assert_eq!(
        details(&got),
        [
            (
                Status::Warn,
                "personas",
                "persona coder (claude): not managed by fleet: $FLEET_BIN setup personas --adopt"
            ),
            (
                Status::Warn,
                "personas",
                "persona writer (claude): missing: $FLEET_BIN setup personas"
            ),
        ]
    );
}

#[test]
fn doctor_warns_plugin_missing() {
    let (_env, paths, cfg) = rig();
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let want = format!(
        "not installed in {}: /plugin marketplace add oscarbc96/fleet, then /plugin install fleet@fleet",
        paths.claude_home.display()
    );
    assert_eq!(
        details(&got),
        [(Status::Warn, "claude-plugin", want.as_str())]
    );
}

#[test]
fn doctor_warns_plugin_version_mismatch() {
    let (_env, paths, cfg) = rig();
    put_plugin(&paths.claude_home, "0.0.1");
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let want = format!(
        "fleet@fleet 0.0.1 in {}, fleet is {VERSION}: claude plugin update fleet@fleet",
        paths.claude_home.display()
    );
    assert_eq!(
        details(&got),
        [(Status::Warn, "claude-plugin", want.as_str())]
    );
}

fn put_installs(home: &Path, installs: &str) {
    put(
        &home.join("plugins/installed_plugins.json"),
        &format!(r#"{{"version":2,"plugins":{{"fleet@fleet":[{installs}]}}}}"#),
    );
}

#[test]
fn doctor_plugin_decides_on_the_user_scope() {
    let (_env, paths, cfg) = rig();
    let home = paths.claude_home.display().to_string();
    put_installs(
        &paths.claude_home,
        &format!(
            r#"{{"scope":"project","projectPath":"/x","version":"{VERSION}"}},{{"scope":"user","version":"0.0.1"}}"#
        ),
    );
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let want = format!(
        "fleet@fleet 0.0.1 in {home}, fleet is {VERSION}: claude plugin update fleet@fleet"
    );
    assert_eq!(
        details(&got),
        [(Status::Warn, "claude-plugin", want.as_str())]
    );

    put_installs(
        &paths.claude_home,
        &format!(r#"{{"scope":"project","projectPath":"/x","version":"{VERSION}"}}"#),
    );
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let want = format!(
        "fleet@fleet in {home} is installed for projects only, not for the user: /plugin install fleet@fleet"
    );
    assert_eq!(
        details(&got),
        [(Status::Warn, "claude-plugin", want.as_str())]
    );
}

#[test]
fn doctor_plugin_update_hint_names_a_non_default_home() {
    let (env, paths, mut cfg) = rig();
    let dir = add_account(&env, &mut cfg, "a");
    put_plugin(&paths.claude_home, VERSION);
    put_plugin(&dir, "0.0.1");
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let at = dir.display();
    let want = format!(
        "fleet@fleet 0.0.1 in {at}, fleet is {VERSION}: CLAUDE_CONFIG_DIR={at} claude plugin update fleet@fleet"
    );
    assert_eq!(got[1].detail, want);
}

#[test]
fn doctor_persona_lines_name_the_home_when_there_are_several() {
    let (env, paths, mut cfg) = rig();
    let dir = add_account(&env, &mut cfg, "a");
    persona::setup(&cfg, &paths, SetupOpts::default()).unwrap();
    fs::remove_file(dir.join("agents/coder.md")).unwrap();
    let got = doctor::persona_checks(&cfg, &paths);
    let want = format!(
        "persona coder (claude, {}): missing: $FLEET_BIN setup personas",
        dir.display()
    );
    assert_eq!(details(&got), [(Status::Warn, "personas", want.as_str())]);
}

#[test]
fn doctor_plugin_ok() {
    let (env, paths, mut cfg) = rig();
    let dir = add_account(&env, &mut cfg, "a");
    put_plugin(&paths.claude_home, VERSION);
    put_plugin(&dir, VERSION);
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    assert_eq!(got.len(), 2, "one per Claude home: {got:?}");
    assert!(got.iter().all(|c| c.status == Status::Ok), "{got:?}");
}

#[test]
fn doctor_warns_shadowing_skill() {
    let (_env, paths, cfg) = rig();
    put_plugin(&paths.claude_home, VERSION);
    for name in ["fleet-manager", "fleet-worker", "tickets"] {
        put(
            &paths.claude_home.join("skills").join(name).join("SKILL.md"),
            "x",
        );
    }
    let got = doctor::claude_plugin_checks(&cfg, &paths);
    let warns: Vec<&str> = got
        .iter()
        .filter(|c| c.status == Status::Warn)
        .map(|c| c.detail.as_str())
        .collect();
    let want: Vec<String> = ["fleet-manager", "fleet-worker", "tickets"]
        .iter()
        .map(|n| {
            format!(
                "personal skill {}/skills/{n} shadows the plugin skill",
                paths.claude_home.display()
            )
        })
        .collect();
    assert_eq!(warns, want);
}

#[tokio::test]
async fn doctor_account_not_logged_in() {
    let (env, paths, mut cfg) = rig();
    let a = add_account(&env, &mut cfg, "a");
    add_account(&env, &mut cfg, "b");
    let c = add_account(&env, &mut cfg, "c");
    put(&a.join(".claude.json"), r#"{"other":1}"#);
    put(&c.join(".claude.json"), r#"{"oauthAccount":{}}"#);
    let store = TursoStore::open(&paths.db_path, std::sync::Arc::new(SystemClock))
        .await
        .unwrap();
    let now = jiff::Timestamp::now().as_second();
    store.set_account_paused("c", true, now).await.unwrap();
    store
        .set_account_limited("c", Some(now + 3600), Some("limit"), now)
        .await
        .unwrap();
    let got = doctor::account_checks(&cfg, &paths, Some(&store)).await;
    let text: Vec<&str> = got.iter().map(|c| c.detail.as_str()).collect();
    assert!(got.iter().all(|c| c.status == Status::Warn), "{got:?}");
    assert_eq!(text.len(), 4, "{text:?}");
    assert_eq!(
        text[..3],
        [
            "account a: not logged in: $FLEET_BIN account add a --runtime claude",
            "account b: not logged in: $FLEET_BIN account add b --runtime claude",
            "account c: paused",
        ]
    );
    let hhmm = text[3].strip_prefix("account c: limited until ").unwrap();
    assert!(hhmm.len() == 5 && &hhmm[2..3] == ":", "{hhmm}");
}

#[tokio::test]
async fn doctor_default_account_reads_home_claude_json() {
    let (env, _, mut cfg) = rig();
    // the default location: Claude keeps `.claude.json` beside `~/.claude`, not inside it
    let mut paths = env.paths();
    paths.claude_home = paths.home.join(".claude");
    fs::create_dir_all(&paths.claude_home).unwrap();
    cfg.accounts.insert(
        "main".into(),
        AccountCfg {
            runtime: "claude".into(),
            ..Default::default()
        },
    );
    // a stale inner file does not count
    put(
        &paths.claude_home.join(".claude.json"),
        r#"{"oauthAccount":{}}"#,
    );
    let got = doctor::account_checks(&cfg, &paths, None).await;
    assert_eq!(got.len(), 1, "{got:?}");
    put(&paths.home.join(".claude.json"), r#"{"oauthAccount":{}}"#);
    let got = doctor::account_checks(&cfg, &paths, None).await;
    assert!(got.is_empty(), "{got:?}");
}

#[tokio::test]
async fn doctor_store_mode_line() {
    let (_env, paths, _) = rig();
    let store = TursoStore::open(&paths.db_path, std::sync::Arc::new(SystemClock))
        .await
        .unwrap();
    let got = doctor::store_check(&store).await;
    assert_eq!(details(&[got]), [(Status::Ok, "store", "wal")]);
}

#[test]
fn doctor_reports_an_unopenable_store() {
    let (_env, paths, cfg) = rig();
    put(&paths.db_path, &"not a database ".repeat(400));
    fs::create_dir_all(&paths.bash_home).unwrap();
    let got = doctor::checks(&paths, &cfg, &|_| None);
    let store: Vec<&Check> = got.iter().filter(|c| c.name == "store").collect();
    assert_eq!(store.len(), 1, "{got:?}");
    assert_eq!(store[0].status, Status::Warn);
    let prefix = format!("cannot read {}: ", paths.db_path.display());
    assert!(store[0].detail.starts_with(&prefix), "{}", store[0].detail);
    assert!(!got.iter().any(|c| c.name == "bash-state"), "{got:?}");
}

#[test]
fn doctor_reports_an_unreadable_import_record() {
    let (_env, paths, cfg) = rig();
    fs::create_dir_all(&paths.bash_home).unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = TursoStore::open(&paths.db_path, std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        let conn = store.raw_connection().unwrap();
        conn.execute("DROP TABLE imports", ()).await.unwrap();
    });
    let got = doctor::checks(&paths, &cfg, &|_| None);
    let prefix = format!("cannot read {}: ", paths.db_path.display());
    assert!(
        got.iter().any(|c| c.name == "store"
            && c.status == Status::Warn
            && c.detail.starts_with(&prefix)),
        "{got:?}"
    );
    assert!(!got.iter().any(|c| c.name == "bash-state"), "{got:?}");
}

#[test]
fn doctor_never_prints_json_values() {
    let (env, paths, mut cfg) = rig();
    let a = add_account(&env, &mut cfg, "a");
    let b = add_account(&env, &mut cfg, "b");
    put(
        &a.join(".claude.json"),
        &format!(r#"{{"oauthAccount":{{"token":"{SECRET}"}}}}"#),
    );
    put(&b.join(".claude.json"), &format!(r#"{{"k":"{SECRET}""#));
    put(
        &paths.claude_home.join(".claude.json"),
        &format!(r#"{{"k":"{SECRET}"}}"#),
    );
    let out: String = doctor::checks(&paths, &cfg, &|_| None)
        .iter()
        .map(|c| format!("{c}\n"))
        .collect();
    assert!(out.contains("account b: not logged in"), "{out}");
    assert!(!out.contains("account a:"), "{out}");
    assert!(!out.contains(SECRET), "{out}");
}

/// A fake cswap answering `list --json` with `body`.
fn fake_cswap(env: &TestEnv, body: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let bin = env.temp.path().join("fake-cswap");
    put(
        &bin,
        &format!("#!/bin/sh\n[ \"$*\" = \"list --json\" ] || exit 2\necho '{body}'\n"),
    );
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    bin.display().to_string()
}

#[tokio::test]
async fn doctor_checks_cswap_instead_of_the_default_login() {
    let (env, paths, mut cfg) = rig();
    assert!(doctor::cswap_checks(&cfg, &paths, &|_| None).is_empty());
    cfg.accounts.insert(
        "b".into(),
        AccountCfg {
            runtime: "claude".into(),
            cswap: Some("2".into()),
            ..Default::default()
        },
    );
    // the default home has no login, and that is cswap's business
    assert_eq!(doctor::account_checks(&cfg, &paths, None).await, []);

    cfg.cswap.bin = fake_cswap(&env, r#"{"schemaVersion":1,"accounts":[]}"#);
    let got = doctor::cswap_checks(&cfg, &paths, &|_| None);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!((got[0].status, got[0].name.as_str()), (Status::Ok, "cswap"));

    for bin in [
        fake_cswap(&env, r#"{"schemaVersion":2,"accounts":[]}"#),
        "/nonexistent/cswap".to_owned(),
    ] {
        cfg.cswap.bin = bin;
        let got = doctor::cswap_checks(&cfg, &paths, &|_| None);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].status, Status::Warn, "{got:?}");
    }
}

#[test]
fn doctor_warns_per_cswap_profile_without_the_fleet_plugin() {
    let (env, paths, mut cfg) = rig();
    for (name, sel) in [
        ("has", "1"),
        ("lacks", "user2@example.com"),
        ("active", "3"),
    ] {
        cfg.accounts.insert(
            name.into(),
            AccountCfg {
                runtime: "claude".into(),
                cswap: Some(sel.into()),
                ..Default::default()
            },
        );
    }
    cfg.cswap.bin = fake_cswap(
        &env,
        r#"{"schemaVersion":1,"accounts":[{"number":1,"email":"user1@example.com"},{"number":2,"email":"user2@example.com"},{"number":3,"email":"user3@example.com","active":true}]}"#,
    );
    let root = if cfg!(target_os = "macos") {
        paths.home.join(".claude-swap-backup")
    } else {
        paths.home.join(".local/share/claude-swap")
    };
    let has = root.join("sessions/1-user1_example.com");
    put_plugin(&has, VERSION);
    let lacks = root.join("sessions/2-user2_example.com");
    let got = doctor::cswap_checks(&cfg, &paths, &|_| None);
    let want = format!(
        "fleet@fleet not installed in the cswap profile {}: cswap run user2@example.com, then /plugin marketplace add oscarbc96/fleet and /plugin install fleet@fleet",
        lacks.display()
    );
    assert_eq!(
        details(&got),
        [
            (Status::Ok, "cswap", "3 accounts"),
            (Status::Warn, "claude-plugin", want.as_str())
        ]
    );
}

#[test]
fn doctor_leaves_a_slow_cswap_list_running() {
    use std::os::unix::fs::PermissionsExt;
    let (env, paths, mut cfg) = rig();
    cfg.accounts.insert(
        "b".into(),
        AccountCfg {
            runtime: "claude".into(),
            cswap: Some("2".into()),
            ..Default::default()
        },
    );
    let bin = env.temp.path().join("slow-cswap");
    let marker = env.temp.path().join("marker");
    put(
        &bin,
        &format!("#!/bin/sh\nsleep 1\necho done >'{}'\n", marker.display()),
    );
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    cfg.cswap.bin = bin.display().to_string();
    let env_path = |k: &str| (k == "PATH").then(|| "/usr/bin:/bin".to_owned());
    let got = doctor::cswap_checks_within(
        &cfg,
        &paths,
        &env_path,
        std::time::Duration::from_millis(100),
    );
    assert_eq!(
        details(&got),
        [(Status::Warn, "cswap", "cswap list is slow (still running)")]
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !marker.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the slow list was killed"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}
