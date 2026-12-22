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
