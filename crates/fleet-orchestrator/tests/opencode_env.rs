mod opencode_db;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::config::OpencodeCfg;
use fleet_orchestrator::opencode::{
    build_env, copy_seed_into, prepare_dbs, prepare_dbs_within, rebuild_seed, resolve_opencode,
    seed_drift,
};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::state::RunState;
use fleet_orchestrator::store::RunRow;

fn paths(root: &Path, extra: &[(&str, &str)]) -> Paths {
    let mut m: HashMap<String, String> = [
        ("HOME", root.join("home").display().to_string()),
        ("FLEET_STATE_DIR", root.join("state").display().to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    for (k, v) in extra {
        m.insert(k.to_string(), v.to_string());
    }
    let mut p = Paths::from_lookup(move |k| m.get(k).cloned());
    // set directly: an inherited FLEET_BIN must exist, and this path need not
    p.fleet_bin = PathBuf::from("/opt/fleet/bin/fleet");
    p
}

fn run(root: &Path, exec: ExecLevel) -> RunRow {
    RunRow {
        manager: None,
        account: None,
        switch_to: None,
        host: None,
        requires: Vec::new(),
        approvals: 0,
        changes_requested: false,
        pr_rounds: 0,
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
fn env_has_the_owners_basics_and_no_secrets() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    // SAFETY: one process per test under nextest
    unsafe {
        std::env::set_var("USER", "someone");
        std::env::set_var("LOGNAME", "someone");
        std::env::set_var("TMPDIR", "/tmp/of-someone/");
        std::env::set_var("LANG", "en_US.UTF-8");
        std::env::set_var("SSH_AUTH_SOCK", "/agent.sock");
        std::env::set_var("GITHUB_TOKEN", "hunter2");
    }
    let r = run(t.path(), ExecLevel::Local);
    let build = || build_env(&p, &cfg(&[]), &r, None, &which_map(&[]));
    let env = build();
    assert_eq!(get(&env, "HOME"), p.home.to_str());
    for (k, v) in [
        ("USER", "someone"),
        ("LOGNAME", "someone"),
        ("TMPDIR", "/tmp/of-someone/"),
        ("LANG", "en_US.UTF-8"),
    ] {
        assert_eq!(get(&env, k), Some(v), "{k}");
    }
    assert_eq!(get(&env, "SSH_AUTH_SOCK"), None);
    assert_eq!(get(&env, "GITHUB_TOKEN"), None);
    // not set for fleetd, or empty: not passed
    // SAFETY: as above
    unsafe {
        std::env::remove_var("LANG");
        std::env::set_var("TMPDIR", "");
    }
    let env = build();
    assert_eq!(get(&env, "LANG"), None);
    assert_eq!(get(&env, "TMPDIR"), None);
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

/// The seed build clears its environment, so the fake reads the template from the kit dir.
fn with_fake_env(template: &Path, p: &Paths) {
    std::fs::create_dir_all(&p.oc_kit_dir).unwrap();
    std::fs::copy(template, p.oc_kit_dir.join("fake-template.db")).unwrap();
}

const TIMEOUT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn seed_rebuild_uses_fake_opencode() {
    let t = tempfile::tempdir().unwrap();
    let (template, _main) = dbs(t.path()).await;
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
    with_fake_env(&template, &p);
    let seed = rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
    assert_eq!(seed, p.oc_kit_dir.join("seed/opencode/opencode.db"));
    let log = std::fs::read_to_string(p.oc_kit_dir.join("host.log")).unwrap();
    assert!(log.contains("run --standalone -m fleet/none x"), "{log}");
    assert!(log.contains("DISABLE_AUTOUPDATE=1"), "{log}");
    // a second rebuild reuses the db: the fake is not run again
    rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(p.oc_kit_dir.join("host.log"))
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
    let p = paths(
        t.path(),
        &[(
            "FLEET_OPENCODE_HOME",
            main.parent().unwrap().to_str().unwrap(),
        )],
    );
    with_fake_env(&template, &p);
    let seed = rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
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
    rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
    assert_eq!(opencode_db::count(&seed, "credential").await, 1);
}

#[tokio::test]
async fn copy_seed_into_run() {
    let t = tempfile::tempdir().unwrap();
    let (template, main) = dbs(t.path()).await;
    let p = paths(
        t.path(),
        &[(
            "FLEET_OPENCODE_HOME",
            main.parent().unwrap().to_str().unwrap(),
        )],
    );
    with_fake_env(&template, &p);
    let seed = rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
    let run_dir = t.path().join("run");
    copy_seed_into(&run_dir, &seed).unwrap();
    let dst = run_dir.join("data/opencode/opencode.db");
    assert_eq!(opencode_db::count(&dst, "credential").await, 1);
    // a relaunch keeps the run's own db
    std::fs::write(&dst, b"mine").unwrap();
    copy_seed_into(&run_dir, &seed).unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), b"mine");
}

// logins of a relaunch

struct Logins {
    _t: tempfile::TempDir,
    p: Paths,
    main: PathBuf,
    run_dir: PathBuf,
}

impl Logins {
    /// The owner is signed in as `old`, and one launch has run with that.
    async fn new() -> Logins {
        let t = tempfile::tempdir().unwrap();
        let (template, main) = dbs(t.path()).await;
        let p = paths(
            t.path(),
            &[(
                "FLEET_OPENCODE_HOME",
                main.parent().unwrap().to_str().unwrap(),
            )],
        );
        with_fake_env(&template, &p);
        sql(
            &main,
            &[
                "DELETE FROM credential",
                "INSERT INTO credential VALUES ('old', 'i', 'old-label', 'secret-old', NULL, NULL, 1, 1, 2)",
            ],
        )
        .await;
        let run_dir = t.path().join("run");
        let l = Logins {
            _t: t,
            p,
            main,
            run_dir,
        };
        l.launch().await;
        sql(&l.db(), &["INSERT INTO session VALUES ('mine', 'kept')"]).await;
        l
    }

    async fn launch(&self) {
        prepare_dbs(&self.p, &fake_oc(), TIMEOUT, &self.run_dir)
            .await
            .unwrap();
    }

    fn db(&self) -> PathBuf {
        self.run_dir.join("data/opencode/opencode.db")
    }

    fn seed(&self) -> PathBuf {
        self.p.oc_kit_dir.join("seed/opencode/opencode.db")
    }

    /// `id:active` of every credential, sorted.
    async fn creds(&self, db: &Path) -> String {
        text(
            db,
            "SELECT group_concat(id || ':' || coalesce(active, 0), ',') FROM \
             (SELECT * FROM credential ORDER BY id)",
        )
        .await
    }
}

async fn sql(db: &Path, statements: &[&str]) {
    let d = opencode_db::open(db).await;
    for s in statements {
        opencode_db::exec(&d, s).await;
    }
    d.finish().await;
}

async fn text(db: &Path, query: &str) -> String {
    let d = opencode_db::open(db).await;
    let mut rows = d.c.query(query, ()).await.unwrap();
    match rows.next().await.unwrap().unwrap().get_value(0).unwrap() {
        turso::Value::Text(t) => t,
        v => format!("{v:?}"),
    }
}

/// The db and its wal, byte for byte.
fn bytes(db: &Path) -> (Vec<u8>, Vec<u8>) {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    (
        std::fs::read(db).unwrap(),
        std::fs::read(PathBuf::from(wal)).unwrap_or_default(),
    )
}

#[tokio::test]
async fn relaunch_replaces_removed_logins_and_keeps_sessions() {
    let l = Logins::new().await;
    sql(
        &l.main,
        &[
            "DELETE FROM credential",
            "INSERT INTO credential VALUES ('new', 'i', 'new-label', 'secret-new', NULL, NULL, 1, 3, 3)",
        ],
    )
    .await;
    l.launch().await;
    assert_eq!(l.creds(&l.seed()).await, "new:1");
    assert_eq!(l.creds(&l.db()).await, "new:1");
    assert_eq!(opencode_db::count(&l.db(), "session").await, 1);
}

#[tokio::test]
async fn relaunch_keeps_the_runs_active_login_while_it_exists() {
    let l = Logins::new().await;
    // the owner signs in to a second account and switches to it
    sql(
        &l.main,
        &[
            "UPDATE credential SET active = 0",
            "INSERT INTO credential VALUES ('new', 'i', 'new-label', 'secret-new', NULL, NULL, 1, 3, 3)",
        ],
    )
    .await;
    l.launch().await;
    assert_eq!(l.creds(&l.seed()).await, "new:1,old:0");
    assert_eq!(l.creds(&l.db()).await, "new:0,old:1");
    // and then signs out of the first
    sql(&l.main, &["DELETE FROM credential WHERE id = 'old'"]).await;
    l.launch().await;
    assert_eq!(l.creds(&l.db()).await, "new:1");
}

/// A fake OAuth credential `value`; `expires` is epoch milliseconds, as opencode stores it.
fn oauth(access: &str, expires: u64) -> String {
    format!(r#"{{"type":"oauth","refresh":"fake-r","access":"{access}","expires":{expires}}}"#)
}

fn key(key: &str) -> String {
    format!(r#"{{"type":"key","key":"{key}"}}"#)
}

/// Set `value` and `time_updated` of every credential of `db`.
async fn set_value(db: &Path, value: &str, updated: u64) {
    sql(
        db,
        &[&format!(
            "UPDATE credential SET value = '{value}', time_updated = {updated}"
        )],
    )
    .await;
}

async fn value(db: &Path) -> String {
    text(db, "SELECT value FROM credential").await
}

#[tokio::test]
async fn relaunch_with_the_same_logins_writes_nothing() {
    let l = Logins::new().await;
    set_value(&l.main, &oauth("fake-a", 1000), 2).await;
    l.launch().await;
    // a token the run's own opencode refreshed expires later than the owner's: it stays
    set_value(&l.db(), &oauth("fake-b", 2000), 9).await;
    let before = (bytes(&l.db()), bytes(&l.seed()));
    l.launch().await;
    assert!((bytes(&l.db()), bytes(&l.seed())) == before);
}

/// `opencode auth switch` bumps `time_updated` of every row: it says nothing about the token.
#[tokio::test]
async fn relaunch_replaces_a_stale_login_with_a_bumped_time() {
    let l = Logins::new().await;
    set_value(&l.main, &oauth("fake-new", 2000), 2).await;
    set_value(&l.db(), &oauth("fake-stale", 1000), 99).await;
    l.launch().await;
    assert_eq!(value(&l.db()).await, oauth("fake-new", 2000));
}

#[tokio::test]
async fn relaunch_keeps_the_runs_token_after_the_owner_switched_accounts() {
    let l = Logins::new().await;
    set_value(&l.main, &oauth("fake-owner", 1000), 99).await;
    set_value(&l.db(), &oauth("fake-run", 2000), 3).await;
    l.launch().await;
    assert_eq!(value(&l.db()).await, oauth("fake-run", 2000));
}

#[tokio::test]
async fn relaunch_takes_the_owners_value_without_two_expiries() {
    for (owner, run) in [
        (key("fake-owner"), key("fake-run")),
        (key("fake-owner"), oauth("fake-run", 2000)),
        (oauth("fake-owner", 1000), "not json".to_string()),
        (oauth("fake-owner", 1000), oauth("fake-run", 1000)),
    ] {
        let l = Logins::new().await;
        set_value(&l.main, &owner, 2).await;
        set_value(&l.db(), &run, 99).await;
        l.launch().await;
        assert_eq!(value(&l.db()).await, owner);
    }
}

#[tokio::test]
async fn relaunch_copies_only_the_shared_columns() {
    let l = Logins::new().await;
    // a newer opencode of the owner added a column
    sql(
        &l.main,
        &[
            "ALTER TABLE credential ADD COLUMN added text",
            "UPDATE credential SET value = 'fake-new', added = 'x'",
        ],
    )
    .await;
    l.launch().await;
    assert_eq!(value(&l.seed()).await, "fake-new");
    assert_eq!(value(&l.db()).await, "fake-new");
}

/// Another process that has the db open, as an opencode still exiting does, for `ms`.
fn hold(db: &Path, ms: u64) -> std::process::Child {
    let held = db.with_extension("held");
    let _ = std::fs::remove_file(&held);
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lock_holder", "--nocapture"])
        .env("FLEET_TEST_HOLD_DB", db)
        .env("FLEET_TEST_HOLD_MS", ms.to_string())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let end = std::time::Instant::now() + TIMEOUT;
    while !held.exists() {
        assert!(std::time::Instant::now() < end, "the holder never started");
        std::thread::sleep(Duration::from_millis(5));
    }
    child
}

/// Not a test of its own: the process [`hold`] starts.
#[tokio::test]
async fn lock_holder() {
    let Some(db) = std::env::var_os("FLEET_TEST_HOLD_DB").map(PathBuf::from) else {
        return;
    };
    let ms = std::env::var("FLEET_TEST_HOLD_MS")
        .unwrap()
        .parse()
        .unwrap();
    let _open = opencode_db::open(&db).await;
    std::fs::write(db.with_extension("held"), "").unwrap();
    std::thread::sleep(Duration::from_millis(ms));
}

#[tokio::test]
async fn relaunch_waits_for_the_lock_on_the_runs_db() {
    let l = Logins::new().await;
    set_value(&l.main, "fake-new", 3).await;
    let mut holder = hold(&l.db(), 1000);
    l.launch().await;
    holder.wait().unwrap();
    assert_eq!(value(&l.db()).await, "fake-new");
}

#[tokio::test]
async fn a_held_run_db_keeps_its_logins_and_holds_no_other_launch() {
    let l = Logins::new().await;
    set_value(&l.main, "fake-new", 3).await;
    let mut holder = hold(&l.db(), 3000);
    let other = l.run_dir.with_file_name("other");
    let wait = Duration::from_millis(800);
    let start = std::time::Instant::now();
    let (held, quick) = tokio::join!(
        async {
            prepare_dbs_within(&l.p, &fake_oc(), TIMEOUT, &l.run_dir, wait)
                .await
                .unwrap();
            start.elapsed()
        },
        async {
            prepare_dbs(&l.p, &fake_oc(), TIMEOUT, &other)
                .await
                .unwrap();
            start.elapsed()
        }
    );
    holder.kill().unwrap();
    holder.wait().unwrap();
    assert!(held >= wait && quick < wait, "{held:?} {quick:?}");
    assert_eq!(value(&l.db()).await, "secret-old");
}

#[tokio::test]
async fn relaunch_goes_on_when_the_owners_db_is_unreadable() {
    let l = Logins::new().await;
    for suffix in ["-wal", "-shm"] {
        let mut p = l.main.as_os_str().to_owned();
        p.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(p));
    }
    std::fs::write(&l.main, "not a database".repeat(100)).unwrap();
    let before = bytes(&l.db());
    l.launch().await;
    assert!(bytes(&l.db()) == before);
    assert_eq!(l.creds(&l.db()).await, "old:1");
}

#[tokio::test]
async fn seed_drift_names_ids_and_never_values() {
    let l = Logins::new().await;
    assert_eq!(seed_drift(&l.p, &l.seed()).await.unwrap(), None);
    sql(
        &l.main,
        &[
            "DELETE FROM credential",
            "INSERT INTO credential VALUES ('new', 'i', 'new-label', 'secret-new', NULL, NULL, 1, 3, 3)",
        ],
    )
    .await;
    let said = seed_drift(&l.p, &l.seed()).await.unwrap().unwrap();
    assert!(said.contains("new") && said.contains("old"), "{said}");
    for hidden in ["secret", "label", "example.org"] {
        assert!(!said.contains(hidden), "{said}");
    }
}

/// The next launch brings a refreshed token or a switch over: nothing to warn about.
#[tokio::test]
async fn seed_drift_compares_credential_ids_only() {
    let l = Logins::new().await;
    sql(
        &l.main,
        &["UPDATE credential SET value = 'fake-new', active = 0, time_updated = 9"],
    )
    .await;
    assert_eq!(seed_drift(&l.p, &l.seed()).await.unwrap(), None);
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

#[test]
fn env_has_the_owners_gh_config_dir() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let r = run(t.path(), ExecLevel::Local);
    let (own, xdg) = (t.path().join("own-gh"), t.path().join("xdg"));
    let from_home = p.home.join(".config/gh");
    for d in [&own, &xdg.join("gh"), &from_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    // SAFETY: one process per test under nextest
    unsafe {
        std::env::set_var("GH_CONFIG_DIR", &own);
        std::env::set_var("XDG_CONFIG_HOME", &xdg);
        std::env::set_var("GH_TOKEN", "hunter2");
        std::env::set_var("GITHUB_TOKEN", "hunter2");
    }
    let build = || build_env(&p, &cfg(&[]), &r, None, &which_map(&[]));
    let env = build();
    assert_eq!(get(&env, "GH_CONFIG_DIR"), own.to_str());
    // the login comes as a directory, never as a token, and the XDG dirs stay the run's own
    assert!(env.iter().all(|(_, v)| v != "hunter2"), "{env:?}");
    for (k, d) in [
        ("XDG_DATA_HOME", "data"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CACHE_HOME", "cache"),
    ] {
        assert_eq!(get(&env, k), Path::new(&r.run_dir).join(d).to_str(), "{k}");
    }
    // SAFETY: as above
    unsafe { std::env::set_var("GH_CONFIG_DIR", "") };
    assert_eq!(get(&build(), "GH_CONFIG_DIR"), xdg.join("gh").to_str());
    // SAFETY: as above
    unsafe { std::env::remove_var("XDG_CONFIG_HOME") };
    assert_eq!(get(&build(), "GH_CONFIG_DIR"), from_home.to_str());
    // a directory that is not there is left out, without trying the next one
    // SAFETY: as above
    unsafe { std::env::set_var("GH_CONFIG_DIR", t.path().join("gone")) };
    assert_eq!(get(&build(), "GH_CONFIG_DIR"), None);
}

#[tokio::test]
async fn seed_env_is_cleared() {
    let t = tempfile::tempdir().unwrap();
    let (template, _main) = dbs(t.path()).await;
    let p = paths(t.path(), &[]);
    with_fake_env(&template, &p);
    // SAFETY: one process per test under nextest
    unsafe {
        std::env::set_var("FLEET_TEST_SECRET", "hunter2");
        std::env::set_var("OPENCODE_CONFIG", "/owner/opencode.json");
        std::env::set_var("XDG_CONFIG_HOME", "/owner/config");
    }
    rebuild_seed(&p, &fake_oc(), TIMEOUT).await.unwrap();
    let env = std::fs::read_to_string(p.oc_kit_dir.join("seed-env.log")).unwrap();
    let seed = p.oc_kit_dir.join("seed");
    let names: Vec<&str> = env
        .lines()
        .filter_map(|l| l.split_once('=').map(|(k, _)| k))
        .collect();
    for k in [
        "PATH",
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "OPENCODE_CONFIG_CONTENT",
    ] {
        assert!(names.contains(&k), "{k} missing: {env}");
    }
    assert!(
        !env.contains("hunter2") && !env.contains("/owner/"),
        "{env}"
    );
    assert!(!names.contains(&"FLEET_TEST_SECRET"), "{env}");
    assert!(!names.contains(&"OPENCODE_CONFIG"), "{env}");
    for k in [
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
    ] {
        let v = env
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{k}=")))
            .unwrap();
        assert!(
            Path::new(v).starts_with(&seed),
            "{k}={v} outside {}",
            seed.display()
        );
    }
    let content = env
        .lines()
        .find_map(|l| l.strip_prefix("OPENCODE_CONFIG_CONTENT="))
        .unwrap();
    assert!(!content.contains("plugin"), "{content}");
}

#[tokio::test]
async fn seed_times_out() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let seed = p.oc_kit_dir.join("seed");
    std::fs::create_dir_all(&seed).unwrap();
    std::fs::write(seed.join("previous"), b"kept").unwrap();
    let slow = t.path().join("slow-opencode");
    std::fs::write(
        &slow,
        "#!/bin/sh\nmkdir -p \"$XDG_DATA_HOME/opencode\"\necho partial > \"$XDG_DATA_HOME/opencode/opencode.db\"\nexec sleep 10\n",
    )
    .unwrap();
    std::fs::set_permissions(&slow, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let cfg: OpencodeCfg = toml::from_str("seed_timeout = \"200ms\"").unwrap();
    assert_eq!(cfg.seed_timeout, Duration::from_millis(200));
    let started = std::time::Instant::now();
    let err = rebuild_seed(&p, &slow, cfg.seed_timeout).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(
        err.to_string()
            .contains("opencode seed timed out after 200ms"),
        "{err}"
    );
    assert_eq!(std::fs::read(seed.join("previous")).unwrap(), b"kept");
    // the seed dir is exactly as before: no partial db, no scratch dir
    let left: Vec<_> = std::fs::read_dir(&seed)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, vec![std::ffi::OsString::from("previous")]);
}

// the opencode binary

fn script(path: &Path, body: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
}

/// The variables the resolver reads; `FLEET_MISE_BIN` is always a fake.
fn lookup(path: &[&Path], mise: &Path) -> impl Fn(&str) -> Option<std::ffi::OsString> {
    let path = std::env::join_paths(path).unwrap();
    let mise = mise.as_os_str().to_owned();
    move |k| match k {
        "PATH" => Some(path.clone()),
        "FLEET_MISE_BIN" => Some(mise.clone()),
        _ => None,
    }
}

#[test]
fn opencode_behind_a_shim_on_path_is_the_real_one() {
    let t = tempfile::tempdir().unwrap();
    let (shims, bin) = (t.path().join("mise/shims"), t.path().join("bin"));
    script(&shims.join("opencode"), "exit 1");
    script(&bin.join("opencode"), "exit 0");
    let no_mise = t.path().join("no-mise");
    let got = resolve_opencode(
        Path::new("opencode"),
        t.path(),
        &lookup(&[&shims, &bin], &no_mise),
    )
    .unwrap();
    assert_eq!(got, bin.join("opencode"));
}

#[test]
fn opencode_shim_resolves_through_mise_to_the_latest_link() {
    let t = tempfile::tempdir().unwrap();
    let shim = t.path().join("mise/shims/opencode");
    script(&shim, "exit 1");
    let tool = t.path().join("mise/installs/opencode");
    script(&tool.join("1.0.0/opencode"), "exit 0");
    std::os::unix::fs::symlink("./1.0.0", tool.join("latest")).unwrap();
    let mise = t.path().join("fake-mise");
    script(
        &mise,
        &format!("echo '{}'", tool.join("1.0.0/opencode").display()),
    );
    let shims = shim.parent().unwrap();
    // found by name, and named by path (`FLEET_OPENCODE_BIN`)
    for bin in [Path::new("opencode"), shim.as_path()] {
        let got = resolve_opencode(bin, t.path(), &lookup(&[shims], &mise)).unwrap();
        assert_eq!(got, tool.join("latest/opencode"), "{}", bin.display());
    }
}

#[test]
fn opencode_with_only_a_shim_is_an_error_that_names_it() {
    let t = tempfile::tempdir().unwrap();
    let shim = t.path().join("mise/shims/opencode");
    script(&shim, "exit 1");
    let mise = t.path().join("fake-mise");
    script(&mise, "exit 1");
    for bin in [Path::new("opencode"), shim.as_path()] {
        let err = resolve_opencode(bin, t.path(), &lookup(&[shim.parent().unwrap()], &mise))
            .unwrap_err()
            .to_string();
        assert!(err.contains(shim.to_str().unwrap()), "{err}");
        assert!(err.contains("install opencode"), "{err}");
        assert!(err.contains("FLEET_OPENCODE_BIN"), "{err}");
    }
}

#[test]
fn opencode_explicit_path_stays() {
    let t = tempfile::tempdir().unwrap();
    let (chosen, other) = (t.path().join("own/opencode"), t.path().join("bin"));
    script(&chosen, "exit 0");
    script(&other.join("opencode"), "exit 0");
    let no_mise = t.path().join("no-mise");
    let got = resolve_opencode(&chosen, t.path(), &lookup(&[&other], &no_mise)).unwrap();
    assert_eq!(got, chosen);
}

#[tokio::test]
async fn seed_error_carries_the_end_of_stderr() {
    let t = tempfile::tempdir().unwrap();
    let p = paths(t.path(), &[]);
    let broken = t.path().join("broken-opencode");
    // far more than a pipe holds, then the reason
    script(
        &broken,
        "i=0\nwhile [ $i -lt 3000 ]; do echo \"noise line $i of the broken build, long enough to fill a pipe\" >&2; i=$((i+1)); done\necho 'No version is set for shim: opencode' >&2\nexit 1",
    );
    let err = rebuild_seed(&p, &broken, TIMEOUT)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("could not build the opencode seed db"),
        "{err}"
    );
    assert!(
        err.contains("No version is set for shim: opencode"),
        "{err}"
    );
    assert!(err.contains("noise line 2999"), "{err}");
    assert!(!err.contains("noise line 2990"), "{err}");
    assert!(err.len() < 800, "{}", err.len());
}
