//! `fleet account import cswap`, cswap usage in `account ls` and `stats --by account`.
mod support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{Outcome, Store, Tokens, Verdict};
use support::TestEnv;

const LIST: &str = r#"{"schemaVersion":1,"activeAccountNumber":1,"accounts":[
 {"number":1,"email":"user1@example.com","usageStatus":"ok","usage":{"sevenDay":{"pct":41.0,"resetsAt":"2026-12-27T02:00:00+00:00","willLastToReset":true}}},
 {"number":2,"email":"user2@example.com","alias":"Spare","usageStatus":"ok","usage":{"sevenDay":{"pct":0.0,"resetsAt":"2026-12-29T02:00:00+00:00"}}},
 {"number":3,"email":"user3@example.com","disabled":true,"usageStatus":"ok","usage":null}
]}"#;

/// Lists accounts and nothing else: any other argv leaves a `forbidden` file and fails.
const FAKE: &str = r#"#!/bin/sh
dir=${0%/*}
if [ "$*" != "list --json" ]; then
  /usr/bin/perl -e 'syswrite STDOUT, "@ARGV\n"' -- "$@" >>"$dir/forbidden"
  exit 2
fi
/usr/bin/perl -e 'syswrite STDOUT, "@ARGV\n"' -- "$@" >>"$dir/calls"
[ -f "$dir/fail" ] && exit 1
/bin/cat "$dir/list.json"
"#;

struct Fake {
    dir: PathBuf,
}

/// A config naming the fake as `[cswap] bin`, followed by `accounts`.
fn setup(env: &TestEnv, accounts: &str) -> Fake {
    let dir = env.temp.path().join("fake");
    fs::create_dir_all(&dir).unwrap();
    let bin = dir.join("cswap");
    fs::write(&bin, FAKE).unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(dir.join("list.json"), LIST).unwrap();
    let config = env.temp.path().join("config");
    fs::create_dir_all(&config).unwrap();
    fs::write(
        config.join("config.toml"),
        format!("[cswap]\nbin = \"{}\"\n{accounts}", bin.display()),
    )
    .unwrap();
    Fake { dir }
}

fn run(env: &TestEnv, args: &[&str]) -> (bool, String, String) {
    let o = env
        .fleet(args)
        .current_dir(env.temp.path())
        .output()
        .unwrap();
    (
        o.status.success(),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

fn ok(env: &TestEnv, args: &[&str]) -> String {
    let (success, out, err) = run(env, args);
    assert!(success, "{args:?}: {err}");
    out
}

fn load(env: &TestEnv) -> config::Config {
    config::load(&env.paths(), None, &toml::Table::new())
        .unwrap()
        .0
}

fn row<'a>(out: &'a str, name: &str) -> &'a str {
    out.lines()
        .find(|l| l.split_whitespace().next() == Some(name))
        .unwrap_or_else(|| panic!("no row {name} in {out}"))
}

#[test]
fn import_creates_one_per_account() {
    let env = TestEnv::new();
    let fake = setup(&env, "");
    let _d = env.start_fleetd();
    let out = ok(&env, &["account", "import", "cswap"]);
    assert!(out.contains("added: cswap-1, spare, cswap-3"), "{out}");
    let cfg = load(&env);
    for (name, sel) in [("cswap-1", "1"), ("spare", "2"), ("cswap-3", "3")] {
        let a = &cfg.accounts[name];
        assert_eq!(
            (a.runtime.as_str(), a.cswap.as_deref()),
            ("claude", Some(sel))
        );
        assert_eq!(a.config_dir, None);
    }
    let ls = ok(&env, &["account", "ls"]);
    assert!(row(&ls, "cswap-3").contains("paused"), "{ls}");
    assert!(!row(&ls, "cswap-1").contains("paused"), "{ls}");
    assert!(!fake.dir.join("forbidden").exists());
}

#[test]
fn import_twice_is_noop() {
    let env = TestEnv::new();
    setup(&env, "");
    let _d = env.start_fleetd();
    ok(&env, &["account", "import", "cswap"]);
    let file = env.temp.path().join("config/config.toml");
    let before = fs::read_to_string(&file).unwrap();
    let out = ok(&env, &["account", "import", "cswap"]);
    assert_eq!(out, "exists: cswap-1, spare, cswap-3\n");
    assert_eq!(fs::read_to_string(&file).unwrap(), before);
}

#[test]
fn import_keeps_an_account_added_under_another_name() {
    let env = TestEnv::new();
    setup(
        &env,
        "[accounts.mine]\nruntime = \"claude\"\ncswap = \"user1@example.com\"\n",
    );
    let _d = env.start_fleetd();
    let out = ok(&env, &["account", "import", "cswap"]);
    assert!(out.contains("exists: mine"), "{out}");
    assert!(!load(&env).accounts.contains_key("cswap-1"));
}

#[test]
fn import_reads_bin_from_config() {
    let env = TestEnv::new();
    let fake = setup(&env, "");
    let _d = env.start_fleetd();
    ok(&env, &["account", "import", "cswap"]);
    let calls = fs::read_to_string(fake.dir.join("calls")).unwrap();
    assert!(calls.lines().all(|l| l == "list --json"), "{calls}");
    assert!(!fake.dir.join("forbidden").exists());

    fs::write(fake.dir.join("fail"), "").unwrap();
    let (success, _, err) = run(&env, &["account", "import", "cswap"]);
    assert!(!success && err.contains("list --json failed"), "{err}");
}

const ONE: &str = "[accounts.cswap-1]\nruntime = \"claude\"\ncswap = \"1\"\n";

#[test]
fn ls_shows_cswap_usage() {
    let env = TestEnv::new();
    let fake = setup(&env, ONE);
    // the system time zone, which both fleetd and the CLI use here
    let at: jiff::Timestamp = "2026-12-27T02:00:00+00:00".parse().unwrap();
    let at = at.to_zoned_datetime(jiff::tz::TimeZone::system());
    let want = format!("cswap 41% resets {}", at.strftime("%b %d %H:%M"));
    let offline = ok(&env, &["account", "ls"]);
    assert!(
        row(&offline, "cswap-1").contains(want.as_str()),
        "{offline}"
    );
    {
        let _d = env.start_fleetd();
        // fleetd reads cswap in the background
        let deadline = Instant::now() + support::WAIT;
        loop {
            let out = ok(&env, &["account", "ls"]);
            if row(&out, "cswap-1").contains(want.as_str()) {
                break;
            }
            assert!(Instant::now() < deadline, "{out}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    fs::write(fake.dir.join("fail"), "").unwrap();
    let out = ok(&env, &["account", "ls"]);
    assert!(row(&out, "cswap-1").contains("cswap: unavailable"), "{out}");
    assert!(!fake.dir.join("forbidden").exists());
}

fn outcome(n: u64, account: Option<&str>) -> Outcome {
    Outcome {
        account: account.map(Into::into),
        launch_id: format!("L-{n}"),
        run_id: None,
        ts: 100,
        project: "demo".into(),
        ticket: format!("T-{n}"),
        runtime: Some("claude".into()),
        persona: Some("coder".into()),
        model: Some("m".into()),
        effort: None,
        started: 0,
        closed: 60,
        final_state: "done".into(),
        source: None,
        duration_s: 60,
        launches: 1,
        messages: 0,
        tokens: Some(Tokens {
            input: n,
            output: 0,
            cache_read: 0,
            cache_write: 0,
        }),
        verdict: Some(Verdict::Pass),
        note: None,
    }
}

#[test]
fn stats_by_account_shows_cswap_pct() {
    let env = TestEnv::new();
    setup(&env, ONE);
    let state = env.temp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2026-01-01T00:00:00Z".parse().unwrap()));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), clock)
            .await
            .unwrap();
        for o in [outcome(1, Some("cswap-1")), outcome(2, None)] {
            assert!(s.insert_outcome(o).await.unwrap());
        }
    });
    let args = ["stats", "--all-projects", "--by", "account"];
    let check = |out: &str| {
        assert!(out.starts_with("ACCOUNT CSWAP "), "{out}");
        let fields: Vec<&str> = row(out, "cswap-1").split_whitespace().collect();
        assert_eq!(fields[1], "41%", "{out}");
    };
    check(&ok(&env, &args));
    let _d = env.start_fleetd();
    let deadline = Instant::now() + support::WAIT;
    while !ok(&env, &args).contains("41%") {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(100));
    }
    check(&ok(&env, &args));
}

const HINT: &str = "/plugin install fleet@fleet";

#[test]
fn add_cswap_prints_the_profile_plugin_hint_once() {
    let env = TestEnv::new();
    setup(&env, "");
    let out = ok(
        &env,
        &["account", "add", "b", "--runtime", "claude", "--cswap", "2"],
    );
    assert!(out.contains("added account b"), "{out}");
    assert!(out.contains("`cswap run 2`"), "{out}");
    assert_eq!(out.matches(HINT).count(), 1, "{out}");
    for hint in ["bypass permissions", "claude plugin"] {
        assert!(!out.contains(hint), "{out}");
    }
}

#[test]
fn import_skips_api_key_accounts_and_hints_once() {
    let env = TestEnv::new();
    let fake = setup(&env, "");
    fs::write(
        fake.dir.join("list.json"),
        r#"{"schemaVersion":1,"accounts":[
        {"number":1,"email":"user1@example.com","usageStatus":"ok","usage":{"sevenDay":{"pct":1.0}}},
        {"number":2,"email":"user2@example.com","usageStatus":"api_key","usage":null},
        {"number":3,"email":"user3@example.com","usageStatus":"token_expired","usage":null},
        {"number":4,"email":"user4@example.com","usageStatus":"relogin_required","usage":null}]}"#,
    )
    .unwrap();
    let out = ok(&env, &["account", "import", "cswap"]);
    assert!(out.contains("added: cswap-1, cswap-3, cswap-4\n"), "{out}");
    assert!(out.contains("skipped API key account 2\n"), "{out}");
    assert_eq!(out.matches(HINT).count(), 1, "{out}");
    assert!(!load(&env).accounts.contains_key("cswap-2"));
    let ls = ok(&env, &["account", "ls"]);
    assert!(
        row(&ls, "cswap-3").contains("cswap usage unknown (token_expired)"),
        "{ls}"
    );
    assert!(row(&ls, "cswap-4").contains("needs cswap login 4"), "{ls}");
}
