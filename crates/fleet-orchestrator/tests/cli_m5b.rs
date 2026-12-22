//! M5b CLI surface: `account`, `switch`, `spawn --account`, `stats --by`.
mod support;

mod manage_rig;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{Outcome, Store, Tokens, Verdict};
use manage_rig::{Rig, rt};
use serde_json::{Value, json};
use support::TestEnv;

fn config_file(env: &TestEnv) -> PathBuf {
    env.temp.path().join("config/config.toml")
}

fn write_config(env: &TestEnv, text: &str) {
    fs::create_dir_all(env.temp.path().join("config")).unwrap();
    fs::write(config_file(env), text).unwrap();
}

fn load(env: &TestEnv) -> config::Config {
    config::load(&env.paths(), None, &toml::Table::new())
        .unwrap()
        .0
}

fn run(env: &TestEnv, args: &[&str]) -> (bool, String, String) {
    let o = env
        .fleet(args)
        .env("TZ", "UTC")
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

#[test]
fn account_add_writes_config_keeps_comments() {
    let env = TestEnv::new();
    write_config(&env, "# my machine\non_limit = \"wait\" # keep me\n");
    let out = ok(
        &env,
        &[
            "account",
            "add",
            "work",
            "--runtime",
            "claude",
            "--priority",
            "5",
            "--project",
            "demo",
            "--project",
            "other",
            "--no-login",
        ],
    );
    let text = fs::read_to_string(config_file(&env)).unwrap();
    assert!(text.contains("# my machine"), "{text}");
    assert!(text.contains("# keep me"), "{text}");
    assert!(text.contains("[accounts.work]"), "{text}");
    let cfg = load(&env);
    let a = &cfg.accounts["work"];
    let home = env.temp.path().join("home/.claude-accounts/work");
    assert_eq!(a.runtime, "claude");
    assert_eq!(a.priority, 5);
    assert_eq!(a.projects, ["demo", "other"]);
    assert_eq!(a.config_dir.as_deref(), Some(home.to_str().unwrap()));
    assert!(home.is_dir());
    let at = home.display();
    for cmd in [
        "claude plugin marketplace add oscarbc96/fleet",
        "claude plugin install fleet@fleet",
        "claude --permission-mode bypassPermissions",
    ] {
        assert!(
            out.contains(&format!("CLAUDE_CONFIG_DIR={at} {cmd}")),
            "{out}"
        );
    }

    assert!(
        out.contains(
            "start claude once in this home and accept the bypass permissions prompt, so \
             unattended workers do not stop there:"
        ),
        "{out}"
    );

    let out = ok(
        &env,
        &[
            "account",
            "add",
            "oc",
            "--runtime",
            "opencode",
            "--integration",
            "anthropic",
            "--credential",
            "second",
        ],
    );
    assert!(
        out.contains(
            "the credential must be in the opencode seed: run `opencode auth login`, then \
             `fleet seed --rebuild`"
        ),
        "{out}"
    );
    let cfg = load(&env);
    assert_eq!(cfg.accounts["oc"].integration.as_deref(), Some("anthropic"));
    assert_eq!(cfg.accounts["oc"].credential.as_deref(), Some("second"));
    assert_eq!(cfg.accounts.len(), 2);
}

#[test]
fn account_add_invalid_restores_file() {
    let env = TestEnv::new();
    let before = "# mine\non_limit = \"wait\"\n";
    write_config(&env, before);
    let (success, _, err) = run(&env, &["account", "add", "oc", "--runtime", "opencode"]);
    assert!(!success);
    assert!(err.contains("integration and credential"), "{err}");
    assert_eq!(fs::read_to_string(config_file(&env)).unwrap(), before);

    // no file before: none after, and no home is created
    fs::remove_file(config_file(&env)).unwrap();
    let (success, _, _) = run(
        &env,
        &["account", "add", "Bad", "--runtime", "claude", "--no-login"],
    );
    assert!(!success);
    assert!(!config_file(&env).exists());
    assert!(!env.temp.path().join("home/.claude-accounts/Bad").exists());
}

#[test]
fn account_add_opens_login_tab() {
    let rig = Rig::new("");
    let home = rig.env.temp.path().join("home/.claude-accounts/work");
    let args = ["account", "add", "work", "--runtime", "claude"];
    rig.ok(&rig.repo, &args);
    let windows = rig.windows();
    assert_eq!(windows.len(), 1, "{windows:?}");
    assert!(windows[0].contains("login work"), "{windows:?}");
    assert!(
        windows[0].ends_with(&format!(
            "-- env CLAUDE_CONFIG_DIR={} claude /login",
            home.display()
        )),
        "{windows:?}"
    );

    // again: only the login reopens; the runtime must match
    let file = rig.env.temp.path().join("config/config.toml");
    let before = fs::read_to_string(&file).unwrap();
    rig.ok(&rig.repo, &args);
    assert_eq!(rig.windows().len(), 2);
    assert_eq!(fs::read_to_string(&file).unwrap(), before);
    rig.cli(
        &rig.repo,
        &["account", "add", "work", "--runtime", "opencode"],
    )
    .assert()
    .failure();
    assert_eq!(fs::read_to_string(&file).unwrap(), before);
}

#[test]
fn account_add_cswap_writes_the_selector_and_skips_login() {
    let rig = Rig::new("");
    let args = ["account", "add", "b", "--runtime", "claude", "--cswap", "2"];
    let out = rig.ok(&rig.repo, &args);
    assert!(rig.windows().is_empty(), "{:?}", rig.windows());
    let file = rig.env.temp.path().join("config/config.toml");
    let text = fs::read_to_string(&file).unwrap();
    assert!(text.contains("cswap = \"2\""), "{text}");
    assert!(!text.contains("config_dir"), "{text}");
    assert_eq!(load(&rig.env).accounts["b"].cswap.as_deref(), Some("2"));
    assert!(!rig.env.temp.path().join("home/.claude-accounts").exists());
    // a cswap account does not keep the default login in rotation
    assert!(out.contains(NOTE), "{out}");

    // again: still no login
    rig.ok(&rig.repo, &args);
    assert!(rig.windows().is_empty(), "{:?}", rig.windows());
    assert_eq!(fs::read_to_string(&file).unwrap(), text);
}

#[test]
fn account_add_default_home_no_env() {
    let rig = Rig::new("");
    let home = rig.env.temp.path().join("claude");
    let out = rig.ok(
        &rig.repo,
        &[
            "account",
            "add",
            "main",
            "--runtime",
            "claude",
            "--config-dir",
            home.to_str().unwrap(),
        ],
    );
    let windows = rig.windows();
    assert!(windows[0].ends_with("-- claude /login"), "{windows:?}");
    assert!(!windows[0].contains("CLAUDE_CONFIG_DIR"), "{windows:?}");
    assert!(!out.contains("CLAUDE_CONFIG_DIR"), "{out}");
    assert!(out.contains("claude plugin install fleet@fleet"), "{out}");
    assert!(
        out.lines()
            .any(|l| l == "  claude --permission-mode bypassPermissions"),
        "{out}"
    );
}

const NOTE: &str = "note: claude launches now pick among configured accounts; to keep the \
default login in rotation: fleet account add <name> --runtime claude --config-dir ";

#[test]
fn account_add_warns_when_no_account_keeps_the_default_login() {
    let env = TestEnv::new();
    let add = |name: &str, extra: &[&str]| {
        let mut args = vec!["account", "add", name, "--runtime", "claude", "--no-login"];
        args.extend(extra);
        ok(&env, &args)
    };
    // the default home is `~/.claude` unless overridden
    let default = env.temp.path().join("home/.claude");
    let out = env
        .fleet(&["account", "add", "w", "--runtime", "claude", "--no-login"])
        .env("FLEET_CLAUDE_HOME", &default)
        .current_dir(env.temp.path())
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&out.stdout);
    let want = format!("{NOTE}~/.claude --no-login");
    assert!(out.lines().any(|l| l == want), "{out}");

    // an overridden default home is named as it is
    let home = env.temp.path().join("claude");
    let want = format!("{NOTE}{} --no-login", home.display());
    let out = add("x", &[]);
    assert!(out.lines().any(|l| l == want), "{out}");
    // nothing added: no note
    assert!(!add("x", &[]).contains("note:"));
    let out = add("main", &["--config-dir", home.to_str().unwrap()]);
    assert!(!out.contains("note:"), "{out}");
    assert!(!add("y", &[]).contains("note:"));
    // opencode accounts do not move claude launches
    let out = ok(
        &env,
        &[
            "account",
            "add",
            "oc",
            "--runtime",
            "opencode",
            "--integration",
            "i",
            "--credential",
            "c",
        ],
    );
    assert!(!out.contains("note:"), "{out}");
}

const THREE: &str = "[accounts.a]\nruntime = \"claude\"\npriority = 1\nprojects = [\"demo\"]\n\n\
     [accounts.b]\nruntime = \"claude\"\nconfig_dir = \"~/b\"\npriority = 2\nbudget_daily = 0\n\n\
     [accounts.c]\nruntime = \"claude\"\nconfig_dir = \"~/c\"\nbudget_daily = 5000\n\n\
     [accounts.d]\nruntime = \"claude\"\nconfig_dir = \"~/d\"\n";

/// Pins, a paused account and a limit that resets at 2100-01-01 00:00 UTC.
fn seed_states(env: &TestEnv) {
    let state = env.temp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2026-01-01T00:00:00Z".parse().unwrap()));
    rt().block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), clock)
            .await
            .unwrap();
        s.set_account_pin("*", Some("a"), 0).await.unwrap();
        s.set_account_pin("project:demo", Some("a"), 0)
            .await
            .unwrap();
        s.set_account_paused("d", true, 0).await.unwrap();
        s.set_account_limited("c", Some(4_102_444_800), Some("rate limit"), 0)
            .await
            .unwrap();
    });
}

const TABLE: &str = "\
NAME  RUNTIME  PRIORITY  STATE                5H  7D  TODAY/BUDGET  PINS            LIVE
a     claude   1         ok                   0   0   0/-           *,project:demo  0
b     claude   2         over budget          0   0   0/0           -               0
c     claude   100       limited until 00:00  0   0   0/5000        -               0
d     claude   100       paused               0   0   0/-           -               0
";

#[test]
fn account_ls_table() {
    let env = TestEnv::new();
    write_config(&env, THREE);
    // no database yet: the configured accounts, nothing booked
    let out = ok(&env, &["account", "ls"]);
    assert_eq!(out.lines().count(), 5, "{out}");
    assert!(!env.temp.path().join("state/fleet.db").exists());

    seed_states(&env);
    // fleetd down: the store, read only
    let (success, out, err) = run(&env, &["account", "ls"]);
    assert!(success, "{err}");
    assert_eq!(out, TABLE);
    assert!(err.contains("read-only view"), "{err}");

    let _d = env.start_fleetd();
    assert_eq!(ok(&env, &["account", "ls"]), TABLE);
    let rows: Value = serde_json::from_str(&ok(&env, &["account", "ls", "--json"])).unwrap();
    assert_eq!(rows[0]["name"], "a");
    assert_eq!(rows[2]["limited_until"], 4_102_444_800_i64);
    assert_eq!(rows[3]["paused"], true);
}

fn rows(env: &TestEnv) -> Vec<Value> {
    serde_json::from_str(&ok(env, &["account", "ls", "--json"])).unwrap()
}

#[test]
fn account_use_and_clear() {
    let env = TestEnv::new();
    write_config(&env, THREE);
    let _d = env.start_fleetd();
    ok(&env, &["account", "use", "b"]);
    ok(&env, &["account", "use", "c", "--project", "demo"]);
    let r = rows(&env);
    assert_eq!(r[1]["pins"], json!(["*"]));
    assert_eq!(r[2]["pins"], json!(["project:demo"]));
    ok(&env, &["account", "use", "--clear", "--project", "demo"]);
    let r = rows(&env);
    assert_eq!(r[1]["pins"], json!(["*"]));
    assert_eq!(r[2]["pins"], json!([]));
    ok(&env, &["account", "use", "--clear"]);
    assert_eq!(rows(&env)[1]["pins"], json!([]));
    // a name or --clear, not both and not neither
    assert!(!run(&env, &["account", "use"]).0);
    assert!(!run(&env, &["account", "use", "b", "--clear"]).0);
    let (success, _, err) = run(&env, &["account", "use", "nope"]);
    assert!(!success);
    assert!(err.contains("no account nope"), "{err}");
}

#[test]
fn account_pause_resume() {
    let env = TestEnv::new();
    write_config(&env, THREE);
    let _d = env.start_fleetd();
    ok(&env, &["account", "pause", "a"]);
    assert_eq!(rows(&env)[0]["paused"], true);
    ok(&env, &["account", "resume", "a"]);
    assert_eq!(rows(&env)[0]["paused"], false);
}

fn project(env: &TestEnv) -> PathBuf {
    let root = env.temp.path().join("demo");
    fs::create_dir_all(root.join(".fleet/tickets")).unwrap();
    let ok = std::process::Command::new("git")
        .args(["init", "-q"])
        .arg(&root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .unwrap()
        .success();
    assert!(ok);
    root
}

/// Run the CLI against a daemon that answers `method` with `reply`; returns the params it got
/// and stdout.
fn against_fake(
    env: &TestEnv,
    cwd: &Path,
    args: &[&str],
    method: &str,
    reply: Value,
) -> (Value, String) {
    let sock = env.socket_path();
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let method = method.to_owned();
    let t = std::thread::spawn(move || {
        let stream = support::accept_timeout(&listener, std::time::Duration::from_secs(20))
            .expect("no client");
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = stream;
        let mut seen = Value::Null;
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            let v: Value = serde_json::from_str(&line).unwrap();
            line.clear();
            let id = v["id"].clone();
            let result = if v["method"] == "hello" {
                json!({"daemon_version": env!("CARGO_PKG_VERSION"),
                    "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION,
                    "pid": 1, "socket": "x"})
            } else {
                assert_eq!(v["method"], method.as_str());
                seen = v["params"].clone();
                reply.clone()
            };
            writeln!(w, "{}", json!({"jsonrpc":"2.0","id":id,"result":result})).unwrap();
        }
        seen
    });
    let o = env.fleet(args).current_dir(cwd).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    (
        t.join().unwrap(),
        String::from_utf8_lossy(&o.stdout).into_owned(),
    )
}

#[test]
fn switch_prints_pending() {
    let env = TestEnv::new();
    let view = |mode: &str, pending: bool| json!({"run":"T-1","from":"a","to":"b","mode":mode,"pending":pending});
    let (seen, out) = against_fake(
        &env,
        env.temp.path(),
        &["switch", "T-1", "b"],
        "switch",
        view("handoff", true),
    );
    assert_eq!(
        seen,
        json!({"run":"T-1","account":"b","now":false,"project":null})
    );
    assert_eq!(out, "switch pending: T-1 -> b (waits for idle)\n");
    // inside a project the run is that project's
    let root = project(&env);
    let (seen, _) = against_fake(
        &env,
        &root,
        &["switch", "T-1", "b"],
        "switch",
        view("handoff", true),
    );
    assert_eq!(seen["project"], "demo");
    for mode in ["handoff", "auth"] {
        let (seen, out) = against_fake(
            &env,
            env.temp.path(),
            &["switch", "T-1", "b", "--now"],
            "switch",
            view(mode, false),
        );
        assert_eq!(seen["now"], true);
        assert_eq!(out, format!("switched: T-1 -> b ({mode})\n"));
    }
}

#[test]
fn spawn_account_flag() {
    let env = TestEnv::new();
    let root = project(&env);
    let (seen, _) = against_fake(
        &env,
        &root,
        &["spawn", "T-1", "--session", "S-test", "--account", "b"],
        "spawn",
        json!({}),
    );
    assert_eq!(seen["account"], "b");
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
        duration_s: 60,
        final_state: "done".into(),
        verdict: Some(Verdict::Pass),
        launches: 1,
        messages: 0,
        note: None,
        tokens: Some(Tokens {
            input: n,
            output: n,
            cache_read: 0,
            cache_write: 0,
        }),
        source: None,
    }
}

const BY_ACCOUNT: &str = "\
ACCOUNT RUNTIME   PERSONA    MODEL                N PASS FAIL ABANDONED RELAUNCHED UNVERIFIED STOPPED PASS_RATE MEDIAN_MIN MEAN_LAUNCHES MEAN_MESSAGES    TOKENS
-       claude    coder      m                    1    1    0         0          0          0       0      100%        1.0           1.0           0.0      2000
a       claude    coder      m                    2    2    0         0          0          0       0      100%        1.0           1.0           0.0       202
pass% = pass / (pass + fail + abandoned); unverified, relaunched and stopped launches are not graded
";

#[test]
fn stats_by_account() {
    let env = TestEnv::new();
    let state = env.temp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2026-01-01T00:00:00Z".parse().unwrap()));
    rt().block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), clock)
            .await
            .unwrap();
        for o in [
            outcome(1, Some("a")),
            outcome(100, Some("a")),
            outcome(1000, None),
        ] {
            assert!(s.insert_outcome(o).await.unwrap());
        }
    });
    let args = ["stats", "--all-projects", "--by", "account"];
    assert_eq!(ok(&env, &args), BY_ACCOUNT, "offline");
    let _d = env.start_fleetd();
    assert_eq!(ok(&env, &args), BY_ACCOUNT, "through fleetd");
    let json: Value = serde_json::from_str(&ok(
        &env,
        &["stats", "--all-projects", "--by", "account", "--json"],
    ))
    .unwrap();
    assert_eq!(json[0]["account"], Value::Null);
    assert_eq!(json[1]["account"], "a");
    // the default groups by model: one group, no account column
    for args in [
        &["stats", "--all-projects"][..],
        &["stats", "--all-projects", "--by", "model"][..],
    ] {
        let out = ok(&env, args);
        assert!(!out.contains("ACCOUNT"), "{out}");
        assert_eq!(out.lines().count(), 3, "{out}");
    }
}
