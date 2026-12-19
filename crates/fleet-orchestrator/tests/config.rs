mod support;

use std::time::Duration;

use fleet_orchestrator::config::{self, ExecLevel, Merge};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use support::TestEnv;

fn paths(env: &TestEnv) -> Paths {
    let vars = env.env_vars();
    Paths::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()))
}

fn write(p: &std::path::Path, s: &str) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, s).unwrap();
}

fn none() -> toml::Table {
    toml::Table::new()
}

#[test]
fn defaults_parse() {
    let env = TestEnv::new();
    let (c, w) = config::load(&paths(&env), None, &none()).unwrap();
    assert!(w.is_empty());
    assert_eq!(c.capacity.hard_max, 10);
    assert_eq!(c.timers.idle_every, Duration::from_secs(30 * 60));
    assert_eq!(c.review.exec, ExecLevel::Light);
    assert_eq!(c.exec, ExecLevel::Local);
    assert_eq!(c.merge, Merge::Never);
    assert!(c.checks.enabled);
    assert_eq!(c.checks.log_lines, 200);
    assert!(c.github.token.is_none());
    assert!(c.runtimes.contains_key("claude"));
}

#[test]
fn project_layer_wins_over_global() {
    let env = TestEnv::new();
    let p = paths(&env);
    write(&p.config_dir.join("config.toml"), "exec = \"light\"\n");
    let root = env.temp.path().join("demo");
    write(&root.join(".fleet.toml"), "exec = \"ci\"\n");
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, _) = config::load(&p, Some(&proj), &none()).unwrap();
    assert_eq!(c.exec, ExecLevel::Ci);

    let env2 = TestEnv::new();
    let p2 = paths(&env2);
    write(&p2.config_dir.join("config.toml"), "exec = \"local\"\n");
    let flags: toml::Table = "exec = \"ci\"".parse().unwrap();
    let (c, _) = config::load(&p2, None, &flags).unwrap();
    assert_eq!(c.exec, ExecLevel::Ci);
}

#[test]
fn in_repo_file_wins_over_personal_and_warns() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[defaults]\nmodel = \"sonnet\"\n",
    );
    write(
        &p.config_dir.join("projects/demo.toml"),
        "[defaults]\nmodel = \"opus\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert_eq!(c.defaults.model.as_deref(), Some("sonnet"));
    assert!(
        w.iter()
            .any(|m| m.contains("both .fleet.toml and projects/demo.toml")),
        "{w:?}"
    );
}

#[test]
fn unknown_key_is_an_error() {
    let env = TestEnv::new();
    let p = paths(&env);
    write(
        &p.config_dir.join("config.toml"),
        "[capacity]\nhard_mx = 3\n",
    );
    let e = config::check(&p, None, &none()).unwrap_err();
    assert!(e.to_string().contains("hard_mx"), "{e}");
}

#[test]
fn exec_tighten_only() {
    assert_eq!(
        ExecLevel::Local.tighten(ExecLevel::Light).unwrap(),
        ExecLevel::Light
    );
    assert!(ExecLevel::Ci.tighten(ExecLevel::Light).is_err());
}

#[test]
fn ci_list_includes_light() {
    let env = TestEnv::new();
    let (c, _) = config::load(&paths(&env), None, &none()).unwrap();
    let ci = &c.guards.exec[&ExecLevel::Ci].block;
    assert!(ci.iter().any(|b| b == "cargo test"));
    assert!(ci.iter().any(|b| b == "cargo doc"));
    assert!(!ci.iter().any(|b| b == "@light"));
}

#[test]
fn requires_keys_and_github_token() {
    let env = TestEnv::new();
    let p = paths(&env);
    write(
        &p.config_dir.join("config.toml"),
        "[requires]\ncpu_max_pct = 80.0\nmin_free_gb = 2.0\ndisk_min_gb = 20\nswap_max_gb = 4\nwindow = \"09:00-18:00\"\n[github]\ntoken = \"op://v/i/f\"\n",
    );
    let (c, _) = config::load(&p, None, &none()).unwrap();
    assert_eq!(c.requires.cpu_max_pct, Some(80.0));
    assert_eq!(c.github.token.as_deref(), Some("op://v/i/f"));
    write(
        &p.config_dir.join("config.toml"),
        "[github]\ntoken = \"ghp_plain\"\n",
    );
    assert!(config::load(&p, None, &none()).is_err());
}

#[test]
fn personal_file_used_when_no_repo_file() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    std::fs::create_dir_all(&root).unwrap();
    write(
        &p.config_dir.join("projects/demo.toml"),
        "[defaults]\nmodel = \"opus\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert_eq!(c.defaults.model.as_deref(), Some("opus"));
    assert!(w.is_empty());
}

#[test]
fn errors_name_the_layer_file() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(&p.config_dir.join("config.toml"), "exec = \"light\"\n");
    write(
        &root.join(".fleet.toml"),
        "[capacity]\nhard_max = \"many\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let e = config::check(&p, Some(&proj), &none())
        .unwrap_err()
        .to_string();
    assert!(e.contains(".fleet.toml"), "{e}");
    assert!(!e.contains("config.toml"), "{e}");
}

#[test]
fn enum_values_reject_typos() {
    let env = TestEnv::new();
    let p = paths(&env);
    for bad in [
        "max_workers = \"autp\"",
        "memory_pressure_max = \"wam\"",
        "thermal_max = \"hot\"",
    ] {
        write(
            &p.config_dir.join("config.toml"),
            &format!("[requires]\n{bad}\n"),
        );
        assert!(config::check(&p, None, &none()).is_err(), "{bad}");
    }
    write(
        &p.config_dir.join("config.toml"),
        "[requires]\nmax_workers = 4\n",
    );
    let (c, _) = config::load(&p, None, &none()).unwrap();
    assert_eq!(c.requires.max_workers, Some(config::MaxWorkers::Count(4)));
}

#[test]
fn malformed_window_rejected_at_load() {
    let env = TestEnv::new();
    let p = paths(&env);
    for bad in ["25:00-08:00", "22:00", "ab-cd", "22:00-08:60"] {
        write(
            &p.config_dir.join("config.toml"),
            &format!("[requires]\nwindow = \"{bad}\"\n"),
        );
        let e = config::load(&p, None, &none()).unwrap_err().to_string();
        assert!(e.contains("requires.window"), "{bad}: {e}");
    }
    write(
        &p.config_dir.join("config.toml"),
        "[requires]\nwindow = \"22:00-08:00\"\n",
    );
    assert!(config::load(&p, None, &none()).is_ok());
}

#[test]
fn durations_reject_zero_and_missing_units() {
    let env = TestEnv::new();
    let p = paths(&env);
    for bad in [
        "[checks]\npoll = \"60\"\n",
        "[checks]\npoll = \"0s\"\n",
        "[timers]\nspool_replay = \"0s\"\n",
    ] {
        write(&p.config_dir.join("config.toml"), bad);
        assert!(config::check(&p, None, &none()).is_err(), "{bad}");
    }
    write(
        &p.config_dir.join("config.toml"),
        "[checks]\npoll = \"90s\"\n",
    );
    let (c, _) = config::load(&p, None, &none()).unwrap();
    assert_eq!(c.checks.poll, Duration::from_secs(90));
}
