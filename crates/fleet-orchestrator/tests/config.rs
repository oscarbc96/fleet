mod support;

use std::time::Duration;

use fleet_orchestrator::config::{self, ExecLevel, Merge};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::project::Project;
use support::TestEnv;

fn paths(env: &TestEnv) -> Paths {
    env.paths()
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
    assert_eq!(c.exec.level, ExecLevel::Local);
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
    assert_eq!(c.exec.level, ExecLevel::Ci);

    let env2 = TestEnv::new();
    let p2 = paths(&env2);
    write(&p2.config_dir.join("config.toml"), "exec = \"local\"\n");
    let flags: toml::Table = "exec = \"ci\"".parse().unwrap();
    let (c, _) = config::load(&p2, None, &flags).unwrap();
    assert_eq!(c.exec.level, ExecLevel::Ci);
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

fn load_global(global: &str) -> fleet_orchestrator::Result<(config::Config, Vec<String>)> {
    let env = TestEnv::new();
    let p = paths(&env);
    write(&p.config_dir.join("config.toml"), global);
    config::load(&p, None, &none())
}

const VM_HOST: &str = "[[hosts]]\nname = \"vm\"\nrex = \"vm.example.com\"\ntags = [\"big-disk\"]\n";

#[test]
fn exec_remote_parses() {
    let (c, _) = load_global(&format!("exec = \"remote:vm\"\n{VM_HOST}")).unwrap();
    assert_eq!(
        c.exec,
        config::ExecSpec {
            level: ExecLevel::Remote,
            host: Some("vm".into())
        }
    );
    assert_eq!(c.exec.to_string(), "remote:vm");
    assert_eq!(c.exec.level.as_str(), "remote");
    let h = c.host("vm").unwrap();
    assert_eq!(
        (h.slots, h.root.as_str(), h.session.as_str(), h.tmp.as_str()),
        (2, "~/work", "fleet", "/tmp")
    );
    assert_eq!(h.max_runs, None);
}

#[test]
fn exec_remote_unknown_host_is_error() {
    let e = load_global("exec = \"remote:vm\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("no [[hosts]] entry named vm"), "{e}");
}

#[test]
fn host_rules_name_and_tag() {
    let host = config::HostCfg {
        name: "vm".into(),
        rex: "vm.example.com".into(),
        root: "~/work".into(),
        slots: 2,
        max_runs: None,
        tags: vec!["big-disk".into()],
        session: "fleet".into(),
        tmp: "/tmp".into(),
        run_gb: 4.0,
        role: Default::default(),
        key_ref: None,
        key_ref_next: None,
        tailnet: None,
        accept: Vec::new(),
    };
    let req = config::Requires {
        not_hosts: vec!["big-disk".into()],
        ..Default::default()
    };
    assert_eq!(
        config::host_allowed(&req, &host).unwrap_err(),
        "host vm is excluded by requires.not_hosts"
    );
    let req = config::Requires {
        hosts: Some(vec!["other".into()]),
        ..Default::default()
    };
    assert_eq!(
        config::host_allowed(&req, &host).unwrap_err(),
        "host vm is not in requires.hosts"
    );
    let req = config::Requires {
        hosts: Some(vec!["big-disk".into()]),
        ..Default::default()
    };
    assert!(config::host_allowed(&req, &host).is_ok());
    assert!(config::host_allowed(&config::Requires::default(), &host).is_ok());
}

#[test]
fn remote_project_excluded_by_own_rule_is_error() {
    let env = TestEnv::new();
    let p = paths(&env);
    write(
        &p.config_dir.join("config.toml"),
        &format!("exec = \"remote:vm\"\n{VM_HOST}"),
    );
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[requires]\nnot_hosts = [\"big-disk\"]\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let e = config::load(&p, Some(&proj), &none())
        .unwrap_err()
        .to_string();
    assert!(e.contains("excluded by requires.not_hosts"), "{e}");
    assert!(e.contains(".fleet.toml"), "{e}");
}

#[test]
fn tighten_local_remote_swap_allowed() {
    assert_eq!(
        ExecLevel::Local.tighten(ExecLevel::Remote).unwrap(),
        ExecLevel::Remote
    );
    assert_eq!(
        ExecLevel::Remote.tighten(ExecLevel::Local).unwrap(),
        ExecLevel::Local
    );
    assert!(ExecLevel::Light.tighten(ExecLevel::Remote).is_err());
    assert!(ExecLevel::Remote.tighten(ExecLevel::Light).is_ok());
}

#[test]
fn defaults_m2() {
    let env = TestEnv::new();
    let (c, _) = config::load(&paths(&env), None, &none()).unwrap();
    assert_eq!(c.liveness.stale_after, Duration::from_secs(600));
    assert_eq!(c.liveness.tool_max, Duration::from_secs(3600));
    assert_eq!(c.liveness.relaunch_max, 3);
    assert_eq!(c.liveness.relaunch_window, Duration::from_secs(3600));
    assert_eq!(c.liveness.limit_wait, Duration::from_secs(1800));
    assert_eq!(c.janitor.free_gb_min, 50.0);
    assert_eq!(c.janitor.min_interval, Duration::from_secs(3600));
    assert_eq!(c.janitor.keep_run_logs, Duration::from_secs(30 * 86400));
    assert_eq!(c.janitor.mise_prune, config::MisePrune::Weekly);
    assert_eq!(c.power.battery_warn_pct, 20.0);
    assert!(c.power.caffeinate);
    assert_eq!(c.weight, 1.0);
    assert!(c.hosts.is_empty());
    assert!(c.failover_chain.is_empty());
    let remote = &c.guards.exec[&ExecLevel::Remote].block;
    assert!(remote.iter().any(|b| b == "cargo test"));
}

#[test]
fn project_janitor_and_hosts_ignored_with_warning() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        &format!("[janitor]\nfree_gb_min = 1\n{VM_HOST}"),
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert_eq!(c.janitor.free_gb_min, 50.0);
    assert!(c.hosts.is_empty());
    assert!(
        w.iter()
            .any(|m| m.ends_with(".fleet.toml: [janitor] is global only; ignored")),
        "{w:?}"
    );
    assert!(
        w.iter()
            .any(|m| m.ends_with(".fleet.toml: [[hosts]] is global only; ignored")),
        "{w:?}"
    );
}

#[test]
fn failover_chain_bad_runtime_is_error() {
    let e = load_global("[failover_chain]\ncoder = [\"nope:opus\"]\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("failover_chain.coder"), "{e}");
    let (c, _) = load_global("[failover_chain]\ncoder = [\"claude:opus\"]\n").unwrap();
    assert_eq!(c.failover_chain["coder"], vec!["claude:opus".to_string()]);
}

#[test]
fn weight_zero_is_error() {
    let e = load_global("weight = 0\n").unwrap_err().to_string();
    assert!(e.contains("weight"), "{e}");
}

#[test]
fn host_run_gb_must_be_positive() {
    for bad in ["0", "-1.5", "inf", "nan"] {
        let e = load_global(&format!("{VM_HOST}run_gb = {bad}\n"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("run_gb") && e.contains("vm"), "{e}");
    }
    let (c, _) = load_global(&format!("{VM_HOST}run_gb = 2.5\n")).unwrap();
    assert_eq!(c.hosts[0].run_gb, 2.5);
}

#[test]
fn failover_chain_duplicate_entry_is_error() {
    let e = load_global(
        "[failover_chain]\ncoder = [\"claude:sonnet\", \"claude:opus\", \"claude:sonnet\"]\n",
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("failover_chain.coder"), "{e}");
    assert!(e.contains("twice"), "{e}");
    assert!(e.contains("claude:sonnet"), "{e}");
}

#[test]
fn defaults_m3() {
    let env = TestEnv::new();
    let (c, _) = config::load(&paths(&env), None, &none()).unwrap();
    assert_eq!(c.tracker.backend, config::TrackerBackend::Local);
    assert_eq!(c.tracker.dir, ".fleet/tickets");
    assert_eq!(c.tracker.prefix, "T");
    assert_eq!(c.tracker.ready_label, "fleet");
    assert_eq!(c.tracker.poll, Duration::from_secs(120));
    assert_eq!(c.tracker.write_retries, 5);
    assert!(c.orgs.is_empty());
    assert!(!c.auto_start.enabled);
    assert_eq!(c.auto_start.max, 2);
    assert_eq!(c.auto_start.every, Duration::from_secs(300));
    assert_eq!(c.auto_start.retry_after, Duration::from_secs(3600));
    assert!(!c.auto_manage.enabled);
    assert_eq!(c.auto_manage.after, Duration::from_secs(600));
    assert_eq!(c.auto_manage.healthy_after, Duration::from_secs(600));
    assert_eq!(c.auto_manage.max_per_day, 3);
    assert_eq!(c.prune.days, 14);
    assert_eq!(
        c.auto_manage.command,
        [
            "claude",
            "--model",
            "opus",
            "--permission-mode",
            "bypassPermissions",
            "-n",
            "{project}-manager",
            "You are the fleet manager of this project. Load the fleet-manager skill and run its \
             start of session."
        ]
    );
    assert!(!c.ntfy.enabled);
    assert_eq!(c.ntfy.server, "https://ntfy.sh");
    assert_eq!(c.ntfy.when, config::NtfyWhen::Always);
    assert_eq!(c.ntfy.away_after, Duration::from_secs(900));
    assert_eq!(c.ntfy.events, vec!["NEEDS_OWNER", "BLOCKED", "review"]);
    assert_eq!(c.ntfy.max_per_hour, 20);
}

#[test]
fn tracker_token_must_be_op_ref() {
    let e = load_global("[tracker.auth]\ntoken = \"plain\"\n")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("tracker.auth.token must be an op:// reference"),
        "{e}"
    );
    load_global("[tracker.auth]\ntoken = \"op://v/i/f\"\n").unwrap();
    let e = load_global("[tracker.auth]\nemail = \"not an address\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("tracker.auth.email"), "{e}");
    load_global("[tracker.auth]\nemail = \"owner@example.org\"\n").unwrap();
}

#[test]
fn ntfy_topic_must_be_op_ref() {
    let e = load_global("[ntfy]\ntopic = \"plain\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("ntfy.topic must be an op:// reference"), "{e}");
    let e = load_global("[ntfy]\ntoken = \"plain\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("ntfy.token must be an op:// reference"), "{e}");
    load_global("[ntfy]\ntopic = \"op://v/i/f\"\n").unwrap();
}

#[test]
fn ntfy_enabled_needs_topic() {
    let e = load_global("[ntfy]\nenabled = true\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("ntfy.topic"), "{e}");
    load_global("[ntfy]\nenabled = true\ntopic = \"op://v/i/f\"\n").unwrap();
}

#[test]
fn jira_needs_base_url_and_key() {
    let e = load_global("[tracker]\nbackend = \"jira\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("tracker.base_url"), "{e}");
    let e = load_global(
        "[tracker]\nbackend = \"jira\"\nbase_url = \"https://example.atlassian.net\"\n",
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("tracker.project_key"), "{e}");
    load_global(
        "[tracker]\nbackend = \"jira\"\nbase_url = \"https://example.atlassian.net\"\nproject_key = \"K\"\n[tracker.auth]\ntoken = \"op://v/i/f\"\nemail = \"owner@example.org\"\n",
    )
    .unwrap();
}

#[test]
fn linear_needs_team() {
    let e =
        load_global("[tracker]\nbackend = \"linear\"\n[tracker.auth]\ntoken = \"op://v/i/f\"\n")
            .unwrap_err()
            .to_string();
    assert!(e.contains("tracker.team"), "{e}");
    load_global(
        "[tracker]\nbackend = \"linear\"\nteam = \"ENG\"\n[tracker.auth]\ntoken = \"op://v/i/f\"\n",
    )
    .unwrap();
}

#[test]
fn orgs_global_only_warns_in_project() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[orgs.\"example-org\"]\nbackend = \"github\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert!(c.orgs.is_empty());
    assert!(
        w.iter()
            .any(|m| m.ends_with(".fleet.toml: [orgs] is global only; ignored")),
        "{w:?}"
    );
}

#[test]
fn orgs_star_fallback_parses() {
    let (c, _) = load_global(
        "[orgs.\"*\"]\nbackend = \"local\"\n[orgs.\"example-org\"]\nbackend = \"linear\"\nif_public = \"github\"\nteam = \"ENG\"\n",
    )
    .unwrap();
    assert_eq!(c.orgs["*"].backend, config::TrackerBackend::Local);
    assert_eq!(
        c.orgs["example-org"].backend,
        config::TrackerBackend::Linear
    );
    assert_eq!(
        c.orgs["example-org"].if_public,
        Some(config::TrackerBackend::Github)
    );
    assert_eq!(c.orgs["example-org"].team.as_deref(), Some("ENG"));
}

#[test]
fn auto_brief_template_has_placeholders() {
    let t = include_str!("../templates/auto-brief.md");
    for p in [
        "{id}",
        "{title}",
        "{url}",
        "{worktree}",
        "{branch}",
        "{body}",
    ] {
        assert!(t.contains(p), "missing {p}");
    }
}

#[test]
fn defaults_m4() {
    let env = TestEnv::new();
    let (c, w) = config::load(&paths(&env), None, &none()).unwrap();
    assert!(w.is_empty());
    let rt = &c.runtimes["opencode"];
    assert_eq!(rt.command, "opencode");
    assert!(rt.args.is_empty());
    assert_eq!(rt.model_flag.as_deref(), Some("--model"));
    assert_eq!(rt.effort_flag, None);
    assert!(!rt.hooks);
    let o = &c.opencode;
    assert_eq!(o.rounds, 8);
    assert_eq!(o.backoff_start, Duration::from_secs(30));
    assert_eq!(o.backoff_max, Duration::from_secs(600));
    assert_eq!(o.retry_cap, 6);
    assert_eq!(o.plugin_wait, Duration::from_secs(60));
    assert_eq!(o.default_model, "");
    assert_eq!(o.kit_dir, "");
    assert_eq!(
        o.tools,
        [
            "rg",
            "rtk",
            "sccache",
            "cargo-nextest",
            "uv",
            "aws",
            "terraform",
            "tofu",
            "rex",
            "ast-grep",
            "go",
            "op",
            "gh",
            "node",
            "bun"
        ]
    );
    let l = &c.liveness;
    assert_eq!(l.max_nudges, 3);
    assert_eq!(l.nudge_ignore, Duration::from_secs(30));
    assert_eq!(l.wait_max, Duration::from_secs(60 * 60));
    assert_eq!(l.cpu_busy, 5.0);
    assert_eq!(
        l.wait_re,
        r"gh (pr checks|run watch)|--watch|(^|[ /])sleep |(^|[ ;])(until|while) |tail -f|inotifywait"
    );
    assert_eq!(c.power.battery_stop_pct, 20.0);
    assert_eq!(c.power.battery_resume_pct, 25.0);
    assert!(c.power.battery_no_spawn);
    assert_eq!(c.power.cache_ttl, Duration::from_secs(30));
}

#[test]
fn battery_resume_must_exceed_stop() {
    let e = load_global("[power]\nbattery_stop_pct = 30\nbattery_resume_pct = 30\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("battery_resume_pct"), "{e}");
    load_global("[power]\nbattery_stop_pct = 30\nbattery_resume_pct = 31\n").unwrap();
}

#[test]
fn wait_re_compiles() {
    let env = TestEnv::new();
    let (c, _) = config::load(&paths(&env), None, &none()).unwrap();
    let re = regex::Regex::new(&c.liveness.wait_re).unwrap();
    assert!(re.is_match("gh pr checks 12"));
    assert!(re.is_match("sleep 30"));
    assert!(re.is_match("cd x; until test -f y; do :; done"));
    assert!(!re.is_match("cargo build"));
    let e = load_global("[liveness]\nwait_re = \"(\"\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("wait_re"), "{e}");
}

#[test]
fn power_global_only_warns_in_project() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[power]\nbattery_no_spawn = false\nbattery_stop_pct = 5.0\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert!(c.power.battery_no_spawn);
    assert_eq!(c.power.battery_stop_pct, 20.0);
    assert!(
        w.iter()
            .any(|m| m.ends_with(".fleet.toml: [power] is global only; ignored")),
        "{w:?}"
    );
}

// ---- M5a: [pr] ----

fn load_global_pr(body: &str) -> (Result<config::Config, String>, std::path::PathBuf) {
    let env = TestEnv::new();
    let p = paths(&env);
    let f = p.config_dir.join("config.toml");
    write(&f, body);
    let r = config::load(&p, None, &none())
        .map(|(c, _)| c)
        .map_err(|e| e.to_string());
    // keep the env alive only for the call; the path is for error assertions
    (r, f)
}

#[test]
fn defaults_m5a() {
    let env = TestEnv::new();
    let (c, w) = config::load(&paths(&env), None, &none()).unwrap();
    assert!(w.is_empty());
    assert_eq!(c.pr.approvals, 0);
    assert!(c.pr.trusted.is_empty());
    assert_eq!(c.pr.others, config::PrPolicy::Ask);
    assert!(c.pr.bots.is_empty());
    assert_eq!(c.pr.fix_max, 3);
    assert_eq!(
        c.pr.policy_for_bot("renovate[bot]"),
        config::PrPolicy::Ignore
    );
}

#[test]
fn pr_bots_policy_parsed() {
    let (c, _) = load_global_pr(
        "[pr]\napprovals = 1\ntrusted = [\"alice\", \"@example-org/core\"]\nothers = \"discuss\"\n\
         [pr.bots]\n\"renovate[bot]\" = \"ignore\"\n\"coderabbitai[bot]\" = \"ask\"\n",
    );
    let c = c.unwrap();
    assert_eq!(c.pr.approvals, 1);
    assert_eq!(c.pr.trusted, ["alice", "@example-org/core"]);
    assert_eq!(c.pr.others, config::PrPolicy::Discuss);
    assert_eq!(
        c.pr.policy_for_bot("coderabbitai[bot]"),
        config::PrPolicy::Ask
    );
    assert_eq!(c.pr.policy_for_bot("other[bot]"), config::PrPolicy::Ignore);
}

#[test]
fn pr_trusted_rejects_bad_entry() {
    let (r, f) = load_global_pr("[pr]\ntrusted = [\"a b\"]\n");
    let e = r.unwrap_err();
    assert!(e.contains("pr.trusted"), "{e}");
    assert!(e.contains(&f.display().to_string()), "{e}");
}

#[test]
fn pr_bot_key_needs_suffix() {
    let (r, _) = load_global_pr("[pr.bots]\nrenovate = \"ignore\"\n");
    assert!(r.unwrap_err().contains("[bot]"));
}

#[test]
fn requires_serialize_roundtrip() {
    let r = config::Requires {
        max_workers: Some(config::MaxWorkers::Auto(config::Auto::Auto)),
        memory_pressure_max: Some(config::MemoryPressure::Warn),
        thermal_max: Some(config::Thermal::Fair),
        cpu_max_pct: Some(60.0),
        window: Some("22:00-08:00".into()),
        hosts: Some(vec!["box".into()]),
        not_hosts: vec!["old".into()],
        ..Default::default()
    };
    let j = serde_json::to_string(&r).unwrap();
    let back: config::Requires = serde_json::from_str(&j).unwrap();
    assert_eq!(back, r);
    let n = serde_json::to_string(&config::Requires {
        max_workers: Some(config::MaxWorkers::Count(4)),
        ..Default::default()
    })
    .unwrap();
    assert!(n.contains("\"max_workers\":4"), "{n}");
}

// ---- M5b: personas, accounts, switch ----

fn load_m5b(toml_text: &str) -> Result<(config::Config, Vec<String>), String> {
    let env = TestEnv::new();
    let p = paths(&env);
    write(&p.config_dir.join("config.toml"), toml_text);
    config::load(&p, None, &none()).map_err(|e| e.to_string())
}

#[test]
fn defaults_m5b() {
    let env = TestEnv::new();
    let (c, _) = config::load(&paths(&env), None, &none()).unwrap();
    assert_eq!(
        c.persona.keys().map(String::as_str).collect::<Vec<_>>(),
        ["clerk", "coder", "investigator", "reviewer", "writer"]
    );
    for p in c.persona.values() {
        assert!(!p.description.is_empty());
        assert!(p.model.is_none());
    }
    assert_eq!(c.personas.rules, "rules.md");
    assert_eq!(c.switch.claude, config::ClaudeSwitch::Handoff);
    assert!(c.accounts.is_empty());
}

#[test]
fn persona_bad_name_rejected() {
    let e = load_m5b("[persona.Bad_name]\ndescription = \"x\"\n").unwrap_err();
    assert!(e.contains("persona.Bad_name"), "{e}");
}

#[test]
fn persona_needs_description() {
    let e = load_m5b("[persona.extra]\nmodel = \"m\"\n").unwrap_err();
    assert!(
        e.contains("persona.extra") && e.contains("description"),
        "{e}"
    );
}

#[test]
fn defaults_persona_must_exist() {
    let e = load_m5b("[defaults]\npersona = \"ghost\"\n").unwrap_err();
    assert!(e.contains("defaults.persona") && e.contains("ghost"), "{e}");
    let e = load_m5b("[review]\npersona = \"ghost\"\n").unwrap_err();
    assert!(e.contains("review.persona") && e.contains("ghost"), "{e}");
}

#[test]
fn account_bad_name_rejected() {
    let e = load_m5b("[accounts.Bad]\nruntime = \"claude\"\n").unwrap_err();
    assert!(e.contains("accounts.Bad"), "{e}");
}

#[test]
fn account_claude_rejects_credential() {
    for extra in ["credential = \"work\"", "integration = \"anthropic\""] {
        let e = load_m5b(&format!("[accounts.a]\nruntime = \"claude\"\n{extra}\n")).unwrap_err();
        assert!(e.contains("accounts.a"), "{e}");
    }
}

#[test]
fn account_opencode_needs_integration_and_credential() {
    let base = "[accounts.oc-a]\nruntime = \"opencode\"\n";
    for extra in [
        "",
        "integration = \"anthropic\"\n",
        "credential = \"work\"\n",
        "integration = \"anthropic\"\ncredential = \"work\"\nconfig_dir = \"/x\"\n",
    ] {
        let e = load_m5b(&format!("{base}{extra}")).unwrap_err();
        assert!(e.contains("accounts.oc-a"), "{e}");
    }
    let (c, _) = load_m5b(&format!(
        "{base}integration = \"anthropic\"\ncredential = \"work\"\n"
    ))
    .unwrap();
    assert_eq!(c.accounts["oc-a"].priority, 100);
}

#[test]
fn accounts_share_config_dir_rejected() {
    let two = |a: &str, b: &str| {
        format!(
            "[accounts.a]\nruntime = \"claude\"\n{a}\n[accounts.b]\nruntime = \"claude\"\n{b}\n"
        )
    };
    for text in [
        two("", ""),
        two("config_dir = \"/x/one\"", "config_dir = \"/x/./one\""),
    ] {
        let e = load_m5b(&text).unwrap_err();
        assert!(e.contains("same config_dir"), "{e}");
    }
    load_m5b(&two("", "config_dir = \"/x/two\"")).unwrap();
}

#[test]
fn config_rejects_cswap_on_opencode() {
    let e = load_m5b("[accounts.o]\nruntime = \"opencode\"\ncswap = \"2\"\n").unwrap_err();
    assert!(
        e.contains("accounts.o: cswap is for claude accounts"),
        "{e}"
    );
}

#[test]
fn config_rejects_cswap_with_config_dir() {
    let e =
        load_m5b("[accounts.a]\nruntime = \"claude\"\ncswap = \"2\"\nconfig_dir = \"/x/one\"\n")
            .unwrap_err();
    assert!(
        e.contains("accounts.a: cswap and config_dir are exclusive"),
        "{e}"
    );
}

#[test]
fn config_rejects_duplicate_cswap_selector() {
    let two = |a: &str, b: &str| {
        format!(
            "[accounts.a]\nruntime = \"claude\"\n{a}\n[accounts.b]\nruntime = \"claude\"\n{b}\n"
        )
    };
    let e = load_m5b(&two("cswap = \"2\"", "cswap = \"2\"")).unwrap_err();
    assert!(e.contains("use the same cswap account"), "{e}");
    // cswap accounts live in the default home: they do not clash by dir
    load_m5b(&two("cswap = \"2\"", "cswap = \"3\"")).unwrap();
    load_m5b(&two("", "cswap = \"2\"")).unwrap();
}

#[test]
fn config_rejects_empty_cswap_selector() {
    let e = load_m5b("[accounts.a]\nruntime = \"claude\"\ncswap = \"\"\n").unwrap_err();
    assert!(e.contains("accounts.a: cswap is empty"), "{e}");
}

#[test]
fn cswap_defaults() {
    let (c, _) = load_m5b("").unwrap();
    assert_eq!(c.cswap.bin, "cswap");
    assert_eq!(c.cswap.threshold, 90.0);
    let (c, _) = load_m5b("[cswap]\nbin = \"/opt/cswap\"\nthreshold = 80\n").unwrap();
    assert_eq!(c.cswap.bin, "/opt/cswap");
    assert_eq!(c.cswap.threshold, 80.0);
}

#[test]
fn accounts_global_only() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[accounts.a]\nruntime = \"claude\"\n[persona.x]\ndescription = \"x\"\n[personas]\nrules = \"r.md\"\n[switch]\nclaude = \"resume\"\n[cswap]\nbin = \"/tmp/other\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert!(c.accounts.is_empty());
    assert!(!c.persona.contains_key("x"));
    assert_eq!(c.personas.rules, "rules.md");
    assert_eq!(c.switch.claude, config::ClaudeSwitch::Handoff);
    assert_eq!(c.cswap.bin, "cswap");
    for shown in [
        "[accounts]",
        "[persona]",
        "[personas]",
        "[switch]",
        "[cswap]",
    ] {
        let want = format!("{shown} is global only; ignored");
        assert!(w.iter().any(|m| m.contains(&want)), "{w:?}");
    }
}

#[test]
fn default_home_account_has_no_dir() {
    let env = TestEnv::new();
    let p = paths(&env);
    let account = |dir: Option<&std::path::Path>| config::AccountCfg {
        runtime: "claude".into(),
        config_dir: dir.map(|d| d.to_string_lossy().into_owned()),
        ..Default::default()
    };
    assert_eq!(account(None).claude_home(&p), None);
    assert_eq!(account(Some(&p.claude_home)).claude_home(&p), None);
    let other = env.temp.path().join("claude-b");
    assert_eq!(account(Some(&other)).claude_home(&p), Some(other.clone()));
}

#[test]
fn account_tilde_config_dir_expands_to_home() {
    let env = TestEnv::new();
    let p = paths(&env);
    let account = |dir: &str| config::AccountCfg {
        runtime: "claude".into(),
        config_dir: Some(dir.into()),
        ..Default::default()
    };
    assert_eq!(account("~/x").claude_home(&p), Some(p.home.join("x")));
    assert_eq!(account("~").claude_home(&p), Some(p.home.clone()));
    let mut p = p;
    p.claude_home = p.home.join(".claude");
    assert_eq!(account("~/.claude").claude_home(&p), None);
}

#[test]
fn account_relative_config_dir_rejected() {
    for dir in ["claude-b", "./claude-b", "~other/claude", ""] {
        let e = load_m5b(&format!(
            "[accounts.a]\nruntime = \"claude\"\nconfig_dir = \"{dir}\"\n"
        ))
        .unwrap_err();
        assert!(e.contains("accounts.a") && e.contains("absolute"), "{e}");
    }
}

#[test]
fn accounts_tilde_duplicate_rejected() {
    let env = TestEnv::new();
    let p = paths(&env);
    let other = p.home.join("claude-b");
    write(
        &p.config_dir.join("config.toml"),
        &format!(
            "[accounts.a]\nruntime = \"claude\"\nconfig_dir = \"~/claude-b\"\n[accounts.b]\nruntime = \"claude\"\nconfig_dir = \"{}\"\n",
            other.display()
        ),
    );
    let e = config::load(&p, None, &none()).unwrap_err().to_string();
    assert!(e.contains("same config_dir"), "{e}");
}

#[test]
fn account_runtime_must_be_known() {
    for body in ["runtime = \"cluade\"\n", "priority = 1\n"] {
        let e = load_m5b(&format!("[accounts.a]\n{body}")).unwrap_err();
        assert!(
            e.contains("accounts.a: runtime must be \"claude\" or \"opencode\""),
            "{e}"
        );
    }
}

// Hub mode (M6a).

fn load_err(global: &str) -> String {
    load_global(global).unwrap_err().to_string()
}

#[test]
fn no_machine_table_is_standalone() {
    let (c, _) = load_global("").unwrap();
    assert_eq!(c.machine.mode, config::MachineMode::Standalone);
    assert_eq!(c.link_role(), None);
    assert_eq!(c.machine_name(), "local");
    assert_eq!(c.hub.port, 7493);
    assert_eq!(c.hub.strand_after, Duration::from_secs(30 * 60));
}

#[test]
fn m5_hosts_table_still_loads() {
    let (c, _) = load_global(
        "[[hosts]]\nname = \"VM_1\"\nrex = \"vm.example.com\"\nslots = 3\ntags = [\"big\"]\n",
    )
    .unwrap();
    let h = c.host("VM_1").unwrap();
    assert_eq!(h.role, config::HostRole::Exec);
    assert!(h.accept.is_empty());
    assert!(h.key_ref.is_none() && h.key_ref_next.is_none() && h.tailnet.is_none());
}

#[test]
fn federated_is_refused() {
    let e = load_err("[machine]\nmode = \"federated\"\n");
    assert!(
        e.contains("machine.mode: federated is not available yet"),
        "{e}"
    );
}

#[test]
fn hub_needs_role_and_name() {
    let e = load_err("[machine]\nmode = \"hub\"\nname = \"mac\"\n");
    assert!(e.contains("hub.role"), "{e}");
    let e = load_err("[machine]\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n");
    assert!(e.contains("machine.name"), "{e}");
    let (c, _) =
        load_global("[machine]\nmode = \"hub\"\nname = \"mac\"\n[hub]\nrole = \"coordinator\"\n")
            .unwrap();
    assert_eq!(c.link_role(), Some(config::HubRole::Coordinator));
    assert_eq!(c.machine_name(), "mac");
}

const WORKER: &str = "[machine]\nmode = \"hub\"\nname = \"vm\"\n[hub]\nrole = \"worker\"\n";
const COORDINATOR: &str =
    "[machine]\nmode = \"hub\"\nname = \"mac\"\n[hub]\nrole = \"coordinator\"\n";

fn worker_host(extra: &str) -> String {
    format!(
        "{COORDINATOR}[[hosts]]\nname = \"vm\"\nrex = \"vm.example.com\"\nrole = \"worker\"\n{extra}"
    )
}

#[test]
fn worker_needs_addr_and_key_ref() {
    let e = load_err(&format!("{WORKER}key_ref = \"op://v/i/f\"\n"));
    assert!(e.contains("hub.addr"), "{e}");
    let e = load_err(&format!("{WORKER}addr = \"mac.example.ts.net:7493\"\n"));
    assert!(e.contains("hub.key_ref"), "{e}");
    let (c, _) = load_global(&format!(
        "{WORKER}addr = \"mac.example.ts.net:7493\"\nkey_ref = \"op://v/i/f\"\n"
    ))
    .unwrap();
    assert_eq!(c.link_role(), Some(config::HubRole::Worker));
}

#[test]
fn coordinator_worker_host_needs_key_ref_and_tailnet() {
    let e = load_err(&worker_host("tailnet = \"vm.example.ts.net\"\n"));
    assert!(e.contains("hosts.vm.key_ref"), "{e}");
    let e = load_err(&worker_host("key_ref = \"op://v/i/f\"\n"));
    assert!(e.contains("hosts.vm.tailnet"), "{e}");
}

#[test]
fn key_refs_must_be_op() {
    for body in [
        format!("{WORKER}addr = \"a:1\"\nkey_ref = \"plain\"\n"),
        worker_host("tailnet = \"vm.example.ts.net\"\nkey_ref = \"plain\"\n"),
        worker_host(
            "tailnet = \"vm.example.ts.net\"\nkey_ref = \"op://v/i/f\"\nkey_ref_next = \"plain\"\n",
        ),
        "[hub]\nkey_ref = \"plain\"\n".to_string(),
    ] {
        let e = load_err(&body);
        assert!(e.contains("must be an op:// reference"), "{e}");
        assert!(!e.contains("plain"), "{e}");
    }
}

#[test]
fn tailnet_must_be_full_name() {
    let ok = "key_ref = \"op://v/i/f\"\ntailnet = ";
    for bad in ["vm", "vm.", ".ts.net", "100.64.0.1", "a b.ts.net"] {
        let e = load_err(&worker_host(&format!("{ok}\"{bad}\"\n")));
        assert!(e.contains("hosts.vm.tailnet"), "{bad}: {e}");
    }
    for good in ["vm.example.ts.net", "vm.example.ts.net."] {
        load_global(&worker_host(&format!("{ok}\"{good}\"\n"))).unwrap();
    }
}

#[test]
fn host_names_are_strict() {
    let long = "a".repeat(64);
    for bad in ["VM_1", "-a", "a|b", "local", long.as_str(), ""] {
        let host = format!(
            "{COORDINATOR}[[hosts]]\nname = \"{bad}\"\nrex = \"vm.example.com\"\nrole = \"worker\"\nkey_ref = \"op://v/i/f\"\ntailnet = \"vm.example.ts.net\"\n"
        );
        let e = load_err(&host);
        assert!(e.contains("name must match"), "{bad}: {e}");
        let machine =
            format!("[machine]\nmode = \"hub\"\nname = \"{bad}\"\n[hub]\nrole = \"coordinator\"\n");
        let e = load_err(&machine);
        assert!(e.contains("machine.name"), "{bad}: {e}");
    }
    // old exec host names keep loading, in hub mode too
    load_global(&format!(
        "{COORDINATOR}[[hosts]]\nname = \"VM_1\"\nrex = \"vm.example.com\"\n"
    ))
    .unwrap();
    // the rule is for hub mode only
    load_global("[machine]\nname = \"My Mac\"\n").unwrap();
    load_global("[[hosts]]\nname = \"VM_1\"\nrex = \"v\"\nrole = \"worker\"\n").unwrap();
}

#[test]
fn worker_host_must_not_use_machine_name() {
    let e = load_err(&format!(
        "{COORDINATOR}[[hosts]]\nname = \"mac\"\nrex = \"vm.example.com\"\nrole = \"worker\"\nkey_ref = \"op://v/i/f\"\ntailnet = \"vm.example.ts.net\"\n"
    ));
    assert!(e.contains("hosts.mac") && e.contains("machine.name"), "{e}");
    // an exec host is not a link peer
    load_global(&format!(
        "{COORDINATOR}[[hosts]]\nname = \"mac\"\nrex = \"vm.example.com\"\n"
    ))
    .unwrap();
}

#[test]
fn accept_globs_are_checked() {
    let e = load_err("[hub]\naccept = [\"side-[\"]\n");
    assert!(e.contains("hub.accept"), "{e}");
    let e = load_err("[[hosts]]\nname = \"vm\"\nrex = \"v\"\naccept = [\"side-[\"]\n");
    assert!(e.contains("hosts.vm.accept"), "{e}");
    load_global("[hub]\naccept = [\"side-*\"]\n").unwrap();
}

#[test]
fn project_config_cannot_set_machine_or_hub() {
    let env = TestEnv::new();
    let p = paths(&env);
    let root = env.temp.path().join("demo");
    write(
        &root.join(".fleet.toml"),
        "[machine]\nmode = \"federated\"\n[hub]\nrole = \"worker\"\n",
    );
    let proj = Project {
        name: "demo".into(),
        root,
    };
    let (c, w) = config::load(&p, Some(&proj), &none()).unwrap();
    assert_eq!(c.machine.mode, config::MachineMode::Standalone);
    assert_eq!(c.hub.role, None);
    for shown in ["[machine]", "[hub]"] {
        let msg = format!("{shown} is global only; ignored");
        assert!(w.iter().any(|m| m.contains(&msg)), "{w:?}");
    }
}
