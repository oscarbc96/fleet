use fleet_orchestrator::config::{
    Config, ExecGuard, ExecLevel, MemoryPressure, Requires, Thermal, embedded_default,
};
use fleet_orchestrator::ticket_cfg::{apply, explain, looser, parse_labels, parse_requires_flag};

fn labels(l: &[&str]) -> Vec<String> {
    l.iter().map(|s| s.to_string()).collect()
}

fn cfg(allow: &[&str]) -> Config {
    let mut c = embedded_default().unwrap();
    c.guards.secrets_allow = allow.iter().map(|s| s.to_string()).collect();
    c
}

#[test]
fn labels_parse_exec_model_window() {
    let l = parse_labels(
        "T-1",
        &labels(&[
            "bug",
            "fleet:exec=light",
            "fleet:model=fake/model-a",
            "fleet:requires.window=22:00-08:00",
            "fleet:requires.cpu_max_pct=50",
        ]),
    )
    .unwrap();
    assert_eq!(l.exec.unwrap().level, ExecLevel::Light);
    assert_eq!(l.model.as_deref(), Some("fake/model-a"));
    assert_eq!(l.requires.window.as_deref(), Some("22:00-08:00"));
    assert_eq!(l.requires.cpu_max_pct, Some(50.0));
    assert!(l.warnings.is_empty());
}

#[test]
fn unknown_label_warns() {
    let l = parse_labels("T-1", &labels(&["fleet:color=red"])).unwrap();
    assert_eq!(l.warnings, vec!["ignored label fleet:color (unknown key)"]);
}

#[test]
fn bad_window_errors() {
    let e = parse_labels("T-1", &labels(&["fleet:requires.window=nope"])).unwrap_err();
    assert!(e.to_string().contains("fleet:requires.window"), "{e}");
    let e = parse_labels("T-1", &labels(&["fleet:exec"])).unwrap_err();
    assert!(e.to_string().contains("fleet:exec"), "{e}");
}

#[test]
fn hosts_label_refused() {
    for k in [
        "requires.max_workers",
        "requires.hosts",
        "requires.not_hosts",
    ] {
        let e = parse_labels("T-1", &labels(&[&format!("fleet:{k}=a")])).unwrap_err();
        assert!(e.to_string().contains(&format!("fleet:{k}")), "{e}");
    }
}

#[test]
fn exec_label_widening_refused() {
    let l = parse_labels("T-1", &labels(&["fleet:exec=local"])).unwrap();
    let e = apply(&cfg(&[]), ExecLevel::Light, &l, "T-1").unwrap_err();
    assert_eq!(
        e.to_string(),
        "ticket T-1 label fleet:exec=local would widen exec from light to local; refused (a ticket may only tighten exec)"
    );
}

#[test]
fn exec_label_tightens() {
    let l = parse_labels("T-1", &labels(&["fleet:exec=ci"])).unwrap();
    let a = apply(&cfg(&[]), ExecLevel::Light, &l, "T-1").unwrap();
    assert_eq!(a.exec, ExecLevel::Ci);
}

#[test]
fn secrets_label_widening_refused() {
    let l = parse_labels("T-1", &labels(&["fleet:guards.secrets_allow=op://"])).unwrap();
    let e = apply(&cfg(&["op://Dev/demo"]), ExecLevel::Local, &l, "T-1").unwrap_err();
    assert_eq!(
        e.to_string(),
        "ticket T-1 label fleet:guards.secrets_allow entry op:// is not inside the project secrets_allow; refused (a ticket may only narrow secrets)"
    );
}

#[test]
fn secrets_label_narrows() {
    let l = parse_labels(
        "T-1",
        &labels(&["fleet:guards.secrets_allow=op://Dev/demo/a,op://Dev/demo/b"]),
    )
    .unwrap();
    let a = apply(&cfg(&["op://Dev/demo"]), ExecLevel::Local, &l, "T-1").unwrap();
    assert_eq!(a.guard_allow, vec!["op://Dev/demo/a", "op://Dev/demo/b"]);
}

#[test]
fn secrets_label_with_empty_project_refused() {
    let l = parse_labels("T-1", &labels(&["fleet:guards.secrets_allow=op://Dev/x"])).unwrap();
    assert!(apply(&cfg(&[]), ExecLevel::Local, &l, "T-1").is_err());
}

#[test]
fn block_lists_union() {
    let l = parse_labels("T-1", &labels(&["fleet:guards.exec.light.block=rm,curl"])).unwrap();
    let mut c = cfg(&[]);
    c.guards.exec.insert(
        ExecLevel::Light,
        ExecGuard {
            block: vec!["curl".into(), "ssh".into()],
        },
    );
    let a = apply(&c, ExecLevel::Light, &l, "T-1").unwrap();
    assert_eq!(a.guard_block[&ExecLevel::Light], vec!["curl", "ssh", "rm"]);
}

#[test]
fn routing_free() {
    let l = parse_labels(
        "T-1",
        &labels(&[
            "fleet:runtime=opencode",
            "fleet:persona=reviewer",
            "fleet:model=fake/model-b",
            "fleet:effort=high",
        ]),
    )
    .unwrap();
    let a = apply(&cfg(&[]), ExecLevel::Ci, &l, "T-1").unwrap();
    assert_eq!(a.runtime.as_deref(), Some("opencode"));
    assert_eq!(a.persona.as_deref(), Some("reviewer"));
    assert_eq!(a.model.as_deref(), Some("fake/model-b"));
    assert_eq!(a.effort.as_deref(), Some("high"));
}

#[test]
fn looser_requires_is_noop_and_flagged() {
    let project = Requires {
        cpu_max_pct: Some(60.0),
        ..Default::default()
    };
    let l = parse_labels("T-1", &labels(&["fleet:requires.cpu_max_pct=95"])).unwrap();
    assert!(looser("cpu_max_pct", &project, &l.requires));
    let a = apply(&cfg(&[]), ExecLevel::Local, &l, "T-1").unwrap();
    assert_eq!(a.gates.len(), 1);
    assert_eq!(a.gates[0].source, "ticket");

    let mut table = toml::Table::new();
    table.insert(
        "requires".into(),
        toml::from_str("cpu_max_pct = 60").unwrap(),
    );
    let lines = explain(
        &[("project (.fleet.toml)".into(), table)],
        &l,
        &toml::Table::new(),
        "requires.cpu_max_pct",
    );
    let t = lines.last().unwrap();
    assert!(!t.wins);
    assert_eq!(t.note.as_deref(), Some("(no effect: project is stricter)"));
    assert!(lines[0].wins);
}

#[test]
fn requires_flag_grammar() {
    let r = parse_requires_flag(
        "cpu<60,mem>=8G,disk>=20G,swap<2G,window=22:00-08:00,pressure<=warn,thermal<=fair,ac,network",
    )
    .unwrap();
    assert_eq!(r.cpu_max_pct, Some(60.0));
    assert_eq!(r.min_free_gb, Some(8.0));
    assert_eq!(r.disk_min_gb, Some(20.0));
    assert_eq!(r.swap_max_gb, Some(2.0));
    assert_eq!(r.window.as_deref(), Some("22:00-08:00"));
    assert_eq!(r.memory_pressure_max, Some(MemoryPressure::Warn));
    assert_eq!(r.thermal_max, Some(Thermal::Fair));
    assert_eq!(r.on_ac, Some(true));
    assert_eq!(r.network, Some(true));
    let e = parse_requires_flag("mem>=8M").unwrap_err();
    assert!(e.to_string().contains("mem>=8M"), "{e}");
    assert!(parse_requires_flag("bogus").is_err());
}

#[test]
fn explain_names_ticket_layer() {
    let l = parse_labels("DEMO-12", &labels(&["fleet:model=fake/model-a"])).unwrap();
    let mut d = toml::Table::new();
    d.insert("model".into(), "fake/model-b".into());
    let mut g = toml::Table::new();
    g.insert("defaults".into(), toml::Value::Table(d));
    let lines = explain(
        &[("global (/g/config.toml)".into(), g)],
        &l,
        &toml::Table::new(),
        "model",
    );
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1].layer, "ticket DEMO-12 (label fleet:model)");
    assert!(lines[1].wins && !lines[0].wins);
}

fn with_host(not_hosts: &[&str]) -> Config {
    let mut c = cfg(&[]);
    c.hosts = vec![
        toml::from_str(
            r#"name = "box-a"
rex = "box-a""#,
        )
        .unwrap(),
    ];
    c.requires.not_hosts = not_hosts.iter().map(|s| s.to_string()).collect();
    c
}

#[test]
fn exec_label_remote_host_not_allowed_refused() {
    let l = parse_labels("T-1", &labels(&["fleet:exec=remote:box-b"])).unwrap();
    let e = apply(&with_host(&[]), ExecLevel::Local, &l, "T-1").unwrap_err();
    assert!(
        e.to_string().contains("no [[hosts]] entry named box-b"),
        "{e}"
    );
    let l = parse_labels("T-1", &labels(&["fleet:exec=remote:box-a"])).unwrap();
    let e = apply(&with_host(&["box-a"]), ExecLevel::Local, &l, "T-1").unwrap_err();
    assert!(e.to_string().contains("not_hosts"), "{e}");
    let a = apply(&with_host(&[]), ExecLevel::Local, &l, "T-1").unwrap();
    assert_eq!(a.exec, ExecLevel::Remote);
    assert_eq!(a.exec_host.as_deref(), Some("box-a"));
}
