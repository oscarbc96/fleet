use std::process::Command;

fn dist_plan() -> serde_json::Value {
    let out = Command::new("dist")
        .args(["plan", "--output-format=json"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run dist");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("json")
}

/// Needs `dist` on PATH: run with `--run-ignored all` (e.g. `mise x github:axodotdev/cargo-dist@latest -- cargo nextest run --run-ignored all`).
#[test]
#[ignore = "needs dist installed"]
fn dist_plan_lists_fleet_and_fleetd() {
    let plan = dist_plan();
    let text = plan.to_string();
    assert!(text.contains("aarch64-apple-darwin"));
    assert!(text.contains("x86_64-apple-darwin"));
    assert!(!text.to_lowercase().contains("homebrew"));
    let archives: Vec<_> = plan["artifacts"]
        .as_object()
        .unwrap()
        .values()
        .filter(|a| a["kind"] == "executable-zip")
        .collect();
    assert_eq!(archives.len(), 2, "one archive per target");
    for a in archives {
        let assets = a["assets"].as_array().unwrap();
        let names: Vec<_> = assets
            .iter()
            .filter(|x| x["kind"] == "executable")
            .map(|x| x["name"].as_str().unwrap().to_string())
            .collect();
        assert!(names.contains(&"fleet".to_string()), "{names:?}");
        assert!(names.contains(&"fleetd".to_string()), "{names:?}");
    }
}

#[test]
fn install_doc_snippet_parses() {
    let doc = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/install.md"
    ))
    .expect("docs/install.md");
    let block = doc
        .split("```toml\n")
        .nth(1)
        .and_then(|rest| rest.split("```").next())
        .expect("a toml block");
    let value: toml::Value = toml::from_str(block).expect("toml parses");
    let tool = &value["tools"]["github:oscarbc96/fleet"];
    assert_eq!(tool["version"].as_str(), Some(env!("CARGO_PKG_VERSION")));
    assert_eq!(
        tool["postinstall"].as_str(),
        Some(
            "ln -sf fleet \"$MISE_TOOL_INSTALL_PATH/fleet-next\"; mise reshim; fleet daemon restart || true"
        )
    );
    let svc = &value["bootstrap"]["services"]["fleetd"];
    assert_eq!(svc["scope"].as_str(), Some("user"));
    assert!(svc["command"].as_str().unwrap().ends_with("/shims/fleetd"));
    assert_eq!(svc["requires_tools"].as_bool(), Some(true));
    let path = svc["environment"]["PATH"].as_str().expect("PATH");
    assert!(!path.contains('~'));
    assert!(path.contains("/.local/share/mise/shims"));
    let fleet_bin = svc["environment"]["FLEET_BIN"].as_str().expect("FLEET_BIN");
    assert!(fleet_bin.ends_with("/shims/fleet"), "{fleet_bin}");
}

#[test]
fn argv0_fleet_next_runs_cli() {
    let dir = tempfile::tempdir().unwrap();
    let alias = dir.path().join("fleet-next");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_fleet"), &alias).unwrap();
    let out = Command::new(&alias).arg("--version").output().unwrap();
    assert!(out.status.success());
    assert!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let direct = Command::new(env!("CARGO_BIN_EXE_fleet"))
        .arg("--version")
        .output()
        .unwrap();
    assert_eq!(out.stdout, direct.stdout);
    assert!(String::from_utf8_lossy(&out.stdout).starts_with("fleet "));
}

#[test]
fn plugin_embedded_matches_source() {
    let src = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../plugins/fleet-opencode/index.ts"
    ))
    .unwrap();
    assert_eq!(fleet_orchestrator::opencode::driver::PLUGIN, src);
}

#[test]
fn release_files_are_0_5_5() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let read = |f: &str| std::fs::read_to_string(root.join(f)).unwrap();
    assert!(read("Cargo.toml").contains("\nversion = \"0.5.5\"\n"));
    assert!(read("Cargo.lock").contains("name = \"fleet-orchestrator\"\nversion = \"0.5.5\"\n"));
    for f in [
        ".claude-plugin/marketplace.json",
        "plugin/.claude-plugin/plugin.json",
    ] {
        assert!(read(f).contains("\"version\": \"0.5.5\""), "{f}");
    }
}
