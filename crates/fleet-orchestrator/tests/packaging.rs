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
fn dist_plan_lists_both_bins() {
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
        assert!(names.contains(&"fleet-next".to_string()), "{names:?}");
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
        Some("fleet-next daemon restart || true")
    );
    let svc = &value["bootstrap"]["services"]["fleetd"];
    assert_eq!(svc["scope"].as_str(), Some("user"));
    assert!(svc["command"].as_str().unwrap().ends_with("/shims/fleetd"));
    assert_eq!(svc["requires_tools"].as_bool(), Some(true));
    let path = svc["environment"]["PATH"].as_str().expect("PATH");
    assert!(!path.contains('~'));
    assert!(path.contains("/.local/share/mise/shims"));
}
