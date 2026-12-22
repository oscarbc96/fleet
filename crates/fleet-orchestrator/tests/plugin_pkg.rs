//! The Claude Code plugin marketplace shipped in the repo: it parses, tracks the crate
//! version and holds only generic text.

use std::path::{Path, PathBuf};

use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(rel: &str) -> String {
    let path = root().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn json(rel: &str) -> Value {
    serde_json::from_str(&read(rel)).unwrap_or_else(|e| panic!("parse {rel}: {e}"))
}

fn marketplace() -> Value {
    json(".claude-plugin/marketplace.json")
}

fn manifest() -> Value {
    json("plugin/.claude-plugin/plugin.json")
}

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[test]
fn marketplace_parses() {
    let m = marketplace();
    assert_eq!(m["name"], "fleet");
    assert_eq!(m["owner"]["name"], "fleet");
    let plugins = m["plugins"].as_array().expect("plugins");
    assert_eq!(plugins.len(), 1);
    assert_eq!(plugins[0]["name"], "fleet");
    assert_eq!(plugins[0]["source"], "./plugin");
}

#[test]
fn plugin_versions_match_crate() {
    assert_eq!(
        marketplace()["plugins"][0]["version"],
        env!("CARGO_PKG_VERSION")
    );
    let p = manifest();
    assert_eq!(p["name"], "fleet");
    assert_eq!(p["license"], "MIT");
    assert_eq!(p["version"], env!("CARGO_PKG_VERSION"));
}

#[test]
fn plugin_has_no_hooks() {
    assert!(!root().join("plugin/hooks").exists());
    assert!(manifest().get("hooks").is_none());
    assert!(marketplace().get("hooks").is_none());
    assert!(marketplace()["plugins"][0].get("hooks").is_none());
}

#[test]
fn plugin_skills_have_front_matter() {
    for skill in ["fleet-manager", "fleet-worker", "tickets"] {
        let text = read(&format!("plugin/skills/{skill}/SKILL.md"));
        let front = text
            .strip_prefix("---\n")
            .and_then(|t| t.split_once("\n---\n"))
            .unwrap_or_else(|| panic!("{skill}: no front matter"))
            .0;
        let field = |key: &str| {
            front
                .lines()
                .find_map(|l| l.strip_prefix(key))
                .map(str::trim)
                .unwrap_or("")
        };
        assert_eq!(field("name:"), skill);
        assert!(!field("description:").is_empty(), "{skill}: description");
    }
}

/// Runs each command's shell block where no fleet binary can be found. `/bin` stays on PATH,
/// so an empty variable would run the system `ls` and succeed.
#[test]
fn plugin_commands_stop_without_the_binary() {
    for command in ["fleet", "fleet-status"] {
        let text = read(&format!("plugin/commands/{command}.md"));
        let block = text
            .split_once("```sh\n")
            .and_then(|(_, rest)| rest.split_once("\n```"))
            .unwrap_or_else(|| panic!("{command}: no sh block"))
            .0;
        let out = std::process::Command::new("/bin/sh")
            .args(["-c", block])
            .env_clear()
            .env("PATH", "/bin")
            .output()
            .unwrap();
        assert!(!out.status.success(), "{command}: {block}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("FLEET_BIN"),
            "{command}: no clear error"
        );
    }
}

#[test]
fn plugin_quotes_the_binary_variable() {
    let unquoted = regex::Regex::new(r#"(^|[^"])\$FLEET_BIN"#).unwrap();
    let mut all = Vec::new();
    files(&root().join("plugin"), &mut all);
    for path in all {
        let text = std::fs::read_to_string(&path).unwrap();
        for (i, line) in text.lines().enumerate() {
            assert!(
                !unquoted.is_match(line),
                "{}:{}: unquoted: {line}",
                path.display(),
                i + 1
            );
        }
    }
}

#[test]
fn plugin_text_is_generic() {
    // A subcommand after the bare binary name, or a code span starting with it.
    let bare = regex::Regex::new(concat!(
        r"`fleet\s|(^|[^-/\w.])fleet(-next)? +",
        r"(ls|config|completions|seed|state|dir|get|say|notify|peek|stop|relaunch|close|palette|",
        r"daemon|events|spawn|worktree|hook|capacity|top|health|stats|manage|drain|prune|",
        r"auto-start|janitor|lock|vm|adopt|import|init|set|ask|report|dash|setup|doctor|ticket|",
        r"tracker|review|pr|account|switch)\b"
    ))
    .unwrap();
    let mut all = vec![root().join(".claude-plugin/marketplace.json")];
    files(&root().join("plugin"), &mut all);
    assert!(all.len() >= 7, "{all:?}");
    for path in all {
        let text = std::fs::read_to_string(&path).unwrap();
        let name = path.display();
        let lower = text.to_lowercase();
        // the path of the file itself may hold the owner's home, so only contents count
        for banned in ["\u{2014}", "/users/", "~/.claude/fleet", "oscar"] {
            assert!(!lower.contains(banned), "{name}: holds {banned:?}");
        }
        for (i, line) in text.lines().enumerate() {
            assert!(
                !bare.is_match(line),
                "{name}:{}: command without $FLEET_BIN: {line}",
                i + 1
            );
        }
    }
}
