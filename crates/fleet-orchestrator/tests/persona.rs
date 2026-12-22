mod support;

use std::fs;
use std::path::Path;

use fleet_orchestrator::config::{self, AccountCfg, Config};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::persona::{self, Runtime, Status};
use support::TestEnv;

fn setup() -> (TestEnv, Paths, Config) {
    let env = TestEnv::new();
    let paths = env.paths();
    let cfg = config::embedded_default().unwrap();
    (env, paths, cfg)
}

fn put(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn front(text: &str) -> Vec<&str> {
    let rest = text.strip_prefix("---\n").unwrap();
    rest[..rest.find("\n---\n").unwrap()].lines().collect()
}

fn body(text: &str) -> &str {
    text.split_once("\n---\n\n").unwrap().1
}

#[test]
fn render_claude_front_matter() {
    let (_env, paths, mut cfg) = setup();
    put(&paths.config_dir.join("personas/coder.md"), "PROMPT\n");
    put(&paths.config_dir.join("personas/rules.md"), "RULES\n");
    let p = cfg.persona.get_mut("coder").unwrap();
    p.description = "Codes: fast # safely".into();
    p.model = Some("model-a".into());
    p.tools.allow = vec!["Read".into(), "Edit".into()];
    p.tools.deny = vec!["Bash".into()];
    p.claude.front.insert("color".into(), "blue".into());
    let text = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    let f = front(&text);
    assert_eq!(
        &f[..f.len() - 1],
        [
            "name: coder",
            "description: \"Codes: fast # safely\"",
            "model: model-a",
            "tools: Read, Edit",
            "disallowedTools: Bash",
            "color: blue",
        ]
    );
    let marker = f.last().unwrap();
    assert!(marker.starts_with(persona::MARKER_PREFIX), "{marker}");
    assert!(marker.contains("from [persona.coder]; edit the fleet config, not this file. sha1:"));
    assert_eq!(body(&text), "PROMPT\n\nRULES\n");
    assert_eq!(persona::hash_ok(&text), Some(true));
}

#[test]
fn render_opencode_front_matter() {
    let (_env, paths, mut cfg) = setup();
    let p = cfg.persona.get_mut("coder").unwrap();
    p.model = Some("base".into());
    p.opencode.model = Some("prov/model-b".into());
    p.tools.allow = vec!["Read".into()];
    p.tools.deny = vec!["Bash".into(), "WebFetch".into()];
    let text = persona::render(&cfg, &paths, "coder", Runtime::Opencode).unwrap();
    let f = front(&text);
    assert_eq!(
        &f[..f.len() - 1],
        [
            format!("description: {}", cfg.persona["coder"].description).as_str(),
            "mode: primary",
            "model: prov/model-b",
            "tools:",
            "  bash: false",
            "  webfetch: false",
        ]
    );
    assert!(!text.contains("allow"), "{text}");
    assert!(f.last().unwrap().starts_with(persona::MARKER_PREFIX));
}

#[test]
fn prompt_lookup_config_dir_first() {
    let (_env, paths, mut cfg) = setup();
    let embedded = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    assert!(!embedded.contains("MINE"));
    put(&paths.config_dir.join("personas/coder.md"), "MINE\n");
    let own = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    assert!(body(&own).starts_with("MINE\n\n"), "{own}");
    put(&paths.config_dir.join("personas/oc.md"), "OC ONLY\n");
    cfg.persona.get_mut("coder").unwrap().opencode.prompt = Some("oc.md".into());
    let oc = persona::render(&cfg, &paths, "coder", Runtime::Opencode).unwrap();
    assert!(body(&oc).starts_with("OC ONLY\n\n"), "{oc}");
    cfg.persona.get_mut("coder").unwrap().prompt = Some("absent.md".into());
    let e = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap_err();
    assert!(e.to_string().contains("absent.md"), "{e}");
}

#[test]
fn hash_detects_edit() {
    let (_env, paths, cfg) = setup();
    let text = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    assert_eq!(persona::hash_ok(&text), Some(true));
    assert_eq!(persona::hash_ok(&format!("{text}more\n")), Some(false));
    let edited = text.replace("name: coder\n", "name: coder\nextra: 1\n");
    assert_eq!(persona::hash_ok(&edited), Some(false));
    assert_eq!(persona::hash_ok("---\nname: x\n---\nbody\n"), None);
    assert_eq!(persona::hash_ok("no front matter\n"), None);
}

#[test]
fn status_states() {
    let (env, paths, mut cfg) = setup();
    let path = env.temp.path().join("coder.md");
    let old = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    assert_eq!(persona::status(&path, &old), Status::Missing);
    put(&path, &old);
    assert_eq!(persona::status(&path, &old), Status::Current);
    cfg.persona.get_mut("coder").unwrap().description = "Changed".into();
    let new = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    assert_eq!(persona::status(&path, &new), Status::Outdated);
    put(&path, &format!("{old}by hand\n"));
    assert_eq!(persona::status(&path, &new), Status::Edited);
    put(&path, "my own agent\n");
    assert_eq!(persona::status(&path, &new), Status::Unmanaged);
}

#[test]
fn disabled_runtime_skipped() {
    let (env, paths, mut cfg) = setup();
    cfg.persona.get_mut("coder").unwrap().opencode.disable = true;
    let lines = persona::setup(&cfg, &paths, Default::default()).unwrap();
    assert!(
        !lines
            .iter()
            .any(|l| l.runtime == Runtime::Opencode && l.name == "coder")
    );
    assert!(
        lines
            .iter()
            .any(|l| l.runtime == Runtime::Claude && l.name == "coder")
    );
    assert!(!paths.opencode_config_dir.join("agent/coder.md").exists());
    let dir = env.temp.path().join("run");
    persona::ensure(&cfg, &paths, "coder", Runtime::Opencode, &dir).unwrap();
    assert!(!dir.join("coder.md").exists());
}

#[test]
fn targets_include_account_dirs() {
    let (env, paths, mut cfg) = setup();
    let other = env.temp.path().join("claude-b");
    for (name, dir) in [("a", None), ("b", Some(other.display().to_string()))] {
        cfg.accounts.insert(
            name.into(),
            AccountCfg {
                runtime: "claude".into(),
                config_dir: dir,
                ..Default::default()
            },
        );
    }
    assert_eq!(
        persona::targets(&cfg, &paths),
        [
            (Runtime::Claude, paths.claude_home.join("agents")),
            (Runtime::Claude, other.join("agents")),
            (Runtime::Opencode, paths.opencode_config_dir.join("agent")),
        ]
    );
}

#[test]
fn launch_ensure_never_overwrites_hand_edit() {
    let (env, paths, cfg) = setup();
    let dir = env.temp.path().join("agent");
    let file = dir.join("coder.md");
    let run = || persona::ensure(&cfg, &paths, "coder", Runtime::Opencode, &dir).unwrap();
    assert_eq!(run(), Status::Missing);
    assert_eq!(run(), Status::Current);
    let edited = format!("{}by hand\n", fs::read_to_string(&file).unwrap());
    put(&file, &edited);
    assert_eq!(run(), Status::Edited);
    assert_eq!(fs::read_to_string(&file).unwrap(), edited);
    put(&file, "mine\n");
    assert_eq!(run(), Status::Unmanaged);
    assert_eq!(fs::read_to_string(&file).unwrap(), "mine\n");
}

#[test]
fn claude_scoped_tool_rules_stay_one_scalar() {
    let (_env, paths, mut cfg) = setup();
    let p = cfg.persona.get_mut("coder").unwrap();
    p.tools.allow = vec!["Read".into(), "Bash(git log:*)".into()];
    p.tools.deny = vec!["Bash(git push:*)".into(), "WebFetch".into()];
    let text = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    let f = front(&text);
    assert!(f.contains(&r#"tools: "Read, Bash(git log:*)""#), "{f:?}");
    assert!(
        f.contains(&r#"disallowedTools: "Bash(git push:*), WebFetch""#),
        "{f:?}"
    );
}

#[test]
fn flow_collections_quote_their_strings() {
    let (_env, paths, mut cfg) = setup();
    let front_cfg: toml::Table = toml::from_str(
        "skills = [\"a, b\", \"c\", \"d]\"]\nmap = { \"k,1\" = \"{x}\", plain = \"y\" }\n",
    )
    .unwrap();
    cfg.persona.get_mut("coder").unwrap().claude.front = front_cfg;
    let text = persona::render(&cfg, &paths, "coder", Runtime::Claude).unwrap();
    let f = front(&text);
    assert!(f.contains(&r#"skills: ["a, b", c, "d]"]"#), "{f:?}");
    assert!(f.contains(&r#"map: {"k,1": "{x}", plain: y}"#), "{f:?}");
}

#[test]
fn launch_ensure_rewrites_outdated_file() {
    let (env, paths, mut cfg) = setup();
    let dir = env.temp.path().join("agent");
    persona::ensure(&cfg, &paths, "coder", Runtime::Opencode, &dir).unwrap();
    cfg.persona.get_mut("coder").unwrap().description = "Changed".into();
    let found = persona::ensure(&cfg, &paths, "coder", Runtime::Opencode, &dir).unwrap();
    assert_eq!(found, Status::Outdated);
    let text = fs::read_to_string(dir.join("coder.md")).unwrap();
    assert_eq!(
        text,
        persona::render(&cfg, &paths, "coder", Runtime::Opencode).unwrap()
    );
}
