mod support;

use std::fs;
use std::path::{Path, PathBuf};

use support::TestEnv;

fn claude(env: &TestEnv) -> PathBuf {
    env.temp.path().join("claude/agents/coder.md")
}

fn opencode(env: &TestEnv) -> PathBuf {
    env.temp.path().join("opencode-config/agent/coder.md")
}

fn put(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

/// Exit code and stdout of `fleet setup personas <flags>`.
fn run(env: &TestEnv, flags: &[&str]) -> (i32, String) {
    let args: Vec<&str> = ["setup", "personas"].iter().chain(flags).copied().collect();
    let out = env.fleet(&args).output().unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    (
        out.status.code().unwrap(),
        if text.is_empty() {
            err.into_owned()
        } else {
            text
        },
    )
}

fn line(kind: &str, action: &str, path: &Path) -> String {
    format!("{kind} coder: {action} {}", path.display())
}

#[test]
fn writes_both_runtimes() {
    let env = TestEnv::new();
    let (code, out) = run(&env, &[]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "written", &claude(&env))),
        "{out}"
    );
    assert!(
        out.contains(&line("opencode", "written", &opencode(&env))),
        "{out}"
    );
    assert!(
        fs::read_to_string(claude(&env))
            .unwrap()
            .contains("name: coder")
    );
    assert!(
        fs::read_to_string(opencode(&env))
            .unwrap()
            .contains("mode: primary")
    );
}

#[test]
fn rerun_unchanged() {
    let env = TestEnv::new();
    run(&env, &[]);
    let (code, out) = run(&env, &[]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "unchanged", &claude(&env))),
        "{out}"
    );
    assert!(!out.contains("written"), "{out}");
}

#[test]
fn unmanaged_file_refused() {
    let env = TestEnv::new();
    put(&claude(&env), "my agent\n");
    let (code, out) = run(&env, &[]);
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(&line("claude", "refused-unmanaged", &claude(&env))),
        "{out}"
    );
    assert_eq!(fs::read_to_string(claude(&env)).unwrap(), "my agent\n");
}

#[test]
fn hand_edit_refused_without_force() {
    let env = TestEnv::new();
    run(&env, &[]);
    let edited = format!("{}by hand\n", fs::read_to_string(claude(&env)).unwrap());
    put(&claude(&env), &edited);
    for flags in [&[][..], &["--adopt"][..]] {
        let (code, out) = run(&env, flags);
        assert_eq!(code, 1, "{out}");
        assert!(
            out.contains(&line("claude", "refused-edited", &claude(&env))),
            "{out}"
        );
        assert_eq!(fs::read_to_string(claude(&env)).unwrap(), edited);
    }
}

#[test]
fn force_keeps_backup() {
    let env = TestEnv::new();
    put(&claude(&env), "my agent\n");
    let (code, out) = run(&env, &["--force"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "forced", &claude(&env))),
        "{out}"
    );
    let backup = claude(&env).with_file_name("coder.md.pre-fleet");
    assert_eq!(fs::read_to_string(&backup).unwrap(), "my agent\n");
    assert!(
        fs::read_to_string(claude(&env))
            .unwrap()
            .contains("name: coder")
    );
    // a second replacement never overwrites the first backup
    put(&claude(&env), "second\n");
    run(&env, &["--force"]);
    assert_eq!(fs::read_to_string(&backup).unwrap(), "my agent\n");
    let next = claude(&env).with_file_name("coder.md.pre-fleet.1");
    assert_eq!(fs::read_to_string(next).unwrap(), "second\n");
}

#[test]
fn adopt_moves_body_to_config() {
    let env = TestEnv::new();
    put(
        &claude(&env),
        "---\nname: coder\ndescription: My coder\nmodel: model-a\n---\n\nOld claude body.\n",
    );
    put(
        &opencode(&env),
        "---\ndescription: My coder\nmodel: prov/model-b\n---\nOld opencode body.\n",
    );
    let (code, out) = run(&env, &["--adopt"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "adopted", &claude(&env))),
        "{out}"
    );
    assert!(
        out.contains(&line("opencode", "adopted", &opencode(&env))),
        "{out}"
    );
    let personas = env.temp.path().join("config/personas");
    assert_eq!(
        fs::read_to_string(personas.join("coder.md")).unwrap(),
        "Old claude body.\n"
    );
    assert_eq!(
        fs::read_to_string(personas.join("coder.opencode.md")).unwrap(),
        "Old opencode body.\n"
    );
    for want in [
        "[persona.coder]\ndescription = \"My coder\"",
        "[persona.coder.claude]\nmodel = \"model-a\"",
        "[persona.coder.opencode]\nmodel = \"prov/model-b\"\nprompt = \"coder.opencode.md\"",
    ] {
        assert!(out.contains(want), "missing {want:?} in {out}");
    }
    assert!(
        fs::read_to_string(claude(&env))
            .unwrap()
            .contains("Old claude body.")
    );
    assert!(
        fs::read_to_string(opencode(&env))
            .unwrap()
            .contains("Old opencode body.")
    );
    assert!(!env.temp.path().join("config/config.toml").exists());
}

#[test]
fn adopt_never_overwrites_a_prompt_file() {
    let env = TestEnv::new();
    let prompt = env.temp.path().join("config/personas/coder.md");
    put(&prompt, "kept prompt\n");
    put(&claude(&env), "other body\n");
    let (code, out) = run(&env, &["--adopt"]);
    assert_eq!(code, 1, "{out}");
    assert!(
        out.contains(&line("claude", "refused-unmanaged", &claude(&env))),
        "{out}"
    );
    assert_eq!(fs::read_to_string(prompt).unwrap(), "kept prompt\n");
    assert_eq!(fs::read_to_string(claude(&env)).unwrap(), "other body\n");
}

#[test]
fn dry_run_writes_nothing() {
    let env = TestEnv::new();
    put(&opencode(&env), "mine\n");
    let (code, out) = run(&env, &["--dry-run", "--adopt"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "written", &claude(&env))),
        "{out}"
    );
    assert!(
        out.contains(&line("opencode", "adopted", &opencode(&env))),
        "{out}"
    );
    assert!(!claude(&env).exists());
    assert!(!env.temp.path().join("config/personas").exists());
    assert_eq!(fs::read_to_string(opencode(&env)).unwrap(), "mine\n");
}

#[test]
fn empty_file_is_unmanaged() {
    let env = TestEnv::new();
    put(&claude(&env), "");
    let (code, out) = run(&env, &["--force"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(&line("claude", "forced", &claude(&env))),
        "{out}"
    );
}

#[test]
fn adopt_prints_prompt_override_over_a_configured_prompt() {
    let env = TestEnv::new();
    let config = env.temp.path().join("config/config.toml");
    put(
        &config,
        "[persona.coder]\ndescription = \"d\"\nprompt = \"mine.md\"\n",
    );
    put(&env.temp.path().join("config/personas/mine.md"), "Mine.\n");
    put(&claude(&env), "Hand written.\n");
    let (code, out) = run(&env, &["--adopt"]);
    assert_eq!(code, 0, "{out}");
    let lines = "[persona.coder.claude]\nprompt = \"coder.md\"";
    assert!(out.contains(lines), "{out}");
    // with the printed lines added, the adoption holds
    let added = format!("{}{lines}\n", fs::read_to_string(&config).unwrap());
    put(&config, &added);
    let (code, out) = run(&env, &[]);
    assert_eq!(code, 0, "{out}");
    assert!(
        fs::read_to_string(claude(&env))
            .unwrap()
            .contains("Hand written.")
    );
}

#[test]
fn render_error_writes_nothing() {
    let env = TestEnv::new();
    put(
        &env.temp.path().join("config/config.toml"),
        "[persona.writer]\ndescription = \"d\"\nprompt = \"absent.md\"\n",
    );
    put(&claude(&env), "Hand written.\n");
    let (code, out) = run(&env, &["--adopt"]);
    assert_ne!(code, 0, "{out}");
    assert!(out.contains("absent.md"), "{out}");
    assert_eq!(fs::read_to_string(claude(&env)).unwrap(), "Hand written.\n");
    assert!(!env.temp.path().join("config/personas").exists());
    assert!(!opencode(&env).exists());
}

#[test]
fn adopt_skips_block_scalar_and_reads_crlf() {
    let env = TestEnv::new();
    put(
        &claude(&env),
        "---\r\nname: coder\r\ndescription: >-\r\n  Long\r\nmodel: model-a\r\n---\r\nCrlf body.\r\n",
    );
    let (code, out) = run(&env, &["--adopt"]);
    assert_eq!(code, 0, "{out}");
    assert!(!out.contains("description ="), "{out}");
    assert!(out.contains("model = \"model-a\""), "{out}");
    assert_eq!(
        fs::read_to_string(env.temp.path().join("config/personas/coder.md")).unwrap(),
        "Crlf body.\n"
    );
}

#[test]
fn dangling_symlink_refused_without_force() {
    let env = TestEnv::new();
    let outside = env.temp.path().join("outside.md");
    fs::create_dir_all(claude(&env).parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&outside, claude(&env)).unwrap();
    for flags in [&[][..], &["--adopt"][..]] {
        let (code, out) = run(&env, flags);
        assert_eq!(code, 1, "{out}");
        assert!(
            out.contains(&line("claude", "refused-unmanaged", &claude(&env))),
            "{out}"
        );
        assert!(!outside.exists());
    }
    let (code, out) = run(&env, &["--force"]);
    assert_eq!(code, 0, "{out}");
    assert!(!outside.exists(), "force replaces the link, not its target");
    assert!(fs::symlink_metadata(claude(&env)).unwrap().is_file());
    let backup = claude(&env).with_file_name("coder.md.pre-fleet");
    assert_eq!(fs::read_link(backup).unwrap(), outside);
}
