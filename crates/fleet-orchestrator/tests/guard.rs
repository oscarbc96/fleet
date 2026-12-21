mod guard_fx;
mod support;

use std::path::Path;

use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard::tokenize;
use fleet_orchestrator::guard::{self, GuardSpec, strip_wrappers};
use guard_fx::{files, spec};
use support::TestEnv;

fn run(rows: &[(&str, bool)], s: &GuardSpec) {
    for (cmd, allow) in rows {
        let got = guard::check(cmd, s, &files);
        assert_eq!(got.is_ok(), *allow, "{cmd:?} -> {got:?}");
    }
}

#[test]
fn op_guard_empty_allow() {
    run(
        &[
            ("op item list", false),
            ("op read op://v/i/f", false),
            ("op whoami", true),
            ("echo hi && op vault ls", false),
            ("bash -c \"op item get x\"", false),
            ("eval op document list", false),
            ("FOO=1 env -u X op account list", false),
            ("cat <<EOF\nop item list\nEOF", true),
            ("echo 'op item list'", true),
            ("echo $(op user list)", false),
            ("echo `op group list`", false),
            ("# op item list", true),
        ],
        &spec(ExecLevel::Local, &[]),
    );
}

#[test]
fn op_guard_reason_text() {
    let err = guard::check("op item list", &spec(ExecLevel::Local, &[]), &files).unwrap_err();
    assert_eq!(
        err.reason,
        "workers may not browse 1Password (op item). Use a known op:// reference with op read/op run; ask the manager for anything else."
    );
}

#[test]
fn op_guard_secrets_allow() {
    run(
        &[
            ("op read op://dev/x/y", true),
            ("op read op://prod/x/y", false),
            ("op read", false),
            ("op run --env-file=E -- cmd", false),
            ("op run --env-file E -- cmd", false),
            ("op inject -i T", true),
            ("TOKEN=op://prod/a/b op run -- cmd", false),
            ("op whoami", true),
        ],
        &spec(ExecLevel::Local, &["op://dev/"]),
    );
}

#[test]
fn exec_light() {
    run(
        &[
            ("cargo test", false),
            ("cargo +nightly --manifest-path a/Cargo.toml clippy", false),
            ("cargo fmt", true),
            ("make lint", true),
            ("make -C x test", false),
            ("python3 -m pytest -q", false),
            ("bunx vitest", false),
            ("npm run build", false),
            ("git push", true),
            ("mise x -- cargo build", false),
            ("nice -n 5 go test ./...", false),
            ("fleet lock cargo test", false),
            ("fleet-next lock cargo test", false),
            ("tsc --build", false),
            ("tsc --noEmit", true),
            ("pnpm dlx vitest", false),
            ("uv run pytest", false),
            ("docker build .", false),
            ("docker ps", true),
            ("echo hi; cargo check", false),
            ("bash -c 'cargo test'", false),
        ],
        &spec(ExecLevel::Light, &[]),
    );
    let err = guard::check("cargo test", &spec(ExecLevel::Light, &[]), &files).unwrap_err();
    assert_eq!(
        err.reason,
        "light worker: no local builds or tests; push and let CI run them"
    );
}

#[test]
fn exec_ci_and_local() {
    run(
        &[
            ("cargo doc", false),
            ("cargo fmt", true),
            ("cargo test", false),
        ],
        &spec(ExecLevel::Ci, &[]),
    );
    run(
        &[("cargo test", true), ("cargo doc", true)],
        &spec(ExecLevel::Local, &[]),
    );
}

#[test]
fn tokenizer_shapes() {
    let w = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        tokenize::commands("a 'b c' \"d e\" f\\ g"),
        vec![w(&["a", "b c", "d e", "f g"])]
    );
    assert_eq!(
        tokenize::commands("a; b && c | d"),
        vec![w(&["a"]), w(&["b"]), w(&["c"]), w(&["d"])]
    );
    assert_eq!(
        tokenize::commands("cat <<-EOF\n\tbody x\n\tEOF\necho after"),
        vec![w(&["cat"]), w(&["echo", "after"])]
    );
    assert_eq!(
        tokenize::commands("echo hi # comment\nls"),
        vec![w(&["echo", "hi"]), w(&["ls"])]
    );
    let v = tokenize::commands("echo \"$(op item list)\"");
    assert!(v.contains(&w(&["op", "item", "list"])), "{v:?}");
}

#[test]
fn strip_wrappers_table() {
    let w = |s: &str| s.split(' ').map(String::from).collect::<Vec<_>>();
    for (inp, out) in [
        ("env -u X A=1 cargo test", "cargo test"),
        ("nice -n 5 caffeinate -t 10 sudo time cargo b", "cargo b"),
        ("mise x node@22 -- bun test", "bun test"),
        ("A=1 B=2 nohup xargs go test", "go test"),
        ("command exec op whoami", "op whoami"),
    ] {
        let words = w(inp);
        assert_eq!(strip_wrappers(&words), w(out).as_slice(), "{inp}");
    }
}

#[test]
fn hook_cli_exit_codes() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    let deny = env
        .fleet(&["hook", "guard", "--run", d])
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"op item list"}}"#)
        .assert()
        .code(2);
    let err = String::from_utf8_lossy(&deny.get_output().stderr).to_string();
    assert!(err.starts_with("fleet-guard: blocked"), "{err}");
    env.fleet(&["hook", "guard", "--run", d])
        .write_stdin(r#"{"tool_name":"Edit"}"#)
        .assert()
        .code(0);
    env.fleet(&["hook", "guard", "--run", d])
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"ls"}}"#)
        .assert()
        .code(0);
}

#[test]
fn hook_cli_fails_closed_on_unparsable_input() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    for input in [
        &b"garbage"[..],
        b"",
        b"{}",
        b"\xff\xfe",
        br#"{"tool_name":"Bash"}"#,
        br#"{"tool_name":"Bash","tool_input":{"command":["op","item","list"]}}"#,
    ] {
        let deny = env
            .fleet(&["hook", "guard", "--run", d])
            .write_stdin(input)
            .assert()
            .code(2);
        let err = String::from_utf8_lossy(&deny.get_output().stderr).to_string();
        assert!(err.starts_with("fleet-guard: blocked"), "{input:?}: {err}");
    }
}

/// Claude only blocks on exit 2, so the configured command itself must map every failure to it.
#[test]
fn hook_command_fails_closed_when_the_binary_is_missing_or_crashes() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    let crash = env.temp.path().join("crash");
    std::fs::write(&crash, "#!/bin/sh\nexit 101\n").unwrap();
    std::fs::set_permissions(&crash, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    for (bin, code) in [
        (env.temp.path().join("gone"), 2),
        (crash, 2),
        (Path::new("/usr/bin/false").to_path_buf(), 2),
        (Path::new("/usr/bin/true").to_path_buf(), 0),
    ] {
        let v = fleet_orchestrator::hooks::settings_hooks(&bin, &dir);
        let cmd = v["PreToolUse"][0]["hooks"][0]["command"].as_str().unwrap();
        let out = std::process::Command::new("sh")
            .args(["-c", cmd])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(code), "{cmd}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(err.contains("fleet-guard: blocked"), code == 2, "{err}");
    }
}

#[test]
fn hook_cli_reads_guard_json() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    guard::write_run_files(
        &dir,
        &spec(ExecLevel::Light, &[]),
        Path::new("/bin/fleet-next"),
    )
    .unwrap();
    env.fleet(&["hook", "guard", "--run", dir.to_str().unwrap()])
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"cargo test"}}"#)
        .assert()
        .code(2);
}

#[test]
fn settings_json_shape() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    guard::write_run_files(
        &dir,
        &spec(ExecLevel::Light, &["op://dev/"]),
        Path::new("/opt/bin/fleet-next"),
    )
    .unwrap();
    let v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("settings.json")).unwrap()).unwrap();
    let cmd = format!(
        "'/opt/bin/fleet-next' hook guard --run '{}' || ",
        dir.display()
    );
    let got = v["hooks"]["PreToolUse"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(got.starts_with(&cmd), "{got}");
    assert_eq!(v["hooks"]["PreToolUse"][0]["matcher"], "Bash");
    assert_eq!(v["hooks"]["PreToolUse"][0]["hooks"][0]["type"], "command");
    assert_eq!(v["permissions"]["deny"].as_array().unwrap().len(), 9);
    assert_eq!(v["permissions"]["deny"][0], "Bash(op item:*)");
    assert_eq!(v["env"]["FLEET_EXEC"], "light");
    let g: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("guard.json")).unwrap()).unwrap();
    assert_eq!(g["exec"], "light");
    assert_eq!(g["secrets_allow"][0], "op://dev/");
}

#[test]
fn ci_list_is_expanded_from_light() {
    let s = spec(ExecLevel::Ci, &[]);
    assert!(!s.block.iter().any(|b| b == "@light"));
    assert!(s.block.iter().any(|b| b == "cargo test"));
    assert!(s.block.iter().any(|b| b == "cargo doc"));
}

#[test]
fn package_manager_forms() {
    let rows: Vec<(&str, bool)> = [
        "npm run test",
        "npm t",
        "npm run-script build",
        "pnpm run build",
        "pnpm vitest",
        "yarn run test",
        "bun run test",
        "npm exec vitest",
        "npm --prefix x run build",
    ]
    .into_iter()
    .map(|c| (c, false))
    .chain([
        ("npm install", true),
        ("npm run lint", true),
        ("pnpm add x", true),
    ])
    .collect();
    run(&rows, &spec(ExecLevel::Light, &[]));
}

#[test]
fn here_string_is_not_heredoc() {
    run(
        &[
            ("true <<< a\ncargo test", false),
            ("cat <<< x\nop item list", false),
        ],
        &spec(ExecLevel::Light, &[]),
    );
}

#[test]
fn op_read_checks_every_ref() {
    run(
        &[
            ("op read op://dev/a/b op://prod/c/d", false),
            ("op read op://dev/a/b op://dev/c/d", true),
        ],
        &spec(ExecLevel::Local, &["op://dev/"]),
    );
}

#[test]
fn local_block_is_applied() {
    let s = GuardSpec {
        exec: ExecLevel::Local,
        secrets_allow: vec![],
        secrets_closed: true,
        block: vec!["cargo doc".into()],
        host: None,
    };
    run(&[("cargo doc", false), ("cargo test", true)], &s);
}

#[test]
fn deny_names_the_segment() {
    let e = guard::check(
        "echo hi && cargo test -q",
        &spec(ExecLevel::Light, &[]),
        &files,
    )
    .unwrap_err();
    assert_eq!(e.segment, "cargo test -q");
}

#[test]
fn missing_guard_json_does_not_fail_open() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    let cargo = r#"{"tool_name":"Bash","tool_input":{"command":"echo a && cargo test"}}"#;
    let out = env
        .fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "light")
        .write_stdin(cargo)
        .assert()
        .code(2);
    let err = String::from_utf8_lossy(&out.get_output().stderr).to_string();
    assert!(err.contains("warning"), "{err}");
    assert!(err.contains("blocked 'cargo test'"), "{err}");
    std::fs::write(dir.join("guard.json"), "{broken").unwrap();
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "light")
        .write_stdin(cargo)
        .assert()
        .code(2);
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "ci")
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"cargo doc"}}"#)
        .assert()
        .code(2);
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "local")
        .write_stdin(cargo)
        .assert()
        .code(0);
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "light")
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"op item list"}}"#)
        .assert()
        .code(2);
}

#[test]
fn missing_guard_json_remote_blocks_cargo_test() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "remote")
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"cargo test"}}"#)
        .assert()
        .code(2);
}

#[test]
fn settings_paths_escape_single_quotes() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("it's run");
    guard::write_run_files(
        &dir,
        &spec(ExecLevel::Light, &[]),
        Path::new("/o'pt/fleet-next"),
    )
    .unwrap();
    let v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("settings.json")).unwrap()).unwrap();
    let cmd = v["hooks"]["PreToolUse"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(
        cmd.starts_with("'/o'\\''pt/fleet-next' hook guard --run '"),
        "{cmd}"
    );
    assert!(cmd.contains("it'\\''s run' || "), "{cmd}");
}

fn remote_spec() -> GuardSpec {
    GuardSpec {
        host: Some("vm".into()),
        ..spec(ExecLevel::Remote, &[])
    }
}

#[test]
fn remote_blocks_cargo_test_with_vm_hint() {
    let s = remote_spec();
    let d = guard::check("cargo test", &s, &files).unwrap_err();
    assert_eq!(
        d.reason,
        "remote:vm worker: run builds and tests on the host: \"$FLEET_BIN vm sync\" then \"$FLEET_BIN vm run -- <cmd>\""
    );
    assert_eq!(d.reason, guard::remote_deny_reason("vm"));
}

#[test]
fn remote_allows_vm_run_wrapped_build() {
    run(
        &[
            ("\"$FLEET_BIN\" vm run -- cargo test", true),
            ("fleet-next vm run -C ~/work/x -- cargo nextest run", true),
            ("fleet vm sync", true),
            ("cargo nextest run", false),
            ("fleet lock cargo test", false),
        ],
        &remote_spec(),
    );
}

#[test]
fn remote_blocks_fleet_lock() {
    let d = guard::check("fleet lock cargo build", &remote_spec(), &files).unwrap_err();
    assert!(d.reason.starts_with("remote:vm worker"), "{}", d.reason);
}

#[test]
fn fallback_env_remote() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    std::fs::create_dir_all(&dir).unwrap();
    let d = dir.to_str().unwrap();
    let out = env
        .fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "remote")
        .env("FLEET_HOST", "vm")
        .write_stdin(r#"{"tool_name":"Bash","tool_input":{"command":"cargo test"}}"#)
        .assert()
        .code(2);
    let err = String::from_utf8_lossy(&out.get_output().stderr).to_string();
    assert!(err.contains("remote:vm worker"), "{err}");
    env.fleet(&["hook", "guard", "--run", d])
        .env("FLEET_EXEC", "remote")
        .write_stdin(
            r#"{"tool_name":"Bash","tool_input":{"command":"fleet-next vm run -- cargo test"}}"#,
        )
        .assert()
        .code(0);
}

#[test]
fn inject_stdin_shapes() {
    let allow = vec!["op://dev/".to_string()];
    let shapes: [&[&str]; 11] = [
        &["op", "inject", "--in-file="],
        &["op", "inject", "-i="],
        &["op", "inject", "-i", ""],
        &["op", "inject", "--format", "-ix"],
        &["op", "inject", "-i"],
        &["op", "inject", "-i", "T", "--in-file="],
        &["op", "inject", "-i", "-"],
        &["op", "inject", "--in-file=-"],
        &["op", "inject", "-i", "/dev/stdin"],
        &["op", "inject", "-i", "/dev/fd/0"],
        &["op", "inject", "-i", "T", "-i", "-"],
    ];
    for shape in shapes {
        let argv: Vec<String> = shape.iter().map(|s| s.to_string()).collect();
        let bad =
            guard::check_op_argv(&argv, &[], Some(&b"k: op://prod/x/y\n"[..]), &allow, &files);
        assert!(bad.is_err(), "{shape:?} with bad stdin -> {bad:?}");
        let good =
            guard::check_op_argv(&argv, &[], Some(&b"k: op://dev/x/y\n"[..]), &allow, &files);
        assert!(good.is_ok(), "{shape:?} with good stdin -> {good:?}");
    }
}

#[test]
fn hook_non_utf8_template_denied() {
    let env = TestEnv::new();
    let dir = env.temp.path().join("run");
    guard::write_run_files(
        &dir,
        &spec(ExecLevel::Local, &["op://dev/"]),
        Path::new("/bin/fleet-next"),
    )
    .unwrap();
    let tpl = env.temp.path().join("bad.tpl");
    std::fs::write(&tpl, b"\xff\xfe x: op://prod/a/b\n").unwrap();
    for cmd in [
        format!("op inject -i {}", tpl.display()),
        format!("op run --env-file {} -- true", tpl.display()),
    ] {
        let input = serde_json::json!({"tool_name": "Bash", "tool_input": {"command": cmd}});
        env.fleet(&["hook", "guard", "--run", dir.to_str().unwrap()])
            .write_stdin(input.to_string())
            .assert()
            .code(2);
    }
    // a file that does not exist yet stays allowed in the hook (it may be created later)
    let missing = env.temp.path().join("later.tpl");
    let input = serde_json::json!({"tool_name": "Bash", "tool_input": {
        "command": format!("op inject -i {}", missing.display())}});
    env.fleet(&["hook", "guard", "--run", dir.to_str().unwrap()])
        .write_stdin(input.to_string())
        .assert()
        .code(0);
}

#[test]
fn empty_allow_denies_read() {
    let s = spec(ExecLevel::Local, &[]);
    let e = guard::check("op read op://dev/x/y", &s, &files).unwrap_err();
    assert_eq!(
        e.reason,
        "op reference denied: secrets_allow is empty (fleet denies all op references until the project lists allowed prefixes)"
    );
    assert!(!guard::allowed("op://dev/x/y", &[]));
}

#[test]
fn empty_allow_denies_run_and_inject() {
    run(
        &[
            ("op run --env-file=E -- cmd", false),
            ("TOKEN=op://dev/a/b op run -- cmd", false),
            ("op inject -i T", false),
            ("op whoami", true),
        ],
        &spec(ExecLevel::Local, &[]),
    );
    let argv: Vec<String> = ["op", "inject"].iter().map(|s| s.to_string()).collect();
    let e =
        guard::check_op_argv(&argv, &[], Some(&b"k: op://dev/x/y\n"[..]), &[], &files).unwrap_err();
    assert!(e.reason.contains("secrets_allow is empty"), "{}", e.reason);
}

#[test]
fn explicit_allow_all_prefix() {
    run(
        &[
            ("op read op://prod/x/y", true),
            ("op inject -i T", true),
            ("op item list", false),
        ],
        &spec(ExecLevel::Local, &["op://"]),
    );
}

#[test]
fn absolute_op_path_denied() {
    run(
        &[("/usr/local/bin/op read op://Dev/x", false)],
        &spec(ExecLevel::Local, &[]),
    );
}

#[test]
fn legacy_run_snapshot_kept() {
    let dir = tempfile::tempdir().unwrap();
    let write = |extra: &str| {
        std::fs::write(
            dir.path().join("guard.json"),
            format!("{{\"exec\":\"local\",\"secrets_allow\":[],\"block\":[]{extra}}}"),
        )
        .unwrap();
        guard::load_with(dir.path(), None)
    };
    let legacy = write("");
    assert!(!legacy.secrets_closed);
    assert!(guard::check("op read op://dev/x/y", &legacy, &files).is_ok());
    let closed = write(",\"secrets_closed\":true");
    assert!(guard::check("op read op://dev/x/y", &closed, &files).is_err());
}
