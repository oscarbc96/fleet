//! A project adopted while fleetd runs is synced with its own `.fleet.toml` from the first
//! pass: the tracker it names is used, not the global default (whose poll is minutes).

mod support;

use std::fs;
use std::process::Command as Std;
use std::time::{Duration, Instant};

use support::TestEnv;

#[test]
fn adopt_registers_the_project_root_for_its_config() {
    let env = TestEnv::new();
    let t = env.temp.path().to_path_buf();
    fs::create_dir_all(t.join("bash")).unwrap();
    fs::create_dir_all(t.join("home")).unwrap();
    let repo = t.join("demo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(
        repo.join(".fleet.toml"),
        "[tracker]\nbackend = \"github\"\nrepo = \"example-org/demo\"\npoll = \"1s\"\n\
         auth = { token = \"op://Private/fleet-gh/token\" }\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let st = Std::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .env("HOME", t.join("home"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "init"]);
    fs::create_dir_all(t.join("config")).unwrap();
    fs::write(t.join("config/config.toml"), "[timers]\ntick = \"200ms\"\n").unwrap();
    // a locked vault: the token read fails, which only happens when the project's own
    // tracker section is in use (the default tracker is local and reads no token)
    fs::write(t.join("op/locked"), "").unwrap();
    let mut d = env.start_fleetd();
    let out = env
        .fleet(&["adopt"])
        .current_dir(&repo)
        .output()
        .expect("adopt");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let o = env
            .fleet(&["tracker", "status", "--project", "demo"])
            .current_dir(&repo)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&o.stdout).into_owned();
        if text.contains("1Password locked") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "first sync ignored the project config: {text}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    d.stop();
}
