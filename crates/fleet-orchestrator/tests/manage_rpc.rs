//! `fleet manage DIR` for a project the daemon has not seen: it is registered first, so the
//! project's own config (Rex session) applies, not the global defaults.
mod support;

use std::path::{Path, PathBuf};

use fleet_orchestrator::protocol::{LinesReply, ManageParams};
use fleet_orchestrator::rpc::client::{Client, ClientError};

use support::TestEnv;

fn git(dir: &Path, args: &[&str]) {
    let ok = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .unwrap()
        .success();
    assert!(ok, "git {args:?}");
}

struct Rig {
    env: TestEnv,
    rex: PathBuf,
    repo: PathBuf,
}

impl Rig {
    fn new(project_toml: &str) -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let rex = t.join("rexdir");
        std::fs::create_dir_all(&rex).unwrap();
        std::fs::create_dir_all(t.join("config")).unwrap();
        std::fs::write(
            t.join("config/config.toml"),
            "rex_session = \"S-global\"\n\n[timers]\ntick = \"1h\"\n",
        )
        .unwrap();
        let repo = t.join("demo");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(repo.join("README.md"), "demo\n").unwrap();
        std::fs::write(repo.join(".fleet.toml"), project_toml).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "init"]);
        Rig { env, rex, repo }
    }

    fn extra(&self) -> Vec<(String, String)> {
        vec![
            ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
            (
                "FLEET_REX_BIN".into(),
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex").into(),
            ),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_OSASCRIPT".into(), "/usr/bin/true".into()),
        ]
    }

    fn start(&self) -> support::Fleetd {
        let mut cmd = self.env.fleetd_command();
        for (k, v) in self.extra() {
            cmd.env(k, v);
        }
        support::start_daemon(
            cmd,
            self.env.socket_path(),
            std::time::Duration::from_secs(20),
        )
    }

    fn ok(&self, cwd: &Path, args: &[&str]) -> String {
        let mut c = self.env.fleet(args);
        c.current_dir(cwd);
        for (k, v) in self.extra() {
            c.env(k, v);
        }
        let o = c.assert().success().get_output().clone();
        String::from_utf8_lossy(&o.stdout).into_owned()
    }

    fn windows(&self) -> Vec<String> {
        std::fs::read_to_string(self.rex.join("calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .map(str::to_owned)
            .collect()
    }
}

#[test]
fn manage_unknown_project_uses_its_own_config() {
    let rig = Rig::new("rex_session = \"S-proj\"\n");
    let _d = rig.start();
    let out = rig.ok(&rig.repo, &["manage"]);
    assert!(out.contains("opened demo"), "{out}");
    let w = rig.windows();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("-s S-proj"), "project config ignored: {w:?}");
}

impl Rig {
    /// `manage` over the socket, as the CLI sends it.
    fn manage(&self, name: Option<&str>, all: bool) -> Result<LinesReply, ClientError> {
        let params = ManageParams {
            project_root: (!all).then(|| self.repo.display().to_string()),
            all,
            name: name.map(str::to_owned),
            ..Default::default()
        };
        let mut c = Client::connect(&self.env.paths()).unwrap();
        c.call("manage", &params)
    }
}

/// The `--env` values of a logged `window new` call.
fn envs(call: &str) -> Vec<&str> {
    let mut words = call.split(' ');
    let mut out = Vec::new();
    while let Some(w) = words.next() {
        if w == "--env" {
            out.extend(words.next());
        }
    }
    out
}

#[test]
fn named_tab() {
    let rig = Rig::new("");
    let _d = rig.start();
    let named = rig.manage(Some("alpha"), false).unwrap();
    assert!(named.lines[0].starts_with("opened demo"), "{named:?}");
    rig.manage(None, false).unwrap();
    rig.manage(Some("default"), false).unwrap();
    let w = rig.windows();
    assert_eq!(w.len(), 3, "{w:?}");
    assert!(w[0].contains(" demo-alpha-manager "), "{w:?}");
    // the same binary a worker calls back through
    let bin = format!("FLEET_BIN={}", env!("CARGO_BIN_EXE_fleet"));
    assert_eq!(envs(&w[0]), [bin.as_str(), "FLEET_MANAGER=alpha"], "{w:?}");
    // the session is called like the tab
    assert!(w[0].contains(" -n demo-alpha-manager"), "{w:?}");
    for plain in &w[1..] {
        assert!(plain.contains(" demo-manager "), "{w:?}");
        assert_eq!(envs(plain), [bin.as_str()], "{w:?}");
        assert!(plain.contains(" -n demo-manager"), "{w:?}");
    }
}

fn refusal(r: Result<LinesReply, ClientError>) -> String {
    match r {
        Err(ClientError::Rpc(e)) => e.message,
        other => panic!("{other:?}"),
    }
}

#[test]
fn name_with_all_is_refused() {
    let rig = Rig::new("");
    let _d = rig.start();
    assert_eq!(
        refusal(rig.manage(Some("alpha"), true)),
        "--name cannot be used with --all"
    );
    assert!(rig.windows().is_empty());
}

#[test]
fn manage_refuses_a_bad_name() {
    let rig = Rig::new("");
    let _d = rig.start();
    let e = refusal(rig.manage(Some("Al pha"), false));
    assert!(e.starts_with("invalid manager name"), "{e}");
    assert!(rig.windows().is_empty());
}
