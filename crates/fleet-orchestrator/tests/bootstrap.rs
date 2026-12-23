//! Config edits, the remote write and the upgrade loop of `fleet hosts`, against a fake Rex.

mod support;

use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fleet_orchestrator::config::HostCfg;
use fleet_orchestrator::hosts::HostView;
use fleet_orchestrator::remote::RemoteHost;
use fleet_orchestrator::remote::bootstrap;
use fleet_orchestrator::remote::doctor::{LocalBins, local_checks};
use tempfile::TempDir;

const HOME: &str = "/home/u";

#[test]
fn merge_mise_adds_tool_and_service_and_keeps_the_rest() {
    let current = "# mine\n[tools]\nnode = \"22\" # pinned\n\n[env]\nA = \"b\"\n";
    let out = bootstrap::merge_mise(current, "1.2.3", HOME).unwrap();
    assert!(out.contains("# mine") && out.contains("node = \"22\" # pinned"));
    assert!(out.contains("A = \"b\""));
    let t: toml::Table = out.parse().unwrap();
    let tool = &t["tools"]["github:oscarbc96/fleet"];
    assert_eq!(tool["version"].as_str(), Some("1.2.3"));
    assert!(
        tool["postinstall"]
            .as_str()
            .unwrap()
            .contains("fleet daemon restart")
    );
    let svc = &t["bootstrap"]["services"]["fleetd"];
    assert_eq!(svc["scope"].as_str(), Some("user"));
    assert_eq!(
        svc["command"].as_str(),
        Some("/home/u/.local/share/mise/shims/fleetd")
    );
    assert_eq!(svc["requires_tools"].as_bool(), Some(true));
    assert_eq!(
        svc["environment"]["FLEET_BIN"].as_str(),
        Some("/home/u/.local/share/mise/shims/fleet")
    );
    assert_eq!(bootstrap::merge_mise(&out, "1.2.3", HOME).unwrap(), out);
}

#[test]
fn set_version_only_moves_the_version() {
    let first = bootstrap::merge_mise("", "1.0.0", HOME).unwrap();
    let out = bootstrap::set_version(&first, "1.1.0").unwrap();
    assert_eq!(out, first.replace("\"1.0.0\"", "\"1.1.0\""));
    let plain = "[tools]\n\"github:oscarbc96/fleet\" = \"1.0.0\"\n";
    let out = bootstrap::set_version(plain, "1.1.0").unwrap();
    assert_eq!(out, plain.replace("1.0.0", "1.1.0"));
    assert!(bootstrap::set_version("[tools]\n", "1.1.0").is_err());
    for bad in ["latest", "1.2", "1.2.3; rm -rf /", "1.2.3\n", "$(id)"] {
        assert!(bootstrap::set_version(plain, bad).is_err(), "{bad:?}");
        assert!(bootstrap::merge_mise("", bad, HOME).is_err(), "{bad:?}");
    }
}

fn cfg() -> HostCfg {
    toml::from_str(
        "name='vm'\nrex='vm'\nrole='worker'\nkey_ref='op://vault/vm/key'\ntailnet='vm.example.ts.net'\naccept=['side-app']",
    )
    .unwrap()
}

#[test]
fn worker_config_adds_machine_and_hub_and_refuses_a_different_one() {
    let current = "[capacity]\nmin_disk_gb = 1 # keep\n";
    let out = bootstrap::worker_config(current, &cfg(), "100.101.102.103:7493").unwrap();
    assert!(out.starts_with(current));
    let t: toml::Table = out.parse().unwrap();
    assert_eq!(t["machine"]["name"].as_str(), Some("vm"));
    assert_eq!(t["machine"]["mode"].as_str(), Some("hub"));
    assert_eq!(t["hub"]["role"].as_str(), Some("worker"));
    assert_eq!(t["hub"]["addr"].as_str(), Some("100.101.102.103:7493"));
    assert_eq!(t["hub"]["key_ref"].as_str(), Some("op://vault/vm/key"));
    assert_eq!(t["hub"]["accept"][0].as_str(), Some("side-app"));
    assert_eq!(
        bootstrap::worker_config(&out, &cfg(), "100.101.102.103:7493").unwrap(),
        out
    );
    let other = bootstrap::worker_config(&out, &cfg(), "100.101.102.104:7493").unwrap_err();
    assert!(other.to_string().contains("[hub]"), "{other}");
    let machine = "[machine]\nname = \"elsewhere\"\n";
    let other = bootstrap::worker_config(machine, &cfg(), "a:1").unwrap_err();
    assert!(other.to_string().contains("[machine]"), "{other}");
}

fn script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// A fake Rex with its own host homes; `rex_bin` carries its environment.
struct Fake {
    dir: TempDir,
    rex_bin: PathBuf,
}

impl Fake {
    fn new() -> Fake {
        let dir = TempDir::new().unwrap();
        let bin = dir.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(dir.path().join("tmp")).unwrap();
        let log = dir.path().join("host.log");
        script(
            &bin.join("mise"),
            &format!(
                "[ \"$1\" = exec ] && {{ shift; [ \"$1\" = -- ] && shift; exec \"$@\"; }}\n\
                 echo \"$(basename \"$HOME/..\") mise $*\" >> '{}'\n",
                log.display()
            ),
        );
        script(
            &bin.join("fleet"),
            &format!("echo \"fleet $*\" >> '{}'\n", log.display()),
        );
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
        let rex_bin = dir.path().join("rex");
        script(
            &rex_bin,
            &format!(
                "export FAKE_REX_DIR='{d}/state' PATH='{d}/bin':/usr/bin:/bin:/usr/sbin:/sbin\nexec '{}' \"$@\"\n",
                fake.display(),
                d = dir.path().display()
            ),
        );
        Fake { dir, rex_bin }
    }

    fn host(&self, name: &str) -> RemoteHost {
        let cfg: HostCfg = toml::from_str(&format!(
            "name='{name}'\nrex='{name}'\ntmp='{}'",
            self.dir.path().join("tmp").display()
        ))
        .unwrap();
        RemoteHost::new(&cfg, &self.rex_bin)
    }

    fn home(&self, name: &str) -> PathBuf {
        self.dir.path().join("state/hosts").join(name).join("home")
    }

    fn mise_config(&self, name: &str) -> PathBuf {
        self.home(name).join(".config/mise/config.toml")
    }

    fn seed(&self, name: &str) {
        let p = self.mise_config(name);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, bootstrap::merge_mise("", "1.0.0", HOME).unwrap()).unwrap();
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.dir.path().join("state/calls.log")).unwrap_or_default()
    }
}

#[tokio::test]
async fn write_remote_keeps_a_backup_and_stops_on_a_changed_file() {
    let fake = Fake::new();
    let host = fake.host("vm");
    let path = fake.home("vm").join("dir/file.toml");
    let path_s = path.display().to_string();
    bootstrap::write_remote(&host, &path_s, None, "one\n")
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "one\n");
    bootstrap::write_remote(&host, &path_s, Some("one\n"), "two\n")
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "two\n");
    assert_eq!(
        fs::read_to_string(format!("{path_s}.bak")).unwrap(),
        "one\n"
    );
    for stale in [Some("one\n"), None] {
        let e = bootstrap::write_remote(&host, &path_s, stale, "three\n")
            .await
            .unwrap_err();
        assert!(e.to_string().contains("changed"), "{e}");
    }
    assert_eq!(fs::read_to_string(&path).unwrap(), "two\n");
    let mut left: Vec<_> = fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, ["file.toml", "file.toml.bak"]);
}

fn view(version: &str, age: u64) -> HostView {
    serde_json::from_value(serde_json::json!({
        "name": "x", "role": "worker", "state": "up", "draining": false, "detail": null,
        "runs": 0, "max_runs": 1, "free_gb": null, "disk_free_gb": null, "op": null,
        "accounts": [], "runtimes": [], "version": version, "link": null,
        "last_beat_age_s": age,
    }))
    .unwrap()
}

#[tokio::test]
async fn upgrade_one_by_one() {
    let fake = Fake::new();
    fake.seed("vm1");
    fake.seed("vm2");
    let hosts = [fake.host("vm1"), fake.host("vm2")];
    let polls = RefCell::new(Vec::<String>::new());
    let mut out = Vec::new();
    bootstrap::upgrade(
        &hosts,
        "1.1.0",
        Duration::from_secs(30),
        Duration::from_millis(10),
        |name| {
            polls.borrow_mut().push(name.to_owned());
            let n = polls.borrow().iter().filter(|p| *p == name).count();
            if name == "vm1" && n < 3 {
                assert!(!fake.calls().contains("-S vm2"), "vm2 touched too early");
                return Ok(Some(view("1.0.0", 0)));
            }
            Ok(Some(view("1.1.0", 0)))
        },
        &mut out,
    )
    .await
    .unwrap();
    assert_eq!(*polls.borrow(), ["vm1", "vm1", "vm1", "vm2"]);
    for name in ["vm1", "vm2"] {
        let text = fs::read_to_string(fake.mise_config(name)).unwrap();
        assert!(text.contains("version = \"1.1.0\""), "{text}");
    }
    let log = fs::read_to_string(fake.dir.path().join("host.log")).unwrap();
    assert_eq!(log.matches("mise install").count(), 2, "{log}");
    assert_eq!(log.matches("fleet daemon restart").count(), 2, "{log}");
    // upgrade_keeps_tabs
    let calls = fake.calls();
    for word in ["close", "kill"] {
        assert!(!calls.contains(word), "{calls}");
    }
}

#[tokio::test]
async fn upgrade_stops_on_timeout() {
    let fake = Fake::new();
    fake.seed("vm1");
    fake.seed("vm2");
    let hosts = [fake.host("vm1"), fake.host("vm2")];
    let e = bootstrap::upgrade(
        &hosts,
        "1.1.0",
        Duration::from_millis(100),
        Duration::from_millis(10),
        // the right version, but the beat is from before the restart
        |_| Ok(Some(view("1.1.0", 600))),
        &mut Vec::new(),
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("vm1"), "{e}");
    assert!(!fake.calls().contains("-S vm2"));
}

#[test]
fn local_checks_say_pass_or_fail_and_never_the_output() {
    let dir = TempDir::new().unwrap();
    let secret = "SECRET-OUTPUT";
    for name in ["op", "gh", "git", "tailscale"] {
        script(&dir.path().join(name), &format!("echo {secret}\nexit 0\n"));
    }
    let bins = LocalBins {
        op: dir.path().join("op"),
        gh: dir.path().join("gh"),
        git: dir.path().join("git"),
        tailscale: dir.path().join("tailscale"),
        home: dir.path().to_path_buf(),
    };
    let checks = local_checks(&bins, 0.0);
    let names: Vec<_> = checks.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["op", "gh", "git", "signing", "tailscale", "disk"]);
    assert!(checks.iter().all(|c| c.ok), "{checks:?}");
    assert!(!format!("{checks:?}").contains(secret));
    script(&bins.gh, &format!("echo {secret} >&2\nexit 1\n"));
    script(&bins.git, "[ \"$1\" = config ] && exit 1\nexit 0\n");
    let checks = local_checks(&bins, 1e12);
    let bad: Vec<_> = checks
        .iter()
        .filter(|c| !c.ok)
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(bad, ["gh", "signing", "disk"]);
    assert!(!format!("{checks:?}").contains(secret));
}
