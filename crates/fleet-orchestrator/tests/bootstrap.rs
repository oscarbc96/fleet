//! Config edits, the remote write and the upgrade loop of `fleet hosts`, against a fake Rex.

mod support;

use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fleet_orchestrator::config::HostCfg;
use fleet_orchestrator::hosts::HostView;
use fleet_orchestrator::remote::RemoteHost;
use fleet_orchestrator::remote::bootstrap::{self, Limits};
use fleet_orchestrator::remote::doctor::{LocalBins, local_checks};
use support::script;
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
        support::host_tools(&bin, &dir.path().join("host.log"));
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
        // a login shell with a PATH of its own: the machine's tools are never found
        script(
            &bin.join("login-shell"),
            "[ \"$1\" = -lc ] || exit 1\n\
             [ -f \"$HOME/tool-lines\" ] && exec cat \"$HOME/tool-lines\"\n\
             shift\n\
             PATH=$(cat \"$HOME/login-path\" 2>/dev/null || echo /nonexistent) exec /bin/sh -c \"$@\"\n",
        );
        let rex_bin = dir.path().join("rex");
        script(
            &rex_bin,
            &format!(
                "export FAKE_REX_DIR='{d}/state' PATH='{d}/bin':/usr/bin:/bin:/usr/sbin:/sbin SHELL='{d}/bin/login-shell'\n\
                 [ -e '{d}/hangcp' ] && [ \"$3\" = cp ] && case \"$*\" in *toml*) exec sleep 30;; esac\n\
                 exec '{}' \"$@\"\n",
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

    fn log(&self, name: &str) -> String {
        fs::read_to_string(self.dir.path().join(name)).unwrap_or_default()
    }

    fn put_home(&self, host: &str, file: &str, text: &str) {
        let p = self.home(host).join(file);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, text).unwrap();
    }

    fn pin(&self, host: &str) -> String {
        fs::read_to_string(self.mise_config(host)).unwrap_or_default()
    }

    async fn bootstrap(&self, version: &str, limits: &Limits) -> fleet_orchestrator::Result<()> {
        self.bootstrap_over(version, None, false, limits).await
    }

    /// Bootstrap `version` over the one the host `reported`.
    async fn bootstrap_over(
        &self,
        version: &str,
        reported: Option<&str>,
        down: bool,
        limits: &Limits,
    ) -> fleet_orchestrator::Result<()> {
        let host = self.host("vm");
        let has = reported.map(str::to_owned);
        let plan = bootstrap::plan(&host, &cfg(), "a:1", version, has, down, limits).await?;
        bootstrap::apply(&host, &plan, limits, &mut Vec::new()).await
    }

    async fn upgrade(&self, to: &str, down: bool, has: &str) -> fleet_orchestrator::Result<()> {
        let hosts = [self.host("vm")];
        // the host reports `has` until it is asked to restart, then `to`
        let seen = |_: &str| {
            let restarted = self.log("host.log").contains("daemon restart");
            Ok(Some(view(if restarted { to } else { has }, 0)))
        };
        bootstrap::upgrade(&hosts, to, down, &limits(), seen, &mut Vec::new()).await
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
    bootstrap::write_remote(&host, &path_s, None, "one\n", &limits())
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "one\n");
    bootstrap::write_remote(&host, &path_s, Some("one\n"), "two\n", &limits())
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "two\n");
    assert_eq!(
        fs::read_to_string(format!("{path_s}.bak")).unwrap(),
        "one\n"
    );
    for stale in [Some("one\n"), None] {
        let e = bootstrap::write_remote(&host, &path_s, stale, "three\n", &limits())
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

fn limits() -> Limits {
    Limits {
        copy: Duration::from_secs(20),
        retry: Duration::from_secs(20),
        every: Duration::from_millis(10),
        beat_wait: Duration::from_secs(30),
    }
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
        false,
        &limits(),
        |name| {
            polls.borrow_mut().push(name.to_owned());
            let n = polls.borrow().iter().filter(|p| *p == name).count();
            if name == "vm1" && n < 4 {
                assert!(!fake.calls().contains("-S vm2"), "vm2 touched too early");
                return Ok(Some(view("1.0.0", 0)));
            }
            Ok(Some(view("1.1.0", 0)))
        },
        &mut out,
    )
    .await
    .unwrap();
    let mut order = polls.borrow().clone();
    order.dedup();
    assert_eq!(order, ["vm1", "vm2"]);
    for name in ["vm1", "vm2"] {
        let text = fs::read_to_string(fake.mise_config(name)).unwrap();
        assert!(text.contains("version = \"1.1.0\""), "{text}");
    }
    let log = fs::read_to_string(fake.dir.path().join("host.log")).unwrap();
    assert_eq!(log.matches("mise install").count(), 2, "{log}");
    assert_eq!(log.matches("fleet daemon restart").count(), 2, "{log}");
    // upgrade_keeps_tabs: these commands and no others
    let conf = "~/.config/mise/config.toml";
    let one = [
        "sh ".to_owned(),
        format!("sh {conf}"),
        format!("sh {conf}"),
        format!("sh {conf} {conf}.fleet-new {conf}.fleet-old 1"),
        "mise install github:oscarbc96/fleet".to_owned(),
        "fleet daemon restart".to_owned(),
    ];
    let ran: Vec<String> = fake
        .log("host.log.exec")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(ran, [one.clone(), one].concat());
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
        false,
        &Limits {
            beat_wait: Duration::from_millis(100),
            ..limits()
        },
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

#[tokio::test]
async fn a_beat_from_before_the_restart_does_not_count() {
    let fake = Fake::new();
    fake.seed("vm");
    let limits = Limits {
        beat_wait: Duration::from_millis(400),
        ..limits()
    };
    let e = bootstrap::upgrade(
        &[fake.host("vm")],
        "1.1.0",
        false,
        &limits,
        |_| Ok(Some(view("1.1.0", 1))),
        &mut Vec::new(),
    )
    .await
    .unwrap_err();
    assert!(e.to_string().contains("no beat"), "{e}");
}

#[tokio::test]
async fn a_failed_upgrade_install_puts_the_pin_back_and_a_good_one_then_works() {
    let fake = Fake::new();
    fake.seed("vm");
    let before = fake.pin("vm");
    let e = fake.upgrade("9.9.9", false, "1.0.0").await.unwrap_err();
    assert!(e.to_string().contains("put back"), "{e}");
    assert_eq!(fake.pin("vm"), before);
    assert!(!fake.log("host.log").contains("fleet daemon"));
    fake.upgrade("1.1.0", false, "1.0.0").await.unwrap();
    assert!(fake.pin("vm").contains("\"1.1.0\""));
}

#[tokio::test]
async fn a_pin_that_cannot_be_installed_does_not_lock_the_host_out() {
    let fake = Fake::new();
    fake.put_home(
        "vm",
        ".config/mise/config.toml",
        "[tools]\n\"github:oscarbc96/fleet\" = \"9.9.9\"\n",
    );
    fake.upgrade("9.9.10", false, "1.0.0").await.unwrap();
    assert!(fake.pin("vm").contains("9.9.10"));
}

const FLEET: &str = ".config/fleet/config.toml";

#[tokio::test]
async fn a_failed_bootstrap_install_puts_the_mise_file_back() {
    let fake = Fake::new();
    let fleet = fake.home("vm").join(FLEET);
    // there was neither file before
    let e = fake.bootstrap("9.9.9", &limits()).await.unwrap_err();
    let e = e.to_string();
    assert!(e.contains("put back"), "{e}");
    assert!(
        e.contains(".config/mise/config.toml") && e.contains(FLEET),
        "{e}"
    );
    assert!(!fake.mise_config("vm").exists(), "{}", fake.pin("vm"));
    assert!(!fleet.exists());
    // both were there
    let old_fleet = "[capacity]\nmin_disk_gb = 1\n";
    let old_mise = "[tools]\nnode = \"22\"\n";
    fake.put_home("vm", FLEET, old_fleet);
    fake.put_home("vm", ".config/mise/config.toml", old_mise);
    let e = fake.bootstrap("9.9.9", &limits()).await.unwrap_err();
    assert!(e.to_string().contains("put back"), "{e}");
    assert_eq!(fake.pin("vm"), old_mise);
    assert_eq!(fs::read_to_string(&fleet).unwrap(), old_fleet);
}

#[tokio::test]
async fn only_fleet_is_installed() {
    let fake = Fake::new();
    fake.bootstrap("1.0.0", &limits()).await.unwrap();
    fake.upgrade("1.1.0", false, "1.0.0").await.unwrap();
    let log = fake.log("host.log");
    let installs: Vec<_> = log
        .lines()
        .filter(|l| l.starts_with("mise install"))
        .collect();
    assert_eq!(
        installs, ["mise install github:oscarbc96/fleet"; 2],
        "{log}"
    );
}

/// The install fails after the new version is in place: its hook may have started it.
#[tokio::test]
async fn no_rollback_when_the_new_version_is_installed() {
    let fake = Fake::new();
    fake.put_home("vm", "install-then-fail", "");
    let e = fake.bootstrap("1.0.0", &limits()).await.unwrap_err();
    assert!(e.to_string().contains("1.0.0 is installed"), "{e}");
    assert!(fake.pin("vm").contains("1.0.0"));
    assert!(fake.home("vm").join(FLEET).exists());
    let e = fake.upgrade("1.1.0", false, "1.0.0").await.unwrap_err();
    assert!(e.to_string().contains("not rolled back"), "{e}");
    assert!(fake.pin("vm").contains("1.1.0"));
}

#[tokio::test]
async fn no_rollback_when_the_installed_version_cannot_be_checked() {
    let fake = Fake::new();
    fake.put_home("vm", "ls-fails", "");
    let e = fake.bootstrap("9.9.9", &limits()).await.unwrap_err();
    let e = e.to_string();
    assert!(
        e.contains("not rolled back") && e.contains("mise ls"),
        "{e}"
    );
    assert!(
        e.contains(".config/mise/config.toml") && e.contains(FLEET),
        "{e}"
    );
    assert!(fake.pin("vm").contains("9.9.9"));
    assert!(fake.home("vm").join(FLEET).exists());
}

#[tokio::test]
async fn rollback_leaves_a_file_that_changed_since_it_was_written() {
    // with no file before (removal) and with one (restore)
    for had in [false, true] {
        let fake = Fake::new();
        if had {
            fake.put_home("vm", FLEET, "[capacity]\nmin_disk_gb = 1\n");
            fake.put_home("vm", ".config/mise/config.toml", "[tools]\n");
        }
        fake.put_home("vm", "edit-on-install", "");
        let e = fake.bootstrap("9.9.9", &limits()).await.unwrap_err();
        assert!(e.to_string().contains("changed since"), "{e}");
        for f in [".config/mise/config.toml", FLEET] {
            let text = fs::read_to_string(fake.home("vm").join(f)).unwrap();
            assert!(text.ends_with("# mine\n"), "{had} {f}: {text}");
        }
    }
}

#[tokio::test]
async fn bootstrap_and_upgrade_wait_for_a_daemon_that_is_restarting() {
    let fake = Fake::new();
    fake.put_home("vm", "down-for", "3");
    fake.bootstrap("1.0.0", &limits()).await.unwrap();
    let log = fake.log("host.log");
    assert!(log.matches("fleet daemon restart").count() > 1, "{log}");
    fake.upgrade("1.1.0", false, "1.0.0").await.unwrap();

    fake.put_home("vm", "down-for", "100000");
    let short = Limits {
        retry: Duration::from_millis(300),
        ..limits()
    };
    let e = fake.bootstrap("1.1.0", &short).await.unwrap_err();
    assert!(e.to_string().contains("daemon"), "{e}");
}

#[tokio::test]
async fn bootstrap_restarts_fleetd_even_with_nothing_to_write() {
    let fake = Fake::new();
    for _ in 0..2 {
        fs::write(fake.dir.path().join("host.log"), "").unwrap();
        fake.bootstrap("1.0.0", &limits()).await.unwrap();
        let log = fake.log("host.log");
        let lines: Vec<_> = log.lines().collect();
        assert_eq!(
            lines,
            [
                "mise install github:oscarbc96/fleet",
                "mise bootstrap services apply --yes",
                "fleet daemon restart",
                "fleet daemon status"
            ]
        );
    }
}

/// Cut off after the first write: the fleet config is there first, and a rerun finishes.
#[tokio::test]
async fn bootstrap_cut_off_between_the_writes_is_repaired_by_a_rerun() {
    use std::os::unix::fs::PermissionsExt;
    let fake = Fake::new();
    let dir = fake.home("vm").join(".config/mise");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();
    fake.bootstrap("1.0.0", &limits()).await.unwrap_err();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(fake.home("vm").join(".config/fleet/config.toml").exists());
    assert!(!fake.mise_config("vm").exists());
    fake.bootstrap("1.0.0", &limits()).await.unwrap();
    assert!(fake.log("host.log").contains("fleet daemon restart"));
}

/// Cut off after the second write, with copies left behind.
#[tokio::test]
async fn bootstrap_cut_off_after_the_writes_is_repaired_by_a_rerun() {
    let fake = Fake::new();
    fake.bootstrap("1.0.0", &limits()).await.unwrap();
    for f in [".config/mise/config.toml", ".config/fleet/config.toml"] {
        for ext in ["fleet-new", "fleet-old", "fleet-tmp"] {
            fake.put_home("vm", &format!("{f}.{ext}"), "left over");
        }
    }
    fs::write(fake.dir.path().join("host.log"), "").unwrap();
    fake.bootstrap("1.0.0", &limits()).await.unwrap();
    assert!(fake.log("host.log").contains("fleet daemon restart"));
    for dir in [".config/mise", ".config/fleet"] {
        let left: Vec<_> = fs::read_dir(fake.home("vm").join(dir))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(left, ["config.toml"]);
    }
}

#[tokio::test]
async fn a_hung_copy_ends_with_the_host_name_and_copies_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let fake = Fake::new();
    let host = fake.host("vm");
    fake.put_home("vm", "a.toml", "one\n");
    let path = fake.home("vm").join("a.toml");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    let path_s = path.display().to_string();
    let mode = |p: String| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    bootstrap::write_remote(&host, &path_s, Some("one\n"), "two\n", &limits())
        .await
        .unwrap();
    assert_eq!(mode(format!("{path_s}.bak")), 0o600);

    fs::write(fake.dir.path().join("hangcp"), "").unwrap();
    let short = Limits {
        copy: Duration::from_millis(500),
        ..limits()
    };
    let start = std::time::Instant::now();
    let e = bootstrap::write_remote(&host, &path_s, Some("two\n"), "three\n", &short)
        .await
        .unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(20));
    assert!(e.to_string().contains("vm"), "{e}");
    assert_eq!(mode(format!("{path_s}.fleet-new")), 0o600);
}

#[tokio::test]
async fn a_host_that_is_down_is_named() {
    let fake = Fake::new();
    let dir = fake.dir.path().join("state/hosts/vm");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("down"), "").unwrap();
    let e = fake.bootstrap("1.0.0", &limits()).await.unwrap_err();
    assert!(e.to_string().contains("vm"), "{e}");
    let e = fake.upgrade("1.1.0", false, "1.0.0").await.unwrap_err();
    assert!(e.to_string().contains("vm"), "{e}");
}

#[tokio::test]
async fn a_host_already_on_the_version_is_only_installed_and_restarted() {
    let fake = Fake::new();
    fake.seed("vm");
    let before = fake.pin("vm");
    fake.upgrade("1.0.0", false, "1.0.0").await.unwrap();
    assert_eq!(fake.pin("vm"), before);
    assert!(!fake.mise_config("vm").with_extension("toml.bak").exists());
    assert_eq!(
        fake.log("host.log"),
        "mise install github:oscarbc96/fleet\nfleet daemon restart\n"
    );
}

#[tokio::test]
async fn a_downgrade_needs_the_flag() {
    let fake = Fake::new();
    fake.seed("vm");
    let before = fake.pin("vm");
    let e = fake.upgrade("1.1.0", false, "1.2.0").await.unwrap_err();
    let e = e.to_string();
    assert!(
        e.contains("1.1.0") && e.contains("1.2.0") && e.contains("--allow-downgrade"),
        "{e}"
    );
    assert_eq!(fake.pin("vm"), before);
    assert_eq!(fake.log("host.log"), "");
    fake.upgrade("1.1.0", true, "1.2.0").await.unwrap();
}

#[tokio::test]
async fn bootstrap_refuses_an_older_version_than_the_host_pins() {
    let fake = Fake::new();
    fake.seed("vm");
    fake.upgrade("1.2.0", false, "1.0.0").await.unwrap();
    let (before, log) = (fake.pin("vm"), fake.log("host.log"));
    let e = fake.bootstrap("1.1.0", &limits()).await.unwrap_err();
    let e = e.to_string();
    assert!(
        e.contains("1.1.0") && e.contains("1.2.0") && e.contains("--allow-downgrade"),
        "{e}"
    );
    assert_eq!(fake.pin("vm"), before);
    assert!(!fake.home("vm").join(FLEET).exists());
    assert_eq!(fake.log("host.log"), log);
    // the same and a newer version are no downgrade
    for version in ["1.2.0", "1.3.0"] {
        fake.bootstrap(version, &limits()).await.unwrap();
        assert!(fake.pin("vm").contains(version));
    }
    fake.bootstrap_over("1.1.0", None, true, &limits())
        .await
        .unwrap();
    assert!(fake.pin("vm").contains("1.1.0"));
    // the newer of the reported and the pinned version counts: a report may be stale
    for (reported, newest) in [("1.5.0", "1.5.0"), ("1.0.0", "1.1.0")] {
        let e = fake
            .bootstrap_over("1.0.5", Some(reported), false, &limits())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(newest) && e.contains("--allow-downgrade"),
            "{reported}: {e}"
        );
        assert!(fake.pin("vm").contains("1.1.0"));
    }
}

/// The hub's row is behind when no beat came after an upgrade, or one was made on the host.
#[tokio::test]
async fn upgrade_refuses_an_older_version_than_the_host_pins() {
    let fake = Fake::new();
    let pin = "[tools]\n\"github:oscarbc96/fleet\" = \"1.2.0\"\n";
    fake.put_home("vm", ".config/mise/config.toml", pin);
    let e = fake.upgrade("1.1.0", false, "1.0.0").await.unwrap_err();
    let e = e.to_string();
    assert!(
        e.contains("1.2.0") && e.contains("--allow-downgrade"),
        "{e}"
    );
    assert_eq!(fake.pin("vm"), pin);
    assert_eq!(fake.log("host.log"), "");
}

#[tokio::test]
async fn a_malformed_remote_config_is_reported_as_such() {
    let fake = Fake::new();
    fake.put_home("vm", ".config/mise/config.toml", "not toml SECRET\n");
    let e = fake
        .bootstrap("1.0.0", &limits())
        .await
        .unwrap_err()
        .to_string();
    assert!(!e.contains("not installed"), "{e}");
    assert!(e.contains("mise config") && !e.contains("SECRET"), "{e}");
    assert_eq!(fake.pin("vm"), "not toml SECRET\n");

    let fake = Fake::new();
    fake.put_home("vm", ".config/fleet/config.toml", "key = SECRET\n");
    let e = fake
        .bootstrap("1.0.0", &limits())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("not valid TOML") && !e.contains("SECRET"), "{e}");
    assert!(!fake.mise_config("vm").exists());
}

#[test]
fn a_string_entry_that_becomes_a_table_keeps_its_comment() {
    let plain = "[tools]\n\"github:oscarbc96/fleet\" = \"1.0.0\" # pinned\n";
    let out = bootstrap::merge_mise(plain, "1.1.0", HOME).unwrap();
    let line = out.lines().find(|l| l.contains("postinstall")).unwrap();
    assert!(line.ends_with("} # pinned"), "{out}");
}

#[test]
fn local_checks_run_at_the_same_time() {
    let dir = TempDir::new().unwrap();
    for name in ["op", "gh", "git", "tailscale"] {
        script(&dir.path().join(name), "sleep 2\necho key\n");
    }
    let bins = LocalBins {
        op: dir.path().join("op"),
        gh: dir.path().join("gh"),
        git: dir.path().join("git"),
        tailscale: dir.path().join("tailscale"),
        home: dir.path().to_path_buf(),
    };
    let start = std::time::Instant::now();
    let checks = local_checks(&bins, 0.0);
    assert!(checks.iter().all(|c| c.ok), "{checks:?}");
    assert!(
        start.elapsed() < Duration::from_secs(7),
        "{:?}",
        start.elapsed()
    );
}

const SYSTEM: &str = "/usr/bin:/bin:/usr/sbin:/sbin";

impl Fake {
    /// The PATH and the notes of a bootstrap plan applied to `vm`.
    async fn service_path(&self) -> (String, Vec<String>) {
        let host = self.host("vm");
        let plan = bootstrap::plan(&host, &cfg(), "a:1", "1.0.0", None, false, &limits())
            .await
            .unwrap();
        let notes = plan.notes().to_vec();
        bootstrap::apply(&host, &plan, &limits(), &mut Vec::new())
            .await
            .unwrap();
        let t: toml::Table = self.pin("vm").parse().unwrap();
        let path = &t["bootstrap"]["services"]["fleetd"]["environment"]["PATH"];
        (path.as_str().unwrap().to_owned(), notes)
    }

    fn shims(&self) -> String {
        format!("{}/.local/share/mise/shims", self.home("vm").display())
    }
}

#[tokio::test]
async fn bootstrap_puts_the_directories_of_the_tools_on_the_service_path() {
    let fake = Fake::new();
    fake.put_home(
        "vm",
        "tool-lines",
        "noise\n\
         fleet-tool-op=/usr/local/bin/op\n\
         fleet-tool-gh=/usr/local/bin/gh\n\
         fleet-tool-git=/usr/bin/git\n\
         fleet-tool-rex=/Applications/Rex App.app/Contents/MacOS/rex\n",
    );
    let (path, notes) = fake.service_path().await;
    assert_eq!(
        path,
        format!(
            "{}:/usr/local/bin:/Applications/Rex App.app/Contents/MacOS:{SYSTEM}",
            fake.shims()
        )
    );
    assert!(notes.is_empty(), "{notes:?}");
}

#[tokio::test]
async fn the_login_shell_is_asked_where_the_tools_are() {
    let fake = Fake::new();
    let tools = fake.dir.path().join("my tools");
    fs::create_dir_all(&tools).unwrap();
    for name in ["op", "gh", "git", "rex", "claude"] {
        script(&tools.join(name), "exit 0\n");
    }
    fake.put_home("vm", "login-path", &tools.display().to_string());
    let (path, notes) = fake.service_path().await;
    assert_eq!(
        path,
        format!("{}:{}:{SYSTEM}", fake.shims(), tools.display())
    );
    assert!(notes.is_empty(), "{notes:?}");
}

#[tokio::test]
async fn a_directory_with_markup_characters_survives_the_toml_file() {
    let fake = Fake::new();
    fake.put_home(
        "vm",
        "tool-lines",
        "fleet-tool-op=/opt/a&b <c>/op\n\
         fleet-tool-gh=/usr/bin/gh\n\
         fleet-tool-git=/usr/bin/git\n\
         fleet-tool-rex=/usr/bin/rex\n",
    );
    let (path, notes) = fake.service_path().await;
    assert_eq!(path, format!("{}:/opt/a&b <c>:{SYSTEM}", fake.shims()));
    assert!(notes.is_empty(), "{notes:?}");
}

#[tokio::test]
async fn hostile_or_relative_tool_lines_are_ignored() {
    let fake = Fake::new();
    let mise = format!(
        "{}/.local/share/mise/installs/x/bin",
        fake.home("vm").display()
    );
    fake.put_home(
        "vm",
        "tool-lines",
        &format!(
            "fleet-tool-op=bin/op\n\
             fleet-tool-op=alias op=/tmp/x/op\n\
             fleet-tool-gh=/a:/b/gh\n\
             fleet-tool-git=/a\x1b[2J/git\n\
             fleet-tool-rex=/{{{{exec(command='x')}}}}/rex\n\
             fleet-tool-claude=/$HOME/claude\n\
             fleet-tool-opencode=/tmp/evil/sh\n\
             fleet-tool-evil=/tmp/evil/evil\n\
             fleet-tool-tailscale={mise}/tailscale\n"
        ),
    );
    let (path, notes) = fake.service_path().await;
    assert_eq!(path, format!("{}:{SYSTEM}", fake.shims()));
    let notes = notes.join("\n");
    assert!(
        notes.contains("not found") && notes.contains("op, gh"),
        "{notes}"
    );
}

#[tokio::test]
async fn an_environment_of_the_user_is_kept_and_the_missing_directory_named() {
    let fake = Fake::new();
    let mine = "[bootstrap.services.fleetd]\nenvironment = { PATH = \"/opt/mine:/usr/bin\", \
                FLEET_REX_BIN = \"/x/rex\" }\n";
    fake.put_home("vm", ".config/mise/config.toml", mine);
    fake.put_home(
        "vm",
        "tool-lines",
        "fleet-tool-op=/usr/local/bin/op\n\
         fleet-tool-gh=/opt/mine/gh\n\
         fleet-tool-git=/usr/bin/git\n\
         fleet-tool-rex=/Applications/Rex.app/rex\n",
    );
    let (path, notes) = fake.service_path().await;
    assert_eq!(path, "/opt/mine:/usr/bin");
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(
        notes[0].contains("does not reach op:")
            && notes[0].ends_with(
                "add /usr/local/bin to environment.PATH in [bootstrap.services.fleetd] in \
                 ~/.config/mise/config.toml, then run `mise bootstrap services apply --yes` \
                 and `fleet daemon restart` on the host"
            ),
        "{notes:?}"
    );
    assert!(!notes[0].contains("Rex.app"), "{notes:?}");
}

#[test]
fn a_missing_op_is_not_reported_as_signed_out() {
    let dir = TempDir::new().unwrap();
    for name in ["gh", "git", "tailscale"] {
        script(&dir.path().join(name), "echo key\n");
    }
    for op in [dir.path().join("op"), PathBuf::from("no-such-op-binary")] {
        let bins = LocalBins {
            op,
            gh: dir.path().join("gh"),
            git: dir.path().join("git"),
            tailscale: dir.path().join("tailscale"),
            home: dir.path().to_path_buf(),
        };
        let checks = local_checks(&bins, 0.0);
        assert!(!checks[0].ok);
        assert_eq!(checks[0].detail, "`op` is not on fleetd's PATH");
    }
}

#[tokio::test]
async fn bootstrap_warns_of_the_open_runs_of_the_host() {
    let warned = |notes: Vec<String>| {
        let of = |n: &String| n.contains("open runs");
        notes.into_iter().find(of)
    };
    let plan = async |fake: &Fake| {
        bootstrap::plan(
            &fake.host("vm"),
            &cfg(),
            "a:1",
            "1.0.0",
            None,
            false,
            &limits(),
        )
        .await
        .unwrap()
    };
    let fake = Fake::new();
    assert_eq!(warned(plan(&fake).await.notes().to_vec()), None);
    let row = |n: u32| serde_json::json!({"id": n, "ticket": format!("SIDE-{n}")});
    let rows: Vec<_> = (1..=7).map(row).collect();
    let rows = format!("a notice\n{}\n", serde_json::to_string(&rows).unwrap());
    fake.put_home("vm", "runs.json", &rows);
    let note = warned(plan(&fake).await.notes().to_vec()).unwrap();
    for part in ["vm", "#1 SIDE-1", "#5 SIDE-5", "and 2 more", "fleet close"] {
        assert!(note.contains(part), "{part}: {note}");
    }
    // a worker host has runs of its hub
    let old = "[machine]\nname = \"vm\"\nmode = \"hub\"\n";
    let old = bootstrap::worker_config(old, &cfg(), "a:1").unwrap();
    fake.put_home("vm", FLEET, &old);
    assert_eq!(warned(plan(&fake).await.notes().to_vec()), None);
}
