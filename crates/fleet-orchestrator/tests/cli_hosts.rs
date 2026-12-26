//! `fleet hosts` against a fake Rex host with its own temp home.

mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{HostRow, Store};
use support::{TestEnv, script};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const NODE: &str = "vm.example.ts.net";

struct Fx {
    env: TestEnv,
    bin: PathBuf,
}

impl Fx {
    fn new() -> Fx {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let bin = t.join("fakebin");
        for d in ["fakebin", "config", "hosttmp", "rexstate"] {
            fs::create_dir_all(t.join(d)).unwrap();
        }
        fs::write(t.join("tailscale/ip"), "100.101.102.103\n").unwrap();
        let log = t.join("host.log");
        support::host_tools(&bin, &log);
        script(
            &bin.join("op"),
            &format!(
                "/usr/bin/perl -e 'syswrite STDOUT, \"@ARGV\\n\"' -- op \"$*\" >> '{}'\n",
                log.display()
            ),
        );
        Fx { env, bin }
    }

    fn path(&self, p: &str) -> PathBuf {
        self.env.temp.path().join(p)
    }

    fn standalone(&self) {
        let tmp = self.path("hosttmp");
        fs::write(
            self.path("config/config.toml"),
            format!(
                "[[hosts]]\nname = \"box\"\nrex = \"box\"\nslots = 2\ntmp = \"{}\"\n",
                tmp.display()
            ),
        )
        .unwrap();
    }

    fn hub(&self) {
        let tmp = self.path("hosttmp");
        let worker = |name: &str| {
            format!(
                "[[hosts]]\nname = \"{name}\"\nrex = \"{name}\"\nrole = \"worker\"\n\
                 key_ref = \"op://vault/{name}/key\"\ntailnet = \"{NODE}\"\n\
                 accept = [\"side-app\"]\ntmp = \"{}\"\n",
                tmp.display()
            )
        };
        fs::write(
            self.path("config/config.toml"),
            format!(
                "[machine]\nname = \"mac\"\nmode = \"hub\"\n[hub]\nrole = \"coordinator\"\n{}{}\
                 [[hosts]]\nname = \"box\"\nrex = \"box\"\ntmp = \"{}\"\n",
                worker("vm"),
                worker("vm2"),
                tmp.display()
            ),
        )
        .unwrap();
    }

    fn rex_env(&self) -> Vec<(String, String)> {
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex");
        vec![
            ("FLEET_REX_BIN".into(), fake.display().to_string()),
            (
                "FAKE_REX_DIR".into(),
                self.path("rexstate").display().to_string(),
            ),
            (
                "PATH".into(),
                format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", self.bin.display()),
            ),
        ]
    }

    fn run(&self, args: &[&str]) -> Output {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear()
            .args(args)
            .current_dir(self.env.temp.path())
            .stdin(Stdio::null());
        c.envs(self.env.env_vars()).envs(self.rex_env());
        c.output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(out.status.success(), "{args:?}: {}", text(&out));
        text(&out)
    }

    fn fleetd(&self) -> support::Fleetd {
        let mut c = self.env.fleetd_command();
        c.envs(self.rex_env());
        let child = c.spawn().unwrap();
        let socket = self.env.socket_path();
        let mut daemon = support::Fleetd { child, socket };
        let wait = support::WAIT;
        support::wait_ready(&mut daemon.child, &daemon.socket, wait);
        daemon
    }

    /// The Rex state of one host of the fake.
    fn rex_host(&self, rex: &str) -> PathBuf {
        let dir = self.path("rexstate/hosts").join(rex);
        fs::create_dir_all(dir.join("sessions")).unwrap();
        dir
    }
    fn session(&self, rex: &str) {
        fs::write(self.rex_host(rex).join("sessions/fleet"), "").unwrap();
    }
    fn rex_log(&self) -> String {
        fs::read_to_string(self.path("rexstate/calls.log")).unwrap_or_default()
    }
    fn home(&self) -> PathBuf {
        self.path("rexstate/hosts/vm/home")
    }
    fn read_home(&self, p: &str) -> String {
        fs::read_to_string(self.home().join(p)).unwrap_or_default()
    }
    fn host_log(&self) -> String {
        fs::read_to_string(self.path("host.log")).unwrap_or_default()
    }
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

const MISE: &str = ".config/mise/config.toml";
const FLEET: &str = ".config/fleet/config.toml";

#[test]
fn ls_in_standalone_lists_exec_hosts() {
    let fx = Fx::new();
    fx.standalone();
    let out = fx.ok(&["hosts", "ls"]);
    assert!(out.contains("box") && out.contains("exec"), "{out}");
    let json: serde_json::Value = serde_json::from_str(&fx.ok(&["hosts", "ls", "--json"])).unwrap();
    assert_eq!(json[0]["name"], "box");
    assert_eq!(json[0]["role"], "exec");
}

#[test]
fn ls_table_and_json_and_drain_undrain() {
    let fx = Fx::new();
    fx.hub();
    let _d = fx.fleetd();
    let out = fx.ok(&["hosts", "ls"]);
    for word in [
        "NAME", "ROLE", "STATE", "RUNS", "FREE", "OP", "VERSION", "BEAT", "vm", "vm2", "box",
    ] {
        assert!(out.contains(word), "{word}: {out}");
    }
    fx.ok(&["hosts", "drain", "vm"]);
    let row = |out: &str, name: &str| {
        out.lines()
            .find(|l| l.split_whitespace().next() == Some(name))
            .unwrap()
            .to_owned()
    };
    let out = fx.ok(&["hosts", "ls"]);
    assert!(row(&out, "vm").contains("draining"), "{out}");
    assert!(!row(&out, "vm2").contains("draining"), "{out}");
    let json: serde_json::Value = serde_json::from_str(&fx.ok(&["hosts", "ls", "--json"])).unwrap();
    assert_eq!(json[0]["name"], "vm");
    assert_eq!(json[0]["draining"], true);
    fx.ok(&["hosts", "undrain", "vm"]);
    assert!(!row(&fx.ok(&["hosts", "ls"]), "vm").contains("draining"));
    for name in ["nope", "box"] {
        let out = fx.run(&["hosts", "drain", name]);
        assert!(!out.status.success());
        let t = text(&out);
        assert!(t.contains("vm, vm2"), "{t}");
    }
}

#[test]
fn bootstrap_writes_both_files_and_starts_service() {
    let fx = Fx::new();
    fx.hub();
    let out = fx.ok(&["hosts", "bootstrap", "vm", "--yes"]);
    let mise: toml::Table = fx.read_home(MISE).parse().unwrap();
    assert_eq!(
        mise["tools"]["github:oscarbc96/fleet"]["version"].as_str(),
        Some(VERSION)
    );
    let command = mise["bootstrap"]["services"]["fleetd"]["command"]
        .as_str()
        .unwrap();
    assert_eq!(
        command,
        format!("{}/.local/share/mise/shims/fleetd", fx.home().display())
    );
    let fleet: toml::Table = fx.read_home(FLEET).parse().unwrap();
    assert_eq!(fleet["machine"]["name"].as_str(), Some("vm"));
    assert_eq!(fleet["hub"]["addr"].as_str(), Some("100.101.102.103:7493"));
    assert_eq!(fleet["hub"]["key_ref"].as_str(), Some("op://vault/vm/key"));
    let log = fx.host_log();
    let at = |s: &str| log.find(s).unwrap_or_else(|| panic!("{s}: {log}"));
    assert!(at("mise install") < at("mise bootstrap services apply"));
    assert!(at("mise bootstrap services apply") < at("fleet daemon status"));
    // bootstrap_never_reads_key
    assert!(!log.contains("op "), "{log}");
    assert_eq!(
        fs::read_to_string(fx.path("op/calls.log")).unwrap_or_default(),
        ""
    );
    assert!(out.contains("op://vault/vm/key"), "{out}");
}

#[test]
fn bootstrap_without_yes_or_a_terminal_writes_nothing() {
    let fx = Fx::new();
    fx.hub();
    let out = fx.run(&["hosts", "bootstrap", "vm"]);
    assert!(!out.status.success());
    let t = text(&out);
    assert!(t.contains("+[machine]") && t.contains("--yes"), "{t}");
    assert_eq!(fx.read_home(MISE), "");
    assert_eq!(fx.read_home(FLEET), "");
    assert_eq!(fx.host_log(), "");
}

#[test]
fn bootstrap_twice_changes_nothing() {
    let fx = Fx::new();
    fx.hub();
    fx.ok(&["hosts", "bootstrap", "vm", "--yes"]);
    let before = (fx.read_home(MISE), fx.read_home(FLEET));
    // nothing to write still restarts fleetd, so it asks
    let out = fx.run(&["hosts", "bootstrap", "vm"]);
    assert!(!out.status.success());
    let t = text(&out);
    for word in ["no changes", "mise install", "restart fleetd", "--yes"] {
        assert!(t.contains(word), "{word}: {t}");
    }
    let out = fx.ok(&["hosts", "bootstrap", "vm", "--yes"]);
    assert!(out.contains("no changes"), "{out}");
    assert_eq!((fx.read_home(MISE), fx.read_home(FLEET)), before);
    assert_eq!(fx.read_home(&format!("{MISE}.bak")), "");
}

#[test]
fn bootstrap_keeps_other_mise_tools_and_comments() {
    let fx = Fx::new();
    fx.hub();
    let current = "# mine\n[tools]\nnode = \"22\" # pinned\n";
    fs::create_dir_all(fx.home().join(".config/mise")).unwrap();
    fs::write(fx.home().join(MISE), current).unwrap();
    let out = fx.ok(&["hosts", "bootstrap", "vm", "--yes"]);
    let mise = fx.read_home(MISE);
    assert!(
        mise.starts_with("# mine\n[tools]\nnode = \"22\" # pinned\n"),
        "{mise}"
    );
    assert_eq!(fx.read_home(&format!("{MISE}.bak")), current);
    // only changed lines are shown
    assert!(!out.contains("pinned"), "{out}");
}

#[test]
fn bootstrap_refuses_other_hub() {
    let fx = Fx::new();
    fx.hub();
    let current = "[hub]\nrole = \"worker\"\naddr = \"other.example.com:7493\"\n";
    fs::create_dir_all(fx.home().join(".config/fleet")).unwrap();
    fs::write(fx.home().join(FLEET), current).unwrap();
    let out = fx.run(&["hosts", "bootstrap", "vm", "--yes"]);
    assert!(!out.status.success());
    assert!(text(&out).contains("[hub]"), "{}", text(&out));
    assert_eq!(fx.read_home(FLEET), current);
    assert_eq!(fx.read_home(MISE), "");
    assert_eq!(fx.host_log(), "");
}

#[test]
fn upgrade_refuses_a_version_that_is_not_semver() {
    let fx = Fx::new();
    fx.hub();
    let out = fx.run(&["hosts", "upgrade", "vm", "--to", "1.0.0; id"]);
    assert!(!out.status.success());
    assert!(text(&out).contains("version"), "{}", text(&out));
    assert_eq!(
        fs::read_to_string(fx.path("rexstate/calls.log")).unwrap_or_default(),
        ""
    );
}

#[test]
fn doctor_runs_the_checks_over_rex() {
    let fx = Fx::new();
    fx.standalone();
    fx.session("box");
    let out = fx.run(&["hosts", "doctor", "box"]);
    let t = text(&out);
    assert!(t.contains("rex reachable"), "{t}");
    let t = text(&fx.run(&["hosts", "doctor", "nope"]));
    assert!(t.contains("box"), "{t}");
}

/// Write hosts and the version each one last reported into the hub database.
async fn seed_versions(fx: &Fx, hosts: &[(&str, &str)]) {
    let paths = fx.env.paths();
    fs::create_dir_all(paths.db_path.parent().unwrap()).unwrap();
    let store = TursoStore::open(
        &paths.db_path,
        std::sync::Arc::new(fleet_orchestrator::clock::SystemClock),
    )
    .await
    .unwrap();
    for (name, version) in hosts {
        store
            .upsert_host(&HostRow {
                name: (*name).into(),
                state: "up".into(),
                detail: None,
                version: Some((*version).into()),
                link_major: Some(1),
                link_minor: Some(0),
                last_beat: Some(1),
                op_state: None,
                beat: None,
                drain: false,
                down_since: None,
                strand_notified_at: None,
                updated_at: 1,
            })
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn doctor_flags_version_skew() {
    let fx = Fx::new();
    fx.hub();
    seed_versions(&fx, &[("vm", "0.0.1"), ("vm2", VERSION)]).await;
    let out = text(&fx.run(&["doctor"]));
    let skew: Vec<_> = out.lines().filter(|l| l.contains("0.0.1")).collect();
    assert_eq!(skew.len(), 1, "{out}");
    assert!(skew[0].contains("vm") && !skew[0].contains("vm2"), "{out}");
    assert!(skew[0].contains(VERSION), "{out}");
}

#[test]
fn upgrade_help_warns_about_downgrades() {
    let out = Fx::new().ok(&["hosts", "upgrade", "--help"]);
    assert!(out.contains("--allow-downgrade"), "{out}");
    assert!(out.contains("refuses a newer database"), "{out}");
}

#[test]
fn bootstrap_refuses_a_downgrade_without_the_flag() {
    let fx = Fx::new();
    fx.hub();
    let current = "[tools]\n\"github:oscarbc96/fleet\" = \"99.0.0\"\n";
    fs::create_dir_all(fx.home().join(".config/mise")).unwrap();
    fs::write(fx.home().join(MISE), current).unwrap();
    // --yes answers the question, it does not allow a downgrade
    let out = fx.run(&["hosts", "bootstrap", "vm", "--yes"]);
    let t = text(&out);
    assert!(!out.status.success(), "{t}");
    for word in ["99.0.0", VERSION, "--allow-downgrade"] {
        assert!(t.contains(word), "{word}: {t}");
    }
    assert_eq!(fx.read_home(MISE), current);
    assert_eq!(fx.read_home(FLEET), "");
    assert_eq!(fx.host_log(), "");
    fx.ok(&["hosts", "bootstrap", "vm", "--yes", "--allow-downgrade"]);
    let mise: toml::Table = fx.read_home(MISE).parse().unwrap();
    assert_eq!(
        mise["tools"]["github:oscarbc96/fleet"]["version"].as_str(),
        Some(VERSION)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_refuses_an_older_version_than_the_host_runs() {
    let fx = Fx::new();
    fx.hub();
    seed_versions(&fx, &[("vm", "99.0.0")]).await;
    let _d = fx.fleetd();
    let out = fx.run(&["hosts", "bootstrap", "vm", "--yes"]);
    let t = text(&out);
    assert!(!out.status.success(), "{t}");
    assert!(
        t.contains("99.0.0") && t.contains("--allow-downgrade"),
        "{t}"
    );
    assert_eq!(fx.read_home(MISE), "");
}

#[test]
fn bootstrap_help_warns_about_downgrades() {
    let out = Fx::new().ok(&["hosts", "bootstrap", "--help"]);
    assert!(out.contains("--allow-downgrade"), "{out}");
    assert!(out.contains("refuses a newer database"), "{out}");
}

#[test]
fn doctor_asks_fleetd_about_a_worker() {
    use fleet_orchestrator::rpc::client::Client;
    let fx = Fx::new();
    fx.hub();
    let _d = fx.fleetd();
    let mut client = Client::connect(&fx.env.paths()).unwrap();
    for (name, want) in [("vm", "vm"), ("nope", "nope")] {
        let e = client
            .call::<_, serde_json::Value>("hosts.doctor", &serde_json::json!({"name": name}))
            .unwrap_err();
        assert!(e.to_string().contains(want), "{e}");
        if name == "vm" {
            let away = fleet_orchestrator::protocol::ERR_HOST_AWAY;
            assert!(
                matches!(&e, fleet_orchestrator::rpc::client::ClientError::Rpc(r) if r.code == away),
                "{e}"
            );
        }
    }
    let t = text(&fx.run(&["hosts", "doctor", "vm"]));
    assert!(
        t.contains("as fleetd on vm sees it:") && t.contains("FAIL link"),
        "{t}"
    );
}

/// A fleet run with a short limit for the Rex checks of `hosts doctor`.
fn doctor_within(fx: &Fx, name: &str) -> (Output, std::time::Duration) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
    c.env_clear()
        .args(["hosts", "doctor", name])
        .current_dir(fx.env.temp.path())
        .stdin(Stdio::null());
    c.envs(fx.env.env_vars()).envs(fx.rex_env());
    c.env("FLEET_TEST_DOCTOR_LIMIT_MS", "1500");
    let start = std::time::Instant::now();
    let out = c.output().unwrap();
    (out, start.elapsed())
}

#[test]
fn doctor_gives_up_on_a_stalled_rex_and_still_asks_fleetd() {
    // the listing stalls, then only the command does
    for stall in ["stall", "stallrun"] {
        let fx = Fx::new();
        fx.hub();
        worker_answers(&fx);
        fx.session("vm");
        fs::write(fx.rex_host("vm").join(stall), "").unwrap();
        let (out, took) = doctor_within(&fx, "vm");
        let t = text(&out);
        assert!(took < std::time::Duration::from_secs(10), "{took:?}: {t}");
        assert!(t.contains("FAIL rex timeout"), "{stall}: {t}");
        let at = |s: &str| t.find(s).unwrap_or_else(|| panic!("{stall}: {s}: {t}"));
        assert!(at("FAIL rex timeout") < at("as fleetd on vm sees it:"));
        assert!(at("as fleetd on vm sees it:") < at("ok op signed in"));
        assert_eq!(out.status.code(), Some(1), "{t}");
    }
}

#[test]
fn doctor_prints_no_control_characters_from_the_host() {
    let fx = Fx::new();
    fx.standalone();
    fx.session("box");
    let version = "[ \"$1\" = exec ] && { shift 2; exec \"$@\"; }\n\
                   [ \"$1\" = --version ] && printf '\\033[31m2026.1.1\\007\\n'\nexit 0\n";
    let junk = "printf 'junk\\033]0;title\\007\\n'\n";
    for (mise, want) in [
        (version, "mise [31m2026.1.1"),
        (junk, "unexpected output: junk]0"),
    ] {
        script(&fx.bin.join("mise"), mise);
        let out = fx.run(&["hosts", "doctor", "box"]);
        let t = text(&out);
        assert!(t.contains(want), "{t:?}");
        assert!(!t.contains('\u{1b}') && !t.contains('\u{7}'), "{t:?}");
    }
}

#[test]
fn doctor_reports_a_missing_session_and_does_not_create_it() {
    let fx = Fx::new();
    fx.standalone();
    let out = fx.run(&["hosts", "doctor", "box"]);
    let t = text(&out);
    assert_eq!(out.status.code(), Some(1), "{t}");
    assert!(t.contains("FAIL rex no session fleet on box"), "{t}");
    assert!(t.contains("`fleet vm doctor --host box`"), "{t}");
    // `vm` refuses a host that the project's `requires` excludes
    assert!(
        t.contains("outside a project whose `requires` excludes box"),
        "{t}"
    );
    assert!(!fx.rex_log().contains(" new "), "{}", fx.rex_log());
    // the named command does create it
    fx.run(&["vm", "doctor", "--host", "box"]);
    assert!(fx.rex_host("box").join("sessions/fleet").exists());
}

#[test]
fn doctor_names_bootstrap_for_a_worker_without_a_session() {
    let fx = Fx::new();
    fx.hub();
    // no fleetd: its probe of a worker opens the session by itself
    let t = text(&fx.run(&["hosts", "doctor", "vm"]));
    assert!(t.contains("`fleet hosts bootstrap vm`"), "{t}");
    // the named command does create it
    fx.ok(&["hosts", "bootstrap", "vm", "--yes"]);
    assert!(fx.rex_host("vm").join("sessions/fleet").exists());
}

/// A fleetd that only answers: `hello`, and one worker check for `hosts.doctor`.
fn worker_answers(fx: &Fx) {
    use std::io::{BufRead, BufReader, Write};
    let socket = fx.env.socket_path();
    fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let mut out = stream.try_clone().unwrap();
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                let ask: serde_json::Value = serde_json::from_str(&line).unwrap();
                let result = match ask["method"].as_str() {
                    Some("hello") => serde_json::json!({
                        "daemon_version": VERSION,
                        "protocol": fleet_orchestrator::protocol::PROTOCOL_VERSION,
                        "pid": 1,
                        "socket": "",
                    }),
                    Some("hosts.doctor") => serde_json::json!(
                        [{"name": "op", "ok": true, "detail": "signed in"}]
                    ),
                    _ => serde_json::Value::Null,
                };
                let reply =
                    serde_json::json!({"jsonrpc": "2.0", "id": ask["id"], "result": result});
                writeln!(out, "{reply}").unwrap();
            }
        }
    });
}

#[test]
fn doctor_installs_nothing_on_the_host() {
    const OFF: &str = "MISE_EXEC_AUTO_INSTALL=0";
    let fx = Fx::new();
    fx.standalone();
    fx.session("box");
    fx.run(&["hosts", "doctor", "box"]);
    assert!(fx.rex_log().contains(OFF), "{}", fx.rex_log());
    for args in [
        &["vm", "doctor", "--host", "box"][..],
        &["vm", "run", "--host", "box", "-C", "/tmp", "--", "true"],
    ] {
        fs::write(fx.path("rexstate/calls.log"), "").unwrap();
        fx.run(args);
        let log = fx.rex_log();
        assert!(log.contains("mise exec"), "{args:?}: {log}");
        assert!(!log.contains(OFF), "{args:?}: {log}");
    }
}

#[test]
fn doctor_ends_when_a_helper_of_rex_ls_keeps_stdout_open() {
    let fx = Fx::new();
    fx.hub();
    worker_answers(&fx);
    fx.session("vm");
    fs::write(fx.rex_host("vm").join("lshold"), "").unwrap();
    let (out, took) = doctor_within(&fx, "vm");
    let t = text(&out);
    assert!(took < std::time::Duration::from_secs(10), "{took:?}: {t}");
    assert!(
        t.contains("as fleetd on vm sees it:") && t.contains("ok op signed in"),
        "{t}"
    );
}

/// Run `args` with a reader that takes stdout up to the line holding `until` and leaves.
fn leave_after(fx: &Fx, args: &[&str], until: &str) -> Output {
    use std::io::{BufRead, BufReader};
    let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
    c.env_clear()
        .args(args)
        .current_dir(fx.env.temp.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c.envs(fx.env.env_vars()).envs(fx.rex_env());
    let mut child = c.spawn().unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    while !line.contains(until) {
        line.clear();
        assert!(
            reader.read_line(&mut line).unwrap() > 0,
            "no {until:?} line"
        );
    }
    drop(reader);
    child.wait_with_output().unwrap()
}

#[test]
fn upgrade_with_a_reader_that_leaves_still_puts_the_pin_back() {
    let fx = Fx::new();
    fx.hub();
    let _d = fx.fleetd();
    let current = "[tools]\n\"github:oscarbc96/fleet\" = \"0.0.1\"\n";
    fs::create_dir_all(fx.home().join(".config/mise")).unwrap();
    fs::write(fx.home().join(MISE), current).unwrap();
    let args = ["hosts", "upgrade", "vm", "--to", "9.9.9"];
    let out = leave_after(&fx, &args, "upgrading to 9.9.9");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(fx.read_home(MISE), current, "{err}");
    assert!(err.contains("put back"), "{err}");
    assert_eq!(out.status.code(), Some(1), "{err}");
}

#[test]
fn bootstrap_with_a_reader_that_leaves_still_puts_the_files_back() {
    let fx = Fx::new();
    fx.hub();
    fs::create_dir_all(fx.home()).unwrap();
    fs::write(fx.home().join("install-fails"), "").unwrap();
    let args = ["hosts", "bootstrap", "vm", "--yes"];
    let out = leave_after(&fx, &args, "restart fleetd");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        (fx.read_home(MISE), fx.read_home(FLEET)),
        Default::default(),
        "{err}"
    );
    assert!(err.contains("put back"), "{err}");
    assert_eq!(out.status.code(), Some(1), "{err}");
}
