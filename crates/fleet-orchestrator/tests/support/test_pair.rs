//! Two real `fleetd` processes, a hub (`mac`) and a worker host (`vm`), over a loopback link.
//!
//! Each side has its own home, state and config, fake Rex, fake `op` and fake `tailscale`. The
//! hub's probe of the host goes through fake Rex to a fake `fleet` that asks the real `fleet` for
//! the status of the vm's daemon, so it fails exactly when that daemon is gone.

use std::net::TcpListener;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::{Fleetd, TestEnv, script};

pub const KEY_A: &str = "pair-test-key-alpha-7Qm2vXc9Lr4TnB8sHw1EjD6kPz3yGf5a";
pub const KEY_B: &str = "pair-test-key-bravo-4Hk8sNd3Wq7ZpC2mVx9BtR5gJy1uLf6e";
/// A key the hub never has.
pub const KEY_WRONG: &str = "pair-test-key-wrong-9Zt5bMe2Kc8RvD4nQx7GhS3pWl6jAy1u";

const HUB_KEY: &str = "op://fleet/vm/key";
const HUB_KEY_NEXT: &str = "op://fleet/vm/next";
const VM_KEY: &str = "op://fleet/link/key";

/// Link timers are multiplied by this: beat 1.5 s, up while younger than 4.5 s, down from 12 s.
const TIMERS: &str = "0.1";
const LIMIT: Duration = Duration::from_secs(60);

/// Poll `done` until it is true.
pub fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

pub fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

pub struct TestPair {
    // the daemons are declared first: they are killed before their dirs are removed
    hub_daemon: Option<Fleetd>,
    vm_daemon: Option<Fleetd>,
    pub hub: TestEnv,
    pub vm: TestEnv,
    pub port: u16,
}

impl TestPair {
    /// Both sides configured, neither started. The vm holds [`KEY_A`], as does the hub.
    pub fn new() -> TestPair {
        // picked while free and released at once: nothing holds it until the hub binds it
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("free port")
            .local_addr()
            .expect("addr")
            .port();
        let pair = TestPair {
            hub_daemon: None,
            vm_daemon: None,
            hub: TestEnv::new(),
            vm: TestEnv::new(),
            port,
        };
        for env in [&pair.hub, &pair.vm] {
            for d in ["home", "state", "config", "rexdir", "bin"] {
                std::fs::create_dir_all(env.temp.path().join(d)).expect("pair dir");
            }
        }
        let hub = pair.hub.temp.path();
        let vm = pair.vm.temp.path();
        std::fs::write(
            hub.join("tailscale/whois.json"),
            whois("vm.example.ts.net."),
        )
        .expect("whois");
        std::fs::write(vm.join("tailscale/ip"), "100.64.0.2\n").expect("vm ip");
        // the host side of the hub's Rex probe
        script(&hub.join("bin/fleet"), &pair.probed_fleet());
        script(
            &hub.join("bin/mise"),
            "[ \"$1\" = exec ] || exit 0\nshift\n[ \"$1\" = -- ] && shift\nexec \"$@\"\n",
        );
        script(&hub.join("bin/gh"), "exit 1\n");
        script(&vm.join("bin/gh"), "exit 1\n");
        pair.hub_config(HUB_KEY, Some(HUB_KEY_NEXT));
        pair.hub_item(HUB_KEY, KEY_A);
        pair.hub_item(HUB_KEY_NEXT, KEY_B);
        pair.vm_config();
        pair.vm_key(KEY_A);
        // the vm's `op vault list` answers: placement wants a host whose `op` is unlocked
        std::fs::write(vm.join("op/items/list"), "vault").expect("unlocked");
        pair
    }

    /// `fleet daemon status` against the vm, unless the hub's `probe-off` file exists.
    fn probed_fleet(&self) -> String {
        let off = self.hub.temp.path().join("probe-off");
        let mut body = format!("[ -e '{}' ] && exit 1\nexec env", off.display());
        for (k, v) in self.vm.env_vars() {
            body.push_str(&format!(" '{k}={v}'"));
        }
        body.push_str(&format!(" '{}' \"$@\"\n", env!("CARGO_BIN_EXE_fleet")));
        body
    }

    fn write_config(env: &TestEnv, rest: &str) {
        let base = "rex_session = \"S-test\"\n\n[capacity]\nreserve_gb = 0.1\n\
                    per_worker_gb = 0.1\nlight_worker_gb = 0.1\nmax_load_ratio = 1000.0\n\
                    min_disk_gb = 0.01\nlight_min_free_gb = 0.1\nhard_max = 4\n\n\
                    [janitor]\nfree_gb_min = 0.01\n\n[timers]\ntick = \"1h\"\n\n";
        std::fs::write(
            env.temp.path().join("config/config.toml"),
            format!("{base}{rest}"),
        )
        .expect("config");
    }

    /// The hub's config; a running hub reads it when it is started again.
    pub fn hub_config(&self, key_ref: &str, key_ref_next: Option<&str>) {
        let next = key_ref_next
            .map(|r| format!("key_ref_next = \"{r}\"\n"))
            .unwrap_or_default();
        Self::write_config(
            &self.hub,
            &format!(
                "[machine]\nname = \"mac\"\nmode = \"hub\"\n\n[hub]\nrole = \"coordinator\"\n\
                 bind = \"127.0.0.1\"\nport = {}\n\n[[hosts]]\nname = \"vm\"\nrex = \"vmrex\"\n\
                 role = \"worker\"\ntailnet = \"vm.example.ts.net\"\nkey_ref = \"{key_ref}\"\n\
                 accept = [\"*\"]\n{next}",
                self.port
            ),
        );
    }

    /// Only [`KEY_B`] from now on.
    pub fn promote_next_key(&self) {
        self.hub_config(HUB_KEY_NEXT, None);
    }

    /// The vm accepts `side-*` only, and clones what it accepts under its own `work` dir.
    fn vm_config(&self) {
        let root = self.vm.temp.path().join("work");
        Self::write_config(
            &self.vm,
            &format!(
                "[machine]\nname = \"vm\"\nmode = \"hub\"\n\n[hub]\nrole = \"worker\"\n\
                 addr = \"127.0.0.1:{}\"\nkey_ref = \"{VM_KEY}\"\n\
                 accept = [\"side-*\"]\nroot = \"{}\"\n",
                self.port,
                root.display()
            ),
        );
    }

    fn item(env: &TestEnv, reference: &str, value: &str) {
        let name = reference.replace('/', "_");
        std::fs::write(env.temp.path().join("op/items").join(name), value).expect("op item");
    }

    fn hub_item(&self, reference: &str, value: &str) {
        Self::item(&self.hub, reference, value);
    }

    /// What the vm's `op` answers for its key; read by the daemon when it first dials.
    pub fn vm_key(&self, value: &str) {
        Self::item(&self.vm, VM_KEY, value);
    }

    /// The node name the hub's `tailscale whois` gives for any peer; read on every handshake.
    pub fn peer_is(&self, node: &str) {
        std::fs::write(
            self.hub.temp.path().join("tailscale/whois.json"),
            whois(node),
        )
        .expect("whois");
    }

    /// What one side's daemon and CLI get on top of [`TestEnv::env_vars`].
    pub fn extra(env: &TestEnv) -> Vec<(String, String)> {
        let t = env.temp.path();
        let at = |p: &str| t.join(p).display().to_string();
        let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
        vec![
            (
                "PATH".into(),
                format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", at("bin")),
            ),
            ("FLEET_REX_BIN".into(), format!("{fixtures}/fake-rex")),
            ("FAKE_REX_DIR".into(), at("rexdir")),
            ("FLEET_GH_BIN".into(), at("bin/gh")),
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            ("FLEET_TEST_LINK_LOOPBACK".into(), "1".into()),
            ("FLEET_TEST_LINK_TIMERS".into(), TIMERS.into()),
            // one host sample when the daemon starts, then none while a test runs
            ("FLEET_TEST_HOST_SAMPLE_MS".into(), "3600000".into()),
        ]
    }

    fn start(env: &TestEnv, more: &[(&str, &str)]) -> Fleetd {
        let mut cmd = env.fleetd_command();
        cmd.envs(Self::extra(env));
        cmd.envs(more.iter().copied());
        // a pipe nobody reads could fill and block the daemon
        let stderr = std::fs::File::options()
            .create(true)
            .append(true)
            .open(env.temp.path().join("state/fleetd.stderr"))
            .expect("stderr file");
        cmd.stderr(Stdio::from(stderr));
        let child = cmd.spawn().expect("spawn fleetd");
        let socket = env.socket_path();
        // the guard first: a fleetd that never answers is still killed
        let mut d = Fleetd { child, socket };
        super::wait_ready(&mut d.child, &d.socket, LIMIT);
        d
    }

    pub fn start_hub(&mut self) {
        assert!(self.hub_daemon.is_none(), "the hub runs");
        self.hub_daemon = Some(Self::start(&self.hub, &[]));
    }

    pub fn start_vm(&mut self) {
        self.start_vm_with(&[]);
    }

    pub fn start_vm_with(&mut self, more: &[(&str, &str)]) {
        assert!(self.vm_daemon.is_none(), "the vm runs");
        self.vm_daemon = Some(Self::start(&self.vm, more));
    }

    pub fn stop_hub(&mut self) {
        self.hub_daemon.take().expect("the hub runs").stop();
    }

    pub fn kill_hub(&mut self) {
        self.hub_daemon.take().expect("the hub runs").kill9();
    }

    pub fn kill_vm(&mut self) {
        self.vm_daemon.take().expect("the vm runs").kill9();
    }

    /// `fleet args` on the hub.
    pub fn hub_cli(&self, args: &[&str]) -> std::process::Output {
        self.hub_cli_in(self.hub.temp.path(), args)
    }

    /// `fleet args` on the hub, run from `cwd`.
    pub fn hub_cli_in(&self, cwd: &Path, args: &[&str]) -> std::process::Output {
        let mut c = self.hub.fleet(args);
        c.current_dir(cwd);
        for (k, v) in Self::extra(&self.hub) {
            c.env(k, v);
        }
        c.output().expect("run fleet")
    }

    /// Stdout of `fleet args` on the hub, tried until it succeeds: the CLI gives a daemon 2 s to
    /// answer, which a loaded machine can miss. Only for commands that may run twice.
    pub fn hub_ok(&self, args: &[&str]) -> String {
        let deadline = Instant::now() + LIMIT;
        loop {
            let o = self.hub_cli(args);
            if o.status.success() {
                return String::from_utf8_lossy(&o.stdout).into_owned();
            }
            let err = String::from_utf8_lossy(&o.stderr);
            assert!(Instant::now() < deadline, "fleet {args:?} failed: {err}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The vm's row of `fleet hosts ls --json` on the hub.
    pub fn vm_row(&self) -> Value {
        let v: Value =
            serde_json::from_str(&self.hub_ok(&["hosts", "ls", "--json"])).expect("hosts json");
        v.as_array()
            .expect("array")
            .iter()
            .find(|h| h["name"] == "vm")
            .cloned()
            .expect("the vm row")
    }

    pub fn wait_vm(&self, state: &str) {
        wait_for(&format!("vm {state}"), || self.vm_row()["state"] == state);
    }

    /// The hub's daemon log.
    pub fn hub_log(&self) -> String {
        read(&self.hub.temp.path().join("state/fleetd.log"))
    }

    /// Lines of the hub's log that refuse a handshake for `reason` (empty: any reason).
    pub fn refusals(&self, reason: &str) -> usize {
        self.hub_log()
            .lines()
            .filter(|l| l.contains("link handshake refused") && l.contains(reason))
            .count()
    }
}

fn whois(node: &str) -> String {
    serde_json::json!({"Node": {"Name": node}}).to_string()
}
