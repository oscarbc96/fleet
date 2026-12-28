use fleet_orchestrator::capacity::compute;
use fleet_orchestrator::config::{CapacityCfg, MaxWorkers, Requires};
use fleet_orchestrator::probe::{self, Pressure, SystemSample, Thermal};
use jiff::civil::date;
use jiff::tz::TimeZone;

fn cfg() -> CapacityCfg {
    CapacityCfg {
        reserve_gb: 3.0,
        per_worker_gb: 1.5,
        light_worker_gb: 0.5,
        max_load_ratio: 0.9,
        min_disk_gb: 25.0,
        hard_max: 10,
        light_min_free_gb: 2.0,
        light_max: 6,
        recent_spawn_secs: 180,
        park_idle_review: true,
    }
}

fn sample() -> SystemSample {
    SystemSample {
        free_gb: 10.0,
        load1: 2.0,
        ncpu: 8,
        disk_free_gb: 100.0,
        swap_used_gb: 0.0,
        pressure: Pressure::Normal,
        thermal: Thermal::Nominal,
        ..Default::default()
    }
}

fn at(h: i8, m: i8) -> jiff::ZonedDateTime {
    date(2026, 12, 19)
        .at(h, m, 0, 0)
        .to_zoned_datetime(TimeZone::UTC)
        .unwrap()
}

fn run_probe(
    name: &str,
    s: &SystemSample,
    req: &Requires,
    now: jiff::ZonedDateTime,
) -> Result<(), String> {
    let probes = probe::all();
    probes
        .iter()
        .find(|p| p.name() == name)
        .expect("probe")
        .check(s, req, now, 0)
}

#[test]
fn bash_parity_example() {
    let c = compute(&sample(), &cfg(), 1, 2, 1, 0);
    assert_eq!(c.slots, 3);
    assert_eq!(c.light_slots, 4);
    assert_eq!(c.limit, None);
}

#[test]
fn cpu_bound() {
    let mut s = sample();
    s.load1 = 7.5;
    let c = compute(&s, &cfg(), 0, 0, 0, 0);
    assert_eq!(c.slots, 0);
    assert_eq!(c.limit.as_deref(), Some("cpu load"));
}

#[test]
fn disk_floor() {
    let mut s = sample();
    s.disk_free_gb = 20.0;
    let c = compute(&s, &cfg(), 0, 0, 0, 0);
    assert_eq!(c.slots, 0);
    assert_eq!(c.light_slots, 0);
    assert_eq!(c.limit.as_deref(), Some("disk"));
}

#[test]
fn never_negative() {
    let mut s = sample();
    s.free_gb = 0.5;
    let c = compute(&s, &cfg(), 20, 20, 5, 5);
    assert_eq!((c.slots, c.light_slots), (0, 0));
    assert_eq!(c.limit.as_deref(), Some("memory"));
}

#[test]
fn hard_max_binds() {
    let c = compute(&sample(), &cfg(), 10, 0, 0, 0);
    assert_eq!(c.slots, 0);
    assert_eq!(c.limit.as_deref(), Some("hard_max"));
}

#[test]
fn window_crosses_midnight() {
    let req = Requires {
        window: Some("22:00-08:00".into()),
        ..Default::default()
    };
    let s = sample();
    assert!(run_probe("window", &s, &req, at(23, 30)).is_ok());
    assert!(run_probe("window", &s, &req, at(7, 59)).is_ok());
    assert!(run_probe("window", &s, &req, at(8, 0)).is_err());
    assert!(run_probe("window", &s, &req, at(12, 0)).is_err());
}

#[test]
fn window_same_day() {
    let req = Requires {
        window: Some("09:00-17:00".into()),
        ..Default::default()
    };
    assert!(run_probe("window", &sample(), &req, at(12, 0)).is_ok());
    assert!(run_probe("window", &sample(), &req, at(17, 0)).is_err());
}

#[test]
fn pressure_critical_refused() {
    let mut s = sample();
    s.pressure = Pressure::Critical;
    let req = Requires {
        memory_pressure_max: Some(Pressure::Warn),
        ..Default::default()
    };
    assert!(run_probe("pressure", &s, &req, at(12, 0)).is_err());
    s.pressure = Pressure::Warn;
    assert!(run_probe("pressure", &s, &req, at(12, 0)).is_ok());
}

#[test]
fn thermal_serious_refused() {
    let mut s = sample();
    s.thermal = Thermal::Serious;
    let req = Requires {
        thermal_max: Some(Thermal::Fair),
        ..Default::default()
    };
    assert!(run_probe("thermal", &s, &req, at(12, 0)).is_err());
}

#[test]
fn cpu_message_format() {
    let mut s = sample();
    s.load1 = 6.56;
    let req = Requires {
        cpu_max_pct: Some(60.0),
        ..Default::default()
    };
    assert_eq!(
        run_probe("cpu", &s, &req, at(12, 0)),
        Err("cpu 82% > 60%".into())
    );
}

#[test]
fn memory_disk_swap_probes() {
    let s = sample();
    let req = Requires {
        min_free_gb: Some(12.0),
        disk_min_gb: Some(200.0),
        swap_max_gb: Some(-1.0),
        ..Default::default()
    };
    assert!(run_probe("memory", &s, &req, at(1, 0)).is_err());
    assert!(run_probe("disk", &s, &req, at(1, 0)).is_err());
    assert!(run_probe("swap", &s, &req, at(1, 0)).is_err());
    assert!(run_probe("memory", &s, &Requires::default(), at(1, 0)).is_ok());
}

#[test]
fn max_workers_probe() {
    let req = Requires {
        max_workers: Some(MaxWorkers::Count(1)),
        ..Default::default()
    };
    let probes = probe::all();
    let p = probes.iter().find(|p| p.name() == "max_workers").unwrap();
    assert_eq!(
        p.check(&sample(), &req, at(1, 0), 1),
        Err("project cap 1".into())
    );
    assert!(p.check(&sample(), &req, at(1, 0), 0).is_ok());
}

#[test]
fn sampler_parsers() {
    use fleet_orchestrator::probe::*;
    assert_eq!(parse_loadavg("{ 1.20 1.30 1.40 }\n"), Some(1.2));
    assert_eq!(parse_loadavg("{ 14,44 18,62 26,00 }\n"), Some(14.44));
    assert_eq!(
        parse_memory_pressure_free_pct("x\nSystem-wide memory free percentage: 45%\n"),
        Some(45.0)
    );
    assert_eq!(
        parse_swap_used_gb("total = 2048.00M  used = 1024.00M  free = 1024.00M  (encrypted)"),
        Some(1.0)
    );
    let vm = "Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free: 100.\nPages inactive: 50.\nPages speculative: 10.\n";
    assert_eq!(parse_vm_stat_free_bytes(vm), Some(160.0 * 16384.0));
}

struct Fake(SystemSample);

impl fleet_orchestrator::probe::Sampler for Fake {
    fn sample(&self, _: &std::path::Path) -> fleet_orchestrator::Result<SystemSample> {
        Ok(self.0.clone())
    }
}

#[test]
fn cli_capacity_output_with_fake_sampler() {
    let p = std::path::Path::new("/");
    let json =
        fleet_orchestrator::capacity::cli_output(&Fake(sample()), &cfg(), p, (0, 0), true).unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["slots"], 4);
    assert_eq!(v["light_slots"], 6);
    let line = fleet_orchestrator::capacity::cli_output(&Fake(sample()), &cfg(), p, (0, 0), false)
        .unwrap();
    assert!(line.starts_with("slots 4 (limited by none)"), "{line}");
}

#[test]
fn battery_warning_rendered() {
    use fleet_orchestrator::capacity::{battery_warning, compute, render};
    let power = fleet_orchestrator::config::embedded_default()
        .unwrap()
        .power;
    let mut s = sample();
    s.on_ac = Some(false);
    s.battery_pct = Some(15.0);
    let mut c = compute(&s, &cfg(), 0, 0, 0, 0);
    c.battery_warn = battery_warning(&s, &power);
    assert_eq!(c.battery_warn.as_deref(), Some("battery 15% (warn < 20%)"));
    assert!(render(&c, &s).ends_with("  battery 15% (warn < 20%)"));
    // on AC or above the threshold: no warning
    s.battery_pct = Some(80.0);
    assert_eq!(battery_warning(&s, &power), None);
    s.battery_pct = Some(15.0);
    s.on_ac = Some(true);
    assert_eq!(battery_warning(&s, &power), None);
    assert!(!render(&compute(&s, &cfg(), 0, 0, 0, 0), &s).contains("battery"));
}

mod support;

/// `fleet capacity` against a fleetd whose host `vm` is a fake-rex directory.
fn capacity_with_host(down: bool) -> String {
    use std::process::{Command, Stdio};
    let env = support::TestEnv::new();
    let t = env.temp.path();
    let rex = t.join("rexdir");
    std::fs::create_dir_all(&rex).unwrap();
    if down {
        let h = rex.join("hosts/vm.example.com");
        std::fs::create_dir_all(&h).unwrap();
        std::fs::write(h.join("down"), "").unwrap();
    }
    std::fs::create_dir_all(t.join("config")).unwrap();
    std::fs::write(
        t.join("config/config.toml"),
        "[[hosts]]\nname = \"vm\"\nrex = \"vm.example.com\"\nroot = \"/tmp\"\n[timers]\nidle_every = \"1h\"\n",
    )
    .unwrap();
    let fake = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex");
    let extra = [
        ("PATH", "/usr/bin:/bin:/usr/sbin:/sbin"),
        ("FLEET_REX_BIN", fake),
        ("FAKE_REX_DIR", rex.to_str().unwrap()),
        ("FLEET_OSASCRIPT", "/usr/bin/true"),
    ];
    let mut cmd = env.fleetd_command();
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let daemon = support::start_daemon(cmd, env.socket_path(), std::time::Duration::from_secs(20));
    // The daemon's sampler fills the cache in the background: ask until the host is sampled.
    let mut text = String::new();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while std::time::Instant::now() < until {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().arg("capacity").current_dir(t);
        for (k, v) in env.env_vars() {
            c.env(k, v);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        let out = c.stdin(Stdio::null()).output().expect("run capacity");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        text = String::from_utf8_lossy(&out.stdout).into_owned();
        if !text.lines().any(|l| l == "host vm: unknown") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    drop(daemon);
    text
}

#[test]
fn capacity_lists_hosts() {
    let out = capacity_with_host(false);
    let line = out
        .lines()
        .find(|l| l.starts_with("host vm:"))
        .unwrap_or_else(|| panic!("no host line in {out}"));
    assert!(line.starts_with("host vm: runs 0/2  free "), "{line}");
    assert!(line.contains(" GB  disk "), "{line}");
}

#[test]
fn capacity_lists_unreachable_host() {
    let out = capacity_with_host(true);
    assert!(out.lines().any(|l| l == "host vm: unreachable"), "{out}");
}

#[test]
fn render_host_lines() {
    use fleet_orchestrator::capacity::{HostCapacity, render_host};
    let up = HostCapacity {
        name: "vm".into(),
        state: "up".into(),
        runs: 1,
        max_runs: 2,
        free_gb: Some(30.0),
        disk_free_gb: Some(150.0),
        ..Default::default()
    };
    assert_eq!(
        render_host(&up),
        "host vm: runs 1/2  free 30.0 GB  disk 150 GB"
    );
    let full = HostCapacity {
        load: Some(1.25),
        ncpu: Some(8),
        limit: Some("full (2 of 2 runs)".into()),
        ..up.clone()
    };
    assert_eq!(
        render_host(&full),
        "host vm: runs 1/2  free 30.0 GB  disk 150 GB  load 1.2/8 cpu  limit: full (2 of 2 runs)"
    );
    let down = HostCapacity {
        state: "unreachable".into(),
        free_gb: None,
        disk_free_gb: None,
        ..up.clone()
    };
    assert_eq!(render_host(&down), "host vm: unreachable");
    let unknown = HostCapacity {
        state: "unknown".into(),
        ..down
    };
    assert_eq!(render_host(&unknown), "host vm: unknown");
}

#[test]
fn block_slots_zeroes_both_classes_with_reason() {
    let mut c = compute(&sample(), &cfg(), 0, 0, 0, 0);
    assert!(c.slots > 0);
    fleet_orchestrator::capacity::block_slots(&mut c, "battery 19% (no spawn until AC or 25%)");
    assert_eq!((c.slots, c.light_slots), (0, 0));
    assert_eq!(
        c.limit.as_deref(),
        Some("battery 19% (no spawn until AC or 25%)")
    );
}

#[test]
fn idle_review_workers_rendered_only_under_a_memory_limit() {
    use fleet_orchestrator::capacity::render;
    let mut s = sample();
    s.free_gb = 1.0;
    let mut c = compute(&s, &cfg(), 0, 0, 0, 0);
    assert!(!render(&c, &s).contains("idle worker"));
    c.idle_review = 2;
    let line = render(&c, &s);
    assert!(
        line.contains("2 idle workers in review hold memory"),
        "{line}"
    );
    let s = sample();
    let mut c = compute(&s, &cfg(), 0, 0, 0, 0);
    c.idle_review = 2;
    assert!(!render(&c, &s).contains("idle worker"));
}

/// The reply of a fleetd or CLI without `idle_review` reads here, and ours reads there.
#[test]
fn capacity_reply_is_compatible_both_ways() {
    use fleet_orchestrator::protocol::CapacityReply;
    #[derive(serde::Deserialize)]
    struct Old {
        slots: u32,
        live: u32,
        free_gb: f64,
    }
    let old = r#"{"slots":1,"light_slots":2,"limit":null,"light_limit":null,"live":3,"light_live":0,"free_gb":4.0}"#;
    let r: CapacityReply = serde_json::from_str(old).unwrap();
    assert_eq!((r.capacity.live, r.capacity.idle_review), (3, 0));
    let mut new = CapacityReply::default();
    new.capacity.slots = 1;
    new.capacity.idle_review = 2;
    let o: Old = serde_json::from_str(&serde_json::to_string(&new).unwrap()).unwrap();
    assert_eq!((o.slots, o.live, o.free_gb), (1, 0, 0.0));
}

#[test]
fn local_memory_reason_names_what_was_subtracted() {
    use fleet_orchestrator::capacity::{compute_remote, explain};
    let s = SystemSample {
        free_gb: 8.0,
        ..sample()
    };
    // nothing subtracted
    let low = SystemSample {
        free_gb: 4.0,
        ..s.clone()
    };
    let c = compute_remote(&low, &cfg(), 0, 0, 0, 0, 0);
    assert_eq!(
        explain("memory", false, &low, &cfg(), &c),
        "waiting: memory 1.0 GB free after reserve, 1.5 GB per worker"
    );
    let c = compute_remote(&s, &cfg(), 0, 3, 5, 0, 0);
    assert_eq!(c.slots, 0);
    assert_eq!(
        explain("memory", false, &s, &cfg(), &c),
        "waiting: memory 5.0 GB free after reserve - 4.0 GB for 8 light and remote agents \
         = 1.0 GB, 1.5 GB per worker"
    );
    let c = compute_remote(&s, &cfg(), 0, 1, 0, 3, 0);
    assert_eq!(
        explain("memory", false, &s, &cfg(), &c),
        "waiting: memory 5.0 GB free after reserve - 0.5 GB for 1 light and remote agent \
         - 4.5 GB for 3 recent starts = 0.0 GB, 1.5 GB per worker"
    );
}

#[test]
fn light_memory_reason_names_the_recent_starts() {
    use fleet_orchestrator::capacity::{compute_remote, explain};
    let s = SystemSample {
        free_gb: 5.5,
        ..sample()
    };
    let c = compute_remote(&s, &cfg(), 0, 4, 4, 0, 2);
    assert_eq!(c.light_limit.as_deref(), Some("memory"));
    assert_eq!(
        explain("memory", true, &s, &cfg(), &c),
        "waiting: memory 2.5 GB free after reserve - 1.0 GB for 2 recent starts = 1.5 GB < 2.0 GB"
    );
    let low = SystemSample {
        free_gb: 4.0,
        ..sample()
    };
    let c = compute_remote(&low, &cfg(), 0, 0, 0, 0, 0);
    assert_eq!(
        explain("memory", true, &low, &cfg(), &c),
        "waiting: memory 1.0 GB free after reserve < 2.0 GB"
    );
}

#[test]
fn remote_workers_show_only_when_there_are_some() {
    use fleet_orchestrator::capacity::{cli_output_power, render};
    let c = compute(&sample(), &cfg(), 0, 0, 0, 0);
    assert!(!render(&c, &sample()).contains("remote"));
    let p = std::path::Path::new("/");
    let out = |json| {
        cli_output_power(&Fake(sample()), &cfg(), None, p, (1, 2), 3, 0, None, json).unwrap()
    };
    let v: serde_json::Value = serde_json::from_str(&out(true)).unwrap();
    assert_eq!(
        (&v["remote_live"], &v["light_live"]),
        (&3.into(), &2.into())
    );
    assert!(
        out(false).contains("light workers 2  light slots 4  remote workers 3"),
        "{}",
        out(false)
    );
}
