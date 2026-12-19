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
