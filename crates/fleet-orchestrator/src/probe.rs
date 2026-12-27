//! System samples and the spawn-requirement probes.

use std::path::Path;
use std::process::Command;

use serde::{Deserialize, Serialize};

use crate::config::{MaxWorkers, Requires};
use crate::{Error, Result};

pub use crate::config::{MemoryPressure as Pressure, Thermal};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SystemSample {
    pub free_gb: f64,
    pub load1: f64,
    pub ncpu: u32,
    /// Free space on the worktree volume.
    pub disk_free_gb: f64,
    pub swap_used_gb: f64,
    #[serde(serialize_with = "ser_debug")]
    pub pressure: Pressure,
    #[serde(serialize_with = "ser_debug")]
    pub thermal: Thermal,
    /// `None` = unknown; an unknown value never refuses a run.
    pub on_ac: Option<bool>,
    pub battery_pct: Option<f64>,
    pub network_up: Option<bool>,
}

impl Default for SystemSample {
    fn default() -> Self {
        Self {
            free_gb: 0.0,
            load1: 0.0,
            ncpu: 0,
            disk_free_gb: 0.0,
            swap_used_gb: 0.0,
            pressure: Pressure::Normal,
            thermal: Thermal::Nominal,
            on_ac: None,
            battery_pct: None,
            network_up: None,
        }
    }
}

fn ser_debug<T: std::fmt::Debug, S: serde::Serializer>(
    v: &T,
    s: S,
) -> std::result::Result<S::Ok, S::Error> {
    s.serialize_str(&format!("{v:?}").to_lowercase())
}

pub trait Sampler: Send + Sync {
    fn sample(&self, disk_path: &Path) -> Result<SystemSample>;
}

pub trait Probe: Send + Sync {
    fn name(&self) -> &'static str;
    /// `Err` carries the human reason, e.g. `cpu 82% > 60%`.
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        now: jiff::ZonedDateTime,
        live_in_project: u32,
    ) -> std::result::Result<(), String>;
}

struct Cpu;
struct Memory;
struct Disk;
struct Swap;
struct PressureProbe;
struct ThermalProbe;
struct Ac;
struct Network;
struct Window;
struct MaxWorkersProbe;

impl Probe for Cpu {
    fn name(&self) -> &'static str {
        "cpu"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        let Some(max) = req.cpu_max_pct else {
            return Ok(());
        };
        let pct = s.load1 / f64::from(s.ncpu.max(1)) * 100.0;
        if pct > max {
            return Err(format!("cpu {pct:.0}% > {max:.0}%"));
        }
        Ok(())
    }
}

impl Probe for Memory {
    fn name(&self) -> &'static str {
        "memory"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        match req.min_free_gb {
            Some(min) if s.free_gb < min => {
                Err(format!("memory {:.1} GB free < {min} GB", s.free_gb))
            }
            _ => Ok(()),
        }
    }
}

impl Probe for Disk {
    fn name(&self) -> &'static str {
        "disk"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        match req.disk_min_gb {
            Some(min) if s.disk_free_gb < min => {
                Err(format!("disk {:.0} GB free < {min} GB", s.disk_free_gb))
            }
            _ => Ok(()),
        }
    }
}

impl Probe for Swap {
    fn name(&self) -> &'static str {
        "swap"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        match req.swap_max_gb {
            Some(max) if s.swap_used_gb > max => {
                Err(format!("swap {:.1} GB > {max} GB", s.swap_used_gb))
            }
            _ => Ok(()),
        }
    }
}

impl Probe for PressureProbe {
    fn name(&self) -> &'static str {
        "pressure"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        match req.memory_pressure_max {
            Some(max) if s.pressure > max => {
                Err(format!("memory pressure {:?} > {max:?}", s.pressure).to_lowercase())
            }
            _ => Ok(()),
        }
    }
}

impl Probe for ThermalProbe {
    fn name(&self) -> &'static str {
        "thermal"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        match req.thermal_max {
            Some(max) if s.thermal > max => {
                Err(format!("thermal {:?} > {max:?}", s.thermal).to_lowercase())
            }
            _ => Ok(()),
        }
    }
}

impl Probe for Ac {
    fn name(&self) -> &'static str {
        "ac"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        if req.on_ac == Some(true) && s.on_ac == Some(false) {
            return Err("on battery".into());
        }
        Ok(())
    }
}

impl Probe for Network {
    fn name(&self) -> &'static str {
        "network"
    }
    fn check(
        &self,
        s: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        if req.network != Some(false) && s.network_up == Some(false) {
            return Err("network down".into());
        }
        Ok(())
    }
}

impl Probe for Window {
    fn name(&self) -> &'static str {
        "window"
    }
    fn check(
        &self,
        _: &SystemSample,
        req: &Requires,
        now: jiff::ZonedDateTime,
        _: u32,
    ) -> std::result::Result<(), String> {
        let Some(w) = &req.window else { return Ok(()) };
        let Some((start, end)) = crate::config::parse_window(w) else {
            return Err(format!("window {w} is malformed"));
        };
        let t =
            u32::try_from(now.hour()).unwrap_or(0) * 60 + u32::try_from(now.minute()).unwrap_or(0);
        let inside = if start <= end {
            t >= start && t < end
        } else {
            t >= start || t < end
        };
        if inside {
            Ok(())
        } else {
            Err(format!("outside window {w}"))
        }
    }
}

impl Probe for MaxWorkersProbe {
    fn name(&self) -> &'static str {
        "max_workers"
    }
    fn check(
        &self,
        _: &SystemSample,
        req: &Requires,
        _: jiff::ZonedDateTime,
        live: u32,
    ) -> std::result::Result<(), String> {
        match req.max_workers {
            Some(MaxWorkers::Count(n)) if live >= n => Err(format!("project cap {n}")),
            _ => Ok(()),
        }
    }
}

/// All probes, `max_workers` first.
/// The per-run gates of a queued run (ticket labels, then `--requires`), each checked with every
/// probe. `Err` is `ticket <probe reason>` or `--requires <probe reason>`.
pub fn check_gates(
    probes: &[Box<dyn Probe>],
    s: &SystemSample,
    gates: &[crate::store::RunGate],
    now: jiff::ZonedDateTime,
    live: u32,
) -> std::result::Result<(), String> {
    for g in gates {
        let who = if g.source == "cli" {
            "--requires"
        } else {
            g.source.as_str()
        };
        for p in probes {
            p.check(s, &g.requires, now.clone(), live)
                .map_err(|r| format!("{who} {r}"))?;
        }
    }
    Ok(())
}

pub fn all() -> Vec<Box<dyn Probe>> {
    vec![
        Box::new(MaxWorkersProbe),
        Box::new(Cpu),
        Box::new(Memory),
        Box::new(Disk),
        Box::new(Swap),
        Box::new(PressureProbe),
        Box::new(ThermalProbe),
        Box::new(Ac),
        Box::new(Network),
        Box::new(Window),
    ]
}

// ---------------------------------------------------------------- macOS sampler

pub struct MacSampler;

fn other(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn sysctl_raw<T: Default + Copy>(name: &std::ffi::CStr) -> Option<T> {
    let mut v = T::default();
    let mut len = std::mem::size_of::<T>();
    // SAFETY: name is NUL terminated; v/len describe a valid writable buffer.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&raw mut v).cast::<libc::c_void>(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0).then_some(v)
}

fn run(cmd: &str, args: &[&str]) -> Option<String> {
    // Absolute paths: the daemon may run with a stripped PATH.
    let abs = match cmd {
        "sysctl" => "/usr/sbin/sysctl",
        "memory_pressure" => "/usr/bin/memory_pressure",
        "vm_stat" => "/usr/bin/vm_stat",
        other => other,
    };
    let out = Command::new(abs).args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// `"System-wide memory free percentage: 45%"` -> 45.0
pub fn parse_memory_pressure_free_pct(text: &str) -> Option<f64> {
    let line = text.lines().find(|l| l.contains("free percentage"))?;
    line.rsplit(':')
        .next()?
        .trim()
        .trim_end_matches('%')
        .trim()
        .parse()
        .ok()
}

/// vm_stat fallback: (free + inactive + speculative) pages in bytes.
pub fn parse_vm_stat_free_bytes(text: &str) -> Option<f64> {
    let page: f64 = text
        .lines()
        .next()?
        .split("page size of")
        .nth(1)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    let count = |key: &str| -> f64 {
        text.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.rsplit(':').next())
            .and_then(|v| v.trim().trim_end_matches('.').parse().ok())
            .unwrap_or(0.0)
    };
    Some((count("Pages free") + count("Pages inactive") + count("Pages speculative")) * page)
}

/// `"{ 1.20 1.30 1.40 }"` -> 1.2. Some locales print a decimal comma (`"{ 1,20 ... }"`).
pub fn parse_loadavg(text: &str) -> Option<f64> {
    text.replace(',', ".")
        .trim()
        .trim_start_matches('{')
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// `"total = 2048.00M  used = 1024.00M  free = 1024.00M  (encrypted)"` -> used in GB
pub fn parse_swap_used_gb(text: &str) -> Option<f64> {
    let rest = text.split("used =").nth(1)?.split_whitespace().next()?;
    let (num, unit) = rest.split_at(rest.len().checked_sub(1)?);
    let n: f64 = num.replace(',', ".").parse().ok()?;
    Some(match unit {
        "K" => n / 1024.0 / 1024.0,
        "M" => n / 1024.0,
        "G" => n,
        _ => return None,
    })
}

fn pressure_from_level(level: i32) -> Pressure {
    match level {
        4 => Pressure::Critical,
        2 => Pressure::Warn,
        _ => Pressure::Normal,
    }
}

#[cfg(target_os = "macos")]
fn thermal_state() -> Thermal {
    use objc2_foundation::{NSProcessInfo, NSProcessInfoThermalState};
    let s = NSProcessInfo::processInfo().thermalState();
    if s == NSProcessInfoThermalState::Critical {
        Thermal::Critical
    } else if s == NSProcessInfoThermalState::Serious {
        Thermal::Serious
    } else if s == NSProcessInfoThermalState::Fair {
        Thermal::Fair
    } else {
        Thermal::Nominal
    }
}

#[cfg(not(target_os = "macos"))]
fn thermal_state() -> Thermal {
    Thermal::Nominal
}

const GB: f64 = 1024.0 * 1024.0 * 1024.0;

impl Sampler for MacSampler {
    fn sample(&self, disk_path: &Path) -> Result<SystemSample> {
        mac_sample(disk_path, || {
            crate::power::network_up(&crate::power::route_bin())
        })
    }
}

/// [`MacSampler`] that never runs `route`: the network state is the last one the tick read
/// ([`crate::power::last_network`]). For callers that must answer at once.
pub struct LastNetSampler;

impl Sampler for LastNetSampler {
    fn sample(&self, disk_path: &Path) -> Result<SystemSample> {
        mac_sample(disk_path, crate::power::last_network)
    }
}

fn mac_sample(disk_path: &Path, network: impl FnOnce() -> Option<bool>) -> Result<SystemSample> {
    let memsize: u64 =
        sysctl_raw(c"hw.memsize").ok_or_else(|| other("sysctl hw.memsize failed"))?;
    let free_bytes = run("memory_pressure", &[])
        .and_then(|t| parse_memory_pressure_free_pct(&t))
        .map(|pct| memsize as f64 * pct / 100.0)
        .or_else(|| run("vm_stat", &[]).and_then(|t| parse_vm_stat_free_bytes(&t)))
        .ok_or_else(|| other("cannot read free memory"))?;
    let load1 = run("sysctl", &["-n", "vm.loadavg"])
        .and_then(|t| parse_loadavg(&t))
        .ok_or_else(|| other("cannot read vm.loadavg"))?;
    let ncpu: i32 = sysctl_raw(c"hw.ncpu").ok_or_else(|| other("sysctl hw.ncpu failed"))?;
    let swap = run("sysctl", &["-n", "vm.swapusage"])
        .and_then(|t| parse_swap_used_gb(&t))
        .unwrap_or(0.0);
    let level: i32 = sysctl_raw(c"kern.memorystatus_vm_pressure_level").unwrap_or(1);
    let (on_ac, battery_pct) = crate::power::read_power_cached(&crate::power::pmset_bin());
    Ok(SystemSample {
        free_gb: free_bytes / GB,
        load1,
        ncpu: u32::try_from(ncpu).unwrap_or(1),
        disk_free_gb: disk_free_gb(disk_path)?,
        swap_used_gb: swap,
        pressure: pressure_from_level(level),
        thermal: thermal_state(),
        on_ac,
        battery_pct,
        network_up: network(),
    })
}

/// Free space of the volume holding `path`, in GiB.
pub fn disk_free_gb(path: &Path) -> Result<f64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| other("disk path has a NUL byte"))?;
    // SAFETY: statvfs writes into a zeroed struct we own; c is NUL terminated.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c.as_ptr(), &raw mut st) };
    if rc != 0 {
        return Err(Error::Io {
            path: path.to_path_buf(),
            source: std::io::Error::last_os_error(),
        });
    }
    Ok(st.f_bavail as f64 * st.f_frsize as f64 / GB)
}
