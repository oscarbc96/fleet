//! Machine capacity: port of the bash `capacity_json`.

use serde::{Deserialize, Serialize};

use crate::config::CapacityCfg;
use crate::probe::SystemSample;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Capacity {
    pub slots: u32,
    pub light_slots: u32,
    pub limit: Option<String>,
    pub light_limit: Option<String>,
    /// Set while something outside the measures holds all slots at zero (see [`block_slots`]),
    /// so a client that computes the slots itself can apply fleetd's hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<String>,
    pub live: u32,
    pub light_live: u32,
    /// Set when on battery below `power.battery_warn_pct`; warn only, never refuses a run.
    #[serde(default)]
    pub battery_warn: Option<String>,
    /// Runs in review whose worker is still alive; only asked for under a memory limit.
    #[serde(default)]
    pub idle_review: u32,
    /// Remote runs whose agent is on this machine: they use its memory, not a slot.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub remote_live: u32,
    /// The local and light starts taken off the memory figures, for [`explain`].
    #[serde(skip)]
    pub recent: (u32, u32),
    /// GB taken per recent local start.
    #[serde(skip)]
    pub recent_gb: f64,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

fn floor(x: f64) -> i64 {
    x.floor() as i64
}

pub fn compute(
    s: &SystemSample,
    cfg: &CapacityCfg,
    live: u32,
    light_live: u32,
    recent: u32,
    light_recent: u32,
) -> Capacity {
    compute_with(
        s,
        cfg,
        live,
        light_live,
        recent,
        light_recent,
        cfg.per_worker_gb,
    )
}

/// [`compute`] with `remote_live` remote runs, whose agents take memory but no worker slot.
pub fn compute_remote(
    s: &SystemSample,
    cfg: &CapacityCfg,
    live: u32,
    light_live: u32,
    remote_live: u32,
    recent: u32,
    light_recent: u32,
) -> Capacity {
    slots_for(
        s,
        cfg,
        (live, light_live, remote_live),
        (recent, light_recent),
        cfg.per_worker_gb,
    )
}

/// Why this machine cannot take one more remote run: the light free-memory check, with the
/// recent spawns' allowance, or the disk. No worker cap: the host's `max_runs` bounds it.
pub fn remote_limit(
    s: &SystemSample,
    cfg: &CapacityCfg,
    light_recent: u32,
) -> Option<&'static str> {
    if !light_memory_ok(s, cfg, light_recent) {
        Some("memory")
    } else if s.disk_free_gb < cfg.min_disk_gb {
        Some("disk")
    } else {
        None
    }
}

fn light_memory_ok(s: &SystemSample, cfg: &CapacityCfg, light_recent: u32) -> bool {
    s.free_gb - cfg.reserve_gb - f64::from(light_recent) * cfg.light_worker_gb
        >= cfg.light_min_free_gb
}

/// `compute` with its own per-run estimate for the `recent` runs (placed since the sample):
/// the slot divisor stays `per_worker_gb`.
pub fn compute_with(
    s: &SystemSample,
    cfg: &CapacityCfg,
    live: u32,
    light_live: u32,
    recent: u32,
    light_recent: u32,
    recent_gb: f64,
) -> Capacity {
    slots_for(
        s,
        cfg,
        (live, light_live, 0),
        (recent, light_recent),
        recent_gb,
    )
}

/// `live`: local, light and remote runs of this machine; `recent`: local and light starts.
fn slots_for(
    s: &SystemSample,
    cfg: &CapacityCfg,
    (live, light_live, remote_live): (u32, u32, u32),
    (recent, light_recent): (u32, u32),
    recent_gb: f64,
) -> Capacity {
    let free = s.free_gb - cfg.reserve_gb;
    // the agents of light and remote runs
    let agents = f64::from(light_live + remote_live);
    let mem = floor(
        (free - f64::from(recent) * recent_gb - agents * cfg.light_worker_gb) / cfg.per_worker_gb,
    );
    let cpu_cap = f64::from(s.ncpu) * cfg.max_load_ratio;
    let cpu = if s.load1 >= cpu_cap {
        0
    } else {
        floor(cpu_cap - s.load1).max(1)
    };
    let disk: i64 = if s.disk_free_gb < cfg.min_disk_gb {
        0
    } else {
        99
    };
    let hard = i64::from(cfg.hard_max) - i64::from(live);
    let slots = mem.min(cpu).min(disk).min(hard).max(0);
    let limit = (slots == 0).then(|| {
        [
            ("memory", mem),
            ("cpu load", cpu),
            ("disk", disk),
            ("hard_max", hard),
        ]
        .into_iter()
        .find(|(_, v)| *v <= 0)
        .map_or("memory", |(n, _)| n)
        .to_string()
    });

    let lmem: i64 = if light_memory_ok(s, cfg, light_recent) {
        99
    } else {
        0
    };
    let lcap = i64::from(cfg.light_max) - i64::from(light_live);
    let light_slots = lmem.min(lcap).min(disk).max(0);
    let light_limit = (light_slots == 0).then(|| {
        [("memory", lmem), ("light_max", lcap), ("disk", disk)]
            .into_iter()
            .find(|(_, v)| *v <= 0)
            .map_or("memory", |(n, _)| n)
            .to_string()
    });

    Capacity {
        slots: slots as u32,
        light_slots: light_slots as u32,
        limit,
        light_limit,
        hold: None,
        live,
        light_live,
        battery_warn: None,
        idle_review: 0,
        remote_live,
        recent: (recent, light_recent),
        recent_gb: if recent > 0 { recent_gb } else { 0.0 },
    }
}

/// Why `limit` (a name from [`Capacity::limit`] or `light_limit`) holds the slots at zero, with
/// the measured value against the configured one, e.g. `waiting: disk 12 GB free < 25 GB`.
pub fn explain(
    limit: &str,
    light: bool,
    s: &SystemSample,
    cfg: &CapacityCfg,
    cap: &Capacity,
) -> String {
    match limit {
        "disk" => format!(
            "waiting: disk {:.0} GB free < {:.0} GB",
            s.disk_free_gb, cfg.min_disk_gb
        ),
        "cpu load" => format!(
            "waiting: cpu load {:.1} >= {:.1} (cpus {} x {})",
            s.load1,
            f64::from(s.ncpu) * cfg.max_load_ratio,
            s.ncpu,
            cfg.max_load_ratio
        ),
        "memory" => explain_memory(light, s, cfg, cap),
        "light_max" => format!(
            "waiting: light slot ({} of {} light workers live)",
            cap.light_live, cfg.light_max
        ),
        _ => format!(
            "waiting: local slot ({} of {} workers live)",
            cap.live, cfg.hard_max
        ),
    }
}

/// The memory reason, naming what was taken off the free memory to get the compared figure.
fn explain_memory(light: bool, s: &SystemSample, cfg: &CapacityCfg, cap: &Capacity) -> String {
    let free = s.free_gb - cfg.reserve_gb;
    let mut taken = Vec::new();
    let mut take = |n: u32, each: f64, one: &str, many: &str| {
        let gb = f64::from(n) * each;
        if gb > 0.0 {
            let what = if n == 1 { one } else { many };
            taken.push((gb, format!(" - {gb:.1} GB for {n} {what}")));
        }
    };
    // the light check looks only at the starts, the local estimate also at the agents
    let (recent, each) = if light {
        (cap.recent.1, cfg.light_worker_gb)
    } else {
        take(
            cap.light_live + cap.remote_live,
            cfg.light_worker_gb,
            "light and remote agent",
            "light and remote agents",
        );
        (cap.recent.0, cap.recent_gb)
    };
    take(recent, each, "recent start", "recent starts");
    let mut why = format!("waiting: memory {free:.1} GB free after reserve");
    if !taken.is_empty() {
        let left = free - taken.iter().map(|(gb, _)| gb).sum::<f64>();
        why.extend(taken.iter().map(|(_, text)| text.as_str()));
        why.push_str(&format!(" = {left:.1} GB"));
    }
    if light {
        why.push_str(&format!(" < {:.1} GB", cfg.light_min_free_gb));
    } else {
        why.push_str(&format!(", {:.1} GB per worker", cfg.per_worker_gb));
    }
    why
}

/// `battery 15% (warn < 20%)` when on battery below the threshold.
pub fn battery_warning(s: &SystemSample, power: &crate::config::PowerCfg) -> Option<String> {
    match (s.on_ac, s.battery_pct) {
        (Some(false), Some(pct)) if pct < power.battery_warn_pct => Some(format!(
            "battery {pct:.0}% (warn < {:.0}%)",
            power.battery_warn_pct
        )),
        _ => None,
    }
}

/// The battery no-spawn state after one reading. True on battery below `battery_stop_pct`;
/// once true it holds until AC returns or the level reaches `battery_resume_pct`. Unknown power
/// keeps `prev`. `battery_no_spawn = false` is always false.
pub fn no_spawn_next(
    prev: bool,
    on_ac: Option<bool>,
    pct: Option<f64>,
    p: &crate::config::PowerCfg,
) -> bool {
    if !p.battery_no_spawn {
        return false;
    }
    if on_ac == Some(true) {
        return false;
    }
    if prev {
        return !pct.is_some_and(|v| v >= p.battery_resume_pct);
    }
    on_ac == Some(false) && pct.is_some_and(|v| v < p.battery_stop_pct)
}

/// `battery 19% (no spawn until AC or 25%)`.
pub fn no_spawn_reason(pct: Option<f64>, p: &crate::config::PowerCfg) -> String {
    let now = pct.map_or_else(|| "?".to_string(), |v| format!("{v:.0}"));
    format!(
        "battery {now}% (no spawn until AC or {:.0}%)",
        p.battery_resume_pct
    )
}

/// While no-spawn holds: no free slots of any class, the reason in the limit fields.
pub fn block_slots(c: &mut Capacity, reason: &str) {
    c.slots = 0;
    c.light_slots = 0;
    c.limit = Some(reason.to_string());
    c.light_limit = Some(reason.to_string());
    c.hold = Some(reason.to_string());
}

/// One-line human summary for `fleet capacity`.
pub fn render(c: &Capacity, s: &SystemSample) -> String {
    let mut line = format!(
        "slots {} (limited by {})  free {:.1} GB  load {:.1}/{} cpu  disk {:.0} GB  live workers {}  light workers {}  light slots {}",
        c.slots,
        c.limit.as_deref().unwrap_or("none"),
        s.free_gb,
        s.load1,
        s.ncpu,
        // bash prints the disk as a whole number of GB (`%d`, floored)
        s.disk_free_gb.floor(),
        c.live,
        c.light_live,
        c.light_slots
    );
    if c.remote_live > 0 {
        line.push_str(&format!("  remote workers {}", c.remote_live));
    }
    if let Some(w) = &c.battery_warn {
        line.push_str("  ");
        line.push_str(w);
    }
    let memory = Some("memory");
    if c.idle_review > 0 && (c.limit.as_deref() == memory || c.light_limit.as_deref() == memory) {
        line.push_str("  ");
        line.push_str(&crate::queue::idle_reviews_note(c.idle_review));
    }
    line
}

/// Output of `fleet capacity [--json]`, with the sampler injected.
/// `live` and `light_live` are the open runs holding a worker (see `queue::live_counts`).
pub fn cli_output(
    sampler: &dyn crate::probe::Sampler,
    cfg: &CapacityCfg,
    disk_path: &std::path::Path,
    live: (u32, u32),
    json: bool,
) -> crate::Result<String> {
    cli_output_power(sampler, cfg, None, disk_path, live, 0, 0, None, json)
}

/// [`cli_output`] with the battery warning from `power`, the remote runs of this machine, and
/// fleetd's `idle_review` count and `hold`.
#[allow(clippy::too_many_arguments)]
pub fn cli_output_power(
    sampler: &dyn crate::probe::Sampler,
    cfg: &CapacityCfg,
    power: Option<&crate::config::PowerCfg>,
    disk_path: &std::path::Path,
    live: (u32, u32),
    remote_live: u32,
    idle_review: u32,
    hold: Option<&str>,
    json: bool,
) -> crate::Result<String> {
    let sample = sampler.sample(disk_path)?;
    let mut cap = compute_remote(&sample, cfg, live.0, live.1, remote_live, 0, 0);
    cap.idle_review = idle_review;
    cap.battery_warn = power.and_then(|p| battery_warning(&sample, p));
    if let Some(reason) = hold {
        block_slots(&mut cap, reason);
    }
    if json {
        // the bash `capacity_json` keys for the raw readings, next to the computed slots
        let mut v = serde_json::to_value(&cap).map_err(|e| crate::Error::Other(e.to_string()))?;
        v["free_gb"] = sample.free_gb.into();
        v["load"] = sample.load1.into();
        v["ncpu"] = sample.ncpu.into();
        v["disk_gb"] = sample.disk_free_gb.into();
        Ok(v.to_string())
    } else {
        Ok(render(&cap, &sample))
    }
}

/// One remote host as shown by `fleet capacity`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostCapacity {
    pub name: String,
    /// `up`, `unreachable` or `unknown`.
    pub state: String,
    pub runs: u32,
    pub max_runs: u32,
    pub free_gb: Option<f64>,
    pub disk_free_gb: Option<f64>,
    #[serde(default)]
    pub load: Option<f64>,
    #[serde(default)]
    pub ncpu: Option<u32>,
    /// Why the host takes no further run now (see `queue::host_limit`).
    #[serde(default)]
    pub limit: Option<String>,
}

/// `host vm: runs 1/2  free 30.0 GB  disk 150 GB`, or `host vm: unreachable`.
pub fn render_host(h: &HostCapacity) -> String {
    match (h.state.as_str(), h.free_gb, h.disk_free_gb) {
        ("up", Some(free), Some(disk)) => {
            let mut line = format!(
                "host {}: runs {}/{}  free {free:.1} GB  disk {disk:.0} GB",
                h.name, h.runs, h.max_runs
            );
            if let (Some(load), Some(ncpu)) = (h.load, h.ncpu) {
                line.push_str(&format!("  load {load:.1}/{ncpu} cpu"));
            }
            if let Some(why) = &h.limit {
                line.push_str(&format!("  limit: {why}"));
            }
            line
        }
        (state, _, _) => format!("host {}: {state}", h.name),
    }
}
