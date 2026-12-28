//! Where a run goes: this machine or a worker host.

use std::cmp::Reverse;

use crate::capacity;
use crate::config::{CapacityCfg, Config, HostCfg, HostRole, Requires, host_allowed};
use crate::link::wire::{Beat, OpState};
use crate::store::RunGate;

/// What the hub knows about a worker host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostState {
    Up,
    Stale,
    Down,
    Skewed,
    Locked,
    Never,
}

impl HostState {
    /// The name the store keeps in `hosts.state`.
    pub fn as_str(self) -> &'static str {
        match self {
            HostState::Up => "up",
            HostState::Stale => "stale",
            HostState::Down => "down",
            HostState::Skewed => "skewed",
            HostState::Locked => "locked",
            HostState::Never => "never",
        }
    }

    pub fn parse(s: &str) -> Option<HostState> {
        [
            HostState::Up,
            HostState::Stale,
            HostState::Down,
            HostState::Skewed,
            HostState::Locked,
            HostState::Never,
        ]
        .into_iter()
        .find(|v| v.as_str() == s)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkerHost {
    pub cfg: HostCfg,
    pub state: HostState,
    pub draining: bool,
    pub beat: Option<Beat>,
    pub live: u32,
    pub light_live: u32,
    pub placed_since_beat: u32,
}

/// What a run needs from the machine that takes it.
#[derive(Debug, Clone)]
pub struct Ask<'a> {
    pub project: &'a str,
    /// The project's `requires` first, then the run's own gates: each only narrows.
    pub layers: Vec<&'a Requires>,
    pub runtime: &'a str,
    /// A pinned account.
    pub account: Option<&'a str>,
    pub needs_op: bool,
    /// The run takes a light slot.
    pub light: bool,
    /// The previous launch's host.
    pub prefer: Option<&'a str>,
}

/// The hub as a candidate.
#[derive(Debug, Clone, Copy)]
pub struct LocalRoom<'a> {
    /// `machine.name`; `local` always names the hub too.
    pub name: Option<&'a str>,
    /// Slots of the run's class it can take now; 0 when any local gate holds the run.
    pub free: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// The hub: start it, or wait for the hub's own reason.
    Local,
    On(String),
    Wait(String),
}

/// Whether `list` names this machine.
pub fn lists_hub(list: &[String], name: Option<&str>) -> bool {
    list.iter()
        .any(|e| e == "local" || Some(e.as_str()) == name)
}

/// Whether some layer keeps the run off the hub although `requires.hosts` lists it.
fn hub_narrowed(layers: &[&Requires], name: Option<&str>) -> bool {
    layers.iter().any(|r| {
        lists_hub(&r.not_hosts, name) || r.hosts.as_ref().is_some_and(|l| !lists_hub(l, name))
    })
}

/// Whether this machine is one of the candidates [`place_gated`] weighs for the run, with or
/// without room for it now.
pub fn hub_may_take(layers: &[&Requires], hosts: &[WorkerHost], name: Option<&str>) -> bool {
    hub_is_candidate(layers, hosts.iter().map(|h| &h.cfg), name)
}

/// [`hub_may_take`] over the configured worker hosts, for a caller with no live view of them.
pub(crate) fn hub_is_candidate<'a>(
    layers: &[&Requires],
    workers: impl IntoIterator<Item = &'a HostCfg>,
    name: Option<&str>,
) -> bool {
    let Some(list) = layers.first().and_then(|r| r.hosts.as_ref()) else {
        return true;
    };
    let listed = |h: &HostCfg| list.iter().any(|e| *e == h.name || h.tags.contains(e));
    !workers.into_iter().any(listed) || (lists_hub(list, name) && !hub_narrowed(layers, name))
}

/// Whether the project globs take `project`; an empty list takes nothing.
pub fn accepts(globs: &[String], project: &str) -> bool {
    globs
        .iter()
        .any(|g| globset::Glob::new(g).is_ok_and(|g| g.compile_matcher().is_match(project)))
}

/// Whether a run may still go to a worker host: `requires.hosts` names one that every gate
/// lets through. Until it is placed, its session label is not this Rex's to know.
pub fn may_leave(cfg: &Config, gates: &[RunGate]) -> bool {
    cfg.requires.hosts.is_some()
        && cfg.hosts.iter().any(|h| {
            h.role == HostRole::Worker
                && host_allowed(&cfg.requires, h).is_ok()
                && gates.iter().all(|g| host_allowed(&g.requires, h).is_ok())
        })
}

/// The `requires` layer of `spawn --host`: the run may only go to `host`, which the project
/// must already list.
pub fn narrow_to(cfg: &Config, host: &str) -> Result<Requires, String> {
    let name = cfg.machine.name.as_deref();
    let hub = host == "local" || Some(host) == name;
    let worker = cfg.host(host).filter(|h| h.role == HostRole::Worker);
    let listed = |list: &[String]| {
        if hub {
            lists_hub(list, name)
        } else {
            list.iter()
                .any(|e| e == host || worker.is_some_and(|w| w.tags.contains(e)))
        }
    };
    let allowed = match &cfg.requires.hosts {
        Some(list) => listed(list),
        None => hub,
    };
    if !allowed {
        return Err(format!("{host} is not in requires.hosts"));
    }
    if listed(&cfg.requires.not_hosts) {
        return Err(format!("{host} is excluded by requires.not_hosts"));
    }
    if !hub && worker.is_none() {
        return Err(format!("{host} is not a worker host"));
    }
    Ok(Requires {
        hosts: Some(vec![host.to_owned()]),
        ..Default::default()
    })
}

/// Choose a machine for a run. Worker hosts are candidates when the project's
/// `requires.hosts` names them; with none named the run is local.
pub fn place(ask: &Ask, hosts: &[WorkerHost], local: &LocalRoom, cap: &CapacityCfg) -> Place {
    place_gated(ask, hosts, local, cap, &|_| None)
}

/// [`place`] with one more filter, after capacity: `gate` gives the reason a worker host
/// refuses the run.
pub fn place_gated(
    ask: &Ask,
    hosts: &[WorkerHost],
    local: &LocalRoom,
    cap: &CapacityCfg,
    gate: &dyn Fn(&WorkerHost) -> Option<String>,
) -> Place {
    let Some(list) = ask.layers.first().and_then(|r| r.hosts.as_ref()) else {
        return Place::Local;
    };
    let position = |h: &HostCfg| list.iter().position(|e| *e == h.name || h.tags.contains(e));

    // sorted by: allowed by every layer, previous host, list order, free slots, name
    type Key<'a> = (bool, bool, usize, Reverse<u32>, &'a str);
    let mut found: Vec<(Key, Result<Place, String>)> = Vec::new();
    for h in hosts {
        let Some(at) = position(&h.cfg) else {
            continue;
        };
        let name = h.cfg.name.as_str();
        let narrowed = ask
            .layers
            .iter()
            .find_map(|r| host_allowed(r, &h.cfg).err());
        let room = match &narrowed {
            Some(why) => Err(format!(
                "waiting: {}",
                why.strip_prefix("host ").unwrap_or(why)
            )),
            None => room(ask, h, cap).and_then(|free| gate(h).map_or(Ok(free), Err)),
        };
        let free = *room.as_ref().unwrap_or(&0);
        let key = (
            narrowed.is_some(),
            ask.prefer != Some(name),
            at,
            Reverse(free),
            name,
        );
        found.push((key, room.map(|_| Place::On(name.to_owned()))));
    }
    if found.is_empty() {
        return Place::Local;
    }
    if let Some(at) = list
        .iter()
        .position(|e| lists_hub(std::slice::from_ref(e), local.name))
    {
        let narrowed = hub_narrowed(&ask.layers, local.name);
        let free = if narrowed { 0 } else { local.free };
        let name = local.name.unwrap_or("local");
        let key = (narrowed, ask.prefer != Some(name), at, Reverse(free), name);
        // a hub without room still answers `Local`: the caller knows why it waits
        let room = if free > 0 {
            Ok(Place::Local)
        } else {
            Err(String::new())
        };
        found.push((key, room));
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    if let Some(p) = found.iter().find_map(|(_, r)| r.as_ref().ok()) {
        return p.clone();
    }
    match found.swap_remove(0).1 {
        Err(why) if !why.is_empty() => Place::Wait(why),
        _ => Place::Local,
    }
}

/// The free slots `h` has for the run, or the first filter it fails.
fn room(ask: &Ask, h: &WorkerHost, cap: &CapacityCfg) -> Result<u32, String> {
    let name = &h.cfg.name;
    let no = |why: &str| Err(format!("waiting: {name} {why}"));
    if !accepts(&h.cfg.accept, ask.project) {
        return no(&format!("does not accept {}", ask.project));
    }
    match h.state {
        HostState::Up | HostState::Locked => {}
        HostState::Never => return no("never connected"),
        s => return no(s.as_str()),
    }
    if h.draining {
        return no("draining");
    }
    let Some(beat) = &h.beat else {
        return no("never connected");
    };
    if !beat.runtimes.iter().any(|r| r == ask.runtime) {
        return no(&format!("lacks {}", ask.runtime));
    }
    if let Some(a) = ask.account
        && !beat
            .accounts
            .iter()
            .any(|s| s.name == a && s.runtime == ask.runtime)
    {
        return no(&format!("lacks account {a}"));
    }
    if ask.needs_op {
        match beat.op {
            _ if h.state == HostState::Locked => return no("op locked"),
            OpState::Unlocked => {}
            OpState::Locked => return no("op locked"),
            OpState::Missing => return no("op missing"),
            OpState::Unknown => return no("op state unknown"),
        }
    }

    let mut m = cap.clone();
    m.hard_max = h.cfg.max_runs.unwrap_or(h.cfg.slots);
    let placed = h.placed_since_beat;
    let c = capacity::compute_with(
        &beat.sample,
        &m,
        h.live,
        h.light_live,
        placed,
        placed,
        h.cfg.run_gb,
    );
    let (free, limit) = if ask.light {
        (c.light_slots, c.light_limit.as_deref())
    } else {
        (c.slots, c.limit.as_deref())
    };
    match limit.filter(|_| free == 0) {
        None => Ok(free),
        Some("hard_max") => no(&format!("full ({} of {})", h.live, m.hard_max)),
        Some("light_max") => no(&format!("full ({} of {})", h.light_live, m.light_max)),
        Some(limit) => {
            let why = capacity::explain(limit, ask.light, &beat.sample, &m, &c);
            no(why.strip_prefix("waiting: ").unwrap_or(&why))
        }
    }
}
