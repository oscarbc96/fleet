//! Account selection, limits and usage.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::config::{AccountCfg, Config, CswapCfg};
use crate::cswap::{CswapAccount, CswapSource, CswapState, FiveHour};
use crate::opencode::{OpencodeStatus, OpencodeUsageSource};
use crate::paths::Paths;
use crate::protocol::{AccountNameParams, AccountUseParams, AccountView};
use crate::spawn::SpawnCtx;
use crate::store::{AccountState, LaunchRow, Store, Tokens};
use crate::{Error, Result};

const WINDOW_5H: i64 = 5 * 3600;
const WINDOW_7D: i64 = 7 * 24 * 3600;
const GLOBAL_PIN: &str = "*";

fn project_pin(project: &str) -> String {
    format!("project:{project}")
}

/// Booked tokens (`input + output`) of one account per window.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub tokens_5h: u64,
    pub tokens_7d: u64,
    pub tokens_today: u64,
}

pub trait UsageSource: Send + Sync {
    fn usage(&self, account: &str) -> Usage;
}

/// Store sums plus the live launches' tokens, read when the view is built.
#[derive(Debug, Clone, Default)]
pub struct BookedUsage {
    by_account: BTreeMap<String, Usage>,
    /// Launches of the account that have not ended.
    live: BTreeMap<String, usize>,
}

impl UsageSource for BookedUsage {
    fn usage(&self, account: &str) -> Usage {
        self.by_account.get(account).copied().unwrap_or_default()
    }
}

/// A launch that has not ended, as the usage windows see it.
struct Live {
    tokens: u64,
    /// Start of a launch whose tokens the store sum already holds.
    stored_since: Option<i64>,
}

impl Live {
    /// What the store sum over `started_at >= since` does not count yet.
    fn missed(&self, since: i64) -> u64 {
        match self.stored_since {
            Some(start) if start >= since => 0,
            _ => self.tokens,
        }
    }
}

impl BookedUsage {
    async fn load(store: &dyn Store, cfg: &Config, paths: &Paths, now: i64) -> Result<BookedUsage> {
        let midnight = local_midnight(now)?;
        let mut booked_usage = BookedUsage::default();
        for name in cfg.accounts.keys() {
            let mut live = Vec::new();
            let mut parked = 0;
            for l in store.live_launches_for_account(name).await? {
                // stored tokens (opencode usage events) win over a second read of the same total
                let tokens = match l.tokens {
                    Some(t) => t.input.saturating_add(t.output),
                    None => live_tokens(store, paths, &l).await?,
                };
                // no process: its tokens count, its place on the account does not
                parked += usize::from(crate::park::holds_launch(store, &l).await?);
                live.push(Live {
                    tokens,
                    stored_since: l.tokens.and(l.started_at),
                });
            }
            // a live launch is consuming now, so it counts in every window, once
            let window = async |since| -> Result<u64> {
                let booked = store.account_tokens(name, since).await?;
                Ok(live
                    .iter()
                    .fold(booked, |sum, l| sum.saturating_add(l.missed(since))))
            };
            let usage = Usage {
                tokens_5h: window(now - WINDOW_5H).await?,
                tokens_7d: window(now - WINDOW_7D).await?,
                tokens_today: window(midnight).await?,
            };
            booked_usage.by_account.insert(name.clone(), usage);
            booked_usage.live.insert(name.clone(), live.len() - parked);
        }
        Ok(booked_usage)
    }
}

fn local_midnight(now: i64) -> Result<i64> {
    let bad = |e: jiff::Error| Error::Other(format!("local midnight: {e}"));
    let zoned = Timestamp::from_second(now)
        .map_err(bad)?
        .to_zoned_datetime(TimeZone::system());
    Ok(zoned.start_of_day().map_err(bad)?.timestamp().as_second())
}

/// `input + output` of a launch that has not ended. An unreadable source counts as zero.
pub(crate) async fn live_tokens(store: &dyn Store, paths: &Paths, l: &LaunchRow) -> Result<u64> {
    // the usage of a worker host's launch arrives as signals
    if !l.on_hub() {
        return Ok(0);
    }
    let run = store.get_run(l.run_id).await?;
    let tokens: Option<Tokens> = match l.runtime.as_deref().or(run.runtime.as_deref()) {
        Some("claude") => {
            let home = launch_home(&paths.claude_home, l).to_path_buf();
            let session = launch_session(l).to_owned();
            tokio::task::spawn_blocking(move || crate::tokens::claude(&home, &session))
                .await
                .map_err(|e| Error::Other(format!("token read: {e}")))?
                .inspect_err(|e| tracing::warn!(error = %e, "token read failed"))
                .ok()
                .flatten()
        }
        Some("opencode") => crate::opencode::driver::tokens_from_db(&run, l).await,
        _ => None,
    };
    Ok(tokens.map_or(0, |t| t.input.saturating_add(t.output)))
}

/// What selection reads, fetched once.
#[derive(Debug, Clone, Default)]
pub struct AccountsView {
    pub states: BTreeMap<String, AccountState>,
    pub usage: BTreeMap<String, Usage>,
    /// Scope (`*` or `project:<p>`) to account name.
    pub pins: BTreeMap<String, String>,
    /// Account name to what cswap says of it; accounts with `cswap` set only.
    pub cswap: BTreeMap<String, CswapStatus>,
    /// Account name to what the Go usage endpoint says of it; opencode accounts on the
    /// `opencode` integration only.
    pub opencode: BTreeMap<String, OpencodeStatus>,
}

/// What cswap says of one account.
#[derive(Debug, Clone, PartialEq)]
pub enum CswapStatus {
    Usage {
        pct: f64,
        resets_at: Option<i64>,
        will_last: bool,
        /// Limits the account like the seven-day window; it does not enter the ranking.
        five_hour: Option<FiveHour>,
    },
    /// cswap lists no account for the selector.
    Unknown(String),
    /// The `usageStatus` of an account without usage numbers: eligible, ranked last.
    NoUsage(String),
    /// `cswap run` refuses these.
    ApiKey,
    /// The login is dead: `cswap login` this selector.
    NeedsLogin(String),
    /// Nothing read from cswap yet.
    NotRead,
    Unavailable(String),
}

pub(crate) fn cswap_statuses(
    cfg: &Config,
    source: &dyn CswapSource,
) -> BTreeMap<String, CswapStatus> {
    let state = source.snapshot();
    cfg.accounts
        .iter()
        .filter_map(|(name, a)| {
            let sel = a.cswap.as_deref()?;
            let status = match &state {
                CswapState::NotRead => CswapStatus::NotRead,
                CswapState::Unavailable(why) => CswapStatus::Unavailable(why.clone()),
                CswapState::Ok(list) | CswapState::Stale(list) => {
                    match crate::cswap::find(list, sel) {
                        None => CswapStatus::Unknown(format!("unknown account {sel}")),
                        Some(c) if c.disabled => {
                            CswapStatus::Unavailable(format!("account {name} is disabled in cswap"))
                        }
                        Some(c) if c.api_key => CswapStatus::ApiKey,
                        Some(c) => match &c.unknown_usage {
                            Some(status) if crate::cswap::DEAD_LOGIN.contains(&&**status) => {
                                CswapStatus::NeedsLogin(sel.to_owned())
                            }
                            Some(status) => CswapStatus::NoUsage(status.clone()),
                            None => CswapStatus::Usage {
                                pct: c.pct,
                                resets_at: c.resets_at,
                                will_last: c.will_last,
                                five_hour: c.five_hour.clone(),
                            },
                        },
                    }
                }
            };
            Some((name.clone(), status))
        })
        .collect()
}

/// The Go usage of the opencode accounts, from the daemon's cached reading. Only accounts on
/// the `opencode` integration are read; anything else has no Go usage.
pub(crate) fn opencode_statuses(
    cfg: &Config,
    source: &dyn OpencodeUsageSource,
) -> BTreeMap<String, OpencodeStatus> {
    let mut snap = source.snapshot();
    cfg.accounts
        .iter()
        .filter_map(|(name, a)| {
            let is_go = a.runtime == "opencode" && a.integration.as_deref() == Some("opencode");
            is_go.then(|| {
                (
                    name.clone(),
                    snap.remove(name)
                        .unwrap_or_else(|| OpencodeStatus::Unknown("usage not read yet".into())),
                )
            })
        })
        .collect()
}

/// The share of the seven-day limit used, per cswap account with usage numbers.
pub fn cswap_pcts(cfg: &Config, source: &dyn CswapSource) -> BTreeMap<String, f64> {
    cswap_statuses(cfg, source)
        .into_iter()
        .filter_map(|(name, status)| match status {
            CswapStatus::Usage { pct, .. } => Some((name, pct)),
            _ => None,
        })
        .collect()
}

/// ` resets <date>` in local time, empty without a reset.
fn resets_text(resets_at: Option<i64>) -> String {
    resets_at
        .and_then(|at| Timestamp::from_second(at).ok())
        .map_or_else(String::new, |t| {
            let at = t.to_zoned_datetime(TimeZone::system());
            format!(" resets {}", at.strftime("%b %d %H:%M"))
        })
}

/// The `account ls` text of a cswap account.
fn cswap_text(status: &CswapStatus, now: i64) -> String {
    match status {
        CswapStatus::Usage {
            pct,
            resets_at,
            five_hour,
            ..
        } => {
            let five = five_hour.as_ref().map_or_else(String::new, |w| {
                if w.resets_at.is_some_and(|r| r <= now) {
                    "; 5h unknown".into()
                } else {
                    format!("; 5h {:.0}%{}", w.pct, resets_text(w.resets_at))
                }
            });
            format!("cswap {pct:.0}%{}{five}", resets_text(*resets_at))
        }
        CswapStatus::Unknown(why) => format!("cswap: {why}"),
        CswapStatus::NoUsage(status) => format!("cswap usage unknown ({status})"),
        CswapStatus::ApiKey => "cswap: API key account".into(),
        CswapStatus::NeedsLogin(sel) => format!("cswap: needs cswap login {sel}"),
        CswapStatus::NotRead => "cswap: usage not read yet".into(),
        CswapStatus::Unavailable(_) => "cswap: unavailable".into(),
    }
}

/// The `account ls` text of an opencode account's Go usage.
fn opencode_text(status: &OpencodeStatus, now: i64) -> String {
    match status {
        OpencodeStatus::Usage(usage) => {
            let win = |label: &str, w: &crate::opencode::GoWindow| {
                if !w.is_current(now) {
                    return format!("{label} unknown");
                }
                let state = if w.is_full() { " full" } else { "" };
                format!(
                    "{label} {:.0}%{}{state}",
                    w.percent,
                    resets_text(w.resets_at)
                )
            };
            format!(
                "opencode {}; {}; {}",
                win("5h", &usage.rolling),
                win("weekly", &usage.weekly),
                win("monthly", &usage.monthly)
            )
        }
        OpencodeStatus::Unknown(why) => format!("opencode {why}"),
    }
}

pub async fn view(
    store: &dyn Store,
    cfg: &Config,
    paths: &Paths,
    cswap: Option<&dyn CswapSource>,
    opencode: Option<&dyn OpencodeUsageSource>,
    now: i64,
) -> Result<AccountsView> {
    let mut view = view_and_live(store, cfg, paths, now).await?.0;
    if let Some(source) = cswap {
        view.cswap = cswap_statuses(cfg, source);
    }
    if let Some(source) = opencode {
        view.opencode = opencode_statuses(cfg, source);
    }
    Ok(view)
}

/// Adopted projects and the ones accounts name.
async fn known_projects(store: &dyn Store, cfg: &Config) -> Result<BTreeSet<String>> {
    Ok(store
        .list_projects()
        .await?
        .into_iter()
        .map(|p| p.name)
        .chain(cfg.accounts.values().flat_map(|a| a.projects.clone()))
        .collect())
}

/// [`view`] plus the live launches per account it read.
async fn view_and_live(
    store: &dyn Store,
    cfg: &Config,
    paths: &Paths,
    now: i64,
) -> Result<(AccountsView, BTreeMap<String, usize>)> {
    let states = store
        .account_states()
        .await?
        .into_iter()
        .filter(|s| cfg.accounts.contains_key(&s.name))
        .map(|s| (s.name.clone(), s))
        .collect();
    let booked = BookedUsage::load(store, cfg, paths, now).await?;
    let usage = cfg
        .accounts
        .keys()
        .map(|n| (n.clone(), booked.usage(n)))
        .collect();
    let projects = known_projects(store, cfg).await?;
    let scopes =
        std::iter::once(GLOBAL_PIN.to_owned()).chain(projects.iter().map(|p| project_pin(p)));
    let mut pins = BTreeMap::new();
    for scope in scopes {
        if let Some(account) = store.account_pin(&scope).await? {
            pins.insert(scope, account);
        }
    }
    let view = AccountsView {
        states,
        usage,
        pins,
        cswap: BTreeMap::new(),
        opencode: BTreeMap::new(),
    };
    Ok((view, booked.live))
}

/// The outcome of selection.
#[derive(Debug, Clone, PartialEq)]
pub enum Pick {
    /// No accounts for the runtime: launch as without the feature.
    Legacy,
    Use(Bound),
    /// The run waits, with this reason.
    Hold(String),
}

/// What a launch on an account needs.
#[derive(Debug, Clone, PartialEq)]
pub struct Bound {
    pub name: String,
    pub env: Vec<(String, String)>,
    /// `None` is the default Claude home.
    pub claude_home: Option<PathBuf>,
    /// When not empty, what takes the place of the claude binary in the launch's argv.
    pub argv_prefix: Vec<String>,
    pub integration: Option<String>,
    pub credential: Option<String>,
}

/// Why an account cannot take a launch, in the order a hold reason prefers.
enum Block {
    Limited(i64),
    OverBudget,
    Paused,
    /// The hold reason itself.
    Cswap(String),
}

fn block(
    view: &AccountsView,
    name: &str,
    a: &AccountCfg,
    threshold: f64,
    now: i64,
) -> Option<Block> {
    let state = view.states.get(name);
    let limited = state.and_then(|s| s.limited_until).filter(|u| *u > now);
    let today = view.usage.get(name).map_or(0, |u| u.tokens_today);
    let cswap = view.cswap.get(name);
    // a window that is over (an old reading standing in) blocks nothing
    let full = |pct: f64, resets_at: Option<i64>| {
        (pct >= threshold && resets_at.is_none_or(|at| at > now))
            .then(|| resets_at.unwrap_or(now + 3600))
    };
    let spent = match cswap {
        Some(CswapStatus::Usage {
            pct,
            resets_at,
            five_hour,
            ..
        }) => [
            full(*pct, *resets_at),
            five_hour.as_ref().and_then(|w| full(w.pct, w.resets_at)),
        ]
        .into_iter()
        .flatten()
        .max(),
        _ => None,
    };
    let go = opencode_limit(view.opencode.get(name), threshold, now);
    let until = [limited, spent, go].into_iter().flatten().max();
    if let Some(until) = until {
        Some(Block::Limited(until))
    } else if a.budget_daily.is_some_and(|b| today >= b) {
        Some(Block::OverBudget)
    } else if state.is_some_and(|s| s.paused) {
        Some(Block::Paused)
    } else {
        match cswap? {
            CswapStatus::Usage { .. } | CswapStatus::NoUsage(_) => None,
            CswapStatus::Unknown(_) => Some(Block::Cswap(format!(
                "waiting: account {name} unknown in cswap"
            ))),
            CswapStatus::NeedsLogin(sel) => Some(Block::Cswap(format!(
                "waiting: account {name} needs cswap login {sel}"
            ))),
            CswapStatus::ApiKey => Some(Block::Cswap(format!(
                "waiting: account {name} is an API key account in cswap; cswap run cannot launch it"
            ))),
            CswapStatus::NotRead => Some(Block::Cswap("waiting: cswap usage not read yet".into())),
            CswapStatus::Unavailable(why) => {
                Some(Block::Cswap(format!("waiting: cswap unavailable: {why}")))
            }
        }
    }
}

/// When an opencode account's Go usage limits it: a window at or over the threshold (or
/// reported full), until the latest reset of those windows. A window whose reset is past has
/// reset and blocks nothing.
pub(crate) fn opencode_limit(
    status: Option<&OpencodeStatus>,
    threshold: f64,
    now: i64,
) -> Option<i64> {
    let OpencodeStatus::Usage(usage) = status? else {
        return None;
    };
    [&usage.rolling, &usage.weekly, &usage.monthly]
        .into_iter()
        .filter(|w| w.is_current(now) && (w.percent >= threshold || w.is_full()))
        // without a reset to wait for, as long as a cswap reading without one
        .map(|w| w.resets_at.unwrap_or(now + 3600))
        .max()
}

/// Whether the account keeps `reserve` percent (or more) back for interactive work: a long
/// window has `reserve` or less left. Pins and requested accounts are not checked here.
fn reserve_bound(view: &AccountsView, name: &str, a: &AccountCfg, now: i64) -> bool {
    if a.reserve <= 0.0 {
        return false;
    }
    let reserve = a.reserve;
    let hit = |pct: f64| pct >= 100.0 - reserve;
    let opencode = match view.opencode.get(name) {
        Some(OpencodeStatus::Usage(usage)) => [&usage.weekly, &usage.monthly]
            .into_iter()
            .any(|w| w.is_current(now) && hit(w.percent)),
        _ => false,
    };
    let cswap = match view.cswap.get(name) {
        Some(CswapStatus::Usage { pct, resets_at, .. }) => {
            resets_at.is_none_or(|r| r > now) && hit(*pct)
        }
        _ => false,
    };
    opencode || cswap
}

/// The quota at risk of one account: the maximum over its long windows (weekly, monthly;
/// seven-day for cswap) of remaining percent per hour to reset. `None` when no long window has
/// a usable reset, which ranks the account last but still eligible.
fn long_rate(view: &AccountsView, name: &str, now: i64) -> Option<f64> {
    let mut best: Option<f64> = None;
    let mut consider = |pct: f64, resets_at: Option<i64>| {
        let Some(at) = resets_at else {
            return;
        };
        let secs = at - now;
        if secs <= 0 {
            return;
        }
        let rate = (100.0 - pct).max(0.0) / (secs as f64 / 3600.0);
        best = Some(best.map_or(rate, |b: f64| b.max(rate)));
    };
    if let Some(OpencodeStatus::Usage(usage)) = view.opencode.get(name) {
        consider(usage.weekly.percent, usage.weekly.resets_at);
        consider(usage.monthly.percent, usage.monthly.resets_at);
    }
    if let Some(CswapStatus::Usage { pct, resets_at, .. }) = view.cswap.get(name) {
        consider(*pct, *resets_at);
    }
    best
}

fn allows(a: &AccountCfg, project: &str) -> bool {
    a.projects.is_empty() || a.projects.iter().any(|p| p == project)
}

pub(crate) fn clock_time(at: i64) -> String {
    Timestamp::from_second(at).map_or_else(
        |_| at.to_string(),
        |t| {
            t.to_zoned_datetime(TimeZone::system())
                .strftime("%H:%M")
                .to_string()
        },
    )
}

fn bind(paths: &Paths, cswap: &CswapCfg, name: &str, a: &AccountCfg) -> Pick {
    let claude_home = a.claude_home(paths);
    let env = claude_home
        .iter()
        .map(|h| ("CLAUDE_CONFIG_DIR".to_owned(), h.display().to_string()))
        .collect();
    Pick::Use(Bound {
        name: name.to_owned(),
        env,
        claude_home,
        argv_prefix: a
            .cswap
            .as_deref()
            .map_or_else(Vec::new, |sel| crate::cswap::run_prefix(&cswap.bin, sel)),
        integration: a.integration.clone(),
        credential: a.credential.clone(),
    })
}

/// The accounts of `runtime` that can take a launch of `project` now, best first: the project
/// pin, the global pin, then priority, the quota most at risk of being lost, lower 5 h usage
/// and name. An account with no usable reading ranks last but stays eligible.
pub fn eligible(
    cfg: &Config,
    view: &AccountsView,
    runtime: &str,
    project: &str,
    now: i64,
) -> Vec<String> {
    let used = |n: &str| view.usage.get(n).map_or(0, |u| u.tokens_5h);
    let pins = [project_pin(project), GLOBAL_PIN.to_owned()];
    let rank = |n: &str| {
        pins.iter()
            .position(|scope| view.pins.get(scope).is_some_and(|p| p == n))
            .unwrap_or(pins.len())
    };
    let mut out: Vec<(&String, &AccountCfg)> = cfg
        .accounts
        .iter()
        .filter(|(n, a)| {
            a.runtime == runtime
                && allows(a, project)
                && block(view, n, a, cfg.cswap.threshold, now).is_none()
                // a pin wins over the reserve; a requested account is handled by `pick`
                && (rank(n) < pins.len() || !reserve_bound(view, n, a, now))
        })
        .collect();
    // pins, priority, then the quota most at risk first (unknown last), then lower 5 h usage
    // and name
    out.sort_by(|(na, a), (nb, b)| {
        rank(na)
            .cmp(&rank(nb))
            .then_with(|| a.priority.cmp(&b.priority))
            .then_with(
                || match (long_rate(view, na, now), long_rate(view, nb, now)) {
                    (Some(x), Some(y)) => y.partial_cmp(&x).unwrap_or(std::cmp::Ordering::Equal),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                },
            )
            .then_with(|| used(na).cmp(&used(nb)))
            .then_with(|| na.cmp(nb))
    });
    out.into_iter().map(|(n, _)| n.clone()).collect()
}

/// Choose the account of a launch: the requested one or nothing; else the project pin, the
/// global pin, then priority, the quota most at risk of being lost, lower 5 h usage and name
/// (see [`eligible`]).
pub fn pick(
    cfg: &Config,
    paths: &Paths,
    view: &AccountsView,
    runtime: &str,
    project: &str,
    requested: Option<&str>,
    now: i64,
) -> Pick {
    let of_runtime: Vec<(&String, &AccountCfg)> = cfg
        .accounts
        .iter()
        .filter(|(_, a)| a.runtime == runtime)
        .collect();
    if of_runtime.is_empty() {
        return Pick::Legacy;
    }
    if let Some(want) = requested {
        let Some((name, a)) = of_runtime.iter().find(|(n, _)| *n == want) else {
            return Pick::Hold(format!(
                "waiting: account {want} is not a {runtime} account"
            ));
        };
        if !allows(a, project) {
            return Pick::Hold(format!(
                "waiting: account {want} does not allow project {project}"
            ));
        }
        return match block(view, name, a, cfg.cswap.threshold, now) {
            None => bind(paths, &cfg.cswap, name, a),
            Some(Block::Limited(until)) => Pick::Hold(format!(
                "waiting: account {want} limited until {}",
                clock_time(until)
            )),
            Some(Block::OverBudget) => {
                Pick::Hold(format!("waiting: account {want} over budget_daily"))
            }
            Some(Block::Paused) => Pick::Hold(format!("waiting: account {want} paused")),
            Some(Block::Cswap(reason)) => Pick::Hold(reason),
        };
    }

    let allowed: Vec<(&String, &AccountCfg)> = of_runtime
        .into_iter()
        .filter(|(_, a)| allows(a, project))
        .collect();
    if let Some(name) = eligible(cfg, view, runtime, project, now).first()
        && let Some((name, a)) = cfg.accounts.get_key_value(name)
    {
        return bind(paths, &cfg.cswap, name, a);
    }

    if allowed.is_empty() {
        return Pick::Hold(format!(
            "waiting: no {runtime} account allows project {project}"
        ));
    }
    let blocks: Vec<Block> = allowed
        .iter()
        .filter_map(|(n, a)| block(view, n, a, cfg.cswap.threshold, now))
        .collect();
    let reset = blocks
        .iter()
        .filter_map(|b| match b {
            Block::Limited(until) => Some(*until),
            _ => None,
        })
        .min();
    Pick::Hold(if let Some(until) = reset {
        format!(
            "waiting: all {runtime} accounts limited until {}",
            clock_time(until)
        )
    } else if blocks.iter().any(|b| matches!(b, Block::OverBudget)) {
        format!("waiting: all {runtime} accounts over budget_daily")
    } else if let Some(reason) = blocks.iter().find_map(|b| match b {
        Block::Cswap(reason) => Some(reason),
        _ => None,
    }) {
        reason.clone()
    } else if blocks.is_empty() {
        // no account is limited, paused, over budget or broken in cswap: only the reserve
        // holds every account back
        format!("waiting: all {runtime} accounts are at their reserve")
    } else {
        format!("waiting: all {runtime} accounts paused")
    })
}

/// The Claude home a launch ran with.
pub fn launch_home<'a>(default: &'a Path, l: &'a LaunchRow) -> &'a Path {
    l.claude_home.as_deref().map_or(default, Path::new)
}

/// The Claude session of a launch.
pub fn launch_session(l: &LaunchRow) -> &str {
    l.session_id.as_deref().unwrap_or(&l.id)
}

/// Copy a session's transcript, and its `<session>/` dir when present, into the same project
/// slug of `to_home`. The source is only read. Returns the copied transcript.
pub fn copy_transcript(from_home: &Path, to_home: &Path, session: &str) -> Result<PathBuf> {
    let missing = || Error::NotFound(format!("transcript of session {session:?}"));
    if !crate::tokens::safe_session_id(session) {
        return Err(missing());
    }
    let file = format!("{session}.jsonl");
    // the same session under two slugs: the one written last is the one to carry on
    let from = std::fs::read_dir(from_home.join("projects"))
        .map_err(|_| missing())?
        .flatten()
        .map(|e| e.path())
        .filter(|d| d.join(&file).is_file())
        .max_by_key(|d| (crate::supervise::mtime(&d.join(&file)), d.clone()))
        .ok_or_else(missing)?;
    let slug = from.file_name().ok_or_else(missing)?;
    let to = to_home.join("projects").join(slug);
    std::fs::create_dir_all(&to).map_err(|e| io(&to, e))?;
    let target = to.join(&file);
    // homes that share a projects dir: copying a file onto itself would truncate it
    if from.canonicalize().map_err(|e| io(&from, e))?
        == to.canonicalize().map_err(|e| io(&to, e))?
    {
        return Ok(target);
    }
    std::fs::copy(from.join(&file), &target).map_err(|e| io(&target, e))?;
    let dir = from.join(session);
    if dir.is_dir() {
        copy_dir(&dir, &to.join(session))?;
    }
    Ok(target)
}

fn io(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Files and dirs only; symlinks are left behind.
fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to).map_err(|e| io(to, e))?;
    for entry in std::fs::read_dir(from).map_err(|e| io(from, e))? {
        let entry = entry.map_err(|e| io(from, e))?;
        let kind = entry.file_type().map_err(|e| io(&entry.path(), e))?;
        let target = to.join(entry.file_name());
        if kind.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else if kind.is_file() {
            std::fs::copy(entry.path(), &target).map_err(|e| io(&target, e))?;
        }
    }
    Ok(())
}

pub async fn mark_limited(
    store: &dyn Store,
    account: &str,
    until: i64,
    reason: &str,
    now: i64,
) -> Result<()> {
    store
        .set_account_limited(account, Some(until), Some(reason), now)
        .await
}

/// The global config as it is on disk now: accounts are not per project, and `cfg_for` without
/// a project is the one fleetd started with. A broken file falls back to that one.
pub(crate) fn global_cfg(ctx: &SpawnCtx) -> Config {
    match crate::config::load(&ctx.paths, None, &toml::Table::new()) {
        Ok((cfg, _)) => cfg,
        Err(e) => {
            tracing::warn!(error = %e, "global config invalid, using the one from start");
            (ctx.cfg_for)("")
        }
    }
}

fn known(cfg: &Config, name: &str) -> Result<()> {
    if cfg.accounts.contains_key(name) {
        Ok(())
    } else {
        Err(Error::Other(format!("no account {name}")))
    }
}

/// One row per configured account. Without a store (no database yet) nothing is booked.
pub async fn ls_rows(
    store: Option<&dyn Store>,
    cfg: &Config,
    paths: &Paths,
    cswap: Option<&dyn CswapSource>,
    opencode: Option<&dyn OpencodeUsageSource>,
    now: i64,
) -> Result<Vec<AccountView>> {
    let (view, live) = match store {
        Some(store) => view_and_live(store, cfg, paths, now).await?,
        None => Default::default(),
    };
    let cswap = cswap.map(|s| cswap_statuses(cfg, s)).unwrap_or_default();
    let opencode = opencode
        .map(|s| opencode_statuses(cfg, s))
        .unwrap_or_default();
    let mut rows = Vec::new();
    for (name, a) in &cfg.accounts {
        let state = view.states.get(name);
        let paused = state.is_some_and(|s| s.paused);
        // a full Go window limits the account until its reset, as `account ls` shows
        let limited_until = [
            state.and_then(|s| s.limited_until).filter(|u| *u > now),
            opencode_limit(opencode.get(name), cfg.cswap.threshold, now),
        ]
        .into_iter()
        .flatten()
        .max();
        let usage = view.usage.get(name).copied().unwrap_or_default();
        let live = live.get(name).copied().unwrap_or(0);
        rows.push(AccountView {
            name: name.clone(),
            runtime: a.runtime.clone(),
            priority: a.priority,
            paused,
            limited_until,
            reason: limited_until.and(state).and_then(|s| s.reason.clone()),
            tokens_5h: usage.tokens_5h,
            tokens_7d: usage.tokens_7d,
            tokens_today: usage.tokens_today,
            budget_daily: a.budget_daily,
            pins: view
                .pins
                .iter()
                .filter(|(_, account)| *account == name)
                .map(|(scope, _)| scope.clone())
                .collect(),
            live: u32::try_from(live).unwrap_or(u32::MAX),
            cswap: cswap.get(name).map(|s| cswap_text(s, now)),
            opencode: opencode.get(name).map(|s| opencode_text(s, now)),
        });
    }
    Ok(rows)
}

/// `account.ls`.
pub async fn rpc_ls(ctx: &SpawnCtx) -> Result<Vec<AccountView>> {
    let cfg = global_cfg(ctx);
    let now = ctx.clock.now().as_second();
    ls_rows(
        Some(&*ctx.store),
        &cfg,
        &ctx.paths,
        Some(ctx.cswap_source()),
        Some(ctx.opencode_source()),
        now,
    )
    .await
}

/// The `fleet account ls` table.
pub fn render_ls(rows: &[AccountView], now: i64) -> String {
    if rows.is_empty() {
        return "no accounts configured\n".into();
    }
    let head = [
        "NAME",
        "RUNTIME",
        "PRIORITY",
        "STATE",
        "5H",
        "7D",
        "TODAY/BUDGET",
        "PINS",
        "LIVE",
    ];
    let mut table = vec![head.map(str::to_owned).to_vec()];
    for r in rows {
        // the order selection reports a blocked account in
        let state = if let Some(until) = r.limited_until.filter(|u| *u > now) {
            format!("limited until {}", clock_time(until))
        } else if r.budget_daily.is_some_and(|b| r.tokens_today >= b) {
            "over budget".into()
        } else if r.paused {
            "paused".into()
        } else {
            "ok".into()
        };
        let budget = r.budget_daily.map_or("-".into(), |b| b.to_string());
        let pins = if r.pins.is_empty() {
            "-".into()
        } else {
            r.pins.join(",")
        };
        table.push(
            [
                r.name.clone(),
                r.runtime.clone(),
                r.priority.to_string(),
                state,
                r.tokens_5h.to_string(),
                r.tokens_7d.to_string(),
                format!("{}/{budget}", r.tokens_today),
                pins,
                r.live.to_string(),
            ]
            .to_vec(),
        );
    }
    if rows.iter().any(|r| r.cswap.is_some()) {
        let cells =
            std::iter::once("CSWAP").chain(rows.iter().map(|r| r.cswap.as_deref().unwrap_or("-")));
        for (row, cell) in table.iter_mut().zip(cells) {
            row.push(cell.to_owned());
        }
    }
    if rows.iter().any(|r| r.opencode.is_some()) {
        let cells = std::iter::once("OPENCODE")
            .chain(rows.iter().map(|r| r.opencode.as_deref().unwrap_or("-")));
        for (row, cell) in table.iter_mut().zip(cells) {
            row.push(cell.to_owned());
        }
    }
    let width: Vec<usize> = (0..table[0].len())
        .map(|i| table.iter().map(|row| row[i].len()).max().unwrap_or(0))
        .collect();
    let mut out = String::new();
    for row in &table {
        let line: String = row
            .iter()
            .zip(&width)
            .map(|(cell, &w)| format!("{cell:<w$}  "))
            .collect();
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

/// What `fleet account add` writes; `None` leaves a key out.
#[derive(Debug, Clone, Default)]
pub struct NewAccount {
    pub runtime: String,
    pub config_dir: Option<String>,
    pub cswap: Option<String>,
    pub integration: Option<String>,
    pub credential: Option<String>,
    pub priority: Option<i64>,
    pub projects: Vec<String>,
}

/// Add `[accounts.NAME]` to the global config, comments kept, and load the result to validate
/// it; an invalid one puts the file back. An existing name of the same runtime is left as it is.
/// Returns the account and whether it was written.
pub fn add_to_config(paths: &Paths, name: &str, new: &NewAccount) -> Result<(AccountCfg, bool)> {
    let load = || crate::config::load(paths, None, &toml::Table::new()).map(|(c, _)| c);
    if let Some(a) = load()?.accounts.get(name) {
        if a.runtime != new.runtime {
            return Err(Error::Other(format!(
                "account {name} exists with runtime {}",
                a.runtime
            )));
        }
        return Ok((a.clone(), false));
    }
    let file = paths.config_dir.join("config.toml");
    let before = match std::fs::read_to_string(&file) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(io(&file, e)),
    };
    let mut doc = crate::init::parse_doc(before.as_deref().unwrap_or_default())?;
    let mut table = toml_edit::Table::new();
    table.insert("runtime", toml_edit::value(&new.runtime));
    for (key, v) in [
        ("config_dir", &new.config_dir),
        ("cswap", &new.cswap),
        ("integration", &new.integration),
        ("credential", &new.credential),
    ] {
        if let Some(v) = v {
            table.insert(key, toml_edit::value(v));
        }
    }
    if let Some(p) = new.priority {
        table.insert("priority", toml_edit::value(p));
    }
    if !new.projects.is_empty() {
        let list: toml_edit::Array = new.projects.iter().map(String::as_str).collect();
        table.insert("projects", toml_edit::value(list));
    }
    let accounts = doc.entry("accounts").or_insert_with(|| {
        let mut t = toml_edit::Table::new();
        t.set_implicit(true);
        toml_edit::Item::Table(t)
    });
    let Some(accounts) = accounts.as_table_mut() else {
        return Err(Error::Other(format!(
            "{}: accounts is not a table: write [accounts.{name}] yourself",
            file.display()
        )));
    };
    accounts.insert(name, toml_edit::Item::Table(table));
    crate::init::write_doc(&file, &doc)?;
    let added = load().and_then(|c| {
        c.accounts
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Other(format!("no account {name} after writing")))
    });
    match added {
        Ok(a) => Ok((a, true)),
        Err(e) => {
            match &before {
                Some(text) => std::fs::write(&file, text),
                None => std::fs::remove_file(&file),
            }
            .map_err(|e| io(&file, e))?;
            Err(e)
        }
    }
}

/// Add `[accounts.NAME]` for every account of `cswap list`, named by its alias or
/// `cswap-<n>`. One already configured, under any name, is left as it is. Returns each
/// account's name and whether it was added.
pub fn import_cswap(paths: &Paths, accts: &[CswapAccount]) -> Result<Vec<(String, bool)>> {
    let mut out = Vec::new();
    for c in accts {
        let (cfg, _) = crate::config::load(paths, None, &toml::Table::new())?;
        let known = cfg.accounts.iter().find(|(_, a)| {
            a.cswap
                .as_deref()
                .is_some_and(|sel| crate::cswap::find(std::slice::from_ref(c), sel).is_some())
        });
        if let Some((name, _)) = known {
            out.push((name.clone(), false));
            continue;
        }
        let name = c
            .alias
            .as_ref()
            .map(|a| a.to_ascii_lowercase())
            .filter(|a| crate::config::valid_account_name(a) && !cfg.accounts.contains_key(a))
            .unwrap_or_else(|| format!("cswap-{}", c.number));
        if cfg.accounts.contains_key(&name) {
            return Err(Error::Other(format!(
                "account {name} exists and is not cswap account {}",
                c.number
            )));
        }
        let new = NewAccount {
            runtime: "claude".into(),
            cswap: Some(c.number.to_string()),
            ..Default::default()
        };
        add_to_config(paths, &name, &new)?;
        out.push((name, true));
    }
    Ok(out)
}

/// `account.use`: pin an account, or clear the pin when no name is given.
pub async fn rpc_use(ctx: &SpawnCtx, p: AccountUseParams) -> Result<()> {
    if let Some(name) = &p.name {
        let cfg = global_cfg(ctx);
        known(&cfg, name)?;
        if let Some(project) = &p.project
            && !known_projects(&*ctx.store, &cfg).await?.contains(project)
        {
            return Err(Error::Other(format!("no project {project}")));
        }
    }
    let scope = p
        .project
        .as_deref()
        .map_or_else(|| GLOBAL_PIN.to_owned(), project_pin);
    let now = ctx.clock.now().as_second();
    ctx.store
        .set_account_pin(&scope, p.name.as_deref(), now)
        .await
}

/// `account.pause`.
pub async fn rpc_pause(ctx: &SpawnCtx, p: AccountNameParams) -> Result<()> {
    known(&global_cfg(ctx), &p.name)?;
    let now = ctx.clock.now().as_second();
    ctx.store.set_account_paused(&p.name, true, now).await
}

/// `account.resume`: clears both paused and limited.
pub async fn rpc_resume(ctx: &SpawnCtx, p: AccountNameParams) -> Result<()> {
    known(&global_cfg(ctx), &p.name)?;
    let now = ctx.clock.now().as_second();
    ctx.store.set_account_paused(&p.name, false, now).await?;
    ctx.store
        .set_account_limited(&p.name, None, None, now)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> i64 {
        s.parse::<Timestamp>().unwrap().as_second()
    }

    /// A Go reading with `rolling`, `weekly`, `monthly` percents and one shared reset per
    /// window (defaulting to a month away).
    fn go(rolling: f64, weekly: f64, monthly: f64) -> OpencodeStatus {
        let window = |pct: f64, resets: &str| crate::opencode::GoWindow {
            status: "ok".into(),
            percent: pct,
            resets_at: Some(at(resets)),
        };
        OpencodeStatus::Usage(crate::opencode::GoUsage {
            rolling: window(rolling, "2030-01-01T05:00:00Z"),
            weekly: window(weekly, "2030-01-07T00:00:00Z"),
            monthly: window(monthly, "2030-02-01T00:00:00Z"),
        })
    }

    fn cfg_accounts(accounts: &[(&str, AccountCfg)]) -> Config {
        let mut cfg = crate::config::embedded_default().unwrap();
        for (name, a) in accounts {
            cfg.accounts.insert(name.to_string(), a.clone());
        }
        cfg
    }

    fn oc(_name: &str, credential: &str) -> AccountCfg {
        AccountCfg {
            runtime: "opencode".into(),
            integration: Some("opencode".into()),
            credential: Some(credential.into()),
            ..Default::default()
        }
    }

    fn view(opencode: BTreeMap<String, OpencodeStatus>) -> AccountsView {
        AccountsView {
            states: BTreeMap::new(),
            usage: BTreeMap::new(),
            pins: BTreeMap::new(),
            cswap: BTreeMap::new(),
            opencode,
        }
    }

    fn paths() -> Paths {
        Paths::from_lookup(|k| match k {
            "HOME" => Some("/nonexistent".into()),
            _ => None,
        })
    }

    #[test]
    fn quota_that_expires_first_is_picked() {
        let now = at("2030-01-01T00:00:00Z");
        let mut m = BTreeMap::new();
        // fast: 0% used, weekly resets in a day; slow: 40% used, resets in five days
        let mut fast = go(0.0, 0.0, 0.0);
        let mut slow = go(0.0, 40.0, 40.0);
        if let OpencodeStatus::Usage(g) = &mut fast {
            g.weekly.resets_at = Some(now + 24 * 3600);
        }
        if let OpencodeStatus::Usage(g) = &mut slow {
            g.weekly.resets_at = Some(now + 5 * 24 * 3600);
        }
        m.insert("fast".into(), fast);
        m.insert("slow".into(), slow);
        let cfg = cfg_accounts(&[("fast", oc("fast", "f")), ("slow", oc("slow", "s"))]);
        assert_eq!(
            eligible(&cfg, &view(m), "opencode", "demo", now),
            ["fast", "slow"]
        );
    }

    #[test]
    fn a_full_short_window_is_skipped_until_its_reset() {
        let now = at("2030-01-01T00:00:00Z");
        let reset = now + 3600;
        let mut full = go(0.0, 0.0, 0.0);
        if let OpencodeStatus::Usage(g) = &mut full {
            g.rolling.status = "rate-limited".into();
            g.rolling.percent = 100.0;
            g.rolling.resets_at = Some(reset);
        }
        let mut m = BTreeMap::new();
        m.insert("full".into(), full);
        m.insert("ok".into(), go(0.0, 10.0, 10.0));
        let cfg = cfg_accounts(&[("full", oc("full", "f")), ("ok", oc("ok", "o"))]);
        // blocked while the rolling window is full
        assert_eq!(
            eligible(&cfg, &view(m.clone()), "opencode", "demo", now),
            ["ok"]
        );
        // eligible again after the reset
        assert_eq!(
            eligible(&cfg, &view(m), "opencode", "demo", reset + 1),
            ["full", "ok"]
        );
    }

    #[test]
    fn a_full_weekly_window_limits_until_its_reset() {
        let now = at("2030-01-01T00:00:00Z");
        let reset = now + 2 * 24 * 3600;
        let mut full = go(0.0, 100.0, 0.0);
        if let OpencodeStatus::Usage(g) = &mut full {
            g.weekly.status = "rate-limited".into();
            g.weekly.resets_at = Some(reset);
        }
        let mut m = BTreeMap::new();
        m.insert("full".into(), full.clone());
        let v = view(m);
        assert_eq!(
            opencode_limit(v.opencode.get("full"), 90.0, now),
            Some(reset)
        );
        // not picked
        let cfg = cfg_accounts(&[("full", oc("full", "f")), ("other", oc("other", "o"))]);
        let mut m2 = BTreeMap::new();
        m2.insert("full".into(), full);
        m2.insert("other".into(), go(0.0, 0.0, 0.0));
        assert_eq!(
            eligible(&cfg, &view(m2), "opencode", "demo", now),
            ["other"]
        );
    }

    #[test]
    fn no_reading_stays_eligible_but_ranks_last() {
        let now = at("2030-01-01T00:00:00Z");
        let mut m = BTreeMap::new();
        m.insert("known".into(), go(0.0, 0.0, 0.0));
        m.insert(
            "unknown".into(),
            OpencodeStatus::Unknown("usage not read yet".into()),
        );
        let cfg = cfg_accounts(&[("known", oc("known", "k")), ("unknown", oc("unknown", "u"))]);
        assert_eq!(
            eligible(&cfg, &view(m), "opencode", "demo", now),
            ["known", "unknown"]
        );
    }

    #[test]
    fn a_pin_and_priority_beat_the_rate() {
        let now = at("2030-01-01T00:00:00Z");
        // fast has the highest rate, but `b` is pinned and `a` has the lowest priority
        let mut fast = go(0.0, 0.0, 0.0);
        if let OpencodeStatus::Usage(g) = &mut fast {
            g.weekly.resets_at = Some(now + 3600);
        }
        let mut m = BTreeMap::new();
        m.insert("fast".into(), fast);
        m.insert("slow".into(), go(0.0, 80.0, 80.0));
        let cfg = cfg_accounts(&[
            (
                "fast",
                AccountCfg {
                    priority: 10,
                    ..oc("fast", "f")
                },
            ),
            (
                "slow",
                AccountCfg {
                    priority: 1,
                    ..oc("slow", "s")
                },
            ),
        ]);
        // priority first: slow wins despite the lower rate
        assert_eq!(
            eligible(&cfg, &view(m.clone()), "opencode", "demo", now),
            ["slow", "fast"]
        );
        // a global pin on fast wins over both
        let v = {
            let mut v = view(m);
            v.pins.insert("*".into(), "fast".into());
            v
        };
        assert_eq!(
            eligible(&cfg, &v, "opencode", "demo", now),
            ["fast", "slow"]
        );
    }

    #[test]
    fn reserve_holds_back_new_workers_but_not_a_requested_account() {
        let now = at("2030-01-01T00:00:00Z");
        let mut m = BTreeMap::new();
        m.insert("low".into(), go(0.0, 88.0, 0.0));
        m.insert("fine".into(), go(0.0, 0.0, 0.0));
        let cfg = cfg_accounts(&[
            (
                "low",
                AccountCfg {
                    reserve: 15.0,
                    ..oc("low", "l")
                },
            ),
            ("fine", oc("fine", "f")),
        ]);
        // 88% used leaves 12%, under the 15% reserve: low is skipped for new workers
        assert_eq!(
            eligible(&cfg, &view(m.clone()), "opencode", "demo", now),
            ["fine"]
        );
        // a requested account ignores the reserve
        let p = pick(
            &cfg,
            &paths(),
            &view(m),
            "opencode",
            "demo",
            Some("low"),
            now,
        );
        assert!(matches!(p, Pick::Use(b) if b.name == "low"));
    }

    #[test]
    fn reserve_rejects_out_of_range_in_the_config_check() {
        let mut acc = toml::Table::new();
        acc.insert("reserve".into(), toml::Value::Float(101.0));
        acc.insert("runtime".into(), toml::Value::String("opencode".into()));
        acc.insert("integration".into(), toml::Value::String("opencode".into()));
        acc.insert("credential".into(), toml::Value::String("x".into()));
        let mut accounts = toml::Table::new();
        accounts.insert("bad".into(), toml::Value::Table(acc));
        let mut flags = toml::Table::new();
        flags.insert("accounts".into(), toml::Value::Table(accounts));
        assert!(crate::config::check(&paths(), None, &flags).is_err());
    }

    #[test]
    fn cswap_ranked_by_expiring_rate_too() {
        let now = at("2030-01-01T00:00:00Z");
        let cfg = cfg_accounts(&[
            (
                "a",
                AccountCfg {
                    runtime: "claude".into(),
                    cswap: Some("1".into()),
                    ..Default::default()
                },
            ),
            (
                "b",
                AccountCfg {
                    runtime: "claude".into(),
                    cswap: Some("2".into()),
                    ..Default::default()
                },
            ),
        ]);
        let mut m = BTreeMap::new();
        m.insert(
            "a".into(),
            CswapStatus::Usage {
                pct: 0.0,
                resets_at: Some(now + 24 * 3600),
                will_last: false,
                five_hour: None,
            },
        );
        m.insert(
            "b".into(),
            CswapStatus::Usage {
                pct: 40.0,
                resets_at: Some(now + 5 * 24 * 3600),
                will_last: true,
                five_hour: None,
            },
        );
        let mut v = view(BTreeMap::new());
        v.cswap = m;
        // a (0% used, resets in a day) is more at risk than b despite b being on pace
        assert_eq!(eligible(&cfg, &v, "claude", "demo", now), ["a", "b"]);
    }

    #[test]
    fn ls_shows_the_limit_and_windows_of_a_full_week() {
        let now = at("2030-01-01T00:00:00Z");
        let reset = now + 2 * 24 * 3600;
        let mut full = go(0.0, 100.0, 0.0);
        if let OpencodeStatus::Usage(g) = &mut full {
            g.weekly.status = "rate-limited".into();
            g.weekly.resets_at = Some(reset);
        }
        struct Src(BTreeMap<String, OpencodeStatus>);
        impl OpencodeUsageSource for Src {
            fn snapshot(&self) -> BTreeMap<String, OpencodeStatus> {
                self.0.clone()
            }
        }
        let cfg = cfg_accounts(&[("full", oc("full", "f"))]);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let rows = rt
            .block_on(ls_rows(
                None,
                &cfg,
                &paths(),
                None,
                Some(&Src([("full".into(), full)].into_iter().collect())),
                now,
            ))
            .unwrap();
        let row = &rows[0];
        assert_eq!(row.limited_until, Some(reset));
        let text = row.opencode.as_deref().unwrap();
        assert!(text.contains("weekly 100% resets "), "{text}");
        assert!(text.contains(" full; monthly"), "{text}");
        assert!(render_ls(&rows, now).contains("limited until"));
    }

    struct FixedGo(BTreeMap<String, OpencodeStatus>);
    impl OpencodeUsageSource for FixedGo {
        fn snapshot(&self) -> BTreeMap<String, OpencodeStatus> {
            self.0.clone()
        }
    }

    fn rows_of(cfg: &Config, m: BTreeMap<String, OpencodeStatus>, now: i64) -> Vec<AccountView> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(ls_rows(None, cfg, &paths(), None, Some(&FixedGo(m)), now))
            .unwrap()
    }

    #[test]
    fn every_go_window_is_held_to_the_threshold() {
        let now = at("2030-01-01T00:00:00Z");
        let cfg = cfg_accounts(&[("near", oc("near", "n")), ("other", oc("other", "o"))]);
        for (usage, reset) in [
            (go(95.0, 0.0, 0.0), "2030-01-01T05:00:00Z"),
            (go(0.0, 95.0, 0.0), "2030-01-07T00:00:00Z"),
            (go(0.0, 0.0, 95.0), "2030-02-01T00:00:00Z"),
        ] {
            let mut m = BTreeMap::new();
            m.insert("near".into(), usage);
            m.insert("other".into(), go(0.0, 0.0, 0.0));
            assert_eq!(
                eligible(&cfg, &view(m.clone()), "opencode", "demo", now),
                ["other"]
            );
            assert_eq!(rows_of(&cfg, m, now)[0].limited_until, Some(at(reset)));
        }
        // the setting is the one cswap uses
        let mut cfg = cfg;
        cfg.cswap.threshold = 96.0;
        let m: BTreeMap<_, _> = [("near".to_owned(), go(0.0, 95.0, 0.0))].into();
        assert_eq!(rows_of(&cfg, m, now)[0].limited_until, None);
    }

    #[test]
    fn a_window_past_its_reset_is_unknown() {
        // weekly reset on the 7th, monthly still runs
        let now = at("2030-01-08T00:00:00Z");
        let cfg = cfg_accounts(&[(
            "low",
            AccountCfg {
                reserve: 15.0,
                ..oc("low", "l")
            },
        )]);
        let m: BTreeMap<_, _> = [("low".to_owned(), go(99.0, 95.0, 0.0))].into();
        assert_eq!(
            eligible(&cfg, &view(m.clone()), "opencode", "demo", now),
            ["low"]
        );
        let rows = rows_of(&cfg, m, now);
        assert_eq!(rows[0].limited_until, None);
        let text = rows[0].opencode.as_deref().unwrap();
        assert!(
            text.contains("5h unknown; weekly unknown; monthly 0%"),
            "{text}"
        );
    }

    #[test]
    fn ls_shows_the_cswap_five_hour_window() {
        let now = at("2030-01-01T00:00:00Z");
        let five = |resets_at| CswapStatus::Usage {
            pct: 41.0,
            resets_at: None,
            will_last: true,
            five_hour: Some(crate::cswap::FiveHour {
                pct: 12.0,
                resets_at: Some(resets_at),
            }),
        };
        let text = cswap_text(&five(now + 3600), now);
        assert!(text.starts_with("cswap 41%; 5h 12% resets "), "{text}");
        assert_eq!(cswap_text(&five(now - 1), now), "cswap 41%; 5h unknown");
    }

    #[test]
    fn a_full_window_without_a_reset_blocks_for_an_hour() {
        let now = at("2030-01-01T00:00:00Z");
        let mut full = go(0.0, 0.0, 0.0);
        if let OpencodeStatus::Usage(g) = &mut full {
            g.weekly.status = "rate-limited".into();
            g.weekly.resets_at = None;
        }
        assert_eq!(opencode_limit(Some(&full), 90.0, now), Some(now + 3600));
    }

    #[test]
    fn a_full_cswap_five_hour_window_limits_until_its_reset() {
        let now = at("2030-01-01T00:00:00Z");
        let cfg = cfg_accounts(&[(
            "a",
            AccountCfg {
                runtime: "claude".into(),
                cswap: Some("1".into()),
                ..Default::default()
            },
        )]);
        let with = |five: Option<(f64, Option<i64>)>| {
            let mut v = view(BTreeMap::new());
            v.cswap.insert(
                "a".into(),
                CswapStatus::Usage {
                    pct: 10.0,
                    resets_at: Some(now + 5 * 24 * 3600),
                    will_last: true,
                    five_hour: five
                        .map(|(pct, resets_at)| crate::cswap::FiveHour { pct, resets_at }),
                },
            );
            v
        };
        let held = |v: &AccountsView| match block(v, "a", &cfg.accounts["a"], 90.0, now) {
            Some(Block::Limited(until)) => Some(until),
            _ => None,
        };
        assert_eq!(held(&with(Some((90.0, Some(now + 600))))), Some(now + 600));
        assert_eq!(held(&with(Some((95.0, None)))), Some(now + 3600));
        assert_eq!(held(&with(Some((89.0, Some(now + 600))))), None);
        assert_eq!(held(&with(Some((95.0, Some(now - 1))))), None);
        assert_eq!(held(&with(None)), None);
    }
}
