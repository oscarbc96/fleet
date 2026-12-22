//! Account selection, limits and usage.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use jiff::tz::TimeZone;

use crate::config::{AccountCfg, Config};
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
            for l in store.live_launches_for_account(name).await? {
                // stored tokens (opencode usage events) win over a second read of the same total
                let tokens = match l.tokens {
                    Some(t) => t.input.saturating_add(t.output),
                    None => live_tokens(store, paths, &l).await?,
                };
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
            booked_usage.live.insert(name.clone(), live.len());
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
async fn live_tokens(store: &dyn Store, paths: &Paths, l: &LaunchRow) -> Result<u64> {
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
}

pub async fn view(
    store: &dyn Store,
    cfg: &Config,
    paths: &Paths,
    now: i64,
) -> Result<AccountsView> {
    Ok(view_and_live(store, cfg, paths, now).await?.0)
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
    pub integration: Option<String>,
    pub credential: Option<String>,
}

/// Why an account cannot take a launch, in the order a hold reason prefers.
enum Block {
    Limited(i64),
    OverBudget,
    Paused,
}

fn block(view: &AccountsView, name: &str, a: &AccountCfg, now: i64) -> Option<Block> {
    let state = view.states.get(name);
    let limited = state.and_then(|s| s.limited_until).filter(|u| *u > now);
    let today = view.usage.get(name).map_or(0, |u| u.tokens_today);
    if let Some(until) = limited {
        Some(Block::Limited(until))
    } else if a.budget_daily.is_some_and(|b| today >= b) {
        Some(Block::OverBudget)
    } else if state.is_some_and(|s| s.paused) {
        Some(Block::Paused)
    } else {
        None
    }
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

fn bind(paths: &Paths, name: &str, a: &AccountCfg) -> Pick {
    let claude_home = a.claude_home(paths);
    let env = claude_home
        .iter()
        .map(|h| ("CLAUDE_CONFIG_DIR".to_owned(), h.display().to_string()))
        .collect();
    Pick::Use(Bound {
        name: name.to_owned(),
        env,
        claude_home,
        integration: a.integration.clone(),
        credential: a.credential.clone(),
    })
}

/// The accounts of `runtime` that can take a launch of `project` now, best first: the project
/// pin, the global pin, then priority, lower 5 h usage and name.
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
            a.runtime == runtime && allows(a, project) && block(view, n, a, now).is_none()
        })
        .collect();
    out.sort_by_key(|(n, a)| (rank(n), a.priority, used(n), *n));
    out.into_iter().map(|(n, _)| n.clone()).collect()
}

/// Choose the account of a launch: the requested one or nothing; else the project pin, the
/// global pin, then priority, lower 5 h usage and name.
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
        return match block(view, name, a, now) {
            None => bind(paths, name, a),
            Some(Block::Limited(until)) => Pick::Hold(format!(
                "waiting: account {want} limited until {}",
                clock_time(until)
            )),
            Some(Block::OverBudget) => {
                Pick::Hold(format!("waiting: account {want} over budget_daily"))
            }
            Some(Block::Paused) => Pick::Hold(format!("waiting: account {want} paused")),
        };
    }

    let allowed: Vec<(&String, &AccountCfg)> = of_runtime
        .into_iter()
        .filter(|(_, a)| allows(a, project))
        .collect();
    if let Some(name) = eligible(cfg, view, runtime, project, now).first()
        && let Some((name, a)) = cfg.accounts.get_key_value(name)
    {
        return bind(paths, name, a);
    }

    if allowed.is_empty() {
        return Pick::Hold(format!(
            "waiting: no {runtime} account allows project {project}"
        ));
    }
    let blocks: Vec<Block> = allowed
        .iter()
        .filter_map(|(n, a)| block(view, n, a, now))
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
fn global_cfg(ctx: &SpawnCtx) -> Config {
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
    now: i64,
) -> Result<Vec<AccountView>> {
    let (view, live) = match store {
        Some(store) => view_and_live(store, cfg, paths, now).await?,
        None => Default::default(),
    };
    let mut rows = Vec::new();
    for (name, a) in &cfg.accounts {
        let state = view.states.get(name);
        let paused = state.is_some_and(|s| s.paused);
        let limited_until = state.and_then(|s| s.limited_until).filter(|u| *u > now);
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
        });
    }
    Ok(rows)
}

/// `account.ls`.
pub async fn rpc_ls(ctx: &SpawnCtx) -> Result<Vec<AccountView>> {
    let cfg = global_cfg(ctx);
    let now = ctx.clock.now().as_second();
    ls_rows(Some(&*ctx.store), &cfg, &ctx.paths, now).await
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
    let mut table = vec![head.map(str::to_owned)];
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
        table.push([
            r.name.clone(),
            r.runtime.clone(),
            r.priority.to_string(),
            state,
            r.tokens_5h.to_string(),
            r.tokens_7d.to_string(),
            format!("{}/{budget}", r.tokens_today),
            pins,
            r.live.to_string(),
        ]);
    }
    let width: [usize; 9] =
        std::array::from_fn(|i| table.iter().map(|row| row[i].len()).max().unwrap_or(0));
    let mut out = String::new();
    for row in &table {
        let line: String = row
            .iter()
            .zip(width)
            .map(|(cell, w)| format!("{cell:<w$}  "))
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
