//! The cswap multi-account tool. fleet only ever asks it to run claude on one of its accounts
//! and to list them (`list --json`).

use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use serde::Deserialize;
use tokio::process::Command;

use crate::clock::Clock;
use crate::config::Config;
use crate::{Error, Result};

/// What stands in for the claude binary to run it on the cswap account `selector` (a number or
/// an email): `cswap run` hands what follows `--` to claude itself.
pub fn run_prefix(bin: &str, selector: &str) -> Vec<String> {
    [bin, "run", selector, "--"].map(str::to_owned).to_vec()
}

/// How often the daemon reads `cswap list`.
const REFRESH_SECS: i64 = 60;
/// A reading older than this is stale; twice this and it is of no use.
const STALE_SECS: i64 = 300;
const TIMEOUT: Duration = Duration::from_secs(10);

/// One account of `cswap list`, with its windows.
#[derive(Debug, Clone, PartialEq)]
pub struct CswapAccount {
    pub number: u32,
    pub email: String,
    pub alias: Option<String>,
    /// Percent of the limit used.
    pub pct: f64,
    pub resets_at: Option<i64>,
    pub will_last: bool,
    pub disabled: bool,
    /// The `usageStatus` of an account cswap has no usage numbers for, not even old ones,
    /// or one of [`DEAD_LOGIN`].
    pub unknown_usage: Option<String>,
    /// An API key account, which `cswap run` refuses.
    pub api_key: bool,
    /// The default login of the machine: `cswap run` then runs plain claude.
    pub active: bool,
    pub five_hour: Option<FiveHour>,
}

/// The five-hour window of an account.
#[derive(Debug, Clone, PartialEq)]
pub struct FiveHour {
    /// Percent of the limit used.
    pub pct: f64,
    pub resets_at: Option<i64>,
}

/// `usageStatus` of an API key account.
const API_KEY: &str = "api_key";
/// `usageStatus` values of a login that only `cswap login` brings back.
pub(crate) const DEAD_LOGIN: [&str; 2] = ["relogin_required", "no_credentials"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Head {
    schema_version: u64,
}

#[derive(Deserialize)]
struct List {
    accounts: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    number: u32,
    email: String,
    alias: Option<String>,
    #[serde(default)]
    disabled: bool,
    enabled: Option<bool>,
    #[serde(rename = "usageStatus")]
    status: Option<String>,
    usage: Option<RowUsage>,
    /// The last successful reading, sent when `usage` is null.
    #[serde(rename = "lastGoodUsage")]
    last_good: Option<RowUsage>,
    #[serde(default)]
    active: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RowUsage {
    five_hour: Option<Window>,
    seven_day: Option<Window>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Window {
    pct: Option<f64>,
    resets_at: Option<String>,
    will_last_to_reset: Option<bool>,
}

/// The accounts of a `cswap list --json` output.
pub fn parse_list(json: &str) -> Result<Vec<CswapAccount>> {
    let bad = |e: serde_json::Error| Error::Other(format!("cswap list: {e}"));
    let head: Head = serde_json::from_str(json).map_err(bad)?;
    if head.schema_version != 1 {
        return Err(Error::Other(format!(
            "cswap list: schemaVersion {} is not supported",
            head.schema_version
        )));
    }
    let list: List = serde_json::from_str(json).map_err(bad)?;
    Ok(list
        .accounts
        .into_iter()
        .map(|r| {
            let dead = r.status.as_deref().is_some_and(|s| DEAD_LOGIN.contains(&s));
            // an old reading says nothing for a dead login
            let usage = r.usage.or(r.last_good.filter(|_| !dead));
            let (five, week) = usage.map_or((None, None), |u| (u.five_hour, u.seven_day));
            let pct = week.as_ref().and_then(|w| w.pct);
            let seconds = |w: &Window| {
                w.resets_at
                    .as_deref()
                    .and_then(|t| t.parse::<Timestamp>().ok())
                    .map(Timestamp::as_second)
            };
            let api_key = r.status.as_deref() == Some(API_KEY);
            CswapAccount {
                api_key,
                active: r.active,
                unknown_usage: (pct.is_none() && !api_key)
                    .then(|| r.status.unwrap_or_else(|| "no status".into())),
                number: r.number,
                email: r.email,
                alias: r.alias,
                pct: pct.unwrap_or(0.0),
                resets_at: week.as_ref().and_then(seconds),
                five_hour: five.and_then(|w| {
                    Some(FiveHour {
                        pct: w.pct?,
                        resets_at: seconds(&w),
                    })
                }),
                will_last: week.and_then(|w| w.will_last_to_reset).unwrap_or(true),
                disabled: r.disabled || r.enabled == Some(false),
            }
        })
        .collect())
}

/// The account a fleet `cswap` selector names: a number, else an email.
pub fn find<'a>(accts: &'a [CswapAccount], sel: &str) -> Option<&'a CswapAccount> {
    match sel.parse::<u32>() {
        Ok(n) => accts.iter().find(|a| a.number == n),
        Err(_) => accts.iter().find(|a| a.email.eq_ignore_ascii_case(sel)),
    }
}

/// What fleet last knows about the cswap accounts.
#[derive(Debug, Clone, PartialEq)]
pub enum CswapState {
    Ok(Vec<CswapAccount>),
    /// The last good reading, older than it should be.
    Stale(Vec<CswapAccount>),
    /// No read has finished yet: nothing is known to be wrong.
    NotRead,
    Unavailable(String),
}

pub trait CswapSource: Send + Sync {
    /// The cached reading: never runs anything.
    fn snapshot(&self) -> CswapState;
}

/// Where no daemon has set a source.
pub(crate) struct NotRead;

impl CswapSource for NotRead {
    fn snapshot(&self) -> CswapState {
        CswapState::NotRead
    }
}

#[derive(Default)]
struct Reading {
    good: Option<(i64, Vec<CswapAccount>)>,
    tried: Option<i64>,
    error: Option<String>,
    /// A `cswap list` is running.
    in_flight: bool,
}

fn lock(reading: &Mutex<Reading>) -> std::sync::MutexGuard<'_, Reading> {
    reading.lock().expect("cswap reading")
}

/// One `cswap list --json`, in a process group of its own and left to finish.
async fn list(bin: &str) -> std::result::Result<Vec<CswapAccount>, String> {
    let fail = |e: std::io::Error| match e.kind() {
        std::io::ErrorKind::NotFound => format!("{bin} not found"),
        _ => format!("{bin}: {e}"),
    };
    let child = Command::new(bin)
        .args(["list", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(fail)?;
    let out = child.wait_with_output().await.map_err(fail)?;
    if !out.status.success() {
        return Err(format!("{bin} list --json failed: {}", out.status));
    }
    parse_list(&String::from_utf8_lossy(&out.stdout)).map_err(|e| e.to_string())
}

/// `cswap list --json`, read in the background.
pub struct CommandSource {
    clock: Arc<dyn Clock>,
    timeout: Duration,
    reading: Arc<Mutex<Reading>>,
}

impl CommandSource {
    pub fn new(clock: Arc<dyn Clock>) -> CommandSource {
        CommandSource {
            clock,
            timeout: TIMEOUT,
            reading: Arc::default(),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> CommandSource {
        self.timeout = timeout;
        self
    }

    fn reading(&self) -> std::sync::MutexGuard<'_, Reading> {
        lock(&self.reading)
    }

    /// Read now, unless a read is already running. A failed read keeps the last good one.
    ///
    /// The command is never killed: `cswap list` refreshes tokens whose refresh grant works
    /// once, so a process stopped before it saves the new one logs the account out. The
    /// timeout only stops the wait; the result is taken when it lands.
    pub async fn refresh(&self, bin: &str) {
        {
            let mut reading = self.reading();
            if reading.in_flight {
                return;
            }
            reading.in_flight = true;
            reading.tried = Some(self.clock.now().as_second());
        }
        let (bin, reading, clock) = (bin.to_owned(), self.reading.clone(), self.clock.clone());
        let task = tokio::spawn({
            let bin = bin.clone();
            async move {
                let read = list(&bin).await;
                let now = clock.now().as_second();
                let mut reading = lock(&reading);
                reading.in_flight = false;
                match read {
                    Ok(accounts) => {
                        reading.good = Some((now, accounts));
                        reading.error = None;
                    }
                    Err(why) => {
                        tracing::warn!(error = %why, "cswap list failed");
                        reading.error = Some(why);
                    }
                }
            }
        });
        if tokio::time::timeout(self.timeout, task).await.is_err() {
            let mut reading = self.reading();
            if reading.in_flight {
                let why = format!("{bin} list --json timed out (still running)");
                tracing::warn!(error = %why, "cswap list is slow");
                reading.error = Some(why);
            }
        }
    }

    /// Read when an account of `cfg` uses cswap and the last attempt is a minute old.
    pub async fn poll(&self, cfg: &Config) {
        if !cfg.accounts.values().any(|a| a.cswap.is_some()) {
            return;
        }
        let now = self.clock.now().as_second();
        let due = self.reading().tried.is_none_or(|t| now - t >= REFRESH_SECS);
        if due {
            self.refresh(&cfg.cswap.bin).await;
        }
    }
}

impl CswapSource for CommandSource {
    fn snapshot(&self) -> CswapState {
        let now = self.clock.now().as_second();
        let reading = self.reading();
        match &reading.good {
            Some((at, accounts)) if now - at <= STALE_SECS => CswapState::Ok(accounts.clone()),
            Some((at, accounts)) if now - at <= 2 * STALE_SECS => {
                CswapState::Stale(accounts.clone())
            }
            None if reading.error.is_none() => CswapState::NotRead,
            _ => CswapState::Unavailable(
                reading
                    .error
                    .clone()
                    .unwrap_or_else(|| "no recent reading".into()),
            ),
        }
    }
}
