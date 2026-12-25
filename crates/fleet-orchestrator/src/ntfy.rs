//! Optional ntfy push channel for owner alerts. A listener task follows the event log and
//! posts NEEDS_OWNER, BLOCKED and `review_added` events to an ntfy topic. It runs apart from
//! the Rex/osascript path, so a slow or dead ntfy server never delays a local alert.
//! The topic and token are `op://` references resolved through [`SecretSource`]; neither
//! (nor the URL, which holds the topic) ever reaches a log line or an error.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use crate::clock::Clock;
use crate::config::{NtfyCfg, NtfyWhen};
use crate::hosts::{OWN_RUNS_REASON, SKEWED_REASON, STRANDED_REASON, UNLISTED_REASON};
use crate::redact::redact;
use crate::reviewq::Reason;
use crate::secrets::SecretSource;
use crate::store::{EventFilter, EventRow, RunId, Store};

/// Wire kind of the event Task 14's review queue emits when an item is added.
pub const REVIEW_ADDED: &str = "review_added";
/// Channel name in `notified`.
const CHANNEL: &str = "ntfy";
/// The hourly summary lives on its own channel so it never eats into the cap.
const SUMMARY_CHANNEL: &str = "ntfy-summary";
const SUMMARY_TEXT: &str = "fleet: more alerts held, see the dash";
const BODY_CHARS: usize = 200;

/// Is the owner away from the machine?
pub trait AwayProbe: Send + Sync {
    /// `Some(true)` away (idle for `after` or screen locked), `Some(false)` present,
    /// `None` unknown (treated as away).
    fn away(&self, after: Duration) -> Option<bool>;
}

/// `ioreg -c IOHIDSystem` (`HIDIdleTime`, ns) and `ioreg -n Root -d1`
/// (`CGSSessionScreenIsLocked = Yes`).
pub struct IoregAway {
    bin: PathBuf,
    env: Vec<(String, String)>,
}

impl IoregAway {
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: bin.into(),
            env: Vec::new(),
        }
    }

    /// Extra environment for the `ioreg` child (tests steer the fixture with it).
    pub fn with_env(mut self, env: Vec<(String, String)>) -> Self {
        self.env = env;
        self
    }

    /// Binary from `FLEET_IOREG_BIN`, else `ioreg`.
    pub fn from_env() -> Self {
        Self::new(std::env::var_os("FLEET_IOREG_BIN").unwrap_or_else(|| "ioreg".into()))
    }

    fn run(&self, args: &[&str]) -> Option<String> {
        let out = Command::new(&self.bin)
            .args(args)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    }

    fn locked(&self) -> Option<bool> {
        let s = self.run(&["-n", "Root", "-d1"])?;
        // the key sits inside the one-line `"IOConsoleUsers" = ({...})` dict
        let flat: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        Some(flat.contains("\"CGSSessionScreenIsLocked\"=Yes"))
    }

    fn idle(&self) -> Option<Duration> {
        let s = self.run(&["-c", "IOHIDSystem"])?;
        let line = s.lines().find(|l| l.contains("\"HIDIdleTime\""))?;
        let ns: u64 = line.split('=').nth(1)?.trim().parse().ok()?;
        Some(Duration::from_nanos(ns))
    }
}

impl AwayProbe for IoregAway {
    fn away(&self, after: Duration) -> Option<bool> {
        if self.locked() == Some(true) {
            return Some(true);
        }
        self.idle().map(|d| d >= after)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Push {
    pub project: String,
    pub ticket: String,
    pub run_id: RunId,
    /// The event wire kind (`NEEDS_OWNER`, `BLOCKED`) or `review`.
    pub reason: String,
    pub text: String,
    pub url: Option<String>,
    pub high: bool,
    /// Dedupe key: the NEEDS_OWNER reason (the rex slot key) so one slot clears both channels
    /// (a host's notice adds the host and the event id, a manager crash loop the project and
    /// the event id);
    /// `BLOCKED:<reason>`; `review:#<n>`.
    pub dedupe: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendResult {
    Sent,
    Deduped,
    Capped,
    Summary,
    NotAway,
    Disabled,
    Offline,
    Failed(String),
}

fn detail(e: &EventRow) -> String {
    match &e.payload {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(v) => v
            .get("detail")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_owned(),
        None => String::new(),
    }
}

/// The push an event asks for, if any. `Ntfy::send` still applies the `events` filter.
pub fn push_for(e: &EventRow) -> Option<Push> {
    let detail = detail(e);
    // Public topic: the body never carries free text (decision 7).
    let text;
    let (reason, high, dedupe, url) = match e.kind.as_str() {
        "NEEDS_OWNER" => {
            let key = detail.split(": ").next().unwrap_or("").to_owned();
            text = key.clone();
            // These notices have no run: each host or project and each period is its own
            // alert, and the event id tells the periods apart.
            let subject = match key.as_str() {
                _ if e.run_id.is_some() => None,
                STRANDED_REASON | SKEWED_REASON | UNLISTED_REASON | OWN_RUNS_REASON => {
                    Some(&e.ticket)
                }
                k if k == Reason::ManagerCrashLoop.as_str() => Some(&e.project),
                _ => None,
            };
            let slot = match subject {
                Some(s) => format!("{key}:{}:{}", s.as_deref().unwrap_or("-"), e.id),
                None => key,
            };
            ("NEEDS_OWNER", true, slot, None)
        }
        "BLOCKED" => {
            let key = format!("BLOCKED:{}", detail.split(": ").next().unwrap_or(""));
            text = "blocked".into();
            ("BLOCKED", true, key, None)
        }
        REVIEW_ADDED => {
            let n = detail.split_whitespace().next().unwrap_or("");
            text = detail.clone();
            let url = e
                .payload
                .as_ref()
                .and_then(|p| p.get("url"))
                .and_then(serde_json::Value::as_str)
                .filter(|u| !u.is_empty())
                .map(str::to_owned);
            ("review", false, format!("review:{n}"), url)
        }
        _ => return None,
    };
    Some(Push {
        project: e.project.clone().unwrap_or_else(|| "fleet".into()),
        ticket: e.ticket.clone().unwrap_or_else(|| "-".into()),
        run_id: e.run_id.unwrap_or(0),
        reason: reason.into(),
        text,
        url,
        high,
        dedupe,
    })
}

/// Header values must be visible ASCII.
fn header_safe(s: &str) -> String {
    redact(s)
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_ascii_control() {
                c
            } else {
                '?'
            }
        })
        .collect()
}

pub struct Ntfy {
    cfg: NtfyCfg,
    secrets: Arc<dyn SecretSource>,
    http: reqwest::Client,
    away: Arc<dyn AwayProbe>,
    retry_delay: Duration,
}

impl Ntfy {
    pub fn new(cfg: NtfyCfg, secrets: Arc<dyn SecretSource>, away: Arc<dyn AwayProbe>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_default();
        Self {
            cfg,
            secrets,
            http,
            away,
            retry_delay: Duration::from_secs(2),
        }
    }

    /// Pause before the single retry (default 2 s).
    pub fn with_retry_delay(mut self, d: Duration) -> Self {
        self.retry_delay = d;
        self
    }

    pub fn cfg(&self) -> &NtfyCfg {
        &self.cfg
    }

    async fn resolve(&self, reference: &str) -> Result<String, String> {
        let (secrets, r) = (self.secrets.clone(), reference.to_owned());
        match tokio::task::spawn_blocking(move || secrets.read(&r)).await {
            Ok(Ok(v)) => Ok(v.trim().to_owned()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("secret lookup panicked".into()),
        }
    }

    async fn credentials(&self) -> Result<(String, Option<String>), String> {
        if self.cfg.topic.is_empty() {
            return Err("ntfy.topic is not set".into());
        }
        let topic = self
            .resolve(&self.cfg.topic)
            .await
            .map_err(|e| format!("ntfy topic: {e}"))?;
        if topic.is_empty() {
            return Err("ntfy topic is empty".into());
        }
        let token = if self.cfg.token.is_empty() {
            None
        } else {
            Some(
                self.resolve(&self.cfg.token)
                    .await
                    .map_err(|e| format!("ntfy token: {e}"))?,
            )
        };
        Ok((topic, token))
    }

    /// One POST, one retry. Errors are generic strings: reqwest's own text holds the URL.
    async fn post(
        &self,
        topic: &str,
        token: Option<&str>,
        headers: &[(&str, String)],
        body: String,
    ) -> Result<(), String> {
        let url = format!("{}/{}", self.cfg.server.trim_end_matches('/'), topic);
        let mut last = String::new();
        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(self.retry_delay).await;
            }
            let mut rb = self.http.post(&url).body(body.clone());
            for (k, v) in headers {
                rb = rb.header(*k, v);
            }
            if let Some(t) = token {
                rb = rb.header("Authorization", format!("Bearer {t}"));
            }
            last = match rb.send().await {
                Ok(r) if r.status().is_success() => return Ok(()),
                Ok(r) => format!("ntfy answered {}", r.status().as_u16()),
                Err(e) if e.is_timeout() => "ntfy request timed out".into(),
                Err(e) if e.is_connect() => "cannot reach the ntfy server".into(),
                Err(_) => "ntfy request failed".into(),
            };
        }
        tracing::warn!(error = %last, "ntfy push failed");
        Err(last)
    }

    pub async fn send(
        &self,
        store: &dyn Store,
        clock: &dyn Clock,
        net_up: Option<bool>,
        p: &Push,
    ) -> SendResult {
        if !self.cfg.enabled || !self.cfg.events.contains(&p.reason) {
            return SendResult::Disabled;
        }
        if net_up == Some(false) {
            return SendResult::Offline;
        }
        if self.cfg.when == NtfyWhen::Away {
            let (probe, after) = (self.away.clone(), self.cfg.away_after);
            let away = tokio::task::spawn_blocking(move || probe.away(after))
                .await
                .ok()
                .flatten()
                .unwrap_or(true);
            if !away {
                return SendResult::NotAway;
            }
        }
        let (topic, token) = match self.credentials().await {
            Ok(c) => c,
            Err(e) => return SendResult::Failed(e),
        };
        let now = clock.now().as_second();
        // Count before inserting, so the cap is exact: the max_per_hour-th push goes out and
        // the next one is held.
        let sent = match store.count_notified_since(CHANNEL, now - 3600).await {
            Ok(n) => n,
            Err(e) => return SendResult::Failed(format!("store: {e}")),
        };
        if sent >= self.cfg.max_per_hour {
            let hour = format!("ntfy-summary:{}", now / 3600);
            return match store.notify_once_on(0, &hour, SUMMARY_CHANNEL).await {
                Ok(true) => {
                    let h = [
                        ("Title", "fleet".to_owned()),
                        ("Priority", "default".to_owned()),
                        ("Tags", "summary".to_owned()),
                    ];
                    match self
                        .post(&topic, token.as_deref(), &h, SUMMARY_TEXT.into())
                        .await
                    {
                        Ok(()) => SendResult::Summary,
                        Err(_) => SendResult::Capped,
                    }
                }
                _ => SendResult::Capped,
            };
        }
        match store.notify_once_on(p.run_id, &p.dedupe, CHANNEL).await {
            Ok(true) => {}
            Ok(false) => return SendResult::Deduped,
            Err(e) => return SendResult::Failed(format!("store: {e}")),
        }
        let mut headers = vec![
            ("Title", header_safe(&format!("{} {}", p.project, p.ticket))),
            (
                "Priority",
                if p.high { "high" } else { "default" }.to_owned(),
            ),
            ("Tags", header_safe(&p.reason.to_lowercase())),
        ];
        // Click only for web urls: a file path would leak the owner's layout to the ntfy server
        if let Some(u) = p
            .url
            .as_ref()
            .filter(|u| u.starts_with("http://") || u.starts_with("https://"))
        {
            headers.push(("Click", header_safe(u)));
        }
        let body: String = redact(&p.text).chars().take(BODY_CHARS).collect();
        match self.post(&topic, token.as_deref(), &headers, body).await {
            Ok(()) => SendResult::Sent,
            Err(e) => SendResult::Failed(e),
        }
    }

    /// `fleet notify test --ntfy`: one direct message, no filters, dedupe or cap.
    pub async fn test(&self) -> Result<(), String> {
        if !self.cfg.enabled {
            return Err("ntfy is not enabled".into());
        }
        let (topic, token) = self.credentials().await?;
        let h = [
            ("Title", "fleet".to_owned()),
            ("Priority", "default".to_owned()),
            ("Tags", "test".to_owned()),
        ];
        self.post(
            &topic,
            token.as_deref(),
            &h,
            "fleet: test notification".into(),
        )
        .await
    }
}

/// A decision filed through `raise_needs_owner` (reason in `DECISION_REASONS`) emits both
/// NEEDS_OWNER and `review_added` (payload `reason` = the same reason) for one run. One push
/// per decision: once one of the pair was actually sent, the other, seen within `PAIR_WINDOW`,
/// is skipped. A half that was filtered, deduped, capped or failed records nothing.
/// The listener hands NEEDS_OWNER over first within a batch, so the high-priority one wins.
#[derive(Default)]
pub struct Pairing {
    sent: std::collections::HashMap<PairKey, i64>,
}

const PAIR_WINDOW: i64 = 60;

/// `(project, run, reason, is_review)`. A decision without a run (a manager crash loop) pairs on
/// its project.
type PairKey = (Option<String>, Option<RunId>, String, bool);

/// The key when `e` is half of a decision pair.
fn pair_key(e: &EventRow) -> Option<PairKey> {
    let (project, run) = (e.project.clone(), e.run_id);
    if project.is_none() && run.is_none() {
        return None;
    }
    match e.kind.as_str() {
        "NEEDS_OWNER" => {
            let d = detail(e);
            let reason = d.split(": ").next().unwrap_or("");
            crate::reviewq::is_decision(reason).then(|| {
                (
                    project,
                    run,
                    crate::reviewq::normalize(reason).to_owned(),
                    false,
                )
            })
        }
        REVIEW_ADDED => {
            let reason = e.payload.as_ref()?.get("reason")?.as_str()?;
            Some((
                project,
                run,
                crate::reviewq::normalize(reason).to_owned(),
                true,
            ))
        }
        _ => None,
    }
}

impl Pairing {
    /// `true` when the other half of `e`'s decision was already pushed.
    pub fn skip(&mut self, e: &EventRow, now: i64) -> bool {
        self.sent.retain(|_, ts| now - *ts <= PAIR_WINDOW);
        pair_key(e).is_some_and(|(project, run, reason, review)| {
            self.sent.contains_key(&(project, run, reason, !review))
        })
    }

    /// `e` was pushed (`SendResult::Sent`).
    pub fn sent(&mut self, e: &EventRow, now: i64) {
        if let Some(k) = pair_key(e) {
            self.sent.insert(k, now);
        }
    }
}

/// Follow the event log and push. Starts at the current end, so old events never replay.
pub async fn run_listener(
    ntfy: Arc<Ntfy>,
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    poll: Duration,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut cursor = store.max_event_id().await.ok().flatten().unwrap_or(0);
    let mut pairing = Pairing::default();
    let mut tick = tokio::time::interval(poll);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = tick.tick() => {}
        }
        let rows = match store
            .events_after(cursor, EventFilter::default(), 200)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "ntfy listener cannot read events");
                continue;
            }
        };
        cursor = rows.iter().map(|e| e.id).fold(cursor, i64::max);
        // NEEDS_OWNER before review_added, so a decision's pair keeps the high-priority push
        let (reviews, rest): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|e| e.kind == REVIEW_ADDED);
        for e in rest.into_iter().chain(reviews) {
            let Some(p) = push_for(&e) else { continue };
            // a run of the hub is the hub's to push
            if p.run_id != 0 && matches!(store.link_launch_of_run(p.run_id).await, Ok(Some(_))) {
                continue;
            }
            if pairing.skip(&e, clock.now().as_second()) {
                continue;
            }
            let net =
                tokio::task::spawn_blocking(
                    || crate::power::network_up(&crate::power::route_bin()),
                )
                .await
                .ok()
                .flatten();
            let r = ntfy.send(&*store, &*clock, net, &p).await;
            if r == SendResult::Sent {
                pairing.sent(&e, clock.now().as_second());
            }
            tracing::debug!(result = ?std::mem::discriminant(&r), "ntfy push handled");
        }
    }
}
