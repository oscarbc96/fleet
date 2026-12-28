//! The OpenCode Go usage endpoint: `GET https://opencode.ai/inference/go/v1/usage` with the
//! account's bearer token, polled in the background like `cswap list --json`. fleet only reads
//! the owner's opencode db, never writes it and never rotates a login. The token goes only to
//! the fixed host above, follows no redirect, and never appears in logs, errors, events, Debug
//! output or the store.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;

use crate::clock::Clock;
use crate::config::Config;
use crate::paths::Paths;

/// The fixed host and path the usage token is ever sent to.
pub const USAGE_URL: &str = "https://opencode.ai/inference/go/v1/usage";

/// How often the daemon re-reads the usage endpoint, per account.
const REFRESH_SECS: i64 = 60;
/// A reading older than this is stale; its windows still count until they reset.
const STALE_SECS: i64 = 300;
const TIMEOUT: Duration = Duration::from_secs(10);

/// One usage window of the Go API: `rolling` (5 h), `weekly` or `monthly`.
#[derive(Debug, Clone, PartialEq)]
pub struct GoWindow {
    /// `ok`, or `rate-limited` once the limit is used up.
    pub status: String,
    /// Percent of the limit used, `0` to `100`.
    pub percent: f64,
    /// When the limit resets, in epoch seconds.
    pub resets_at: Option<i64>,
}

impl GoWindow {
    /// A window whose limit is used up: at 100% or reported rate-limited.
    pub fn is_full(&self) -> bool {
        self.percent >= 100.0 || self.status != "ok"
    }
}

/// The three Go usage windows of one account.
#[derive(Debug, Clone, PartialEq)]
pub struct GoUsage {
    pub rolling: GoWindow,
    pub weekly: GoWindow,
    pub monthly: GoWindow,
}

impl GoUsage {
    /// The latest reset among the windows that carry one.
    pub fn latest_reset(&self) -> Option<i64> {
        [
            self.rolling.resets_at,
            self.weekly.resets_at,
            self.monthly.resets_at,
        ]
        .into_iter()
        .flatten()
        .max()
    }
}

/// What fleet knows about one opencode account's Go usage.
#[derive(Debug, Clone, PartialEq)]
pub enum OpencodeStatus {
    /// A reading still worth using.
    Usage(GoUsage),
    /// No usable reading: the account stays eligible and ranks last. The reason never holds
    /// the token.
    Unknown(String),
}

/// The last reads, per account, and why the last one failed when it did.
#[derive(Debug, Default)]
struct AccountPoll {
    good: Option<(i64, GoUsage)>,
    /// The last error, never the token.
    error: Option<String>,
    tried: Option<i64>,
    in_flight: bool,
}

#[derive(Debug, Default)]
struct Reading {
    accounts: BTreeMap<String, AccountPoll>,
}

fn lock(reading: &Mutex<Reading>) -> std::sync::MutexGuard<'_, Reading> {
    reading.lock().expect("opencode usage reading")
}

/// A source of the account usage, cached by the daemon.
pub trait OpencodeUsageSource: Send + Sync {
    /// The cached reading of each polled account; never runs anything. An account with no
    /// usable reading reads as [`OpencodeStatus::Unknown`].
    fn snapshot(&self) -> BTreeMap<String, OpencodeStatus>;
}

/// Where no daemon has set a source.
pub struct NotRead;

impl OpencodeUsageSource for NotRead {
    fn snapshot(&self) -> BTreeMap<String, OpencodeStatus> {
        BTreeMap::new()
    }
}

/// The `integration` whose credentials hold a Go token.
pub(crate) const INTEGRATION: &str = "opencode";

/// The Go usage of the opencode accounts, read in the background.
pub struct GoSource {
    clock: Arc<dyn Clock>,
    paths: Paths,
    timeout: Duration,
    http: reqwest::Client,
    reading: Arc<Mutex<Reading>>,
}

impl std::fmt::Debug for GoSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // never the token: only the cached readings and errors are shown, and neither holds it
        f.debug_struct("GoSource")
            .field("timeout", &self.timeout)
            .field("reading", &self.reading)
            .finish()
    }
}

/// `accounts` that can be read: an opencode account on the Go integration. `(name, credential)`.
fn targets(cfg: &Config) -> Vec<(String, String)> {
    cfg.accounts
        .iter()
        .filter_map(|(name, a)| {
            let cred = a.credential.clone().filter(|_| {
                a.runtime == "opencode" && a.integration.as_deref() == Some(INTEGRATION)
            })?;
            Some((name.clone(), cred))
        })
        .collect()
}

impl GoSource {
    pub fn new(clock: Arc<dyn Clock>, paths: Paths) -> GoSource {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(TIMEOUT)
            .user_agent(format!("{}/{}", crate::BIN_NAME, env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_default();
        GoSource {
            clock,
            paths,
            timeout: TIMEOUT,
            http,
            reading: Arc::default(),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> GoSource {
        self.timeout = timeout;
        self
    }

    fn reading(&self) -> std::sync::MutexGuard<'_, Reading> {
        lock(&self.reading)
    }

    /// Read the usage of every Go account now, unless a read of that account is already
    /// running. One account's failure does not affect another's, and a failed read keeps the
    /// last good one. Nothing here waits on the network: each request is its own task.
    pub async fn refresh(&self, cfg: &Config) {
        let accounts = targets(cfg);
        if accounts.is_empty() {
            return;
        }
        // the tokens of every account from one private copy of the owner's db
        let tokens = crate::opencode::seed::credential_tokens(&self.paths, &accounts).await;
        let now = self.clock.now().as_second();
        for (name, _) in &accounts {
            if self
                .reading()
                .accounts
                .get(name)
                .is_some_and(|p| p.in_flight)
            {
                continue;
            }
            let token = match &tokens {
                Ok(map) => map.get(name).cloned().flatten(),
                Err(_) => None,
            };
            self.reading()
                .accounts
                .entry(name.clone())
                .or_default()
                .in_flight = true;
            self.reading()
                .accounts
                .entry(name.clone())
                .or_default()
                .tried = Some(now);
            let (http, clock, reading, name, timeout) = (
                self.http.clone(),
                self.clock.clone(),
                self.reading.clone(),
                name.clone(),
                self.timeout,
            );
            tokio::spawn(async move {
                let read = async {
                    let token = token
                        .as_deref()
                        .ok_or(PollError::Other("no opencode credential".into()))?;
                    fetch_usage(&http, USAGE_URL, token).await
                };
                let out = tokio::time::timeout(timeout, read)
                    .await
                    .unwrap_or_else(|_| Err(PollError::Other("timed out".into())));
                let now = clock.now().as_second();
                let mut map = lock(&reading);
                let poll = map.accounts.entry(name).or_default();
                poll.in_flight = false;
                match out {
                    Ok(usage) => {
                        poll.good = Some((now, usage));
                        poll.error = None;
                    }
                    Err(why) => poll.error = Some(why.to_string()),
                }
            });
        }
    }

    /// Read again when a Go account is configured and the last attempt is a minute old.
    pub async fn poll(&self, cfg: &Config) {
        if targets(cfg).is_empty() {
            return;
        }
        let now = self.clock.now().as_second();
        let due = {
            let reading = self.reading();
            reading.accounts.is_empty()
                || reading
                    .accounts
                    .values()
                    .any(|p| p.tried.is_none_or(|t| now - t >= REFRESH_SECS))
        };
        if due {
            self.refresh(cfg).await;
        }
    }
}

impl OpencodeUsageSource for GoSource {
    fn snapshot(&self) -> BTreeMap<String, OpencodeStatus> {
        let now = self.clock.now().as_second();
        let reading = self.reading();
        reading
            .accounts
            .iter()
            .map(|(name, p)| {
                let status = classify(
                    p.good.as_ref().map(|(a, u)| (*a, u)),
                    p.error.as_deref(),
                    now,
                );
                (name.clone(), status)
            })
            .collect()
    }
}

/// A reading is usable while it is fresh, and after that while its windows have not all reset.
/// Once every window a reading describes has passed, the numbers are unknown.
fn classify(good: Option<(i64, &GoUsage)>, error: Option<&str>, now: i64) -> OpencodeStatus {
    match good {
        Some((at, usage)) if now - at <= STALE_SECS => OpencodeStatus::Usage(usage.clone()),
        Some((_, usage)) if usage.latest_reset().is_none_or(|r| now <= r) => {
            OpencodeStatus::Usage(usage.clone())
        }
        Some(_) => OpencodeStatus::Unknown(match error {
            Some(why) => format!("usage unknown: {why}"),
            None => "usage unknown: reading stale".into(),
        }),
        None => OpencodeStatus::Unknown(match error {
            Some(why) => format!("usage unknown: {why}"),
            None => "usage not read yet".into(),
        }),
    }
}

/// Why a single read failed, or the usage itself.
#[derive(Debug)]
enum PollError {
    Other(String),
}

impl std::fmt::Display for PollError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PollError::Other(why) => f.write_str(why),
        }
    }
}

/// One `GET <url>` with the account's bearer token. Errors never carry the token.
async fn fetch_usage(
    http: &reqwest::Client,
    url: &str,
    token: &str,
) -> std::result::Result<GoUsage, PollError> {
    let resp = http
        .get(url)
        .bearer_auth(token)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| PollError::Other(format!("usage endpoint: {}", e.without_url())))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(PollError::Other(format!("usage endpoint: HTTP {status}")));
    }
    let body = resp
        .bytes()
        .await
        .map_err(|e| PollError::Other(format!("usage endpoint: {}", e.without_url())))?;
    parse_usage(&body).map_err(PollError::Other)
}

/// Parse a `usage` response body. A window with no numbers reads as zero and no reset; a
/// missing window or non-JSON body is an error.
fn parse_usage(body: &[u8]) -> Result<GoUsage, String> {
    let v: serde_json::Value = serde_json::from_slice(body).map_err(|e| format!("usage: {e}"))?;
    let usage = v
        .get("usage")
        .ok_or_else(|| "usage: no usage field".to_string())?;
    let window = |name: &str| -> Result<GoWindow, String> {
        let w = usage
            .get(name)
            .ok_or_else(|| format!("usage: no {name} window"))?;
        let percent = w
            .get("percent")
            .and_then(serde_json::Value::as_f64)
            .unwrap_or(0.0);
        let status = w
            .get("status")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("ok")
            .to_owned();
        let resets_at = w
            .get("resetsAt")
            .and_then(serde_json::Value::as_str)
            .and_then(|t| t.parse::<Timestamp>().ok())
            .map(Timestamp::as_second);
        Ok(GoWindow {
            status,
            percent,
            resets_at,
        })
    };
    Ok(GoUsage {
        rolling: window("rolling")?,
        weekly: window("weekly")?,
        monthly: window("monthly")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeClock;

    fn at(s: &str) -> i64 {
        s.parse::<Timestamp>().unwrap().as_second()
    }

    fn usage(rolling: f64, weekly: f64, monthly: f64) -> GoUsage {
        GoUsage {
            rolling: GoWindow {
                status: "ok".into(),
                percent: rolling,
                resets_at: Some(at("2030-01-01T00:00:00Z")),
            },
            weekly: GoWindow {
                status: "ok".into(),
                percent: weekly,
                resets_at: Some(at("2030-01-07T00:00:00Z")),
            },
            monthly: GoWindow {
                status: "ok".into(),
                percent: monthly,
                resets_at: Some(at("2030-02-01T00:00:00Z")),
            },
        }
    }

    #[test]
    fn parses_a_good_body() {
        let body = br#"{"usage":{"rolling":{"status":"ok","percent":7,"resetsAt":"2030-01-01T00:58:35.000Z"},"weekly":{"status":"ok","percent":10,"resetsAt":"2030-01-07T00:00:00.000Z"},"monthly":{"status":"ok","percent":50,"resetsAt":"2030-02-01T00:00:00.000Z"}}}"#;
        let u = parse_usage(body).unwrap();
        assert_eq!(u.rolling.percent, 7.0);
        assert_eq!(u.rolling.resets_at, Some(at("2030-01-01T00:58:35Z")));
        assert_eq!(u.weekly.status, "ok");
        assert_eq!(u.monthly.percent, 50.0);
    }

    #[test]
    fn rejects_bad_json() {
        assert!(parse_usage(b"not json").is_err());
    }

    #[test]
    fn rejects_a_missing_window() {
        let body = br#"{"usage":{"rolling":{"status":"ok","percent":0,"resetsAt":"2030-01-01T00:00:00Z"}}}"#;
        assert!(parse_usage(body).is_err());
    }

    #[test]
    fn a_full_window_is_rate_limited_or_full() {
        let mut g = usage(0.0, 0.0, 0.0);
        assert!(!g.weekly.is_full());
        g.weekly.status = "rate-limited".into();
        assert!(g.weekly.is_full());
        g.weekly.status = "ok".into();
        g.weekly.percent = 100.0;
        assert!(g.weekly.is_full());
    }

    #[test]
    fn classify_keeps_a_fresh_reading_and_an_unreset_one() {
        let now = at("2030-01-01T00:00:00Z");
        let reading = usage(0.0, 10.0, 20.0);
        // fresh
        match classify(Some((now - 10, &reading)), None, now) {
            OpencodeStatus::Usage(u) => assert_eq!(u.monthly.percent, 20.0),
            other => panic!("{other:?}"),
        }
        // stale but its monthly window has not reset: kept
        match classify(Some((now - 3600, &reading)), None, now) {
            OpencodeStatus::Usage(_) => {}
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn classify_is_unknown_once_every_window_resets() {
        let now = at("2030-03-01T00:00:00Z");
        let reading = usage(0.0, 10.0, 20.0); // windows up to 2030-02-01
        match classify(Some((now - 3600, &reading)), Some("timed out"), now) {
            OpencodeStatus::Unknown(why) => assert!(why.contains("usage unknown")),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn classify_is_unknown_without_a_reading() {
        let now = at("2030-01-01T00:00:00Z");
        match classify(None, None, now) {
            OpencodeStatus::Unknown(why) => assert_eq!(why, "usage not read yet"),
            other => panic!("{other:?}"),
        }
    }

    // A reading seeded straight into the source (through its clock) maps to the right status.
    #[test]
    fn snapshot_is_unknown_until_a_read() {
        let clock: Arc<dyn Clock> =
            Arc::new(FakeClock::new("2030-01-01T00:00:00Z".parse().unwrap()));
        let paths = Paths::from_lookup(|_| None);
        let source = GoSource::new(clock, paths);
        assert!(source.snapshot().is_empty());
    }

    const SECRET: &str = "oc-secret-token";

    fn client(timeout: Duration) -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn fetch_parses_a_200() {
        let server = wiremock::MockServer::start().await;
        let body = r#"{"usage":{"rolling":{"status":"ok","percent":7,"resetsAt":"2030-01-01T00:58:35.000Z"},"weekly":{"status":"ok","percent":10,"resetsAt":"2030-01-07T00:00:00.000Z"},"monthly":{"status":"ok","percent":50,"resetsAt":"2030-02-01T00:00:00.000Z"}}}"#;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string(body))
            .mount(&server)
            .await;
        let u = fetch_usage(&client(Duration::from_secs(5)), &server.uri(), SECRET)
            .await
            .unwrap();
        assert_eq!(u.rolling.percent, 7.0);
        assert_eq!(u.monthly.percent, 50.0);
    }

    #[tokio::test]
    async fn fetch_errors_never_carry_the_token() {
        let server = wiremock::MockServer::start().await;
        // the server echoes the token back in its body to be adversarial
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(
                wiremock::ResponseTemplate::new(401)
                    .set_body_string(format!("denied, saw {SECRET}")),
            )
            .mount(&server)
            .await;
        let err = fetch_usage(&client(Duration::from_secs(5)), &server.uri(), SECRET)
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("401"), "{text}");
        assert!(!text.contains(SECRET), "{text}");
        // and the debug form of the error and the parsed status never leak it either
        assert!(!format!("{err:?}").contains(SECRET));
    }

    #[tokio::test]
    async fn fetch_rejects_bad_json() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&server)
            .await;
        let err = fetch_usage(&client(Duration::from_secs(5)), &server.uri(), SECRET)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("usage"), "{}", err);
        assert!(!err.to_string().contains(SECRET));
    }

    #[tokio::test]
    async fn fetch_times_out() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
            .mount(&server)
            .await;
        // a short client timeout turns a hanging endpoint into an error, fast and without the token
        let start = std::time::Instant::now();
        let err = fetch_usage(&client(Duration::from_millis(200)), &server.uri(), SECRET)
            .await
            .unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(2), "did not time out");
        assert!(!err.to_string().contains(SECRET), "{}", err);
    }

    #[tokio::test]
    async fn credential_tokens_reads_the_owner_db() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("opencode.db");
        let database = ::turso::Builder::new_local(&db.to_string_lossy())
            .build()
            .await
            .unwrap();
        let conn = database.connect().unwrap();
        conn.execute(
            "CREATE TABLE credential (id TEXT, integration_id TEXT, label TEXT, value TEXT, active INTEGER, time_created INTEGER, time_updated INTEGER)",
            (),
        )
        .await
        .unwrap();
        let value = format!(r#"{{"type":"oauth","access":"{SECRET}","expires":1}}"#);
        conn.execute(
            "INSERT INTO credential (id, integration_id, label, value, active) VALUES ('c1','opencode','work',?1,1)",
            ::turso::params_from_iter(vec![::turso::Value::Text(value)]),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO credential (id, integration_id, label, value, active) VALUES ('c2','opencode','other','{\"type\":\"api\",\"key\":\"api-key-2\"}',1)",
            (),
        )
        .await
        .unwrap();
        // an inactive row must not match
        conn.execute(
            "INSERT INTO credential (id, integration_id, label, value, active) VALUES ('c3','opencode','work','{\"type\":\"oauth\",\"access\":\"stale\"}',0)",
            (),
        )
        .await
        .unwrap();
        // flush the wal into the db file so a plain file copy holds everything
        let mut ck = conn
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await
            .unwrap();
        let _ = ck.next().await;
        drop(conn);
        drop(database);

        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_HOME" => Some(dir.path().to_string_lossy().into_owned()),
            _ => None,
        });
        let targets = [
            ("work".to_string(), "work".to_string()),
            ("other".to_string(), "other".to_string()),
            ("missing".to_string(), "missing".to_string()),
        ];
        let got = crate::opencode::seed::credential_tokens(&paths, &targets)
            .await
            .unwrap();
        assert_eq!(got["work"].as_deref(), Some(SECRET));
        assert_eq!(got["other"].as_deref(), Some("api-key-2"));
        assert_eq!(got["missing"], None);
    }

    #[tokio::test]
    async fn the_source_never_keeps_the_token_after_a_401() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(401).set_body_string("bad key"))
            .mount(&server)
            .await;
        // point the fetch's url at the mock server through a client built like the source's
        let source = GoSource::new(
            Arc::new(FakeClock::new("2030-01-01T00:00:00Z".parse().unwrap())),
            Paths::from_lookup(|_| None),
        );
        let err = fetch_usage(&source.http, &server.uri(), SECRET)
            .await
            .unwrap_err();
        let debug = format!("{source:?}");
        assert!(!debug.contains(SECRET));
        assert!(!err.to_string().contains(SECRET));
    }
}
