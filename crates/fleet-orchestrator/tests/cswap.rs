//! cswap-backed claude accounts: the launch prefix and the spawns that use it.
mod accounts_fx;
mod fake_store;
mod support;

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use accounts_fx::{AccFx, FakeCswap, NOW, claude_account};
use fleet_orchestrator::accounts::{self, AccountsView, CswapStatus, Pick};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, AccountCfg, Config};
use fleet_orchestrator::cswap::{self, CommandSource, CswapAccount, CswapSource, CswapState};
use fleet_orchestrator::protocol::SpawnOverrides;
use fleet_orchestrator::state::RunState;

fn cswap_account(selector: &str) -> AccountCfg {
    AccountCfg {
        cswap: Some(selector.into()),
        ..claude_account(None, 1)
    }
}

#[test]
fn run_prefix_stands_in_for_the_claude_binary() {
    assert_eq!(cswap::run_prefix("cswap", "2"), ["cswap", "run", "2", "--"]);
    assert_eq!(
        cswap::run_prefix("/opt/bin/cswap", "me@example.com"),
        ["/opt/bin/cswap", "run", "me@example.com", "--"]
    );
}

#[tokio::test]
async fn spawn_on_cswap_account_runs_through_cswap() {
    let fx = AccFx::with(|_, cfg| {
        cfg.accounts.insert("b".into(), cswap_account("2"));
    })
    .await;
    fx.cswap_ok(&[account(2, 10.0)]);
    let run = fx.spawn(None).await;
    assert_eq!(run.state, RunState::Running);
    let l = fx.launches(run.id).await[0].clone();
    assert_eq!(l.account.as_deref(), Some("b"));
    assert_eq!(l.claude_home, None);
    let win = fx.windows()[0].clone();
    // the prefix is followed by claude's arguments, not by the claude binary
    let want = "-- cswap run 2 -- --agent coder --permission-mode bypassPermissions";
    assert!(win.contains(want), "missing {want:?} in {win}");
    assert!(win.contains(&format!("--session-id {}", l.id)), "{win}");
    assert!(!fx.calls().contains("CLAUDE_CONFIG_DIR"), "{}", fx.calls());
    assert!(fx.path("claude/agents/coder.md").is_file());
}

#[tokio::test]
async fn resume_on_cswap_account_keeps_resume_after_the_prefix() {
    let fx = AccFx::with(|_, cfg| {
        cfg.accounts.insert("b".into(), cswap_account("2"));
        // without a session id `--resume` goes right after the command
        cfg.runtimes.get_mut("claude").unwrap().args = vec!["--verbose".into()];
    })
    .await;
    fx.cswap_ok(&[account(2, 10.0)]);
    let run = fx.spawn(None).await;
    let first = fx.launches(run.id).await[0].id.clone();
    fx.transcript("claude", &first, 1, 1);
    fx.relaunch(SpawnOverrides {
        account: Some("b".into()),
        resume_session: Some(first.clone()),
        ..Default::default()
    })
    .await;
    let win = fx.windows()[1].clone();
    let want = format!("-- cswap run 2 -- --resume {first}");
    assert!(win.contains(&want), "missing {want:?} in {win}");
}

const FAKE_OPENCODE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/host-fakes/opencode"
);
const LIST: &str = include_str!("cswap_fx/list.json");
/// 2026-12-27T01:00:00Z
const RESET: i64 = 1_798_333_200;

fn account(number: u32, pct: f64) -> CswapAccount {
    CswapAccount {
        number,
        email: format!("user{number}@example.com"),
        alias: None,
        pct,
        resets_at: Some(RESET),
        will_last: true,
        disabled: false,
        unknown_usage: None,
        api_key: false,
        active: false,
        five_hour: None,
    }
}

fn cfg(list: &[(&str, AccountCfg)]) -> Config {
    let mut c = config::embedded_default().unwrap();
    c.accounts = list
        .iter()
        .map(|(n, a)| ((*n).to_string(), a.clone()))
        .collect();
    c
}

async fn view_of(c: &Config, state: CswapState) -> AccountsView {
    let fx = AccFx::with(|_, _| {}).await;
    let source = FakeCswap(state);
    accounts::view(&*fx.store, c, &fx.ctx.paths, Some(&source), None, NOW)
        .await
        .unwrap()
}

fn go(c: &Config, v: &AccountsView, requested: Option<&str>) -> Pick {
    let paths = fleet_orchestrator::paths::Paths::from_lookup(|k| match k {
        "HOME" => Some("/x".to_owned()),
        "FLEET_OPENCODE_BIN" => Some(FAKE_OPENCODE.to_owned()),
        _ => None,
    });
    accounts::pick(c, &paths, v, "claude", "demo", requested, NOW)
}

fn eligible(c: &Config, v: &AccountsView) -> Vec<String> {
    accounts::eligible(c, v, "claude", "demo", NOW)
}

fn clock_of(at: i64) -> String {
    jiff::Timestamp::from_second(at)
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::system())
        .strftime("%H:%M")
        .to_string()
}

#[test]
fn parse_list_sample() {
    let a = cswap::parse_list(LIST).unwrap();
    assert_eq!(a.iter().map(|a| a.number).collect::<Vec<_>>(), [1, 2]);
    assert_eq!((a[0].pct, a[1].pct), (41.0, 0.0));
    assert_eq!(a[0].resets_at, Some(RESET));
    assert!(a[0].will_last && a[1].will_last);
    assert!(!a[0].disabled);
}

#[test]
fn parse_list_reads_disabled() {
    let json = r#"{"schemaVersion":1,"accounts":[
        {"number":1,"email":"user1@example.com","disabled":true},
        {"number":2,"email":"user2@example.com","enabled":false}]}"#;
    let a = cswap::parse_list(json).unwrap();
    assert!(a[0].disabled && a[1].disabled);
}

/// Account `b` (cswap 2) as `cswap list` reports it with `rest`, beside a healthy `a`.
async fn view_of_row(rest: &str) -> (Config, AccountsView) {
    let json = format!(
        r#"{{"schemaVersion":1,"accounts":[
        {{"number":1,"email":"user1@example.com","usageStatus":"ok","usage":{{"sevenDay":{{"pct":50.0}}}}}},
        {{"number":2,"email":"user2@example.com",{rest}}}]}}"#
    );
    let c = cfg(&[("a", cswap_account("1")), ("b", cswap_account("2"))]);
    let v = view_of(&c, CswapState::Ok(cswap::parse_list(&json).unwrap())).await;
    (c, v)
}

fn usage_unknown(c: &Config, v: &AccountsView, status: &str) {
    assert_eq!(v.cswap["b"], CswapStatus::NoUsage(status.into()));
    assert_eq!(eligible(c, v), ["a", "b"]);
    assert!(matches!(go(c, v, Some("b")), Pick::Use(x) if x.name == "b"));
}

#[tokio::test]
async fn null_usage_ranks_last() {
    let (c, v) = view_of_row(r#""usageStatus":"token_expired","usage":null"#).await;
    usage_unknown(&c, &v, "token_expired");
}

#[tokio::test]
async fn missing_seven_day_ranks_last() {
    let (c, v) = view_of_row(r#""usageStatus":"ok","usage":{}"#).await;
    usage_unknown(&c, &v, "ok");
}

#[tokio::test]
async fn unknown_usage_ranks_after_off_pace() {
    let c = cfg(&[("a", cswap_account("1")), ("b", cswap_account("2"))]);
    let mut a = account(1, 0.0);
    a.unknown_usage = Some("token_expired".into());
    let mut b = account(2, 80.0);
    b.will_last = false;
    let v = view_of(&c, CswapState::Ok(vec![a, b])).await;
    assert_eq!(eligible(&c, &v), ["b", "a"]);
}

/// A row without `usage` carrying `lastGoodUsage`.
fn last_good(pct: f64, resets_at: i64) -> String {
    let at = jiff::Timestamp::from_second(resets_at).unwrap();
    format!(
        r#""usageStatus":"token_expired","usage":null,"lastGoodUsage":{{"sevenDay":{{"pct":{pct},"resetsAt":"{at}"}}}},"lastGoodFetchedAt":"{at}""#
    )
}

#[tokio::test]
async fn last_good_usage_stands_in_for_usage() {
    let (c, v) = view_of_row(&last_good(10.0, RESET)).await;
    assert_eq!(eligible(&c, &v), ["b", "a"]);
    let (c, v) = view_of_row(&last_good(97.0, RESET)).await;
    assert_eq!(eligible(&c, &v), ["a"]);
    let want = format!("waiting: account b limited until {}", clock_of(RESET));
    assert_eq!(go(&c, &v, Some("b")), Pick::Hold(want));
    // the window it was read in is over
    let (c, v) = view_of_row(&last_good(97.0, NOW - 60)).await;
    assert_eq!(eligible(&c, &v), ["a", "b"]);
}

/// A dead login blocks, whatever old reading comes with it.
async fn dead_login_blocks(status: &str) {
    let old = last_good(10.0, RESET).replace("token_expired", status);
    for row in [format!(r#""usageStatus":"{status}","usage":null"#), old] {
        let (c, v) = view_of_row(&row).await;
        assert_eq!(v.cswap["b"], CswapStatus::NeedsLogin("2".into()));
        assert_eq!(eligible(&c, &v), ["a"]);
        assert_eq!(
            go(&c, &v, Some("b")),
            Pick::Hold("waiting: account b needs cswap login 2".into())
        );
    }
}

#[tokio::test]
async fn relogin_required_blocks() {
    dead_login_blocks("relogin_required").await;
}

#[tokio::test]
async fn no_credentials_blocks() {
    dead_login_blocks("no_credentials").await;
}

#[tokio::test]
async fn api_key_account_is_not_eligible() {
    let (c, v) = view_of_row(r#""usageStatus":"api_key","usage":null"#).await;
    assert_eq!(eligible(&c, &v), ["a"]);
    assert_eq!(
        go(&c, &v, Some("b")),
        Pick::Hold(
            "waiting: account b is an API key account in cswap; cswap run cannot launch it".into()
        )
    );
}

#[test]
fn parse_list_rejects_schema_2() {
    let e = cswap::parse_list(r#"{"schemaVersion":2,"accounts":[]}"#).unwrap_err();
    assert!(e.to_string().contains("schemaVersion 2"), "{e}");
}

#[test]
fn find_by_number_and_email() {
    let a = cswap::parse_list(LIST).unwrap();
    assert_eq!(cswap::find(&a, "2").unwrap().number, 2);
    assert_eq!(cswap::find(&a, "USER2@EXAMPLE.COM").unwrap().number, 2);
    assert!(cswap::find(&a, "9").is_none());
}

#[tokio::test]
async fn over_threshold_blocks_until_reset() {
    let c = cfg(&[("b", cswap_account("2"))]);
    let v = view_of(&c, CswapState::Ok(vec![account(2, 92.0)])).await;
    assert!(eligible(&c, &v).is_empty());
    let want = format!("waiting: account b limited until {}", clock_of(RESET));
    assert_eq!(go(&c, &v, Some("b")), Pick::Hold(want));
    // a stale reading still counts
    let v = view_of(&c, CswapState::Stale(vec![account(2, 92.0)])).await;
    assert!(eligible(&c, &v).is_empty());
}

#[tokio::test]
async fn off_pace_does_not_rank_last() {
    let c = cfg(&[("a", cswap_account("1")), ("b", cswap_account("2"))]);
    let mut a = account(1, 50.0);
    a.will_last = false;
    let v = view_of(&c, CswapState::Ok(vec![a.clone(), account(2, 60.0)])).await;
    // the ranking is by the quota at risk, not by pace: a has more headroom at the same reset
    assert_eq!(eligible(&c, &v), ["a", "b"]);
    let c = cfg(&[("a", cswap_account("1"))]);
    let v = view_of(&c, CswapState::Ok(vec![a])).await;
    assert!(matches!(go(&c, &v, None), Pick::Use(b) if b.name == "a"));
}

#[tokio::test]
async fn eligible_orders_by_headroom() {
    let c = cfg(&[("a", cswap_account("1")), ("b", cswap_account("2"))]);
    let mut v = view_of(&c, CswapState::Ok(vec![account(1, 60.0), account(2, 10.0)])).await;
    v.usage.entry("b".into()).or_default().tokens_5h = 1_000;
    assert_eq!(eligible(&c, &v), ["b", "a"]);
    v.pins.insert("*".into(), "a".into());
    assert_eq!(eligible(&c, &v), ["a", "b"]);
}

#[tokio::test]
async fn cswap_unavailable_holds_with_reason() {
    let gone = CswapState::Unavailable("cswap not found".into());
    let c = cfg(&[("b", cswap_account("2"))]);
    let v = view_of(&c, gone.clone()).await;
    assert_eq!(
        go(&c, &v, None),
        Pick::Hold("waiting: cswap unavailable: cswap not found".into())
    );
    let c = cfg(&[("b", cswap_account("2")), ("d", claude_account(None, 5))]);
    let v = view_of(&c, gone).await;
    assert!(matches!(go(&c, &v, None), Pick::Use(b) if b.name == "d"));
}

#[tokio::test]
async fn unknown_selector_not_eligible() {
    let c = cfg(&[("b", cswap_account("9"))]);
    let v = view_of(&c, CswapState::Ok(vec![account(2, 0.0)])).await;
    assert_eq!(
        v.cswap["b"],
        CswapStatus::Unknown("unknown account 9".into())
    );
    assert!(eligible(&c, &v).is_empty());
    assert_eq!(
        go(&c, &v, None),
        Pick::Hold("waiting: account b unknown in cswap".into())
    );
}

#[tokio::test]
async fn disabled_in_cswap_not_eligible() {
    let c = cfg(&[("b", cswap_account("2"))]);
    let mut a = account(2, 0.0);
    a.disabled = true;
    let v = view_of(&c, CswapState::Ok(vec![a])).await;
    assert!(eligible(&c, &v).is_empty());
    assert_eq!(
        go(&c, &v, None),
        Pick::Hold("waiting: cswap unavailable: account b is disabled in cswap".into())
    );
}

/// The fake cswap, run through a symlink in its own dir.
fn fake_bin() -> (tempfile::TempDir, String, PathBuf) {
    let dir = tempfile::TempDir::new().unwrap();
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/cswap_fx/cswap");
    let bin = dir.path().join("cswap");
    std::os::unix::fs::symlink(script, &bin).unwrap();
    fs::write(dir.path().join("list.json"), LIST).unwrap();
    let path = dir.path().to_path_buf();
    (dir, bin.display().to_string(), path)
}

fn source() -> (Arc<FakeClock>, CommandSource) {
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::from_second(NOW).unwrap()));
    let as_clock: Arc<dyn Clock> = clock.clone();
    (
        clock,
        CommandSource::new(as_clock).with_timeout(support::WAIT),
    )
}

#[tokio::test]
async fn command_source_times_out_keeps_last() {
    let (_tmp, bin, dir) = fake_bin();
    let (clock, src) = source();
    src.refresh(&bin).await;
    let good = cswap::parse_list(LIST).unwrap();
    assert_eq!(src.snapshot(), CswapState::Ok(good.clone()));
    assert_eq!(
        fs::read_to_string(dir.join("calls")).unwrap(),
        "list --json\n"
    );

    // short only now: the read above had to answer
    let src = src.with_timeout(Duration::from_secs(2));
    fs::write(dir.join("hang"), "").unwrap();
    src.refresh(&bin).await;
    assert_eq!(src.snapshot(), CswapState::Ok(good.clone()));
    clock.advance(Duration::from_secs(300));
    assert_eq!(src.snapshot(), CswapState::Ok(good.clone()));
    clock.advance(Duration::from_secs(1));
    assert_eq!(src.snapshot(), CswapState::Stale(good));
    clock.advance(Duration::from_secs(300));
    let CswapState::Unavailable(why) = src.snapshot() else {
        panic!("{:?}", src.snapshot());
    };
    assert!(why.contains("timed out"), "{why}");
}

#[tokio::test]
async fn command_source_reports_why_it_has_nothing() {
    let (_tmp, bin, dir) = fake_bin();
    let (_clock, src) = source();
    assert_eq!(src.snapshot(), CswapState::NotRead);
    src.refresh("/no/such/cswap").await;
    assert_eq!(
        src.snapshot(),
        CswapState::Unavailable("/no/such/cswap not found".into())
    );
    fs::write(dir.join("fail"), "").unwrap();
    src.refresh(&bin).await;
    let CswapState::Unavailable(why) = src.snapshot() else {
        panic!("{:?}", src.snapshot());
    };
    assert!(why.contains("list --json failed"), "{why}");
}

#[tokio::test]
async fn poll_runs_only_for_cswap_accounts_once_a_minute() {
    let (_tmp, bin, dir) = fake_bin();
    let (clock, src) = source();
    let calls = || {
        fs::read_to_string(dir.join("calls"))
            .unwrap_or_default()
            .lines()
            .count()
    };
    let mut c = cfg(&[("d", claude_account(None, 1))]);
    c.cswap.bin = bin;
    src.poll(&c).await;
    assert_eq!(calls(), 0);
    c.accounts.insert("b".into(), cswap_account("2"));
    src.poll(&c).await;
    src.poll(&c).await;
    assert_eq!(calls(), 1);
    clock.advance(Duration::from_secs(60));
    src.poll(&c).await;
    assert_eq!(calls(), 2);
}

#[tokio::test]
async fn slow_list_is_left_running_and_not_doubled() {
    let (_tmp, bin, dir) = fake_bin();
    let (_clock, src) = source();
    let src = src.with_timeout(Duration::from_millis(100));
    fs::write(dir.join("slow"), "").unwrap();
    src.refresh(&bin).await;
    assert!(!dir.join("marker").exists());
    src.refresh(&bin).await;
    let good = CswapState::Ok(cswap::parse_list(LIST).unwrap());
    let deadline = std::time::Instant::now() + support::WAIT;
    while src.snapshot() != good {
        assert!(std::time::Instant::now() < deadline, "{:?}", src.snapshot());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(dir.join("marker").exists(), "the slow list was killed");
    assert_eq!(
        fs::read_to_string(dir.join("calls")).unwrap(),
        "list --json\n"
    );
}

/// `account ls` before the first poll says the usage was not read yet; "unavailable" is for a
/// read that failed.
#[tokio::test]
async fn account_ls_tells_not_read_yet_from_unavailable() {
    let c = cfg(&[("b", cswap_account("2"))]);
    let paths =
        fleet_orchestrator::paths::Paths::from_lookup(|k| (k == "HOME").then(|| "/x".to_owned()));
    let (_clock, src) = source();
    let rows = accounts::ls_rows(None, &c, &paths, Some(&src), None, NOW)
        .await
        .unwrap();
    assert_eq!(rows[0].cswap.as_deref(), Some("cswap: usage not read yet"));
    let v = view_of(&c, CswapState::NotRead).await;
    assert_eq!(
        go(&c, &v, None),
        Pick::Hold("waiting: cswap usage not read yet".into())
    );
    src.refresh("/no/such/cswap").await;
    let rows = accounts::ls_rows(None, &c, &paths, Some(&src), None, NOW)
        .await
        .unwrap();
    assert_eq!(rows[0].cswap.as_deref(), Some("cswap: unavailable"));
}

#[test]
fn a_five_hour_window_is_read() {
    let list = r#"{"schemaVersion":1,"accounts":[{"number":1,"email":"user1@example.com","usageStatus":"ok","usage":{"fiveHour":{"pct":12.0,"resetsAt":"2026-12-27T01:00:00+00:00"},"sevenDay":{"pct":41.0}}}]}"#;
    let got = cswap::parse_list(list).unwrap();
    let five = got[0].five_hour.as_ref().unwrap();
    assert_eq!((five.pct, five.resets_at), (12.0, Some(RESET)));
}
