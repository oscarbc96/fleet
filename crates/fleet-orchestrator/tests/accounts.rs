//! Account selection, usage windows, per-launch homes and transcript copy.
mod fake_store;
mod opencode_db;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::Error;
use fleet_orchestrator::accounts::{
    self, AccountsView, Pick, Usage, copy_transcript, launch_home, launch_session, pick,
};
use fleet_orchestrator::clock::{Clock, FakeClock};
use fleet_orchestrator::config::{self, AccountCfg, ExecLevel};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::protocol::{AccountNameParams, AccountUseParams};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{AccountState, NewLaunch, NewRun, Store, Tokens, Verdict};
use jiff::civil::date;
use jiff::tz::TimeZone;
use tempfile::TempDir;

fn local(day: i8, hour: i8) -> i64 {
    date(2026, 12, day)
        .at(hour, 0, 0, 0)
        .to_zoned_datetime(TimeZone::system())
        .unwrap()
        .timestamp()
        .as_second()
}

fn paths(t: &Path) -> Paths {
    let t = t.to_path_buf();
    Paths::from_lookup(move |k| match k {
        "HOME" => Some(t.join("home").display().to_string()),
        "FLEET_STATE_DIR" => Some(t.join("state").display().to_string()),
        "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
        "FLEET_OPENCODE_BIN" => Some(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/host-fakes/opencode"
            )
            .to_string(),
        ),
        _ => None,
    })
}

fn acct(priority: i64) -> AccountCfg {
    AccountCfg {
        runtime: "claude".into(),
        priority,
        ..AccountCfg::default()
    }
}

fn cfg(list: &[(&str, AccountCfg)]) -> config::Config {
    let mut c = config::embedded_default().unwrap();
    c.accounts = list
        .iter()
        .map(|(n, a)| ((*n).to_string(), a.clone()))
        .collect();
    c
}

fn state(name: &str, paused: bool, limited_until: Option<i64>) -> (String, AccountState) {
    (
        name.into(),
        AccountState {
            name: name.into(),
            paused,
            limited_until,
            reason: None,
            updated_at: 0,
        },
    )
}

fn used(name: &str, h5: u64, today: u64) -> (String, Usage) {
    (
        name.into(),
        Usage {
            tokens_5h: h5,
            tokens_7d: h5,
            tokens_today: today,
        },
    )
}

fn name_of(p: Pick) -> String {
    match p {
        Pick::Use(b) => b.name,
        other => panic!("expected a pick, got {other:?}"),
    }
}

fn hold_of(p: Pick) -> String {
    match p {
        Pick::Hold(r) => r,
        other => panic!("expected a hold, got {other:?}"),
    }
}

fn go(c: &config::Config, v: &AccountsView, requested: Option<&str>) -> Pick {
    let t = Path::new("/x");
    pick(c, &paths(t), v, "claude", "demo", requested, local(22, 12))
}

#[test]
fn pick_legacy_without_accounts() {
    let v = AccountsView::default();
    assert_eq!(go(&cfg(&[]), &v, None), Pick::Legacy);
    let oc = AccountCfg {
        runtime: "opencode".into(),
        ..AccountCfg::default()
    };
    assert_eq!(go(&cfg(&[("o", oc)]), &v, Some("o")), Pick::Legacy);
}

#[test]
fn pick_by_priority() {
    let c = cfg(&[("a", acct(20)), ("b", acct(10))]);
    assert_eq!(name_of(go(&c, &AccountsView::default(), None)), "b");
}

#[test]
fn pick_tie_breaks_on_5h_usage() {
    let c = cfg(&[("a", acct(10)), ("b", acct(10))]);
    assert_eq!(name_of(go(&c, &AccountsView::default(), None)), "a");
    let v = AccountsView {
        usage: BTreeMap::from([used("a", 500, 500), used("b", 100, 100)]),
        ..AccountsView::default()
    };
    assert_eq!(name_of(go(&c, &v, None)), "b");
}

#[test]
fn pick_skips_limited_paused_over_budget() {
    let budget = AccountCfg {
        budget_daily: Some(100),
        ..acct(3)
    };
    let c = cfg(&[
        ("a", acct(1)),
        ("b", acct(2)),
        ("c", budget),
        ("d", acct(4)),
    ]);
    let v = AccountsView {
        states: BTreeMap::from([
            state("a", false, Some(local(22, 23))),
            state("b", true, None),
        ]),
        usage: BTreeMap::from([used("c", 0, 100)]),
        ..AccountsView::default()
    };
    assert_eq!(name_of(go(&c, &v, None)), "d");
    // a limit that has passed no longer counts
    let v = AccountsView {
        states: BTreeMap::from([state("a", false, Some(local(22, 11)))]),
        ..AccountsView::default()
    };
    assert_eq!(name_of(go(&c, &v, None)), "a");
}

#[test]
fn pick_respects_projects() {
    let other = AccountCfg {
        projects: vec!["elsewhere".into()],
        ..acct(1)
    };
    let mine = AccountCfg {
        projects: vec!["demo".into()],
        ..acct(2)
    };
    let c = cfg(&[("a", other.clone()), ("b", mine)]);
    assert_eq!(name_of(go(&c, &AccountsView::default(), None)), "b");
    let only = cfg(&[("a", other)]);
    assert_eq!(
        hold_of(go(&only, &AccountsView::default(), None)),
        "waiting: no claude account allows project demo"
    );
}

#[test]
fn pick_requested_account_holds_when_limited() {
    let c = cfg(&[("a", acct(1)), ("b", acct(2))]);
    let v = AccountsView {
        states: BTreeMap::from([state("a", false, Some(local(22, 23)))]),
        ..AccountsView::default()
    };
    assert_eq!(
        hold_of(go(&c, &v, Some("a"))),
        "waiting: account a limited until 23:00"
    );
    assert_eq!(name_of(go(&c, &v, Some("b"))), "b");
    assert_eq!(
        hold_of(go(&c, &v, Some("zz"))),
        "waiting: account zz is not a claude account"
    );
}

#[test]
fn pick_project_pin_beats_global_pin() {
    let c = cfg(&[("a", acct(1)), ("b", acct(2)), ("c", acct(3))]);
    let mut v = AccountsView {
        pins: BTreeMap::from([("*".into(), "b".into())]),
        ..AccountsView::default()
    };
    assert_eq!(name_of(go(&c, &v, None)), "b");
    v.pins.insert("project:demo".into(), "c".into());
    assert_eq!(name_of(go(&c, &v, None)), "c");
    // an ineligible pin falls through to the next preference
    v.states = BTreeMap::from([state("c", true, None)]);
    assert_eq!(name_of(go(&c, &v, None)), "b");
}

#[test]
fn pick_hold_reason_names_earliest_reset() {
    let c = cfg(&[("a", acct(1)), ("b", acct(2))]);
    let v = AccountsView {
        states: BTreeMap::from([
            state("a", false, Some(local(22, 23))),
            state("b", false, Some(local(22, 21))),
        ]),
        ..AccountsView::default()
    };
    assert_eq!(
        hold_of(go(&c, &v, None)),
        "waiting: all claude accounts limited until 21:00"
    );
    let budget = AccountCfg {
        budget_daily: Some(10),
        ..acct(2)
    };
    let c = cfg(&[("a", acct(1)), ("b", budget)]);
    let v = AccountsView {
        states: BTreeMap::from([state("a", true, None)]),
        usage: BTreeMap::from([used("b", 0, 10)]),
        ..AccountsView::default()
    };
    assert_eq!(
        hold_of(go(&c, &v, None)),
        "waiting: all claude accounts over budget_daily"
    );
    let v = AccountsView {
        states: BTreeMap::from([state("a", true, None), state("b", true, None)]),
        ..AccountsView::default()
    };
    assert_eq!(
        hold_of(go(&c, &v, None)),
        "waiting: all claude accounts paused"
    );
}

#[test]
fn default_home_has_no_env() {
    let p = paths(Path::new("/x"));
    let other = AccountCfg {
        config_dir: Some("~/.claude-b".into()),
        ..acct(2)
    };
    let c = cfg(&[("a", acct(1)), ("b", other)]);
    let v = AccountsView::default();
    let Pick::Use(a) = pick(&c, &p, &v, "claude", "demo", Some("a"), 0) else {
        panic!("no pick");
    };
    assert!(a.env.is_empty());
    assert_eq!(a.claude_home, None);
    let Pick::Use(b) = pick(&c, &p, &v, "claude", "demo", Some("b"), 0) else {
        panic!("no pick");
    };
    let home = p.home.join(".claude-b");
    assert_eq!(
        b.env,
        vec![("CLAUDE_CONFIG_DIR".to_string(), home.display().to_string())]
    );
    assert_eq!(b.claude_home, Some(home));
}

fn cswap_acct(priority: i64, selector: &str) -> AccountCfg {
    AccountCfg {
        cswap: Some(selector.into()),
        ..acct(priority)
    }
}

fn bound_of(p: Pick) -> accounts::Bound {
    match p {
        Pick::Use(b) => b,
        other => panic!("expected a pick, got {other:?}"),
    }
}

#[test]
fn bind_cswap_account() {
    let c = cfg(&[("b", cswap_acct(1, "2"))]);
    let b = bound_of(go(&c, &AccountsView::default(), None));
    assert_eq!(b.name, "b");
    assert_eq!(b.claude_home, None);
    assert!(b.env.is_empty());
    assert_eq!(b.argv_prefix, ["cswap", "run", "2", "--"]);
}

#[test]
fn mixed_rotation_binds_each_kind() {
    let own = AccountCfg {
        config_dir: Some("/x/acc-a".into()),
        ..acct(1)
    };
    let mut c = cfg(&[("a", own), ("b", cswap_acct(2, "me@example.com"))]);
    c.cswap.bin = "/opt/cswap".into();
    let v = AccountsView::default();

    let a = bound_of(go(&c, &v, Some("a")));
    assert_eq!(
        a.env,
        vec![("CLAUDE_CONFIG_DIR".to_string(), "/x/acc-a".to_string())]
    );
    assert!(a.argv_prefix.is_empty());

    let b = bound_of(go(&c, &v, Some("b")));
    assert!(b.env.is_empty());
    assert_eq!(b.claude_home, None);
    assert_eq!(b.argv_prefix, ["/opt/cswap", "run", "me@example.com", "--"]);
}

async fn run(s: &TursoStore, dir: &Path, ticket: &str) -> i64 {
    s.insert_run(NewRun {
        requires: Vec::new(),
        project: "demo".into(),
        ticket: ticket.into(),
        kind: RunKind::Work,
        parent_run: None,
        exec: ExecLevel::Local,
        exec_host: None,
        runtime: Some("claude".into()),
        persona: None,
        model: None,
        effort: None,
        cwd: None,
        run_dir: dir.join(ticket),
        rex_session: None,
        priority: 0,
        review_sha: None,
        rounds: None,
        oc_session: None,
    })
    .await
    .unwrap()
    .id
}

async fn launch(s: &TursoStore, run_id: i64, id: &str, account: &str, home: Option<&Path>) {
    s.insert_launch(NewLaunch {
        id: id.into(),
        run_id,
        account: Some(account.into()),
        runtime: Some("claude".into()),
        model: None,
        claude_home: home.map(|h| h.display().to_string()),
        host: None,
    })
    .await
    .unwrap();
}

async fn demo_store(t: &Path, clock: Arc<FakeClock>) -> Arc<TursoStore> {
    let s = fake_store::open(&t.join("state"), clock).await;
    s.upsert_project(&fleet_orchestrator::project::Project {
        name: "demo".into(),
        root: t.join("demo"),
    })
    .await
    .unwrap();
    s
}

fn clock_at(secs: i64) -> Arc<FakeClock> {
    Arc::new(FakeClock::new(jiff::Timestamp::from_second(secs).unwrap()))
}

fn advance_to(clock: &FakeClock, secs: i64) {
    let d = secs - clock.now().as_second();
    clock.advance(Duration::from_secs(d as u64));
}

fn tokens(n: u64) -> Tokens {
    Tokens {
        input: n,
        output: n,
        cache_read: 1_000_000,
        cache_write: 1_000_000,
    }
}

#[tokio::test]
async fn windows_5h_7d_today() {
    let t = TempDir::new().unwrap();
    let now = local(22, 12);
    let clock = clock_at(local(10, 12));
    let s = demo_store(t.path(), clock.clone()).await;
    // (start, tokens per direction): older than 7d, 6d ago, yesterday 23:00, today 01:00, 1h ago
    let starts = [
        (local(14, 12), 10_000),
        (local(16, 12), 1000),
        (local(21, 23), 100),
        (local(22, 1), 10),
        (local(22, 11), 1),
    ];
    for (i, (at, n)) in starts.into_iter().enumerate() {
        advance_to(&clock, at);
        let id = run(&s, t.path(), &format!("T-{i}")).await;
        launch(&s, id, &format!("L-{i}"), "a", None).await;
        s.end_launch(&format!("L-{i}"), Verdict::Pass, Some(tokens(n)))
            .await
            .unwrap();
    }
    let c = cfg(&[("a", acct(1))]);
    let v = accounts::view(&*s, &c, &paths(t.path()), None, None, now)
        .await
        .unwrap();
    assert_eq!(
        v.usage["a"],
        Usage {
            tokens_5h: 2,
            tokens_7d: 2222,
            tokens_today: 22,
        }
    );
}

fn transcript(home: &Path, slug: &str, sid: &str, i: u64, o: u64) -> PathBuf {
    let dir = home.join("projects").join(slug);
    fs::create_dir_all(&dir).unwrap();
    let f = dir.join(format!("{sid}.jsonl"));
    fs::write(
        &f,
        format!(
            r#"{{"message":{{"id":"m1","usage":{{"input_tokens":{i},"output_tokens":{o},"cache_read_input_tokens":99}}}}}}"#
        ),
    )
    .unwrap();
    f
}

#[tokio::test]
async fn view_reads_live_launches_states_and_pins() {
    let t = TempDir::new().unwrap();
    let now = local(22, 12);
    let s = demo_store(t.path(), clock_at(now - 60)).await;
    let home = t.path().join("claude-b");
    let id = run(&s, t.path(), "T-1").await;
    launch(&s, id, "L-1", "b", Some(&home)).await;
    s.set_launch_session(&"L-1".into(), "sess-1").await.unwrap();
    transcript(&home, "-p", "sess-1", 3, 4);
    s.set_account_pin("project:demo", Some("b"), now)
        .await
        .unwrap();
    s.set_account_pin("*", Some("a"), now).await.unwrap();
    accounts::mark_limited(&*s, "a", now + 100, "rate_limit", now)
        .await
        .unwrap();

    let c = cfg(&[("a", acct(1)), ("b", acct(2))]);
    let v = accounts::view(&*s, &c, &paths(t.path()), None, None, now)
        .await
        .unwrap();
    assert_eq!(v.usage["b"].tokens_5h, 7);
    assert_eq!(v.usage["b"].tokens_today, 7);
    assert_eq!(v.states["a"].limited_until, Some(now + 100));
    assert_eq!(v.states["a"].reason.as_deref(), Some("rate_limit"));
    assert_eq!(v.pins["*"], "a");
    assert_eq!(v.pins["project:demo"], "b");

    let l = s.latest_launch(id).await.unwrap().unwrap();
    assert_eq!(launch_session(&l), "sess-1");
    assert_eq!(launch_home(Path::new("/default"), &l), home);
}

#[tokio::test]
async fn rpc_bodies_pin_pause_and_resume() {
    let t = TempDir::new().unwrap();
    let now = local(22, 12);
    let clock = clock_at(now);
    let s = demo_store(t.path(), clock.clone()).await;
    // the daemon's cached config predates the accounts in config.toml
    let c = cfg(&[]);
    let p = paths(t.path());
    fs::create_dir_all(&p.config_dir).unwrap();
    fs::write(
        p.config_dir.join("config.toml"),
        "[accounts.a]\nruntime = \"claude\"\npriority = 1\nconfig_dir = \"~/a\"\n\
         [accounts.b]\nruntime = \"claude\"\npriority = 2\nconfig_dir = \"~/b\"\n",
    )
    .unwrap();
    let term = RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"));
    let ctx = SpawnCtx {
        store: s.clone(),
        term: Arc::new(term),
        notifier: Arc::new(fake_store::RecordingNotifier::default()),
        clock: clock.clone(),
        hub: fleet_orchestrator::events::Hub::new(s.clone(), clock.clone()),
        paths: paths(t.path()),
        cfg_for: Arc::new(move |_| c.clone()),
        trust_poll: Duration::from_millis(1),
        tracker_opener: Default::default(),
        run_locks: Default::default(),
        cswap: Default::default(),
        opencode: Default::default(),
        link: Default::default(),
    };
    let named = |n: &str| AccountNameParams { name: n.into() };
    let pin = |n: Option<&str>, p: Option<&str>| AccountUseParams {
        name: n.map(Into::into),
        project: p.map(Into::into),
    };
    let e = accounts::rpc_use(&ctx, pin(Some("zz"), None)).await;
    assert_eq!(e.unwrap_err().to_string(), "no account zz");
    let e = accounts::rpc_pause(&ctx, named("zz")).await;
    assert_eq!(e.unwrap_err().to_string(), "no account zz");

    let e = accounts::rpc_use(&ctx, pin(Some("b"), Some("typo"))).await;
    assert_eq!(e.unwrap_err().to_string(), "no project typo");
    assert_eq!(s.account_pin("project:typo").await.unwrap(), None);

    accounts::rpc_use(&ctx, pin(Some("b"), None)).await.unwrap();
    accounts::rpc_use(&ctx, pin(Some("b"), Some("demo")))
        .await
        .unwrap();
    accounts::rpc_pause(&ctx, named("a")).await.unwrap();
    accounts::mark_limited(&*s, "a", now + 100, "rate_limit", now)
        .await
        .unwrap();
    let ls = accounts::rpc_ls(&ctx).await.unwrap();
    assert_eq!(ls.len(), 2);
    assert!(ls[0].paused);
    assert_eq!(ls[0].limited_until, Some(now + 100));
    assert_eq!(ls[1].pins, ["*", "project:demo"]);

    accounts::rpc_resume(&ctx, named("a")).await.unwrap();
    accounts::rpc_use(&ctx, pin(None, None)).await.unwrap();
    let ls = accounts::rpc_ls(&ctx).await.unwrap();
    assert!(!ls[0].paused);
    assert_eq!(ls[0].limited_until, None);
    assert_eq!(ls[0].reason, None);
    assert_eq!(ls[1].pins, ["project:demo"]);
}

#[tokio::test]
async fn open_opencode_launch_counts_once() {
    let t = TempDir::new().unwrap();
    let now = local(22, 12);
    let clock = clock_at(now - 6 * 3600);
    let s = demo_store(t.path(), clock.clone()).await;
    let mut ids = Vec::new();
    // "old" starts before the 5h window, "new" inside it
    for (i, (account, at)) in [("old", now - 6 * 3600), ("new", now - 60)]
        .into_iter()
        .enumerate()
    {
        advance_to(&clock, at);
        let run_dir = t.path().join(account);
        let session = format!("ses_{account}");
        let db = run_dir.join("data/opencode/opencode.db");
        fs::create_dir_all(db.parent().unwrap()).unwrap();
        let c = opencode_db::create(&db).await;
        opencode_db::exec(
            &c,
            &format!("INSERT INTO session_v2 (id, tokens_input, tokens_output, tokens_reasoning, tokens_cache_read, tokens_cache_write) VALUES ('{session}', 30, 12, 0, 0, 0)"),
        )
        .await;
        c.finish().await;
        let id = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: format!("T-{i}"),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: Some("opencode".into()),
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir,
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: Some(session),
            })
            .await
            .unwrap()
            .id;
        let launch = format!("L-{account}");
        s.insert_launch(NewLaunch {
            id: launch.clone(),
            run_id: id,
            account: Some(account.into()),
            runtime: Some("opencode".into()),
            model: None,
            claude_home: None,
            host: None,
        })
        .await
        .unwrap();
        s.add_launch_tokens(
            &launch,
            Tokens {
                input: 30,
                output: 12,
                cache_read: 0,
                cache_write: 0,
            },
        )
        .await
        .unwrap();
        ids.push(id);
    }
    let oc = AccountCfg {
        runtime: "opencode".into(),
        ..AccountCfg::default()
    };
    let c = cfg(&[("old", oc.clone()), ("new", oc)]);
    let v = accounts::view(&*s, &c, &paths(t.path()), None, None, now)
        .await
        .unwrap();
    let once = Usage {
        tokens_5h: 42,
        tokens_7d: 42,
        tokens_today: 42,
    };
    assert_eq!(v.usage["old"], once);
    assert_eq!(v.usage["new"], once);
}

#[test]
fn copy_transcript_takes_the_newest_slug() {
    let t = TempDir::new().unwrap();
    let (from, to) = (t.path().join("from"), t.path().join("to"));
    let old = transcript(&from, "-a-old", "sess-1", 1, 1);
    let new = transcript(&from, "-b-new", "sess-1", 2, 2);
    let set = |f: &Path, secs: u64| {
        fs::File::options()
            .write(true)
            .open(f)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    };
    set(&old, 1000);
    set(&new, 2000);
    let got = copy_transcript(&from, &to, "sess-1").unwrap();
    assert_eq!(got, to.join("projects/-b-new/sess-1.jsonl"));
}

/// A source home with a transcript and a subagent file, and an empty target home.
fn homes(t: &TempDir) -> (PathBuf, PathBuf, PathBuf) {
    let (from, to) = (t.path().join("from"), t.path().join("to"));
    let src = transcript(&from, "-some-proj", "sess-1", 1, 2);
    let sub = from.join("projects/-some-proj/sess-1/subagents");
    fs::create_dir_all(&sub).unwrap();
    fs::write(sub.join("agent-1.jsonl"), "sub").unwrap();
    (from, to, src)
}

#[test]
fn copy_transcript_same_slug() {
    let t = TempDir::new().unwrap();
    let (from, to, src) = homes(&t);
    let got = copy_transcript(&from, &to, "sess-1").unwrap();
    assert_eq!(got, to.join("projects/-some-proj/sess-1.jsonl"));
    assert_eq!(fs::read(&got).unwrap(), fs::read(&src).unwrap());
    let sub = to.join("projects/-some-proj/sess-1/subagents/agent-1.jsonl");
    assert_eq!(fs::read_to_string(sub).unwrap(), "sub");
    // copying a home onto itself leaves the file whole
    copy_transcript(&from, &from, "sess-1").unwrap();
    assert_eq!(fs::read(&got).unwrap(), fs::read(&src).unwrap());
}

#[test]
fn copy_transcript_missing_is_not_found() {
    let t = TempDir::new().unwrap();
    let (from, to, _) = homes(&t);
    for sid in ["nope", "../x", ""] {
        let e = copy_transcript(&from, &to, sid).unwrap_err();
        assert!(matches!(e, Error::NotFound(_)), "{sid}: {e}");
    }
    assert!(!to.exists());
}

#[test]
fn source_transcript_untouched() {
    let t = TempDir::new().unwrap();
    let (from, to, src) = homes(&t);
    let before = (
        fs::read(&src).unwrap(),
        fs::metadata(&src).unwrap().modified().unwrap(),
    );
    copy_transcript(&from, &to, "sess-1").unwrap();
    let after = (
        fs::read(&src).unwrap(),
        fs::metadata(&src).unwrap().modified().unwrap(),
    );
    assert_eq!(before, after);
}
