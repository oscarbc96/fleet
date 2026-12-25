mod fake_store;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use fake_store::{RecordingNotifier, all_events};
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::events::{Hub, raise_needs_owner};
use fleet_orchestrator::forge::RepoRef;
use fleet_orchestrator::forge::{FakeForge, PrState};
use fleet_orchestrator::paths::Paths;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::reviewq::{
    AddOutcome, ItemRef, SetOp, add, auto_fyi, bash_pending_count, daemon_item, file, parse_pr_url,
    parse_ref, pr_url, resolve, set,
};
use fleet_orchestrator::reviewq::{render, sync, write};
use fleet_orchestrator::store::ReviewItem;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{
    MirrorTicket, NewReviewItem, NewRun, ReviewFilter, ReviewKind, ReviewState, RunRow, Store,
    Verdict,
};
use tempfile::TempDir;

struct Fx {
    dir: TempDir,
    store: Arc<TursoStore>,
    hub: Arc<Hub>,
}

async fn fx() -> Fx {
    let dir = TempDir::new().unwrap();
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(dir.path(), clock.clone()).await;
    let hub = Hub::new(store.clone(), clock);
    hub.set_state_dir(dir.path().to_path_buf());
    Fx { dir, store, hub }
}

fn item(url: &str, state: ReviewState) -> NewReviewItem {
    NewReviewItem {
        project: "demo".into(),
        run_id: None,
        ticket: "T-1".into(),
        kind: ReviewKind::Pr,
        url: url.into(),
        title: "title".into(),
        note: "note".into(),
        state,
        reason: String::new(),
    }
}

impl Fx {
    async fn run(&self, ticket: &str) -> RunRow {
        let rd = self.dir.path().join("runs").join(ticket);
        fs::create_dir_all(&rd).unwrap();
        self.store
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: ticket.into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: rd,
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap()
    }

    async fn items(&self) -> Vec<fleet_orchestrator::store::ReviewItem> {
        self.store
            .list_review_items(ReviewFilter::default())
            .await
            .unwrap()
    }
}

#[test]
fn ref_forms_parse() {
    assert_eq!(parse_ref("#12"), ItemRef::Id(12));
    assert_eq!(parse_ref("12"), ItemRef::Id(12));
    assert_eq!(
        parse_ref("https://github.com/example-org/demo/pull/3"),
        ItemRef::Url("https://github.com/example-org/demo/pull/3".into())
    );
    assert_eq!(parse_ref("T-9"), ItemRef::Ticket("T-9".into()));
    assert_eq!(parse_ref("#x"), ItemRef::Ticket("#x".into()));
}

#[tokio::test]
async fn ref_forms_resolve_latest() {
    let f = fx().await;
    let s = f.store.as_ref();
    add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    s.update_review_item(
        1,
        fleet_orchestrator::store::ReviewUpdate {
            state: Some(ReviewState::Reviewed),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    assert_eq!(resolve(s, &ItemRef::Id(1)).await.unwrap().id, 1);
    assert_eq!(
        resolve(s, &ItemRef::Url("https://x/1".into()))
            .await
            .unwrap()
            .id,
        2
    );
    assert_eq!(
        resolve(s, &ItemRef::Ticket("T-1".into())).await.unwrap().id,
        2
    );
}

#[tokio::test]
async fn unknown_ref_errors() {
    let f = fx().await;
    let e = resolve(f.store.as_ref(), &ItemRef::Ticket("T-404".into()))
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "no review item T-404");
    let e = resolve(f.store.as_ref(), &ItemRef::Id(9))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("no review item #9"));
}

#[tokio::test]
async fn duplicate_pending_prints_existing() {
    let f = fx().await;
    let s = f.store.as_ref();
    let AddOutcome::Added(a) = add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap()
    else {
        panic!()
    };
    match add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap()
    {
        AddOutcome::Duplicate(d) => assert_eq!(d.id, a.id),
        o => panic!("{o:?}"),
    }
    assert_eq!(f.items().await.len(), 1);
}

#[tokio::test]
async fn duplicate_changes_hints_reopen() {
    let f = fx().await;
    let s = f.store.as_ref();
    let AddOutcome::Added(a) = add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap()
    else {
        panic!()
    };
    set(
        &f.hub,
        Some(&ItemRef::Id(a.id)),
        SetOp::Changes("fix".into()),
    )
    .await
    .unwrap();
    match add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap()
    {
        AddOutcome::InChanges(d) => assert_eq!(d.id, a.id),
        o => panic!("{o:?}"),
    }
}

#[tokio::test]
async fn fyi_dedupes_only_against_fyi() {
    let f = fx().await;
    let s = f.store.as_ref();
    add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    assert!(matches!(
        add(s, item("https://x/1", ReviewState::Fyi)).await.unwrap(),
        AddOutcome::Added(_)
    ));
    assert!(matches!(
        add(s, item("https://x/1", ReviewState::Fyi)).await.unwrap(),
        AddOutcome::Duplicate(_)
    ));
    // a pending add still dedupes against the pending row, not the fyi
    match add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap()
    {
        AddOutcome::Duplicate(d) => assert_eq!(d.state, ReviewState::Pending),
        o => panic!("{o:?}"),
    }
}

#[tokio::test]
async fn transitions_table() {
    for start in [ReviewState::Pending, ReviewState::Changes, ReviewState::Fyi] {
        let f = fx().await;
        let mut n = item("https://x/1", start);
        n.state = start;
        let id = f.store.add_review_item(n).await.unwrap();
        let r = ItemRef::Id(id);
        let cases = [
            (SetOp::Done("ok".into()), ReviewState::Reviewed, "ok"),
            (
                SetOp::Changes("fix it".into()),
                ReviewState::Changes,
                "fix it",
            ),
            (SetOp::Seen, ReviewState::Seen, "fix it"),
            (SetOp::Reopen(None), ReviewState::Pending, "fix it"),
            (
                SetOp::Reopen(Some("again".into())),
                ReviewState::Pending,
                "again",
            ),
        ];
        for (op, state, note) in cases {
            let out = set(&f.hub, Some(&r), op.clone()).await.unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].state, state, "{start:?} {op:?}");
            assert_eq!(out[0].review_note, note, "{start:?} {op:?}");
        }
    }
    let f = fx().await;
    assert!(set(&f.hub, None, SetOp::Seen).await.is_err());
}

#[tokio::test]
async fn changes_emits_event_with_note() {
    let f = fx().await;
    let run = f.run("T-1").await;
    let mut n = item("https://x/1", ReviewState::Pending);
    n.run_id = Some(run.id);
    let id = f.store.add_review_item(n).await.unwrap();
    set(
        &f.hub,
        Some(&ItemRef::Id(id)),
        SetOp::Changes("rename it".into()),
    )
    .await
    .unwrap();
    let ev: Vec<_> = all_events(&f.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "CHANGES")
        .collect();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].ticket.as_deref(), Some("T-1"));
    assert_eq!(ev[0].project.as_deref(), Some("demo"));
    assert!(ev[0].judgment);
    assert_eq!(
        ev[0].payload.as_ref().unwrap()["detail"].as_str(),
        Some("rename it")
    );
}

#[tokio::test]
async fn seen_all_only_touches_fyi() {
    let f = fx().await;
    let s = f.store.as_ref();
    add(s, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    add(s, item("https://x/2", ReviewState::Fyi)).await.unwrap();
    add(s, item("https://x/3", ReviewState::Fyi)).await.unwrap();
    let out = set(&f.hub, None, SetOp::SeenAll).await.unwrap();
    assert_eq!(out.len(), 2);
    let states: Vec<_> = f.items().await.iter().map(|i| i.state).collect();
    assert_eq!(
        states,
        vec![ReviewState::Pending, ReviewState::Seen, ReviewState::Seen]
    );
}

#[tokio::test]
async fn file_emits_review_added_once() {
    let f = fx().await;
    file(&f.hub, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    file(&f.hub, item("https://x/1", ReviewState::Pending))
        .await
        .unwrap();
    let ev: Vec<_> = all_events(&f.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "review_added")
        .collect();
    assert_eq!(ev.len(), 1);
    assert!(!ev[0].judgment);
    let p = ev[0].payload.as_ref().unwrap();
    assert_eq!(p["url"], "https://x/1");
    assert_eq!(p["state"], "pending");
    assert_eq!(ev[0].ticket.as_deref(), Some("T-1"));
    assert_eq!(p["detail"], "#1 T-1 pr");
}

#[tokio::test]
async fn fyi_add_emits_no_review_added() {
    let f = fx().await;
    file(&f.hub, item("https://x/1", ReviewState::Fyi))
        .await
        .unwrap();
    assert!(
        all_events(&f.store)
            .await
            .iter()
            .all(|e| e.kind != "review_added")
    );
    assert_eq!(f.items().await.len(), 1);
}

#[tokio::test]
async fn needs_owner_still_emitted_when_queue_fails() {
    let f = fx().await;
    let run = f.run("T-1").await;
    // make the queue write fail
    f.store
        .raw_connection()
        .unwrap()
        .execute("DROP TABLE review_items", ())
        .await
        .unwrap();
    let n = RecordingNotifier::default();
    raise_needs_owner(&f.hub, &n, &run, "relaunch_cap", "cap")
        .await
        .unwrap();
    let ev: Vec<_> = all_events(&f.store)
        .await
        .into_iter()
        .filter(|e| e.kind == "NEEDS_OWNER")
        .collect();
    assert_eq!(ev.len(), 1);
}

#[tokio::test]
async fn needs_owner_reason_files_decision_once() {
    let f = fx().await;
    let run = f.run("T-1").await;
    let n = RecordingNotifier::default();
    let tok = format!("ghp_{}", "a1B2".repeat(9));
    for _ in 0..2 {
        raise_needs_owner(&f.hub, &n, &run, "relaunch_cap", &format!("cap hit {tok}"))
            .await
            .unwrap();
    }
    raise_needs_owner(&f.hub, &n, &run, "spawn_failed", "not a decision reason")
        .await
        .unwrap();
    let items = f.items().await;
    assert_eq!(items.len(), 1);
    let i = &items[0];
    assert_eq!(i.kind, ReviewKind::Decision);
    assert_eq!(i.state, ReviewState::Pending);
    assert_eq!(i.title, "relaunch_cap");
    assert_eq!(i.reason, "relaunch_cap");
    assert_eq!(i.ticket, "T-1");
    assert_eq!(i.run_id, Some(run.id));
    assert!(!i.note.contains(&tok), "{}", i.note);
    assert!(i.url.starts_with("file://"));
    assert!(i.url.ends_with("/report.md"));
}

#[tokio::test]
async fn kebab_item_from_an_older_store_dedupes_and_parses() {
    use fleet_orchestrator::reviewq::{Reason, is_decision, normalize};
    assert_eq!(Reason::parse("ready-to-merge"), Some(Reason::ReadyToMerge));
    assert_eq!(
        Reason::parse("manager-crash-loop"),
        Some(Reason::ManagerCrashLoop)
    );
    assert_eq!(Reason::parse("unseen-review"), None);
    assert_eq!(normalize("nudge-cap"), "nudge_cap");
    assert_eq!(normalize("unseen-review"), "unseen-review");
    assert!(is_decision("tracker-write-failed") && is_decision("tracker_write_failed"));
    let f = fx().await;
    // a pending item as v0.3.x stored it
    let mut old = item("", ReviewState::Pending);
    old.ticket = "T-1".into();
    old.kind = ReviewKind::Decision;
    old.reason = "tracker-write-failed".into();
    old.title = "tracker-write-failed".into();
    let id = f.store.add_review_item(old).await.unwrap();
    let again = daemon_item(
        &f.hub,
        None,
        "demo",
        "T-1",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    assert_eq!(again, id);
    assert_eq!(f.items().await.len(), 1);
}

#[tokio::test]
async fn daemon_item_without_run_dedupes_per_ticket_and_reason() {
    let f = fx().await;
    let a = daemon_item(
        &f.hub,
        None,
        "demo",
        "T-1",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    let b = daemon_item(
        &f.hub,
        None,
        "demo",
        "T-1",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    assert_eq!(a, b);
    // a different ticket in the same project is a different item
    let g = daemon_item(
        &f.hub,
        None,
        "demo",
        "GH-7",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    assert_ne!(a, g);
    // a different project is a different item
    let c = daemon_item(
        &f.hub,
        None,
        "side",
        "T-1",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    assert_ne!(a, c);
    // once resolved, the same reason files a new one
    set(&f.hub, Some(&ItemRef::Id(a)), SetOp::Done("ok".into()))
        .await
        .unwrap();
    let d = daemon_item(
        &f.hub,
        None,
        "demo",
        "T-1",
        "tracker_write_failed",
        "x",
        None,
    )
    .await
    .unwrap();
    assert_ne!(a, d);
}

#[tokio::test]
async fn daemon_item_url_falls_back_to_mirror() {
    let f = fx().await;
    let run = f.run("T-1").await;
    f.store
        .upsert_mirror(MirrorTicket {
            project: "demo".into(),
            id: "T-1".into(),
            title: "The title".into(),
            state: "open".into(),
            labels: vec![],
            url: "https://tracker.example/T-1".into(),
            updated_at: None,
            synced_at: 0,
            first_seen: 0,
            new_issue_at: None,
            auto_fail_at: None,
        })
        .await
        .unwrap();
    daemon_item(&f.hub, Some(&run), "demo", "T-1", "disk_low", "low", None)
        .await
        .unwrap();
    assert_eq!(f.items().await[0].url, "https://tracker.example/T-1");
    let given = daemon_item(
        &f.hub,
        Some(&run),
        "demo",
        "T-1",
        "no_manager",
        "x",
        Some("https://given/1".into()),
    )
    .await
    .unwrap();
    assert_eq!(
        f.items().await.iter().find(|i| i.id == given).unwrap().url,
        "https://given/1"
    );
}

#[test]
fn pr_url_shape() {
    let r = RepoRef::from_remote("git@github.com:demo/side.git").unwrap();
    assert_eq!(pr_url(&r, 7), "https://github.com/demo/side/pull/7");
}

fn git(dir: &Path, args: &[&str]) {
    let o = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(o.status.success(), "{o:?}");
}

async fn closed(f: &Fx, ticket: &str, verdict: Verdict) -> RunRow {
    let run = f.run(ticket).await;
    f.store
        .set_run_verdict(run.id, Some(verdict))
        .await
        .unwrap();
    f.store.get_run(run.id).await.unwrap()
}

#[tokio::test]
async fn auto_fyi_on_close_without_item() {
    let f = fx().await;
    // ticket fyi with the mirror URL
    let run = closed(&f, "T-1", Verdict::Pass).await;
    f.store
        .upsert_mirror(MirrorTicket {
            project: "demo".into(),
            id: "T-1".into(),
            title: "The title".into(),
            state: "open".into(),
            labels: vec![],
            url: "https://tracker.example/T-1".into(),
            updated_at: None,
            synced_at: 0,
            first_seen: 0,
            new_issue_at: None,
            auto_fail_at: None,
        })
        .await
        .unwrap();
    let id = auto_fyi(&f.hub, &run).await.unwrap().unwrap();
    let i = f.items().await.into_iter().find(|i| i.id == id).unwrap();
    assert_eq!((i.kind, i.state), (ReviewKind::Ticket, ReviewState::Fyi));
    assert_eq!(i.url, "https://tracker.example/T-1");
    assert_eq!(i.title, "The title");
    assert_eq!(i.run_id, Some(run.id));
    // a second close for the same run adds nothing
    assert_eq!(auto_fyi(&f.hub, &run).await.unwrap(), None);

    // pr fyi from the origin remote
    let repo: PathBuf = f.dir.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    git(
        &repo,
        &["remote", "add", "origin", "git@github.com:demo/side.git"],
    );
    let run2 = f.run("T-2").await;
    f.store
        .set_checks(run2.id, Some(7), None, Some("abc"))
        .await
        .unwrap();
    f.store
        .set_run_verdict(run2.id, Some(Verdict::Fail))
        .await
        .unwrap();
    let mut run2 = f.store.get_run(run2.id).await.unwrap();
    run2.cwd = Some(repo.display().to_string());
    let id = auto_fyi(&f.hub, &run2).await.unwrap().unwrap();
    let i = f.items().await.into_iter().find(|i| i.id == id).unwrap();
    assert_eq!(i.kind, ReviewKind::Pr);
    assert_eq!(i.url, "https://github.com/demo/side/pull/7");
}

#[tokio::test]
async fn no_auto_fyi_when_item_exists() {
    let f = fx().await;
    let run = closed(&f, "T-1", Verdict::Pass).await;
    let mut n = item("https://x/1", ReviewState::Pending);
    n.run_id = Some(run.id);
    f.store.add_review_item(n).await.unwrap();
    assert_eq!(auto_fyi(&f.hub, &run).await.unwrap(), None);
    assert_eq!(f.items().await.len(), 1);

    // same ticket and URL without a run id also counts
    let run2 = closed(&f, "T-2", Verdict::Pass).await;
    let url = format!("file://{}/report.md", run2.run_dir);
    let mut n = item(&url, ReviewState::Pending);
    n.ticket = "T-2".into();
    f.store.add_review_item(n).await.unwrap();
    assert_eq!(auto_fyi(&f.hub, &run2).await.unwrap(), None);
    assert_eq!(f.items().await.len(), 2);
}

#[tokio::test]
async fn no_auto_fyi_for_relaunched() {
    let f = fx().await;
    for (t, v) in [("T-1", Verdict::Relaunched), ("T-2", Verdict::Stopped)] {
        let run = closed(&f, t, v).await;
        assert_eq!(auto_fyi(&f.hub, &run).await.unwrap(), None);
    }
    assert!(f.items().await.is_empty());
}

#[test]
fn bash_count_reads_only() {
    let d = TempDir::new().unwrap();
    assert_eq!(bash_pending_count(d.path()), None);
    let p = d.path().join("review.jsonl");
    let body = "{\"state\":\"pending\"}\n{\"state\":\"pending\"}\n{\"state\":\"changes\"}\n{\"state\":\"reviewed\"}\nnot json\n{\"state\":\"fyi\"}\n";
    fs::write(&p, body).unwrap();
    let before = fs::metadata(&p).unwrap().modified().unwrap();
    assert_eq!(bash_pending_count(d.path()), Some(2));
    assert_eq!(fs::read_to_string(&p).unwrap(), body);
    assert_eq!(fs::metadata(&p).unwrap().modified().unwrap(), before);
}

fn ri(id: i64, project: &str, state: ReviewState, created: i64) -> ReviewItem {
    ReviewItem {
        id,
        project: project.into(),
        run_id: None,
        ticket: format!("T-{id}"),
        kind: ReviewKind::Pr,
        url: format!("https://github.com/example-org/demo/pull/{id}"),
        title: format!("title {id}"),
        note: String::new(),
        state,
        review_note: String::new(),
        reason: String::new(),
        created_at: created,
        updated_at: created,
    }
}

fn now() -> jiff::Timestamp {
    "2026-12-19T10:00:00Z".parse().unwrap()
}

#[test]
fn render_golden() {
    let mut a = ri(1, "side", ReviewState::Pending, 1_766_138_400);
    a.note = "check the schema".into();
    let mut b = ri(2, "demo", ReviewState::Changes, 1_766_138_400);
    b.review_note = "rename it".into();
    let c = ri(3, "demo", ReviewState::Pending, 1_766_138_400);
    let d = ri(4, "demo", ReviewState::Fyi, 1_766_138_400);
    let mut e = ri(5, "side", ReviewState::Reviewed, 1_766_138_400);
    e.review_note = "ok".into();
    e.updated_at = 1_766_138_500;
    let mut f = ri(6, "demo", ReviewState::Merged, 1_766_138_400);
    f.updated_at = 1_766_138_600;
    let out = render(&[a, b, c, d, e, f], now());
    let want = "# Review queue

Updated 2026-12-19 10:00:00 UTC. **Pending** waits for you. **FYI** is work the fleet finished on its own: read, then mark seen.
Commands: `fleet review ls`, `fleet review done '#n' [note]`, `fleet review changes '#n' 'note'`, `fleet review seen '#n'|--all`.

## Pending

### demo

- [ ] #2 **T-2** title 2 [pr](https://github.com/example-org/demo/pull/2) - added 2025-12-19 10:00:00 - **CHANGES ASKED:** rename it
- [ ] #3 **T-3** title 3 [pr](https://github.com/example-org/demo/pull/3) - added 2025-12-19 10:00:00

### side

- [ ] #1 **T-1** title 1 [pr](https://github.com/example-org/demo/pull/1) - added 2025-12-19 10:00:00
      check the schema

## Done by the fleet, not read yet (FYI)

### demo

- #4 **T-4** title 4 [pr](https://github.com/example-org/demo/pull/4) - 2025-12-19 10:00:00

## History (last 30)

- [x] #6 demo **T-6** title 6 [pr](https://github.com/example-org/demo/pull/6) - merged 2025-12-19 10:03:20
- [x] #5 side **T-5** title 5 [pr](https://github.com/example-org/demo/pull/5) - reviewed 2025-12-19 10:01:40: ok
";
    assert_eq!(out, want);
}

#[test]
fn render_history_capped_30() {
    let items: Vec<_> = (1..=40)
        .map(|i| ri(i, "p", ReviewState::Reviewed, 1_766_138_400 + i))
        .collect();
    let out = render(&items, now());
    assert_eq!(out.matches("- [x] ").count(), 30);
    assert!(out.contains("- [x] #40 "));
    assert!(!out.contains("- [x] #10 "));
}

#[test]
fn render_has_no_em_dash_or_names() {
    let items = vec![
        ri(1, "p", ReviewState::Pending, 1_766_138_400),
        ri(2, "p", ReviewState::Fyi, 1_766_138_400),
        ri(3, "p", ReviewState::Seen, 1_766_138_400),
    ];
    let out = render(&items, now());
    assert!(!out.contains('\u{2014}'));
    assert!(!out.to_lowercase().contains("oscar"));
}

#[test]
fn write_is_atomic() {
    let d = TempDir::new().unwrap();
    let paths = Paths::from_lookup(|k| {
        (k == "FLEET_STATE_DIR").then(|| d.path().to_string_lossy().into_owned())
    });
    assert_eq!(paths.review_md, d.path().join("REVIEW.md"));
    let items = vec![ri(1, "p", ReviewState::Pending, 1_766_138_400)];
    let out = write(&paths, &items, now()).unwrap();
    assert_eq!(out, paths.review_md);
    assert_eq!(fs::read_to_string(&out).unwrap(), render(&items, now()));
    // no temp file is left behind
    let names: Vec<_> = fs::read_dir(d.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["REVIEW.md".to_string()], "{names:?}");
    write(&paths, &[], now()).unwrap();
    assert!(
        fs::read_to_string(&out)
            .unwrap()
            .contains("## History (last 30)")
    );
}

#[tokio::test]
async fn changed_renders_review_md() {
    let f = fx().await;
    file(
        &f.hub,
        item(
            "https://github.com/example-org/demo/pull/9",
            ReviewState::Pending,
        ),
    )
    .await
    .unwrap();
    let md = fs::read_to_string(f.dir.path().join("REVIEW.md")).unwrap();
    assert!(md.contains("**T-1** title"), "{md}");
}

#[tokio::test]
async fn sync_moves_merged_and_closed() {
    let f = fx().await;
    let s = f.store.as_ref();
    for n in 1..=3 {
        let mut it = item(
            &format!("https://github.com/example-org/demo/pull/{n}"),
            ReviewState::Pending,
        );
        it.ticket = format!("T-{n}");
        add(s, it).await.unwrap();
    }
    let forge = FakeForge::new();
    forge.set_pr_state(1, PrState::Merged);
    forge.set_pr_state(2, PrState::Closed);
    assert_eq!(sync::pass(s, &forge).await.unwrap(), 2);
    let states: Vec<_> = f.items().await.iter().map(|i| i.state).collect();
    assert_eq!(
        states,
        vec![
            ReviewState::Merged,
            ReviewState::Closed,
            ReviewState::Pending
        ]
    );
    assert_eq!(sync::pass(s, &forge).await.unwrap(), 0);
}

#[tokio::test]
async fn sync_ignores_non_pr() {
    let f = fx().await;
    let s = f.store.as_ref();
    let mut a = item(
        "https://github.com/example-org/demo/pull/1",
        ReviewState::Pending,
    );
    a.kind = ReviewKind::Ticket;
    add(s, a).await.unwrap();
    add(
        s,
        item("https://example.com/not-a-pr", ReviewState::Pending),
    )
    .await
    .unwrap();
    add(
        s,
        item(
            "https://github.com/example-org/demo/pull/5",
            ReviewState::Fyi,
        ),
    )
    .await
    .unwrap();
    let forge = FakeForge::new();
    forge.set_pr_state(1, PrState::Merged);
    forge.set_pr_state(5, PrState::Merged);
    assert_eq!(sync::pass(s, &forge).await.unwrap(), 0);
    assert_eq!(forge.count("pr_state"), 0);
}

#[test]
fn parse_pr_url_cases() {
    let r = RepoRef::from_remote("git@github.com:example-org/demo.git").unwrap();
    assert_eq!(parse_pr_url(&pr_url(&r, 12)), Some((r.clone(), 12)));
    assert_eq!(
        parse_pr_url("https://github.com/example-org/demo/pull/3/files"),
        Some((r, 3))
    );
    assert_eq!(
        parse_pr_url("https://gitlab.com/example-org/demo/pull/3"),
        None
    );
    assert_eq!(
        parse_pr_url("https://github.com/example-org/demo/issues/3"),
        None
    );
    assert_eq!(
        parse_pr_url("https://github.com/example-org/demo/pull/x"),
        None
    );
    assert_eq!(parse_pr_url("https://github.com/o/pull/3"), None);
    assert_eq!(parse_pr_url(""), None);
}

#[tokio::test]
async fn changed_without_state_dir_is_silent() {
    let dir = TempDir::new().unwrap();
    let clock = Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let store = fake_store::open(dir.path(), clock.clone()).await;
    let hub = Hub::new(store, clock);
    // no state dir set: filing still works and nothing is written
    file(
        &hub,
        item(
            "https://github.com/example-org/demo/pull/9",
            ReviewState::Pending,
        ),
    )
    .await
    .unwrap();
    assert!(!dir.path().join("REVIEW.md").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_changed_ends_on_the_last_store_state() {
    let f = fx().await;
    for round in 1..=10 {
        let mut it = item(
            &format!("https://github.com/example-org/demo/pull/{round}"),
            ReviewState::Pending,
        );
        it.ticket = format!("R-{round}");
        add(f.store.as_ref(), it).await.unwrap();
        let (a, b) = (f.hub.clone(), f.hub.clone());
        let t1 =
            tokio::spawn(async move { fleet_orchestrator::reviewq::changed(&a, "demo").await });
        let t2 =
            tokio::spawn(async move { fleet_orchestrator::reviewq::changed(&b, "demo").await });
        t1.await.unwrap();
        t2.await.unwrap();
        let md = fs::read_to_string(f.dir.path().join("REVIEW.md")).unwrap();
        assert!(
            md.contains(&format!("**R-{round}**")),
            "round {round}: {md}"
        );
    }
    let names: Vec<_> = fs::read_dir(f.dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(names.is_empty(), "{names:?}");
}

#[test]
fn failed_rename_removes_the_temp_file() {
    let d = TempDir::new().unwrap();
    // the target is a non-empty directory: rename onto it fails
    let target = d.path().join("REVIEW.md");
    fs::create_dir(&target).unwrap();
    fs::write(target.join("x"), "x").unwrap();
    let paths = Paths::from_lookup(|k| {
        (k == "FLEET_STATE_DIR").then(|| d.path().to_string_lossy().into_owned())
    });
    assert!(write(&paths, &[], now()).is_err());
    let tmps: Vec<_> = fs::read_dir(d.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(tmps.is_empty());
}

#[tokio::test]
async fn reviewq_set_is_store_only() {
    let f = fx().await;
    let id = f
        .store
        .add_review_item(item("https://github.com/o/r/pull/1", ReviewState::Pending))
        .await
        .unwrap();
    let r = ItemRef::Id(id);
    let out = set(&f.hub, Some(&r), SetOp::Yes).await.unwrap();
    assert_eq!(out[0].state, ReviewState::Reviewed);
    assert_eq!(out[0].review_note, "yes");
    let id2 = f
        .store
        .add_review_item(item("https://github.com/o/r/pull/2", ReviewState::Pending))
        .await
        .unwrap();
    let out = set(&f.hub, Some(&ItemRef::Id(id2)), SetOp::No)
        .await
        .unwrap();
    assert_eq!(out[0].review_note, "no");
}

#[tokio::test]
async fn review_ls_manager() {
    let f = fx().await;
    let s = f.store.as_ref();
    // T-1: latest work run is beta's, the first one alpha's and closed
    let first = f.run("T-1").await;
    s.set_run_manager(first.id, Some("alpha")).await.unwrap();
    s.transition(
        first.id,
        fleet_orchestrator::state::RunState::Closed,
        fleet_orchestrator::state::Cause::Cancel,
        None,
    )
    .await
    .unwrap();
    let latest = f.run("T-1").await;
    s.set_run_manager(latest.id, Some("beta")).await.unwrap();
    f.run("T-2").await;
    for (url, ticket, run_id) in [
        ("https://x/1", "T-1", Some(first.id)),
        ("https://x/2", "T-1", None),
        ("https://x/3", "T-2", None),
        ("https://x/4", "-", None),
        ("https://x/5", "T-9", None),
    ] {
        let mut i = item(url, ReviewState::Pending);
        i.ticket = ticket.into();
        i.run_id = run_id;
        add(s, i).await.unwrap();
    }
    let reply = fleet_orchestrator::reviewq::rpc::ls(s, f.dir.path(), &Default::default())
        .await
        .unwrap();
    let managers: Vec<_> = reply.items.iter().map(|i| i.manager.as_deref()).collect();
    assert_eq!(managers, [Some("alpha"), Some("beta"), None, None, None]);
}
