use std::collections::BTreeSet;
use std::fs;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config::TrackerBackend;
use fleet_orchestrator::tracker::{
    Cursor, FakeTracker, LocalTracker, NewTicket, Ticket, TicketState, Tracker, TrackerError,
    is_ready, ready,
};
use tempfile::TempDir;

fn write(dir: &TempDir, name: &str, text: &str) {
    fs::write(dir.path().join(format!("{name}.md")), text).unwrap();
}

fn local(d: &TempDir) -> LocalTracker {
    LocalTracker::new(d.path().to_path_buf())
}

fn read(d: &TempDir, name: &str) -> String {
    fs::read_to_string(d.path().join(format!("{name}.md"))).unwrap()
}

fn tk(id: &str, state: TicketState, labels: &[&str]) -> Ticket {
    Ticket {
        id: id.into(),
        title: id.into(),
        state,
        labels: labels.iter().map(|s| s.to_string()).collect(),
        body: String::new(),
        url: String::new(),
        updated_at: None,
    }
}

fn ids(v: Vec<Ticket>) -> Vec<String> {
    v.into_iter().map(|t| t.id).collect()
}

#[tokio::test]
async fn reads_bash_file_name_and_spelling() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "T-0003-fix-login",
        "---\ntitle: Fix login\nstatus: in-progress\n---\n\nBody\n",
    );
    let t = local(&d).get("T-0003").await.unwrap();
    assert_eq!(t.id, "T-0003");
    assert_eq!(t.state, TicketState::InProgress);
    assert!(t.url.ends_with("T-0003-fix-login.md"), "{}", t.url);
    assert_eq!(
        ids(local(&d).list(None).await.unwrap()),
        vec!["T-0003".to_string()]
    );
}

#[tokio::test]
async fn write_keeps_bash_name_and_spelling() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "T-0003-fix-login",
        "---\ntitle: Fix login\nstatus: todo\n---\n\nBody\n",
    );
    let tr = local(&d);
    tr.set_state("T-0003", TicketState::InProgress)
        .await
        .unwrap();
    let raw = read(&d, "T-0003-fix-login");
    assert!(raw.contains("\nstatus: in-progress\n"), "{raw}");
    assert!(!d.path().join("T-0003.md").exists());
    assert_eq!(
        tr.get("T-0003").await.unwrap().state,
        TicketState::InProgress
    );
}

#[tokio::test]
async fn m1_file_round_trip() {
    let d = TempDir::new().unwrap();
    let src = "---\nid: T-1\ntitle: Fix: the thing\nstate: ready\nlabels: [fleet, bug]\nextra: keep\n---\n\nBody line\nmore\n";
    write(&d, "T-1", src);
    let tr = local(&d);
    let t = tr.get("T-1").await.unwrap();
    assert_eq!(t.title, "Fix: the thing");
    assert_eq!(t.labels, vec!["fleet", "bug"]);
    assert_eq!(t.body, "Body line\nmore\n");
    tr.set_state("T-1", TicketState::InProgress).await.unwrap();
    let raw = read(&d, "T-1");
    assert!(
        raw.contains("\nstate: in_progress\nlabels: [fleet, bug]\nextra: keep\n---\n"),
        "{raw}"
    );
    assert_eq!(tr.get("T-1").await.unwrap().state, TicketState::InProgress);
}

#[tokio::test]
async fn all_seven_states_round_trip() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: t\nstate: todo\n---\nx\n");
    let tr = local(&d);
    for s in [
        TicketState::Todo,
        TicketState::Ready,
        TicketState::InProgress,
        TicketState::Blocked,
        TicketState::Review,
        TicketState::Done,
        TicketState::Cancelled,
    ] {
        tr.set_state("T-1", s).await.unwrap();
        // bash has no `ready` status: Todo and Ready both write `todo` and read as Ready
        let want = if s == TicketState::Todo {
            TicketState::Ready
        } else {
            s
        };
        assert_eq!(tr.get("T-1").await.unwrap().state, want);
    }
}

#[tokio::test]
async fn comment_goes_under_log() {
    let d = TempDir::new().unwrap();
    let src = "---\ntitle: t\nstate: ready\n---\nbody\n";
    write(&d, "T-1", src);
    let clock = std::sync::Arc::new(FakeClock::new("2026-12-19T10:00:00Z".parse().unwrap()));
    let tr = LocalTracker::with_clock(d.path().to_path_buf(), clock);
    tr.comment("T-1", "looks good").await.unwrap();
    let raw = read(&d, "T-1");
    assert!(raw.starts_with(src));
    let tail = &raw[src.len()..];
    assert!(tail.starts_with("\n## Log\n\n### 2026-12-19 "), "{tail:?}");
    assert!(tail.ends_with("\nlooks good\n"), "{tail:?}");
    let stamp = tail["\n## Log\n\n### ".len()..].lines().next().unwrap();
    assert_eq!(stamp.len(), 19, "{stamp:?}");
    // a second comment lands in the same section, and set_state logs too
    tr.comment("T-1", "second").await.unwrap();
    tr.set_state("T-1", TicketState::Done).await.unwrap();
    let raw = read(&d, "T-1");
    assert_eq!(raw.matches("## Log").count(), 1, "{raw}");
    assert!(raw.contains("status -> done\n"), "{raw}");
    assert!(raw.find("second").unwrap() < raw.find("status -> done").unwrap());
}

#[tokio::test]
async fn comment_goes_before_a_later_section() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "T-1",
        "---\ntitle: t\nstate: ready\n---\nbody\n\n## Log\n\n### 2026-01-01 00:00:00\nold\n\n## Notes\nkeep\n",
    );
    local(&d).comment("T-1", "new").await.unwrap();
    let raw = read(&d, "T-1");
    assert!(
        raw.find("new").unwrap() < raw.find("## Notes").unwrap(),
        "{raw}"
    );
    assert!(raw.ends_with("## Notes\nkeep\n"), "{raw}");
}

#[tokio::test]
async fn create_numbers_after_both_forms() {
    let d = TempDir::new().unwrap();
    write(&d, "T-7", "---\ntitle: a\nstate: todo\n---\nx\n");
    write(&d, "T-0009-x", "---\ntitle: b\nstatus: todo\n---\nx\n");
    let tr = local(&d);
    let t = tr
        .create(NewTicket {
            title: "New thing".into(),
            body: "body here".into(),
            kind: Some("bug".into()),
            priority: Some(2),
            labels: vec!["fleet".into()],
        })
        .await
        .unwrap();
    assert_eq!(t.id, "T-10");
    assert_eq!(t.title, "New thing");
    assert_eq!(t.state, TicketState::Ready);
    assert_eq!(t.labels, vec!["fleet"]);
    let raw0 = read(&d, "T-10");
    assert!(
        raw0.contains("\nstatus: todo\ntype: bug\npriority: 2\n"),
        "{raw0}"
    );
    tr.link_pr("T-10", "https://example.test/pr/1")
        .await
        .unwrap();
    tr.link_pr("T-10", "https://example.test/pr/2")
        .await
        .unwrap();
    let raw = read(&d, "T-10");
    assert_eq!(raw.matches("\npr: ").count(), 1);
    assert!(raw.contains("pr/2"));
}

#[tokio::test]
async fn list_changed_by_mtime() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    write(&d, "T-2", "---\ntitle: b\nstate: ready\n---\nx\n");
    let at = |s: u64| SystemTime::UNIX_EPOCH + Duration::from_secs(s);
    for (n, s) in [("T-1", 1000), ("T-2", 2000)] {
        fs::File::options()
            .write(true)
            .open(d.path().join(format!("{n}.md")))
            .unwrap()
            .set_modified(at(s))
            .unwrap();
    }
    let tr = local(&d);
    let full = tr.list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(ids(full.tickets), vec!["T-1", "T-2"]);
    assert_eq!(full.cursor.value.as_deref(), Some("2000000000000"));
    assert!(!full.not_modified);
    let part = tr
        .list_changed(&Cursor {
            value: Some("1000000000000".into()),
            etag: None,
        })
        .await
        .unwrap();
    assert_eq!(ids(part.tickets), vec!["T-2"]);
    let none = tr.list_changed(&full.cursor).await.unwrap();
    assert!(none.tickets.is_empty() && none.not_modified);
    assert_eq!(none.cursor.value.as_deref(), Some("2000000000000"));
}

#[tokio::test]
async fn ready_includes_todo_with_label() {
    // an unchanged bash folder: `status: todo` with no label is ready
    let d = TempDir::new().unwrap();
    write(&d, "A-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    write(
        &d,
        "A-2",
        "---\ntitle: b\nstatus: todo\nlabels: [fleet]\n---\nx\n",
    );
    write(&d, "A-3", "---\ntitle: c\nstatus: todo\n---\nx\n");
    write(
        &d,
        "A-4",
        "---\ntitle: d\nstate: done\nlabels: [fleet]\n---\nx\n",
    );
    write(
        &d,
        "A-5",
        "---\ntitle: e\nstatus: blocked\nlabels: [fleet]\n---\nx\n",
    );
    let all = local(&d).list(None).await.unwrap();
    assert_eq!(
        ids(ready(&all, "fleet", &BTreeSet::new())),
        vec!["A-1", "A-2", "A-3"]
    );
    let open: BTreeSet<String> = ["A-2".to_string()].into();
    assert_eq!(ids(ready(&all, "fleet", &open)), vec!["A-1", "A-3"]);
    assert!(is_ready(&tk("X", TicketState::Ready, &[]), "go"));
    assert!(!is_ready(&tk("X", TicketState::Todo, &["go"]), "go"));
}

#[tokio::test]
async fn same_second_different_nanos_is_seen() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: a\nstatus: todo\n---\nx\n");
    write(&d, "T-2", "---\ntitle: b\nstatus: todo\n---\nx\n");
    let at = |n: u32| SystemTime::UNIX_EPOCH + Duration::new(5000, n);
    let touch = |name: &str, n: u32| {
        fs::File::options()
            .write(true)
            .open(d.path().join(format!("{name}.md")))
            .unwrap()
            .set_modified(at(n))
            .unwrap();
    };
    touch("T-1", 100);
    touch("T-2", 100);
    let tr = local(&d);
    let first = tr.list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(first.tickets.len(), 2);
    touch("T-2", 900);
    let next = tr.list_changed(&first.cursor).await.unwrap();
    assert_eq!(ids(next.tickets), vec!["T-2"]);
    assert!(tr.list_changed(&next.cursor).await.unwrap().not_modified);
}

#[tokio::test]
async fn empty_or_headerless_files_are_skipped() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: a\nstatus: todo\n---\nx\n");
    write(&d, "T-2", "");
    write(&d, "T-3", "just text, no front matter\n");
    let tr = local(&d);
    assert_eq!(ids(tr.list(None).await.unwrap()), vec!["T-1"]);
    let ch = tr.list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(ids(ch.tickets), vec!["T-1"]);
}

#[tokio::test]
async fn slug_file_wins_and_ids_are_unique() {
    let d = TempDir::new().unwrap();
    write(&d, "T-3", "---\ntitle: bare\nstatus: todo\n---\nx\n");
    write(&d, "T-3-x", "---\ntitle: slug\nstatus: todo\n---\nx\n");
    let tr = local(&d);
    assert_eq!(tr.get("T-3").await.unwrap().title, "slug");
    let all = tr.list(None).await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].title, "slug");
    tr.set_state("T-3", TicketState::Done).await.unwrap();
    assert!(read(&d, "T-3-x").contains("status: done"));
    assert!(read(&d, "T-3").contains("status: todo"));
    // no temp files left behind
    let n = fs::read_dir(d.path()).unwrap().count();
    assert_eq!(n, 2);
}

#[test]
fn parse_both_spellings() {
    for s in ["in_progress", "in-progress"] {
        assert_eq!(TicketState::parse(s), Some(TicketState::InProgress));
    }
    assert_eq!(TicketState::InProgress.as_str(), "in_progress");
    assert_eq!(TicketState::parse("blocked"), Some(TicketState::Blocked));
    assert_eq!(TicketState::parse("nope"), None);
    assert!(TicketState::Done.is_closed() && TicketState::Cancelled.is_closed());
    assert!(!TicketState::Review.is_closed());
}

#[test]
fn no_transition_message() {
    let e = TrackerError::NoTransition {
        state: "Done".into(),
        available: vec!["a".into(), "b".into()],
    };
    assert_eq!(e.to_string(), "no transition to Done; available: a, b");
}

#[tokio::test]
async fn one_bad_file_is_skipped() {
    let d = TempDir::new().unwrap();
    write(&d, "A-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    write(&d, "A-2", "---\ntitle: z\nstate: bogus\n---\nx\n");
    fs::write(d.path().join("A-3.md"), [0xff, 0xfe, 0x00]).unwrap();
    write(&d, "bad name", "---\ntitle: b\nstate: ready\n---\nx\n");
    write(&d, "A-4", "---\ntitle: d\nstate: ready\n---\nx\n");
    assert_eq!(
        ids(local(&d).list(Some(TicketState::Ready)).await.unwrap()),
        vec!["A-1", "A-4"]
    );
}

#[tokio::test]
async fn bad_ids_and_missing_tickets_error() {
    let d = TempDir::new().unwrap();
    let tr = local(&d);
    assert!(tr.get("../x").await.is_err());
    assert!(matches!(
        tr.get("T-9").await,
        Err(TrackerError::NotFound(_))
    ));
}

#[tokio::test]
async fn create_and_link_reject_unsafe_values() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: t\nstate: ready\n---\nx\n");
    let tr = local(&d);
    let nt = |title: &str, labels: &[&str]| NewTicket {
        title: title.into(),
        body: "x".into(),
        labels: labels.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    assert!(tr.create(nt("a\nb", &[])).await.is_err());
    assert!(tr.create(nt("a", &["x,y"])).await.is_err());
    assert!(tr.create(nt("a", &["x]"])).await.is_err());
    let bad_kind = NewTicket {
        title: "a".into(),
        kind: Some("x\nstatus: done".into()),
        ..Default::default()
    };
    assert!(tr.create(bad_kind).await.is_err());
    assert!(tr.link_pr("T-1", "u\nstate: done").await.is_err());
    assert_eq!(tr.get("T-1").await.unwrap().state, TicketState::Ready);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_ticket_create_race_gives_distinct_ids() {
    let d = TempDir::new().unwrap();
    let dir = d.path().to_path_buf();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (dir, gate) = (dir.clone(), gate.clone());
            tokio::spawn(async move {
                gate.wait().await;
                LocalTracker::new(dir)
                    .create(NewTicket {
                        title: "race".into(),
                        ..Default::default()
                    })
                    .await
                    .map(|t| t.id)
            })
        })
        .collect();
    let mut got = BTreeSet::new();
    for h in handles {
        got.insert(h.await.unwrap().expect("create must retry, not fail"));
    }
    assert_eq!(got.len(), 8);
}

#[tokio::test]
async fn fake_tracker_records_and_fails() {
    let f = FakeTracker::with(vec![tk("GH-7", TicketState::Ready, &[])]);
    assert_eq!(f.backend(), TrackerBackend::Github);
    let first = f.list_changed(&Cursor::default()).await.unwrap();
    assert_eq!(first.tickets.len(), 1);
    f.set_state("GH-7", TicketState::InProgress).await.unwrap();
    f.comment("GH-7", "hi").await.unwrap();
    f.link_pr("GH-7", "u").await.unwrap();
    f.create(NewTicket {
        title: "T".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        f.writes(),
        vec![
            "set_state GH-7 in_progress",
            "comment GH-7 hi",
            "link_pr GH-7 u",
            "create T"
        ]
    );
    let next = f.list_changed(&first.cursor).await.unwrap();
    assert_eq!(next.tickets.len(), 2);
    f.not_modified_next();
    assert!(f.list_changed(&next.cursor).await.unwrap().not_modified);
    f.fail_next(TrackerError::Locked);
    assert_eq!(f.get("GH-7").await, Err(TrackerError::Locked));
    assert!(f.get("GH-7").await.is_ok());
    f.push_change(tk("GH-8", TicketState::Todo, &[]));
    assert_eq!(
        ids(f.list_changed(&next.cursor).await.unwrap().tickets),
        vec!["GH-8"]
    );
}

#[tokio::test]
async fn run_write_never_reopens_a_closed_ticket() {
    // A-I4: an owner-closed ticket stays closed; only the explicit write reopens it
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: One\nstatus: done\n---\n\nBody\n");
    let tr = local(&d);
    tr.set_state("T-1", TicketState::Review).await.unwrap();
    assert_eq!(tr.get("T-1").await.unwrap().state, TicketState::Done);
    tr.set_state_explicit("T-1", TicketState::Review)
        .await
        .unwrap();
    assert_eq!(tr.get("T-1").await.unwrap().state, TicketState::Review);
}

#[tokio::test]
async fn front_matter_fleet_keys_become_labels() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "T-1",
        "---\ntitle: X\nstatus: todo\nlabels: [bug]\nfleet.exec: \"light\"\nfleet.requires.window: 22:00-08:00\n---\n\nBody\n",
    );
    let t = local(&d).get("T-1").await.unwrap();
    assert_eq!(
        t.labels,
        vec![
            "bug".to_string(),
            "fleet:exec=light".into(),
            "fleet:requires.window=22:00-08:00".into()
        ]
    );
}

#[tokio::test]
async fn a_file_that_is_not_utf8_is_unreadable() {
    let d = TempDir::new().unwrap();
    fs::write(d.path().join("T-1.md"), b"---\ntitle: \xff\n---\n").unwrap();
    let e = local(&d)
        .set_state("T-1", TicketState::Review)
        .await
        .unwrap_err();
    assert!(matches!(e, TrackerError::Unreadable(_)), "{e:?}");
}

#[tokio::test]
async fn the_fake_does_not_reopen_a_closed_ticket_on_a_run_write() {
    let f = FakeTracker::with(vec![tk("GH-1", TicketState::Done, &[])]);
    f.set_state("GH-1", TicketState::Todo).await.unwrap();
    assert_eq!(f.get("GH-1").await.unwrap().state, TicketState::Done);
    f.set_state_explicit("GH-1", TicketState::Todo)
        .await
        .unwrap();
    assert_eq!(f.get("GH-1").await.unwrap().state, TicketState::Todo);
}

#[derive(Clone, Default)]
struct Log(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_skipped_file_is_logged_once_per_file_and_reason() {
    let log = Log::default();
    let sink = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish(),
    );
    let d = TempDir::new().unwrap();
    let t = local(&d);
    let put = |name: &str, text: &str, secs: u64| {
        write(&d, name, text);
        fs::File::options()
            .write(true)
            .open(d.path().join(format!("{name}.md")))
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    };
    let count = |needle: &str| {
        String::from_utf8(log.0.lock().unwrap().clone())
            .unwrap()
            .matches(needle)
            .count()
    };
    let poll = async || {
        for _ in 0..3 {
            t.list(None).await.unwrap();
        }
    };

    put("T-1", "no front matter\n", 1);
    put("T-2", "---\nstate: nonsense\n---\n", 1);
    put("bad name", "x\n", 1);
    poll().await;
    assert_eq!(count("skipping unreadable ticket"), 2);
    assert_eq!(count("bad file name"), 1);

    // the reason changes while the file's size and time stay the same
    put("T-2", "---\nstate: whatever\n---\n", 1);
    poll().await;
    assert_eq!(count("skipping unreadable ticket"), 3);

    // the file changes, the reason stays
    put("T-1", "still no front matter\n", 2);
    poll().await;
    assert_eq!(count("skipping unreadable ticket"), 4);

    // readable again, then broken again exactly as before
    put("T-1", "---\ntitle: ok\n---\n", 2);
    poll().await;
    put("T-1", "still no front matter\n", 2);
    poll().await;
    assert_eq!(count("skipping unreadable ticket"), 5);

    // removed, then put back exactly as before
    fs::remove_file(d.path().join("T-1.md")).unwrap();
    poll().await;
    put("T-1", "still no front matter\n", 2);
    poll().await;
    assert_eq!(count("skipping unreadable ticket"), 6);
}

#[tokio::test]
async fn a_file_that_is_not_utf8_is_logged_once() {
    let log = Log::default();
    let sink = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish(),
    );
    let d = TempDir::new().unwrap();
    fs::write(d.path().join("T-1.md"), b"---\ntitle: \xff\n---\n").unwrap();
    let t = local(&d);
    for _ in 0..3 {
        assert!(t.list(None).await.unwrap().is_empty());
    }
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        text.matches("skipping unreadable ticket").count(),
        1,
        "{text}"
    );
}
