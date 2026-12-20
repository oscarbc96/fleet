use std::collections::BTreeSet;
use std::fs;

use fleet_orchestrator::tracker::{LocalTracker, TicketState, Tracker};
use tempfile::TempDir;

fn write(dir: &TempDir, id: &str, text: &str) {
    fs::write(dir.path().join(format!("{id}.md")), text).unwrap();
}

#[test]
fn parses_front_matter() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "T-1",
        "---\nid: T-1\ntitle: Fix: the thing\nstate: in_progress\nlabels: [fleet, bug]\n---\n\nBody line\nmore\n",
    );
    let t = LocalTracker::new(d.path().to_path_buf())
        .get("T-1")
        .unwrap();
    assert_eq!(t.id, "T-1");
    assert_eq!(t.title, "Fix: the thing");
    assert_eq!(t.state, TicketState::InProgress);
    assert_eq!(t.labels, vec!["fleet", "bug"]);
    assert_eq!(t.body, "Body line\nmore\n");
}

#[test]
fn ready_rules() {
    let d = TempDir::new().unwrap();
    write(&d, "A-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    write(
        &d,
        "A-2",
        "---\ntitle: b\nstate: todo\nlabels: [fleet]\n---\nx\n",
    );
    write(&d, "A-3", "---\ntitle: c\nstate: todo\n---\nx\n");
    write(
        &d,
        "A-4",
        "---\ntitle: d\nstate: done\nlabels: [fleet]\n---\nx\n",
    );
    write(&d, "A-5", "---\ntitle: e\nstate: ready\n---\nx\n");
    let tr = LocalTracker::new(d.path().to_path_buf());
    let none = BTreeSet::new();
    let ready: Vec<String> = tr
        .list_ready(&none)
        .unwrap()
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert_eq!(ready, vec!["A-1", "A-2", "A-5"]);
    let open: BTreeSet<String> = ["A-2".to_string()].into();
    let left: Vec<String> = tr
        .list_ready(&open)
        .unwrap()
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert_eq!(left, vec!["A-1", "A-5"]);
}

#[test]
fn one_bad_file_is_skipped() {
    let d = TempDir::new().unwrap();
    write(&d, "A-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    write(&d, "A-2", "no front matter at all\n");
    fs::write(d.path().join("A-3.md"), [0xff, 0xfe, 0x00]).unwrap();
    write(&d, "A-4", "---\ntitle: d\nstate: ready\n---\nx\n");
    let tr = LocalTracker::new(d.path().to_path_buf());
    let ready: Vec<String> = tr
        .list_ready(&BTreeSet::new())
        .unwrap()
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert_eq!(ready, vec!["A-1", "A-4"]);
}

#[test]
fn resolves_by_file_name_when_front_matter_id_differs() {
    let d = TempDir::new().unwrap();
    write(
        &d,
        "B-1",
        "---\nid: OTHER-9\ntitle: t\nstate: ready\n---\nx\n",
    );
    let tr = LocalTracker::new(d.path().to_path_buf());
    assert_eq!(tr.get("B-1").unwrap().id, "B-1");
    tr.set_state("B-1", TicketState::Done).unwrap();
    assert_eq!(tr.get("B-1").unwrap().state, TicketState::Done);
    let ready = tr.list_ready(&BTreeSet::new()).unwrap();
    assert!(ready.is_empty());
}

#[test]
fn create_and_link_pr() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: t\nstate: ready\n---\nx\n");
    let tr = LocalTracker::new(d.path().to_path_buf());
    let t = tr
        .create("New thing", "body here", &["fleet".to_string()])
        .unwrap();
    assert_eq!(t.id, "T-2");
    let got = tr.get("T-2").unwrap();
    assert_eq!(got.title, "New thing");
    assert_eq!(got.labels, vec!["fleet"]);
    assert_eq!(got.state, TicketState::Todo);
    tr.link_pr("T-2", "https://example.test/pr/1").unwrap();
    let raw = fs::read_to_string(d.path().join("T-2.md")).unwrap();
    assert!(raw.contains("\npr: https://example.test/pr/1\n"), "{raw}");
    tr.link_pr("T-2", "https://example.test/pr/2").unwrap();
    let raw = fs::read_to_string(d.path().join("T-2.md")).unwrap();
    assert_eq!(raw.matches("\npr: ").count(), 1);
    assert!(raw.contains("pr/2"));
}

#[test]
fn set_state_rewrites_only_state_line() {
    let d = TempDir::new().unwrap();
    let src = "---\nid: T-1\ntitle: t\nstate: ready\nlabels: [fleet]\nextra: keep\n---\n\nstate: ready in body\n";
    write(&d, "T-1", src);
    let tr = LocalTracker::new(d.path().to_path_buf());
    tr.set_state("T-1", TicketState::Done).unwrap();
    let got = fs::read_to_string(d.path().join("T-1.md")).unwrap();
    assert_eq!(
        got,
        src.replacen("state: ready\nlabels", "state: done\nlabels", 1)
    );
    assert_eq!(tr.get("T-1").unwrap().state, TicketState::Done);
}

#[test]
fn comment_appends() {
    let d = TempDir::new().unwrap();
    let src = "---\ntitle: t\nstate: ready\n---\nbody\n";
    write(&d, "T-1", src);
    let clock = std::sync::Arc::new(fleet_orchestrator::clock::FakeClock::new(
        "2026-12-19T10:00:00Z".parse().unwrap(),
    ));
    let tr = LocalTracker::with_clock(d.path().to_path_buf(), clock);
    tr.comment("T-1", "looks good").unwrap();
    let got = fs::read_to_string(d.path().join("T-1.md")).unwrap();
    assert!(got.starts_with(src));
    let tail = &got[src.len()..];
    assert!(tail.starts_with("\n## Comment "), "{tail:?}");
    assert!(tail.ends_with("\nlooks good\n"), "{tail:?}");
    let stamp = tail["\n## Comment ".len()..].lines().next().unwrap();
    assert!(stamp.starts_with("2026-12-19 "), "{stamp:?}");
    assert_eq!(stamp.len(), 16, "{stamp:?}");
}

#[test]
fn bad_ids_and_missing_tickets_error() {
    let d = TempDir::new().unwrap();
    let tr = LocalTracker::new(d.path().to_path_buf());
    assert!(tr.get("../x").is_err());
    assert!(tr.get("T-9").is_err());
}

#[test]
fn bad_stem_is_skipped_in_list_ready() {
    let d = TempDir::new().unwrap();
    write(&d, "A-1", "---\ntitle: a\nstate: ready\n---\nx\n");
    fs::write(
        d.path().join("bad name.md"),
        "---\ntitle: b\nstate: ready\n---\nx\n",
    )
    .unwrap();
    let tr = LocalTracker::new(d.path().to_path_buf());
    let ready: Vec<String> = tr
        .list_ready(&BTreeSet::new())
        .unwrap()
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert_eq!(ready, vec!["A-1"]);
}

#[test]
fn create_and_link_reject_unsafe_values() {
    let d = TempDir::new().unwrap();
    write(&d, "T-1", "---\ntitle: t\nstate: ready\n---\nx\n");
    let tr = LocalTracker::new(d.path().to_path_buf());
    assert!(tr.create("a\nb", "x", &[]).is_err());
    assert!(tr.create("a", "x", &["x,y".to_string()]).is_err());
    assert!(tr.create("a", "x", &["x]".to_string()]).is_err());
    assert!(tr.link_pr("T-1", "u\nstate: done").is_err());
    assert_eq!(tr.get("T-1").unwrap().state, TicketState::Ready);
}

#[test]
fn local_ticket_create_race_gives_distinct_ids() {
    let d = TempDir::new().unwrap();
    let dir = d.path().to_path_buf();
    let gate = std::sync::Arc::new(std::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (dir, gate) = (dir.clone(), gate.clone());
            std::thread::spawn(move || {
                gate.wait();
                LocalTracker::new(dir)
                    .create("race", "b", &[])
                    .map(|t| t.id)
            })
        })
        .collect();
    let ids: BTreeSet<String> = handles
        .into_iter()
        .map(|h| h.join().unwrap().expect("create must retry, not fail"))
        .collect();
    assert_eq!(ids.len(), 8);
}
