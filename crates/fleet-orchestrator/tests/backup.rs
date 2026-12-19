use std::sync::Arc;
use std::time::Duration;

use fleet_orchestrator::backup;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::store::turso::TursoStore;

#[tokio::test]
async fn nightly_copies_once_a_day_and_keeps_two() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("fleet.db");
    let clock = Arc::new(FakeClock::new("2026-12-19T01:00:00Z".parse().unwrap()));
    let s = TursoStore::open(&db, clock.clone()).await.unwrap();
    let (newest, previous) = backup::paths(&db);

    assert!(backup::nightly(&s, &db, clock.as_ref()).await.unwrap());
    assert!(std::fs::metadata(&newest).unwrap().len() > 0);
    assert!(!previous.exists());

    // later the same day: nothing to do
    clock.advance(Duration::from_secs(3600));
    assert!(!backup::nightly(&s, &db, clock.as_ref()).await.unwrap());

    // next day: the first copy becomes the previous one
    let first = std::fs::read(&newest).unwrap();
    clock.advance(Duration::from_secs(86_400));
    assert!(backup::nightly(&s, &db, clock.as_ref()).await.unwrap());
    assert_eq!(std::fs::read(&previous).unwrap(), first);

    // two days on: still two copies, no temp file left
    clock.advance(Duration::from_secs(86_400));
    assert!(backup::nightly(&s, &db, clock.as_ref()).await.unwrap());
    let mut names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".bak"))
        .collect();
    names.sort();
    assert_eq!(names, vec!["fleet.db.bak", "fleet.db.bak.1"]);

    // a restart on the same day does not copy again (the day is remembered in the store)
    drop(s);
    let s = TursoStore::open(&db, clock.clone()).await.unwrap();
    assert!(!backup::nightly(&s, &db, clock.as_ref()).await.unwrap());
}
