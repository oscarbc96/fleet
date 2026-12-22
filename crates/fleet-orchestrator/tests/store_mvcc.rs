//! Store mode. The MVCC spike decided on WAL (docs/spikes/mvcc.md), so `mvcc` is rejected.
//! nextest runs each test in its own process, so setting `FLEET_STORE_MODE` is safe here.

use std::sync::Arc;

use fleet_orchestrator::clock::SystemClock;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{Store, StoreMode, store_mode_from_env};

const MVCC_OFF: &str = "MVCC is off in this build (docs/spikes/mvcc.md: DECISION wal)";

fn set_mode(v: Option<&str>) {
    // SAFETY: one test per process under nextest, and no other thread reads the environment.
    match v {
        Some(v) => unsafe { std::env::set_var("FLEET_STORE_MODE", v) },
        None => unsafe { std::env::remove_var("FLEET_STORE_MODE") },
    }
}

#[tokio::test]
async fn journal_mode_reported() {
    set_mode(None);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("fleet.db");
    let s = TursoStore::open(&db, Arc::new(SystemClock)).await.unwrap();
    assert_eq!(s.journal_mode().await.unwrap(), "wal");
    drop(s);
    let s = TursoStore::open_with(&db, StoreMode::Wal).await.unwrap();
    assert_eq!(s.journal_mode().await.unwrap(), "wal");
}

#[test]
fn store_mode_env_parsed() {
    set_mode(None);
    assert_eq!(store_mode_from_env().unwrap(), StoreMode::Wal);
    set_mode(Some("wal"));
    assert_eq!(store_mode_from_env().unwrap(), StoreMode::Wal);
    for garbage in ["", "WAL2", "memory"] {
        set_mode(Some(garbage));
        let e = store_mode_from_env().unwrap_err().to_string();
        assert!(e.contains("FLEET_STORE_MODE"), "{garbage:?}: {e}");
    }
}

#[tokio::test]
async fn mvcc_env_rejected_in_wal_build() {
    set_mode(Some("mvcc"));
    assert_eq!(store_mode_from_env().unwrap_err().to_string(), MVCC_OFF);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("fleet.db");
    let e = TursoStore::open(&db, Arc::new(SystemClock))
        .await
        .err()
        .expect("open must fail");
    assert_eq!(e.to_string(), MVCC_OFF);
    let e = TursoStore::open_with(&db, StoreMode::Mvcc)
        .await
        .err()
        .expect("open_with must fail");
    assert_eq!(e.to_string(), MVCC_OFF);
    assert!(!db.exists(), "a rejected mode must not create the database");
}
