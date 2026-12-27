use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use fleet_orchestrator::cfgcache::ProjectCfgCache;
use fleet_orchestrator::config::embedded_default;
use fleet_orchestrator::paths::Paths;

fn setup() -> (tempfile::TempDir, ProjectCfgCache, std::path::PathBuf) {
    let t = tempfile::TempDir::new().unwrap();
    let home = t.path().join("home").display().to_string();
    let state = t.path().join("state").display().to_string();
    let paths = Paths::from_lookup(|k| match k {
        "FLEET_OPENCODE_BIN" => Some(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/host-fakes/opencode"
            )
            .to_string(),
        ),
        "HOME" => Some(home.clone()),
        "FLEET_STATE_DIR" => Some(state.clone()),
        _ => None,
    });
    let root = t.path().join("demo");
    fs::create_dir_all(&root).unwrap();
    let cache = ProjectCfgCache::new(paths, embedded_default().unwrap());
    (t, cache, root)
}

#[test]
fn hit_then_reload_on_change() {
    let (_t, cache, root) = setup();
    let base = cache.get("demo", Some(root.clone()));
    fs::write(
        root.join(".fleet.toml"),
        "[auto_manage]\nmax_per_day = 77\n",
    )
    .unwrap();
    let c = cache.get("demo", Some(root.clone()));
    assert_eq!(c.auto_manage.max_per_day, 77, "file change reloads");
    assert_ne!(base.auto_manage.max_per_day, 77);
    // same stamps: served from the cache even if the parse would differ now
    let again = cache.get("demo", Some(root));
    assert_eq!(again.auto_manage.max_per_day, 77);
    assert_eq!(cache.warn_count(), 0);
}

#[test]
fn broken_file_warns_once_and_falls_back() {
    let (_t, cache, root) = setup();
    fs::write(root.join(".fleet.toml"), "this is = = not toml").unwrap();
    let global = embedded_default().unwrap();
    for _ in 0..5 {
        let c = cache.get("demo", Some(root.clone()));
        assert_eq!(c.auto_manage.max_per_day, global.auto_manage.max_per_day);
    }
    assert_eq!(cache.warn_count(), 1);
    fs::write(root.join(".fleet.toml"), "still = = broken, differently").unwrap();
    cache.get("demo", Some(root));
    assert_eq!(cache.warn_count(), 2, "a different error warns again");
}

#[test]
fn concurrent_misses_share_one_load_and_one_warning() {
    const CALLERS: usize = 8;
    const WAIT: Duration = Duration::from_secs(30);
    let (t, cache, slow) = setup();
    let other = t.path().join("other");
    fs::create_dir_all(&other).unwrap();
    fs::write(slow.join(".fleet.toml"), "this is = = not toml").unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let loads = Arc::new(AtomicUsize::new(0));
    let cache = cache.with_load_hook({
        let (gate, loads) = (gate.clone(), loads.clone());
        move |name| {
            if name != "demo" {
                return;
            }
            loads.fetch_add(1, Ordering::SeqCst);
            let shut = gate.0.lock().unwrap();
            let _open = gate
                .1
                .wait_timeout_while(shut, WAIT, |open| !*open)
                .unwrap();
        }
    });
    let (others, joined) = std::thread::scope(|s| {
        let cache = &cache;
        let callers: Vec<_> = (0..CALLERS)
            .map(|_| {
                let root = slow.clone();
                s.spawn(move || cache.get("demo", Some(root)))
            })
            .collect();
        // every caller either waits for the load in flight or has started its own
        let deadline = Instant::now() + WAIT;
        while cache.joins() + loads.load(Ordering::SeqCst) < CALLERS && Instant::now() < deadline {
            std::thread::yield_now();
        }
        // a second project is served while the first one's load is held
        let (tx, rx) = channel();
        s.spawn(move || tx.send(cache.get("other", Some(other))).unwrap());
        let others = rx.recv_timeout(Duration::from_secs(10)).is_ok();
        let joined = cache.joins();
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        for c in callers {
            c.join().unwrap();
        }
        (others, joined)
    });
    assert!(others, "another project waited for the held load");
    assert_eq!(loads.load(Ordering::SeqCst), 1, "one load per miss");
    assert_eq!(joined, CALLERS - 1);
    assert_eq!(cache.warn_count(), 1, "one warning per miss");
}
