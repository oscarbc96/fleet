use std::fs;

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
