mod support;

use fleet_orchestrator::secrets::{Cached, OpCli, SecretError, SecretSource, github_token};
use std::path::PathBuf;
use std::time::Duration;
use support::TestEnv;

const REF: &str = "op://vault/item/field";

struct Fx {
    _env: TestEnv,
    dir: PathBuf,
    op: OpCli,
}

fn fx() -> Fx {
    let env = TestEnv::new();
    let dir = env.temp.path().join("op");
    // SAFETY: nextest runs each test in its own process, and nothing here spawns threads yet.
    unsafe { std::env::set_var("FAKE_OP_DIR", &dir) };
    let op = OpCli::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/host-fakes/op"
    ));
    Fx { _env: env, dir, op }
}

fn put(f: &Fx, r: &str, v: &str) {
    std::fs::write(f.dir.join("items").join(r.replace('/', "_")), v).unwrap();
}

fn calls(f: &Fx) -> usize {
    std::fs::read_to_string(f.dir.join("calls.log"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

#[test]
fn reads_value_from_op() {
    let f = fx();
    put(&f, REF, "s3cret-value");
    assert_eq!(f.op.read(REF).unwrap(), "s3cret-value");
}

#[test]
fn locked_is_locked() {
    let f = fx();
    std::fs::write(f.dir.join("locked"), "").unwrap();
    assert_eq!(f.op.read(REF), Err(SecretError::Locked));
}

#[test]
fn missing_is_missing() {
    let f = fx();
    assert_eq!(f.op.read(REF), Err(SecretError::Missing(REF.into())));
}

#[test]
fn non_ref_refused() {
    let f = fx();
    assert!(matches!(f.op.read("ghp_x"), Err(SecretError::NotARef(_))));
    assert_eq!(calls(&f), 0);
}

#[test]
fn cache_hits_once_in_ttl() {
    let f = fx();
    put(&f, REF, "v");
    let c = Cached::new(f.op.clone());
    assert_eq!(c.read(REF).unwrap(), "v");
    assert_eq!(c.read(REF).unwrap(), "v");
    assert_eq!(calls(&f), 1);
}

#[test]
fn locked_cached_60s() {
    let f = fx();
    std::fs::write(f.dir.join("locked"), "").unwrap();
    let c = Cached::new(f.op.clone());
    assert_eq!(c.read(REF), Err(SecretError::Locked));
    assert_eq!(c.read(REF), Err(SecretError::Locked));
    assert_eq!(calls(&f), 1);
}

#[test]
fn locked_expires_and_invalidate_rereads() {
    let f = fx();
    std::fs::write(f.dir.join("locked"), "").unwrap();
    let c = Cached::with_ttls(
        f.op.clone(),
        Duration::from_secs(600),
        Duration::from_millis(50),
    );
    assert_eq!(c.read(REF), Err(SecretError::Locked));
    std::fs::remove_file(f.dir.join("locked")).unwrap();
    put(&f, REF, "v");
    assert_eq!(c.read(REF), Err(SecretError::Locked));
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(c.read(REF).unwrap(), "v");
    // a cached value is dropped on demand (the caller saw an auth error)
    put(&f, REF, "v2");
    assert_eq!(c.read(REF).unwrap(), "v");
    assert_eq!(c.reresolve(REF).unwrap(), "v2");
}

#[test]
fn error_display_never_has_value() {
    let f = fx();
    let value = "ghp_ABCDEFGHIJKLMNOPQRSTUVWX";
    put(&f, REF, value);
    // a source that fails after having seen the value, plus a real Io error
    let bad = OpCli::new("/nonexistent/op");
    let errs = [
        bad.read(REF).unwrap_err(),
        f.op.read("ghp_x").unwrap_err(),
        f.op.read("op://v/none/f").unwrap_err(),
        SecretError::Locked,
    ];
    for e in errs {
        let s = format!("{e} {e:?}");
        assert!(!s.contains(value), "{s}");
    }
    // an op that echoes the value on stderr is masked
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("op");
    std::fs::write(
        &script,
        format!("#!/bin/sh\necho 'bad {value} for op://vault/item/field' >&2\nexit 1\n"),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let e = OpCli::new(&script).read(REF).unwrap_err();
    let s = format!("{e} {e:?}");
    assert!(matches!(e, SecretError::Io(_)));
    assert!(!s.contains(value) && !s.contains("op://"), "{s}");
}

#[test]
fn github_token_env_then_ref_then_gh() {
    let f = fx();
    put(&f, REF, "from-ref");
    let dir = tempfile::tempdir().unwrap();
    let gh = dir.path().join("gh");
    std::fs::write(&gh, "#!/bin/sh\necho from-gh\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    // SAFETY: single-threaded test process (nextest).
    unsafe {
        std::env::set_var("FLEET_GH_BIN", &gh);
        std::env::set_var("FLEET_GITHUB_TOKEN", "from-env");
    }
    assert_eq!(github_token(&f.op, Some(REF)).unwrap(), "from-env");
    unsafe { std::env::remove_var("FLEET_GITHUB_TOKEN") };
    assert_eq!(github_token(&f.op, Some(REF)).unwrap(), "from-ref");
    assert_eq!(github_token(&f.op, None).unwrap(), "from-gh");
    unsafe { std::env::set_var("FLEET_GH_BIN", dir.path().join("none")) };
    assert_eq!(
        github_token(&f.op, None),
        Err(SecretError::Missing("gh auth token".into()))
    );
}

#[test]
fn missing_op_binary_is_not_a_lock() {
    let e = OpCli::new("/nonexistent/op").read(REF).unwrap_err();
    assert_eq!(e, SecretError::OpMissing);
    assert_eq!(e.to_string(), "`op` is not on fleetd's PATH");
}

#[test]
fn hung_op_is_killed_at_the_timeout_and_reads_as_locked() {
    // A-I7
    let f = fx();
    std::fs::write(f.dir.join("hang"), "").unwrap();
    let op = f.op.clone().with_timeout(Duration::from_millis(300));
    let t = std::time::Instant::now();
    assert_eq!(op.read(REF), Err(SecretError::Locked));
    assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
    assert_eq!(calls(&f), 1);
}

#[test]
fn concurrent_misses_share_one_op_call() {
    // A-I7: single flight per reference
    let f = fx();
    put(&f, REF, "v");
    std::fs::write(f.dir.join("delay"), "1").unwrap();
    let c = std::sync::Arc::new(Cached::new(f.op.clone()));
    let hs: Vec<_> = (0..4)
        .map(|_| {
            let c = c.clone();
            std::thread::spawn(move || c.read(REF))
        })
        .collect();
    for h in hs {
        assert_eq!(h.join().unwrap().unwrap(), "v");
    }
    assert_eq!(calls(&f), 1);
}
