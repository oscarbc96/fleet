mod support;

use std::io::Write;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use fleet_orchestrator::checks::{Runner, TokenStep};
use fleet_orchestrator::config;
use fleet_orchestrator::secrets::LockSink;
use support::TestEnv;

const REF: &str = "op://vault/item/field";

#[derive(Default)]
struct Sink {
    locked: AtomicUsize,
    unlocked: AtomicUsize,
    missing: AtomicUsize,
}

impl LockSink for Sink {
    fn op_locked(&self) {
        self.locked.fetch_add(1, SeqCst);
    }
    fn op_missing(&self) {
        self.missing.fetch_add(1, SeqCst);
    }
    fn op_unlocked(&self) {
        self.unlocked.fetch_add(1, SeqCst);
    }
}

struct Buf(Arc<Mutex<Vec<u8>>>);
impl Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Fx {
    _env: TestEnv,
    dir: std::path::PathBuf,
    sink: Arc<Sink>,
    runner: Runner,
    logs: Arc<Mutex<Vec<u8>>>,
    _guard: tracing::subscriber::DefaultGuard,
}

fn fx(op_bin: Option<&str>) -> Fx {
    let env = TestEnv::new();
    let dir = env.temp.path().join("op");
    // SAFETY: nextest runs each test in its own process, before any thread is spawned.
    unsafe {
        std::env::set_var("FAKE_OP_DIR", &dir);
        std::env::remove_var("FLEET_GITHUB_TOKEN");
        std::env::set_var(
            "FLEET_OP_BIN",
            op_bin.map(String::from).unwrap_or_else(|| {
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/host-fakes/op").into()
            }),
        );
        std::env::set_var("FLEET_GH_BIN", "/nonexistent/gh");
    }
    let logs = Arc::new(Mutex::new(Vec::new()));
    let l2 = logs.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || Buf(l2.clone()))
        .with_ansi(false)
        .finish();
    let guard = tracing::subscriber::set_default(sub);
    let sink = Arc::new(Sink::default());
    let runner = Runner::new().with_lock_sink(sink.clone());
    Fx {
        _env: env,
        dir,
        sink,
        runner,
        logs,
        _guard: guard,
    }
}

fn cfg(reference: Option<&str>) -> config::Config {
    let mut c = config::embedded_default().unwrap();
    c.github.token = reference.map(String::from);
    c
}

fn log(f: &Fx) -> String {
    String::from_utf8_lossy(&f.logs.lock().unwrap()).into_owned()
}

#[tokio::test]
async fn locked_op_retries_and_calls_sink_once_per_lock() {
    let f = fx(None);
    std::fs::write(f.dir.join("locked"), "").unwrap();
    let step = f.runner.token_step(&cfg(Some(REF)), 100).await;
    assert!(
        matches!(step, TokenStep::Locked { retry_at } if retry_at > 100),
        "{step:?}"
    );
    assert_eq!(f.sink.locked.load(SeqCst), 1);
    assert_eq!(f.sink.unlocked.load(SeqCst), 0);
}

#[tokio::test]
async fn missing_op_binary_is_reported_as_missing_and_is_no_lock() {
    let f = fx(Some("/nonexistent/op"));
    let step = f.runner.token_step(&cfg(Some(REF)), 0).await;
    assert!(
        matches!(step, TokenStep::OpMissing { retry_at } if retry_at > 0),
        "{step:?}"
    );
    assert_eq!(f.sink.missing.load(SeqCst), 1);
    assert_eq!(f.sink.locked.load(SeqCst), 0);
    assert!(!log(&f).contains("locked"), "{}", log(&f));
}

#[tokio::test]
async fn unlock_signal_after_found() {
    let f = fx(None);
    std::fs::write(f.dir.join("locked"), "").unwrap();
    f.runner.token_step(&cfg(Some(REF)), 0).await;
    std::fs::remove_file(f.dir.join("locked")).unwrap();
    std::fs::write(f.dir.join("items/op:__vault_item_field"), "tok").unwrap();
    // the 60 s lock cache would hide the unlock; a caller that wants the fresh state invalidates
    f.runner.invalidate_token();
    let step = f.runner.token_step(&cfg(Some(REF)), 100).await;
    assert_eq!(step, TokenStep::Found("tok".into()));
    assert_eq!(f.sink.unlocked.load(SeqCst), 1);
    // no second unlock without a lock in between
    f.runner.token_step(&cfg(Some(REF)), 200).await;
    assert_eq!(f.sink.unlocked.load(SeqCst), 1);
}

#[tokio::test]
async fn missing_ref_retries_with_configured_warning() {
    let f = fx(None);
    let step = f.runner.token_step(&cfg(Some(REF)), 0).await;
    assert!(
        matches!(step, TokenStep::Retry { retry_at } if retry_at > 0),
        "{step:?}"
    );
    let l = log(&f);
    assert!(
        l.contains("configured [github] token reference failed"),
        "{l}"
    );
    assert!(!l.contains("no GitHub token"), "{l}");
    assert_eq!(f.sink.locked.load(SeqCst), 0);
}

#[tokio::test]
async fn io_error_retries_and_does_not_disable() {
    let dir = tempfile::tempdir().unwrap();
    let op = dir.path().join("op");
    std::fs::write(&op, "#!/bin/sh\necho 'network down' >&2\nexit 1\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&op, std::fs::Permissions::from_mode(0o755)).unwrap();
    let f = fx(Some(op.to_str().unwrap()));
    let step = f.runner.token_step(&cfg(Some(REF)), 10).await;
    assert!(
        matches!(step, TokenStep::Retry { retry_at } if retry_at > 10),
        "{step:?}"
    );
    assert!(log(&f).contains("will retry"), "{}", log(&f));
    assert_eq!(f.sink.locked.load(SeqCst), 0);
}

#[tokio::test]
async fn shared_cache_has_one_lock_verdict_for_checks_and_opener() {
    // A-I5: after the unlock the opener must not serve a stale Locked from a cache of its own
    use fleet_orchestrator::secrets::{Cached, OpCli, SecretSource};
    let f = fx(None);
    let sink = f.sink.clone();
    let cache = Arc::new(Cached::new(OpCli::from_env().with_sink(sink.clone())));
    let runner = Runner::new().with_shared_secrets(cache.clone(), sink.clone());
    std::fs::write(f.dir.join("locked"), "").unwrap();
    assert!(matches!(
        runner.token_step(&cfg(Some(REF)), 0).await,
        TokenStep::Locked { .. }
    ));
    // the opener's read hits the shared Locked entry: no new `op` call
    assert!(cache.read(REF).is_err());
    std::fs::remove_file(f.dir.join("locked")).unwrap();
    std::fs::write(f.dir.join("items/op:__vault_item_field"), "tok").unwrap();
    runner.invalidate_token();
    assert_eq!(
        runner.token_step(&cfg(Some(REF)), 100).await,
        TokenStep::Found("tok".into())
    );
    // the opener sees the unlocked value from the same cache, so no second lock edge
    assert_eq!(cache.read(REF).as_deref(), Ok("tok"));
    assert_eq!(sink.locked.load(SeqCst), 1);
    assert_eq!(sink.unlocked.load(SeqCst), 1);
}
