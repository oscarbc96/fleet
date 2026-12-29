mod support;

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::config::{JanitorCfg, embedded_default};
use fleet_orchestrator::forge::CheckState;
use fleet_orchestrator::janitor::{
    Action, ActionKind, ExecReport, LsofProbe, Plan, Probe, dir_size, execute, execute_with,
    git_command, output_timeout, plan,
};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::project::Project;
use fleet_orchestrator::state::{Cause, RunState};
use fleet_orchestrator::store::{NewRun, RunId, Store, Verdict};
use support::TestEnv;
use support::mem_store::MemStore;

const DAY: Duration = Duration::from_secs(86_400);

/// Process-wide scratch for `TMPDIR` and the fake `lsof` (set once; nextest runs one test per
/// process).
fn global_tmp() -> &'static Path {
    static T: OnceLock<tempfile::TempDir> = OnceLock::new();
    T.get_or_init(|| {
        let d = tempfile::TempDir::new().unwrap();
        let bin = d.path().join("lsof");
        fs::write(
            &bin,
            "#!/bin/sh\ncase \"$1\" in -t) exit 1;; esac\nprintf 'p1\\nfcwd\\nn/\\n'\n",
        )
        .unwrap();
        let mut perm = fs::metadata(&bin).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o755);
        fs::set_permissions(&bin, perm).unwrap();
        // SAFETY: set once before any other thread reads the environment in this test process.
        unsafe {
            std::env::set_var("TMPDIR", d.path().join("tmp"));
            std::env::set_var("FLEET_LSOF_BIN", &bin);
        }
        fs::create_dir_all(d.path().join("tmp")).unwrap();
        d
    })
    .path()
}

struct FakeProbe {
    live: Option<Vec<PathBuf>>,
    locks: Vec<PathBuf>,
    now: SystemTime,
}

impl FakeProbe {
    fn idle() -> FakeProbe {
        FakeProbe {
            live: Some(vec![]),
            locks: vec![],
            now: SystemTime::now(),
        }
    }
}

impl Probe for FakeProbe {
    fn live_paths(&self) -> Option<Vec<PathBuf>> {
        self.live.clone()
    }
    fn lock_held(&self, file: &Path) -> bool {
        let f = file.canonicalize().unwrap_or(file.to_path_buf());
        self.locks.iter().any(|l| *l == f || *l == file)
    }
    fn now(&self) -> SystemTime {
        self.now
    }
}

struct Fx {
    env: TestEnv,
    store: MemStore,
    paths: Paths,
    root: PathBuf,
}

impl Fx {
    async fn new() -> Fx {
        global_tmp();
        let env = TestEnv::new();
        let vars: HashMap<String, String> = env.env_vars().into_iter().collect();
        let paths = Paths::from_lookup(|k| vars.get(k).cloned());
        let root = env.temp.path().join("work").canonicalize_or_create();
        fs::create_dir_all(&paths.state_dir).unwrap();
        Fx {
            env,
            store: MemStore::new().await,
            paths,
            root,
        }
    }

    fn cfg(&self) -> JanitorCfg {
        let mut c = embedded_default().unwrap().janitor;
        c.roots = vec![];
        c.extra_paths = vec![];
        c.keep_run_logs = Duration::from_secs(7 * 86_400);
        c
    }

    async fn project(&self, name: &str) -> PathBuf {
        let dir = make_repo(&self.root, name);
        self.store
            .s
            .upsert_project(&Project {
                name: name.into(),
                root: dir.clone(),
            })
            .await
            .unwrap();
        self.store.s.mark_adopted(name).await.unwrap();
        dir
    }

    async fn run(&self, project: &str, ticket: &str, cwd: Option<&Path>, run_dir: &Path) -> RunId {
        self.store
            .s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: project.into(),
                ticket: ticket.into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: fleet_orchestrator::config::ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: cwd.map(Path::to_path_buf),
                run_dir: run_dir.to_path_buf(),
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

    async fn close(&self, id: RunId) {
        self.store
            .s
            .transition(id, RunState::Closed, Cause::Cancel, None)
            .await
            .unwrap();
    }

    async fn plan(&self, cfg: &JanitorCfg, probe: &dyn Probe) -> Plan {
        plan(&self.store.s, cfg, &self.paths, probe).await.unwrap()
    }
}

trait CanonOrCreate {
    fn canonicalize_or_create(self) -> PathBuf;
}
impl CanonOrCreate for PathBuf {
    fn canonicalize_or_create(self) -> PathBuf {
        fs::create_dir_all(&self).unwrap();
        self.canonicalize().unwrap()
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn make_repo(root: &Path, name: &str) -> PathBuf {
    let dir = root.join(name);
    fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-q", "-b", "main"]);
    fs::write(dir.join("Cargo.toml"), "[package]\nname=\"x\"\n").unwrap();
    git(&dir, &["add", "."]);
    git(&dir, &["commit", "-q", "-m", "init"]);
    // An origin so `ls-remote` works.
    let origin = root.join(format!("{name}-origin.git"));
    git(root, &["init", "-q", "--bare", origin.to_str().unwrap()]);
    git(&dir, &["remote", "add", "origin", origin.to_str().unwrap()]);
    git(&dir, &["push", "-q", "origin", "main"]);
    dir.canonicalize().unwrap()
}

fn add_worktree(main: &Path, branch: &str) -> PathBuf {
    let dir = fleet_orchestrator::worktree::sibling(main, branch);
    git(
        main,
        &["worktree", "add", "-q", "-b", branch, dir.to_str().unwrap()],
    );
    dir.canonicalize().unwrap()
}

fn age_all(p: &Path, by: Duration) {
    let t = SystemTime::now() - by;
    fn go(p: &Path, t: SystemTime) {
        let m = fs::symlink_metadata(p).unwrap();
        if m.is_dir() {
            for e in fs::read_dir(p).unwrap() {
                go(&e.unwrap().path(), t);
            }
            fs::File::open(p).unwrap().set_modified(t).unwrap();
        } else if m.is_file() {
            fs::File::open(p).unwrap().set_modified(t).unwrap();
        }
    }
    go(p, t);
}

fn make_target(checkout: &Path) -> PathBuf {
    let t = checkout.join("target/debug");
    fs::create_dir_all(&t).unwrap();
    fs::write(t.join("big.bin"), vec![1u8; 64 * 1024]).unwrap();
    checkout.join("target")
}

fn skipped_reason<'a>(plan: &'a Plan, path: &Path) -> Option<&'a str> {
    plan.skipped
        .iter()
        .find(|(p, _)| p == path)
        .map(|(_, r)| r.as_str())
}

fn run_exec(plan: &Plan, paths: &Paths, dry: bool) -> (ExecReport, String) {
    let mut log = Vec::new();
    let r = execute(plan, &paths.state_dir.join("janitor-trash"), dry, &mut log);
    (r, String::from_utf8(log).unwrap())
}

#[test]
fn execute_only_empties_a_dir_named_janitor_trash() {
    let d = tempfile::tempdir().unwrap();
    let other = d.path().join("precious");
    fs::create_dir_all(&other).unwrap();
    fs::write(other.join("keep.txt"), "x").unwrap();
    let mut log = Vec::new();
    execute(&Plan::default(), &other, false, &mut log);
    assert!(other.join("keep.txt").exists(), "not a janitor trash dir");
    let trash = d.path().join("janitor-trash");
    fs::create_dir_all(&trash).unwrap();
    fs::write(trash.join("old"), "x").unwrap();
    execute(&Plan::default(), &trash, false, &mut log);
    assert!(!trash.join("old").exists());
}

async fn closed_merged_worktree(fx: &Fx, branch: &str) -> (PathBuf, PathBuf, RunId) {
    let main = fx.project("demo").await;
    let wt = add_worktree(&main, branch);
    let id = fx.run("demo", "T-1", Some(&wt), &fx.root.join("rd")).await;
    fx.close(id).await;
    (main, wt, id)
}

#[tokio::test]
async fn merged_closed_worktree_removed_and_branch_deleted() {
    let fx = Fx::new().await;
    let (main, wt, id) = closed_merged_worktree(&fx, "feat/a").await;
    let head = git(&wt, &["rev-parse", "HEAD"]);
    fx.store
        .s
        .set_checks(id, None, Some(CheckState::Green), Some(&head))
        .await
        .unwrap();
    fx.store.s.set_merged_at(id).await.unwrap();
    age_all(&wt, 5 * DAY);

    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    let a = p
        .actions
        .iter()
        .find(|a| a.kind == ActionKind::Worktree)
        .expect("worktree action");
    assert_eq!(a.path, wt);
    assert_eq!(a.branch.as_deref(), Some("feat/a"));
    let (r, log) = run_exec(&p, &fx.paths, false);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    assert!(!wt.exists());
    assert!(git(&main, &["branch", "--list", "feat/a"]).is_empty());
    assert!(log.contains(" worktree "), "{log}");
}

#[tokio::test]
async fn abandoned_unpushed_worktree_removed() {
    let fx = Fx::new().await;
    let (_main, wt, id) = closed_merged_worktree(&fx, "feat/b").await;
    fx.store
        .s
        .set_run_verdict(id, Some(Verdict::Abandoned))
        .await
        .unwrap();
    age_all(&wt, 5 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(p.actions.iter().any(|a| a.path == wt), "{:?}", p.skipped);

    // Pushed branch: kept.
    let fx2 = Fx::new().await;
    let (_m, wt2, id2) = closed_merged_worktree(&fx2, "feat/b").await;
    git(&wt2, &["push", "-q", "origin", "feat/b"]);
    fx2.store
        .s
        .set_run_verdict(id2, Some(Verdict::Abandoned))
        .await
        .unwrap();
    age_all(&wt2, 5 * DAY);
    let p2 = fx2.plan(&fx2.cfg(), &FakeProbe::idle()).await;
    assert!(!p2.actions.iter().any(|a| a.path == wt2));
}

#[tokio::test]
async fn worktree_of_a_run_placed_on_a_host_is_kept() {
    let fx = Fx::new().await;
    let (_main, wt, id) = closed_merged_worktree(&fx, "feat/b").await;
    fx.store
        .s
        .set_run_verdict(id, Some(Verdict::Abandoned))
        .await
        .unwrap();
    age_all(&wt, 5 * DAY);
    // it had this worktree on the hub before it moved
    assert!(fx.store.s.place_run(id, Some("vm")).await.unwrap());
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(!p.actions.iter().any(|a| a.path == wt), "{:?}", p.actions);
}

#[tokio::test]
async fn abandoned_run_keeps_branch_and_unpushed_commit() {
    let fx = Fx::new().await;
    let (main, wt, id) = closed_merged_worktree(&fx, "feat/u").await;
    fs::write(wt.join("work.txt"), "never pushed").unwrap();
    git(&wt, &["add", "work.txt"]);
    git(&wt, &["commit", "-q", "-m", "unpushed"]);
    let head = git(&wt, &["rev-parse", "HEAD"]);
    fx.store
        .s
        .set_run_verdict(id, Some(Verdict::Abandoned))
        .await
        .unwrap();
    age_all(&wt, 5 * DAY);

    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    let (r, _) = run_exec(&p, &fx.paths, false);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    assert!(!wt.exists());
    assert_eq!(git(&main, &["rev-parse", "refs/heads/feat/u"]), head);
}

#[tokio::test]
async fn dirty_worktree_skipped() {
    let fx = Fx::new().await;
    let (_main, wt, id) = closed_merged_worktree(&fx, "feat/c").await;
    let head = git(&wt, &["rev-parse", "HEAD"]);
    fx.store
        .s
        .set_checks(id, None, Some(CheckState::Green), Some(&head))
        .await
        .unwrap();
    fx.store.s.set_merged_at(id).await.unwrap();
    fs::write(wt.join("untracked.txt"), "x").unwrap();
    age_all(&wt, 5 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(!p.actions.iter().any(|a| a.path == wt));
    assert_eq!(skipped_reason(&p, &wt), Some("dirty"));
}

#[tokio::test]
async fn open_run_worktree_never_touched() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let wt = add_worktree(&main, "feat/d");
    fx.run("demo", "T-1", Some(&wt), &fx.root.join("rd")).await;
    make_target(&wt);
    age_all(&wt, 10 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(!p.actions.iter().any(|a| a.path.starts_with(&wt)));
    assert_eq!(skipped_reason(&p, &wt.join("target")), Some("live run"));
}

#[tokio::test]
async fn idle_target_moved_then_deleted() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    let a = p
        .actions
        .iter()
        .find(|a| a.kind == ActionKind::Target)
        .expect("target action");
    assert_eq!(a.path, target);
    assert!(a.bytes > 0);
    let trash = fx.paths.state_dir.join("janitor-trash");
    let (r, _) = run_exec(&p, &fx.paths, false);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    assert!(r.freed_bytes > 0);
    assert!(!target.exists());
    assert_eq!(fs::read_dir(&trash).map(|d| d.count()).unwrap_or(0), 0);
}

#[tokio::test]
async fn recent_target_write_is_busy() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    fs::write(target.join("debug/fresh.o"), "x").unwrap();
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(p.actions.is_empty());
    assert_eq!(skipped_reason(&p, &target), Some("busy"));
}

#[tokio::test]
async fn held_cargo_lock_is_busy() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    let lock = target.join("debug/.cargo-lock");
    fs::write(&lock, "").unwrap();
    age_all(&main, 10 * DAY);
    let mut probe = FakeProbe::idle();
    probe.locks = vec![lock.canonicalize().unwrap()];
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(p.actions.is_empty());
    assert_eq!(skipped_reason(&p, &target), Some("busy"));
}

#[tokio::test]
async fn recent_file_skips_checkout() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    let f = main.join("Cargo.toml");
    fs::File::options()
        .write(true)
        .open(&f)
        .unwrap()
        .set_modified(SystemTime::now() - DAY)
        .unwrap();
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(p.actions.is_empty());
    assert_eq!(skipped_reason(&p, &target), Some("recent file"));
}

#[tokio::test]
async fn lsof_failure_means_everything_live() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    let mut probe = FakeProbe::idle();
    probe.live = None;
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(p.actions.is_empty());
    assert_eq!(
        skipped_reason(&p, &target),
        Some("lsof failed: treating as live")
    );
}

#[tokio::test]
async fn symlinked_live_cwd_is_live() {
    let fx = Fx::new().await;
    let real = make_repo(&fx.root, "side");
    make_target(&real);
    age_all(&real, 10 * DAY);
    let links = fx.env.temp.path().join("links");
    fs::create_dir_all(&links).unwrap();
    std::os::unix::fs::symlink(&fx.root, links.join("work")).unwrap();
    let mut cfg = fx.cfg();
    cfg.roots = vec![links.join("work").to_string_lossy().into_owned()];
    let mut probe = FakeProbe::idle();
    probe.live = Some(vec![real.join("target/debug/big.bin")]);
    let p = fx.plan(&cfg, &probe).await;
    assert!(!p.actions.iter().any(|a| a.path.starts_with(&real)));
    assert_eq!(skipped_reason(&p, &real.join("target")), Some("in use"));
    // Without the live path the same root yields the action.
    let p2 = fx.plan(&cfg, &FakeProbe::idle()).await;
    assert!(p2.actions.iter().any(|a| a.path == real.join("target")));
}

#[tokio::test]
async fn unmanaged_repo_beside_project_untouched() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let other = make_repo(&fx.root, "side");
    make_target(&other);
    make_target(&main);
    age_all(&fx.root, 10 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(p.actions.iter().any(|a| a.path == main.join("target")));
    assert!(!p.actions.iter().any(|a| a.path.starts_with(&other)));
    assert!(skipped_reason(&p, &other.join("target")).is_none());
}

#[tokio::test]
async fn run_logs_keep_brief_and_report() {
    let fx = Fx::new().await;
    fx.project("demo").await;
    let rd = fx.paths.run_dir("demo", "T-1", RunKind::Work, 1);
    fs::create_dir_all(rd.join("data/opencode/log")).unwrap();
    for f in [
        "brief.md",
        "report.md",
        "stream.jsonl",
        "data/opencode/log/x.log",
        "data/opencode/session.db",
    ] {
        fs::write(rd.join(f), "data").unwrap();
    }
    age_all(&rd, 30 * DAY);
    // keep_run_logs covers open runs; closed ones are `fleet prune`'s
    fx.run("demo", "T-1", None, &rd).await;
    let mut probe = FakeProbe::idle();
    // The fake clock stamped the run at 1_800_000_000 s.
    probe.now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + 10 * DAY;
    let p = fx.plan(&fx.cfg(), &probe).await;
    let mut got: Vec<_> = p
        .actions
        .iter()
        .filter(|a| a.kind == ActionKind::RunData)
        .map(|a| a.path.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    got.sort();
    assert_eq!(got, ["log", "stream.jsonl"]);
    // Touched more recently than keep_run_logs: nothing.
    probe.now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + DAY;
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(!p.actions.iter().any(|a| a.kind == ActionKind::RunData));
}

#[tokio::test]
async fn idle_open_run_keeps_its_state_files() {
    let fx = Fx::new().await;
    fx.project("demo").await;
    let rd = fx.paths.run_dir("demo", "T-1", RunKind::Work, 1);
    fs::create_dir_all(rd.join("data/opencode/log")).unwrap();
    let keep = [
        "spawn.json",
        "status",
        "meta.json",
        "inbox.md",
        "brief.md",
        "report.md",
        "guard.json",
    ];
    let logs = ["stream.jsonl", "transcript.log"];
    for f in keep.iter().chain(logs.iter()) {
        fs::write(rd.join(f), "data").unwrap();
    }
    fs::write(rd.join("data/opencode/log/x.log"), "data").unwrap();
    age_all(&rd, 40 * DAY);
    // a queued run, idle for longer than keep_run_logs
    fx.run("demo", "T-1", None, &rd).await;
    let mut probe = FakeProbe::idle();
    probe.now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + 40 * DAY;
    let p = fx.plan(&fx.cfg(), &probe).await;
    let mut got: Vec<_> = p
        .actions
        .iter()
        .filter(|a| a.kind == ActionKind::RunData)
        .map(|a| a.path.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    got.sort();
    assert_eq!(got, ["log", "stream.jsonl", "transcript.log"]);
}

#[tokio::test]
async fn run_logs_of_closed_runs_are_left_to_prune() {
    let fx = Fx::new().await;
    fx.project("demo").await;
    let rd = fx.paths.run_dir("demo", "T-1", RunKind::Work, 1);
    fs::create_dir_all(&rd).unwrap();
    fs::write(rd.join("stream.jsonl"), "data").unwrap();
    age_all(&rd, 30 * DAY);
    let id = fx.run("demo", "T-1", None, &rd).await;
    fx.close(id).await;
    let mut probe = FakeProbe::idle();
    probe.now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + 40 * DAY;
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(!p.actions.iter().any(|a| a.kind == ActionKind::RunData));
}

#[tokio::test]
async fn chromium_temp_older_than_6h_only() {
    let fx = Fx::new().await;
    let tmp = std::env::temp_dir();
    let old = tmp.join("org.chromium.Chromium.scoped_dir.OLD1");
    let new = tmp.join("org.chromium.Chromium.scoped_dir.NEW1");
    let other = tmp.join("org.chromium.other.OLD2");
    for d in [&old, &new, &other] {
        fs::create_dir_all(d).unwrap();
        fs::write(d.join("f"), "x").unwrap();
    }
    age_all(&old, Duration::from_secs(7 * 3600));
    age_all(&other, DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    let old = old.canonicalize().unwrap();
    let new = new.canonicalize().unwrap();
    assert!(
        p.actions
            .iter()
            .any(|a| a.kind == ActionKind::Temp && a.path == old),
        "{:?}",
        p.skipped
    );
    assert!(!p.actions.iter().any(|a| a.path == new));
    assert!(
        !p.actions
            .iter()
            .any(|a| a.path.ends_with("org.chromium.other.OLD2"))
    );
}

#[tokio::test]
async fn dry_run_changes_nothing_but_logs() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(!p.actions.is_empty());
    let (r, log) = run_exec(&p, &fx.paths, true);
    assert!(target.join("debug/big.bin").exists());
    assert_eq!(r.freed_bytes, 0);
    assert!(r.failed.is_empty());
    assert!(log.contains("target"), "{log}");
    assert!(log.contains("dry-run"), "{log}");
    assert!(!fx.paths.state_dir.join("janitor-trash").exists());
}

#[tokio::test]
async fn vm_image_reported_not_deleted() {
    let fx = Fx::new().await;
    let img = fx.root.join("vms/disk/data.img");
    fs::create_dir_all(img.parent().unwrap()).unwrap();
    fs::write(&img, vec![7u8; 128 * 1024]).unwrap();
    let mut cfg = fx.cfg();
    cfg.roots = vec![fx.root.to_string_lossy().into_owned()];
    let p = fx.plan(&cfg, &FakeProbe::idle()).await;
    assert!(
        p.report_only.iter().any(|(path, b)| *path == img && *b > 0),
        "{:?}",
        p.report_only
    );
    assert!(!p.actions.iter().any(|a| a.path == img));
    let (_r, _) = run_exec(&p, &fx.paths, false);
    assert!(img.exists());
}

#[test]
fn dir_size_counts_allocated_blocks() {
    let d = tempfile::TempDir::new().unwrap();
    fs::write(d.path().join("a"), vec![1u8; 10_000]).unwrap();
    assert!(dir_size(d.path()) >= 10_000);
    let _ = Action {
        kind: ActionKind::Extra,
        path: PathBuf::new(),
        bytes: 0,
        repo: None,
        branch: None,
        head: None,
        abandoned: false,
    };
}

/// Probe whose answers can change between plan and execute.
struct SwitchProbe {
    live: std::sync::Mutex<Vec<PathBuf>>,
    locks: std::sync::Mutex<Vec<PathBuf>>,
    calls: std::sync::atomic::AtomicUsize,
    now: SystemTime,
}

impl SwitchProbe {
    fn new() -> SwitchProbe {
        SwitchProbe {
            live: Default::default(),
            locks: Default::default(),
            calls: Default::default(),
            now: SystemTime::now(),
        }
    }
    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Probe for SwitchProbe {
    fn live_paths(&self) -> Option<Vec<PathBuf>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(self.live.lock().unwrap().clone())
    }
    fn lock_held(&self, file: &Path) -> bool {
        self.locks.lock().unwrap().iter().any(|l| l == file)
    }
    fn now(&self) -> SystemTime {
        self.now
    }
}

fn exec_with(plan: &Plan, paths: &Paths, probe: &dyn Probe) -> ExecReport {
    let mut log = Vec::new();
    execute_with(
        plan,
        &paths.state_dir.join("janitor-trash"),
        false,
        &mut log,
        probe,
    )
}

#[tokio::test]
async fn recent_file_keeps_unpushed_worktree() {
    let fx = Fx::new().await;
    let (_main, wt, id) = closed_merged_worktree(&fx, "feat/e").await;
    fx.store
        .s
        .set_run_verdict(id, Some(Verdict::Abandoned))
        .await
        .unwrap();
    fs::write(wt.join("work.txt"), "x").unwrap();
    git(&wt, &["add", "."]);
    git(&wt, &["commit", "-q", "-m", "wip"]);
    age_all(&wt, 10 * DAY);
    fs::File::open(wt.join("work.txt"))
        .unwrap()
        .set_modified(SystemTime::now() - DAY)
        .unwrap();
    let p = fx.plan(&fx.cfg(), &FakeProbe::idle()).await;
    assert!(!p.actions.iter().any(|a| a.path == wt));
    assert_eq!(skipped_reason(&p, &wt), Some("recent file"));
}

#[tokio::test]
async fn head_moved_after_plan_is_not_deleted() {
    let fx = Fx::new().await;
    let (main, wt, id) = closed_merged_worktree(&fx, "feat/f").await;
    let head = git(&wt, &["rev-parse", "HEAD"]);
    fx.store
        .s
        .set_checks(id, None, Some(CheckState::Green), Some(&head))
        .await
        .unwrap();
    fx.store.s.set_merged_at(id).await.unwrap();
    age_all(&wt, 5 * DAY);
    let probe = SwitchProbe::new();
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(p.actions.iter().any(|a| a.path == wt));
    git(&wt, &["commit", "-q", "--allow-empty", "-m", "late"]);
    let r = exec_with(&p, &fx.paths, &probe);
    assert!(wt.exists());
    assert!(!git(&main, &["branch", "--list", "feat/f"]).is_empty());
    assert_eq!(r.failed.len(), 1, "{:?}", r.failed);
}

#[tokio::test]
async fn branch_pushed_after_plan_is_not_deleted() {
    let fx = Fx::new().await;
    let (_main, wt, id) = closed_merged_worktree(&fx, "feat/g").await;
    fx.store
        .s
        .set_run_verdict(id, Some(Verdict::Abandoned))
        .await
        .unwrap();
    age_all(&wt, 5 * DAY);
    let probe = SwitchProbe::new();
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(p.actions.iter().any(|a| a.path == wt));
    git(&wt, &["push", "-q", "origin", "feat/g"]);
    let r = exec_with(&p, &fx.paths, &probe);
    assert!(wt.exists());
    assert_eq!(r.failed.len(), 1, "{:?}", r.failed);
}

#[tokio::test]
async fn lsof_is_reread_for_each_action_and_blocks() {
    let fx = Fx::new().await;
    let a = fx.project("demo").await;
    let b = fx.project("side").await;
    let ta = make_target(&a);
    let tb = make_target(&b);
    age_all(&fx.root, 10 * DAY);
    let probe = SwitchProbe::new();
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert_eq!(p.actions.len(), 2);
    let before = probe.calls();
    // A process starts inside the second checkout after planning.
    probe
        .live
        .lock()
        .unwrap()
        .push(b.join("target/debug/big.bin"));
    let r = exec_with(&p, &fx.paths, &probe);
    assert!(probe.calls() >= before + 2, "one lsof read per action");
    assert!(!ta.exists());
    assert!(tb.exists());
    assert_eq!(r.failed.len(), 1);
    assert_eq!(r.failed[0].1, "in use");
}

#[tokio::test]
async fn lock_taken_after_plan_blocks() {
    let fx = Fx::new().await;
    let a = fx.project("demo").await;
    let t = make_target(&a);
    let lock = t.join("debug/.cargo-lock");
    fs::write(&lock, "").unwrap();
    age_all(&fx.root, 10 * DAY);
    let probe = SwitchProbe::new();
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert_eq!(p.actions.len(), 1);
    probe.locks.lock().unwrap().push(lock);
    let r = exec_with(&p, &fx.paths, &probe);
    assert!(t.exists());
    assert_eq!(r.failed[0].1, "busy");
}

#[tokio::test]
async fn live_cwd_at_checkout_root_protects_target() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let target = make_target(&main);
    age_all(&main, 10 * DAY);
    for live in [main.clone(), main.join("src")] {
        let mut probe = FakeProbe::idle();
        probe.live = Some(vec![live]);
        let p = fx.plan(&fx.cfg(), &probe).await;
        assert!(p.actions.is_empty());
        assert_eq!(skipped_reason(&p, &target), Some("in use"));
    }
}

#[tokio::test]
async fn run_dir_at_or_above_project_level_is_refused() {
    let fx = Fx::new().await;
    fx.project("demo").await;
    let rd = fx.paths.run_dir("demo", "T-1", RunKind::Work, 1);
    fs::create_dir_all(&rd).unwrap();
    fs::write(rd.join("stream.jsonl"), "x").unwrap();
    age_all(&fx.paths.runs_dir, 30 * DAY);
    let bad = [fx.paths.runs_dir.clone(), fx.paths.runs_dir.join("demo")];
    for (i, dir) in bad.iter().enumerate() {
        let id = fx.run("demo", &format!("B-{i}"), None, dir).await;
        fx.close(id).await;
    }
    let mut probe = FakeProbe::idle();
    probe.now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + 10 * DAY;
    let p = fx.plan(&fx.cfg(), &probe).await;
    assert!(
        !p.actions.iter().any(|a| a.kind == ActionKind::RunData),
        "{:?}",
        p.actions
    );
}

#[test]
fn output_timeout_kills_and_returns_none() {
    let mut c = Command::new("sh");
    c.args(["-c", "sleep 30"]);
    let t = std::time::Instant::now();
    assert!(output_timeout(c, Duration::from_millis(300)).is_none());
    assert!(t.elapsed() < Duration::from_secs(10));
    let mut ok = Command::new("sh");
    ok.args(["-c", "echo hi"]);
    let o = output_timeout(ok, support::WAIT).unwrap();
    assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), "hi");
}

#[test]
fn hanging_lsof_means_live_and_locked() {
    let d = tempfile::TempDir::new().unwrap();
    let bin = d.path().join("lsof");
    fs::write(&bin, "#!/bin/sh\nsleep 30\n").unwrap();
    fs::set_permissions(&bin, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let probe = LsofProbe::with_bin(bin, Duration::from_millis(300));
    assert!(probe.live_paths().is_none());
    assert!(probe.lock_held(d.path()));
}

#[test]
fn empty_or_failing_lsof_means_live() {
    let d = tempfile::TempDir::new().unwrap();
    for (i, body) in ["exit 0", "echo p1; echo n/x; exit 1"].iter().enumerate() {
        let bin = d.path().join(format!("lsof{i}"));
        fs::write(&bin, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&bin, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        let probe = LsofProbe::with_bin(bin, support::WAIT);
        assert!(probe.live_paths().is_none(), "case {i}");
    }
}

#[test]
fn git_runs_non_interactive() {
    let c = git_command(Path::new("/x"), &["ls-remote"]);
    let env: HashMap<String, String> = c
        .get_envs()
        .filter_map(|(k, v)| Some((k.to_string_lossy().into(), v?.to_string_lossy().into())))
        .collect();
    assert_eq!(
        env.get("GIT_TERMINAL_PROMPT").map(String::as_str),
        Some("0")
    );
    assert!(env["GIT_SSH_COMMAND"].contains("BatchMode=yes"));
}

fn extra_cfg(fx: &Fx, paths: &[&Path]) -> JanitorCfg {
    let mut c = fx.cfg();
    c.extra_paths = paths
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    c
}

fn refused(p: &Plan, path: &Path) -> bool {
    skipped_reason(p, path).is_some_and(|r| r.starts_with("refused"))
}

#[tokio::test]
async fn extra_path_accepted_when_plain_and_idle() {
    let fx = Fx::new().await;
    let d = fx.root.join("scratch/cache");
    fs::create_dir_all(&d).unwrap();
    fs::write(d.join("f"), "x").unwrap();
    age_all(&d, 10 * DAY);
    let p = fx.plan(&extra_cfg(&fx, &[&d]), &FakeProbe::idle()).await;
    let d = d.canonicalize().unwrap();
    assert!(
        p.actions
            .iter()
            .any(|a| a.kind == ActionKind::Extra && a.path == d)
    );
}

#[tokio::test]
async fn extra_path_home_and_ancestors_refused() {
    let fx = Fx::new().await;
    let home = fx.root.join("home/me");
    fs::create_dir_all(&home).unwrap();
    // SAFETY: nextest runs one test per process; nothing else reads HOME concurrently.
    unsafe { std::env::set_var("HOME", &home) };
    let home = home.canonicalize().unwrap();
    for e in [home.clone(), home.parent().unwrap().to_path_buf()] {
        let p = fx.plan(&extra_cfg(&fx, &[&e]), &FakeProbe::idle()).await;
        assert!(p.actions.is_empty());
        assert!(refused(&p, &e), "{e:?} {:?}", p.skipped);
    }
}

#[tokio::test]
async fn extra_path_at_or_above_project_or_worktree_refused() {
    let fx = Fx::new().await;
    let main = fx.project("demo").await;
    let wt = add_worktree(&main, "feat/x");
    age_all(&fx.root, 10 * DAY);
    for e in [main.clone(), fx.root.clone(), wt.clone()] {
        let p = fx.plan(&extra_cfg(&fx, &[&e]), &FakeProbe::idle()).await;
        assert!(
            !p.actions.iter().any(|a| a.kind == ActionKind::Extra),
            "{e:?}"
        );
        assert!(refused(&p, &e), "{e:?} {:?}", p.skipped);
    }
}

#[tokio::test]
async fn extra_path_with_git_beneath_or_inside_checkout_refused() {
    let fx = Fx::new().await;
    let holder = fx.root.join("holder");
    let nested = holder.join("a/b/repo");
    fs::create_dir_all(&nested).unwrap();
    git(&nested, &["init", "-q"]);
    let other = make_repo(&fx.root, "side");
    let inside = other.join("build-out");
    fs::create_dir_all(&inside).unwrap();
    age_all(&fx.root, 10 * DAY);
    for e in [
        holder.canonicalize().unwrap(),
        inside.canonicalize().unwrap(),
    ] {
        let p = fx.plan(&extra_cfg(&fx, &[&e]), &FakeProbe::idle()).await;
        assert!(
            !p.actions.iter().any(|a| a.kind == ActionKind::Extra),
            "{e:?}"
        );
        assert!(refused(&p, &e), "{e:?} {:?}", p.skipped);
    }
}

#[tokio::test]
async fn extra_path_symlink_refused() {
    let fx = Fx::new().await;
    let real = fx.root.join("real");
    fs::create_dir_all(&real).unwrap();
    fs::write(real.join("f"), "x").unwrap();
    age_all(&real, 10 * DAY);
    let link = fx.root.join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let p = fx.plan(&extra_cfg(&fx, &[&link]), &FakeProbe::idle()).await;
    assert!(!p.actions.iter().any(|a| a.kind == ActionKind::Extra));
    assert!(
        p.skipped.iter().any(|(_, r)| r == "refused: symlink"),
        "{:?}",
        p.skipped
    );
}

// ---- fleetd triggers (Task 12) ----

mod daemon_side {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use fleet_orchestrator::clock::FakeClock;
    use fleet_orchestrator::janitor::{Mode, queue_pass, run_with, tick};
    use fleet_orchestrator::notify::RecordingNotifier;
    use fleet_orchestrator::queue::PassReport;
    use fleet_orchestrator::rex::RexCli;
    use fleet_orchestrator::spawn::SpawnCtx;
    use fleet_orchestrator::store::turso::TursoStore;
    use fleet_orchestrator::store::{EventFilter, EventRow};

    struct Rx {
        _t: tempfile::TempDir,
        ctx: SpawnCtx,
        clock: Arc<FakeClock>,
        store: Arc<TursoStore>,
        root: PathBuf,
        free: AtomicU64,
    }

    impl Rx {
        async fn new() -> Rx {
            global_tmp();
            let t = tempfile::TempDir::new().unwrap();
            let p = t.path().canonicalize().unwrap();
            let (state, logs) = (p.join("state"), p.join("logs"));
            fs::create_dir_all(&state).unwrap();
            let (s, l, h) = (
                state.display().to_string(),
                logs.display().to_string(),
                p.join("home").display().to_string(),
            );
            let paths = Paths::from_lookup(|k| match k {
                "HOME" => Some(h.clone()),
                "FLEET_STATE_DIR" => Some(s.clone()),
                "FLEET_LOG_DIR" => Some(l.clone()),
                _ => None,
            });
            let clock = Arc::new(FakeClock::new("2026-01-01T00:00:00Z".parse().unwrap()));
            let store = Arc::new(
                TursoStore::open(&state.join("fleet.db"), clock.clone())
                    .await
                    .unwrap(),
            );
            let root = p.join("work");
            fs::create_dir_all(&root).unwrap();
            let ctx = SpawnCtx {
                store: store.clone(),
                hub: fleet_orchestrator::events::Hub::new(store.clone(), clock.clone()),
                term: Arc::new(RexCli::new(p.join("no-rex"))),
                notifier: Arc::new(RecordingNotifier::at(p.join("notify.log"))),
                clock: clock.clone(),
                paths,
                cfg_for: Arc::new(|_| embedded_default().unwrap()),
                trust_poll: Duration::from_millis(1),
                tracker_opener: Default::default(),
                run_locks: Default::default(),
                cswap: Default::default(),
                opencode: Default::default(),
                link: Default::default(),
            };
            Rx {
                _t: t,
                ctx,
                clock,
                store,
                root,
                free: AtomicU64::new(10f64.to_bits()),
            }
        }

        fn notifications(&self) -> usize {
            fs::read_to_string(self._t.path().join("notify.log")).map_or(0, |s| s.lines().count())
        }

        fn set_free(&self, gb: f64) {
            self.free.store(gb.to_bits(), Ordering::SeqCst);
        }

        fn free(&self) -> f64 {
            f64::from_bits(self.free.load(Ordering::SeqCst))
        }

        fn cfg(&self) -> JanitorCfg {
            let mut c = embedded_default().unwrap().janitor;
            c.roots = vec![];
            c.extra_paths = vec![];
            c.mise_prune = fleet_orchestrator::config::MisePrune::Never;
            c
        }

        /// An old directory of junk named in `extra_paths`.
        fn junk(&self, name: &str) -> PathBuf {
            let d = self.root.join(name);
            fs::create_dir_all(&d).unwrap();
            fs::write(d.join("blob"), vec![0u8; 4096]).unwrap();
            age_all(&d, 10 * DAY);
            d
        }

        fn cfg_with(&self, extra: &[&Path]) -> JanitorCfg {
            let mut c = self.cfg();
            c.extra_paths = extra.iter().map(|p| p.display().to_string()).collect();
            c
        }

        async fn events(&self, kind: &str) -> Vec<EventRow> {
            self.store
                .events_after(
                    0,
                    EventFilter {
                        kind: Some(kind.into()),
                        ..Default::default()
                    },
                    100,
                )
                .await
                .unwrap()
        }

        async fn tick(&self, cfg: &JanitorCfg) -> Vec<String> {
            let f = || self.free();
            tick(&self.ctx, cfg, &f, idle()).await.unwrap().actions
        }

        async fn run(
            &self,
            cfg: &JanitorCfg,
            mode: Mode,
        ) -> fleet_orchestrator::protocol::JanitorReply {
            let f = || self.free();
            run_with(&self.ctx, cfg, mode, &f, idle()).await.unwrap()
        }
    }

    fn idle() -> Arc<dyn Probe> {
        Arc::new(FakeProbe::idle())
    }

    const FORCE: Mode = Mode {
        dry_run: false,
        force: true,
    };

    #[tokio::test]
    async fn tick_runs_below_threshold_once_per_interval() {
        let rx = Rx::new().await;
        let d = rx.junk("junk");
        let cfg = rx.cfg_with(&[&d]);
        assert_eq!(rx.tick(&cfg).await.len(), 1);
        assert!(!d.exists());
        let d = rx.junk("junk");
        rx.clock.advance(Duration::from_secs(30 * 60));
        assert!(rx.tick(&cfg).await.is_empty());
        assert!(d.exists(), "ran inside the interval");
        rx.clock.advance(Duration::from_secs(31 * 60));
        assert_eq!(rx.tick(&cfg).await.len(), 1);
        assert!(!d.exists());
    }

    #[tokio::test]
    async fn queue_disk_refusal_triggers_janitor() {
        let rx = Rx::new().await;
        rx.set_free(80.0);
        let d = rx.junk("junk");
        let cfg = rx.cfg_with(&[&d]);
        let f = || rx.free();
        let other = PassReport {
            waiting: vec![(1, "waiting: memory 1 GB free < 4 GB".into())],
            ..Default::default()
        };
        assert!(
            queue_pass(&rx.ctx, &cfg, &other, &f, idle())
                .await
                .unwrap()
                .is_none()
        );
        let disk = PassReport {
            waiting: vec![(1, "waiting: host vm full (1 of 1 runs)".into())],
            disk_held: true,
            ..Default::default()
        };
        let r = queue_pass(&rx.ctx, &cfg, &disk, &f, idle())
            .await
            .unwrap()
            .expect("ran");
        assert_eq!(r.actions.len(), 1);
        assert!(!d.exists());
        // the interval guard holds for a second refusal
        let d = rx.junk("junk");
        let again = queue_pass(&rx.ctx, &cfg, &disk, &f, idle())
            .await
            .unwrap()
            .expect("asked");
        assert!(again.actions.is_empty());
        assert!(again.note.contains("--force"), "{:?}", again.note);
        assert!(d.exists());
    }

    #[tokio::test]
    async fn weekly_mise_prune_once() {
        let rx = Rx::new().await;
        rx.set_free(100.0);
        let calls = rx.root.join("mise-calls");
        let bin = rx.root.join("mise");
        fs::write(
            &bin,
            format!(
                "#!/bin/sh\n/usr/bin/perl -e 'syswrite STDOUT, \"@ARGV\\n\"' -- \"$@\" >> '{}'\n",
                calls.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&bin, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        // SAFETY: nextest runs one test per process.
        unsafe { std::env::set_var("FLEET_MISE_BIN", &bin) };
        let mut cfg = rx.cfg();
        cfg.mise_prune = fleet_orchestrator::config::MisePrune::Weekly;
        for _ in 0..(7 * 24) {
            rx.tick(&cfg).await;
            rx.clock.advance(Duration::from_secs(3600));
        }
        assert_eq!(fs::read_to_string(&calls).unwrap(), "prune --yes\n");
        let log = fs::read_to_string(rx.ctx.paths.log_dir.join("fleet-janitor.log")).unwrap();
        assert!(log.contains("mise prune --yes ok"), "{log}");
        // a week later it runs again
        rx.tick(&cfg).await;
        assert_eq!(fs::read_to_string(&calls).unwrap().lines().count(), 2);
    }

    #[tokio::test]
    async fn dry_run_logs_mise_prune_without_running_it() {
        let rx = Rx::new().await;
        let mut cfg = rx.cfg();
        cfg.mise_prune = fleet_orchestrator::config::MisePrune::Weekly;
        let calls = rx.root.join("mise-calls");
        let bin = rx.root.join("mise");
        fs::write(
            &bin,
            format!("#!/bin/sh\necho x >> '{}'\n", calls.display()),
        )
        .unwrap();
        fs::set_permissions(&bin, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        // SAFETY: nextest runs one test per process.
        unsafe { std::env::set_var("FLEET_MISE_BIN", &bin) };
        rx.run(
            &cfg,
            Mode {
                dry_run: true,
                force: true,
            },
        )
        .await;
        assert!(!calls.exists());
        let log = fs::read_to_string(rx.ctx.paths.log_dir.join("fleet-janitor.log")).unwrap();
        assert!(log.contains("would run: mise prune --yes"), "{log}");
    }

    #[tokio::test]
    async fn janitor_event_reports_freed_gb() {
        let rx = Rx::new().await;
        let d = rx.junk("junk");
        let cfg = rx.cfg_with(&[&d]);
        let r = rx.run(&cfg, FORCE).await;
        assert_eq!(r.actions.len(), 1);
        assert!(r.actions[0].starts_with("extra "), "{:?}", r.actions);
        let ev = rx.events("JANITOR").await;
        assert_eq!(ev.len(), 1);
        assert!(!ev[0].judgment);
        assert!(
            fleet_orchestrator::events::format_line(&ev[0])
                .starts_with("JANITOR - freed 0.0 GB, 1 actions")
        );
        let log = fs::read_to_string(rx.ctx.paths.log_dir.join("fleet-janitor.log")).unwrap();
        assert!(log.contains("junk"), "{log}");
        assert!(!rx.store.list_janitor_actions(10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn still_low_raises_needs_owner_once_with_top5() {
        let rx = Rx::new().await;
        let work = rx.root.join("big");
        for i in 1..=6u8 {
            let d = work.join(format!("d{i}"));
            fs::create_dir_all(&d).unwrap();
            fs::write(d.join("f"), vec![0u8; 10_000 * i as usize]).unwrap();
        }
        let mut cfg = rx.cfg();
        cfg.roots = vec![work.display().to_string()];
        rx.run(&cfg, FORCE).await;
        assert_eq!(rx.notifications(), 1);
        let ev = rx.events("NEEDS_OWNER").await;
        assert_eq!(ev.len(), 1);
        let line = fleet_orchestrator::events::format_line(&ev[0]);
        assert!(line.contains("disk_low"), "{line}");
        for i in 2..=6 {
            assert!(line.contains(&format!("big/d{i}")), "{line}");
        }
        assert!(!line.contains("big/d1"), "{line}");
        rx.clock.advance(Duration::from_secs(7200));
        rx.run(&cfg, FORCE).await;
        assert_eq!(rx.events("NEEDS_OWNER").await.len(), 1, "alerted twice");
        assert_eq!(rx.notifications(), 1);
        // a run that ends above the threshold re-arms the alert
        rx.set_free(100.0);
        rx.run(&cfg, FORCE).await;
        rx.set_free(10.0);
        rx.run(&cfg, FORCE).await;
        assert_eq!(rx.events("NEEDS_OWNER").await.len(), 2);
        assert_eq!(
            rx.notifications(),
            2,
            "second episode never reached the owner"
        );
    }

    /// A probe whose process scan takes a while.
    struct SlowProbe(Duration);
    impl Probe for SlowProbe {
        fn live_paths(&self) -> Option<Vec<PathBuf>> {
            std::thread::sleep(self.0);
            Some(vec![])
        }
        fn lock_held(&self, _: &Path) -> bool {
            false
        }
        fn now(&self) -> SystemTime {
            SystemTime::now()
        }
    }

    #[tokio::test]
    async fn kick_runs_off_the_caller_and_never_overlaps() {
        use fleet_orchestrator::janitor::{Kick, kick};
        use std::sync::atomic::AtomicBool;
        let rx = Rx::new().await;
        let d = rx.junk("junk");
        let cfg = rx.cfg_with(&[&d]);
        let ctx = Arc::new(SpawnCtx {
            store: rx.ctx.store.clone(),
            hub: rx.ctx.hub.clone(),
            term: rx.ctx.term.clone(),
            notifier: rx.ctx.notifier.clone(),
            clock: rx.ctx.clock.clone(),
            paths: rx.ctx.paths.clone(),
            cfg_for: rx.ctx.cfg_for.clone(),
            trust_poll: rx.ctx.trust_poll,
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        });
        let running = Arc::new(AtomicBool::new(false));
        let free: Arc<dyn Fn() -> f64 + Send + Sync> = Arc::new(|| 10.0);
        let probe: Arc<dyn Probe> = Arc::new(SlowProbe(Duration::from_millis(600)));
        let t0 = std::time::Instant::now();
        assert!(kick(
            ctx.clone(),
            cfg.clone(),
            running.clone(),
            Kick::Tick,
            free.clone(),
            probe.clone()
        ));
        // the caller (the scheduler) is free at once and a second kick is dropped
        assert!(t0.elapsed() < Duration::from_millis(300), "kick blocked");
        assert!(!kick(
            ctx.clone(),
            cfg,
            running.clone(),
            Kick::QueueDisk,
            free,
            probe
        ));
        // store work from other tasks still goes through meanwhile
        rx.store.meta_set("x", "1").await.unwrap();
        assert!(d.exists() || running.load(std::sync::atomic::Ordering::SeqCst));
        let deadline = std::time::Instant::now() + support::WAIT;
        while running.load(std::sync::atomic::Ordering::SeqCst) {
            assert!(std::time::Instant::now() < deadline, "run never finished");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!d.exists());
    }

    #[tokio::test]
    async fn low_disk_alert_never_walks_the_system_temp_dir() {
        let rx = Rx::new().await;
        // an adopted project directly under /tmp makes /tmp a derived root
        rx.store
            .upsert_project(&fleet_orchestrator::project::Project {
                name: "demo".into(),
                root: PathBuf::from("/tmp/fleet-janitor-guard-demo"),
            })
            .await
            .unwrap();
        rx.store.mark_adopted("demo").await.unwrap();
        rx.run(&rx.cfg(), FORCE).await;
        let ev = rx.events("NEEDS_OWNER").await;
        let line = fleet_orchestrator::events::format_line(&ev[0]);
        assert!(line.contains("GB free after cleanup"), "{line}");
    }

    #[tokio::test]
    async fn low_disk_alert_never_walks_home() {
        let rx = Rx::new().await;
        let home = rx.root.join("fakehome");
        let big = home.join("bigdir");
        fs::create_dir_all(&big).unwrap();
        fs::write(big.join("f"), vec![0u8; 50_000]).unwrap();
        // SAFETY: nextest runs one test per process; set before the run reads it.
        unsafe { std::env::set_var("HOME", &home) };
        let proj = home.join("proj");
        fs::create_dir_all(&proj).unwrap();
        rx.store
            .upsert_project(&fleet_orchestrator::project::Project {
                name: "demo".into(),
                root: proj,
            })
            .await
            .unwrap();
        rx.store.mark_adopted("demo").await.unwrap();
        rx.run(&rx.cfg(), FORCE).await;
        let ev = rx.events("NEEDS_OWNER").await;
        let line = fleet_orchestrator::events::format_line(&ev[0]);
        assert!(line.contains("GB free after cleanup"), "{line}");
        assert!(!line.contains("bigdir"), "{line}");
    }

    #[tokio::test]
    async fn force_runs_above_threshold() {
        let rx = Rx::new().await;
        rx.set_free(100.0);
        let d = rx.junk("junk");
        let cfg = rx.cfg_with(&[&d]);
        let plain = Mode::default();
        assert!(rx.run(&cfg, plain).await.actions.is_empty());
        assert!(d.exists());
        let dry = Mode {
            dry_run: true,
            force: true,
        };
        assert_eq!(rx.run(&cfg, dry).await.actions.len(), 1);
        assert!(d.exists(), "dry run touched the disk");
        assert!(rx.events("JANITOR").await.is_empty());
        assert_eq!(rx.run(&cfg, FORCE).await.actions.len(), 1);
        assert!(!d.exists());
    }
}

/// One running run in `<state>/fleet.db`, so fleetd wants caffeinate on AC power.
fn seed_live_run(env: &TestEnv) {
    use fleet_orchestrator::clock::SystemClock;
    use fleet_orchestrator::config::ExecLevel;
    use fleet_orchestrator::store::NewLaunch;
    use fleet_orchestrator::store::turso::TursoStore;
    let state = env.temp.path().join("state");
    fs::create_dir_all(&state).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), std::sync::Arc::new(SystemClock))
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: env.temp.path().join("demo"),
        })
        .await
        .unwrap();
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: "T-1".into(),
                kind: RunKind::Work,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: None,
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: "/r/T-1".into(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        assert!(s.claim_queued(run.id).await.unwrap());
        s.insert_launch(NewLaunch {
            claude_home: None,
            id: "L-1".into(),
            run_id: run.id,
            account: None,
            runtime: None,
            model: None,
            host: None,
        })
        .await
        .unwrap();
        s.transition(run.id, RunState::Running, Cause::SpawnOk, None)
            .await
            .unwrap();
    });
}

#[test]
fn fleetd_test_env_never_touches_the_host() {
    // Low disk threshold so the first tick runs the janitor and the weekly mise prune. Every
    // path and tool it can reach must be the test's own: a canary Chromium temp dir in the
    // env's TMPDIR is removed, the fake mise and lsof are called, nothing else is.
    let env = TestEnv::new();
    let t = env.temp.path();
    fs::create_dir_all(t.join("config")).unwrap();
    fs::write(
        t.join("config/config.toml"),
        "[janitor]\nfree_gb_min = 100000000\n[timers]\ntick = \"200ms\"\n",
    )
    .unwrap();
    let vars: HashMap<String, String> = env.env_vars().into_iter().collect();
    let canary = Path::new(&vars["TMPDIR"]).join("org.chromium.Chromium.scoped_dir.canary");
    fs::create_dir_all(&canary).unwrap();
    fs::write(canary.join("f"), "x").unwrap();
    age_all(&canary, 10 * DAY);
    seed_live_run(&env);
    let _d = env.start_fleetd();
    let calls = t.join("host-calls.log");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let log = fs::read_to_string(&calls).unwrap_or_default();
        if !canary.exists()
            && log.contains("caffeinate -i -w ")
            && log.contains("pmset")
            && log.contains("mise prune --yes")
            && log.contains("lsof")
            && log.contains("osascript")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "janitor did not run in the test env; calls: {log:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(t.join("state/janitor-trash").exists());
}
