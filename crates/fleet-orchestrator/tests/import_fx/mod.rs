// Shared by an owner test crate and `parity`; each crate uses a different subset.
#![allow(dead_code)]
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use fleet_orchestrator::Result;
use fleet_orchestrator::clock::FakeClock;
use fleet_orchestrator::config;
use fleet_orchestrator::events::Hub;
use fleet_orchestrator::import::{self, ImportPlan};
use fleet_orchestrator::notify::{Handoff, Notifier};
use fleet_orchestrator::paths::{Paths, RunKind};
use fleet_orchestrator::rex::RexCli;
use fleet_orchestrator::spawn::SpawnCtx;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{ReviewFilter, ReviewItem, RunFilter, RunRow, Store};
use sha1_smol::Sha1;
use tempfile::TempDir;

pub struct Quiet;

impl Notifier for Quiet {
    fn notify(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    fn needs_owner(&self, _: &str, _: &str, _: &str, _: &str) -> Result<Handoff> {
        Ok(Handoff::Delivered)
    }
    fn clear(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
}

pub fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// Copy a fixture tree, replacing the `@REPO@` and `@HOME@` placeholders in text files and
/// mapping the demo/T-1 block and window to the ids fake-rex hands out.
pub fn copy_tree(from: &Path, to: &Path, subst: &[(&str, String)]) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &dst, subst);
        } else {
            let bytes = fs::read(e.path()).unwrap();
            match String::from_utf8(bytes.clone()) {
                Ok(mut s) => {
                    for (k, v) in subst {
                        s = s.replace(k, v);
                    }
                    fs::write(&dst, s).unwrap();
                }
                Err(_) => fs::write(&dst, bytes).unwrap(),
            }
        }
    }
}

/// Every file's relative path, bytes, mode and mtime, plus every dir's path.
pub fn tree_hash(root: &Path) -> String {
    fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
        let mut ents: Vec<_> = fs::read_dir(dir).unwrap().map(|e| e.unwrap()).collect();
        ents.sort_by_key(|e| e.file_name());
        for e in ents {
            let p = e.path();
            let meta = fs::symlink_metadata(&p).unwrap();
            let rel = p.strip_prefix(root).unwrap().display().to_string();
            let mtime = meta
                .modified()
                .unwrap()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            if meta.is_dir() {
                out.push(format!("d {rel} {mtime}"));
                walk(&p, root, out);
            } else {
                let sum = Sha1::from(fs::read(&p).unwrap()).digest().to_string();
                out.push(format!("f {rel} {sum} {mtime}"));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    Sha1::from(out.join("\n")).digest().to_string()
}

pub struct Fx {
    pub dir: TempDir,
    pub bash: PathBuf,
    pub repo: PathBuf,
    pub config_dir: PathBuf,
    pub state: PathBuf,
    pub ctx: SpawnCtx,
    pub store: Arc<TursoStore>,
    pub clock: Arc<FakeClock>,
}

pub const T0: &str = "2026-12-19T12:00:00Z";

impl Fx {
    pub async fn new() -> Fx {
        let dir = TempDir::new().unwrap();
        let t = dir.path();
        let bash = t.join("bash");
        let repo = t.join("repo");
        let config_dir = t.join("config");
        let state = t.join("state");
        let subst = [
            ("@REPO@", repo.display().to_string()),
            ("@HOME@", bash.display().to_string()),
            ("\"block:demo-t1\"", "\"b1\"".to_string()),
            ("\"window:demo-t1\"", "\"w1\"".to_string()),
        ];
        copy_tree(&fixture("bash-home"), &bash, &subst);
        copy_tree(&fixture("bash-repo"), &repo, &subst);
        fs::create_dir_all(&config_dir).unwrap();
        let rexdir = t.join("rex");
        fs::create_dir_all(&rexdir).unwrap();
        let state_s = state.display().to_string();
        let bash_s = bash.display().to_string();
        let cfg_s = config_dir.display().to_string();
        let home_s = t.join("home").display().to_string();
        // an inherited FLEET_BIN is only kept when it exists
        std::fs::create_dir_all(t.join("bin")).unwrap();
        std::fs::write(t.join("bin/fleet"), "").unwrap();
        let paths = Paths::from_lookup(|k| match k {
            "FLEET_OPENCODE_BIN" => Some(
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/host-fakes/opencode"
                )
                .to_string(),
            ),
            "HOME" => Some(home_s.clone()),
            "FLEET_STATE_DIR" => Some(state_s.clone()),
            "FLEET_BASH_HOME" => Some(bash_s.clone()),
            "FLEET_CONFIG_DIR" => Some(cfg_s.clone()),
            "FLEET_BIN" => Some(t.join("bin/fleet").display().to_string()),
            "FLEET_CLAUDE_HOME" => Some(t.join("claude").display().to_string()),
            _ => None,
        });
        assert_eq!(paths.bash_home, bash);
        assert_eq!(paths.config_dir, config_dir);
        let mut cfg = config::embedded_default().unwrap();
        cfg.failover_chain
            .insert("coder".into(), vec!["opencode:fake/model-b".into()]);
        let cfg2 = cfg.clone();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", &rexdir);
        let clock = Arc::new(FakeClock::new(T0.parse().unwrap()));
        let store = crate::fake_store::open(&state, clock.clone()).await;
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(Quiet),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(move |_| cfg2.clone()),
            hub: Hub::new(store.clone(), clock.clone()),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            opencode: Default::default(),
            link: Default::default(),
        };
        Fx {
            dir,
            bash,
            repo,
            config_dir,
            state,
            ctx,
            store,
            clock,
        }
    }

    pub async fn plan(&self) -> ImportPlan {
        import::plan_with_store(&self.bash, &self.config_dir, &*self.store)
            .await
            .unwrap()
    }

    pub async fn import(&self) -> import::ImportReport {
        let plan = self.plan().await;
        import::apply(&self.ctx, &plan).await.unwrap()
    }

    pub async fn run(&self, project: &str, ticket: &str, kind: RunKind) -> Option<RunRow> {
        self.store
            .list_runs(RunFilter {
                project: Some(project.into()),
                ticket: Some(ticket.into()),
                kind: Some(kind),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .next()
    }

    pub async fn runs(&self) -> Vec<RunRow> {
        self.store.list_runs(RunFilter::default()).await.unwrap()
    }

    pub async fn reviews(&self) -> Vec<ReviewItem> {
        let mut v = self
            .store
            .list_review_items(ReviewFilter::default())
            .await
            .unwrap();
        v.sort_by_key(|i| i.id);
        v
    }

    pub async fn outcomes(&self) -> Vec<fleet_orchestrator::store::Outcome> {
        self.store.list_outcomes_since(None, None).await.unwrap()
    }

    pub fn personal(&self, name: &str) -> PathBuf {
        self.config_dir
            .join("projects")
            .join(format!("{name}.toml"))
    }
}

pub fn watch_alive_child() -> Child {
    let c = Command::new("bash")
        .args(["-c", r#"exec -a "fleet watch" sleep 60"#])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    c
}

pub fn rex_block(rexdir: &Path, n: u32, label: &str) {
    for sub in ["resume", "status", "labels", "alive", "exit"] {
        fs::create_dir_all(rexdir.join(sub)).unwrap();
    }
    fs::write(rexdir.join(format!("labels/w{n}")), label).unwrap();
    fs::write(rexdir.join(format!("alive/b{n}")), "").unwrap();
}
