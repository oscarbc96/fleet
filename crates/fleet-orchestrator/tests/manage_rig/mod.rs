//! The manage/drain/prune rig shared by `cli_m4` and `parity`: a git repo, a fake Rex and fleetd.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fleet_orchestrator::clock::{Clock, FakeClock, SystemClock};
use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::project::Project;
use fleet_orchestrator::state::Cause;
use fleet_orchestrator::store::turso::TursoStore;
use fleet_orchestrator::store::{NewRun, Store, SyncRow};

use crate::support::{self, TestEnv};

pub struct Rig {
    pub env: TestEnv,
    pub rex: PathBuf,
    pub repo: PathBuf,
}

pub fn git(dir: &Path, args: &[&str]) {
    let ok = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .unwrap()
        .success();
    assert!(ok, "git {args:?}");
}

impl Rig {
    pub fn new(project_toml: &str) -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let rex = t.join("rexdir");
        std::fs::create_dir_all(&rex).unwrap();
        std::fs::create_dir_all(t.join("config")).unwrap();
        std::fs::write(
            t.join("config/config.toml"),
            "rex_session = \"S-test\"\n\n[capacity]\nreserve_gb = 0.1\nper_worker_gb = 0.1\n\
             light_worker_gb = 0.1\nmax_load_ratio = 1000.0\nmin_disk_gb = 0.01\n\
             light_min_free_gb = 0.1\nhard_max = 4\n\n[janitor]\nfree_gb_min = 0.01\n\n\
             [timers]\ntick = \"1h\"\n",
        )
        .unwrap();
        let repo = t.join("demo");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(repo.join("README.md"), "demo\n").unwrap();
        std::fs::write(repo.join(".fleet.toml"), project_toml).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "init"]);
        Rig { env, rex, repo }
    }

    pub fn extra(&self) -> Vec<(String, String)> {
        vec![
            ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
            (
                "FLEET_REX_BIN".into(),
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fake-rex").into(),
            ),
            ("FAKE_REX_DIR".into(), self.rex.display().to_string()),
            ("FLEET_OSASCRIPT".into(), "/usr/bin/true".into()),
        ]
    }

    /// The tick's tracker sync of `demo` is never due. The first tick has no fixed time: a sync
    /// that meets a changed ticket raises TRACKER_SYNC (NEW_ISSUE waits while its spawn runs).
    /// `fleet tracker sync` still runs one.
    pub fn no_tick_sync(&self) {
        std::fs::create_dir_all(self.state()).unwrap();
        let seed = || {
            rt().block_on(async {
                let s = TursoStore::open(&self.state().join("fleet.db"), Arc::new(SystemClock))
                    .await
                    .unwrap();
                s.put_sync(SyncRow {
                    project: "demo".into(),
                    next_at: Some(i64::MAX),
                    ..Default::default()
                })
                .await
                .unwrap();
            });
        };
        // its own thread: some callers are already inside a runtime
        std::thread::scope(|t| t.spawn(seed).join().unwrap());
    }

    pub fn start(&self) -> support::Fleetd {
        self.no_tick_sync();
        let mut cmd = self.env.fleetd_command();
        for (k, v) in self.extra() {
            cmd.env(k, v);
        }
        support::start_daemon(
            cmd,
            self.env.socket_path(),
            std::time::Duration::from_secs(20),
        )
    }

    pub fn cli(&self, cwd: &Path, args: &[&str]) -> assert_cmd::Command {
        let mut c = self.env.fleet(args);
        c.current_dir(cwd);
        for (k, v) in self.extra() {
            c.env(k, v);
        }
        c
    }

    pub fn ok(&self, cwd: &Path, args: &[&str]) -> String {
        let o = self.cli(cwd, args).assert().success().get_output().clone();
        String::from_utf8_lossy(&o.stdout).into_owned()
    }

    pub fn windows(&self) -> Vec<String> {
        std::fs::read_to_string(self.rex.join("calls.log"))
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains("window new"))
            .map(str::to_owned)
            .collect()
    }

    pub fn brief(&self, ticket: &str) {
        let d = self.repo.join(".fleet/tickets");
        std::fs::create_dir_all(&d).unwrap();
        // front matter: the daemon writes the ticket's state back, and a file without it is an owner item
        let text = format!("---\nid: {ticket}\ntitle: {ticket}\nstate: ready\n---\n# brief\n");
        std::fs::write(d.join(format!("{ticket}.md")), text).unwrap();
    }

    pub fn state(&self) -> PathBuf {
        self.env.temp.path().join("state")
    }
}

pub fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Closed runs of `demo` at the clock's time; `files` are written into each run dir.
pub fn closed_run(
    rig: &Rig,
    s: &TursoStore,
    ticket: &str,
    kind: RunKind,
    files: &[&str],
) -> PathBuf {
    let dir = rig
        .state()
        .join("runs/demo")
        .join(ticket)
        .join(format!("{}-1", kind.as_str()));
    std::fs::create_dir_all(dir.join("data")).unwrap();
    for f in files {
        std::fs::write(dir.join(f), format!("{f}\n")).unwrap();
    }
    std::fs::write(dir.join("data/x"), "x").unwrap();
    rt().block_on(async {
        let run = s
            .insert_run(NewRun {
                requires: Vec::new(),
                project: "demo".into(),
                ticket: ticket.into(),
                kind,
                parent_run: None,
                exec: ExecLevel::Local,
                exec_host: None,
                runtime: Some("claude".into()),
                persona: None,
                model: None,
                effort: None,
                cwd: None,
                run_dir: dir.clone(),
                rex_session: None,
                priority: 0,
                review_sha: None,
                rounds: None,
                oc_session: None,
            })
            .await
            .unwrap();
        s.transition(
            run.id,
            fleet_orchestrator::state::RunState::Closed,
            Cause::Cancel,
            None,
        )
        .await
        .unwrap();
    });
    dir
}

/// A store whose clock is far in the past: its closed runs are old.
pub fn old_store(rig: &Rig) -> TursoStore {
    let state = rig.state();
    std::fs::create_dir_all(&state).unwrap();
    let clock: Arc<dyn Clock> = Arc::new(FakeClock::new("2020-01-01T00:00:00Z".parse().unwrap()));
    rt().block_on(async {
        let s = TursoStore::open(&state.join("fleet.db"), clock)
            .await
            .unwrap();
        s.upsert_project(&Project {
            name: "demo".into(),
            root: rig.repo.clone(),
        })
        .await
        .unwrap();
        // The daemon's first tick runs the daily prune; unless it already ran today it archives
        // the old runs before the test's own `fleet prune` gets to them (a race on a slow box).
        s.meta_set(
            fleet_orchestrator::prune::LAST_KEY,
            &jiff::Timestamp::now().as_second().to_string(),
        )
        .await
        .unwrap();
        s
    })
}

/// The archive date of a run closed at the 2020 fake-clock start (system time zone).
pub fn old_day() -> String {
    fleet_orchestrator::queue::local_day("2020-01-01T00:00:00Z".parse().unwrap())
}

pub const FOUR: [&str; 5] = [
    "report.md",
    "brief.md",
    "meta.json",
    "status",
    "transcript.log",
];
