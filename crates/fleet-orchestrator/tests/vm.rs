mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use support::TestEnv;
use tempfile::TempDir;

const REX: &str = "vm.example.com";

fn fake_rex() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex")
}

fn script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

struct Fx {
    env: TestEnv,
    rex: TempDir,
    work: TempDir,
    bin: PathBuf,
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

impl Fx {
    fn new() -> Fx {
        let fx = Fx {
            env: TestEnv::new(),
            rex: TempDir::new().unwrap(),
            work: TempDir::new().unwrap(),
            bin: PathBuf::new(),
        };
        let bin = fx.env.temp.path().join("fakebin");
        fs::create_dir_all(&bin).unwrap();
        script(
            &bin.join("gh"),
            "case \"$1 $2\" in\n\
             \"repo clone\") [ -e \"$FAKE_REX_DIR/gh-exit3\" ] && exit 3; git clone -q \"$(cat \"$FAKE_REX_DIR/bare\")\" \"$4\" ;;\n\
             \"auth status\") [ -e \"$FAKE_REX_DIR/gh-fail\" ] && exit 1; exit 0 ;;\n\
             *) exit 2 ;;\nesac\n",
        );
        fs::create_dir_all(fx.root()).unwrap();
        fs::create_dir_all(fx.hosttmp()).unwrap();
        fs::create_dir_all(fx.env.temp.path().join("config")).unwrap();
        Fx { bin, ..fx }
    }

    fn root(&self) -> PathBuf {
        self.env.temp.path().join("hostroot")
    }
    fn hosttmp(&self) -> PathBuf {
        self.env.temp.path().join("hosttmp")
    }

    fn with_mise(&self) {
        script(
            &self.bin.join("mise"),
            "case \"$1\" in\n--version) echo '2026.12.1 macos-arm64'; exit 0 ;;\n\
             ls) exit 0 ;;\nexec) shift; [ \"$1\" = -- ] && shift; exec \"$@\" ;;\nesac\n",
        );
    }

    fn write_config(&self, hosts: &[(&str, &str)]) {
        let mut s = String::new();
        for (name, rex) in hosts {
            s.push_str(&format!(
                "[[hosts]]\nname = \"{name}\"\nrex = \"{rex}\"\nroot = \"{}\"\nslots = 1\ntmp = \"{}\"\n",
                self.root().display(),
                self.hosttmp().display()
            ));
        }
        s.push_str("[capacity]\nmin_disk_gb = 1\n");
        fs::write(self.env.temp.path().join("config/config.toml"), s).unwrap();
    }

    fn cmd(&self, args: &[&str], cwd: &Path) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fleet"));
        c.env_clear().args(args).current_dir(cwd);
        for (k, v) in self.env.env_vars() {
            c.env(k, v);
        }
        c.env("FLEET_REX_BIN", fake_rex())
            .env("FAKE_REX_DIR", self.rex.path())
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", self.bin.display()),
            );
        c
    }

    fn run(&self, args: &[&str], cwd: &Path) -> Output {
        self.cmd(args, cwd).output().unwrap()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.rex.path().join("calls.log")).unwrap_or_default()
    }

    /// A local repo `demo` with a base commit on main, mirrored to a bare origin the fake gh clones.
    fn repo(&self) -> PathBuf {
        let bare = self.work.path().join("origin.git");
        let d = self.work.path().join("demo");
        fs::create_dir_all(&d).unwrap();
        git(&d, &["init", "-q", "-b", "main"]);
        fs::write(d.join("a.txt"), "a\n").unwrap();
        fs::write(d.join("b.txt"), "b\n").unwrap();
        git(&d, &["add", "."]);
        git(&d, &["commit", "-q", "-m", "base"]);
        Command::new("git")
            .args(["clone", "-q", "--bare"])
            .arg(&d)
            .arg(&bare)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .unwrap();
        fs::write(self.rex.path().join("bare"), bare.display().to_string()).unwrap();
        git(
            &d,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/demo/demo.git",
            ],
        );
        git(&d, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        git(
            &d,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/main",
            ],
        );
        d
    }
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[test]
fn vm_run_exit_code_and_output() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let cwd = fx.work.path();
    let o = fx.run(
        &[
            "vm",
            "run",
            "-C",
            "/tmp",
            "--",
            "sh",
            "-c",
            "echo hi; exit 3",
        ],
        cwd,
    );
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "hi\n");
    let o = fx.run(&["vm", "run", "-C", "/tmp", "--", "true"], cwd);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
}

#[test]
fn vm_run_in_a_missing_dir_says_so() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let o = fx.run(
        &["vm", "run", "-C", "/nonexistent/mirror", "--", "true"],
        fx.work.path(),
    );
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let t = text(&o);
    assert!(t.contains("no such directory on the host"), "{t}");
    assert!(
        t.contains("/nonexistent/mirror") && t.contains("vm sync"),
        "{t}"
    );
}

#[test]
fn vm_run_output_arrives_as_the_raw_bytes() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let o = fx.run(
        &["vm", "run", "-C", "/tmp", "--", "printf", "a\\377b"],
        fx.work.path(),
    );
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert_eq!(o.stdout, b"a\xffb");
}

#[test]
fn vm_run_refused_for_excluded_project() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    fs::write(d.join(".fleet.toml"), "[requires]\nnot_hosts = [\"vm\"]\n").unwrap();
    let o = fx.run(&["vm", "run", "-C", "/tmp", "--", "true"], &d);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o));
    let t = text(&o);
    assert!(t.contains("vm: project demo may not run on host vm"), "{t}");
    assert!(!fx.calls().contains("-S"), "{}", fx.calls());
}

#[test]
fn vm_run_host_resolution_order() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX), ("side", "side.example.com")]);
    let cwd = fx.work.path();
    let go = |args: &[&str], env: Option<&str>, dir: &Path| {
        let mut c = fx.cmd(args, dir);
        if let Some(h) = env {
            c.env("FLEET_HOST", h);
        }
        c.output().unwrap()
    };
    let base = ["vm", "run", "-C", "/tmp", "--", "true"];
    let o = go(&base, None, cwd);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o));
    assert!(
        text(&o).contains("no host: pass --host (configured: vm, side)"),
        "{}",
        text(&o)
    );
    assert!(!fx.calls().contains("-S"));
    // flag beats FLEET_HOST
    let o = go(
        &["vm", "run", "--host", "vm", "-C", "/tmp", "--", "true"],
        Some("side"),
        cwd,
    );
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(fx.calls().contains("-S vm.example.com") && !fx.calls().contains("side.example.com"));
    // FLEET_HOST beats the project exec host
    let d = fx.repo();
    fs::write(d.join(".fleet.toml"), "exec = \"remote:vm\"\n").unwrap();
    let o = go(&base, Some("side"), &d);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(fx.calls().contains("-S side.example.com"), "{}", fx.calls());
    // project exec host
    fs::remove_file(fx.rex.path().join("calls.log")).unwrap();
    let o = go(&base, None, &d);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(fx.calls().contains("-S vm.example.com") && !fx.calls().contains("side.example.com"));
    // the only configured host
    fx.write_config(&[("vm", REX)]);
    fs::remove_file(d.join(".fleet.toml")).unwrap();
    fs::remove_file(fx.rex.path().join("calls.log")).unwrap();
    let o = go(&base, None, cwd);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(fx.calls().contains("-S vm.example.com"));
    // unknown host
    let o = go(&["vm", "run", "--host", "nope", "--", "true"], None, cwd);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o));
}

#[test]
fn vm_run_takes_host_slot() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let cwd = fx.work.path();
    let spawn = || {
        fx.cmd(&["vm", "run", "-C", "/tmp", "--", "sleep", "1"], cwd)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let a = spawn();
    let slot = fx.env.temp.path().join("buildlock/hosts/vm/slot.0");
    let t = Instant::now();
    while !slot.exists() {
        assert!(t.elapsed() < support::WAIT, "slot never taken");
        std::thread::sleep(Duration::from_millis(20));
    }
    let b = spawn();
    let (oa, ob) = (a.wait_with_output().unwrap(), b.wait_with_output().unwrap());
    assert_eq!(oa.status.code(), Some(0), "{}", text(&oa));
    assert_eq!(ob.status.code(), Some(0), "{}", text(&ob));
    assert!(
        text(&ob).contains("waiting for a build slot on vm"),
        "{}",
        text(&ob)
    );
    assert!(
        !text(&oa).contains("waiting for a build slot"),
        "{}",
        text(&oa)
    );
    assert!(!slot.exists(), "slot released");
}

#[test]
fn vm_run_beats_while_waiting() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let slot = fx.env.temp.path().join("buildlock/hosts/vm/slot.0");
    fs::create_dir_all(&slot).unwrap();
    let mut holder = support::ChildGuard(Command::new("sleep").arg("600").spawn().unwrap());
    fs::write(slot.join("pid"), holder.id().to_string()).unwrap();
    fs::write(slot.join("cmd"), "other").unwrap();
    let run = fx.env.temp.path().join("run");
    fs::create_dir_all(&run).unwrap();
    let mut c = fx
        .cmd(&["vm", "run", "-C", "/tmp", "--", "true"], fx.work.path())
        .env("FLEET_RUN", &run)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let t = Instant::now();
    while !run.join("beat").exists() {
        // Not WAIT: the first beat is immediate and the next one only comes 60 s later.
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "no beat while waiting"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    holder.kill().unwrap();
    holder.wait().unwrap();
    assert_eq!(c.wait().unwrap().code(), Some(0));
}

#[test]
fn vm_get_put() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let cwd = fx.work.path();
    let a = cwd.join("a.txt");
    fs::write(&a, "payload").unwrap();
    let r = fx.hosttmp().join("r.txt");
    let o = fx.run(
        &["vm", "put", a.to_str().unwrap(), r.to_str().unwrap()],
        cwd,
    );
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert_eq!(fs::read_to_string(&r).unwrap(), "payload");
    let b = cwd.join("b.txt");
    let o = fx.run(
        &["vm", "get", r.to_str().unwrap(), b.to_str().unwrap()],
        cwd,
    );
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert_eq!(fs::read_to_string(&b).unwrap(), "payload");
}

#[test]
fn vm_sync_first_use_clones_and_mirrors_dirty_files() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-b", "feat/x"]);
    fs::write(d.join("c.txt"), "c\n").unwrap();
    git(&d, &["add", "c.txt"]);
    git(&d, &["commit", "-q", "-m", "local commit"]);
    fs::write(d.join("a.txt"), "a changed\n").unwrap();
    fs::write(d.join("d.txt"), "untracked\n").unwrap();
    fs::remove_file(d.join("b.txt")).unwrap();
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    let t = text(&o);
    let slug = fleet_orchestrator::worktree::sync_slug("feat/x");
    assert!(t.contains(&format!("synced {slug} ")), "{t}");
    assert!(t.contains(" files 3"), "{t}");
    assert!(t.contains("vm run -C"), "{t}");
    let w = fx.root().join(format!("demo-sync-{}", sync_slug("feat/x")));
    assert!(fx.root().join("demo/.git").exists());
    assert_eq!(fs::read_to_string(w.join("c.txt")).unwrap(), "c\n");
    assert_eq!(fs::read_to_string(w.join("a.txt")).unwrap(), "a changed\n");
    assert_eq!(fs::read_to_string(w.join("d.txt")).unwrap(), "untracked\n");
    assert!(!w.join("b.txt").exists());
    let left: Vec<_> = fs::read_dir(fx.hosttmp()).unwrap().collect();
    assert!(left.is_empty(), "temp files left: {left:?}");
    // second sync reuses the clone and the worktree
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert_eq!(fs::read_to_string(w.join("a.txt")).unwrap(), "a changed\n");
}

#[test]
fn vm_sync_detached_head_refused() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "--detach"]);
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_ne!(o.status.code(), Some(0));
    assert!(text(&o).contains("vm sync: detached HEAD"), "{}", text(&o));
}

#[test]
fn vm_doctor_reports_fail_and_exit_1() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let o = fx.run(&["vm", "doctor"], fx.work.path());
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let t = text(&o);
    assert!(t.contains("ok rex"), "{t}");
    assert!(t.contains("FAIL mise"), "{t}");
    assert!(t.contains("ok gh"), "{t}");
    fx.with_mise();
    let o = fx.run(&["vm", "doctor"], fx.work.path());
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(text(&o).contains("ok mise 2026.12.1"), "{}", text(&o));
    fs::write(fx.rex.path().join("gh-fail"), "").unwrap();
    let o = fx.run(&["vm", "doctor"], fx.work.path());
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    assert!(text(&o).contains("FAIL gh"), "{}", text(&o));
}

#[test]
fn vm_unreachable_exit_125() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let h = fx.rex.path().join("hosts").join(REX);
    fs::create_dir_all(&h).unwrap();
    fs::write(h.join("down"), "").unwrap();
    let o = fx.run(&["vm", "run", "-C", "/tmp", "--", "true"], fx.work.path());
    assert_eq!(o.status.code(), Some(125), "{}", text(&o));
    assert!(
        text(&o).contains("cannot list the sessions on"),
        "{}",
        text(&o)
    );
}

#[test]
fn vm_sync_staged_rename_deletes_old_path() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-b", "feat/r"]);
    let go = || fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(go().status.code(), Some(0));
    let w = fx.root().join(format!("demo-sync-{}", sync_slug("feat/r")));
    assert!(w.join("a.txt").exists());
    git(&d, &["mv", "a.txt", "e.txt"]);
    let o = go();
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(w.join("e.txt").exists());
    assert!(!w.join("a.txt").exists(), "old path of a rename must go");
}

#[test]
fn vm_sync_refuses_dir_without_marker() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-b", "feat/m"]);
    let w = fx.root().join(format!("demo-sync-{}", sync_slug("feat/m")));
    fs::create_dir_all(&w).unwrap();
    fs::write(w.join("precious.txt"), "keep").unwrap();
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
    assert!(text(&o).contains("not a fleet sync mirror"), "{}", text(&o));
    assert_eq!(fs::read_to_string(w.join("precious.txt")).unwrap(), "keep");
}

#[test]
fn vm_sync_unrelated_remote_exit_3_is_a_failure_not_a_mirror_refusal() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-b", "feat/u"]);
    // the remote clone step itself exits 3
    fs::write(fx.rex.path().join("gh-exit3"), "1").unwrap();
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    assert!(
        !text(&o).contains("not a fleet sync mirror"),
        "{}",
        text(&o)
    );
}

#[test]
fn vm_first_sync_removes_marked_leftovers_only() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-b", "feat/l"]);
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    let clone = fx.root().join("demo");
    let w = fx.root().join(format!("demo-sync-{}", sync_slug("feat/l")));
    // an interrupted first sync: a marked half-made worktree and an unmarked one
    let (marked, plain) = (
        fx.root()
            .join(format!("demo-sync-{}.new.1", sync_slug("feat/l"))),
        fx.root()
            .join(format!("demo-sync-{}.new.2", sync_slug("feat/l"))),
    );
    for p in [&marked, &plain] {
        git(
            &clone,
            &[
                "worktree",
                "add",
                "-q",
                "--detach",
                p.to_str().unwrap(),
                "HEAD",
            ],
        );
    }
    fs::write(marked.join(".fleet-sync"), "").unwrap();
    git(
        &clone,
        &["worktree", "remove", "--force", w.to_str().unwrap()],
    );
    let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    assert!(w.join(".fleet-sync").exists());
    assert!(!marked.exists(), "marked leftover removed");
    assert!(plain.exists(), "unmarked dir is not ours");
    assert!(!git(&clone, &["worktree", "list"]).contains(".new.1"));
}

#[test]
fn vm_run_refused_for_ci_and_light_exec() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    for level in ["ci", "light"] {
        let o = fx
            .cmd(&["vm", "run", "-C", "/tmp", "--", "true"], fx.work.path())
            .env("FLEET_EXEC", level)
            .output()
            .unwrap();
        assert_eq!(o.status.code(), Some(3), "{level}: {}", text(&o));
        assert!(!fx.calls().contains("-S"), "{}", fx.calls());
    }
}

#[test]
fn vm_run_allowed_for_remote_exec() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let o = fx
        .cmd(&["vm", "run", "-C", "/tmp", "--", "true"], fx.work.path())
        .env("FLEET_EXEC", "remote")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
}

use fleet_orchestrator::worktree::sync_slug;

fn mirrors(fx: &Fx) -> Vec<String> {
    let mut v: Vec<String> = fs::read_dir(fx.root())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("demo-sync-"))
        .collect();
    v.sort();
    v
}

#[test]
fn vm_sync_branches_with_the_same_tail_get_their_own_mirror() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    for b in ["m2/t1", "m3/t1"] {
        git(&d, &["checkout", "-q", "-B", b]);
        let o = fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
        assert_eq!(o.status.code(), Some(0), "{b}: {}", text(&o));
    }
    let m = mirrors(&fx);
    assert_eq!(m.len(), 2, "one mirror per branch: {m:?}");
    for (name, branch) in m.iter().zip(["m2/t1", "m3/t1"]) {
        let marker = fs::read_to_string(fx.root().join(name).join(".fleet-sync")).unwrap();
        assert_eq!(marker.trim(), branch, "{name}");
    }
}

#[test]
fn vm_sync_refuses_a_mirror_marked_for_another_branch() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let d = fx.repo();
    git(&d, &["checkout", "-q", "-B", "feat/a"]);
    let go = || fx.run(&["vm", "sync", "-C", d.to_str().unwrap()], fx.work.path());
    assert_eq!(go().status.code(), Some(0));
    let w = fx.root().join(format!("demo-sync-{}", sync_slug("feat/a")));
    fs::write(w.join("mine.txt"), "keep").unwrap();
    // a mirror whose marker names another branch (a hash collision, or a hand-made dir)
    fs::write(w.join(".fleet-sync"), "other/a\n").unwrap();
    let o = go();
    assert_eq!(o.status.code(), Some(3), "{}", text(&o));
    assert!(text(&o).contains("not a fleet sync mirror"), "{}", text(&o));
    assert_eq!(fs::read_to_string(w.join("mine.txt")).unwrap(), "keep");
    assert_eq!(
        fs::read_to_string(w.join(".fleet-sync")).unwrap(),
        "other/a\n"
    );
}

#[test]
fn sync_slug_is_stable_and_separates_same_tail_branches() {
    assert_eq!(sync_slug("m2/t1"), sync_slug("m2/t1"));
    assert_ne!(sync_slug("m2/t1"), sync_slug("m3/t1"));
    assert!(sync_slug("m2/t1").starts_with("t1-"));
    // pinned: the hash must not change with the toolchain
    assert_eq!(sync_slug("m2/t1"), "t1-37533bb2");
}

#[test]
fn vm_run_with_a_closed_stdout_keeps_the_exit_code_and_frees_the_slot() {
    let fx = Fx::new();
    fx.write_config(&[("vm", REX)]);
    let slot = fx.env.temp.path().join("buildlock/hosts/vm/slot.0");
    for code in [0, 7] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let script = format!("echo out; exit {code}");
        let out = fx
            .cmd(
                &["vm", "run", "-C", "/tmp", "--", "sh", "-c", &script],
                fx.work.path(),
            )
            .stdout(writer)
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(code), "{}", text(&out));
        assert_eq!(String::from_utf8_lossy(&out.stderr), "");
        assert!(!slot.exists(), "slot released");
    }
}
