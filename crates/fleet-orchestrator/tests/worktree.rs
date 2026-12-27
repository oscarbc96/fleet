mod support;

use std::fs;
use std::path::Path;
use std::process::Command;

use fleet_orchestrator::worktree;
use tempfile::TempDir;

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

/// Origin with `main` holding one commit.
fn origin(root: &Path) -> std::path::PathBuf {
    let o = root.join("origin");
    fs::create_dir_all(&o).unwrap();
    git(&o, &["init", "-q", "-b", "main"]);
    fs::write(o.join("a.txt"), "a").unwrap();
    git(&o, &["add", "."]);
    git(&o, &["commit", "-q", "-m", "init"]);
    o
}

fn clone(root: &Path, o: &Path, name: &str) -> std::path::PathBuf {
    let c = root.join(name);
    git(root, &["clone", "-q", o.to_str().unwrap(), name]);
    c.canonicalize().unwrap()
}

#[test]
fn sibling_name() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    let dir = worktree::ensure(&c, "feat/x-1", None).unwrap();
    assert_eq!(dir, c.with_file_name("proj-wt-x-1"));
    assert!(dir.join("a.txt").exists());
    assert_eq!(
        git(&dir, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "feat/x-1"
    );
    // new branch from origin/main must not track it
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["config", "branch.feat/x-1.remote"])
            .output()
            .unwrap()
            .stdout
            .is_empty()
    );
}

#[test]
fn reuses_existing() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    let d1 = worktree::ensure(&c, "work/a", None).unwrap();
    fs::write(d1.join("mine.txt"), "x").unwrap();
    let d2 = worktree::ensure(&c, "work/a", None).unwrap();
    assert_eq!(d1, d2);
    assert!(d2.join("mine.txt").exists());
    // same dir on another branch is refused
    git(&d1, &["checkout", "-q", "-b", "other"]);
    assert!(worktree::ensure(&c, "work/a", None).is_err());
}

#[test]
fn bare_clone_no_track() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let b = t.path().join("proj.git");
    git(
        t.path(),
        &["clone", "-q", "--bare", o.to_str().unwrap(), "proj.git"],
    );
    let b = b.canonicalize().unwrap();
    // branch that appears on origin after the bare clone: remote-only
    git(&o, &["checkout", "-q", "-b", "later"]);
    fs::write(o.join("later.txt"), "l").unwrap();
    git(&o, &["add", "."]);
    git(&o, &["commit", "-q", "-m", "later"]);

    let d = worktree::ensure(&b, "later", None).unwrap();
    assert_eq!(d, b.with_file_name("proj.git-wt-later"));
    assert!(d.join("later.txt").exists());
    let cfg = Command::new("git")
        .arg("-C")
        .arg(&b)
        .args(["config", "--get-regexp", "^branch\\.later\\."])
        .output()
        .unwrap();
    assert!(
        cfg.stdout.is_empty(),
        "tracking set: {}",
        String::from_utf8_lossy(&cfg.stdout)
    );

    let n = worktree::ensure(&b, "feat/new", Some("main")).unwrap();
    assert!(n.join("a.txt").exists());
    let cfg = Command::new("git")
        .arg("-C")
        .arg(&b)
        .args(["config", "--get-regexp", "^branch\\.feat/new\\."])
        .output()
        .unwrap();
    assert!(
        cfg.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&cfg.stdout)
    );
}

#[test]
fn remote_base_fetched() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    // `dev` exists on origin only, created after the clone
    git(&o, &["checkout", "-q", "-b", "dev"]);
    fs::write(o.join("dev.txt"), "d").unwrap();
    git(&o, &["add", "."]);
    git(&o, &["commit", "-q", "-m", "dev"]);
    let dev_sha = git(&o, &["rev-parse", "dev"]);
    let d = worktree::ensure(&c, "feat/y", Some("origin/dev")).unwrap();
    assert_eq!(git(&d, &["rev-parse", "HEAD"]), dev_sha);
    assert!(d.join("dev.txt").exists());
}

#[test]
fn warm_target_cloned() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    fs::create_dir_all(c.join("target/debug")).unwrap();
    fs::write(c.join("target/debug/marker"), "warm").unwrap();
    let d = worktree::ensure(&c, "feat/warm", None).unwrap();
    assert_eq!(
        fs::read_to_string(d.join("target/debug/marker")).unwrap(),
        "warm"
    );
    // a later worktree can warm from a sibling worktree too
    fs::remove_dir_all(c.join("target")).unwrap();
    let d2 = worktree::ensure(&c, "feat/warm2", None).unwrap();
    assert_eq!(
        fs::read_to_string(d2.join("target/debug/marker")).unwrap(),
        "warm"
    );
}

#[test]
fn slug_matches_bash() {
    assert_eq!(worktree::slug("feat/x-1"), "x-1");
    assert_eq!(worktree::slug("plain"), "plain");
    assert_eq!(worktree::slug("a/b/c d"), "b-c-d");
    assert_eq!(worktree::slug("a/b//c"), "b-c");
    assert_eq!(worktree::slug(&format!("t/{}", "x".repeat(60))).len(), 40);
}

#[test]
fn dash_branch_rejected() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    assert!(worktree::ensure(&c, "--detach", None).is_err());
    assert!(worktree::ensure(&c, "-x", None).is_err());
}

/// A base that turns into a git option once `origin/` is stripped runs nothing.
#[test]
fn option_like_base_runs_no_command() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    // no spaces or dot components: `git check-ref-format` accepts the whole ref
    for base in [
        "origin/--upload-pack=touch${IFS}pwned;git-upload-pack",
        "origin/origin/--upload-pack=touch${IFS}pwned;git-upload-pack",
        "--upload-pack=touch${IFS}pwned;git-upload-pack",
    ] {
        let r = worktree::ensure(&c, "feat/evil", Some(base));
        assert!(!c.join("pwned").exists(), "{base} ran a command");
        assert!(r.is_err(), "{base}");
        assert!(!c.with_file_name("proj-wt-evil").exists(), "{base}");
    }
}

/// Two review worktrees of a long ticket differ only past the 40 characters of a slug.
#[test]
fn long_review_branches_keep_the_sha() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    let ticket = "x".repeat(40);
    let (a, b) = (
        format!("review/{ticket}-aaaaaaaa"),
        format!("review/{ticket}-bbbbbbbb"),
    );
    let da = worktree::ensure(&c, &a, None).unwrap();
    let db = worktree::ensure(&c, &b, None).unwrap();
    assert_eq!(
        da,
        c.with_file_name(format!("proj-wt-{}-aaaaaaaa", "x".repeat(31)))
    );
    assert_ne!(da, db);
    // a worktree made under the old name is still found under it
    let old = format!("review/{ticket}-cccccccc");
    let dir = c.with_file_name(format!("proj-wt-{}", "x".repeat(40)));
    git(
        &c,
        &["worktree", "add", "-q", "-b", &old, dir.to_str().unwrap()],
    );
    assert_eq!(worktree::sibling(&c, &old), dir);
    assert_eq!(worktree::ensure(&c, &old, None).unwrap(), dir);
    // other long branches keep their names
    assert_eq!(
        worktree::sibling(&c, &format!("feat/{ticket}-aaaaaaaa")),
        dir
    );
}

#[test]
fn a_hung_fetch_is_killed_at_its_limit() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    let (ssh, pid) = (t.path().join("ssh"), t.path().join("pid"));
    let script = format!(
        "#!/bin/sh\n[ \"$1\" = warm ] && exit 0\necho $$ > '{}'\nexec sleep 600\n",
        pid.display()
    );
    fs::write(&ssh, script).unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(Command::new(&ssh).arg("warm").status().unwrap().success());
    git(&c, &["config", "core.sshCommand", ssh.to_str().unwrap()]);
    git(&c, &["config", "ssh.variant", "simple"]);
    git(
        &c,
        &["remote", "set-url", "origin", "git@example.com:a/proj.git"],
    );

    let started = Instant::now();
    let e = worktree::catch_up(&c, "feat/x-1", Duration::from_secs(3)).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(
        e.to_string()
            .contains("branch feat/x-1 could not be fetched in 3s"),
        "{e}"
    );
    let pid = fs::read_to_string(pid).expect("ssh never ran");
    let alive = || {
        Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    let until = Instant::now() + support::WAIT;
    while alive() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!alive(), "the transport of git still runs");
}

/// A worktree of `feat/x` stopped on a conflict in `git rebase` of `branch`.
fn stopped_in_rebase(c: &Path, branch: &str, how: &str) -> std::path::PathBuf {
    let dir = worktree::ensure(c, "feat/x", None).unwrap();
    if branch != "feat/x" {
        git(&dir, &["checkout", "-q", "-b", branch]);
    }
    let commit = |text: &str| {
        fs::write(dir.join("a.txt"), text).unwrap();
        git(&dir, &["commit", "-qam", text]);
    };
    commit("mine");
    git(&dir, &["checkout", "-q", "-b", "up", "origin/main"]);
    commit("theirs");
    git(&dir, &["checkout", "-q", branch]);
    let out = Command::new("git")
        .arg("-C")
        .arg(&dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["rebase", how, "up"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "{out:?}");
    dir
}

/// HEAD, the index and the files, to see that nothing moved.
fn snapshot(dir: &Path) -> (String, String, String) {
    (
        git(dir, &["rev-parse", "HEAD"]),
        git(dir, &["status", "--porcelain=v2", "--branch"]),
        fs::read_to_string(dir.join("a.txt")).unwrap(),
    )
}

#[test]
fn a_stopped_rebase_of_the_branch_is_reused_as_it_is() {
    for how in ["--merge", "--apply"] {
        let t = TempDir::new().unwrap();
        let c = clone(t.path(), &origin(t.path()), "proj");
        let dir = stopped_in_rebase(&c, "feat/x", how);
        let before = snapshot(&dir);
        assert_eq!(worktree::ensure(&c, "feat/x", None).unwrap(), dir, "{how}");
        assert_eq!(snapshot(&dir), before, "{how}");
    }
}

#[test]
fn other_detached_worktrees_are_refused() {
    let t = TempDir::new().unwrap();
    let c = clone(t.path(), &origin(t.path()), "proj");
    let dir = stopped_in_rebase(&c, "feat/y", "--merge");
    assert!(
        worktree::ensure(&c, "feat/x", None).is_err(),
        "another branch"
    );
    let head_name = dir.join(git(
        &dir,
        &["rev-parse", "--git-path", "rebase-merge/head-name"],
    ));
    for bad in ["", "feat/x", "detached HEAD", "refs/heads/"] {
        fs::write(&head_name, bad).unwrap();
        assert!(worktree::ensure(&c, "feat/x", None).is_err(), "{bad:?}");
    }
    fs::remove_file(&head_name).unwrap();
    assert!(worktree::ensure(&c, "feat/x", None).is_err(), "missing");
    git(&dir, &["rebase", "--quit"]);
    git(&dir, &["checkout", "-q", "-f", "--detach", "origin/main"]);
    assert!(worktree::ensure(&c, "feat/x", None).is_err(), "detached");
}

/// The relaunch on a worker host first brings its copy up to the pushed branch.
#[test]
fn catch_up_leaves_a_stopped_rebase_alone() {
    let t = TempDir::new().unwrap();
    let o = origin(t.path());
    let c = clone(t.path(), &o, "proj");
    let dir = stopped_in_rebase(&c, "feat/x", "--merge");
    git(&c, &["push", "-q", "origin", "feat/x"]);
    let before = snapshot(&dir);
    let wait = std::time::Duration::from_secs(30);
    worktree::catch_up(&c, "feat/x", wait).unwrap();
    assert_eq!(snapshot(&dir), before);
    // newer work was pushed: the branch is not moved under the rebase
    let tip = git(&c, &["rev-parse", "feat/x"]);
    git(&o, &["checkout", "-q", "feat/x"]);
    git(&o, &["commit", "-q", "--allow-empty", "-m", "newer"]);
    assert!(worktree::catch_up(&c, "feat/x", wait).is_err());
    assert_eq!(git(&c, &["rev-parse", "feat/x"]), tip);
    assert_eq!(snapshot(&dir), before);
}
