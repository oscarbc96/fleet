mod support;

use std::path::Path;
use std::process::Command;

use fleet_orchestrator::project::{self, Project};

fn git(dir: &Path, args: &[&str]) {
    let st = Command::new("git")
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .args([
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .status()
        .unwrap();
    assert!(st.success(), "git {args:?}");
}

fn repo(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-q", "-b", "main"]);
    git(dir, &["commit", "-q", "--allow-empty", "-m", "x"]);
}

#[test]
fn project_name_from_main_clone() {
    let t = tempfile::tempdir().unwrap();
    let base = t.path().canonicalize().unwrap();
    let main = base.join("demo");
    repo(&main);
    let wt = base.join("demo-wt");
    git(
        &main,
        &["worktree", "add", "-q", "-b", "feat", wt.to_str().unwrap()],
    );
    let want = Project {
        name: "demo".into(),
        root: main.clone(),
    };
    assert_eq!(project::resolve(&main, &[]).unwrap(), want);
    assert_eq!(project::resolve(&wt, &[]).unwrap(), want);

    // bare clone with a worktree
    let bare = base.join("demo.git");
    git(
        &base,
        &[
            "clone",
            "-q",
            "--bare",
            main.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    let bwt = base.join("bare-wt");
    git(
        &bare,
        &["worktree", "add", "-q", bwt.to_str().unwrap(), "main"],
    );
    let want = Project {
        name: "demo".into(),
        root: bare.clone(),
    };
    assert_eq!(project::resolve(&bwt, &[]).unwrap(), want);
}

#[test]
fn second_clone_same_basename_gets_hash() {
    let t = tempfile::tempdir().unwrap();
    let base = t.path().canonicalize().unwrap();
    let b = base.join("b/demo");
    repo(&b);
    let known = [Project {
        name: "demo".into(),
        root: "/a/demo".into(),
    }];
    let got = project::resolve(&b, &known).unwrap();
    let hex = sha1_smol::Sha1::from(b.to_string_lossy().as_bytes())
        .digest()
        .to_string();
    assert_eq!(got.name, format!("demo-{}", &hex[..6]));
    assert_eq!(got.root, b);
}

#[test]
fn ticket_ids() {
    for ok in ["T-1", "GH-31", "abc.1"] {
        assert!(project::validate_ticket(ok).is_ok(), "{ok}");
    }
    let long = "a".repeat(65);
    for bad in ["", "-x", ".x", "a/b", "a b", "a\nb", long.as_str()] {
        assert!(project::validate_ticket(bad).is_err(), "{bad:?}");
    }
    assert!(project::validate_ticket(&"a".repeat(64)).is_ok());
}

#[test]
fn submodule_root_is_its_work_tree() {
    let t = tempfile::tempdir().unwrap();
    let base = t.path().canonicalize().unwrap();
    let sub = base.join("lib");
    repo(&sub);
    let sup = base.join("outer");
    repo(&sup);
    git(
        &sup,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            sub.to_str().unwrap(),
            "vendor/lib",
        ],
    );
    let got = project::resolve(&sup.join("vendor/lib"), &[]).unwrap();
    assert_eq!(got.root, sup.join("vendor/lib"));
    assert_eq!(got.name, "lib");
}
