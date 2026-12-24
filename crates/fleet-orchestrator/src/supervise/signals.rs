//! Activity signals: process-tree CPU and wait children from a `ps` snapshot, and the newest
//! write in a worktree.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use jiff::Timestamp;
use regex::Regex;

/// Columns of the snapshot, in the order `parse` reads them.
pub const PS_ARGS: [&str; 2] = ["-Ao", "pid=,ppid=,pcpu=,etime=,command="];

/// Time a worktree scan may spend before it returns what it has seen so far.
pub const WORKTREE_BUDGET: Duration = Duration::from_secs(3);

/// Longest a `git` helper may run before it is killed.
pub const GIT_TIMEOUT: Duration = Duration::from_secs(5);

/// The `ps` binary: `FLEET_PS_BIN` or the system one.
pub fn ps_bin() -> PathBuf {
    std::env::var_os("FLEET_PS_BIN").map_or_else(|| PathBuf::from("/bin/ps"), PathBuf::from)
}

struct Proc {
    ppid: u32,
    cpu: f64,
    age: u64,
    cmd: String,
}

/// `[[dd-]hh:]mm:ss` in seconds.
fn parse_etime(s: &str) -> Option<u64> {
    let (days, rest) = match s.split_once('-') {
        Some((d, r)) => (d.parse::<u64>().ok()?, r),
        None => (0, s),
    };
    let mut secs = 0u64;
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() > 3 {
        return None;
    }
    for p in parts {
        secs = secs * 60 + p.parse::<u64>().ok()?;
    }
    Some(days * 86_400 + secs)
}

fn parse(ps_out: &str) -> HashMap<u32, Proc> {
    let mut out = HashMap::new();
    for line in ps_out.lines() {
        let mut rest = line.trim_start();
        let mut f = [""; 4];
        let mut ok = true;
        for slot in &mut f {
            match rest.split_once(char::is_whitespace) {
                Some((a, b)) => {
                    *slot = a;
                    rest = b.trim_start();
                }
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            continue;
        }
        let (Ok(pid), Ok(ppid), Ok(cpu), Some(age)) = (
            f[0].parse::<u32>(),
            f[1].parse::<u32>(),
            f[2].parse::<f64>(),
            parse_etime(f[3]),
        ) else {
            continue;
        };
        out.insert(
            pid,
            Proc {
                ppid,
                cpu,
                age,
                cmd: rest.trim_end().to_owned(),
            },
        );
    }
    out
}

/// `root` and every descendant of it.
fn tree(procs: &HashMap<u32, Proc>, root: u32) -> HashSet<u32> {
    let mut kids: HashMap<u32, Vec<u32>> = HashMap::new();
    for (pid, p) in procs {
        kids.entry(p.ppid).or_default().push(*pid);
    }
    let mut seen = HashSet::new();
    let mut stack = vec![root];
    while let Some(p) = stack.pop() {
        if !seen.insert(p) {
            continue;
        }
        stack.extend(kids.get(&p).into_iter().flatten().copied());
    }
    seen
}

/// Parent and command line of every process of a snapshot, by pid.
pub(crate) fn commands(ps_out: &str) -> HashMap<u32, (u32, String)> {
    parse(ps_out)
        .into_iter()
        .map(|(pid, p)| (pid, (p.ppid, p.cmd)))
        .collect()
}

/// Summed CPU percent of the process tree under `root_pid` (the root included).
pub fn tree_cpu(ps_out: &str, root_pid: u32) -> f64 {
    let procs = parse(ps_out);
    tree(&procs, root_pid)
        .into_iter()
        .filter_map(|p| procs.get(&p))
        .map(|p| p.cpu)
        .sum()
}

/// The oldest descendant of `root_pid` whose command matches `wait_re`: `(command, age in s)`.
pub fn wait_child(ps_out: &str, root_pid: u32, wait_re: &Regex) -> Option<(String, u64)> {
    let procs = parse(ps_out);
    tree(&procs, root_pid)
        .into_iter()
        .filter(|p| *p != root_pid)
        .filter_map(|p| procs.get(&p))
        .filter(|p| wait_re.is_match(&p.cmd))
        .max_by_key(|p| p.age)
        .map(|p| (p.cmd.clone(), p.age))
}

/// Modification time of `p`; `None` when it is missing or unreadable. The one stat helper of
/// liveness, health and the worktree scan.
pub fn mtime(p: &Path) -> Option<Timestamp> {
    Timestamp::try_from(std::fs::metadata(p).ok()?.modified().ok()?).ok()
}

fn excluded(rel: &Path) -> bool {
    rel.components()
        .next()
        .is_some_and(|c| c.as_os_str() == ".git" || c.as_os_str() == "target")
}

/// `git --no-optional-locks -C cwd`: read-only commands must not refresh the index, which
/// would take `index.lock` and collide with the worker's own git commands.
pub(crate) fn git_command(cwd: &Path) -> std::process::Command {
    git_command_with("git".as_ref(), cwd)
}

fn git_command_with(bin: &std::ffi::OsStr, cwd: &Path) -> std::process::Command {
    let mut c = std::process::Command::new(bin);
    c.arg("--no-optional-locks").arg("-C").arg(cwd);
    c
}

/// Stdout of `cmd` when it succeeds within `timeout`; the child is killed past it.
pub(crate) fn output_within(cmd: std::process::Command, timeout: Duration) -> Option<Vec<u8>> {
    run_within(cmd, timeout).ok()
}

/// Why a bounded command gave no output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunErr {
    Timeout,
    Failed,
}

/// [`output_within`], with the reason it gave nothing.
pub(crate) fn run_within(
    mut cmd: std::process::Command,
    timeout: Duration,
) -> Result<Vec<u8>, RunErr> {
    use std::io::Read;
    use std::process::Stdio;
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| RunErr::Failed)?;
    let mut pipe = child.stdout.take().ok_or(RunErr::Failed)?;
    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = pipe.read_to_end(&mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(None) => {
                // a grandchild may hold the pipe open: do not wait for EOF after the kill
                let _ = child.kill();
                let _ = child.wait();
                return Err(RunErr::Timeout);
            }
            Err(_) => return Err(RunErr::Failed),
        }
    };
    let out = reader.join().map_err(|_| RunErr::Failed)?;
    if status.success() {
        Ok(out)
    } else {
        Err(RunErr::Failed)
    }
}

fn ls_files(
    bin: &std::ffi::OsStr,
    cwd: &Path,
    flags: &[&str],
    timeout: Duration,
) -> Option<Vec<PathBuf>> {
    let mut c = git_command_with(bin, cwd);
    c.args(["ls-files", "-z", "--exclude-standard"]).args(flags);
    let out = output_within(c, timeout)?;
    Some(
        out.split(|b| *b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| PathBuf::from(String::from_utf8_lossy(s).into_owned()))
            .collect(),
    )
}

/// Modified and untracked files, the small set where writes live, and the tracked rest
/// (`None` when its listing failed or timed out). `None` overall when `cwd` is no repository.
fn git_files(
    bin: &std::ffi::OsStr,
    cwd: &Path,
    timeout: Duration,
) -> Option<(Vec<PathBuf>, Option<Vec<PathBuf>>)> {
    let changed = ls_files(bin, cwd, &["--modified", "--others"], timeout)?;
    let seen: HashSet<&PathBuf> = changed.iter().collect();
    let rest = ls_files(bin, cwd, &["--cached"], timeout)
        .map(|v| v.into_iter().filter(|p| !seen.contains(p)).collect());
    Some((changed, rest))
}

/// Walk `cwd` and return the newest mtime `stat` yields, looking at files as they are found
/// until `deadline`.
fn walk_newest(
    cwd: &Path,
    deadline: std::time::Instant,
    stat: &dyn Fn(&PathBuf) -> Option<Timestamp>,
) -> Option<Timestamp> {
    let mut newest: Option<Timestamp> = None;
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        if std::time::Instant::now() >= deadline {
            break;
        }
        let Ok(rd) = std::fs::read_dir(cwd.join(&rel)) else {
            continue;
        };
        for e in rd.flatten() {
            let r = rel.join(e.file_name());
            if excluded(&r) {
                continue;
            }
            match e.file_type() {
                Ok(t) if t.is_dir() => stack.push(r),
                Ok(t) if t.is_file() => newest = newest.max(stat(&r)),
                _ => {}
            }
        }
    }
    newest
}

/// Newest mtime among the tracked and untracked files of the worktree at `cwd` (`.git` and
/// `target/` excluded). Every file is looked at, changed ones first, until
/// [`WORKTREE_BUDGET`] runs out.
pub fn worktree_write_at(cwd: &Path) -> Option<Timestamp> {
    worktree_write_before(cwd, i64::MAX)
}

/// Like [`worktree_write_at`], but a file stamped after `now` (unix seconds) is clock skew and
/// is dropped per file, so one future-stamped file cannot hide real writes.
pub fn worktree_write_before(cwd: &Path, now: i64) -> Option<Timestamp> {
    scan("git".as_ref(), cwd, now, WORKTREE_BUDGET, GIT_TIMEOUT)
}

/// The scan behind [`worktree_write_before`]. The changed files are always all looked at; the
/// time `budget` starts after the git listings and bounds only the rest. A scan the budget cuts
/// short returns the newest write seen so far, never a made-up recent one: silence stays
/// detectable.
fn scan(
    git: &std::ffi::OsStr,
    cwd: &Path,
    now: i64,
    budget: Duration,
    git_timeout: Duration,
) -> Option<Timestamp> {
    let stat = |r: &PathBuf| {
        (!excluded(r))
            .then(|| mtime(&cwd.join(r)))
            .flatten()
            .filter(|t| t.as_second() <= now)
    };
    let (changed, rest) = git_files(git, cwd, git_timeout).unwrap_or((Vec::new(), None));
    let deadline = std::time::Instant::now() + budget;
    let mut newest = changed.iter().filter_map(stat).max();
    match rest {
        Some(tail) => {
            for r in &tail {
                if std::time::Instant::now() >= deadline {
                    break;
                }
                newest = newest.max(stat(r));
            }
        }
        None if changed.is_empty() => newest = walk_newest(cwd, deadline, &stat),
        None => {}
    }
    newest
}

/// One `ps` snapshot, `None` when the binary fails or takes over five seconds.
pub async fn snapshot(bin: &Path) -> Option<String> {
    let run = tokio::process::Command::new(bin)
        .args(PS_ARGS)
        // the parser reads a decimal point
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ps` prints `0,0` for the CPU under a locale with a decimal comma.
    #[tokio::test]
    async fn the_owners_locale_does_not_change_the_process_list() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let ps = dir.path().join("ps");
        let script = "#!/bin/sh\n[ \"$LC_ALL\" = C ] && cpu=0.0 || cpu=0,0\necho \"7 1 $cpu 01:00 claude\"\n";
        std::fs::write(&ps, script).unwrap();
        std::fs::set_permissions(&ps, std::fs::Permissions::from_mode(0o755)).unwrap();
        let out = snapshot(&ps).await.unwrap();
        assert!(commands(&out).contains_key(&7), "{out}");
    }

    fn git(d: &Path, args: &[&str]) {
        let ok = std::process::Command::new("git")
            .arg("-C")
            .arg(d)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .output()
            .unwrap()
            .status
            .success();
        assert!(ok, "git {args:?}");
    }

    fn stamp(p: &Path, secs: u64) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(p)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    }

    #[test]
    fn newest_write_seen_past_two_thousand_tracked_files() {
        let d = tempfile::TempDir::new().unwrap();
        git(d.path(), &["init", "-q"]);
        for i in 0..2100 {
            let p = d.path().join(format!("f{i:04}"));
            std::fs::write(&p, "x").unwrap();
            stamp(&p, 100);
        }
        std::fs::create_dir(d.path().join("zz")).unwrap();
        let last = d.path().join("zz/last");
        std::fs::write(&last, "x").unwrap();
        stamp(&last, 500);
        git(d.path(), &["add", "-A"]);
        assert_eq!(worktree_write_at(d.path()).unwrap().as_second(), 500);
        // and an untracked newest file
        let un = d.path().join("zzz-untracked");
        std::fs::write(&un, "x").unwrap();
        stamp(&un, 900);
        assert_eq!(worktree_write_at(d.path()).unwrap().as_second(), 900);
    }

    #[test]
    fn git_helpers_skip_optional_locks() {
        let c = git_command(Path::new("/x"));
        let args: Vec<_> = c
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(args, ["--no-optional-locks", "-C", "/x"]);
    }

    #[test]
    fn output_within_kills_a_slow_child() {
        let mut c = std::process::Command::new("sleep");
        c.arg("30");
        let t = std::time::Instant::now();
        assert!(output_within(c, Duration::from_millis(200)).is_none());
        assert!(t.elapsed() < Duration::from_secs(5));
        let mut c = std::process::Command::new("echo");
        c.arg("hi");
        assert_eq!(output_within(c, Duration::from_secs(5)).unwrap(), b"hi\n");
    }

    fn repo(n: usize) -> tempfile::TempDir {
        let d = tempfile::TempDir::new().unwrap();
        git(d.path(), &["init", "-q"]);
        for i in 0..n {
            let p = d.path().join(format!("f{i:04}"));
            std::fs::write(&p, "x").unwrap();
            stamp(&p, 100);
        }
        git(d.path(), &["add", "-A"]);
        d
    }

    /// A `git` stand-in that sleeps `secs` before `ls-files` calls whose args contain `only`
    /// (any call when empty), then runs the real git.
    fn shim(dir: &Path, only: &str, secs: u32) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join("git-shim");
        std::fs::write(
            &p,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do if [ \"$a\" = ls-files ]; then L=1; fi; if [ -z \"{only}\" ] || [ \"$a\" = \"{only}\" ]; then M=1; fi; done\nif [ -n \"$L\" ] && [ -n \"$M\" ]; then sleep {secs}; fi\nexec git \"$@\"\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    #[test]
    fn slow_git_listing_does_not_eat_the_scan_budget() {
        let d = repo(50);
        let newest = d.path().join("f0049");
        stamp(&newest, 700);
        let tools = tempfile::TempDir::new().unwrap();
        let bin = shim(tools.path(), "", 1);
        // each ls-files takes ~1 s, the budget is 300 ms: still not "no writes"
        let t = scan(
            bin.as_os_str(),
            d.path(),
            i64::MAX,
            Duration::from_millis(300),
            Duration::from_secs(10),
        );
        assert_eq!(t.unwrap().as_second(), 700);
    }

    #[test]
    fn failed_cached_listing_keeps_the_changed_files() {
        let d = repo(10);
        std::fs::write(d.path().join("new.rs"), "x").unwrap();
        stamp(&d.path().join("new.rs"), 800);
        let tools = tempfile::TempDir::new().unwrap();
        let bin = shim(tools.path(), "--cached", 30);
        let t = std::time::Instant::now();
        let got = scan(
            bin.as_os_str(),
            d.path(),
            i64::MAX,
            Duration::from_secs(3),
            Duration::from_millis(300),
        );
        assert_eq!(got.unwrap().as_second(), 800);
        assert!(t.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn budget_cut_scan_is_not_reported_as_no_writes() {
        let d = repo(30);
        let got = scan(
            "git".as_ref(),
            d.path(),
            1000,
            Duration::ZERO,
            Duration::from_secs(10),
        );
        assert!(got.is_none(), "an unfinished scan invents no recent write");
        // a complete scan still reports the real newest write
        let got = scan(
            "git".as_ref(),
            d.path(),
            i64::MAX,
            Duration::from_secs(10),
            Duration::from_secs(10),
        );
        assert_eq!(got.unwrap().as_second(), 100);
    }

    #[test]
    fn run_within_tells_a_timeout_from_a_failure() {
        let mut c = std::process::Command::new("sleep");
        c.arg("30");
        assert_eq!(
            run_within(c, Duration::from_millis(100)),
            Err(RunErr::Timeout)
        );
        let c = std::process::Command::new("false");
        assert_eq!(run_within(c, Duration::from_secs(5)), Err(RunErr::Failed));
    }

    #[test]
    fn non_git_walk_out_of_budget_is_not_fresh_activity() {
        let d = tempfile::TempDir::new().unwrap();
        for i in 0..40 {
            let p = d.path().join(format!("f{i}"));
            std::fs::write(&p, "x").unwrap();
            stamp(&p, 100);
        }
        let none = scan(
            "git".as_ref(),
            d.path(),
            1000,
            Duration::ZERO,
            Duration::from_secs(10),
        );
        assert!(none.is_none(), "not `now`: {none:?}");
        let full = scan(
            "git".as_ref(),
            d.path(),
            1000,
            Duration::from_secs(10),
            Duration::from_secs(10),
        );
        assert_eq!(full.unwrap().as_second(), 100);
    }
}
