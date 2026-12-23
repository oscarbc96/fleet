//! Health checks of a remote host: rex, mise, tools, gh and disk.

use std::path::{Path, PathBuf};

use super::{RemoteHost, quote_path};
use crate::config::HostCfg;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Check {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

impl Check {
    fn new(name: &str, ok: bool, detail: impl Into<String>) -> Check {
        Check {
            name: name.into(),
            ok,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for Check {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tag = if self.ok { "ok" } else { "FAIL" };
        write!(f, "{tag} {} {}", self.name, self.detail)
    }
}

const SCRIPT: &str = r#"export LC_ALL=C LANG=C
echo rex=ok
if command -v mise >/dev/null 2>&1; then
  echo "mise=$(mise --version 2>/dev/null | awk 'NR==1{print $1}')"
  echo "missing=$(mise ls --missing 2>/dev/null | wc -l | tr -d ' ')"
else
  echo mise=missing
  echo missing=0
fi
if gh auth status >/dev/null 2>&1; then echo gh=ok; else echo gh=fail; fi
d=__ROOT__
[ -d "$d" ] || d="$HOME"
df -k "$d" | awk 'NR==2{printf "disk_free_gb=%.2f\n", $4/1048576}'
if [ -d __CLONE__/.git ]; then echo clone=yes; else echo clone=no; fi"#;

/// Minimum mise version from the repo's `mise.toml` (`min_version`, a string or `{hard, soft}`).
fn min_version(repo: &Path) -> Option<String> {
    let t: toml::Table = std::fs::read_to_string(repo.join("mise.toml"))
        .ok()?
        .parse()
        .ok()?;
    match t.get("min_version")? {
        toml::Value::String(s) => Some(s.clone()),
        toml::Value::Table(m) => ["hard", "soft"]
            .iter()
            .find_map(|k| m.get(*k).and_then(|v| v.as_str()).map(String::from)),
        _ => None,
    }
}

fn parts(v: &str) -> Vec<u64> {
    v.trim_start_matches('v')
        .split(|c: char| !c.is_ascii_digit())
        .filter(|p| !p.is_empty())
        .filter_map(|p| p.parse().ok())
        .collect()
}

/// `have >= want` comparing numeric components; missing components count as 0.
fn at_least(have: &str, want: &str) -> bool {
    let (mut h, mut w) = (parts(have), parts(want));
    let n = h.len().max(w.len());
    h.resize(n, 0);
    w.resize(n, 0);
    h >= w
}

pub fn doctor(
    host: &RemoteHost,
    cfg: &HostCfg,
    repo: Option<&Path>,
    min_disk_gb: f64,
) -> Vec<Check> {
    let project = repo.and_then(|r| crate::project::resolve(r, &[]).ok().map(|p| p.name));
    let clone = project.map_or_else(
        || "/nonexistent".to_string(),
        |p| format!("{}/{p}", cfg.root.trim_end_matches('/')),
    );
    let script = SCRIPT
        .replace("__ROOT__", &quote_path(&cfg.root))
        .replace("__CLONE__", &quote_path(&clone));
    let mut buf = Vec::new();
    if let Err(e) = host.run("~", &["sh".into(), "-c".into(), script], &mut buf) {
        let why = if host.expired() {
            "timeout: rex did not answer in time".into()
        } else {
            e.to_string()
        };
        return vec![Check::new("rex", false, why)];
    }
    let text = String::from_utf8_lossy(&buf);
    let get = |key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key).and_then(|r| r.strip_prefix('=')))
            .map(|v| v.trim().to_string())
    };
    if get("rex").as_deref() != Some("ok") {
        return vec![Check::new(
            "rex",
            false,
            format!("unexpected output: {}", text.trim()),
        )];
    }
    let mut out = vec![Check::new("rex", true, "reachable")];

    let mise = get("mise").unwrap_or_else(|| "missing".into());
    let want = repo.and_then(min_version);
    out.push(if mise == "missing" || mise.is_empty() {
        Check::new("mise", false, "missing")
    } else if let Some(w) = want.filter(|w| !at_least(&mise, w)) {
        Check::new("mise", false, format!("{mise} is older than {w}"))
    } else {
        Check::new("mise", true, mise)
    });

    let missing: u32 = get("missing").and_then(|v| v.parse().ok()).unwrap_or(0);
    out.push(Check::new(
        "missing",
        missing == 0,
        format!("{missing} missing tools"),
    ));

    let gh = get("gh").unwrap_or_default();
    out.push(Check::new(
        "gh",
        gh == "ok",
        if gh == "ok" {
            "authenticated"
        } else {
            "gh auth status failed"
        },
    ));

    match get("disk_free_gb").and_then(|v| v.parse::<f64>().ok()) {
        Some(d) => out.push(Check::new(
            "disk",
            d >= min_disk_gb,
            format!("{d:.1} GB free, need {min_disk_gb:.1}"),
        )),
        None => out.push(Check::new("disk", false, "cannot read free disk")),
    }
    out.push(Check::new(
        "clone",
        true,
        get("clone").unwrap_or_else(|| "no".into()),
    ));
    out
}

/// What [`local_checks`] runs: a worker host looking at itself.
#[derive(Debug, Clone)]
pub struct LocalBins {
    pub op: PathBuf,
    pub gh: PathBuf,
    pub git: PathBuf,
    pub tailscale: PathBuf,
    pub home: PathBuf,
}

impl LocalBins {
    pub fn from_env() -> LocalBins {
        let var = |key: &str, or: &str| {
            std::env::var_os(key)
                .filter(|v| !v.is_empty())
                .map_or_else(|| PathBuf::from(or), PathBuf::from)
        };
        LocalBins {
            op: var("FLEET_OP_BIN", "op"),
            gh: var("FLEET_GH_BIN", "gh"),
            git: "git".into(),
            tailscale: crate::link::tailnet::binary(),
            home: var("HOME", "/"),
        }
    }
}

/// Whether there is a file to start for `bin`, a path or a name to look up in `PATH`.
fn on_path(bin: &Path) -> bool {
    if bin.components().count() > 1 {
        return bin.exists();
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path).any(|d| d.join(bin).is_file())
}

/// The answer to `host.doctor`: what fleetd itself can reach. The details are fixed texts, so
/// no command output, path or account name leaves the host. Blocks while the commands run.
pub fn local_checks(bins: &LocalBins, min_disk_gb: f64) -> Vec<Check> {
    let env = |key: &str| std::env::var(key).ok();
    let run = |bin: &Path, args: &[&str]| crate::doctor::run(bin, args, &env);
    let check = |name: &str, ok: bool, good: &str, bad: &str| {
        Check::new(name, ok, if ok { good } else { bad })
    };
    let passes = |bin: &Path, args: &[&str]| run(bin, args).is_some_and(|(ok, _)| ok);
    // at the same time: the caller waits 15 s and each command alone may take 8 s
    let disk = || {
        let gb = run(Path::new("df"), &["-k", &bins.home.to_string_lossy()])
            .filter(|(ok, _)| *ok)
            .and_then(|(_, out)| {
                let kb: f64 = out
                    .lines()
                    .nth(1)?
                    .split_whitespace()
                    .nth(3)?
                    .parse()
                    .ok()?;
                Some(kb / 1_048_576.0)
            });
        check(
            "disk",
            gb.is_some_and(|gb| gb >= min_disk_gb),
            "enough free space",
            "low or unknown free space",
        )
    };
    let op = || {
        let found = on_path(&bins.op);
        check(
            "op",
            found && passes(&bins.op, &["whoami"]),
            "signed in",
            if found {
                "not signed in"
            } else {
                crate::secrets::OP_NOT_FOUND
            },
        )
    };
    let gh = || {
        check(
            "gh",
            passes(&bins.gh, &["auth", "status"]),
            "authenticated",
            "not authenticated",
        )
    };
    let git = || {
        check(
            "git",
            passes(&bins.git, &["--version"]),
            "installed",
            "not working",
        )
    };
    let signing = || {
        let key = run(
            &bins.git,
            &["config", "--global", "--get", "user.signingkey"],
        );
        check(
            "signing",
            key.is_some_and(|(ok, key)| ok && !key.is_empty()),
            "signing key configured",
            "no signing key configured",
        )
    };
    let tailscale = || {
        check(
            "tailscale",
            passes(&bins.tailscale, &["ip"]),
            "connected",
            "not connected",
        )
    };
    let all: [&(dyn Fn() -> Check + Sync); 6] = [&op, &gh, &git, &signing, &tailscale, &disk];
    std::thread::scope(|s| {
        all.map(|f| s.spawn(f))
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    })
}
