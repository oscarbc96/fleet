//! Set up and upgrade fleet on a worker host over Rex.
//!
//! Every file is edited here and copied over; no file content reaches a remote shell. The link
//! key is never read: the host gets its `op://` reference only.

use std::io::Write;
use std::time::{Duration, Instant};

use toml_edit::{DocumentMut, InlineTable, Item, Table, TableLike, value};

use super::RemoteHost;
use crate::config::{Config, HostCfg};
use crate::hosts::HostView;
use crate::link::tailnet::Tailnet;
use crate::{Error, Result};

const TOOL: &str = "github:oscarbc96/fleet";
const POSTINSTALL: &str = "ln -sf fleet \"$MISE_TOOL_INSTALL_PATH/fleet-next\"; mise reshim; \
     fleet daemon restart || true";

/// Limit of a short remote command.
const QUICK: Duration = Duration::from_secs(60);
/// Limit of `mise install`, which downloads the release.
const INSTALL: Duration = Duration::from_secs(600);

fn err(msg: impl Into<String>) -> Error {
    Error::Other(msg.into())
}

fn io(e: std::io::Error) -> Error {
    err(e.to_string())
}

/// A version that can be written to a mise config: a semver and nothing else.
pub fn check_version(version: &str) -> Result<()> {
    semver::Version::parse(version)
        .map(drop)
        .map_err(|_| err(format!("not a version: {version:?} (want x.y.z)")))
}

fn parse(current: &str, what: &str) -> Result<DocumentMut> {
    // the parse error quotes the file, which may hold secrets
    current
        .parse()
        .map_err(|_| err(format!("the {what} on the host is not valid TOML")))
}

/// The table at `key`, created when missing. Parents made here get no header of their own.
fn table<'a>(t: &'a mut dyn TableLike, key: &str) -> Result<&'a mut dyn TableLike> {
    t.entry(key)
        .or_insert_with(|| {
            let mut new = Table::new();
            new.set_implicit(true);
            Item::Table(new)
        })
        .as_table_like_mut()
        .ok_or_else(|| err(format!("mise config: {key} is not a table")))
}

/// Set the fleet tool's version, keeping the rest of its entry and the comments around it.
fn put_version(entry: &mut Item, version: &str) -> Result<()> {
    let slot = match entry {
        Item::Value(v) if v.is_str() => entry,
        other => other
            .as_table_like_mut()
            .ok_or_else(|| err(format!("mise config: cannot read the {TOOL} entry")))?
            .entry("version")
            .or_insert(Item::None),
    };
    let mut new = toml_edit::Value::from(version);
    if let Some(old) = slot.as_value() {
        if old.as_str() == Some(version) {
            return Ok(());
        }
        *new.decor_mut() = old.decor().clone();
    }
    *slot = Item::Value(new);
    Ok(())
}

/// The global mise config with the fleet tool at `version` and the fleetd user service, as in
/// `docs/install.md`. Keys that are already there are kept, except the version.
pub fn merge_mise(current: &str, version: &str, home: &str) -> Result<String> {
    check_version(version)?;
    let mut doc = parse(current, "mise config")?;
    let tools = table(doc.as_table_mut(), "tools")?;
    match tools.get_mut(TOOL) {
        Some(entry) => {
            put_version(entry, version)?;
            if let Some(v) = entry.as_str().map(str::to_owned) {
                let mut new = InlineTable::new();
                new.insert("version", v.into());
                new.insert("postinstall", POSTINSTALL.into());
                *entry = value(new);
            } else if let Some(t) = entry.as_table_like_mut()
                && !t.contains_key("postinstall")
            {
                t.insert("postinstall", value(POSTINSTALL));
            }
        }
        None => {
            let mut new = InlineTable::new();
            new.insert("version", version.into());
            new.insert("postinstall", POSTINSTALL.into());
            tools.insert(TOOL, value(new));
        }
    }
    let services = table(table(doc.as_table_mut(), "bootstrap")?, "services")?;
    let service = table(services, "fleetd")?;
    let shims = format!("{home}/.local/share/mise/shims");
    let mut environment = InlineTable::new();
    environment.insert(
        "PATH",
        format!("{shims}:/usr/bin:/bin:/usr/sbin:/sbin").into(),
    );
    environment.insert("FLEET_BIN", format!("{shims}/fleet").into());
    for (key, item) in [
        ("scope", value("user")),
        ("command", value(format!("{shims}/fleetd"))),
        ("requires_tools", value(true)),
        ("environment", value(environment)),
    ] {
        if !service.contains_key(key) {
            service.insert(key, item);
        }
    }
    Ok(doc.to_string())
}

/// The mise config with the fleet tool moved to `version`; errors when fleet is not in it.
pub fn set_version(current: &str, version: &str) -> Result<String> {
    check_version(version)?;
    let mut doc = parse(current, "mise config")?;
    let entry = doc
        .get_mut("tools")
        .and_then(Item::as_table_like_mut)
        .and_then(|t| t.get_mut(TOOL))
        .ok_or_else(|| err(format!("{TOOL} is not in the mise config: run bootstrap")))?;
    put_version(entry, version)?;
    Ok(doc.to_string())
}

/// The host's fleet config with `[machine]` and `[hub]` added. A table that is already there
/// with other values is refused, never replaced.
pub fn worker_config(current: &str, host: &HostCfg, hub_addr: &str) -> Result<String> {
    let have: toml::Table = current
        .parse()
        .map_err(|_| err("the fleet config on the host is not valid TOML"))?;
    let key_ref = host
        .key_ref
        .as_deref()
        .filter(|r| r.starts_with("op://"))
        .ok_or_else(|| err(format!("hosts.{}.key_ref is not set", host.name)))?;
    let string = |s: &str| toml::Value::String(s.into());
    let machine = toml::Table::from_iter([
        ("name".into(), string(&host.name)),
        ("mode".into(), string("hub")),
    ]);
    let hub = toml::Table::from_iter([
        ("role".into(), string("worker")),
        ("addr".into(), string(hub_addr)),
        ("key_ref".into(), string(key_ref)),
        (
            "accept".into(),
            toml::Value::Array(host.accept.iter().map(|g| string(g)).collect()),
        ),
    ]);
    let mut add = toml::Table::new();
    for (name, want) in [("machine", machine), ("hub", hub)] {
        match have.get(name) {
            None => {
                add.insert(name.into(), want.into());
            }
            Some(toml::Value::Table(t)) if *t == want => {}
            Some(_) => {
                return Err(err(format!(
                    "{} already has a different [{name}]: edit it by hand",
                    host.name
                )));
            }
        }
    }
    if add.is_empty() {
        return Ok(current.into());
    }
    let add = toml::to_string(&add).map_err(|e| err(e.to_string()))?;
    let gap = match current {
        "" => "",
        c if c.ends_with('\n') => "\n",
        _ => "\n\n",
    };
    Ok(format!("{current}{gap}{add}"))
}

/// The changed lines only: the rest of a config may hold values not meant for a terminal.
pub fn diff(path: &str, old: &str, new: &str) -> String {
    if old == new {
        return String::new();
    }
    let (a, b): (Vec<_>, Vec<_>) = (old.lines().collect(), new.lines().collect());
    // longest common subsequence of the two files, from the end
    let mut len = vec![vec![0u32; b.len() + 1]; a.len() + 1];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            len[i][j] = if a[i] == b[j] {
                len[i + 1][j + 1] + 1
            } else {
                len[i + 1][j].max(len[i][j + 1])
            };
        }
    }
    let mut out = format!("{path}\n");
    let (mut i, mut j) = (0, 0);
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            (i, j) = (i + 1, j + 1);
        } else if i < a.len() && (j == b.len() || len[i + 1][j] >= len[i][j + 1]) {
            out.push_str(&format!("-{}\n", clean(a[i])));
            i += 1;
        } else {
            out.push_str(&format!("+{}\n", clean(b[j])));
            j += 1;
        }
    }
    out
}

/// Remote text made safe to print.
fn clean(text: &str) -> String {
    text.chars()
        .filter(|c| *c == '\n' || *c == '\t' || !c.is_control())
        .collect()
}

/// Run `script` with `args` as `$1..` on the host.
async fn sh(host: &RemoteHost, script: &str, args: &[&str]) -> Result<(i32, String)> {
    let mut argv = vec!["sh", "-c", script, "sh"];
    argv.extend(args);
    host.control(&argv, QUICK).await
}

/// The value of the `fleet-<key>=` line a script printed.
fn marker<'a>(out: &'a str, key: &str) -> Option<&'a str> {
    out.lines().find_map(|l| {
        l.strip_prefix("fleet-")?
            .strip_prefix(key)?
            .strip_prefix('=')
    })
}

/// The home directory of the host, which also proves that mise is there.
async fn remote_home(host: &RemoteHost) -> Result<String> {
    const SCRIPT: &str = r#"command -v mise >/dev/null 2>&1 && echo fleet-mise=yes
printf '\nfleet-home=%s\n' "$HOME""#;
    let (_, out) = sh(host, SCRIPT, &[]).await?;
    if marker(&out, "mise") != Some("yes") {
        return Err(err(format!(
            "{}: mise is not installed on the host",
            host.name
        )));
    }
    // it becomes part of a PATH and a command line in the mise config
    marker(&out, "home")
        .filter(|h| {
            h.starts_with('/') && h.chars().all(|c| c.is_alphanumeric() || "/._-".contains(c))
        })
        .map(str::to_owned)
        .ok_or_else(|| err(format!("{}: cannot use the home directory", host.name)))
}

fn mise_path(home: &str) -> String {
    format!("{home}/.config/mise/config.toml")
}

fn fleet_path(home: &str) -> String {
    format!("{home}/.config/fleet/config.toml")
}

/// A file of the host, `None` when there is none. A symlink is refused: writing would replace
/// the link with a file.
async fn read_remote(host: &RemoteHost, path: &str) -> Result<Option<String>> {
    const SCRIPT: &str = r#"if [ -L "$1" ]; then echo fleet-file=link
elif [ -e "$1" ]; then echo fleet-file=yes
else echo fleet-file=no; fi"#;
    let (_, out) = sh(host, SCRIPT, &[path]).await?;
    match marker(&out, "file") {
        Some("no") => Ok(None),
        Some("yes") => {
            let local = tempfile::NamedTempFile::new().map_err(io)?;
            host.get(path, local.path())
                .map_err(|e| err(e.to_string()))?;
            std::fs::read_to_string(local.path())
                .map(Some)
                .map_err(|_| err(format!("{}: cannot read {path}", host.name)))
        }
        Some("link") => Err(err(format!(
            "{}: {path} is a symlink: edit it by hand",
            host.name
        ))),
        _ => Err(err(format!("{}: cannot look at {path}", host.name))),
    }
}

/// `$1` target, `$2` new content, `$3` content that was read, `$4` 1 when the target existed.
const SWAP: &str = r#"set -eu
trap 'rm -f "$2" "$3" "$1.fleet-tmp"' EXIT
if [ -L "$1" ]; then echo fleet-write=changed; exit 0; fi
if [ "$4" = 1 ]; then
  cmp -s "$1" "$3" || { echo fleet-write=changed; exit 0; }
  cp -p "$1" "$1.bak"
  cp -p "$1" "$1.fleet-tmp"
  cat "$2" > "$1.fleet-tmp"
  mv "$1.fleet-tmp" "$1"
else
  if [ -e "$1" ]; then echo fleet-write=changed; exit 0; fi
  mv "$2" "$1"
fi
echo fleet-write=ok"#;

/// Replace `path` on the host by rename, keeping the old content as `<path>.bak`. Nothing is
/// written when the file is no longer the `expected` one.
pub async fn write_remote(
    host: &RemoteHost,
    path: &str,
    expected: Option<&str>,
    new: &str,
) -> Result<()> {
    let (code, _) = sh(host, r#"mkdir -p "$(dirname "$1")""#, &[path]).await?;
    if code != 0 {
        return Err(err(format!(
            "{}: cannot create the dir of {path}",
            host.name
        )));
    }
    let (new_path, old_path) = (format!("{path}.fleet-new"), format!("{path}.fleet-old"));
    for (content, remote) in [(Some(new), &new_path), (expected, &old_path)] {
        let Some(content) = content else { continue };
        let mut local = tempfile::NamedTempFile::new().map_err(io)?;
        local.write_all(content.as_bytes()).map_err(io)?;
        host.put(local.path(), remote)
            .map_err(|e| err(e.to_string()))?;
    }
    let existed = if expected.is_some() { "1" } else { "0" };
    let (code, out) = sh(host, SWAP, &[path, &new_path, &old_path, existed]).await?;
    match marker(&out, "write") {
        Some("ok") if code == 0 => Ok(()),
        Some("changed") => Err(err(format!(
            "{}: {path} changed since it was read: nothing written to it",
            host.name
        ))),
        _ => Err(err(format!("{}: cannot write {path}", host.name))),
    }
}

/// Run a command on the host; its output goes to `out`, and a non-zero exit is an error.
async fn step(
    host: &RemoteHost,
    argv: &[&str],
    timeout: Duration,
    out: &mut dyn Write,
) -> Result<()> {
    let (code, text) = host.control(argv, timeout).await?;
    write!(out, "{}", clean(&text)).map_err(io)?;
    if code != 0 {
        return Err(err(format!(
            "{}: `{}` failed with exit {code}",
            host.name,
            argv.join(" ")
        )));
    }
    Ok(())
}

/// The address a worker host dials: `hub.addr`, else `hub.bind` or this machine's tailnet
/// address, with `hub.port`.
pub async fn hub_addr(cfg: &Config, net: &dyn Tailnet) -> Result<String> {
    if let Some(addr) = &cfg.hub.addr {
        return Ok(addr.clone());
    }
    let ip = match &cfg.hub.bind {
        Some(bind) => bind.clone(),
        None => {
            let ips = net.ips().await?;
            ips.iter()
                .find(|ip| ip.is_ipv4())
                .or(ips.first())
                .ok_or_else(|| err("this machine has no Tailscale address"))?
                .to_string()
        }
    };
    Ok(match ip.parse::<std::net::IpAddr>() {
        Ok(ip) => std::net::SocketAddr::new(ip, cfg.hub.port).to_string(),
        Err(_) => format!("{ip}:{}", cfg.hub.port),
    })
}

/// One remote file as it is and as bootstrap wants it.
struct FileChange {
    path: String,
    old: Option<String>,
    new: String,
}

impl FileChange {
    fn old(&self) -> &str {
        self.old.as_deref().unwrap_or_default()
    }
}

/// What [`apply`] will write. Nothing on the host has changed yet.
pub struct Plan {
    files: [FileChange; 2],
}

impl Plan {
    /// The changed lines of both files; empty when there is nothing to write.
    pub fn diff(&self) -> String {
        self.files
            .iter()
            .map(|f| diff(&f.path, f.old(), &f.new))
            .collect()
    }
}

/// Read both files of the host and work out the new ones.
pub async fn plan(host: &RemoteHost, cfg: &HostCfg, hub_addr: &str, version: &str) -> Result<Plan> {
    let home = remote_home(host).await?;
    let (mise, fleet) = (mise_path(&home), fleet_path(&home));
    let old_mise = read_remote(host, &mise).await?;
    let old_fleet = read_remote(host, &fleet).await?;
    let new_mise = merge_mise(old_mise.as_deref().unwrap_or_default(), version, &home)?;
    let new_fleet = worker_config(old_fleet.as_deref().unwrap_or_default(), cfg, hub_addr)?;
    Ok(Plan {
        files: [
            FileChange {
                path: mise,
                old: old_mise,
                new: new_mise,
            },
            FileChange {
                path: fleet,
                old: old_fleet,
                new: new_fleet,
            },
        ],
    })
}

/// Write the files that change, install and start the service.
pub async fn apply(host: &RemoteHost, plan: &Plan, out: &mut dyn Write) -> Result<()> {
    for f in &plan.files {
        if f.old() != f.new {
            write_remote(host, &f.path, f.old.as_deref(), &f.new).await?;
        }
    }
    step(host, &["mise", "install"], INSTALL, out).await?;
    let services = ["mise", "bootstrap", "services", "apply"];
    step(host, &services, QUICK * 2, out).await?;
    step(host, &["fleet", "daemon", "status"], QUICK, out).await
}

/// Move the hosts to `version`, one at a time. The next one is not touched until this one sends
/// a beat with that version; the first failure stops. `view` is the hub's `hosts.ls` entry.
pub async fn upgrade(
    hosts: &[RemoteHost],
    version: &str,
    wait: Duration,
    every: Duration,
    mut view: impl FnMut(&str) -> Result<Option<HostView>>,
    out: &mut dyn Write,
) -> Result<()> {
    check_version(version)?;
    for host in hosts {
        writeln!(out, "{}: upgrading to {version}", host.name).map_err(io)?;
        let path = mise_path(&remote_home(host).await?);
        let old = read_remote(host, &path)
            .await?
            .ok_or_else(|| err(format!("{}: no mise config: run bootstrap", host.name)))?;
        let new = set_version(&old, version).map_err(|e| err(format!("{}: {e}", host.name)))?;
        if new != old {
            write_remote(host, &path, Some(&old), &new).await?;
        }
        step(host, &["mise", "install"], INSTALL, out).await?;
        let restarted = Instant::now();
        step(host, &["fleet", "daemon", "restart"], QUICK, out).await?;
        loop {
            // a beat older than the restart says nothing about the new fleetd
            let beaten = view(&host.name)?.is_some_and(|v| {
                v.version.as_deref() == Some(version)
                    && v.last_beat_age_s
                        .is_some_and(|age| age <= restarted.elapsed().as_secs() + 1)
            });
            if beaten {
                break;
            }
            if restarted.elapsed() >= wait {
                return Err(err(format!(
                    "{}: no beat with version {version} after {}s",
                    host.name,
                    wait.as_secs()
                )));
            }
            tokio::time::sleep(every).await;
        }
        writeln!(out, "{}: up on {version}", host.name).map_err(io)?;
    }
    Ok(())
}
