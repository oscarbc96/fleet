//! Remote host transport over `rex -S <host>`: run, cp and sample.

pub mod bootstrap;
pub mod doctor;
pub mod sync;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

use crate::config::HostCfg;
use crate::probe::SystemSample;
use crate::rex::{SessionInfo, session_entries};

pub mod hostcache;

#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    #[error("{0}")]
    Unreachable(String),
    #[error("{0}")]
    NoOutput(String),
    #[error("{0}")]
    Io(String),
}

impl RemoteError {
    /// Process exit code the CLI uses for every transport failure.
    pub fn exit_code(&self) -> i32 {
        125
    }
}

#[derive(Debug, Clone)]
pub struct RemoteHost {
    pub name: String,
    pub rex: String,
    pub session: String,
    pub tmp: String,
    rex_bin: PathBuf,
    root: String,
    /// When set, every `rex` child that is still running at this instant is killed.
    deadline: Option<Instant>,
    /// When set, the host is only looked at: nothing is installed, and a missing session is an
    /// error that ends with these words instead of being opened.
    session_fix: Option<String>,
}

/// A `rex` command that honours the host's deadline: a child still running at the deadline is
/// killed and the call fails with `TimedOut`.
struct TimedCmd {
    cmd: Command,
    deadline: Option<Instant>,
}

impl TimedCmd {
    fn arg(mut self, a: impl AsRef<std::ffi::OsStr>) -> Self {
        self.cmd.arg(a);
        self
    }
    fn args<I, A>(mut self, a: I) -> Self
    where
        I: IntoIterator<Item = A>,
        A: AsRef<std::ffi::OsStr>,
    {
        self.cmd.args(a);
        self
    }
    fn stdout(mut self, s: Stdio) -> Self {
        self.cmd.stdout(s);
        self
    }
    fn stderr(mut self, s: Stdio) -> Self {
        self.cmd.stderr(s);
        self
    }
    fn status(mut self) -> std::io::Result<ExitStatus> {
        let mut child = self.cmd.spawn()?;
        wait_deadline(&mut child, self.deadline)
    }
    /// Only used for the short `ls` listing. The deadline bounds the reading of stdout too.
    fn output(mut self) -> std::io::Result<Output> {
        self.cmd.stdout(Stdio::piped());
        let mut child = self.cmd.spawn()?;
        let (status, stdout) = crate::doctor::wait_reading(&mut child, self.deadline)?;
        Ok(Output {
            status,
            stdout,
            stderr: Vec::new(),
        })
    }
}

fn wait_deadline(
    child: &mut std::process::Child,
    deadline: Option<Instant>,
) -> std::io::Result<ExitStatus> {
    let Some(deadline) = deadline else {
        return child.wait();
    };
    loop {
        if let Some(st) = child.try_wait()? {
            return Ok(st);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Quotes a remote path; a leading `~` or `~/` expands through `$HOME`.
fn quote_path(p: &str) -> String {
    if p == "~" {
        "\"$HOME\"".into()
    } else if let Some(rest) = p.strip_prefix("~/") {
        format!("\"$HOME\"/{}", quote(rest))
    } else {
        quote(p)
    }
}

/// POSIX single-quote escaping of one word.
fn quote(w: &str) -> String {
    format!("'{}'", w.replace('\'', "'\\''"))
}

/// Listings tried before the host reads unreachable, and the pause between two.
const LIST_ATTEMPTS: u32 = 3;
const LIST_PAUSE: Duration = Duration::from_millis(500);

const SAMPLER: &str = r#"export LC_ALL=C LANG=C
ps=$(vm_stat | sed -n 's/.*page size of \([0-9]*\).*/\1/p')
vm_stat | awk -v ps="$ps" '/^Pages free/{f=$3} /^Pages inactive/{i=$3} END{printf "free_gb=%.2f\n", (f+i)*ps/1073741824}'
sysctl -n vm.loadavg | awk '{print "load1=" $2}'
echo "ncpu=$(sysctl -n hw.ncpu)"
df -k __ROOT__ | awk 'NR==2{printf "disk_free_gb=%.2f\n", $4/1048576}'"#;

impl RemoteHost {
    pub fn new(h: &HostCfg, rex_bin: &Path) -> Self {
        RemoteHost {
            name: h.name.clone(),
            rex: h.rex.clone(),
            session: h.session.clone(),
            tmp: h.tmp.clone(),
            rex_bin: rex_bin.to_path_buf(),
            root: h.root.clone(),
            deadline: None,
            session_fix: None,
        }
    }

    /// This host, looked at without being changed: a missing session is not opened, and the
    /// error ends with `fix`, the words that say how to open it.
    pub fn reporting_only(self, fix: String) -> RemoteHost {
        RemoteHost {
            session_fix: Some(fix),
            ..self
        }
    }

    /// Whether the time given by [`within`](Self::within) is over.
    pub(crate) fn expired(&self) -> bool {
        self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    fn rex(&self) -> TimedCmd {
        let mut c = Command::new(&self.rex_bin);
        c.arg("-S").arg(&self.rex).stdin(Stdio::null());
        TimedCmd {
            cmd: c,
            deadline: self.deadline,
        }
    }

    /// The sessions of `rex ls --json` on the host. A failed listing (no run to the end, a
    /// non-zero exit, the deadline, output that is not the listing) is tried again, and after the
    /// last attempt the host is unreachable.
    fn sessions(&self) -> Result<Vec<SessionInfo>, RemoteError> {
        for attempt in 1..=LIST_ATTEMPTS {
            let ls = self
                .rex()
                .args(["ls", "--json"])
                .stderr(Stdio::null())
                .output();
            let listed = ls
                .ok()
                .filter(|ls| ls.status.success())
                .and_then(|ls| serde_json::from_slice(&ls.stdout).ok())
                .and_then(|v| session_entries(&v))
                .and_then(|all| all.into_iter().collect::<Option<Vec<_>>>());
            if let Some(all) = listed {
                return Ok(all);
            }
            // no attempt starts past the deadline
            let late = self
                .deadline
                .is_some_and(|d| Instant::now() + LIST_PAUSE >= d);
            if attempt == LIST_ATTEMPTS || late {
                break;
            }
            std::thread::sleep(LIST_PAUSE);
        }
        Err(RemoteError::Unreachable(format!(
            "cannot list the sessions on {}",
            self.rex
        )))
    }

    /// The id of the configured session, `None` when the host has none. A full id matches ids
    /// only; anything else is an id or a label, and of several sessions with the label the
    /// smallest id is taken, so that every process picks the same one.
    fn session_id(&self) -> Result<Option<String>, RemoteError> {
        let all = self.sessions()?;
        if let Some(s) = all.iter().find(|s| s.id == self.session) {
            return Ok(Some(s.id.clone()));
        }
        if self.session.starts_with("session:") {
            return Ok(None);
        }
        Ok(all
            .into_iter()
            .filter(|s| s.label == self.session)
            .map(|s| s.id)
            .min())
    }

    /// The id of the session, which is opened when its label is missing. The remote session dies
    /// with its last window; keep one alive with a sleep window.
    pub fn ensure_session(&self) -> Result<String, RemoteError> {
        if let Some(id) = self.session_id()? {
            return Ok(id);
        }
        let missing = format!("no session {} on {}", self.session, self.rex);
        if let Some(fix) = &self.session_fix {
            return Err(RemoteError::Unreachable(format!("{missing}; {fix}")));
        }
        // an id is Rex's to give: opening it would only make a session labelled with it
        if self.session.starts_with("session:") {
            return Err(RemoteError::Unreachable(missing));
        }
        let _ = self
            .rex()
            .args(["new", &self.session, "--", "sleep", "604800"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        self.session_id()?.ok_or_else(|| {
            RemoteError::Unreachable(format!(
                "cannot open session {} on {}",
                self.session, self.rex
            ))
        })
    }

    /// Runs `argv` in `dir` on the host; output goes to `out`, the remote exit code is returned.
    pub fn run(&self, dir: &str, argv: &[String], out: &mut dyn Write) -> Result<i32, RemoteError> {
        // a command on the host must not pick up the `fleet` of the synced tree
        let mut env = "MISE_DISABLE_TOOLS=github:oscarbc96/fleet".to_owned();
        // a host that is only looked at gets no tools installed on the way in
        if self.session_fix.is_some() {
            env.push_str(" MISE_EXEC_AUTO_INSTALL=0");
        }
        self.run_with(dir, argv, &env, out)
    }

    /// Runs `argv` in the home directory of the host with the host's own tools, its installed
    /// `fleet` included, and returns the exit code and the output. Gives up after `timeout`.
    ///
    /// mise installs nothing on the way in: a pin that cannot be installed must not stop the
    /// commands that repair it.
    pub async fn control(&self, argv: &[&str], timeout: Duration) -> crate::Result<(i32, String)> {
        let host = self.within(timeout);
        let argv: Vec<String> = argv.iter().map(|a| (*a).to_owned()).collect();
        let done = tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            let code = host.run_with("~", &argv, "MISE_EXEC_AUTO_INSTALL=0", &mut out)?;
            Ok::<_, RemoteError>((code, String::from_utf8_lossy(&out).into_owned()))
        })
        .await
        .map_err(|e| crate::Error::Other(e.to_string()))?;
        done.map_err(|e| crate::Error::Other(e.to_string()))
    }

    /// This host with every `rex` child killed `timeout` from now.
    pub fn within(&self, timeout: Duration) -> RemoteHost {
        RemoteHost {
            deadline: Some(Instant::now() + timeout),
            ..self.clone()
        }
    }

    /// [`run`](Self::run) with extra assignments for the `export` of the remote script.
    fn run_with(
        &self,
        dir: &str,
        argv: &[String],
        env: &str,
        out: &mut dyn Write,
    ) -> Result<i32, RemoteError> {
        let session = self.ensure_session()?;
        let q = argv.iter().map(|w| quote(w)).collect::<Vec<_>>().join(" ");
        let remote_out = format!("{}/fleet-vm-{}.out", self.tmp, uuid::Uuid::new_v4());
        let nodir = quote(&format!(
            "vm: no such directory on the host: {dir} (run vm sync first)"
        ));
        let dir = quote_path(dir);
        let remote_out_q = quote_path(&remote_out);
        let script = format!(
            "{{ {{ cd {dir} 2>/dev/null || {{ echo {nodir} >&2; false; }}; }} \
             && export PATH=\"$HOME/.local/bin:$HOME/.cargo/bin:$PATH\" {env} \
             && {{ if command -v mise >/dev/null 2>&1; then mise exec -- {q}; else {q}; fi; }}; }} > {remote_out_q} 2>&1; \
             echo \"[exit $?]\" >> {remote_out_q}"
        );
        // The exit status of `rex run` is not the command's; a missing file below is the failure signal.
        let _ = self
            .rex()
            .args([
                "run",
                "-s",
                &session,
                "--focus=false",
                "--wait",
                "--",
                "bash",
                "-lc",
            ])
            .arg(&script)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let local = std::env::temp_dir().join(format!("fleet-vm-{}.out", uuid::Uuid::new_v4()));
        let copied = self
            .rex()
            .arg("cp")
            .arg(format!(":{remote_out}"))
            .arg(&local)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        let text = if copied {
            std::fs::read(&local).ok()
        } else {
            None
        };
        let _ = std::fs::remove_file(&local);
        let parsed = text.and_then(|t| split_exit(&t));
        let _ = self
            .rex()
            .args([
                "run",
                "-s",
                &session,
                "--focus=false",
                "--wait",
                "--",
                "rm",
                "-f",
                &remote_out,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let Some((body, code)) = parsed else {
            return Err(RemoteError::NoOutput(format!(
                "vm: no output from {}",
                self.name
            )));
        };
        out.write_all(&body)
            .map_err(|e| RemoteError::Io(e.to_string()))?;
        Ok(code)
    }

    fn cp(&self, a: String, b: String) -> Result<(), RemoteError> {
        self.ensure_session()?;
        let st = self
            .rex()
            .arg("cp")
            .arg(a)
            .arg(b)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_err(|e| RemoteError::Io(format!("cp failed on {}: {e}", self.name)))?;
        if st.success() {
            Ok(())
        } else {
            Err(RemoteError::Io(format!("cp failed on {}", self.name)))
        }
    }

    pub fn get(&self, remote: &str, local: &Path) -> Result<(), RemoteError> {
        self.cp(format!(":{remote}"), local.display().to_string())
    }

    pub fn put(&self, local: &Path, remote: &str) -> Result<(), RemoteError> {
        self.cp(local.display().to_string(), format!(":{remote}"))
    }

    /// [`sample`](Self::sample) that gives up after `limit`: running `rex` children are killed
    /// and the host reads `Unreachable("timeout")`.
    pub fn sample_within(&self, limit: Duration) -> Result<SystemSample, RemoteError> {
        let deadline = Instant::now() + limit;
        let timed = RemoteHost {
            deadline: Some(deadline),
            ..self.clone()
        };
        timed.sample().map_err(|e| {
            if Instant::now() >= deadline {
                RemoteError::Unreachable("timeout".into())
            } else {
                e
            }
        })
    }

    pub fn sample(&self) -> Result<SystemSample, RemoteError> {
        let script = SAMPLER.replace("__ROOT__", &quote_path(&self.root));
        let mut buf = Vec::new();
        self.run("~", &["sh".into(), "-c".into(), script], &mut buf)?;
        parse_sample(&String::from_utf8_lossy(&buf))
            .ok_or_else(|| RemoteError::Io(format!("cannot parse sample from {}", self.name)))
    }
}

/// Splits captured output into the body and the code of the trailing `[exit N]` marker.
fn split_exit(t: &[u8]) -> Option<(Vec<u8>, i32)> {
    let t = t.strip_suffix(b"\n").unwrap_or(t);
    let tag = b"[exit ";
    let at = t.windows(tag.len()).rposition(|w| w == tag)?;
    let code = std::str::from_utf8(t[at + tag.len()..].strip_suffix(b"]")?)
        .ok()?
        .parse()
        .ok()?;
    Some((t[..at].to_vec(), code))
}

/// Parses the `key=value` lines printed by the sampler script.
pub fn parse_sample(text: &str) -> Option<SystemSample> {
    let (mut free, mut load, mut ncpu, mut disk) = (None, None, None, None);
    for l in text.lines() {
        let Some((k, v)) = l.split_once('=') else {
            continue;
        };
        let v = v.trim();
        match k.trim() {
            "free_gb" => free = v.parse().ok(),
            "load1" => load = v.parse().ok(),
            "ncpu" => ncpu = v.parse().ok(),
            "disk_free_gb" => disk = v.parse().ok(),
            _ => {}
        }
    }
    Some(SystemSample {
        free_gb: free?,
        load1: load?,
        ncpu: ncpu?,
        disk_free_gb: disk?,
        swap_used_gb: 0.0,
        pressure: crate::probe::Pressure::Normal,
        thermal: crate::probe::Thermal::Nominal,
        on_ac: None,
        battery_pct: None,
        network_up: None,
    })
}
