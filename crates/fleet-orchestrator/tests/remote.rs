use std::fs;
use std::path::{Path, PathBuf};

use fleet_orchestrator::config::HostCfg;
use fleet_orchestrator::remote::{RemoteError, RemoteHost, parse_sample};
use tempfile::TempDir;

mod support;
use support::TestEnv;

const REX: &str = "vm.example.com";

fn fake_bin() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex")
}

struct Fx {
    dir: TempDir,
    tmp: TempDir,
    env: TestEnv,
}

impl Fx {
    fn new() -> Fx {
        Fx {
            dir: TempDir::new().unwrap(),
            tmp: TempDir::new().unwrap(),
            env: TestEnv::new(),
        }
    }
    fn host(&self) -> RemoteHost {
        self.host_with(self.tmp.path().to_str().unwrap(), "/tmp")
    }
    fn host_with(&self, tmp: &str, root: &str) -> RemoteHost {
        // SAFETY: nextest runs each test in its own process.
        unsafe {
            for (k, v) in self.env.env_vars() {
                std::env::set_var(k, v);
            }
            std::env::set_var("FLEET_REX_BIN", fake_bin());
            std::env::set_var("FAKE_REX_DIR", self.dir.path());
            // Controlled PATH: a fake mise first, then the system tools only.
            let bin = self.env.temp.path().join("fakebin");
            fs::create_dir_all(&bin).unwrap();
            let mise = bin.join("mise");
            fs::write(
                &mise,
                "#!/bin/sh\n/usr/bin/perl -e 'syswrite STDOUT, \"@ARGV\\n\"' -- mise \"$*\" >> \"$FAKE_REX_DIR/mise.log\"\nshift\n[ \"$1\" = -- ] && shift\nexec \"$@\"\n",
            )
            .unwrap();
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&mise, fs::Permissions::from_mode(0o755)).unwrap();
            std::env::set_var(
                "PATH",
                format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", bin.display()),
            );
        }
        let cfg = HostCfg {
            name: "vm".into(),
            rex: REX.into(),
            root: root.into(),
            slots: 1,
            max_runs: None,
            tags: vec![],
            session: "fleet".into(),
            tmp: tmp.into(),
            run_gb: 4.0,
            role: Default::default(),
            key_ref: None,
            key_ref_next: None,
            tailnet: None,
            accept: Vec::new(),
        };
        RemoteHost::new(&cfg, Path::new(&std::env::var("FLEET_REX_BIN").unwrap()))
    }
    fn hostdir(&self) -> PathBuf {
        let p = self.dir.path().join("hosts").join(REX);
        fs::create_dir_all(&p).unwrap();
        p
    }
    fn calls(&self) -> String {
        fs::read_to_string(self.dir.path().join("calls.log")).unwrap_or_default()
    }
}

fn argv(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

#[test]
fn run_prints_output_and_exit_code() {
    let fx = Fx::new();
    let h = fx.host();
    let mut out = Vec::new();
    let code = h
        .run("/tmp", &argv(&["sh", "-c", "echo hi; exit 3"]), &mut out)
        .unwrap();
    assert_eq!(code, 3);
    assert_eq!(String::from_utf8(out).unwrap(), "hi\n");
}

#[test]
fn quoting_survives_round_trip() {
    let fx = Fx::new();
    let h = fx.host();
    let mut out = Vec::new();
    let code = h
        .run(
            "/tmp",
            &argv(&["printf", "%s|", "a b", "$HOME", "it's", "x\ny"]),
            &mut out,
        )
        .unwrap();
    assert_eq!(code, 0);
    assert_eq!(String::from_utf8(out).unwrap(), "a b|$HOME|it's|x\ny|");
}

#[test]
fn session_reopened_when_missing() {
    let fx = Fx::new();
    let h = fx.host();
    let mut out = Vec::new();
    h.run("/tmp", &argv(&["true"]), &mut out).unwrap();
    h.run("/tmp", &argv(&["true"]), &mut out).unwrap();
    let news = fx
        .calls()
        .lines()
        .filter(|l| l.contains(" new fleet"))
        .count();
    assert_eq!(news, 1, "{}", fx.calls());
    assert!(fx.calls().contains("-S vm.example.com"));
}

/// The `rex` calls that are the command `cmd` on the host.
fn host_calls(fx: &Fx, cmd: &str) -> usize {
    let head = format!("-S {REX} {cmd}");
    fx.calls()
        .lines()
        .filter(|l| *l == head || l.starts_with(&format!("{head} ")))
        .count()
}

fn cannot_list() -> String {
    format!("cannot list the sessions on {REX}")
}

#[test]
fn a_listing_that_fails_once_opens_nothing() {
    let fx = Fx::new();
    let h = fx.host();
    fs::create_dir_all(fx.hostdir().join("sessions")).unwrap();
    fs::write(fx.hostdir().join("sessions/fleet"), "").unwrap();
    fs::write(fx.hostdir().join("lsfail"), "1\n").unwrap();
    h.ensure_session().unwrap();
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
    assert_eq!(host_calls(&fx, "ls"), 2, "{}", fx.calls());
}

#[test]
fn a_listing_that_always_fails_opens_nothing() {
    let fx = Fx::new();
    let h = fx.host();
    fs::write(fx.hostdir().join("lsfail"), "").unwrap();
    let e = h.ensure_session().unwrap_err();
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
    assert!(matches!(e, RemoteError::Unreachable(_)), "{e:?}");
    assert_eq!(e.to_string(), cannot_list());
    assert_eq!(host_calls(&fx, "ls"), 3, "{}", fx.calls());
}

#[test]
fn a_listing_without_the_session_opens_exactly_one() {
    let fx = Fx::new();
    let h = fx.host();
    h.ensure_session().unwrap();
    assert_eq!(host_calls(&fx, "new"), 1, "{}", fx.calls());
}

#[test]
fn a_listing_that_fails_after_the_open_gives_the_listing_error() {
    let fx = Fx::new();
    let h = fx.host();
    fs::write(fx.hostdir().join("lsfail_new"), "").unwrap();
    let e = h.ensure_session().unwrap_err();
    assert_eq!(e.to_string(), cannot_list());
    assert_eq!(host_calls(&fx, "new"), 1, "{}", fx.calls());
}

#[test]
fn a_listing_is_not_retried_past_the_deadline() {
    let fx = Fx::new();
    let h = fx.host().within(std::time::Duration::from_millis(400));
    fs::write(fx.hostdir().join("lsfail"), "").unwrap();
    let e = h.ensure_session().unwrap_err();
    assert_eq!(e.to_string(), cannot_list());
    assert_eq!(host_calls(&fx, "ls"), 1, "{}", fx.calls());
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
}

/// A host whose `ls --json` prints `sessions` (label, id); `run` accepts each of the ids.
fn listing(fx: &Fx, sessions: &[(Option<&str>, &str)]) {
    let dir = fx.hostdir().join("sessions");
    fs::create_dir_all(&dir).unwrap();
    let all: Vec<_> = sessions
        .iter()
        .map(|(label, id)| {
            fs::write(dir.join(id), "").unwrap();
            serde_json::json!({"label": label, "session_id": id})
        })
        .collect();
    let json = serde_json::json!({ "sessions": all }).to_string();
    fs::write(fx.hostdir().join("ls.json"), json).unwrap();
}

/// Runs a command in the configured `session` and returns how many `run` calls named `id`.
fn runs_in(fx: &Fx, session: &str, id: &str) -> usize {
    let mut h = fx.host();
    h.session = session.into();
    let mut out = Vec::new();
    let code = h.run("/tmp", &argv(&["true"]), &mut out).unwrap();
    assert_eq!(code, 0);
    host_calls(fx, &format!("run -s {id} --focus=false"))
}

#[test]
fn a_full_id_that_is_listed_is_used() {
    let fx = Fx::new();
    // a session labelled with the id, as an earlier version opened them, never wins over the id
    listing(
        &fx,
        &[
            (Some("session:02ff"), "session:01aa"),
            (Some("fleet"), "session:02ff"),
        ],
    );
    assert_eq!(runs_in(&fx, "session:02ff", "session:02ff"), 2);
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
}

#[test]
fn a_full_id_that_is_missing_is_an_error() {
    let fx = Fx::new();
    listing(
        &fx,
        &[
            (Some("session:02ff"), "session:01aa"),
            (None, "session:03bb"),
        ],
    );
    let mut h = fx.host();
    h.session = "session:02ff".into();
    let e = h.ensure_session().unwrap_err();
    assert_eq!(e.to_string(), format!("no session session:02ff on {REX}"));
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
}

#[test]
fn a_label_with_a_space_is_found() {
    let fx = Fx::new();
    listing(
        &fx,
        &[
            (Some("two"), "session:01aa"),
            (Some("two words"), "session:02ff"),
        ],
    );
    assert_eq!(runs_in(&fx, "two words", "session:02ff"), 2);
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
}

#[test]
fn of_two_sessions_with_one_label_the_smallest_id_is_used() {
    let fx = Fx::new();
    listing(
        &fx,
        &[
            (Some("fleet"), "session:02ff"),
            (Some("fleet"), "session:01aa"),
        ],
    );
    assert_eq!(runs_in(&fx, "fleet", "session:01aa"), 2);
    assert_eq!(host_calls(&fx, "new"), 0, "{}", fx.calls());
}

#[test]
fn a_listing_that_cannot_be_read_opens_nothing() {
    let fx = Fx::new();
    let h = fx.host();
    let bad = [
        "",
        "NAME WINDOWS\nfleet 1\n",
        "{}",
        r#"{"sessions":[{"label":"fleet"}]}"#,
    ];
    for (i, out) in bad.iter().enumerate() {
        fs::write(fx.hostdir().join("ls.json"), out).unwrap();
        let e = h.ensure_session().unwrap_err();
        assert_eq!(e.to_string(), cannot_list(), "{out:?}");
        assert_eq!(host_calls(&fx, "ls"), 3 * (i + 1), "{out:?}");
        assert_eq!(host_calls(&fx, "new"), 0, "{out:?}");
    }
}

#[test]
fn a_null_session_list_is_an_empty_one() {
    let fx = Fx::new();
    let h = fx.host();
    fs::write(fx.hostdir().join("ls.json"), r#"{"sessions":null}"#).unwrap();
    assert_eq!(h.ensure_session().unwrap(), "session:fleet");
    assert_eq!(host_calls(&fx, "new"), 1, "{}", fx.calls());
}

#[test]
fn unreachable_host_exits_125() {
    let fx = Fx::new();
    fs::write(fx.hostdir().join("down"), "").unwrap();
    let h = fx.host();
    let mut out = Vec::new();
    let e = h.run("/tmp", &argv(&["true"]), &mut out).unwrap_err();
    assert!(matches!(e, RemoteError::Unreachable(_)), "{e:?}");
    assert_eq!(e.exit_code(), 125);
    assert_eq!(e.to_string(), cannot_list());
}

#[test]
fn missing_output_exits_125() {
    let fx = Fx::new();
    fs::write(fx.hostdir().join("norun"), "").unwrap();
    let h = fx.host();
    let mut out = Vec::new();
    let e = h.run("/tmp", &argv(&["true"]), &mut out).unwrap_err();
    assert!(matches!(e, RemoteError::NoOutput(_)), "{e:?}");
    assert_eq!(e.exit_code(), 125);
    assert_eq!(e.to_string(), "vm: no output from vm");
}

#[test]
fn get_put_round_trip() {
    let fx = Fx::new();
    let h = fx.host();
    let work = TempDir::new().unwrap();
    let a = work.path().join("a.txt");
    fs::write(&a, "payload").unwrap();
    let remote = fx.tmp.path().join("r.txt");
    h.put(&a, remote.to_str().unwrap()).unwrap();
    assert_eq!(fs::read_to_string(&remote).unwrap(), "payload");
    let b = work.path().join("b.txt");
    h.get(remote.to_str().unwrap(), &b).unwrap();
    assert_eq!(fs::read_to_string(&b).unwrap(), "payload");
}

#[test]
fn parse_sample_reads_keys() {
    let s = parse_sample("free_gb=12.5\nload1=1.25\nncpu=8\ndisk_free_gb=300.0\n").unwrap();
    assert_eq!(s.free_gb, 12.5);
    assert_eq!(s.load1, 1.25);
    assert_eq!(s.ncpu, 8);
    assert_eq!(s.disk_free_gb, 300.0);
    assert_eq!(s.swap_used_gb, 0.0);
    assert!(parse_sample("free_gb=1\n").is_none());
}

#[test]
fn run_goes_through_the_fake_mise() {
    let fx = Fx::new();
    let h = fx.host();
    let mut out = Vec::new();
    h.run("/tmp", &argv(&["echo", "x"]), &mut out).unwrap();
    let log = fs::read_to_string(fx.dir.path().join("mise.log")).unwrap();
    assert!(log.contains("exec -- echo x"), "{log}");
}

#[test]
fn sample_survives_comma_decimal_locale() {
    let fx = Fx::new();
    let h = fx.host();
    unsafe { std::env::set_var("LC_ALL", "es_ES.UTF-8") };
    let s = h.sample().unwrap();
    assert!(s.ncpu >= 1 && s.free_gb > 0.0 && s.disk_free_gb > 0.0);
}

#[test]
fn parse_sample_rejects_comma_decimals() {
    assert!(parse_sample("free_gb=3,84\nload1=1,2\nncpu=8\ndisk_free_gb=3,0\n").is_none());
}

#[test]
fn non_utf8_output_is_kept_as_raw_bytes() {
    let fx = Fx::new();
    let h = fx.host();
    let mut out = Vec::new();
    let code = h
        .run("/tmp", &argv(&["printf", "\\377\\376x\\n"]), &mut out)
        .unwrap();
    assert_eq!(code, 0);
    assert_eq!(out, b"\xff\xfex\n");
}

#[test]
fn dir_tmp_and_root_are_quoted() {
    let fx = Fx::new();
    let base = TempDir::new().unwrap();
    let dir = base.path().join("sp ace $(touch PWN1)");
    let tmp = base.path().join("t m $(touch PWN2)");
    fs::create_dir_all(&dir).unwrap();
    fs::create_dir_all(&tmp).unwrap();
    let h = fx.host_with(tmp.to_str().unwrap(), dir.to_str().unwrap());
    let mut out = Vec::new();
    let code = h
        .run(dir.to_str().unwrap(), &argv(&["pwd"]), &mut out)
        .unwrap();
    assert_eq!(code, 0);
    assert_eq!(
        String::from_utf8(out).unwrap().trim_end(),
        dir.to_str().unwrap()
    );
    h.sample().unwrap();
    for n in ["PWN1", "PWN2"] {
        assert!(!dir.join(n).exists() && !tmp.join(n).exists() && !Path::new(n).exists());
    }
    assert_eq!(fs::read_dir(&tmp).unwrap().count(), 0, "out file removed");
}
