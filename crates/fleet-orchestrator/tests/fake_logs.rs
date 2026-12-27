//! The fakes log one record per call and many tests parse those logs, so a record must land
//! whole even when calls run at the same time.

use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};

use tempfile::TempDir;

/// An argument longer than any shell's output buffer, over many lines: a shell that writes it in
/// pieces gives other calls hundreds of chances to get in between.
fn body(i: usize) -> String {
    let long = format!("a{i} ").repeat(1500);
    let lines = format!("line-{i}\n").repeat(1000);
    format!("begin-{i}\n{long}\n\n{lines}{long}\nend-{i}")
}

/// Runs `fake` many times at once and checks that `log` holds exactly one whole record a call.
fn whole_records(fake: &str, var: &str, value: impl Fn(&Path) -> std::path::PathBuf, prefix: &str) {
    let dir = TempDir::new().unwrap();
    let fake = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(fake);
    let children: Vec<_> = (0..48)
        .map(|i| {
            Command::new(&fake)
                .env(var, value(dir.path()))
                .args(["probe", &body(i)])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    for mut c in children {
        c.wait().unwrap();
    }
    let log = fs::read_to_string(dir.path().join("calls.log")).unwrap();
    let records: Vec<String> = (0..48)
        .map(|i| format!("{prefix}probe {}\n", body(i)))
        .collect();
    let torn = records.iter().filter(|r| !log.contains(r.as_str())).count();
    assert_eq!(torn, 0, "{}: torn records out of 48", fake.display());
    let want: usize = records.iter().map(String::len).sum();
    assert_eq!(log.len(), want, "{}: extra output", fake.display());
}

#[test]
fn fake_rex_calls_land_whole() {
    whole_records("fake-rex", "FAKE_REX_DIR", |d| d.to_path_buf(), "");
}

#[test]
fn host_fake_calls_land_whole() {
    whole_records(
        "host-fakes/tailscale",
        "FAKE_TAILSCALE_DIR",
        |d| d.to_path_buf(),
        "",
    );
    whole_records("host-fakes/op", "FAKE_OP_DIR", |d| d.to_path_buf(), "");
    whole_records(
        "host-fakes/host-fake",
        "FLEET_TEST_HOST_LOG",
        |d| d.join("calls.log"),
        "host-fake ",
    );
}
