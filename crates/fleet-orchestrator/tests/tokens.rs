use std::fs;

use fleet_orchestrator::store::Tokens;
use fleet_orchestrator::tokens;
use tempfile::TempDir;

const SID: &str = "11111111-2222-4333-8444-555555555555";

fn line(id: &str, i: u64, o: u64, cr: u64, cw: u64) -> String {
    format!(
        r#"{{"type":"assistant","message":{{"id":"{id}","usage":{{"input_tokens":{i},"output_tokens":{o},"cache_read_input_tokens":{cr},"cache_creation_input_tokens":{cw}}}}}}}"#
    )
}

#[test]
fn sums_and_dedupes() {
    let home = TempDir::new().unwrap();
    let proj = home.path().join("projects/-some-project");
    fs::create_dir_all(proj.join(SID).join("subagents")).unwrap();
    // m1 streamed twice: the last usage counts; a non-message line and bad JSON are skipped
    let main = [
        line("m1", 1, 2, 3, 4),
        line("m1", 10, 20, 30, 40),
        line("m2", 100, 200, 300, 400),
        r#"{"type":"user","message":{"role":"user","content":"hi"}}"#.to_string(),
        "not json".to_string(),
    ]
    .join("\n");
    fs::write(proj.join(format!("{SID}.jsonl")), main).unwrap();
    fs::write(
        proj.join(SID).join("subagents/agent-1.jsonl"),
        line("s1", 1000, 2000, 3000, 4000),
    )
    .unwrap();
    // another session's transcript is not counted
    fs::write(proj.join("other.jsonl"), line("x", 9, 9, 9, 9)).unwrap();
    let t = tokens::claude(home.path(), SID).unwrap().unwrap();
    assert_eq!(
        t,
        Tokens {
            input: 10 + 100 + 1000,
            output: 20 + 200 + 2000,
            cache_read: 30 + 300 + 3000,
            cache_write: 40 + 400 + 4000,
        }
    );
}

#[test]
fn missing_transcript_is_none() {
    let home = TempDir::new().unwrap();
    assert_eq!(tokens::claude(home.path(), SID).unwrap(), None);
    fs::create_dir_all(home.path().join("projects/p")).unwrap();
    assert_eq!(tokens::claude(home.path(), SID).unwrap(), None);
    // an id that could leave the projects dir never matches
    assert_eq!(tokens::claude(home.path(), "../x").unwrap(), None);
}

#[test]
fn invalid_utf8_is_read_lossily() {
    let home = TempDir::new().unwrap();
    let proj = home.path().join("projects/-p");
    fs::create_dir_all(&proj).unwrap();
    let mut bytes = line("m1", 1, 2, 3, 4).into_bytes();
    bytes.extend_from_slice(b"\n\xff\xfe bad\n");
    fs::write(proj.join(format!("{SID}.jsonl")), bytes).unwrap();
    let t = tokens::claude(home.path(), SID).unwrap().expect("tokens");
    assert_eq!(
        t,
        Tokens {
            input: 1,
            output: 2,
            cache_read: 3,
            cache_write: 4
        }
    );
}
