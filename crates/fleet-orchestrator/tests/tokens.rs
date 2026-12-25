mod opencode_db;

use std::fs;

use fleet_orchestrator::opencode::{opencode_tokens, tokens_since};
use fleet_orchestrator::store::Tokens;
use fleet_orchestrator::tokens;
use tempfile::TempDir;

fn assistant(i: u64, o: u64, cr: u64, cw: u64) -> String {
    format!(r#"{{"tokens":{{"input":{i},"output":{o},"cache":{{"read":{cr},"write":{cw}}}}}}}"#)
}

async fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("opencode.db");
    let c = opencode_db::create(&db).await;
    let rows = [
        ("m1", "s1", "assistant", assistant(10, 5, 3, 1)),
        ("m2", "s1", "assistant", assistant(20, 7, 0, 2)),
        ("m3", "s1", "user", r#"{"text":"hi"}"#.to_string()),
        ("m4", "s2", "assistant", assistant(1000, 1000, 0, 0)),
    ];
    for (id, s, t, d) in rows {
        opencode_db::exec(
            &c,
            &format!("INSERT INTO session_message (id, session_id, type, data) VALUES ('{id}', '{s}', '{t}', '{d}')"),
        )
        .await;
    }
    c.finish().await;
    (dir, db)
}

#[tokio::test]
async fn tokens_read_session_v2_totals_first() {
    let (_d, db) = fixture().await;
    let c = opencode_db::open(&db).await;
    opencode_db::exec(
        &c,
        "INSERT INTO session_v2 (id, tokens_input, tokens_output, tokens_reasoning, tokens_cache_read, tokens_cache_write) VALUES ('s1', 500, 60, 7, 30, 4)",
    )
    .await;
    c.finish().await;
    // the session total wins over the (lower) message sums
    let t = opencode_tokens(&db, "s1").await.unwrap().unwrap();
    assert_eq!(
        t,
        Tokens {
            input: 500,
            output: 60,
            cache_read: 30,
            cache_write: 4
        }
    );
    // a session without a v2 row still sums its messages
    assert_eq!(
        opencode_tokens(&db, "s2").await.unwrap().unwrap().input,
        1000
    );
}

#[tokio::test]
async fn tokens_sum_assistant_rows() {
    let (_d, db) = fixture().await;
    let t = opencode_tokens(&db, "s1").await.unwrap().unwrap();
    assert_eq!(
        t,
        Tokens {
            input: 30,
            output: 12,
            cache_read: 3,
            cache_write: 3
        }
    );
    assert_eq!(opencode_tokens(&db, "nope").await.unwrap(), None);
    assert_eq!(
        opencode_tokens(&db.with_extension("x"), "s1")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn tokens_minus_baseline() {
    let (_d, db) = fixture().await;
    let t = tokens_since(&db, "s1", 15).await.unwrap().unwrap();
    assert_eq!((t.input, t.output), (15, 12));
    let t = tokens_since(&db, "s1", 35).await.unwrap().unwrap();
    assert_eq!((t.input, t.output), (0, 7));
    let t = tokens_since(&db, "s1", 0).await.unwrap().unwrap();
    assert_eq!((t.input, t.output), (30, 12));
}

#[tokio::test]
async fn tokens_legacy_message_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("opencode.db");
    let c = opencode_db::create(&db).await;
    let rows = [
        (
            "a",
            r#"{"role":"assistant","tokens":{"input":4,"output":2,"cache":{"read":1,"write":0}}}"#,
        ),
        ("b", r#"{"role":"user"}"#),
        (
            "c",
            r#"{"role":"assistant","tokens":{"input":6,"output":3,"cache":{"read":0,"write":9}}}"#,
        ),
    ];
    for (id, d) in rows {
        opencode_db::exec(
            &c,
            &format!("INSERT INTO message (id, session_id, time_created, time_updated, data) VALUES ('{id}', 's1', 0, 0, '{d}')"),
        )
        .await;
    }
    let t = opencode_tokens(&db, "s1").await.unwrap().unwrap();
    assert_eq!(
        t,
        Tokens {
            input: 10,
            output: 5,
            cache_read: 1,
            cache_write: 9
        }
    );
}

// Claude transcripts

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

#[tokio::test]
async fn tokens_read_launch_session() {
    use fleet_orchestrator::accounts::{launch_home, launch_session};
    use fleet_orchestrator::store::LaunchRow;

    let home = TempDir::new().unwrap();
    let proj = home.path().join("projects/-p");
    fs::create_dir_all(&proj).unwrap();
    fs::write(proj.join(format!("{SID}.jsonl")), line("m1", 1, 2, 3, 4)).unwrap();
    let launch = LaunchRow {
        id: "L-1".into(),
        run_id: 1,
        n: 1,
        window_id: None,
        block_id: None,
        started_at: None,
        ended_at: None,
        verdict: None,
        messages: 0,
        tokens: None,
        account: None,
        runtime: None,
        model: None,
        nudges: 0,
        nudged_at: None,
        nudge_sig: None,
        oc_base: None,
        plugin_seen_at: None,
        round: 0,
        claude_home: Some(home.path().display().to_string()),
        session_id: Some(SID.into()),
        host: None,
    };
    let default = std::path::Path::new("/nonexistent");
    let t = tokens::claude(launch_home(default, &launch), launch_session(&launch))
        .unwrap()
        .expect("tokens");
    assert_eq!((t.input, t.output), (1, 2));
    let plain = LaunchRow {
        claude_home: None,
        session_id: None,
        ..launch
    };
    assert_eq!(launch_home(default, &plain), default);
    assert_eq!(launch_session(&plain), "L-1");
}
