use fleet_orchestrator::redact::redact;

#[test]
fn redacts_secret_shapes() {
    let caps = "ABCDEFGHIJKLMNOP";
    let cases = [
        format!("ASIA{caps}"),
        format!("AKIA{caps}"),
        format!("ghp_{}", "a1".repeat(10)),
        format!("github_pat_{}", "Ab_".repeat(7)),
        format!("sk-{}", "x".repeat(16)),
        "xoxb-12345678".to_string(),
    ];
    for c in cases {
        assert_eq!(redact(&format!("key {c} end")), "key [redacted] end", "{c}");
    }
    let block = "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\ndef\n-----END OPENSSH PRIVATE KEY-----";
    assert_eq!(
        redact(&format!("before\n{block}\nafter")),
        "before\n[redacted]\nafter"
    );
    assert_eq!(redact("hello world"), "hello world");
    assert_eq!(
        redact("task-management-system-config"),
        "task-management-system-config"
    );
}
