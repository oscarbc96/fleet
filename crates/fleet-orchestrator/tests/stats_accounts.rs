//! `fleet stats` grouped by account.
use fleet_orchestrator::stats::{By, compute, compute_by, render, render_by};
use fleet_orchestrator::store::{Outcome, Tokens, Verdict};

fn outcome(account: Option<&str>, n: u64) -> Outcome {
    Outcome {
        account: account.map(Into::into),
        launch_id: format!("L-{n}"),
        run_id: None,
        ts: 0,
        project: "demo".into(),
        ticket: format!("T-{n}"),
        runtime: Some("claude".into()),
        persona: Some("coder".into()),
        model: Some("m".into()),
        effort: None,
        started: 0,
        closed: 60,
        duration_s: 60,
        final_state: "done".into(),
        verdict: Some(Verdict::Pass),
        launches: 1,
        messages: 0,
        note: None,
        tokens: Some(Tokens {
            input: n,
            output: n,
            cache_read: 0,
            cache_write: 0,
        }),
        source: None,
    }
}

#[test]
fn stats_group_by_account() {
    let outs = [
        outcome(Some("a"), 1),
        outcome(Some("b"), 10),
        outcome(Some("a"), 100),
        outcome(None, 1000),
    ];
    let g = compute_by(&outs, By::Account);
    let got: Vec<(Option<&str>, u32, u64)> = g
        .iter()
        .map(|g| (g.account.as_deref(), g.n, g.tokens))
        .collect();
    assert_eq!(
        got,
        [(None, 1, 2000), (Some("a"), 2, 202), (Some("b"), 1, 20)]
    );
    assert!(
        serde_json::to_string(&g[0])
            .unwrap()
            .contains(r#""account":null"#)
    );
    let text = render_by(&g, By::Account);
    let lines: Vec<&str> = text.lines().collect();
    let col = lines[0].find("ACCOUNT").expect("account column");
    let cells: Vec<&str> = lines[1..4]
        .iter()
        .map(|l| l[col..].split_whitespace().next().unwrap())
        .collect();
    assert_eq!(cells, ["-", "a", "b"]);
}

#[test]
fn account_column_shows_dashes_when_no_launch_has_an_account() {
    let g = compute_by(&[outcome(None, 1)], By::Account);
    let text = render_by(&g, By::Account);
    let lines: Vec<&str> = text.lines().collect();
    let col = lines[0].find("ACCOUNT").expect("account column");
    assert_eq!(lines[1][col..].split_whitespace().next(), Some("-"));
}

#[test]
fn stats_default_grouping_unchanged() {
    let outs = [outcome(Some("a"), 1), outcome(Some("b"), 10)];
    let g = compute(&outs);
    assert_eq!(g, compute_by(&outs, By::Model));
    assert_eq!(g.len(), 1);
    assert_eq!(
        (g[0].n, g[0].tokens, g[0].account.as_deref()),
        (2, 22, None)
    );
    assert!(!render(&g).contains("ACCOUNT"));
}
