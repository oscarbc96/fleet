//! `fleet stats`: how launches ended, grouped by runtime, persona and model.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::store::{Outcome, Verdict};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// `n` counts every outcome of the group, including ones with no verdict, so the verdict
/// columns can sum to less than `n`.
pub struct StatsGroup {
    pub runtime: String,
    pub persona: String,
    pub model: String,
    pub n: u32,
    pub pass: u32,
    pub fail: u32,
    pub abandoned: u32,
    pub relaunched: u32,
    pub unverified: u32,
    pub stopped: u32,
    /// Integer percent; `None` when nothing was graded.
    pub pass_rate: Option<u32>,
    pub median_min: f64,
    pub mean_launches: f64,
    pub mean_messages: f64,
    pub tokens: u64,
}

fn one_decimal(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

fn median(v: &mut [i64]) -> f64 {
    v.sort_unstable();
    match v.len() {
        0 => 0.0,
        n if n % 2 == 1 => v[n / 2] as f64,
        n => (v[n / 2 - 1] + v[n / 2]) as f64 / 2.0,
    }
}

/// Group outcomes by `(runtime, persona, model)`, sorted by that key.
pub fn compute(outcomes: &[Outcome]) -> Vec<StatsGroup> {
    let mut groups: BTreeMap<(String, String, String), Vec<&Outcome>> = BTreeMap::new();
    for o in outcomes {
        let key = (
            o.runtime.clone().unwrap_or_default(),
            o.persona.clone().unwrap_or_default(),
            o.model.clone().unwrap_or_default(),
        );
        groups.entry(key).or_default().push(o);
    }
    groups
        .into_iter()
        .map(|((runtime, persona, model), os)| {
            let count = |v: Verdict| os.iter().filter(|o| o.verdict == Some(v)).count() as u32;
            let (pass, fail, abandoned) = (
                count(Verdict::Pass),
                count(Verdict::Fail),
                count(Verdict::Abandoned),
            );
            let graded = pass + fail + abandoned;
            let n = os.len();
            let mut durations: Vec<i64> = os.iter().map(|o| o.duration_s).collect();
            let mean = |f: &dyn Fn(&Outcome) -> i64| {
                one_decimal(os.iter().map(|o| f(o)).sum::<i64>() as f64 / n as f64)
            };
            StatsGroup {
                runtime,
                persona,
                model,
                n: n as u32,
                pass,
                fail,
                abandoned,
                relaunched: count(Verdict::Relaunched),
                unverified: count(Verdict::Unverified),
                stopped: count(Verdict::Stopped),
                pass_rate: (graded > 0)
                    .then(|| (f64::from(pass) * 100.0 / f64::from(graded)).round() as u32),
                median_min: one_decimal(median(&mut durations) / 60.0),
                mean_launches: mean(&|o| o.launches),
                mean_messages: mean(&|o| o.messages),
                tokens: os
                    .iter()
                    .filter_map(|o| o.tokens)
                    .map(|t| t.input + t.output + t.cache_read + t.cache_write)
                    .sum(),
            }
        })
        .collect()
}

pub const FOOTER: &str = "pass% = pass / (pass + fail + abandoned); unverified, relaunched and stopped launches are not graded";

/// Text form.
pub fn render(groups: &[StatsGroup]) -> String {
    if groups.is_empty() {
        return "no outcomes yet\n".into();
    }
    let dash = |s: &str| {
        if s.is_empty() {
            "-".to_owned()
        } else {
            s.to_owned()
        }
    };
    let model_of = |g: &StatsGroup| {
        if g.model.is_empty() {
            "(persona default)".to_owned()
        } else {
            g.model.clone()
        }
    };
    let mw = groups
        .iter()
        .map(|g| model_of(g).len())
        .max()
        .unwrap_or(0)
        .max(18);
    let mut out = format!(
        "{:<9} {:<10} {:<mw$} {:>3} {:>4} {:>4} {:>9} {:>10} {:>10} {:>7} {:>9} {:>10} {:>13} {:>13} {:>9}\n",
        "RUNTIME",
        "PERSONA",
        "MODEL",
        "N",
        "PASS",
        "FAIL",
        "ABANDONED",
        "RELAUNCHED",
        "UNVERIFIED",
        "STOPPED",
        "PASS_RATE",
        "MEDIAN_MIN",
        "MEAN_LAUNCHES",
        "MEAN_MESSAGES",
        "TOKENS"
    );
    for g in groups {
        let model = model_of(g);
        let rate = g.pass_rate.map_or("-".to_owned(), |r| format!("{r}%"));
        out.push_str(
            format!(
                "{:<9} {:<10} {:<mw$} {:>3} {:>4} {:>4} {:>9} {:>10} {:>10} {:>7} {:>9} {:>10.1} {:>13.1} {:>13.1} {:>9}\n",
                dash(&g.runtime),
                dash(&g.persona),
                model,
                g.n,
                g.pass,
                g.fail,
                g.abandoned,
                g.relaunched,
                g.unverified,
                g.stopped,
                rate,
                g.median_min,
                g.mean_launches,
                g.mean_messages,
                g.tokens
            )
            .trim_end(),
        );
        out.push('\n');
    }
    out.push_str(FOOTER);
    out.push('\n');
    out
}
