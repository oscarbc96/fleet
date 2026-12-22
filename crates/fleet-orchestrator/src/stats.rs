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
    /// `None` for launches without an account, and always when not grouped by account.
    #[serde(default)]
    pub account: Option<String>,
    /// Share of the account's cswap limit used now; grouped by account only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cswap_pct: Option<f64>,
}

/// Set each group's [`StatsGroup::cswap_pct`] from the account's reading.
pub fn add_cswap_pct(groups: &mut [StatsGroup], pcts: &BTreeMap<String, f64>) {
    for g in groups {
        g.cswap_pct = g.account.as_ref().and_then(|a| pcts.get(a)).copied();
    }
}

/// What `compute_by` groups on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum By {
    /// Runtime, persona and model.
    Model,
    /// Runtime, persona, model and account.
    Account,
}

impl By {
    pub fn from_account_flag(by_account: bool) -> By {
        if by_account { By::Account } else { By::Model }
    }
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
    compute_by(outcomes, By::Model)
}

/// [`compute`], with the account added to the key for [`By::Account`].
pub fn compute_by(outcomes: &[Outcome], by: By) -> Vec<StatsGroup> {
    type Key = (String, String, String, Option<String>);
    let mut groups: BTreeMap<Key, Vec<&Outcome>> = BTreeMap::new();
    for o in outcomes {
        let key = (
            o.runtime.clone().unwrap_or_default(),
            o.persona.clone().unwrap_or_default(),
            o.model.clone().unwrap_or_default(),
            o.account.clone().filter(|_| by == By::Account),
        );
        groups.entry(key).or_default().push(o);
    }
    groups
        .into_iter()
        .map(|((runtime, persona, model, account), os)| {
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
                account,
                cswap_pct: None,
            }
        })
        .collect()
}

pub const FOOTER: &str = "pass% = pass / (pass + fail + abandoned); unverified, relaunched and stopped launches are not graded";

/// Text form. The account column shows when some group has an account.
pub fn render(groups: &[StatsGroup]) -> String {
    let by = if groups.iter().any(|g| g.account.is_some()) {
        By::Account
    } else {
        By::Model
    };
    render_by(groups, by)
}

/// [`render`] for groups computed with `by`: [`By::Account`] always has the account column.
pub fn render_by(groups: &[StatsGroup], by: By) -> String {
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
    let aw = (by == By::Account).then(|| {
        groups
            .iter()
            .filter_map(|g| g.account.as_ref().map(String::len))
            .fold(7, usize::max)
    });
    let account_cell = |s: &str| aw.map_or_else(String::new, |w| format!("{s:<w$} "));
    let with_cswap = groups.iter().any(|g| g.cswap_pct.is_some());
    let cswap_cell = |s: &str| {
        if with_cswap {
            format!("{s:>5} ")
        } else {
            String::new()
        }
    };
    let mut out = format!(
        "{}{}{:<9} {:<10} {:<mw$} {:>3} {:>4} {:>4} {:>9} {:>10} {:>10} {:>7} {:>9} {:>10} {:>13} {:>13} {:>9}\n",
        account_cell("ACCOUNT"),
        cswap_cell("CSWAP"),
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
                "{}{}{:<9} {:<10} {:<mw$} {:>3} {:>4} {:>4} {:>9} {:>10} {:>10} {:>7} {:>9} {:>10.1} {:>13.1} {:>13.1} {:>9}\n",
                account_cell(&dash(g.account.as_deref().unwrap_or_default())),
                cswap_cell(&g.cswap_pct.map_or("-".to_owned(), |p| format!("{p:.0}%"))),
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
