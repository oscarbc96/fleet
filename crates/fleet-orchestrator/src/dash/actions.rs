//! Dashboard run keys: the action palette, `s` say, `r` relaunch, `x` close, `/` filter and
//! `tab` outcomes. Key handlers return the call to make so they test without a daemon; the
//! event loop runs the blocking RPCs off the loop.
use std::collections::BTreeMap;

use ratatui::Frame;
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};

use super::{Handled, Model, ReviewCall, ReviewInput, Row, SelKey, Target};
use crate::hosts::HostName;
use crate::ops::SayResult;
use crate::palette::{self, Action as PaletteAction, Target as PaletteTarget};
use crate::paths::Paths;
use crate::protocol::{
    CloseParams, FocusParams, FocusReply, OutcomeView, OutcomesParams, RelaunchParams, RunRef,
    SayParams, SpawnOverrides,
};
use crate::rpc::client::{Client, ClientError};
use crate::store::Verdict;

/// The key code a ctrl+p press is delivered as (a control character no text key sends).
pub const CTRL_P: KeyCode = KeyCode::Char('\u{10}');

/// The key code a ctrl+c press is delivered as: quit, whatever owns the keyboard.
pub const CTRL_C: KeyCode = KeyCode::Char('\u{3}');

/// The dashboard's key code for a key event: ctrl+p and ctrl+c become [`CTRL_P`] and
/// [`CTRL_C`].
pub fn key_code(k: &KeyEvent) -> KeyCode {
    match k.code {
        KeyCode::Char('p') if k.modifiers.contains(KeyModifiers::CONTROL) => CTRL_P,
        KeyCode::Char('c') if k.modifiers.contains(KeyModifiers::CONTROL) => CTRL_C,
        // other ctrl chords must not reach the plain letter keys
        KeyCode::Char(_) if k.modifiers.contains(KeyModifiers::CONTROL) => KeyCode::Null,
        c => c,
    }
}

/// The verdicts the `x` picker offers, in order.
pub const VERDICTS: [Verdict; 4] = [
    Verdict::Pass,
    Verdict::Fail,
    Verdict::Abandoned,
    Verdict::Unverified,
];

/// A daemon call a run key asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunCall {
    Say {
        run: RunRef,
        text: String,
    },
    /// `replace`: the run is live, so the relaunch replaces its worker.
    Relaunch {
        run: RunRef,
        replace: bool,
    },
    Close {
        run: RunRef,
        verdict: Verdict,
    },
    /// Drain or undrain a worker host.
    Drain {
        name: String,
        on: bool,
    },
    /// Handled by the loop with the terminal or its own RPC.
    Peek,
    Focus,
}

impl RunCall {
    /// Footer prefix of an error.
    pub fn label(&self) -> &'static str {
        match self {
            RunCall::Say { .. } => "say",
            RunCall::Relaunch { .. } => "relaunch",
            RunCall::Close { .. } => "close",
            RunCall::Peek => "peek",
            RunCall::Focus => "focus",
            RunCall::Drain { on: true, .. } => "drain",
            RunCall::Drain { on: false, .. } => "undrain",
        }
    }
}

/// Result of offering a key to the dash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Keyed {
    /// Not ours: fall through to the movement keys.
    No,
    /// Consumed, nothing to send.
    Yes,
    Review(ReviewCall),
    Run(RunCall),
    /// The outcomes view was switched on (true: fetch) or off.
    Outcomes(bool),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PaletteState {
    pub filter: String,
    pub sel: usize,
    /// The row the palette opened on; actions keep acting on it across resyncs.
    pub key: Option<SelKey>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SayPrompt {
    pub run: RunRef,
    pub text: String,
}

/// The Hosts view (`H`): the highlighted host and the drain waiting for y or n (host name,
/// true to drain).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HostsUi {
    pub sel: usize,
    pub confirm: Option<(String, bool)>,
}

/// Modal state of the run keys.
#[derive(Debug, Clone, Default)]
pub struct Ui {
    pub palette: Option<PaletteState>,
    pub say: Option<SayPrompt>,
    /// `r` waiting for y or n: the run and whether it is live (replace its worker).
    pub confirm: Option<(RunRef, bool)>,
    /// One-line result of the last run call (or its error), cleared by the next key.
    pub flash: Option<String>,
    /// The Rex call in flight (`jump` or `peek`), shown in the footer until it answers.
    pub waiting: Option<&'static str>,
    /// The worker host that call is about, for a placed run; else it is Rex.
    pub waiting_on: Option<String>,
    /// `x` waiting for a verdict: the run and the highlighted verdict.
    pub verdict: Option<(RunRef, usize)>,
    /// `/` is being typed.
    pub filtering: bool,
    /// Substring rows are narrowed to (ticket or project); empty shows all.
    pub filter: String,
    /// `tab` view: outcomes and stats instead of the sections.
    pub outcomes: bool,
    /// `H` view: the worker hosts instead of the sections.
    pub hosts: Option<HostsUi>,
}

impl Ui {
    /// True while a text prompt or picker owns the keyboard.
    pub fn modal(&self) -> bool {
        self.palette.is_some()
            || self.say.is_some()
            || self.confirm.is_some()
            || self.verdict.is_some()
            || self.filtering
    }
}

/// The run the selection points at (a real run row, not a review item or the FYI line).
pub fn run_ref(model: &Model, sel: usize) -> Option<RunRef> {
    match model.target(sel)? {
        Target::Row(r) if r.review.is_none() && r.run_id != 0 => Some(row_ref(r)),
        _ => None,
    }
}

pub(super) fn row_ref(r: &Row) -> RunRef {
    RunRef {
        project: r.project.clone(),
        ticket: r.ticket.clone(),
        kind: r.kind,
    }
}

fn palette_target(model: &Model, sel: usize) -> PaletteTarget {
    match model.target(sel) {
        Some(Target::Row(r)) if r.review.is_some() => PaletteTarget::ReviewItem,
        Some(Target::Row(r)) if r.run_id != 0 => PaletteTarget::Run,
        _ => PaletteTarget::None,
    }
}

/// The palette list for the selected row, narrowed to `filter` (case-insensitive, on id or title).
pub fn palette_items(model: &Model, sel: usize, filter: &str) -> Vec<&'static PaletteAction> {
    let f = filter.to_lowercase();
    palette::valid_for(palette_target(model, sel))
        .into_iter()
        // actions that need no row do nothing on the dashboard itself
        .filter(|a| a.target != PaletteTarget::None)
        .filter(|a| {
            f.is_empty() || a.id.to_lowercase().contains(&f) || a.title.to_lowercase().contains(&f)
        })
        .collect()
}

/// Rows of `model` whose ticket or project contains `filter`; empty keeps everything.
/// Selection indexes the filtered model.
impl Model {
    pub fn filtered(&self, filter: &str) -> Model {
        if filter.is_empty() {
            return self.clone();
        }
        let f = filter.to_lowercase();
        let keep =
            |r: &Row| r.ticket.to_lowercase().contains(&f) || r.project.to_lowercase().contains(&f);
        let mut m = self.clone();
        m.needs_you.retain(keep);
        m.running.retain(keep);
        m.queue.retain(keep);
        m.fyi = 0;
        m
    }
}

/// All dash keys beyond movement. `model` is the filtered view `sel` indexes.
pub fn handle_key(
    model: &Model,
    sel: usize,
    code: KeyCode,
    ui: &mut Ui,
    review: &mut ReviewInput,
    open: &dyn Fn(&str) -> bool,
) -> Keyed {
    if code == CTRL_C {
        return Keyed::No;
    }
    // the review note prompt owns the keyboard
    if review.prompt.is_some() {
        return keyed(super::handle_review_key(model, sel, code, review, open));
    }
    if ui.outcomes {
        return match code {
            KeyCode::Tab | KeyCode::Esc => {
                ui.outcomes = false;
                Keyed::Outcomes(false)
            }
            KeyCode::Char('q') => Keyed::No,
            _ => Keyed::Yes,
        };
    }
    if let Some(h) = ui.hosts.as_mut() {
        h.sel = h.sel.min(model.workers.len().saturating_sub(1));
        if let Some((name, on)) = h.confirm.take() {
            return match code {
                KeyCode::Char('y' | 'Y') => Keyed::Run(RunCall::Drain { name, on }),
                _ => Keyed::Yes,
            };
        }
        match code {
            KeyCode::Esc | KeyCode::Char('H') => ui.hosts = None,
            KeyCode::Up | KeyCode::Char('k') => h.sel = h.sel.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') => {
                h.sel = (h.sel + 1).min(model.workers.len().saturating_sub(1));
            }
            KeyCode::Char('d') => {
                h.confirm = model
                    .workers
                    .get(h.sel)
                    .map(|w| (w.name.clone(), !w.draining));
            }
            KeyCode::Char('q') => return Keyed::No,
            _ => {}
        }
        return Keyed::Yes;
    }
    if ui.filtering {
        match code {
            KeyCode::Esc => {
                ui.filter.clear();
                ui.filtering = false;
            }
            KeyCode::Enter => ui.filtering = false,
            KeyCode::Backspace => {
                ui.filter.pop();
            }
            KeyCode::Char(c) if !c.is_control() => ui.filter.push(c),
            _ => {}
        }
        return Keyed::Yes;
    }
    if let Some(p) = ui.palette.as_mut() {
        // the row the palette opened on, wherever it sits now
        let Some(psel) = palette_sel(model, sel, p) else {
            ui.palette = None;
            return Keyed::Yes;
        };
        let n = palette_items(model, psel, &p.filter).len();
        match code {
            KeyCode::Esc => ui.palette = None,
            KeyCode::Up => p.sel = p.sel.saturating_sub(1),
            KeyCode::Down => p.sel = (p.sel + 1).min(n.saturating_sub(1)),
            KeyCode::Backspace => {
                p.filter.pop();
                p.sel = 0;
            }
            KeyCode::Char(c) if !c.is_control() => {
                p.filter.push(c);
                p.sel = 0;
            }
            KeyCode::Enter => {
                let items = palette_items(model, psel, &p.filter);
                let chosen = items.get(p.sel).map(|a| a.id);
                ui.palette = None;
                return match chosen {
                    Some(id) => run_action(id, model, psel, ui, review, open),
                    None => Keyed::Yes,
                };
            }
            _ => {}
        }
        return Keyed::Yes;
    }
    if let Some(s) = ui.say.as_mut() {
        match code {
            KeyCode::Esc => ui.say = None,
            KeyCode::Enter => {
                let text = s.text.trim().to_string();
                // an empty message is not sent: keep the prompt
                if !text.is_empty() {
                    let run = s.run.clone();
                    ui.say = None;
                    return Keyed::Run(RunCall::Say { run, text });
                }
            }
            KeyCode::Backspace => {
                s.text.pop();
            }
            KeyCode::Char(c) if !c.is_control() => s.text.push(c),
            _ => {}
        }
        return Keyed::Yes;
    }
    if let Some((run, replace)) = ui.confirm.take() {
        return match code {
            KeyCode::Char('y' | 'Y') => Keyed::Run(RunCall::Relaunch { run, replace }),
            _ => Keyed::Yes,
        };
    }
    if let Some((run, i)) = ui.verdict.as_mut() {
        let pick = match code {
            KeyCode::Char('p') => Some(0),
            KeyCode::Char('f') => Some(1),
            KeyCode::Char('a') => Some(2),
            KeyCode::Char('u') => Some(3),
            KeyCode::Enter => Some(*i),
            KeyCode::Up | KeyCode::Char('k') => {
                *i = i.saturating_sub(1);
                None
            }
            KeyCode::Down | KeyCode::Char('j') => {
                *i = (*i + 1).min(VERDICTS.len() - 1);
                None
            }
            KeyCode::Esc => {
                ui.verdict = None;
                return Keyed::Yes;
            }
            _ => None,
        };
        if let Some(n) = pick {
            let run = run.clone();
            ui.verdict = None;
            return Keyed::Run(RunCall::Close {
                run,
                verdict: VERDICTS[n],
            });
        }
        return Keyed::Yes;
    }

    // no modal open: the review keys first (they only act on review rows), then ours
    match super::handle_review_key(model, sel, code, review, open) {
        Handled::No => {}
        h => return keyed(h),
    }
    match code {
        KeyCode::Enter => enter(model, sel, ui, open),
        KeyCode::Char(':') | CTRL_P => {
            ui.palette = Some(PaletteState {
                key: model.sel_key(sel),
                ..PaletteState::default()
            });
            Keyed::Yes
        }
        KeyCode::Char('s') => open_say(model, sel, ui),
        KeyCode::Char('r') => open_confirm(model, sel, ui),
        KeyCode::Char('x') => open_verdict(model, sel, ui),
        KeyCode::Char('/') => {
            ui.filtering = true;
            Keyed::Yes
        }
        KeyCode::Esc if !ui.filter.is_empty() => {
            ui.filter.clear();
            Keyed::Yes
        }
        KeyCode::Char('H') if !model.workers.is_empty() => {
            ui.hosts = Some(HostsUi::default());
            Keyed::Yes
        }
        KeyCode::Tab => {
            ui.outcomes = true;
            Keyed::Outcomes(true)
        }
        _ => Keyed::No,
    }
}

/// `enter`: open a review item's URL, or say why there is nothing to jump to. A run with a
/// tab falls through to the focus action.
fn enter(model: &Model, sel: usize, ui: &mut Ui, open: &dyn Fn(&str) -> bool) -> Keyed {
    let Some(Target::Row(row)) = model.target(sel) else {
        return Keyed::No;
    };
    match &row.review {
        Some(rv) if !rv.url.is_empty() => {
            open(&rv.url);
        }
        Some(_) => ui.flash = Some("review item: o open, d done, S seen, c changes".into()),
        None if row.host_line => {
            ui.flash = Some("a host line has no tab: H shows the hosts".into())
        }
        None if row.window_id.is_none() && row.placed_on.is_none() => {
            ui.flash = Some("no tab for this run".into())
        }
        None => return Keyed::No,
    }
    Keyed::Yes
}

/// The index the palette's row has in `model`; `None` when it is gone.
pub fn palette_sel(model: &Model, sel: usize, p: &PaletteState) -> Option<usize> {
    match &p.key {
        Some(k) => model.index_of(k),
        None => Some(sel),
    }
}

/// Footer text of a finished run call: its reply, or `<label>: <error>`.
pub fn call_footer(label: &str, res: &Result<Option<String>, String>) -> Option<String> {
    match res {
        Ok(Some(m)) => Some(format!("{label}: {m}")),
        Ok(None) => None,
        Err(e) => Some(format!("{label}: {e}")),
    }
}

fn keyed(h: Handled) -> Keyed {
    match h {
        Handled::No => Keyed::No,
        Handled::Yes => Keyed::Yes,
        Handled::Set(c) => Keyed::Review(c),
    }
}

fn open_say(model: &Model, sel: usize, ui: &mut Ui) -> Keyed {
    match run_ref(model, sel) {
        Some(run) => {
            ui.say = Some(SayPrompt {
                run,
                text: String::new(),
            });
            Keyed::Yes
        }
        None => Keyed::No,
    }
}

fn open_confirm(model: &Model, sel: usize, ui: &mut Ui) -> Keyed {
    match run_ref(model, sel) {
        Some(run) => {
            let live = matches!(
                model.selected(sel).map(|r| r.state.as_str()),
                Some("running" | "blocked" | "review")
            );
            ui.confirm = Some((run, live));
            Keyed::Yes
        }
        None => Keyed::No,
    }
}

fn open_verdict(model: &Model, sel: usize, ui: &mut Ui) -> Keyed {
    match run_ref(model, sel) {
        Some(run) => {
            ui.verdict = Some((run, 0));
            Keyed::Yes
        }
        None => Keyed::No,
    }
}

/// Run the palette action `id` on the selection.
fn run_action(
    id: &str,
    model: &Model,
    sel: usize,
    ui: &mut Ui,
    review: &mut ReviewInput,
    open: &dyn Fn(&str) -> bool,
) -> Keyed {
    let review_ref = || match model.target(sel) {
        Some(Target::Row(Row {
            review: Some(rv), ..
        })) => Some(rv.id),
        _ => None,
    };
    match id {
        "focus" => match enter(model, sel, ui, open) {
            Keyed::No => Keyed::Run(RunCall::Focus),
            k => k,
        },
        "peek" => Keyed::Run(RunCall::Peek),
        "say" => open_say(model, sel, ui),
        "relaunch" => open_confirm(model, sel, ui),
        "close" => open_verdict(model, sel, ui),
        "review-done" | "review-changes" | "review-open" => {
            if review_ref().is_none() {
                return Keyed::Yes;
            }
            let code = match id {
                "review-done" => KeyCode::Char('d'),
                "review-changes" => KeyCode::Char('c'),
                _ => KeyCode::Char('o'),
            };
            keyed(super::handle_review_key(model, sel, code, review, open))
        }
        // already on the dashboard
        _ => Keyed::Yes,
    }
}

/// Run a blocking RPC for `call` (off the event loop). Returns the line to show in the
/// footer. Peek and focus are not RPCs.
pub fn run_run_call(paths: &Paths, call: &RunCall) -> Result<Option<String>, String> {
    let mut c = Client::connect(paths)
        .map_err(|e| e.to_string())?
        .with_timeout(std::time::Duration::from_secs(60));
    let r = match call {
        RunCall::Say { run, text } => c
            .call::<_, SayResult>(
                "say",
                &SayParams {
                    run: run.clone(),
                    text: text.clone(),
                },
            )
            .map(|r| Some(r.message)),
        RunCall::Relaunch { run, replace } => c
            .call::<_, serde_json::Value>(
                "relaunch",
                &RelaunchParams {
                    run: run.clone(),
                    replace: *replace,
                    if_open: false,
                    overrides: SpawnOverrides::default(),
                    force: false,
                    host: None,
                },
            )
            .map(|out| {
                Some(match out["queued"].as_str() {
                    Some(why) => format!(
                        "queued {}: waiting: {}",
                        run.ticket,
                        why.strip_prefix("waiting: ").unwrap_or(why)
                    ),
                    None if out["launching"] == true => {
                        format!("launching {}, see fleet peek/ls", run.ticket)
                    }
                    None => format!("relaunched {}", run.ticket),
                })
            }),
        RunCall::Close { run, verdict } => c
            .call::<_, serde_json::Value>(
                "close",
                &CloseParams {
                    run: run.clone(),
                    verdict: *verdict,
                    note: None,
                },
            )
            .map(|v| {
                v["tab_open"]
                    .as_str()
                    .map(|t| format!("closed, but its tab could not be closed: {t}"))
            }),
        RunCall::Drain { name, on } => c
            .call::<_, serde_json::Value>(
                if *on { "hosts.drain" } else { "hosts.undrain" },
                &HostName { name: name.clone() },
            )
            .map(|_| Some(name.clone())),
        RunCall::Peek | RunCall::Focus => return Ok(None),
    };
    r.map_err(rpc_message)
}

fn rpc_message(e: ClientError) -> String {
    match e {
        ClientError::Rpc(e) => e.message,
        e => e.to_string(),
    }
}

/// `enter` on a placed run: ask fleetd to select the tab on its host (blocking: call it off
/// the event loop). Returns the footer line.
pub(super) fn placed_jump(paths: &Paths, run: RunRef) -> Option<String> {
    match placed_call::<_, FocusReply>(paths, "focus", &FocusParams { run }) {
        Ok(r) => r.line(),
        Err(e) => Some(format!("focus: {e}")),
    }
}

/// One RPC about a placed run; fleetd bounds its own wait for the host.
pub(super) fn placed_call<P: serde::Serialize, R: serde::de::DeserializeOwned>(
    paths: &Paths,
    method: &str,
    params: &P,
) -> Result<R, String> {
    Client::connect(paths)
        .map_err(|e| e.to_string())?
        .with_timeout(std::time::Duration::from_secs(20))
        .call(method, params)
        .map_err(rpc_message)
}

/// Fetch the newest outcomes (blocking: call it off the event loop).
pub fn fetch_outcomes(paths: &Paths, project: Option<&str>) -> Result<Vec<OutcomeView>, String> {
    let mut c = Client::connect(paths).map_err(|e| e.to_string())?;
    c.call::<_, Vec<OutcomeView>>(
        "outcomes",
        &OutcomesParams {
            project: project.map(Into::into),
            limit: 200,
        },
    )
    .map_err(|e| e.to_string())
}

/// Count by verdict and the median duration over a list of outcomes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutcomeStats {
    pub total: usize,
    /// Verdict name (`none` when unset) to count.
    pub by_verdict: BTreeMap<String, usize>,
    /// Median duration in seconds (mean of the two middle values for an even count).
    pub median_s: i64,
}

pub fn outcome_stats(list: &[OutcomeView]) -> OutcomeStats {
    let mut s = OutcomeStats {
        total: list.len(),
        ..OutcomeStats::default()
    };
    for o in list {
        let v = o.verdict.map_or("none", Verdict::as_str);
        *s.by_verdict.entry(v.to_string()).or_default() += 1;
    }
    let mut d: Vec<i64> = list.iter().map(|o| o.duration_s).collect();
    d.sort_unstable();
    s.median_s = match d.len() {
        0 => 0,
        n if n % 2 == 1 => d[n / 2],
        n => (d[n / 2 - 1] + d[n / 2]) / 2,
    };
    s
}

fn dur(s: i64) -> String {
    match s {
        ..60 => format!("{s}s"),
        60..3600 => format!("{}m", s / 60),
        _ => format!("{}h{:02}m", s / 3600, s % 3600 / 60),
    }
}

/// The outcomes and stats view (the `tab` screen).
pub fn render_outcomes(frame: &mut Frame, list: &[OutcomeView], err: Option<&str>) {
    if let Some(e) = err {
        let lines = vec![
            Line::from(Span::styled(
                "OUTCOMES",
                Style::default().add_modifier(Modifier::BOLD),
            )),
            Line::from(Span::styled(
                format!("  outcomes: {e}"),
                Style::default().fg(Color::Red),
            )),
            Line::from(Span::styled(
                "tab back  q quit",
                Style::default().fg(Color::DarkGray),
            )),
        ];
        frame.render_widget(Paragraph::new(lines), frame.area());
        return;
    }
    let st = outcome_stats(list);
    let counts: Vec<String> = st
        .by_verdict
        .iter()
        .map(|(k, n)| format!("{k} {n}"))
        .collect();
    let mut lines = vec![
        Line::from(Span::styled(
            format!("OUTCOMES ({})", st.total),
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from(format!(
            "  {}  median {}",
            if counts.is_empty() {
                "none".to_string()
            } else {
                counts.join("  ")
            },
            dur(st.median_s)
        )),
    ];
    for o in list {
        lines.push(Line::from(format!(
            "  {} {} {} {} {} {}",
            o.project,
            o.ticket,
            o.persona.as_deref().unwrap_or("-"),
            o.model.as_deref().unwrap_or("-"),
            o.verdict.map_or("-", Verdict::as_str),
            dur(o.duration_s)
        )));
    }
    lines.push(Line::from(""));
    lines.push(Line::from(Span::styled(
        "tab back  q quit",
        Style::default().fg(Color::DarkGray),
    )));
    frame.render_widget(Paragraph::new(lines), frame.area());
}

/// The `H` screen: one line per worker host.
pub fn render_hosts(frame: &mut Frame, model: &Model, ui: &HostsUi) {
    // text a host sent
    let clean = |s: &str| s.chars().filter(|c| !c.is_control()).collect::<String>();
    let dash = || "-".to_owned();
    let mut rows =
        vec![["NAME", "STATE", "RUNS", "FREE", "OP", "VERSION", "BEAT"].map(str::to_owned)];
    for h in &model.workers {
        let draining = if h.draining { " (draining)" } else { "" };
        rows.push([
            h.name.clone(),
            format!("{}{draining}", h.state),
            format!("{}/{}", h.runs, h.max_runs),
            h.free_gb.map_or_else(dash, |g| format!("{g:.1}G")),
            h.op.clone().unwrap_or_else(dash),
            h.version.as_deref().map_or_else(dash, clean),
            h.last_beat_age_s.map_or_else(dash, |s| format!("{s}s")),
        ]);
    }
    let width = |i: usize| rows.iter().map(|r| r[i].chars().count()).max().unwrap_or(0);
    let widths: [usize; 7] = std::array::from_fn(width);
    let sel = ui.sel.min(model.workers.len().saturating_sub(1));
    let mut lines = vec![Line::from(Span::styled(
        format!("HOSTS ({})", model.workers.len()),
        Style::default().add_modifier(Modifier::BOLD),
    ))];
    for (i, r) in rows.iter().enumerate() {
        let text: String = r
            .iter()
            .zip(widths)
            .map(|(c, w)| format!("{c:<w$}  "))
            .collect();
        // line 0 is the column header
        let selected = i == sel + 1;
        let style = if selected {
            Style::default().add_modifier(Modifier::REVERSED)
        } else {
            Style::default()
        };
        let mark = if selected { ">" } else { " " };
        lines.push(Line::from(Span::styled(
            format!("{mark} {}", text.trim_end()),
            style,
        )));
    }
    let area = frame.area();
    let [list, help, _footer] = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(area);
    let scroll = (sel + 3).saturating_sub(list.height.into());
    frame.render_widget(
        Paragraph::new(lines).scroll((u16::try_from(scroll).unwrap_or(u16::MAX), 0)),
        list,
    );
    let hint = model
        .notice
        .as_deref()
        .or_else(|| model.down.then_some("fleetd down (retrying every 2s)"))
        .unwrap_or("up/down select  d drain/undrain  H back  q quit");
    frame.render_widget(
        Paragraph::new(Span::styled(hint, Style::default().fg(Color::DarkGray))),
        help,
    );
}

/// Overlays of the modal state: palette list, prompts and the filter line.
pub fn render_ui(frame: &mut Frame, model: &Model, sel: usize, ui: &Ui) {
    let area = frame.area();
    let bottom = |n: u16| Rect::new(area.x, area.bottom().saturating_sub(n), area.width, 1);
    if let Some(p) = &ui.palette {
        let at = palette_sel(model, sel, p).unwrap_or(sel);
        let items = palette_items(model, at, &p.filter);
        let h = (items.len() as u16 + 2).min(area.height);
        let r = Rect::new(area.x, area.bottom().saturating_sub(h), area.width, h);
        let mut lines: Vec<Line> = items
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let style = if i == p.sel {
                    Style::default().add_modifier(Modifier::REVERSED)
                } else {
                    Style::default()
                };
                Line::from(Span::styled(format!("  {}", a.title), style))
            })
            .collect();
        let row = model
            .selected(at)
            .map_or_else(String::new, |r| format!("{}: ", r.ticket));
        lines.push(Line::from(format!(
            ": {}_  ({row}type to filter, enter run, esc close)",
            p.filter
        )));
        frame.render_widget(Clear, r);
        frame.render_widget(Paragraph::new(lines), r);
        return;
    }
    let text = if let Some(s) = &ui.say {
        format!(
            "say {}: {}_  (enter send, esc cancel)",
            s.run.ticket, s.text
        )
    } else if let Some((r, live)) = &ui.confirm {
        if *live {
            format!("relaunch {}? replaces the live worker (y/n)", r.ticket)
        } else {
            format!("relaunch {}? (y/n)", r.ticket)
        }
    } else if let Some((r, i)) = &ui.verdict {
        let opts: Vec<String> = VERDICTS
            .iter()
            .enumerate()
            .map(|(n, v)| {
                if n == *i {
                    format!("[{}]", v.as_str())
                } else {
                    v.as_str().to_string()
                }
            })
            .collect();
        format!(
            "close {} with verdict: {}  (p f a u or enter, esc cancel)",
            r.ticket,
            opts.join(" ")
        )
    } else if let Some((name, on)) = ui.hosts.as_ref().and_then(|h| h.confirm.as_ref()) {
        let verb = if *on { "drain" } else { "undrain" };
        format!("{verb} {name}? (y/n)")
    } else if ui.filtering {
        format!("/{}_  (enter keep, esc clear)", ui.filter)
    } else if let Some(w) = ui.waiting {
        format!(
            "{w}: waiting for {}",
            ui.waiting_on.as_deref().unwrap_or("rex")
        )
    } else if let Some(f) = &ui.flash {
        f.clone()
    } else if !ui.filter.is_empty() {
        format!("filter: {}  (/ to change)", ui.filter)
    } else {
        return;
    };
    let r = bottom(1);
    frame.render_widget(Clear, r);
    frame.render_widget(Paragraph::new(text), r);
}
