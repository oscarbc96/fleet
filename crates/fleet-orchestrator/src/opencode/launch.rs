//! The first message of an opencode launch. The TUI runs a `--prompt` before it has loaded its
//! agents and models, so fleet types the message instead, once the composer shows the persona,
//! model and effort of the launch, and then checks what the session recorded.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ::turso::{Builder, Value};
use serde_json::Value as Json;
use tokio::time::Instant;

use super::DbCopy;
use crate::config::Config;
use crate::rex::{ProcState, RexError};
use crate::spawn::SpawnCtx;
use crate::state::RunState;
use crate::store::{LaunchRow, RunRow};
use crate::{Error, Result};

/// The operator's `relaunch` waits 60 s for its answer: both limits together stay below that.
const READY_MAX: Duration = Duration::from_secs(45);
const STORED_MAX: Duration = Duration::from_secs(10);
/// The hub waits for a launch on a host too (`link::exec`).
pub(crate) const LONGEST_WAIT: Duration = READY_MAX.saturating_add(STORED_MAX);
/// How long a new message may sit beside other values before they count as final.
const SETTLE: Duration = Duration::from_secs(1);

/// Written by the plugin: how opencode names the launch's model.
const READY_FILE: &str = "oc-ready.json";

/// The persona, model and effort of an opencode session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Choice {
    pub persona: String,
    /// `<provider>/<model>`.
    pub model: String,
    pub effort: Option<String>,
}

impl std::fmt::Display for Choice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "persona `{}`, model `{}`, ", self.persona, self.model)?;
        match &self.effort {
            Some(e) => write!(f, "effort `{e}`"),
            None => write!(f, "effort none"),
        }
    }
}

impl Choice {
    /// `stored` is what this launch asked for. An effort nobody asked for is opencode's default.
    fn accepts(&self, stored: &Choice) -> bool {
        self.persona == stored.persona
            && self.model == stored.model
            && (self.effort.is_none() || self.effort == stored.effort)
    }
}

/// What a session has in the run's db.
#[derive(Debug, Default)]
pub(crate) struct Stored {
    /// `None` before the first message: opencode writes the session row with it.
    pub choice: Option<Choice>,
    pub user_messages: i64,
}

/// Read the session's row and count its user messages, from a copy of the db.
pub(crate) async fn stored(db: &Path, session: &str) -> Result<Stored> {
    if !db.is_file() {
        return Ok(Stored::default());
    }
    let copy = DbCopy::of(db)?;
    let database = Builder::new_local(&copy.db.to_string_lossy())
        .build()
        .await?;
    let conn = database.connect()?;
    let id = || ::turso::params_from_iter(vec![Value::Text(session.into())]);
    let mut out = Stored::default();
    // a table this db does not have yet reads as empty
    if let Ok(mut rows) = conn
        .query("SELECT agent, model FROM session_v2 WHERE id = ?1", id())
        .await
        && let Some(row) = rows.next().await?
        && let (Value::Text(agent), Value::Text(model)) = (row.get_value(0)?, row.get_value(1)?)
        && let Ok(m) = serde_json::from_str::<Json>(&model)
    {
        let s = |k: &str| m.get(k).and_then(Json::as_str);
        out.choice = Some(Choice {
            persona: agent,
            model: match (s("providerID"), s("id").unwrap_or_default()) {
                (Some(provider), id) => format!("{provider}/{id}"),
                (None, id) => id.to_owned(),
            },
            effort: s("variant").map(str::to_owned),
        });
    }
    if let Ok(mut rows) = conn
        .query(
            "SELECT count(*) FROM session_message WHERE session_id = ?1 AND type = 'user'",
            id(),
        )
        .await
        && let Some(row) = rows.next().await?
        && let Value::Integer(n) = row.get_value(0)?
    {
        out.user_messages = n;
    }
    Ok(out)
}

/// What [`super::driver::prepare`] leaves for [`send`].
pub(crate) struct First {
    pub text: String,
    pub choice: Choice,
    pub oc_session: String,
    /// User messages the session already had: only a new one proves that `text` arrived.
    pub before: i64,
    /// Where the choice is recorded once the session has it, and what is written there.
    pub record: (PathBuf, String),
}

/// True for a launch whose first message was never confirmed: fleetd stopped in between, and
/// the worker sits at an empty composer.
pub(crate) fn unstarted(launch: &LaunchRow) -> bool {
    launch.runtime.as_deref() == Some("opencode") && launch.round == 0
}

pub(crate) const UNSTARTED: &str = "fleet stopped before opencode got its first message";

/// The composer's last line, without its border: `Coder auto · Model A Fake · high`.
fn footer(screen: &str) -> Option<&str> {
    screen
        .lines()
        .filter_map(|l| l.trim_start().strip_prefix('┃'))
        // a sidebar may follow on the same line
        .map(|l| l.trim().split("   ").next().unwrap_or_default().trim_end())
        .rfind(|l| !l.is_empty())
}

/// Is the composer, the last bordered block of the screen, clearly without text? Its last line
/// is the footer; an unknown layout reads as not empty.
fn composer_is_empty(screen: &str) -> bool {
    let rows: Vec<Option<&str>> = screen
        .lines()
        .map(|l| l.trim_start().strip_prefix('┃'))
        .collect();
    let Some(end) = rows.iter().rposition(Option::is_some) else {
        return false;
    };
    let start = rows[..end].iter().rposition(Option::is_none);
    let mut block: Vec<&str> = rows[start.map_or(0, |i| i + 1)..=end]
        .iter()
        .flatten()
        .copied()
        .collect();
    let is_footer = |l: &str| l.contains(" · ");
    if !block.pop().is_some_and(is_footer) || block.is_empty() {
        return false;
    }
    block.iter().all(|l| {
        let text = l.trim_start();
        // far to the right it is the sidebar, on the same line
        let column = l.chars().count() - text.chars().count();
        text.is_empty() || column >= 40 || text.starts_with("Ask anything...")
    })
}

/// Is opencode at its plain composer, without text and with nothing drawn over it? Every dialog
/// and menu takes the cursor or hides it, so it must stand where the composer's text begins.
/// `cursor`: row and column from 1. `screen` starts at the first row of the terminal.
pub(crate) fn at_empty_composer(screen: &str, cursor: Option<(usize, usize)>) -> bool {
    let Some((row, col)) = cursor.filter(|_| composer_is_empty(screen)) else {
        return false;
    };
    let rows: Vec<&str> = screen.lines().collect();
    let border = |l: &&str| l.trim_start().starts_with('┃');
    let Some(end) = rows.iter().rposition(border) else {
        return false;
    };
    let start = rows[..end]
        .iter()
        .rposition(|l| !border(l))
        .map_or(0, |i| i + 1);
    // one empty row above the text, two empty columns before it
    let left = rows[start].chars().take_while(|c| *c != '┃').count();
    (row, col) == (start + 2, left + 4)
}

/// Does the footer show this persona, model name and effort? opencode cuts a long line with
/// `…`: what is cut off is left to the check of the stored values.
fn footer_shows(footer: &str, persona: &str, name: &str, effort: Option<&str>) -> bool {
    let Some((who, what)) = footer.split_once(" · ") else {
        return false;
    };
    let who = who.strip_suffix(" auto").unwrap_or(who);
    if who.to_lowercase() != persona.to_lowercase() {
        return false;
    }
    if let Some((shown, _)) = what.split_once('…') {
        return !shown.is_empty() && (name.starts_with(shown) || shown.starts_with(name));
    }
    // the provider's name follows the model's
    what.strip_prefix(name)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
        && effort.is_none_or(|e| what.rsplit_once(" · ").is_some_and(|(_, shown)| shown == e))
}

/// The plugin's file, when it is of this launch.
fn ready_file(run_dir: &Path, launch: &str) -> Option<Json> {
    let text = std::fs::read_to_string(run_dir.join(READY_FILE)).ok()?;
    let v: Json = serde_json::from_str(&text).ok()?;
    (v.get("launch")?.as_str()? == launch).then_some(v)
}

fn pause(ctx: &SpawnCtx) -> Duration {
    (ctx.trust_poll / 4).max(Duration::from_millis(10))
}

/// Fails when nobody waits for this launch any more, or its process is gone.
async fn still_launching(ctx: &SpawnCtx, run: &RunRow, session: &str, block: &str) -> Result<()> {
    let state = ctx.store.get_run(run.id).await?.state;
    if state != RunState::Spawning {
        return Err(Error::Other(format!(
            "run left spawning ({}) before its first message",
            state.as_str()
        )));
    }
    match ctx.term.process(session, block).await {
        Ok(ProcState::Exited { code }) => Err(Error::Other(format!(
            "opencode exited while starting (code {code})"
        ))),
        Err(RexError::NotFound { .. }) => {
            Err(Error::Other("opencode exited while starting".into()))
        }
        // Rex cannot tell now: the deadline decides
        _ => Ok(()),
    }
}

/// The login a launch runs on: the pinned account's name, else the label of the active
/// credential in the run's db. Never a value.
async fn login_used(cfg: &Config, launch: &LaunchRow, run_dir: &Path, model: &str) -> String {
    if let Some((name, a)) = launch
        .account
        .as_ref()
        .and_then(|n| Some((n, cfg.accounts.get(n)?)))
        && a.integration.is_some()
        && a.credential.is_some()
    {
        return format!("account `{name}`");
    }
    let provider = model.split('/').next().unwrap_or_default();
    let active = super::seed::active_labels(&super::driver::run_db(run_dir)).await;
    let mut active = active.unwrap_or_default();
    if active.iter().any(|(i, _)| i == provider) {
        active.retain(|(i, _)| i == provider);
    }
    if active.is_empty() {
        return "no active credential".into();
    }
    let labels: Vec<String> = active.iter().map(|(_, l)| format!("`{l}`")).collect();
    format!("credential {}", labels.join(", "))
}

async fn wait_ready(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    launch: &LaunchRow,
    want: &Choice,
    (session, block): (&str, &str),
    limit: Duration,
) -> Result<()> {
    let run_dir = Path::new(&run.run_dir);
    let end = Instant::now() + limit;
    loop {
        still_launching(ctx, run, session, block).await?;
        let ready = ready_file(run_dir, &launch.id);
        let name = ready
            .as_ref()
            .and_then(|r| r.get("name"))
            .and_then(Json::as_str);
        let screen = ctx.term.capture(session, block, 60).await;
        let shown = screen.as_deref().ok().and_then(footer);
        if let (Some(name), Some(f)) = (name, shown)
            && footer_shows(f, &want.persona, name, want.effort.as_deref())
        {
            return Ok(());
        }
        if Instant::now() >= end {
            let mut why = format!(
                "opencode was not ready after {}s: asked for {want}",
                limit.as_secs()
            );
            if ready.is_none() {
                why.push_str("; the fleet plugin did not report");
            } else if name.is_none() {
                why.push_str("; opencode does not offer the model (does the account cover it?)");
                let login = login_used(cfg, launch, run_dir, &want.model).await;
                why.push_str(&format!("; login used: {login}"));
            }
            match (shown, screen.as_ref().err()) {
                (Some(f), _) => why.push_str(&format!("; the composer shows `{f}`")),
                (None, Some(e)) => why.push_str(&format!("; reading the tab failed: {e}")),
                (None, None) => why.push_str("; no composer on the screen"),
            }
            return Err(Error::Other(why));
        }
        tokio::time::sleep(pause(ctx)).await;
    }
}

/// opencode stores the persona and model of a session only with its first message, so this can
/// only run after sending.
async fn check_stored(ctx: &SpawnCtx, run: &RunRow, first: &First, limit: Duration) -> Result<()> {
    let db = super::driver::run_db(Path::new(&run.run_dir));
    let end = Instant::now() + limit;
    let mut other_since: Option<Instant> = None;
    loop {
        // the db is being written: a copy may be unreadable once
        let read = stored(&db, &first.oc_session).await;
        if let Ok(Stored {
            choice: Some(c),
            user_messages,
        }) = &read
            && *user_messages > first.before
        {
            if first.choice.accepts(c) {
                return Ok(());
            }
            if other_since.get_or_insert_with(Instant::now).elapsed() >= SETTLE {
                return Err(Error::Other(format!(
                    "opencode started with {c}; asked for {}",
                    first.choice
                )));
            }
        }
        if Instant::now() >= end {
            let why = read.err().map(|e| format!(": {e}")).unwrap_or_default();
            return Err(Error::Other(format!(
                "opencode did not record the first message within {}s{why}",
                limit.as_secs()
            )));
        }
        tokio::time::sleep(pause(ctx)).await;
    }
}

/// Type the first message into the launch's tab, once, when opencode is ready for it, and check
/// that the session runs as asked. The caller holds the run's lock and the run is `spawning`, so
/// `say` and the continue text cannot come first. Any error fails the launch.
pub(crate) async fn send(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    launch: &LaunchRow,
    first: First,
    tab: (&str, &str),
) -> Result<()> {
    let wait = cfg.opencode.plugin_wait;
    wait_ready(
        ctx,
        cfg,
        run,
        launch,
        &first.choice,
        tab,
        wait.min(READY_MAX),
    )
    .await?;
    let rex = |e: RexError| Error::Terminal(e.to_string());
    ctx.term
        .paste(tab.0, tab.1, &first.text)
        .await
        .map_err(rex)?;
    ctx.term.key(tab.0, tab.1, "enter").await.map_err(rex)?;
    check_stored(ctx, run, &first, wait.min(STORED_MAX)).await?;
    let (path, text) = &first.record;
    std::fs::write(path, text).map_err(|e| Error::Io {
        path: path.clone(),
        source: e,
    })?;
    ctx.store.set_launch_round(&launch.id, 1).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn screen(line: &str) -> String {
        format!(
            "  ┃  an earlier message · with a dot\n\n  ▣ Build · Model A\n\n  ┃\n  ┃  \n  ┃  {line}\n  ╹▀▀▀▀\n   ctrl+p commands\n"
        )
    }

    #[test]
    fn footer_is_the_composers_last_line() {
        let s = screen("Coder auto · Model A Fake · high        Context 12%");
        assert_eq!(footer(&s), Some("Coder auto · Model A Fake · high"));
        assert_eq!(footer("$ opencode\n"), None);
    }

    #[test]
    fn composer_with_text_is_not_empty() {
        let foot = "  ┃  Coder auto · Model A Fake · high\n  ╹\n";
        let ok = |rows: &str| composer_is_empty(&format!("{rows}{foot}"));
        assert!(ok("  ┃\n  ┃  Ask anything...\n  ┃\n"));
        // an old message of the session has the same border
        assert!(ok("  ┃  do it\n\n  done\n\n  ┃\n  ┃\n"));
        let side = " ".repeat(60);
        assert!(ok(&format!("  ┃\n  ┃{side}Context 12%\n")));
        assert!(!ok("  ┃\n  ┃  half a draft\n  ┃\n"));
        assert!(!ok(""));
        assert!(!composer_is_empty("$ opencode\n"));
    }

    #[test]
    fn only_the_cursor_in_the_composer_proves_that_nothing_is_open() {
        let plain = include_str!("../../tests/fixtures/screens/opencode-composer.txt");
        let dialog = include_str!("../../tests/fixtures/screens/opencode-rename-dialog.txt");
        assert!(at_empty_composer(plain, Some((19, 6))));
        assert!(!at_empty_composer(plain, None));
        assert!(!at_empty_composer(plain, Some((19, 7))), "after a space");
        assert!(!at_empty_composer(plain, Some((20, 6))), "after a new line");
        assert!(composer_is_empty(dialog));
        assert!(!at_empty_composer(dialog, Some((10, 43))));
        assert!(!at_empty_composer("", Some((1, 1))));
    }

    #[test]
    fn footer_must_show_persona_model_and_effort() {
        let ok = |f: &str| footer_shows(f, "coder", "Model A", Some("high"));
        assert!(ok("Coder auto · Model A Fake · high"));
        assert!(ok("Coder · Model A Fake · high"));
        for bad in [
            "Build auto · No provider selected Connect a provider",
            "Build auto · Model A Fake · high",
            "Coder auto · Model B Fake · high",
            "Coder auto · Model AB Fake · high",
            "Coder auto · Model A Fake · low",
            "Coder auto · Model A Fake",
            "Coder auto",
        ] {
            assert!(!ok(bad), "{bad}");
        }
        assert!(footer_shows(
            "Coder · Model A Fake",
            "coder",
            "Model A",
            None
        ));
        assert!(footer_shows(
            "Code-Reviewer auto · Model A Fake",
            "code-reviewer",
            "Model A",
            None
        ));
    }

    #[test]
    fn cut_footer_is_compared_as_far_as_it_goes() {
        let name = "An Extremely Long Model Name";
        assert!(footer_shows(
            "Coder · An Extremely Long Mo…",
            "coder",
            name,
            Some("high")
        ));
        assert!(footer_shows(
            "Coder · An Extremely Long Model Name Fa…",
            "coder",
            name,
            Some("high")
        ));
        assert!(!footer_shows("Coder · Another Mo…", "coder", name, None));
    }
}
