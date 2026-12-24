//! The opencode driver, interactive TUI flavour (docs/opencode.md, DRIVER A): the worker is
//! `opencode --standalone` in the Rex tab, the plugin reports `idle` after every turn, and
//! fleetd types the continue text back into the tab until the worker sets a terminal status or
//! the rounds run out.

use std::path::{Path, PathBuf};

use jiff::Timestamp;

use super::launch::{Choice, First};
use crate::Result;
use crate::config::{Config, Templates};
use crate::events::raise_needs_owner;
use crate::protocol::HookStatusParams;
use crate::spawn::SpawnCtx;
use crate::state::{Cause, RunState};
use crate::store::{LaunchRow, RunParams, RunRow, Tokens};

const PROTOCOL: &str = include_str!("../../templates/oc-protocol.md");
const CONTINUE: &str = include_str!("../../templates/oc-continue.md");
/// The plugin file, installed into every run's own opencode config dir.
pub const PLUGIN: &str = include_str!("../../../../plugins/fleet-opencode/index.ts");

/// Where the run's own opencode db lives (`XDG_DATA_HOME` is `<run_dir>/data`).
pub fn run_db(run_dir: &Path) -> PathBuf {
    run_dir.join("data/opencode/opencode.db")
}

/// `ses_fleet` + the ticket's lowercased alphanumerics + epoch seconds (the bash rule).
pub fn oc_session_id(ticket: &str, now: Timestamp) -> String {
    let t: String = ticket
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    format!("ses_fleet{t}{}", now.as_second())
}

fn template<'a>(tpl: &'a Templates, name: &str, default: &'a str) -> &'a str {
    tpl.0.get(name).map(String::as_str).unwrap_or(default)
}

/// The protocol text of a worker (`oc-protocol`, overridable through `[templates]`).
pub fn protocol_text(tpl: &Templates, ticket: &str, run_dir: &Path, fleet_bin: &Path) -> String {
    template(tpl, "oc-protocol", PROTOCOL)
        .trim_end()
        .replace("{ticket}", ticket)
        .replace("{run_dir}", &run_dir.display().to_string())
        .replace("{fleet_bin}", &fleet_bin.display().to_string())
}

/// The text typed for the next round (`oc-continue`).
pub fn continue_text(
    tpl: &Templates,
    ticket: &str,
    run_dir: &Path,
    round: u32,
    rounds: u32,
) -> String {
    template(tpl, "oc-continue", CONTINUE)
        .trim_end()
        .replace("{ticket}", ticket)
        .replace("{run_dir}", &run_dir.display().to_string())
        .replace("{round}", &round.to_string())
        .replace("{rounds}", &rounds.to_string())
}

/// Prompt rounds of a run: its own override, else the config value.
pub fn rounds_of(cfg: &Config, run: &RunRow) -> u32 {
    run.rounds.unwrap_or(cfg.opencode.rounds)
}

fn with_inbox(text: String, inbox: &str, head: &str) -> String {
    if inbox.trim().is_empty() {
        text
    } else {
        format!("{text}\n\n{head}\n{}", inbox.trim_end())
    }
}

fn io(path: &Path, source: std::io::Error) -> crate::Error {
    crate::Error::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// The binary `env -i` must run: the configured one made absolute (a PATH search for a bare
/// name), because the cleared environment has no PATH to search.
fn resolve_bin(bin: &Path) -> PathBuf {
    if bin.components().count() > 1 {
        return std::path::absolute(bin).unwrap_or_else(|_| bin.to_path_buf());
    }
    std::env::var_os("PATH")
        .and_then(|p| {
            std::env::split_paths(&p)
                .map(|d| d.join(bin))
                .find(|c| c.is_file())
        })
        .unwrap_or_else(|| bin.to_path_buf())
}

/// Everything an opencode launch needs besides the tab: the run's seeded data dir, its config
/// dir with the plugin, the guard shim and the session. Returns the tab's argv: `env -i` with
/// the isolated environment (the owner's environment never leaks in), then opencode; and the
/// first message, which [`super::launch::send`] types once opencode is ready.
///
/// `run` carries the real cwd (a worktree is known only at launch). `meta.json` must already
/// hold the launch id. `first` is true for the run's first launch.
pub(crate) async fn prepare(
    ctx: &SpawnCtx,
    cfg: &Config,
    run: &RunRow,
    launch: &LaunchRow,
) -> Result<(Vec<String>, First)> {
    let run_dir = PathBuf::from(&run.run_dir);
    let kit = ctx.paths.clone().with_oc_kit(&cfg.opencode.kit_dir);
    let oc_bin = resolve_bin(&kit.opencode_bin);

    // the run's own data dir: the seed copy keeps accounts, never sessions (a relaunch keeps
    // the sessions it already has)
    let seed = super::seed_db_path(&kit);
    if !std::fs::metadata(&seed).is_ok_and(|m| m.len() > 0) {
        super::rebuild_seed(&kit, &oc_bin, cfg.opencode.seed_timeout).await?;
    }
    super::copy_seed_into(&run_dir, &seed)?;

    let plugin_dir = run_dir.join("config/opencode/plugins");
    std::fs::create_dir_all(&plugin_dir).map_err(|e| io(&plugin_dir, e))?;
    let plugin = plugin_dir.join("fleet-opencode.ts");
    std::fs::write(&plugin, PLUGIN).map_err(|e| io(&plugin, e))?;

    let fleet_bin =
        std::path::absolute(&ctx.paths.fleet_bin).unwrap_or_else(|_| ctx.paths.fleet_bin.clone());
    let guardbin = crate::guard::shim::install(&run_dir, &fleet_bin)?;

    let env = super::build_env(&kit, &cfg.opencode, run, Some(&guardbin), &|t, c| {
        super::system_which(t, c)
    });

    let mut env = env;
    if let (crate::config::ExecLevel::Remote, Some(h)) = (run.exec, &run.exec_host) {
        env.push(("FLEET_HOST".into(), h.clone()));
    }
    // the account bound to this launch: switched in the run's own data dir, before the worker
    if let Some(account) = launch.account.as_ref().and_then(|a| cfg.accounts.get(a))
        && let (Some(integration), Some(credential)) = (&account.integration, &account.credential)
    {
        auth_switch(
            &oc_bin,
            integration,
            credential,
            &env,
            &run_dir,
            cfg.opencode.seed_timeout,
        )
        .await?;
    }
    let model = run
        .model
        .clone()
        .filter(|m| !m.is_empty())
        .or_else(|| Some(cfg.opencode.default_model.clone()).filter(|m| !m.is_empty()))
        .ok_or_else(|| {
            crate::Error::Other(
                "opencode run has no model: pass --model or set opencode.default_model".into(),
            )
        })?;
    let effort = run.effort.clone().filter(|e| !e.is_empty());
    let persona = run
        .persona
        .clone()
        .unwrap_or_else(|| cfg.defaults.persona.clone());
    // the isolated config dir never sees the owner's agents: `default_agent` needs the file here.
    // Without it opencode runs a plain agent under the persona's name and does not complain.
    let agents = run_dir.join("config/opencode/agent");
    crate::persona::ensure(
        cfg,
        &ctx.paths,
        &persona,
        crate::persona::Runtime::Opencode,
        &agents,
    )?;
    // the file of an earlier launch stays in the run dir, so the config is asked too
    let enabled = cfg
        .persona
        .get(&persona)
        .is_some_and(|p| !p.opencode.disable);
    if !enabled || !agents.join(format!("{persona}.md")).is_file() {
        return Err(crate::Error::Other(format!(
            "persona `{persona}` has no opencode agent file: define [persona.{persona}] in the \
             fleet config, without `disable` for opencode"
        )));
    }
    let choice = Choice {
        persona: persona.clone(),
        model: model.clone(),
        effort: effort.clone(),
    };
    let model = match effort {
        Some(e) => format!("{model}#{e}"),
        None => model,
    };
    // the session this run keeps across launches. A resumed one keeps its stored model and
    // persona whatever the config says, so a launch that changes either starts a new one.
    let record = run_dir.join("oc_launch.json");
    let used = serde_json::json!({"persona": persona, "model": model}).to_string();
    let db = run_db(&run_dir);
    let changed = match (&run.oc_session, std::fs::read_to_string(&record)) {
        (None, _) => false,
        (Some(_), Ok(previous)) => previous != used,
        // no launch recorded what the session runs (an older fleet, or a failed launch): its own
        // row says so, and without one the session is not trusted
        (Some(s), Err(_)) => {
            super::launch::stored(&db, s)
                .await
                .ok()
                .and_then(|s| s.choice)
                != Some(choice.clone())
        }
    };
    // written again when this launch is known to run as asked
    if let Err(e) = std::fs::remove_file(&record)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        return Err(io(&record, e));
    }
    let session = match &run.oc_session {
        Some(s) if !changed => s.clone(),
        old => {
            let mut s = oc_session_id(&run.ticket, ctx.clock.now());
            if old.is_some() {
                // unique even within the second of the session it replaces
                s = format!("{s}n{}", launch.n);
            }
            ctx.store
                .update_run_params(
                    run.id,
                    RunParams {
                        oc_session: Some(s.clone()),
                        ..Default::default()
                    },
                )
                .await?;
            s
        }
    };
    // tokens already in the session belong to earlier launches
    let base = match super::opencode_tokens(&db, &session).await {
        Ok(Some(t)) => i64::try_from(t.input + t.output).unwrap_or(0),
        _ => 0,
    };
    ctx.store.set_launch_oc_base(&launch.id, base).await?;
    let before = super::launch::stored(&db, &session).await?.user_messages;

    // round 1: the protocol, the brief and what the manager said before the start; a relaunch
    // gets the protocol again with the continue text
    let inbox = std::fs::read_to_string(run_dir.join("inbox.now.md")).unwrap_or_default();
    let proto = protocol_text(&cfg.templates, &run.ticket, &run_dir, &fleet_bin);
    let prompt = if launch.n <= 1 {
        let text = format!(
            "{proto}\n\nDo the task in the brief at {}.",
            run_dir.join("brief.md").display()
        );
        with_inbox(text, &inbox, "Manager messages saved before you started:")
    } else {
        let rounds = rounds_of(cfg, run);
        let mut text = format!(
            "{proto}\n\n{}",
            continue_text(&cfg.templates, &run.ticket, &run_dir, 1, rounds)
        );
        // a new session, or one that never got a message: after a changed value, a switch from
        // another runtime or a launch that failed
        if before == 0 {
            text.push_str(&format!(
                "\n\nThis is a new conversation: the earlier one is not in it. Before going on, read \
                 the brief at {} and, if it exists, {}.",
                run_dir.join("brief.md").display(),
                run_dir.join("report.md").display()
            ));
        }
        with_inbox(text, &inbox, "Messages from the manager:")
    };

    if let Some((_, v)) = env.iter_mut().find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT") {
        *v = super::env::launch_config_content(&persona, &model);
    }

    let mut argv: Vec<String> = vec!["/usr/bin/env".into(), "-i".into()];
    argv.extend(env.into_iter().map(|(k, v)| format!("{k}={v}")));
    argv.push(oc_bin.display().to_string());
    argv.extend(["--standalone", "--auto", "--session", session.as_str()].map(String::from));
    let first = First {
        text: prompt,
        choice,
        oc_session: session,
        before,
        record: (record, used),
    };
    Ok((argv, first))
}

/// `opencode auth switch --standalone <integration> <credential>` in the run's isolated environment.
async fn auth_switch(
    oc_bin: &Path,
    integration: &str,
    credential: &str,
    env: &[(String, String)],
    run_dir: &Path,
    timeout: std::time::Duration,
) -> Result<()> {
    let failed = |why: &str| {
        crate::Error::Other(format!(
            "opencode auth switch {integration} {credential} failed: {why}"
        ))
    };
    let mut cmd = tokio::process::Command::new(oc_bin);
    // standalone: never the owner's shared background service
    cmd.args(["auth", "switch", "--standalone", integration, credential])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)))
        .current_dir(run_dir)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| failed("timed out"))?
        .map_err(|e| failed(&e.to_string()))?;
    if out.status.success() {
        return Ok(());
    }
    // opencode 2 reports on stdout and leaves stderr empty
    let why = last_line(&out.stderr)
        .or_else(|| last_line(&out.stdout))
        .unwrap_or_else(|| out.status.to_string());
    Err(failed(&why))
}

/// The last line that says something: without opencode's box drawing and its closing `Failed`.
fn last_line(out: &[u8]) -> Option<String> {
    String::from_utf8_lossy(out)
        .lines()
        .rev()
        .map(|l| l.trim_start_matches(|c: char| !c.is_ascii()).trim())
        .find(|l| !l.is_empty() && *l != "Failed")
        .map(str::to_owned)
}

/// First word of `<run>/status`.
fn status_word(run_dir: &Path) -> String {
    std::fs::read_to_string(run_dir.join("status"))
        .ok()
        .and_then(|t| t.lines().next().map(|l| l.trim().to_owned()))
        .unwrap_or_default()
}

/// A turn of the opencode worker ended (`idle` from the plugin). While the worker has not set a
/// terminal status, the continue text is typed into its tab, counting `launches.round` up to the
/// run's rounds; past them the run fails. Failures are logged: the status itself already applied.
pub async fn on_idle(ctx: &SpawnCtx, p: &HookStatusParams) {
    if let Err(e) = idle_inner(ctx, p).await {
        tracing::warn!(error = %e, run_dir = %p.run_dir, "opencode continue failed");
    }
}

async fn idle_inner(ctx: &SpawnCtx, p: &HookStatusParams) -> Result<()> {
    if p.kind.as_deref() == Some("interrupted") {
        return Ok(());
    }
    let Some(run) = ctx.store.run_by_dir(&p.run_dir).await? else {
        return Ok(());
    };
    if run.host.is_some() {
        return Ok(());
    }
    // never interleave with `say` (its live paste takes this lock), a relaunch or a close
    let lock = ctx.run_locks.lock_for(run.id);
    let _guard = lock.lock().await;
    // the run may have moved while this waited for the lock
    let run = ctx.store.get_run(run.id).await?;
    if run.runtime.as_deref() != Some("opencode") || run.state != RunState::Running {
        return Ok(());
    }
    let Some(launch) = ctx.store.latest_launch(run.id).await? else {
        return Ok(());
    };
    if launch.id != p.launch_id {
        return Ok(());
    }
    let dir = PathBuf::from(&run.run_dir);
    if matches!(
        status_word(&dir).as_str(),
        "done" | "review" | "failed" | "blocked"
    ) {
        return Ok(());
    }
    let cfg = (ctx.cfg_for)(&run.project);
    let rounds = rounds_of(&cfg, &run);
    if launch.round >= rounds {
        let text = format!("ran {rounds} rounds without finishing");
        crate::worker::write_status(
            &dir,
            crate::state::WorkerState::Failed,
            &text,
            ctx.clock.now(),
        )?;
        let failed = ctx
            .store
            .transition(run.id, RunState::Failed, Cause::Daemon, Some(text.clone()))
            .await?;
        return raise_needs_owner(
            &ctx.hub,
            ctx.notifier.as_ref(),
            &failed,
            "worker_failed",
            &text,
        )
        .await;
    }
    let Some((session, l)) = crate::ops::target(ctx, &run).await? else {
        return Ok(());
    };
    let next = launch.round + 1;
    let inbox_path = dir.join("inbox.md");
    let inbox = std::fs::read_to_string(&inbox_path).unwrap_or_default();
    let text = with_inbox(
        continue_text(&cfg.templates, &run.ticket, &dir, next, rounds),
        &inbox,
        "Messages from the manager:",
    );
    let block = l.block_id.clone().unwrap_or_default();
    // Paste first: a failed paste leaves the inbox undelivered and the round unspent, so the
    // next idle retries with the same messages.
    ctx.term
        .paste(&session, &block, &text)
        .await
        .map_err(|e| crate::Error::Terminal(e.to_string()))?;
    ctx.store.set_launch_round(&launch.id, next).await?;
    if !inbox.trim().is_empty() {
        use std::io::Write;
        let delivered = dir.join("inbox.delivered.md");
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&delivered)
            .and_then(|mut f| f.write_all(inbox.as_bytes()))
            .map_err(|e| io(&delivered, e))?;
        // Appends made during the paste stay: only the delivered prefix is consumed.
        let now = std::fs::read_to_string(&inbox_path).unwrap_or_default();
        let rest = now.strip_prefix(inbox.as_str()).unwrap_or(now.as_str());
        std::fs::write(&inbox_path, rest).map_err(|e| io(&inbox_path, e))?;
    }
    // a continue that carries messages must be read before anything moves the worker
    if !inbox.trim().is_empty() {
        crate::ops::end_idle(ctx, run.id).await?;
    }
    ctx.term
        .key(&session, &block, "enter")
        .await
        .map_err(|e| crate::Error::Terminal(e.to_string()))?;
    Ok(())
}

/// The launch's tokens when no usage event booked any: the session's total in the run's own
/// db minus the baseline taken at launch.
pub(crate) async fn tokens_from_db(run: &RunRow, launch: &LaunchRow) -> Option<Tokens> {
    let session = run.oc_session.as_deref()?;
    let db = run_db(Path::new(&run.run_dir));
    super::tokens_since(&db, session, launch.oc_base.unwrap_or(0))
        .await
        .inspect_err(|e| tracing::warn!(error = %e, "opencode token read failed"))
        .ok()
        .flatten()
}

/// Drop what only a live worker needs: its data dir (seed copy and sessions) and the guard shim.
pub(crate) fn remove_private_dirs(run_dir: &Path) {
    for d in ["data", "guardbin"] {
        let p = run_dir.join(d);
        if let Err(e) = std::fs::remove_dir_all(&p)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %p.display(), error = %e, "removing the opencode dir failed");
        }
    }
}

/// The model a runtime starts with when none was asked for: `opencode.default_model` for
/// opencode, the persona's first failover entry (or `defaults.model`) for the others.
pub fn default_model_for(cfg: &Config, persona: &str, runtime: &str) -> Option<String> {
    if runtime == "opencode" {
        return Some(cfg.opencode.default_model.clone()).filter(|m| !m.is_empty());
    }
    cfg.failover_chain
        .get(persona)
        .and_then(|chain| {
            chain.iter().find_map(|e| {
                e.split_once(':')
                    .filter(|(rt, _)| *rt == runtime)
                    .map(|(_, m)| m.to_owned())
            })
        })
        .or_else(|| cfg.defaults.model.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_id_is_ticket_alnum_and_epoch() {
        let now: Timestamp = "2026-12-20T10:00:00Z".parse().unwrap();
        assert_eq!(
            oc_session_id("DEMO-12", now),
            format!("ses_fleetdemo12{}", now.as_second())
        );
    }
}
