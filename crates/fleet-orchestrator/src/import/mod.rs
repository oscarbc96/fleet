//! `fleet import`: copy the bash fleet's runs, outcomes, review queue and config into the
//! store and the personal config layer. Idempotent (every item is marked in the store right
//! after its write, so a second import is a no-op and an interrupted one resumes) and read-only
//! on the bash home. Order: config, review, outcomes, runs.

pub mod bash;
pub mod config;
pub mod outcomes;
pub mod review;
pub mod runs;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::paths::RunKind;
use crate::project::Project;
use crate::spawn::{SpawnCtx, SpawnFile, guard_spec, new_uuid, write_run_dir};
use crate::state::RunState;
use crate::store::{ImportedLaunch, NewReviewItem, NewRun, ReviewFilter, ReviewUpdate, Store};
use crate::{Error, Result};

pub use config::PlannedCfg;
pub use outcomes::PlannedOutcome;
pub use review::PlannedItem;
pub use runs::PlannedRun;

const SOURCE: &str = "bash";

#[derive(Debug, Default)]
pub struct ImportPlan {
    pub runs: Vec<PlannedRun>,
    /// Valid outcome lines not imported yet.
    pub outcomes: usize,
    pub outcome_rows: Vec<PlannedOutcome>,
    pub malformed: usize,
    pub review: Vec<PlannedItem>,
    pub project_cfgs: Vec<PlannedCfg>,
    pub global: Option<PlannedCfg>,
    /// `(path relative to the bash home, why)`.
    pub skipped: Vec<(String, String)>,
    /// Advice lines printed after the plan (`note: ...`).
    pub notes: Vec<String>,
    /// Projects whose runs are refused because the bash watch is alive.
    pub refused: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    pub config: usize,
    pub review: usize,
    pub outcomes: usize,
    pub runs: usize,
    /// Existing review items updated from bash since an earlier import.
    pub updated: usize,
    /// The global config file was written: a running fleetd keeps its start-up copy.
    pub global_written: bool,
    /// What was done, one line each (the lines `--dry-run` prints, in the past tense).
    pub lines: Vec<String>,
}

/// Test hook: stop with an error once this many items were marked.
#[derive(Debug, Default, Clone, Copy)]
pub struct ApplyOpts {
    pub fail_after_marks: Option<usize>,
    /// Stop with an error once this many items were marked, before the next mark but after
    /// that item was written.
    pub fail_before_mark: Option<usize>,
}

/// Read the bash home and decide what an import would do. Pure: writes nothing.
/// `store_marks(source, key)` says whether an item was already imported.
pub fn plan(
    bash_home: &Path,
    config_dir: &Path,
    store_marks: &dyn Fn(&str, &str) -> bool,
) -> Result<ImportPlan> {
    if !bash_home.is_dir() {
        return Err(Error::Other(format!(
            "no bash fleet home at {}",
            bash_home.display()
        )));
    }
    let cfg = config::plan(bash_home, config_dir, store_marks);
    let mut skipped = cfg.skipped;
    let notes = cfg.notes;
    for d in ["managers", ".supervise", "kit"] {
        if bash_home.join(d).exists() {
            skipped.push((d.to_owned(), "not imported".into()));
        }
    }
    let review = review::plan(bash_home, store_marks);
    let (outcome_rows, malformed) = outcomes::plan(bash_home, store_marks);
    let r = runs::plan(bash_home, store_marks);
    skipped.extend(r.skipped);
    Ok(ImportPlan {
        runs: r.runs,
        outcomes: outcome_rows.len(),
        outcome_rows,
        malformed,
        review,
        project_cfgs: cfg.project_cfgs,
        global: cfg.global,
        skipped,
        notes,
        refused: r.refused,
    })
}

/// [`plan`] against the store's marks: a first pass collects the keys asked for, the store
/// answers them, a second pass plans with the answers.
pub async fn plan_with_store(
    bash_home: &Path,
    config_dir: &Path,
    store: &dyn Store,
) -> Result<ImportPlan> {
    let asked = Mutex::new(Vec::<(String, String)>::new());
    plan(bash_home, config_dir, &|s, k| {
        asked
            .lock()
            .expect("asked lock")
            .push((s.to_owned(), k.to_owned()));
        false
    })?;
    let mut seen = HashSet::new();
    for (s, k) in asked.into_inner().expect("asked lock") {
        if store.import_seen(&s, &k).await?.is_some() {
            seen.insert((s, k));
        }
    }
    plan(bash_home, config_dir, &|s, k| {
        seen.contains(&(s.to_owned(), k.to_owned()))
    })
}

impl ImportPlan {
    /// The projects this import configures, with the root to load their config from (a root
    /// that is gone still names the personal layer). The daemon registers these before
    /// applying, so `cfg_for` sees the imported config.
    pub fn roots(&self) -> Vec<(String, PathBuf)> {
        let mut m: std::collections::BTreeMap<String, PathBuf> = Default::default();
        for c in &self.project_cfgs {
            if let Some(root) = c.root.clone().or_else(|| c.cfg_root.clone()) {
                m.insert(c.label.clone(), root);
            }
        }
        for r in &self.runs {
            if let Some(root) = &r.root {
                m.entry(r.project.clone()).or_insert_with(|| root.clone());
            }
        }
        m.into_iter().collect()
    }

    /// The `--dry-run` text.
    pub fn render(&self) -> Vec<String> {
        let mut out = Vec::new();
        for c in &self.project_cfgs {
            match &c.exists_differ {
                Some(keys) => out.push(exists_line(&c.target, keys)),
                None => out.push(format!("config {} -> {}", c.label, c.target.display())),
            }
        }
        if let Some(g) = &self.global {
            out.push(format!("config global -> {}", g.target.display()));
        }
        for i in &self.review {
            out.push(format!("review #{} {} -> #{}", i.n, i.state.as_str(), i.n));
        }
        if self.outcomes > 0 || self.malformed > 0 {
            out.push(if self.malformed > 0 {
                format!(
                    "outcomes +{} ({} malformed skipped)",
                    self.outcomes, self.malformed
                )
            } else {
                format!("outcomes +{}", self.outcomes)
            });
        }
        for r in &self.runs {
            let id = run_id(r);
            if r.queued {
                out.push(format!("run {id} queued -> queue"));
            } else {
                out.push(match &r.block_id {
                    Some(b) => format!("run {id} open -> adopt (block {b})"),
                    None => format!("run {id} open -> adopt"),
                });
            }
        }
        out.extend(self.refused.iter().cloned());
        for (p, why) in &self.skipped {
            out.push(format!("skip {p}: {why}"));
        }
        out.extend(self.notes.iter().cloned());
        out
    }
}

fn run_id(r: &PlannedRun) -> String {
    match r.kind {
        RunKind::Work => format!("{}/{}", r.project, r.ticket),
        RunKind::Review => format!("{}/{}-review", r.project, r.ticket),
    }
}

fn exists_line(target: &Path, keys: &[String]) -> String {
    format!(
        "exists {}: keys differ: {}",
        target.display(),
        keys.join(",")
    )
}

struct Marker<'a> {
    store: &'a dyn Store,
    now: i64,
    count: usize,
    fail_after: Option<usize>,
    fail_before: Option<usize>,
}

impl Marker<'_> {
    async fn mark(&mut self, key: &str, target: &str) -> Result<()> {
        if self.fail_before.is_some_and(|n| self.count >= n) {
            return Err(Error::Other("import interrupted (injected)".into()));
        }
        self.store
            .import_mark(SOURCE, key, target, self.now)
            .await?;
        self.count += 1;
        if self.fail_after.is_some_and(|n| self.count >= n) {
            return Err(Error::Other("import interrupted (injected)".into()));
        }
        Ok(())
    }
}

/// The model a launch books when the bash meta had none: the project default, else the
/// persona's failover chain entry for the runtime (the Task 22 rule).
fn default_model(cfg: &Config, persona: &str, runtime: &str) -> Option<String> {
    cfg.defaults.model.clone().or_else(|| {
        cfg.failover_chain.get(persona)?.iter().find_map(|e| {
            e.split_once(':')
                .filter(|(rt, _)| *rt == runtime)
                .map(|(_, m)| m.to_owned())
        })
    })
}

pub async fn apply(ctx: &SpawnCtx, plan: &ImportPlan) -> Result<ImportReport> {
    apply_with(ctx, plan, ApplyOpts::default()).await
}

pub async fn apply_with(
    ctx: &SpawnCtx,
    plan: &ImportPlan,
    opts: ApplyOpts,
) -> Result<ImportReport> {
    let store: &dyn Store = &*ctx.store;
    let mut m = Marker {
        store,
        now: ctx.clock.now().as_second(),
        count: 0,
        fail_after: opts.fail_after_marks,
        fail_before: opts.fail_before_mark,
    };
    let mut rep = ImportReport::default();

    // roots known from the project configs, for the registration of runs' projects
    let mut roots: std::collections::BTreeMap<String, PathBuf> = Default::default();

    // 1. config
    for c in &plan.project_cfgs {
        if let Some(root) = &c.root {
            roots.insert(c.label.clone(), root.clone());
            store
                .upsert_project(&Project {
                    name: c.label.clone(),
                    root: root.clone(),
                })
                .await?;
        }
        if c.target.exists() {
            let keys = c.exists_differ.clone().unwrap_or_default();
            if keys.is_empty() {
                // written before an interruption, marked after
                m.mark(&c.key, &c.target.display().to_string()).await?;
            } else {
                rep.lines.push(exists_line(&c.target, &keys));
            }
            continue;
        }
        config::write(c)?;
        m.mark(&c.key, &c.target.display().to_string()).await?;
        rep.config += 1;
        rep.lines
            .push(format!("config {} -> {}", c.label, c.target.display()));
    }
    if let Some(g) = &plan.global {
        config::write(g)?;
        m.mark(&g.key, &g.target.display().to_string()).await?;
        rep.config += 1;
        rep.global_written = true;
        rep.lines
            .push(format!("config global -> {}", g.target.display()));
    }

    // 2. review
    for i in &plan.review {
        let existing = store
            .list_review_items(ReviewFilter {
                project: Some(i.project.clone()),
                ticket: Some(i.ticket.clone()),
                url: Some(i.url.clone()),
                ..Default::default()
            })
            .await?;
        // The same row, from an earlier import or one interrupted before its mark: apply what
        // changed in bash since (state, notes) instead of adding it again.
        if let Some(e) = existing
            .iter()
            .find(|e| e.created_at == i.created_at && e.kind == i.kind && e.title == i.title)
        {
            if e.state != i.state || e.note != i.note || e.review_note != i.review_note {
                store
                    .update_review_item(
                        e.id,
                        ReviewUpdate {
                            state: Some(i.state),
                            note: Some(i.note.clone()),
                            review_note: Some(i.review_note.clone()),
                        },
                    )
                    .await?;
                rep.updated += 1;
            }
            m.mark(&i.key, &e.id.to_string()).await?;
            continue;
        }
        let id = store
            .add_review_item_at(
                Some(i.n),
                NewReviewItem {
                    project: i.project.clone(),
                    run_id: None,
                    ticket: i.ticket.clone(),
                    kind: i.kind,
                    url: i.url.clone(),
                    title: i.title.clone(),
                    note: i.note.clone(),
                    state: i.state,
                    reason: "imported from the bash fleet".into(),
                },
                i.created_at,
                i.updated_at,
            )
            .await?;
        if !i.review_note.is_empty() {
            store
                .update_review_item(
                    id,
                    ReviewUpdate {
                        review_note: Some(i.review_note.clone()),
                        ..Default::default()
                    },
                )
                .await?;
        }
        m.mark(&i.key, &id.to_string()).await?;
        rep.review += 1;
        if id == i.n {
            rep.lines
                .push(format!("review #{} {} -> #{id}", i.n, i.state.as_str()));
        } else {
            rep.lines.push(format!("review #{} -> #{id}", i.n));
        }
    }

    // 3. outcomes
    let mut added = 0usize;
    for o in &plan.outcome_rows {
        store.insert_outcome(o.outcome.clone()).await?;
        m.mark(&o.key, &o.outcome.launch_id).await?;
        added += 1;
    }
    rep.outcomes = added;
    if added > 0 || plan.malformed > 0 {
        rep.lines.push(if plan.malformed > 0 {
            format!("outcomes +{added} ({} malformed skipped)", plan.malformed)
        } else {
            format!("outcomes +{added}")
        });
    }

    // 4. runs
    let mut registered: HashSet<String> = HashSet::new();
    for r in &plan.runs {
        let cfg = (ctx.cfg_for)(&r.project);
        let root = roots
            .get(&r.project)
            .cloned()
            .or_else(|| r.root.clone().filter(|p| p.is_dir()));
        if let Some(root) = &root
            && registered.insert(r.project.clone())
        {
            store
                .upsert_project(&Project {
                    name: r.project.clone(),
                    root: root.clone(),
                })
                .await?;
        }
        let id = run_id(r);
        match import_run(ctx, &cfg, r, root.as_deref()).await? {
            RunOutcome::Imported => {
                m.mark(&r.key, &r.dir.display().to_string()).await?;
                rep.runs += 1;
                rep.lines.push(if r.queued {
                    format!("run {id} queued")
                } else {
                    format!("run {id} adopted")
                });
            }
            RunOutcome::Already => {
                m.mark(&r.key, &r.dir.display().to_string()).await?;
            }
            RunOutcome::Refused(why) => rep.lines.push(format!("run {id} not imported: {why}")),
        }
    }
    rep.lines.extend(plan.refused.iter().cloned());
    for (p, why) in &plan.skipped {
        rep.lines.push(format!("skip {p}: {why}"));
    }
    rep.lines.extend(plan.notes.iter().cloned());
    Ok(rep)
}

enum RunOutcome {
    Imported,
    /// Written by an interrupted import: only the mark was missing.
    Already,
    Refused(String),
}

async fn import_run(
    ctx: &SpawnCtx,
    cfg: &Config,
    r: &PlannedRun,
    root: Option<&Path>,
) -> Result<RunOutcome> {
    let store: &dyn Store = &*ctx.store;
    let runtime = r
        .runtime
        .clone()
        .unwrap_or_else(|| cfg.defaults.runtime.clone());
    let persona = r
        .persona
        .clone()
        .unwrap_or_else(|| cfg.defaults.persona.clone());
    // never NULL when the project or the persona's chain knows one
    let model = r
        .model
        .clone()
        .or_else(|| default_model(cfg, &persona, &runtime));
    let exec = cfg.exec.level;
    let attempt_prev = store.find_run(&r.project, &r.ticket, r.kind).await?;
    let run_dir = if r.queued {
        let attempt = attempt_prev.as_ref().map_or(1, |p| p.attempt + 1);
        ctx.paths.run_dir(&r.project, &r.ticket, r.kind, attempt)
    } else {
        // Adopted in place: the live worker's FLEET_RUN points at the bash dir, so later daemon
        // actions on this run may write there; the import itself never does.
        r.dir.clone()
    };
    // An adopted dir that a stored run already points at (open or closed, relaunched or not) is
    // never imported again: the bash launch id in meta.json changes on every fleet relaunch, so
    // the mark alone cannot tell.
    if !r.queued
        && store
            .run_by_dir(&run_dir.display().to_string())
            .await?
            .is_some()
    {
        return Ok(RunOutcome::Already);
    }
    let new = NewRun {
        requires: Vec::new(),
        project: r.project.clone(),
        ticket: r.ticket.clone(),
        kind: r.kind,
        parent_run: None,
        exec,
        exec_host: None,
        runtime: Some(runtime.clone()),
        persona: Some(persona),
        model: model.clone(),
        effort: r.effort.clone().or_else(|| cfg.defaults.effort.clone()),
        cwd: r.cwd.clone().or_else(|| root.map(Path::to_path_buf)),
        run_dir: run_dir.clone(),
        rex_session: r.rex_session.clone(),
        priority: 0,
        review_sha: None,
        rounds: r.rounds,
        oc_session: r.oc_session.clone(),
    };
    let launch = if r.queued {
        None
    } else {
        Some(ImportedLaunch {
            id: match &r.session_id {
                Some(s) => s.clone(),
                None => new_uuid()?,
            },
            window_id: r.window_id.clone(),
            block_id: r.block_id.clone(),
            started_at: r.started_at,
            messages: r.messages,
            oc_base: r.oc_base,
            runtime: Some(runtime),
            model,
        })
    };
    let brief = if r.queued {
        match r.brief.as_ref().map(std::fs::read_to_string) {
            Some(Ok(b)) => Some(b),
            _ => return Ok(RunOutcome::Refused("queued run has no brief".into())),
        }
    } else {
        None
    };
    // The run dir comes first: once the row is Queued the queue may claim it at any moment, and
    // a claim without spawn.json fails the start. A dir written for a run that is not inserted
    // is removed again.
    let mut fresh_dir = false;
    if let Some(brief) = &brief {
        fresh_dir = !run_dir.exists();
        if let Err(e) = finish_queued_dir(ctx, cfg, r, root, &run_dir, brief, exec) {
            if fresh_dir {
                let _ = std::fs::remove_dir_all(&run_dir);
            }
            return Err(e);
        }
    }
    let inserted = store
        .insert_imported_run(new, r.state, r.enqueued_at.filter(|_| r.queued), launch)
        .await;
    match inserted {
        Ok(_) => {}
        Err(Error::RunExists) => {
            if fresh_dir {
                let _ = std::fs::remove_dir_all(&run_dir);
            }
            // an interrupted import stored the run and never marked it: the open run of this
            // ticket that this import made (an adopted run's dir is the bash dir, a queued
            // one lives under the state runs dir)
            let open = store
                .find_run(&r.project, &r.ticket, r.kind)
                .await?
                .filter(|p| p.state != RunState::Closed);
            let ours = open.filter(|p| {
                if r.queued {
                    p.state == RunState::Queued
                        && Path::new(&p.run_dir).starts_with(&ctx.paths.runs_dir)
                } else {
                    p.run_dir == run_dir.display().to_string()
                }
            });
            let Some(p) = ours else {
                return Ok(RunOutcome::Refused(
                    "the ticket already has an open run".into(),
                ));
            };
            if let (true, Some(brief)) = (r.queued, &brief)
                && !Path::new(&p.run_dir).join("spawn.json").exists()
            {
                // stopped between the insert and the run dir
                finish_queued_dir(ctx, cfg, r, root, Path::new(&p.run_dir), brief, exec)?;
            }
            return Ok(RunOutcome::Already);
        }
        Err(e) => {
            if fresh_dir {
                let _ = std::fs::remove_dir_all(&run_dir);
            }
            return Err(e);
        }
    }
    Ok(RunOutcome::Imported)
}

fn finish_queued_dir(
    ctx: &SpawnCtx,
    cfg: &Config,
    r: &PlannedRun,
    root: Option<&Path>,
    run_dir: &Path,
    brief: &str,
    exec: crate::config::ExecLevel,
) -> Result<()> {
    let sf = SpawnFile {
        title: r.ticket.clone(),
        goal: None,
        project_root: root.map(|p| p.display().to_string()).unwrap_or_default(),
        worktree: None,
        // the label was never resolved against this Rex: the first launch does it
        session_unresolved: true,
    };
    let spec = guard_spec(cfg, exec, None);
    write_run_dir(ctx, run_dir, brief, &spec, &sf)
}
