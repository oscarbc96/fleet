//! Ticket trackers: one async trait, the local folder tracker and a fake for tests.
//! The GitHub, Linear and Jira adapters build on this trait.

pub mod fake;
pub mod github;
pub mod jira;
pub mod linear;
pub mod local;
pub mod outbox;
pub mod sync;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;

use crate::config::{TrackerBackend, TrackerCfg};
use crate::forge::RepoRef;
use crate::secrets::{self, SecretError, SecretSource};

pub use fake::FakeTracker;
pub use github::GithubTracker;
pub use jira::JiraTracker;
pub use linear::LinearTracker;
pub use local::LocalTracker;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TicketState {
    Todo,
    Ready,
    InProgress,
    Blocked,
    Review,
    Done,
    Cancelled,
}

impl TicketState {
    pub fn as_str(self) -> &'static str {
        match self {
            TicketState::Todo => "todo",
            TicketState::Ready => "ready",
            TicketState::InProgress => "in_progress",
            TicketState::Blocked => "blocked",
            TicketState::Review => "review",
            TicketState::Done => "done",
            TicketState::Cancelled => "cancelled",
        }
    }

    /// Accepts both `in_progress` and `in-progress`.
    pub fn parse(s: &str) -> Option<TicketState> {
        Some(match s.trim() {
            "todo" => TicketState::Todo,
            "ready" => TicketState::Ready,
            "in_progress" | "in-progress" => TicketState::InProgress,
            "blocked" => TicketState::Blocked,
            "review" => TicketState::Review,
            "done" => TicketState::Done,
            "cancelled" | "canceled" => TicketState::Cancelled,
            _ => return None,
        })
    }

    pub fn is_closed(self) -> bool {
        matches!(self, TicketState::Done | TicketState::Cancelled)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    pub id: String,
    pub title: String,
    pub state: TicketState,
    pub labels: Vec<String>,
    pub body: String,
    pub url: String,
    pub updated_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NewTicket {
    pub title: String,
    pub body: String,
    /// `bug`, `feature` or `chore`.
    pub kind: Option<String>,
    pub priority: Option<u8>,
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Cursor {
    pub value: Option<String>,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changed {
    pub tickets: Vec<Ticket>,
    pub cursor: Cursor,
    pub not_modified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrackerError {
    #[error("auth failed: {0}")]
    Auth(String),
    #[error("1Password is locked")]
    Locked,
    #[error("`op` is not on fleetd's PATH")]
    OpMissing,
    #[error("rate limited until {retry_at}")]
    RateLimited { retry_at: i64 },
    #[error("not found: {0}")]
    NotFound(String),
    #[error("no transition to {state}; available: {}", available.join(", "))]
    NoTransition {
        state: String,
        available: Vec<String>,
    },
    #[error("http {status}: {msg}")]
    Http { status: u16, msg: String },
    /// The ticket itself cannot be parsed: retrying the write cannot help.
    #[error("{0}")]
    Unreadable(String),
    #[error("network error: {0}")]
    Network(String),
    #[error("{0}")]
    Other(String),
}

impl From<SecretError> for TrackerError {
    fn from(e: SecretError) -> TrackerError {
        match e {
            SecretError::Locked => TrackerError::Locked,
            SecretError::OpMissing => TrackerError::OpMissing,
            SecretError::Missing(r) => TrackerError::Auth(format!("secret not found: {r}")),
            other => TrackerError::Other(other.to_string()),
        }
    }
}

#[async_trait]
pub trait Tracker: Send + Sync {
    fn backend(&self) -> TrackerBackend;
    /// Tickets changed since `since`. `since.value == None` is the full list of open and
    /// recently closed tickets.
    async fn list_changed(&self, since: &Cursor) -> Result<Changed, TrackerError>;
    async fn list(&self, state: Option<TicketState>) -> Result<Vec<Ticket>, TrackerError>;
    async fn get(&self, id: &str) -> Result<Ticket, TrackerError>;
    /// A write driven by run state (the outbox): never reopens a ticket someone closed.
    async fn set_state(&self, id: &str, s: TicketState) -> Result<(), TrackerError>;
    /// A write from an explicit `ticket status` command: backends that can reopen a closed
    /// ticket do so for every open state. The default is the plain write.
    async fn set_state_explicit(&self, id: &str, s: TicketState) -> Result<(), TrackerError> {
        self.set_state(id, s).await
    }
    async fn comment(&self, id: &str, text: &str) -> Result<(), TrackerError>;
    async fn create(&self, t: NewTicket) -> Result<Ticket, TrackerError>;
    /// Record the pull request URL on the ticket.
    async fn link_pr(&self, id: &str, url: &str) -> Result<(), TrackerError>;
    fn url(&self, id: &str) -> String;
}

/// The one ready predicate: state `Ready`. Each adapter maps its own spec rule onto
/// `TicketState::Ready` when it reads (GitHub: open plus the ready label and no `status:*`
/// label; Jira: To Do plus the label; Linear: unstarted plus the label, backlog never Ready;
/// local: bash `todo`, and `ready` if present). The label argument is kept for callers.
pub fn is_ready(t: &Ticket, _ready_label: &str) -> bool {
    t.state == TicketState::Ready
}

/// Tickets that may start, minus `exclude` (ids that already have an open run).
pub fn ready(tickets: &[Ticket], ready_label: &str, exclude: &BTreeSet<String>) -> Vec<Ticket> {
    tickets
        .iter()
        .filter(|t| !exclude.contains(&t.id) && is_ready(t, ready_label))
        .cloned()
        .collect()
}

/// Builds the tracker a project's config names. The daemon's implementation caches adapters
/// and re-resolves the token after an auth error; tests use [`FixedOpener`].
///
/// The GitHub token comes from `tracker.auth.token` (an `op://` reference) when it is set;
/// otherwise the daemon's implementation falls back to `Config.github.token`, which it holds,
/// so this trait only needs the tracker config.
#[async_trait]
pub trait TrackerOpener: Send + Sync {
    async fn open(&self, cfg: &TrackerCfg, root: &Path) -> Result<Arc<dyn Tracker>, TrackerError>;
    /// Drop the cached adapter for this project root (after an Auth error), so the next
    /// `open` resolves the token again.
    fn invalidate(&self, _root: &Path) {}
}

/// Always hands out the same tracker, whatever the config says.
pub struct FixedOpener(pub Arc<dyn Tracker>);

#[async_trait]
impl TrackerOpener for FixedOpener {
    async fn open(&self, _: &TrackerCfg, _: &Path) -> Result<Arc<dyn Tracker>, TrackerError> {
        Ok(self.0.clone())
    }
}

pub async fn open(
    cfg: &TrackerCfg,
    root: &Path,
    secrets: Arc<dyn SecretSource>,
) -> Result<Arc<dyn Tracker>, TrackerError> {
    match cfg.backend {
        TrackerBackend::Local => Ok(Arc::new(
            LocalTracker::new(root.join(&cfg.dir)).with_prefix(&cfg.prefix),
        )),
        TrackerBackend::Github => open_github(cfg, root, secrets).await,
        TrackerBackend::Jira => {
            for (key, v) in [
                ("tracker.auth.email", &cfg.auth.email),
                ("tracker.auth.token", &cfg.auth.token),
            ] {
                if v.is_empty() {
                    return Err(TrackerError::Other(format!(
                        "{key} is required for backend jira"
                    )));
                }
            }
            let (token_ref, email_ref) = (cfg.auth.token.clone(), cfg.auth.email.clone());
            // `op read` can wait on a 1Password prompt: keep it off the async threads
            let (token, email) = tokio::task::spawn_blocking(move || {
                let token = secrets.read(&token_ref)?;
                let email = if email_ref.starts_with("op://") {
                    secrets.read(&email_ref)?
                } else {
                    email_ref
                };
                Ok::<_, TrackerError>((token, email))
            })
            .await
            .map_err(|e| TrackerError::Other(format!("token lookup task failed: {e}")))??;
            Ok(Arc::new(JiraTracker::new(
                cfg.base_url.clone(),
                cfg.project_key.clone(),
                email,
                token,
                cfg.ready_label.clone(),
                cfg.states.clone(),
            )))
        }
        TrackerBackend::Linear => {
            let token_ref = cfg.auth.token.clone();
            // `op read` can wait on a 1Password prompt: keep it off the async threads
            let key = tokio::task::spawn_blocking(move || secrets.read(&token_ref))
                .await
                .map_err(|e| TrackerError::Other(format!("token lookup task failed: {e}")))??;
            Ok(Arc::new(LinearTracker::new(
                key,
                cfg.team.clone(),
                cfg.ready_label.clone(),
                cfg.states.clone(),
                (!cfg.base_url.is_empty()).then(|| cfg.base_url.clone()),
            )))
        }
    }
}

/// `tracker.repo` (`owner/name` or a GitHub URL), else the project's `origin` remote.
async fn github_repo(cfg: &TrackerCfg, root: &Path) -> Result<RepoRef, TrackerError> {
    let configured = cfg.repo.trim();
    if !configured.is_empty() {
        if let Some((o, n)) = configured.split_once('/')
            && !o.is_empty()
            && !n.is_empty()
            && !n.contains('/')
            && !configured.contains(':')
        {
            return Ok(RepoRef {
                owner: o.into(),
                name: n.trim_end_matches(".git").into(),
            });
        }
        return RepoRef::from_remote(configured).ok_or_else(|| {
            TrackerError::Other(format!("tracker.repo {configured:?} is not owner/name"))
        });
    }
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["remote", "get-url", "origin"])
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .map_err(|e| TrackerError::Other(format!("git remote get-url origin: {e}")))?;
    let url = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if !out.status.success() {
        return Err(TrackerError::Other(
            "tracker.repo is not set and the project has no origin remote".into(),
        ));
    }
    RepoRef::from_remote(&url).ok_or_else(|| {
        TrackerError::Other("tracker.repo is not set and origin is not a github.com remote".into())
    })
}

async fn open_github(
    cfg: &TrackerCfg,
    root: &Path,
    secrets: Arc<dyn SecretSource>,
) -> Result<Arc<dyn Tracker>, TrackerError> {
    let repo = github_repo(cfg, root).await?;
    let reference = (!cfg.auth.token.trim().is_empty()).then(|| cfg.auth.token.trim().to_string());
    // `op read` can wait on a 1Password prompt: keep it off the async threads
    let token =
        tokio::task::spawn_blocking(move || secrets::github_token(&*secrets, reference.as_deref()))
            .await
            .map_err(|e| TrackerError::Other(format!("token lookup task failed: {e}")))??;
    // `tracker.base_url` is Jira only; only the env override moves the GitHub API
    let base = std::env::var("FLEET_GITHUB_API")
        .ok()
        .filter(|b| !b.is_empty());
    Ok(Arc::new(GithubTracker::new(
        repo,
        token,
        cfg.ready_label.clone(),
        base,
    )?))
}
