use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("an open run already exists for this project, ticket and kind")]
    RunExists,
    #[error("not found: {0}")]
    NotFound(String),
    #[error(transparent)]
    Transition(#[from] crate::state::TransitionError),
    #[error("constraint violated: {0}")]
    Constraint(String),
    #[error("database error: {0}")]
    Db(String),
    /// The terminal (Rex) failed or could not be reached.
    #[error("{0}")]
    Terminal(String),
    /// The forge refused a merge for a lasting reason (not mergeable, head moved).
    #[error("{0}")]
    MergeRefused(String),
    /// The forge answered 401: the token is stale.
    #[error("{0}")]
    Unauthorized(String),
    #[error(transparent)]
    Tracker(#[from] crate::tracker::TrackerError),
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;
