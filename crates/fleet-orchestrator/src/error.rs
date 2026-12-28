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
    /// The database is busy or locked by another writer: passes on its own.
    #[error("database busy: {0}")]
    Busy(String),
    /// No account can take the replacement of a live worker right now.
    #[error("{0}")]
    Held(String),
    /// The terminal (Rex) failed or could not be reached.
    #[error("{0}")]
    Terminal(String),
    /// The forge refused a merge for a lasting reason (not mergeable, head moved).
    #[error("{0}")]
    MergeRefused(String),
    /// The forge answered 401: the token is stale.
    #[error("{0}")]
    Unauthorized(String),
    /// GitHub asked for a pause (403/429 with a rate limit): nothing is sent until `until`.
    #[error("GitHub rate limit, retry after {}", rfc3339(*until))]
    RateLimited { until: i64 },
    /// A worker host was not reached: nothing was sent.
    #[error("{0}")]
    HostAway(String),
    /// The worker host answered with an error; part of the work may be done.
    #[error("{0}")]
    HostRefused(String),
    /// Sent to a worker host, outcome unknown.
    #[error("{0}")]
    HostUnclear(String),
    /// `osascript` ran past its limit and was killed; the banner may have been shown.
    #[error("osascript did not finish within {0:?}, killed")]
    NotifyTimedOut(std::time::Duration),
    #[error(transparent)]
    Tracker(#[from] crate::tracker::TrackerError),
    /// `opencode auth switch` ran past its limit and was killed; a busy machine may make it.
    #[error("{0}")]
    LoginTimeout(String),
    #[error("{0}")]
    Other(String),
}

fn rfc3339(secs: i64) -> String {
    jiff::Timestamp::from_second(secs)
        .map(|t| t.to_string())
        .unwrap_or_else(|_| secs.to_string())
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// A failure that may pass on its own: Rex unreachable, a busy or locked database, an
    /// I/O hiccup. Decided by the error's type, never by its message: paths, branch names and
    /// worktree errors that merely contain a word like "lock" are permanent, and so are
    /// schema, decode and other database errors.
    pub fn is_transient(&self) -> bool {
        match self {
            Error::Terminal(_) | Error::Busy(_) | Error::HostAway(_) | Error::LoginTimeout(_) => {
                true
            }
            Error::Io { source, .. } => !matches!(
                source.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
            ),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_host_that_got_nothing_is_transient() {
        assert!(Error::HostAway("host vm down".into()).is_transient());
        assert!(!Error::HostRefused("host vm: closed".into()).is_transient());
        assert!(!Error::HostUnclear("spawn: timed out".into()).is_transient());
        assert_eq!(
            Error::HostAway("host vm down".into()).to_string(),
            "host vm down"
        );
    }

    #[test]
    fn transient_is_typed_not_substring() {
        assert!(Error::Terminal("rex unreachable".into()).is_transient());
        assert!(Error::Busy("database is locked".into()).is_transient());
        assert!(!Error::Other("branch fix-blocker already exists".into()).is_transient());
        assert!(!Error::Other("worktree path /tmp/lock-dir is busy".into()).is_transient());
        assert!(!Error::Other("no capacity".into()).is_transient());
        assert!(!Error::Db("unknown state `x` in database".into()).is_transient());
        assert!(!Error::Db("database is locked".into()).is_transient());
        assert!(!Error::NotFound("run".into()).is_transient());
        assert!(!Error::Constraint("x".into()).is_transient());
        let nf = std::io::Error::from(std::io::ErrorKind::NotFound);
        assert!(
            !Error::Io {
                path: "a".into(),
                source: nf
            }
            .is_transient()
        );
        let other = std::io::Error::other("hiccup");
        assert!(
            Error::Io {
                path: "a".into(),
                source: other
            }
            .is_transient()
        );
    }
}
