//! Error-text classes of a worker's output, with the regexes of the shell version of the
//! supervisor, in the same order: refusal, credits, auth, rate limit, network.

use std::sync::LazyLock;

use regex::Regex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextClass {
    Refusal,
    Credits,
    Auth,
    RateLimit,
    Network,
    None,
}

impl TextClass {
    /// The failure kind recorded for the class.
    pub fn kind(self) -> &'static str {
        match self {
            TextClass::Refusal => "refusal",
            TextClass::Credits => "billing_error",
            TextClass::Auth => "authentication_failed",
            TextClass::RateLimit => "rate_limit",
            TextClass::Network => "network",
            TextClass::None => "unknown",
        }
    }
}

fn ci(p: &str) -> Regex {
    Regex::new(&format!("(?mi){p}")).expect("valid regex")
}

static REFUSAL: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"safeguards (flagged|stopped)|can.t respond to this message with|model_refusal|usage policy violation",
    )
});
static CREDITS: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"credit balance (is )?too low|monthly spend limit|insufficient (account funds|balance|credits)|QuotaExceeded|provider\.quota|out of credits|payment required|billing (issue|error)|usage limit exceeded|free usage limit reached",
    )
});
static AUTH: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"authentication_error|invalid (x-)?api[ _-]?key|please run /login|login expired|session expired|oauth token (has )?(expired|revoked)|not logged in|failed to authenticate|401 unauthorized|unauthorized \(401\)",
    )
});
static RATE: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"rate[ _-]?limit|limit reached|hit your ([[:alnum:]-]+ )?limit|usage limit|too many requests|(^|[^0-9])429([^0-9]|$)|overloaded_error",
    )
});
static NETWORK: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"ENOTFOUND|ECONNREFUSED|ECONNRESET|ETIMEDOUT|getaddrinfo|unable to connect|network error|fetch failed|connection error|socket hang up|could not resolve host|connection refused|overloaded|(^|[^0-9])529([^0-9]|$)",
    )
});
static OC_QUOTA: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)QuotaExceeded|provider\.quota|usage limit (exceeded|reached)|Insufficient (account funds|balance)|workspace not found|Model unavailable")
        .expect("valid regex")
});
static OC_NETWORK: LazyLock<Regex> = LazyLock::new(|| {
    ci(
        r"ECONNRESET|ECONNREFUSED|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|EHOSTUNREACH|ENETUNREACH|fetch failed|socket hang up|network|connection (error|refused|reset|closed)|unable to connect|timed out|rate.?limit|too many requests|overloaded|(^|[^0-9])429([^0-9]|$)",
    )
});

/// The first matching class, in the order refusal, credits, auth, rate limit, network.
pub fn classify_text(text: &str) -> TextClass {
    if REFUSAL.is_match(text) {
        TextClass::Refusal
    } else if CREDITS.is_match(text) {
        TextClass::Credits
    } else if AUTH.is_match(text) {
        TextClass::Auth
    } else if RATE.is_match(text) {
        TextClass::RateLimit
    } else if NETWORK.is_match(text) {
        TextClass::Network
    } else {
        TextClass::None
    }
}

/// An opencode quota or account error (case sensitive, like the shell loop).
pub fn oc_quota(text: &str) -> bool {
    OC_QUOTA.is_match(text)
}

/// An opencode network or rate limit error that is not the worker's failure.
pub fn oc_network(text: &str) -> bool {
    OC_NETWORK.is_match(text)
}
