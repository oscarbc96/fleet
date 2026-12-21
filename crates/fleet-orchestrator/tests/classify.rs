use fleet_orchestrator::classify::{TextClass, classify_text, oc_network, oc_quota};

#[test]
fn classify_order_refusal_first() {
    assert_eq!(
        classify_text("safeguards flagged this, status 429"),
        TextClass::Refusal
    );
}

#[test]
fn refusal_samples() {
    for s in [
        "Safeguards stopped the request",
        "I can't respond to this message with that",
        "model_refusal",
        "usage policy violation",
    ] {
        assert_eq!(classify_text(s), TextClass::Refusal, "{s}");
    }
}

#[test]
fn credits_samples() {
    for s in [
        "Credit balance is too low",
        "monthly spend limit reached",
        "Insufficient account funds",
        "QuotaExceeded: monthly token quota",
        "402 payment required",
        "free usage limit reached",
    ] {
        assert_eq!(classify_text(s), TextClass::Credits, "{s}");
    }
}

#[test]
fn auth_samples() {
    for s in [
        "authentication_error",
        "Invalid API key",
        "please run /login",
        "OAuth token has expired",
        "401 Unauthorized",
        "Unauthorized (401)",
    ] {
        assert_eq!(classify_text(s), TextClass::Auth, "{s}");
    }
}

#[test]
fn ratelimit_samples() {
    for s in [
        "rate_limit_error",
        "You hit your five-hour limit",
        "Too many requests",
        "HTTP 429",
        "overloaded_error",
    ] {
        assert_eq!(classify_text(s), TextClass::RateLimit, "{s}");
    }
    assert_eq!(classify_text("code 14290"), TextClass::None);
}

#[test]
fn network_samples() {
    for s in [
        "getaddrinfo ENOTFOUND api.example.org",
        "fetch failed",
        "socket hang up",
        "server overloaded",
        "status 529",
    ] {
        assert_eq!(classify_text(s), TextClass::Network, "{s}");
    }
}

#[test]
fn none_and_kinds() {
    assert_eq!(classify_text("all good"), TextClass::None);
    let kinds = [
        (TextClass::Credits, "billing_error"),
        (TextClass::Auth, "authentication_failed"),
        (TextClass::RateLimit, "rate_limit"),
        (TextClass::Network, "network"),
        (TextClass::Refusal, "refusal"),
        (TextClass::None, "unknown"),
    ];
    for (c, k) in kinds {
        assert_eq!(c.kind(), k);
    }
}

#[test]
fn matches_on_any_line() {
    assert_eq!(classify_text("ok\nstatus 429\nmore"), TextClass::RateLimit);
}

#[test]
fn oc_quota_matches_bash_samples() {
    for s in [
        "QuotaExceeded: monthly",
        "usage limit exceeded",
        "usage limit reached",
        "Insufficient account funds",
        "Insufficient balance",
        "workspace not found",
        "Model unavailable",
    ] {
        assert!(oc_quota(s), "{s}");
    }
    assert!(!oc_quota("quotaexceeded"), "case sensitive like the loop");
    assert!(!oc_quota("fine"));
}

#[test]
fn oc_network_matches_bash_samples() {
    for s in [
        "ECONNRESET",
        "fetch failed",
        "Connection refused",
        "request timed out",
        "Rate limit reached",
        "Too Many Requests",
        "status=429",
        "EAI_AGAIN",
    ] {
        assert!(oc_network(s), "{s}");
    }
    assert!(!oc_network("status=4290"));
    assert!(!oc_network("fine"));
}

#[test]
fn provider_quota_is_quota_and_credits() {
    let t = "error.type = provider.quota";
    assert!(oc_quota(t));
    assert_eq!(classify_text(t), TextClass::Credits);
    assert_eq!(classify_text(t).kind(), "billing_error");
}
