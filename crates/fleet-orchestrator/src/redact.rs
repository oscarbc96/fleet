//! Secret redaction for notes, questions and logs. Hand-written matchers, no regex crate.

const MASK: &str = "[redacted]";

fn is_alnum(b: u8) -> bool {
    b.is_ascii_alphanumeric()
}

/// Length of the run starting at `from` whose bytes satisfy `ok`.
fn run_len(b: &[u8], from: usize, ok: impl Fn(u8) -> bool) -> usize {
    b[from..].iter().take_while(|c| ok(**c)).count()
}

/// Length of a secret token starting at `i`, or None.
fn token_at(b: &[u8], i: usize) -> Option<usize> {
    let rest = &b[i..];
    let boundary = i == 0 || !is_alnum(b[i - 1]);
    if boundary && (rest.starts_with(b"AKIA") || rest.starts_with(b"ASIA")) {
        let n = run_len(b, i + 4, |c| c.is_ascii_uppercase() || c.is_ascii_digit());
        if n >= 16 {
            return Some(4 + n);
        }
    }
    if boundary {
        for p in [&b"ghp_"[..], b"gho_", b"ghu_", b"ghs_", b"ghr_"] {
            if rest.starts_with(p) {
                let n = run_len(b, i + 4, |c| is_alnum(c) || c == b'_');
                if n >= 20 {
                    return Some(4 + n);
                }
            }
        }
    }
    if rest.starts_with(b"github_pat_") {
        let n = run_len(b, i + 11, |c| is_alnum(c) || c == b'_');
        if n >= 20 {
            return Some(11 + n);
        }
    }
    if boundary && rest.starts_with(b"sk-") {
        let n = run_len(b, i + 3, |c| is_alnum(c) || c == b'_' || c == b'-');
        if n >= 16 {
            return Some(3 + n);
        }
    }
    if boundary
        && rest.len() > 5
        && rest.starts_with(b"xox")
        && b"bpars".contains(&rest[3])
        && rest[4] == b'-'
    {
        let n = run_len(b, i + 5, |c| is_alnum(c) || c == b'-');
        if n >= 8 {
            return Some(5 + n);
        }
    }
    None
}

/// Replace secret shapes with `[redacted]`. Private key blocks are dropped whole.
pub fn redact(text: &str) -> String {
    const BEGIN: &str = "-----BEGIN ";
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while !rest.is_empty() {
        if rest.starts_with(BEGIN) {
            let head_end = rest[BEGIN.len()..]
                .find("-----")
                .map(|n| BEGIN.len() + n + 5);
            if let Some(h) = head_end
                && rest[BEGIN.len()..h].contains("PRIVATE KEY")
            {
                let end = match rest[h..].find("-----END ") {
                    Some(n) => {
                        let after = h + n + "-----END ".len();
                        rest[after..]
                            .find("-----")
                            .map(|m| after + m + 5)
                            .unwrap_or(rest.len())
                    }
                    None => rest.len(),
                };
                out.push_str(MASK);
                rest = &rest[end..];
                continue;
            }
        }
        // Token matchers need the byte before the cursor for boundaries; use the full text.
        let consumed = text.len() - rest.len();
        match token_at(text.as_bytes(), consumed) {
            Some(n) => {
                out.push_str(MASK);
                rest = &rest[n..];
            }
            None => {
                let ch = rest.chars().next().unwrap();
                out.push(ch);
                rest = &rest[ch.len_utf8()..];
            }
        }
    }
    out
}
