//! Token totals of an opencode session, read from a copy of its db.

use std::path::Path;

use ::turso::{Builder, Value};
use serde_json::Value as Json;

use super::DbCopy;
use crate::Result;
use crate::store::Tokens;

/// The session's totals from `session_v2` (`tokens_*` columns); dbs without the row fall back
/// to the sum of assistant rows of `session_message`, then of the legacy `message`.
/// `None` when the db, the session or any assistant row is missing.
pub async fn opencode_tokens(db: &Path, session: &str) -> Result<Option<Tokens>> {
    if !db.is_file() || session.is_empty() {
        return Ok(None);
    }
    let copy = DbCopy::of(db)?;
    let database = Builder::new_local(&copy.db.to_string_lossy())
        .build()
        .await?;
    let conn = database.connect()?;
    // the per-session total opencode keeps; message and step sums miss title and compaction calls
    if let Ok(mut rows) = conn
        .query(
            "SELECT tokens_input, tokens_output, tokens_cache_read, tokens_cache_write \
             FROM session_v2 WHERE id = ?1",
            ::turso::params_from_iter(vec![Value::Text(session.into())]),
        )
        .await
        && let Ok(Some(row)) = rows.next().await
    {
        let n = |i: usize| match row.get_value(i) {
            Ok(Value::Integer(v)) => u64::try_from(v).unwrap_or(0),
            _ => 0,
        };
        return Ok(Some(Tokens {
            input: n(0),
            output: n(1),
            cache_read: n(2),
            cache_write: n(3),
        }));
    }
    // fallbacks: assistant rows of `session_message`, then the legacy `message` table
    let queries = [
        (
            "SELECT data FROM session_message WHERE session_id = ?1 AND type = 'assistant'",
            false,
        ),
        ("SELECT data FROM message WHERE session_id = ?1", true),
    ];
    for (sql, check_role) in queries {
        // a table this opencode version does not have is an error here, not a failure
        let Ok(mut rows) = conn
            .query(
                sql,
                ::turso::params_from_iter(vec![Value::Text(session.into())]),
            )
            .await
        else {
            continue;
        };
        let mut sum = Tokens::default();
        let mut found = false;
        while let Some(row) = rows.next().await? {
            let Value::Text(data) = row.get_value(0)? else {
                continue;
            };
            let Ok(j) = serde_json::from_str::<Json>(&data) else {
                continue;
            };
            if check_role && j.get("role").and_then(Json::as_str) != Some("assistant") {
                continue;
            }
            let t = j.get("tokens");
            let n = |path: &[&str]| {
                path.iter()
                    .try_fold(t?, |v, k| v.get(k))
                    .and_then(Json::as_u64)
            };
            if t.is_none() {
                continue;
            }
            found = true;
            sum.input += n(&["input"]).unwrap_or(0);
            sum.output += n(&["output"]).unwrap_or(0);
            sum.cache_read += n(&["cache", "read"]).unwrap_or(0);
            sum.cache_write += n(&["cache", "write"]).unwrap_or(0);
        }
        if found {
            return Ok(Some(sum));
        }
    }
    Ok(None)
}

/// [`opencode_tokens`] minus the baseline (`input + output` at launch): the launch's own
/// tokens. The baseline comes off input first, then output; cache totals are kept whole.
pub async fn tokens_since(db: &Path, session: &str, base: i64) -> Result<Option<Tokens>> {
    Ok(opencode_tokens(db, session).await?.map(|mut t| {
        let mut left = u64::try_from(base).unwrap_or(0);
        let from_in = left.min(t.input);
        t.input -= from_in;
        left -= from_in;
        t.output = t.output.saturating_sub(left);
        t
    }))
}
