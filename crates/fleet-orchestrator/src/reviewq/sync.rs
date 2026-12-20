//! Move queued PR items to `merged` or `closed` once GitHub says so.

use crate::Result;
use crate::forge::{Forge, PrState};
use crate::store::{ReviewFilter, ReviewKind, ReviewState, ReviewUpdate, Store};

use super::parse_pr_url;

/// Pending or changes `pr` items whose URL parses: `Merged` -> `merged`, `Closed` -> `closed`.
/// Returns how many moved. An item the forge cannot answer for is left for the next pass.
pub async fn pass(store: &dyn Store, forge: &dyn Forge) -> Result<u32> {
    let items = store
        .list_review_items(ReviewFilter {
            states: vec![ReviewState::Pending, ReviewState::Changes],
            ..Default::default()
        })
        .await?;
    let mut moved = 0;
    for i in items.into_iter().filter(|i| i.kind == ReviewKind::Pr) {
        let Some((repo, n)) = parse_pr_url(&i.url) else {
            continue;
        };
        let state = match forge.pr_state(&repo, n).await {
            Ok(PrState::Merged) => ReviewState::Merged,
            Ok(PrState::Closed) => ReviewState::Closed,
            Ok(PrState::Open) => continue,
            Err(e) => {
                tracing::warn!(error = %e, url = %i.url, "review sync: could not read the PR state");
                continue;
            }
        };
        store
            .update_review_item(
                i.id,
                ReviewUpdate {
                    state: Some(state),
                    ..Default::default()
                },
            )
            .await?;
        moved += 1;
    }
    Ok(moved)
}

/// True when any pending or changes `pr` item could be synced.
pub async fn has_work(store: &dyn Store) -> bool {
    store
        .list_review_items(ReviewFilter {
            states: vec![ReviewState::Pending, ReviewState::Changes],
            ..Default::default()
        })
        .await
        .map(|v| {
            v.iter()
                .any(|i| i.kind == ReviewKind::Pr && parse_pr_url(&i.url).is_some())
        })
        .unwrap_or(false)
}
