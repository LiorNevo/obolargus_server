//! Per-conversation queued-turn dispatch.

use uuid::Uuid;

use obolargus_core::morpheus::persistence;

use crate::AppState;

/// Starts queued turns for a conversation, one at a time.
///
/// The scheduler is idempotent: if another loop already holds the active turn,
/// `claim_next_turn` returns `None` and this loop exits.
pub fn kick(state: AppState, conversation_id: Uuid) {
    tokio::spawn(async move {
        let Some(pool) = state.pool.clone() else {
            return;
        };
        loop {
            match persistence::has_active_compaction(&pool, conversation_id).await {
                Ok(true) => break,
                Err(error) => {
                    tracing::warn!(%error, conversation_id = %conversation_id, "morpheus scheduler compaction check failed");
                    break;
                }
                Ok(false) => {}
            }
            let Ok(permit) = state.morpheus.semaphore.clone().acquire_owned().await else {
                break;
            };
            match persistence::claim_next_turn(&pool, conversation_id).await {
                Ok(Some(turn)) => {
                    crate::morpheus::engine::run(state.clone(), turn).await;
                    drop(permit);
                }
                Ok(None) => {
                    drop(permit);
                    break;
                }
                Err(error) => {
                    tracing::warn!(%error, conversation_id = %conversation_id, "morpheus scheduler claim failed");
                    drop(permit);
                    break;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn kick_without_a_pool_returns_immediately() {
        let state = crate::AppState::new(crate::config::AppConfig::default(), None).expect("state");
        kick(state, Uuid::new_v4());
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn kick_with_an_empty_queue_exits_cleanly() {
        let Some((pool, _guard)) = obolargus_core::common::tx_pool().await else {
            return;
        };
        let state = crate::AppState::new(crate::config::AppConfig::default(), Some(pool.clone()))
            .expect("state");
        let conversation =
            persistence::create_conversation(&pool, "scheduler-test", Uuid::new_v4())
                .await
                .expect("conversation");
        kick(state, conversation.id);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}
