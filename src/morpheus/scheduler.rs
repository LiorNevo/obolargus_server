//! Per-conversation queued-turn dispatch.

use std::time::Duration;

use uuid::Uuid;

use obolargus_core::morpheus::model::TurnStatus;
use obolargus_core::morpheus::persistence;

use crate::AppState;

/// How often expired approvals are swept when no turn is driving itself.
const APPROVAL_SWEEP: Duration = Duration::from_secs(15);

/// Expires overdue approvals and resumes turns that are only waiting on them.
pub async fn expiry_loop(state: AppState, mut shutdown: tokio::sync::watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if let Some(pool) = state.pool.as_ref()
            && let Ok(turns) = persistence::expire_overdue_approvals(pool).await
        {
            for turn_id in turns {
                let Ok(pending) = persistence::list_pending_approvals(pool, turn_id).await else {
                    continue;
                };
                if !pending.is_empty() {
                    continue;
                }
                let Ok(turn) = persistence::get_turn(pool, turn_id).await else {
                    continue;
                };
                if turn.status != TurnStatus::AwaitingApproval.as_str() {
                    continue;
                }
                let _ = persistence::set_turn_status(
                    pool,
                    turn_id,
                    TurnStatus::Running.as_str(),
                    None,
                    None,
                    None,
                )
                .await;
                crate::morpheus::engine::resume(state.clone(), turn_id);
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(APPROVAL_SWEEP) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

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
            match persistence::has_running_compaction(&pool, conversation_id).await {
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
                    continue;
                }
                Ok(None) => {
                    drop(permit);
                }
                Err(error) => {
                    tracing::warn!(%error, conversation_id = %conversation_id, "morpheus scheduler claim failed");
                    drop(permit);
                    break;
                }
            }
            match persistence::claim_queued_compaction(&pool, conversation_id).await {
                Ok(Some(compaction)) => {
                    crate::morpheus::compaction::run_queued(
                        state.clone(),
                        pool.clone(),
                        conversation_id,
                        compaction.id,
                    )
                    .await;
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(%error, conversation_id = %conversation_id, "morpheus scheduler compaction claim failed");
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

    #[tokio::test]
    async fn expiry_loop_expires_and_resumes_a_waiting_turn() {
        let Some((pool, _guard)) = obolargus_core::common::tx_pool().await else {
            return;
        };
        let state = crate::AppState::new(crate::config::AppConfig::default(), Some(pool.clone()))
            .expect("state");
        let conversation = persistence::create_conversation(&pool, "expiry-test", Uuid::new_v4())
            .await
            .expect("conversation");
        let (_, _, turn) =
            persistence::create_turn(&pool, "expiry-test", conversation.id, "hello", "client-1")
                .await
                .expect("turn");
        persistence::set_turn_status(
            &pool,
            turn.id,
            TurnStatus::AwaitingApproval.as_str(),
            None,
            None,
            None,
        )
        .await
        .expect("awaiting status");
        let approval = persistence::create_approval(
            &pool,
            turn.id,
            "tool",
            Uuid::new_v4(),
            "context",
            0,
            state.config.morpheus_max_pending_approvals,
        )
        .await
        .expect("expired approval");

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(expiry_loop(state, shutdown_rx));
        for _ in 0..100 {
            if persistence::get_approval(&pool, approval.id)
                .await
                .expect("approval")
                .status
                == "expired"
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            persistence::get_approval(&pool, approval.id)
                .await
                .expect("approval")
                .status,
            "expired"
        );
        shutdown_tx.send(true).expect("shutdown");
        tokio::time::timeout(std::time::Duration::from_secs(3), handle)
            .await
            .expect("loop stopped")
            .expect("loop task");
    }
}
