//! Stored-conversation and owner-isolation regressions for the rig runtime.
//!
//! Cites `data-model.md: Conversation.owner_id`,
//! `Conversation.client_conversation_id`, `Conversation.next_message_seq`,
//! `Message.client_message_id`, `Message.seq`, `Message.role`, `Message.kind`,
//! and `Compaction.boundary_seq`. Self-skips without a test database.

use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;

#[tokio::test]
async fn stored_conversations_stay_readable_and_owner_scoped() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = format!("rig-stored-{}", Uuid::new_v4());
    let other_owner = format!("rig-other-{}", Uuid::new_v4());
    let client_id = Uuid::new_v4();
    let conversation = persistence::create_conversation(&pool, &owner, client_id)
        .await
        .expect("conversation");
    let replay = persistence::get_conversation_by_client(&pool, &owner, client_id)
        .await
        .expect("stored conversation");
    assert_eq!(replay.id, conversation.id);
    assert_eq!(replay.owner_id, owner);

    let (_, _, turn) = persistence::create_turn(
        &pool,
        &owner,
        conversation.id,
        "stored question",
        &Uuid::new_v4().to_string(),
    )
    .await
    .expect("turn");
    let (messages, _) = persistence::list_messages(&pool, conversation.id, 200)
        .await
        .expect("messages");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, "user");
    assert_eq!(messages[1].role, "agent");
    assert_eq!(messages[0].seq + 1, messages[1].seq);
    assert_eq!(turn.user_message_id, messages[0].id);
    assert_eq!(turn.agent_message_id, messages[1].id);

    let foreign = persistence::get_conversation(&pool, &other_owner, conversation.id).await;
    assert!(
        foreign.is_err(),
        "another owner must not read the conversation"
    );
}
