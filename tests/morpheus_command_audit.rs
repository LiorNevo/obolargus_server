//! Command metadata and transcript privacy checks.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_server::config::AppConfig;
use obolargus_server::{AppState, router};

async fn body_json(response: axum::response::Response) -> Value {
    serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes(),
    )
    .expect("json")
}

#[tokio::test]
async fn command_metadata_records_only_the_name() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "command-audit-owner";
    let app = router(
        AppState::new(
            AppConfig {
                morpheus_enabled: true,
                omniroute_api_key: "test-key".to_string(),
                morpheus_actor_id: owner.to_string(),
                ..AppConfig::default()
            },
            Some(pool.clone()),
        )
        .expect("state"),
    );
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/messages",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "content": "Review AAPL against policy.",
                        "client_message_id": "command-audit-1",
                        "command_name": "review",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body = body_json(response).await;
    let metadata = &body["message"]["metadata"];
    assert_eq!(metadata["command_name"], "review");
    assert!(!metadata.to_string().contains("AAPL"));
    let messages = persistence::list_messages(&pool, conversation.id, 10)
        .await
        .expect("messages")
        .0;
    let user = messages
        .iter()
        .find(|message| message.role == "user")
        .expect("user");
    assert_eq!(user.metadata["command_name"], "review");
    assert_eq!(user.content, "Review AAPL against policy.");
}
