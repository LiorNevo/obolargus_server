//! SC-011 context-meter accuracy against provider-reported usage.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_core::morpheus::usage::ProviderUsage;
use obolargus_server::config::AppConfig;
use obolargus_server::{AppState, router};

#[tokio::test]
async fn projected_usage_tracks_the_latest_provider_anchor() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "usage-accuracy";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        morpheus_actor_id: owner.to_string(),
        morpheus_context_window_tokens: 100_000,
        ..AppConfig::default()
    };
    let model = config.morpheus_model.clone();
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    let (_user, agent, turn) =
        persistence::create_turn(&pool, owner, conversation.id, "Question", "usage-1")
            .await
            .expect("turn");
    persistence::set_message_content(&pool, agent.id, "Answer")
        .await
        .expect("content");
    let usage = ProviderUsage {
        input_tokens: 20_000,
        cached_tokens: 5_000,
        output_tokens: 1_000,
        reasoning_tokens: 500,
        total_tokens: 26_500,
    };
    persistence::insert_usage(
        &pool,
        conversation.id,
        turn.id,
        agent.id,
        1,
        &model,
        usage,
        json!({"prompt_tokens": 20000}),
    )
    .await
    .expect("usage");
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/conversations/{}", conversation.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("detail");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes(),
    )
    .expect("json");
    let usage = &body["context_usage"];
    assert_eq!(usage["source"], "provider");
    assert_eq!(usage["measured_tokens"], 26_500);
    assert_eq!(usage["total_tokens"], 26_500);
    assert_eq!(usage["known_window"], true);
    let ceiling = usage["ceiling_tokens"].as_f64().expect("ceiling");
    let percentage = usage["percentage"].as_f64().expect("percentage");
    let implied = percentage / 100.0 * ceiling;
    assert!(
        (implied - 26_500.0).abs() / 26_500.0 <= 0.10,
        "meter percentage must be within 10% of the provider anchor"
    );
}
