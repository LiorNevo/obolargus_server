//! Compaction failure, timeout, and cancellation paths.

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

async fn seed(pool: &sqlx::PgPool, owner: &str, conversation: Uuid) {
    for index in 0..4 {
        let (_user, agent, turn) = persistence::create_turn(
            pool,
            owner,
            conversation,
            &format!("Question {index}"),
            &format!("failure-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(pool, agent.id, "Answer")
            .await
            .expect("content");
        persistence::set_message_status(pool, agent.id, "complete", None, None)
            .await
            .expect("complete");
        persistence::set_turn_status(pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
    }
}

async fn wait_completed(
    pool: &sqlx::PgPool,
    id: Uuid,
) -> obolargus_core::morpheus::model::CompactionRecord {
    for _ in 0..120 {
        let record = persistence::get_compaction(pool, id)
            .await
            .expect("record")
            .expect("compaction");
        if matches!(record.status.as_str(), "completed" | "failed" | "cancelled") {
            return record;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("compaction did not finish");
}

async fn start(
    pool: &sqlx::PgPool,
    owner: &str,
    provider: &str,
    timeout: u64,
) -> (axum::Router, Uuid, Uuid) {
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{provider}/v1"),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_keep_tokens: 20,
        morpheus_compaction_timeout_seconds: timeout,
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed(pool, owner, conversation.id).await;
    (app, conversation.id, Uuid::new_v4())
}

#[tokio::test]
async fn invalid_summaries_fail_the_checkpoint() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": "not the template"}}]
        })))
        .mount(&provider)
        .await;
    let (app, conversation_id, _) = start(&pool, "compaction-failure", &provider.uri(), 10).await;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/compact"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": "invalid"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let id: Uuid = body_json(response).await["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("uuid");
    let record = wait_completed(&pool, id).await;
    assert_eq!(record.status, "failed");
    assert_eq!(record.error_code.as_deref(), Some("compaction_failed"));
}

#[tokio::test]
async fn summary_timeouts_fail_the_checkpoint() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_delay(std::time::Duration::from_secs(3))
                .set_body_json(json!({"choices": [{"message": {"content": "late"}}]})),
        )
        .mount(&provider)
        .await;
    let (app, conversation_id, _) = start(&pool, "compaction-timeout", &provider.uri(), 1).await;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/compact"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": "timeout"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let id: Uuid = body_json(response).await["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("uuid");
    let record = wait_completed(&pool, id).await;
    assert_eq!(record.status, "failed");
    assert_eq!(record.error_code.as_deref(), Some("provider_timeout"));
}

#[tokio::test]
async fn stopping_a_manual_compaction_is_idempotent_and_keeps_the_cancelled_state() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_delay(std::time::Duration::from_secs(3))
                .set_body_json(json!({"choices": [{"message": {"content": "late"}}]})),
        )
        .mount(&provider)
        .await;
    let (app, conversation_id, _) = start(&pool, "compaction-stop", &provider.uri(), 10).await;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/compact"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": "stop"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    let id: Uuid = body_json(response).await["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("uuid");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    for _ in 0..2 {
        let stopped = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/morpheus/compactions/{id}/stop"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("stop");
        assert_eq!(stopped.status(), StatusCode::OK);
        assert_eq!(body_json(stopped).await["status"], "cancelled");
    }
    let record = persistence::get_compaction(&pool, id)
        .await
        .expect("record")
        .expect("compaction");
    assert_eq!(record.status, "cancelled");
}
