//! SC-004 manual compaction timing.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;
use uuid::Uuid;

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::persistence;
use obolargus_server::config::AppConfig;
use obolargus_server::{AppState, router};

#[tokio::test]
async fn manual_compaction_reaches_running_quickly_and_terminates_within_timeout() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let summary = [
        "## Objective",
        "- x",
        "## Requirements",
        "- x",
        "## Decisions",
        "- x",
        "## Work State",
        "### Completed",
        "- x",
        "### Active",
        "- x",
        "### Blocked",
        "- x",
        "## Next Move",
        "- x",
        "## Relevant Workspace Context",
        "- x",
        "## Important Constraints",
        "- x",
    ]
    .join("\n");
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_delay(std::time::Duration::from_millis(300))
                .set_body_json(json!({
                    "choices": [{"message": {"content": summary}}]
                })),
        )
        .mount(&provider)
        .await;
    let owner = "timing-owner";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_keep_tokens: 10,
        morpheus_compaction_timeout_seconds: 5,
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    for index in 0..4 {
        let (_user, agent, turn) = persistence::create_turn(
            &pool,
            owner,
            conversation.id,
            &format!("Question {index}"),
            &format!("timing-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(&pool, agent.id, "Answer")
            .await
            .expect("content");
        persistence::set_message_status(&pool, agent.id, "complete", None, None)
            .await
            .expect("complete");
        persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
    }
    let started = std::time::Instant::now();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/compact",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": "timing"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: serde_json::Value = serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes(),
    )
    .expect("json");
    let id: Uuid = body["id"].as_str().expect("id").parse().expect("uuid");
    let mut running_at = None;
    let mut terminal_at = None;
    for _ in 0..200 {
        let record = persistence::get_compaction(&pool, id)
            .await
            .expect("record")
            .expect("compaction");
        if record.status == "running" && running_at.is_none() {
            running_at = Some(started.elapsed());
        }
        if matches!(record.status.as_str(), "completed" | "failed" | "cancelled") {
            terminal_at = Some(started.elapsed());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        running_at.is_some_and(|elapsed| elapsed <= std::time::Duration::from_secs(1)),
        "compaction must reach running within 1s"
    );
    assert!(
        terminal_at.is_some_and(|elapsed| elapsed <= std::time::Duration::from_secs(5)),
        "compaction must terminate within the configured timeout"
    );
}
