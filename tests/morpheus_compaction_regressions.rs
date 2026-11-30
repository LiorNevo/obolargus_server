//! Compaction regressions: transcript immutability, auto-off, and consolidation.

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

fn summary() -> String {
    [
        "## Objective",
        "- regression",
        "## Requirements",
        "- keep history",
        "## Decisions",
        "- checkpoint",
        "## Work State",
        "### Completed",
        "- seeded",
        "### Active",
        "- compacting",
        "### Blocked",
        "- none",
        "## Next Move",
        "- continue",
        "## Relevant Workspace Context",
        "- fixture",
        "## Important Constraints",
        "- no mutation",
    ]
    .join("\n")
}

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

async fn mock_provider() -> wiremock::MockServer {
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": summary()}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        })))
        .mount(&provider)
        .await;
    provider
}

async fn seed(pool: &sqlx::PgPool, owner: &str, conversation: Uuid, count: usize, offset: usize) {
    for index in 0..count {
        let (_user, agent, turn) = persistence::create_turn(
            pool,
            owner,
            conversation,
            &format!("Question {offset}-{index}"),
            &format!("client-{offset}-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(pool, agent.id, &format!("Answer {offset}-{index}"))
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

async fn compact(app: &axum::Router, conversation: Uuid, client_id: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation}/compact"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": client_id}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    let status = response.status();
    (status, body_json(response).await)
}

async fn wait(pool: &sqlx::PgPool, id: Uuid) {
    for _ in 0..120 {
        let record = persistence::get_compaction(pool, id)
            .await
            .expect("record")
            .expect("compaction");
        if matches!(record.status.as_str(), "completed" | "failed" | "cancelled") {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn compaction_never_mutates_the_transcript() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = mock_provider().await;
    let owner = "regression-owner";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_keep_tokens: 20,
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed(&pool, owner, conversation.id, 4, 0).await;
    let before = persistence::list_messages(&pool, conversation.id, 100)
        .await
        .expect("messages")
        .0;
    let (status, response) = compact(&app, conversation.id, "regression-1").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let id = response["id"].as_str().expect("id").parse().expect("uuid");
    wait(&pool, id).await;
    let after = persistence::list_messages(&pool, conversation.id, 100)
        .await
        .expect("messages")
        .0;
    assert_eq!(before.len(), after.len());
    assert_eq!(
        before
            .iter()
            .map(|m| (m.id, m.content.clone()))
            .collect::<Vec<_>>(),
        after
            .iter()
            .map(|m| (m.id, m.content.clone()))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn auto_off_still_allows_manual_compaction_and_a_second_consolidation() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = mock_provider().await;
    let owner = "regression-auto-off";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_auto: false,
        morpheus_compaction_keep_tokens: 20,
        ..AppConfig::default()
    };
    let app = router(AppState::new(config, Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed(&pool, owner, conversation.id, 4, 0).await;
    let (status, first) = compact(&app, conversation.id, "auto-off-1").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let first_id = first["id"].as_str().expect("id").parse().expect("uuid");
    wait(&pool, first_id).await;
    let first_record = persistence::get_compaction(&pool, first_id)
        .await
        .expect("record")
        .expect("compaction");
    assert_eq!(first_record.status, "completed");

    seed(&pool, owner, conversation.id, 3, 1).await;
    let (status, second) = compact(&app, conversation.id, "auto-off-2").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let second_id = second["id"].as_str().expect("id").parse().expect("uuid");
    wait(&pool, second_id).await;
    let second_record = persistence::get_compaction(&pool, second_id)
        .await
        .expect("record")
        .expect("compaction");
    assert_eq!(second_record.status, "completed");
    assert!(
        second_record.boundary_seq.unwrap_or_default()
            >= first_record.boundary_seq.unwrap_or_default()
    );
    let all = persistence::list_compactions(&pool, owner, conversation.id, 20)
        .await
        .expect("list");
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|record| record.status == "completed"));
}

#[test]
fn the_recent_compaction_guard_prevents_an_immediate_retrigger() {
    let state = obolargus_server::morpheus::state::MorpheusState::new(&AppConfig::default())
        .expect("state");
    let conversation = Uuid::new_v4();
    assert!(!state.compacted_recently(conversation));
    state.mark_recent_compaction(conversation);
    assert!(state.compacted_recently(conversation));
}

#[tokio::test]
async fn a_large_context_compacts_automatically_before_the_provider_call() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .and(wiremock::matchers::body_partial_json(
            json!({ "stream": false }),
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": summary()}}]
        })))
        .mount(&provider)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .and(wiremock::matchers::body_partial_json(json!({ "stream": true })))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Answer after compaction.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;
    let owner = "regression-auto";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_context_window_tokens: 2_000,
        morpheus_context_reserve_share: 0.1,
        morpheus_context_reserve_min_tokens: 0,
        morpheus_max_tokens: 256,
        morpheus_compaction_keep_tokens: 100,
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
            &format!("Question {index} {}", "context ".repeat(120)),
            &format!("auto-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(
            &pool,
            agent.id,
            &format!("Answer {index} {}", "detail ".repeat(120)),
        )
        .await
        .expect("content");
        persistence::set_message_status(&pool, agent.id, "complete", None, None)
            .await
            .expect("complete");
        persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
    }
    let response = app
        .clone()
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
                        "content": "Continue the analysis.",
                        "client_message_id": "auto-turn",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let turn_id: Uuid = body_json(response).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");
    let mut completed = false;
    for _ in 0..200 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "completed" {
            completed = true;
            break;
        }
        if turn.status == "failed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        completed,
        "automatic compaction should let the turn complete"
    );
    let compactions = persistence::list_compactions(&pool, owner, conversation.id, 20)
        .await
        .expect("compactions");
    assert!(
        compactions
            .iter()
            .any(|record| record.trigger == "automatic" && record.status == "completed"),
        "expected an automatic checkpoint"
    );
    let detail = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{turn_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("detail");
    let detail = body_json(detail).await;
    assert_eq!(detail["turn"]["status"], "completed");
    assert!(
        detail["steps"]
            .as_array()
            .is_some_and(|steps| steps.iter().any(|step| step["kind"] == "compaction"))
    );
}

#[tokio::test]
async fn a_provider_overflow_recovers_once_with_an_overflow_checkpoint() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .and(wiremock::matchers::body_partial_json(
            json!({ "stream": false }),
        ))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": summary()}}]
        })))
        .mount(&provider)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .and(wiremock::matchers::body_partial_json(
            json!({ "stream": true }),
        ))
        .respond_with(
            wiremock::ResponseTemplate::new(400)
                .set_body_string("This model's maximum context length is 2000 tokens"),
        )
        .up_to_n_times(1)
        .mount(&provider)
        .await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .and(wiremock::matchers::body_partial_json(json!({ "stream": true })))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Recovered.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;
    let owner = "regression-overflow";
    let config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{}/v1", provider.uri()),
        morpheus_actor_id: owner.to_string(),
        morpheus_context_window_tokens: 0,
        morpheus_context_reserve_share: 0.1,
        morpheus_context_reserve_min_tokens: 0,
        morpheus_max_tokens: 256,
        morpheus_compaction_keep_tokens: 100,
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
            &format!("Question {index} {}", "context ".repeat(120)),
            &format!("overflow-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(
            &pool,
            agent.id,
            &format!("Answer {index} {}", "detail ".repeat(120)),
        )
        .await
        .expect("content");
        persistence::set_message_status(&pool, agent.id, "complete", None, None)
            .await
            .expect("complete");
        persistence::set_turn_status(&pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
    }
    let response = app
        .clone()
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
                        "content": "Force an overflow.",
                        "client_message_id": "overflow-turn",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let turn_id: Uuid = body_json(response).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");
    let mut completed = false;
    for _ in 0..200 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "completed" {
            completed = true;
            break;
        }
        if turn.status == "failed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let final_turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
    assert!(
        completed,
        "overflow recovery should complete the turn: status={} error={:?} {}",
        final_turn.status,
        final_turn.error_code,
        final_turn.error_message.clone().unwrap_or_default()
    );
    let compactions = persistence::list_compactions(&pool, owner, conversation.id, 20)
        .await
        .expect("compactions");
    assert!(
        compactions
            .iter()
            .any(|record| record.trigger == "overflow" && record.status == "completed"),
        "expected an overflow checkpoint"
    );
    let detail = body_json(
        app.oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{turn_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("detail"),
    )
    .await;
    assert_eq!(detail["agent_message"]["content"], "Recovered.");
}
