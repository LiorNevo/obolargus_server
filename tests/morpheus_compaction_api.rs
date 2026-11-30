//! HTTP contract tests for manual compaction.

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
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    serde_json::from_slice(&bytes).expect("json")
}

fn app_config(owner: &str, provider: &str) -> AppConfig {
    AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{provider}/v1"),
        morpheus_actor_id: owner.to_string(),
        morpheus_compaction_enabled: true,
        morpheus_compaction_auto: true,
        morpheus_compaction_keep_tokens: 20,
        morpheus_context_window_tokens: 32_000,
        ..AppConfig::default()
    }
}

fn summary_text() -> String {
    [
        "## Objective",
        "- test compaction",
        "## Requirements",
        "- keep facts",
        "## Decisions",
        "- use a checkpoint",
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
        "- test fixture",
        "## Important Constraints",
        "- do not rewrite the transcript",
    ]
    .join("\n")
}

async fn seed_turns(pool: &sqlx::PgPool, owner: &str, conversation_id: Uuid, count: usize) {
    for index in 0..count {
        let (user, agent, turn) = persistence::create_turn(
            pool,
            owner,
            conversation_id,
            &format!("Question {index}: remember fact-{index}"),
            &format!("client-{index}"),
        )
        .await
        .expect("turn");
        persistence::set_message_content(
            pool,
            agent.id,
            &format!("Answer {index}: noted fact-{index}."),
        )
        .await
        .expect("answer");
        persistence::set_message_status(pool, agent.id, "complete", None, None)
            .await
            .expect("message complete");
        persistence::set_turn_status(pool, turn.id, "completed", None, None, None)
            .await
            .expect("turn complete");
        let _ = user;
    }
}

async fn wait_for_status(pool: &sqlx::PgPool, id: Uuid, wanted: &str) -> String {
    for _ in 0..100 {
        let record = persistence::get_compaction(pool, id)
            .await
            .expect("record")
            .expect("compaction");
        if record.status == wanted
            || matches!(record.status.as_str(), "failed" | "cancelled" | "completed")
        {
            return record.status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    "timeout".to_string()
}

#[tokio::test]
async fn manual_compaction_round_trip_is_idempotent_and_owner_scoped() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"role": "assistant", "content": summary_text()}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150}
        })))
        .mount(&provider)
        .await;

    let owner = "compaction-api-owner";
    let state =
        AppState::new(app_config(owner, &provider.uri()), Some(pool.clone())).expect("state");
    let app = router(state);
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed_turns(&pool, owner, conversation.id, 4).await;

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
                    json!({"client_compaction_id": "manual-1"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let first = body_json(response).await;
    let compaction_id = first["id"].as_str().expect("id");
    let status = wait_for_status(&pool, compaction_id.parse().expect("uuid"), "completed").await;
    assert_eq!(status, "completed");

    let list = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/morpheus/conversations/{}/compactions?limit=20",
                    conversation.id
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("list");
    assert_eq!(list.status(), StatusCode::OK);
    let list = body_json(list).await;
    assert_eq!(list["items"][0]["status"], "completed");
    assert!(list["items"][0]["boundary_seq"].as_i64().is_some());
    assert!(list["items"][0]["summary"].as_str().is_some());

    let repeat = app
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
                    json!({"client_compaction_id": "manual-1"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("repeat");
    assert_eq!(repeat.status(), StatusCode::ACCEPTED);
    assert_eq!(body_json(repeat).await["id"], compaction_id);

    let other_owner = "someone-else";
    let other_state =
        AppState::new(app_config(other_owner, &provider.uri()), Some(pool.clone())).expect("state");
    let other_app = router(other_state);
    let denied = other_app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/compactions/{compaction_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("other");
    assert_eq!(denied.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn busy_and_empty_conversations_are_rejected() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "compaction-api-busy";
    let state =
        AppState::new(app_config(owner, "http://127.0.0.1:9"), Some(pool.clone())).expect("state");
    let app = router(state);
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");

    let empty = app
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
                    json!({"client_compaction_id": "empty"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("empty");
    assert_eq!(empty.status(), StatusCode::CONFLICT);
    assert_eq!(
        body_json(empty).await["error"]["code"],
        "compaction_unavailable"
    );

    seed_turns(&pool, owner, conversation.id, 3).await;
    let active =
        persistence::create_compaction(&pool, conversation.id, None, None, "manual", "test")
            .await
            .expect("active");
    let busy = app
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
                    json!({"client_compaction_id": "busy"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("busy");
    assert_eq!(busy.status(), StatusCode::ACCEPTED);
    let busy = body_json(busy).await;
    assert_eq!(busy["id"].as_str(), Some(active.id.to_string().as_str()));
    assert_eq!(busy["status"], "queued");

    let stopped = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/compactions/{}/stop", active.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("stop");
    assert_eq!(stopped.status(), StatusCode::OK);
    assert_eq!(body_json(stopped).await["status"], "cancelled");
}

#[tokio::test]
async fn manual_compaction_queues_while_a_turn_is_active_and_runs_afterward() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let summary = summary_text();
    let provider = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/v1/chat/completions"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_json(json!({"choices": [{"message": {"content": summary}}]})),
        )
        .mount(&provider)
        .await;
    let owner = "compaction-api-queued";
    let state =
        AppState::new(app_config(owner, &provider.uri()), Some(pool.clone())).expect("state");
    let app = router(state.clone());
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed_turns(&pool, owner, conversation.id, 4).await;
    let (_user, _agent, active) = persistence::create_turn(
        &pool,
        owner,
        conversation.id,
        "Question while compacting",
        "queued-active-turn",
    )
    .await
    .expect("active turn");
    persistence::set_turn_status(&pool, active.id, "running", None, None, None)
        .await
        .expect("running turn");

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{}/compact",
                    conversation.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_compaction_id": "queued"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("compact");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body = body_json(response).await;
    assert_eq!(body["status"], "queued");
    let id: Uuid = body["id"].as_str().expect("id").parse().expect("uuid");
    let queued = persistence::get_compaction(&pool, id)
        .await
        .expect("record")
        .expect("compaction");
    assert_eq!(queued.status, "queued");

    persistence::set_turn_status(&pool, active.id, "completed", None, None, None)
        .await
        .expect("turn complete");
    obolargus_server::morpheus::scheduler::kick(state, conversation.id);
    let status = wait_for_status(&pool, id, "completed").await;
    assert_eq!(status, "completed");
}

#[tokio::test]
async fn conversation_detail_projects_checkpoints_and_context_usage() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let owner = "compaction-api-detail";
    let state =
        AppState::new(app_config(owner, "http://127.0.0.1:9"), Some(pool.clone())).expect("state");
    let app = router(state);
    let conversation = persistence::create_conversation(&pool, owner, Uuid::new_v4())
        .await
        .expect("conversation");
    seed_turns(&pool, owner, conversation.id, 2).await;
    let detail = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/conversations/{}", conversation.id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("detail");
    assert_eq!(detail.status(), StatusCode::OK);
    let detail = body_json(detail).await;
    assert!(detail["compactions"].is_array());
    assert_eq!(detail["context_usage"]["known_window"], true);
    assert!(detail["context_usage"]["ceiling_tokens"].as_u64().is_some());
}
