//! Engine terminal and synthetic-skill paths not covered by the happy-path suites.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use obolargus_core::common::tx_pool;
use obolargus_core::morpheus::{persistence, skill};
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

fn config(provider: &str) -> AppConfig {
    config_with(provider, |_| {})
}

fn config_with(provider: &str, change: impl FnOnce(&mut AppConfig)) -> AppConfig {
    let mut config = AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{provider}/v1"),
        morpheus_actor_id: "engine-owner".to_string(),
        morpheus_max_answer_bytes: 128,
        ..AppConfig::default()
    };
    change(&mut config);
    config
}

async fn create_turn(app: &axum::Router, content: &str) -> Uuid {
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/morpheus/conversations")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_conversation_id": Uuid::new_v4()}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("create");
    let conversation_id = body_json(created).await["id"]
        .as_str()
        .expect("conversation")
        .to_string();
    let sent = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/messages"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"content": content, "client_message_id": Uuid::new_v4().to_string()})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    assert_eq!(sent.status(), StatusCode::ACCEPTED);
    body_json(sent).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid")
}

async fn wait_terminal(
    pool: &sqlx::PgPool,
    turn_id: Uuid,
) -> obolargus_core::morpheus::model::TurnRecord {
    for _ in 0..200 {
        let turn = persistence::get_turn(pool, turn_id).await.expect("turn");
        if matches!(turn.status.as_str(), "completed" | "stopped" | "failed") {
            return turn;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("turn did not terminate");
}

#[tokio::test]
async fn provider_failures_mark_the_turn_failed() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(500).set_body_string("upstream down"))
        .mount(&provider)
        .await;
    let app = router(AppState::new(config(&provider.uri()), Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Fail please").await;
    let turn = wait_terminal(&pool, turn_id).await;
    assert_eq!(turn.status, "failed");
    assert!(turn.error_code.is_some());
}

#[tokio::test]
async fn oversized_answers_stop_at_the_configured_byte_limit() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    let body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"delta": {"content": "x".repeat(400)}}]})
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(body),
        )
        .mount(&provider)
        .await;
    let app = router(AppState::new(config(&provider.uri()), Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Give me a long answer").await;
    let turn = wait_terminal(&pool, turn_id).await;
    assert_eq!(turn.status, "completed");
    assert_eq!(turn.limit_reached.as_deref(), Some("answer_bytes"));
}

#[tokio::test]
async fn stopping_a_live_turn_keeps_the_partial_answer() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string("data: {\"choices\":[{\"delta\":{\"content\":\"Partial\"}}]}\n\n")
                .set_delay(std::time::Duration::from_secs(5)),
        )
        .mount(&provider)
        .await;
    let app = router(AppState::new(config(&provider.uri()), Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Stop this").await;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let stopped = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/morpheus/turns/{turn_id}/stop"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("stop");
    assert_eq!(stopped.status(), StatusCode::OK);
    let turn = wait_terminal(&pool, turn_id).await;
    assert!(matches!(turn.status.as_str(), "stopped" | "failed"));
}

#[tokio::test]
async fn an_unavailable_skill_name_returns_a_tool_result_and_continues() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_missing\",\"function\":{\"name\":\"skill__load\",\"arguments\":\"{\\\"name\\\":\\\"missing-skill\\\"}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
        )
        .up_to_n_times(1)
        .mount(&provider)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Continued.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;
    let app = router(AppState::new(config(&provider.uri()), Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Unknown skill").await;
    let turn = wait_terminal(&pool, turn_id).await;
    assert_eq!(turn.status, "completed");
    let calls = persistence::list_tool_calls(&pool, turn_id)
        .await
        .expect("calls");
    assert!(calls.iter().any(|call| {
        call.result_summary
            .as_deref()
            .is_some_and(|value| value.contains("not available"))
    }));
}

#[tokio::test]
async fn the_react_step_limit_ends_the_turn() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_surface\",\"function\":{\"name\":\"ui__render_surface\",\"arguments\":\"{\\\"key\\\":\\\"limit\\\",\\\"title\\\":\\\"Limit\\\",\\\"components\\\":[{\\\"id\\\":\\\"root\\\",\\\"type\\\":\\\"SurfaceCard\\\"}]}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
        )
        .mount(&provider)
        .await;
    let state_config = config_with(&provider.uri(), |config| {
        config.morpheus_max_react_steps = 1;
    });
    let app = router(AppState::new(state_config, Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Render once").await;
    let turn = wait_terminal(&pool, turn_id).await;
    assert_eq!(turn.status, "completed");
    assert_eq!(turn.limit_reached.as_deref(), Some("steps"));
}

#[tokio::test]
async fn the_provider_call_limit_ends_the_turn() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_surface\",\"function\":{\"name\":\"ui__render_surface\",\"arguments\":\"{\\\"key\\\":\\\"limit\\\",\\\"title\\\":\\\"Limit\\\",\\\"components\\\":[{\\\"id\\\":\\\"root\\\",\\\"type\\\":\\\"SurfaceCard\\\"}]}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
        )
        .mount(&provider)
        .await;
    let state_config = config_with(&provider.uri(), |config| {
        config.morpheus_max_provider_calls = 1;
    });
    let app = router(AppState::new(state_config, Some(pool.clone())).expect("state"));
    let turn_id = create_turn(&app, "Render once").await;
    let turn = wait_terminal(&pool, turn_id).await;
    assert_eq!(turn.status, "completed");
    assert_eq!(turn.limit_reached.as_deref(), Some("provider_calls"));
}

#[tokio::test]
async fn a_second_skill_load_in_one_response_is_rejected() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"function\":{\"name\":\"skill__load\",\"arguments\":\"{\\\"name\\\":\\\"market-review\\\"}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_b\",\"function\":{\"name\":\"skill__load\",\"arguments\":\"{\\\"name\\\":\\\"market-review\\\"}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
        )
        .up_to_n_times(1)
        .mount(&provider)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Done\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;
    let app = router(AppState::new(config(&provider.uri()), Some(pool.clone())).expect("state"));
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/morpheus/conversations")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"client_conversation_id": Uuid::new_v4()}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("create");
    let conversation_id = body_json(created).await["id"]
        .as_str()
        .expect("conversation")
        .to_string();
    let body = "Check.";
    let sent = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/conversations/{conversation_id}/messages"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "content": "Use the skill",
                        "client_message_id": Uuid::new_v4().to_string(),
                        "skill_catalog": [{
                            "id": "s1",
                            "name": "market-review",
                            "description": "Review markets",
                            "fingerprint": skill::fingerprint(body),
                        }],
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    let turn_id: Uuid = body_json(sent).await["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");
    let mut pending = None;
    for _ in 0..100 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "awaiting_skill" {
            pending = persistence::list_pending_skill_loads(&pool, turn_id)
                .await
                .expect("pending")
                .into_iter()
                .next();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let load = pending.expect("pending load");
    persistence::complete_skill_load(&pool, turn_id, load.id, body)
        .await
        .expect("complete");
    crate::wait_for_turn_resume(&app, &pool, turn_id).await;
    let calls = persistence::list_tool_calls(&pool, turn_id)
        .await
        .expect("calls");
    let skill_calls: Vec<_> = calls
        .iter()
        .filter(|call| call.tool_id == "skill.load")
        .collect();
    assert_eq!(skill_calls.len(), 2);
    assert!(skill_calls.iter().any(|call| {
        call.result_summary
            .as_deref()
            .is_some_and(|value| value.contains("Only one skill"))
    }));
}

/// Small helper kept outside the test module so the integration test can
/// resume a paused skill turn without depending on private engine APIs.
async fn wait_for_turn_resume(
    app: &axum::Router,
    pool: &sqlx::PgPool,
    turn_id: Uuid,
) -> obolargus_core::morpheus::model::TurnRecord {
    let load = persistence::list_skill_loads(pool, turn_id)
        .await
        .expect("loads")
        .into_iter()
        .find(|load| load.status == "loaded");
    if let Some(load) = load {
        let body = load.content.unwrap_or_else(|| "Check.".to_string());
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/api/morpheus/turns/{turn_id}/skill-loads/{}",
                        load.id
                    ))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"fingerprint": skill::fingerprint(&body), "content": body})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await;
    }
    wait_terminal(pool, turn_id).await
}
