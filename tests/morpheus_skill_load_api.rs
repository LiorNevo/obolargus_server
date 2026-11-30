//! Skill catalog, attachment, load rendezvous, and purge tests.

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
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    serde_json::from_slice(&bytes).expect("json")
}

fn config(provider: &str, timeout: u64) -> AppConfig {
    AppConfig {
        morpheus_enabled: true,
        omniroute_api_key: "test-key".to_string(),
        omniroute_base_url: format!("{provider}/v1"),
        morpheus_actor_id: "skill-owner".to_string(),
        morpheus_skill_request_timeout_seconds: timeout,
        ..AppConfig::default()
    }
}

async fn create_conversation(app: &axum::Router) -> String {
    let response = app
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
    body_json(response).await["id"]
        .as_str()
        .expect("id")
        .to_string()
}

async fn send_with_catalog(
    app: &axum::Router,
    conversation_id: &str,
    catalog: Value,
    attached: Value,
) -> (StatusCode, Value) {
    let response = app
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
                        "content": "Use the skill.",
                        "client_message_id": Uuid::new_v4().to_string(),
                        "skill_catalog": catalog,
                        "attached_skills": attached,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("send");
    let status = response.status();
    (status, body_json(response).await)
}

#[tokio::test]
async fn catalog_limits_duplicates_and_fingerprints_are_validated() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app = router(AppState::new(config("http://127.0.0.1:9", 15), Some(pool)).expect("state"));
    let conversation_id = create_conversation(&app).await;
    let body = "Check policy.";
    let entry = json!({
        "id": "s1",
        "name": "market-review",
        "description": "Review markets",
        "fingerprint": skill::fingerprint(body),
    });

    let (status, response) =
        send_with_catalog(&app, &conversation_id, json!([entry, entry]), json!([])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(response["error"]["code"], "validation_error");

    let (status, response) = send_with_catalog(
        &app,
        &conversation_id,
        json!([{
            "id": "s1",
            "name": "market-review",
            "description": "Review markets",
            "fingerprint": "not-a-fingerprint"
        }]),
        json!([]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(response["error"]["code"], "validation_error");

    let (status, response) = send_with_catalog(
        &app,
        &conversation_id,
        json!([entry]),
        json!([{
            "id": "s1",
            "name": "market-review",
            "fingerprint": skill::fingerprint("different body"),
            "body": body,
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(response["error"]["code"], "skill_changed");
}

#[tokio::test]
async fn attached_skills_are_snapshotted_and_kept_out_of_views() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let provider = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Done.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;
    let app =
        router(AppState::new(config(&provider.uri(), 15), Some(pool.clone())).expect("state"));
    let conversation_id = create_conversation(&app).await;
    let body = "Check policy.";
    let (status, response) = send_with_catalog(
        &app,
        &conversation_id,
        json!([{
            "id": "s1",
            "name": "market-review",
            "description": "Review markets",
            "fingerprint": skill::fingerprint(body),
        }]),
        json!([{
            "id": "s1",
            "name": "market-review",
            "fingerprint": skill::fingerprint(body),
            "body": body,
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let turn_id: Uuid = response["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");
    for _ in 0..60 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "completed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
    assert_eq!(turn.status, "completed");
    for _ in 0..40 {
        let loads = persistence::list_skill_loads(&pool, turn_id)
            .await
            .expect("loads");
        if loads.iter().all(|load| load.content.is_none()) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let skills = persistence::list_turn_skills(&pool, turn_id)
        .await
        .expect("skills");
    assert_eq!(skills.len(), 1);
    assert!(skills[0].attached);
    let loads = persistence::list_skill_loads(&pool, turn_id)
        .await
        .expect("loads");
    assert_eq!(loads.len(), 1);
    assert_eq!(loads[0].status, "loaded");
    assert!(loads[0].content.is_none(), "terminal turn purges bodies");

    let detail = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/morpheus/turns/{turn_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("detail");
    let detail = body_json(detail).await;
    assert_eq!(detail["skills"][0]["name"], "market-review");
    assert!(detail["skill_loads"][0].get("content").is_none());
}

#[tokio::test]
async fn automatic_skill_load_pauses_and_resumes_with_the_body() {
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
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_skill\",\"function\":{\"name\":\"skill__load\",\"arguments\":\"{\\\"name\\\":\\\"market-review\\\"}\"}}]}}]}\n\n",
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
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Skill applied.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;

    let app =
        router(AppState::new(config(&provider.uri(), 15), Some(pool.clone())).expect("state"));
    let conversation_id = create_conversation(&app).await;
    let body = "Check policy.";
    let (status, response) = send_with_catalog(
        &app,
        &conversation_id,
        json!([{
            "id": "s1",
            "name": "market-review",
            "description": "Review markets",
            "fingerprint": skill::fingerprint(body),
        }]),
        json!([]),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let turn_id: Uuid = response["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");

    let mut load_id = None;
    for _ in 0..80 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "awaiting_skill" {
            let pending = persistence::list_pending_skill_loads(&pool, turn_id)
                .await
                .expect("pending");
            if let Some(load) = pending.first() {
                load_id = Some(load.id);
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let load_id = load_id.expect("pending skill load");

    let answered = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{turn_id}/skill-loads/{load_id}"
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "fingerprint": skill::fingerprint(body),
                        "content": body,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("respond");
    assert_eq!(answered.status(), StatusCode::OK);

    let mut completed = false;
    for _ in 0..100 {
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
    assert!(completed, "turn should resume and complete");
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
    assert_eq!(detail["agent_message"]["content"], "Skill applied.");
    assert_eq!(detail["skill_loads"][0]["status"], "loaded");
}

#[tokio::test]
async fn an_unanswered_skill_times_out_and_the_turn_continues() {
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
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_skill\",\"function\":{\"name\":\"skill__load\",\"arguments\":\"{\\\"name\\\":\\\"market-review\\\"}\"}}]}}]}\n\n",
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
                    "data: {\"choices\":[{\"delta\":{\"content\":\"Continued without the skill.\"}}]}\n\ndata: [DONE]\n\n",
                ),
        )
        .mount(&provider)
        .await;

    let app = router(AppState::new(config(&provider.uri(), 1), Some(pool.clone())).expect("state"));
    let conversation_id = create_conversation(&app).await;
    let body = "Check policy.";
    let (_status, response) = send_with_catalog(
        &app,
        &conversation_id,
        json!([{
            "id": "s1",
            "name": "market-review",
            "description": "Review markets",
            "fingerprint": skill::fingerprint(body),
        }]),
        json!([]),
    )
    .await;
    let turn_id: Uuid = response["turn"]["id"]
        .as_str()
        .expect("turn")
        .parse()
        .expect("uuid");
    let mut completed = false;
    for _ in 0..120 {
        let turn = persistence::get_turn(&pool, turn_id).await.expect("turn");
        if turn.status == "completed" {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(completed, "timed-out skill must not hang the turn");
    let loads = persistence::list_skill_loads(&pool, turn_id)
        .await
        .expect("loads");
    assert_eq!(loads[0].status, "timed_out");
}

#[tokio::test]
async fn skill_load_ownership_and_state_are_enforced() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app =
        router(AppState::new(config("http://127.0.0.1:9", 15), Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, "skill-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let (_user, _agent, turn) = persistence::create_turn(
        &pool,
        "skill-owner",
        conversation.id,
        "Question",
        "skill-owner-message",
    )
    .await
    .expect("turn");
    let load = persistence::create_skill_load(
        &pool,
        turn.id,
        "call-1",
        "market-review",
        "sha256:00",
        "automatic",
        15,
    )
    .await
    .expect("load");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, load.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"content": "x", "fingerprint": "sha256:00"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let other = router(
        AppState::new(
            AppConfig {
                morpheus_actor_id: "other".to_string(),
                ..config("http://127.0.0.1:9", 15)
            },
            Some(pool),
        )
        .expect("state"),
    );
    let denied = other
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, load.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(json!({"available": false}).to_string()))
                .unwrap(),
        )
        .await
        .expect("denied");
    assert_eq!(denied.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unavailable_invalid_and_oversized_responses_are_rejected() {
    let Some((pool, _guard)) = tx_pool().await else {
        return;
    };
    let app =
        router(AppState::new(config("http://127.0.0.1:9", 15), Some(pool.clone())).expect("state"));
    let conversation = persistence::create_conversation(&pool, "skill-owner", Uuid::new_v4())
        .await
        .expect("conversation");
    let (_user, _agent, turn) = persistence::create_turn(
        &pool,
        "skill-owner",
        conversation.id,
        "Question",
        "skill-edge-message",
    )
    .await
    .expect("turn");
    persistence::set_turn_status(&pool, turn.id, "awaiting_skill", None, None, None)
        .await
        .expect("status");

    let first = persistence::create_skill_load(
        &pool,
        turn.id,
        "call-unavailable",
        "market-review",
        &skill::fingerprint("body"),
        "automatic",
        15,
    )
    .await
    .expect("load");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, first.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"available": false, "message": "Deleted."}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("unavailable");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_json(response).await["status"], "unavailable");

    let second = persistence::create_skill_load(
        &pool,
        turn.id,
        "call-invalid",
        "market-review",
        &skill::fingerprint("body"),
        "automatic",
        15,
    )
    .await
    .expect("load");
    let invalid = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, second.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"fingerprint": "not-hex", "content": "body"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("invalid");
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        body_json(invalid).await["error"]["code"],
        "validation_error"
    );

    let third = persistence::create_skill_load(
        &pool,
        turn.id,
        "call-large",
        "market-review",
        &skill::fingerprint("body"),
        "automatic",
        15,
    )
    .await
    .expect("load");
    let oversized = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, third.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "fingerprint": skill::fingerprint("body"),
                        "content": "x".repeat(16_001),
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("oversized");
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let loaded = persistence::create_skill_load(
        &pool,
        turn.id,
        "call-loaded",
        "market-review",
        &skill::fingerprint("body"),
        "automatic",
        15,
    )
    .await
    .expect("load");
    persistence::complete_skill_load(&pool, turn.id, loaded.id, "body")
        .await
        .expect("complete");
    let repeated = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, loaded.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"fingerprint": skill::fingerprint("body"), "content": "body"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("repeat");
    assert_eq!(repeated.status(), StatusCode::OK);
    let changed = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/morpheus/turns/{}/skill-loads/{}",
                    turn.id, loaded.id
                ))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"fingerprint": skill::fingerprint("other"), "content": "other"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("changed");
    assert_eq!(changed.status(), StatusCode::CONFLICT);
}
